//! Scripted LSP peer. It deliberately supports faults as well as valid replies.
#![forbid(unsafe_code)]

mod hierarchy;
mod navigation;
mod wire;

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::{self, Sender};
use std::thread::JoinHandle;
use std::time::Duration;

use serde::Serialize;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticsMode {
    PushEmpty,
    PushNonempty,
    PushOnce,
    PushAbsent,
    PullFull,
    PullTimeout,
    PullUnchanged,
    ByContent,
    Released,
}

impl DiagnosticsMode {
    fn from_fixture_mode(mode: &str) -> Option<Self> {
        match mode {
            "diagnostics_push_empty" => Some(Self::PushEmpty),
            "diagnostics_push_nonempty" => Some(Self::PushNonempty),
            "diagnostics_push_once" => Some(Self::PushOnce),
            "diagnostics_push_absent" => Some(Self::PushAbsent),
            "diagnostics_pull_full" => Some(Self::PullFull),
            "diagnostics_pull_timeout" => Some(Self::PullTimeout),
            "diagnostics_pull_unchanged" => Some(Self::PullUnchanged),
            "diagnostics_by_content" => Some(Self::ByContent),
            "diagnostics_released" => Some(Self::Released),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InitializeLifecycleMode {
    ServerTransportError,
    InitializedNotificationCrash,
    InitializedNotificationTimeout,
}

impl InitializeLifecycleMode {
    fn from_fixture_mode(mode: &str) -> Option<Self> {
        match mode {
            "server_transport_error" => Some(Self::ServerTransportError),
            "initialized_notification_crash" => Some(Self::InitializedNotificationCrash),
            "initialized_notification_timeout" => Some(Self::InitializedNotificationTimeout),
            _ => None,
        }
    }

    fn pre_response_delay(self) -> Option<Duration> {
        (self == Self::InitializedNotificationTimeout).then_some(Duration::from_millis(750))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InitializeLifecycleAction {
    Wait(Duration),
    DisconnectStdin,
    ReplyAndFlush,
    RecordFlushMarker,
    ExitWithFailure,
    KeepStdoutOpen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProcessObservationMode {
    Observe,
    Helper,
    TermResistantHelper,
}

impl ProcessObservationMode {
    fn from_fixture_mode(mode: &str) -> Option<Self> {
        match mode {
            "process_observation" => Some(Self::Observe),
            "process_observation_with_helper" => Some(Self::Helper),
            "process_observation_with_term_resistant_helper" => Some(Self::TermResistantHelper),
            _ => None,
        }
    }
}

fn validate_process_observation_mode(mode: &str) -> io::Result<()> {
    if mode.starts_with("process_observation")
        && ProcessObservationMode::from_fixture_mode(mode).is_none()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unsupported process observation mode: {mode}"),
        ));
    }

    Ok(())
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum ProcessObservationEvent {
    Ready,
    Initialized,
    HelperStarted,
    Shutdown,
}

#[derive(Debug, Serialize)]
struct ProcessObservationRecord {
    event: ProcessObservationEvent,
    pid: u32,
    helper_pid: Option<u32>,
    initialization_root: Option<String>,
    working_directory: PathBuf,
}

const BLOCK_FIRST_HOVER_MARKER: &str = "block-first-hover";
const PROCESS_OBSERVATION_HELPER_MODE: &str = "__fixture_process_observation_helper";
const TERM_RESISTANT_HELPER_ARGUMENT: &str = "term-resistant";

fn run_process_observation_helper(term_resistant: bool) -> io::Result<()> {
    #[cfg(unix)]
    let _term = if term_resistant {
        let term = Arc::new(AtomicBool::new(false));
        signal_hook::flag::register(signal_hook::consts::SIGTERM, Arc::clone(&term))?;
        Some(term)
    } else {
        None
    };
    #[cfg(not(unix))]
    let _ = term_resistant;

    io::stdout().write_all(b"ready\n")?;
    io::stdout().flush()?;
    loop {
        std::thread::sleep(Duration::from_secs(60));
    }
}

struct ProcessObservationState {
    mode: ProcessObservationMode,
    trace: Option<PathBuf>,
    working_directory: PathBuf,
    initialization_root: Option<String>,
    helper: Option<HelperProcess>,
    initialized: bool,
    helper_ready: bool,
    block_first_hover: bool,
    first_hover_seen: bool,
}

struct HelperProcess {
    stop: Sender<()>,
    waiter: JoinHandle<io::Result<ExitStatus>>,
}

impl ProcessObservationState {
    fn new(mode: ProcessObservationMode, log: Option<&PathBuf>) -> io::Result<Self> {
        let working_directory = std::fs::canonicalize(std::env::current_dir()?)?;
        let trace = log.map(|path| PathBuf::from(format!("{}.trace", path.display())));
        let block_first_hover = mode == ProcessObservationMode::TermResistantHelper
            && log.is_some_and(|path| {
                path.parent()
                    .is_some_and(|parent| parent.join(BLOCK_FIRST_HOVER_MARKER).exists())
            });
        Ok(Self {
            mode,
            trace,
            working_directory,
            initialization_root: None,
            helper: None,
            initialized: false,
            helper_ready: false,
            block_first_hover,
            first_hover_seen: false,
        })
    }

    fn emit(&self, event: ProcessObservationEvent, helper_pid: Option<u32>) -> io::Result<()> {
        let Some(trace) = &self.trace else {
            return Ok(());
        };
        let record = ProcessObservationRecord {
            event,
            pid: std::process::id(),
            helper_pid,
            initialization_root: self.initialization_root.clone(),
            working_directory: self.working_directory.clone(),
        };
        append_line(trace, &serde_json::to_string(&record)?)
    }

    fn initialized(&mut self, root: Option<&str>) -> io::Result<()> {
        self.initialization_root = root.map(str::to_owned);
        self.initialized = true;
        self.emit(ProcessObservationEvent::Initialized, None)
    }

    fn start_helper(&mut self) -> io::Result<()> {
        if self.mode == ProcessObservationMode::Observe || self.helper.is_some() {
            return Ok(());
        }
        let mut command = Command::new(std::env::current_exe()?);
        command.arg(PROCESS_OBSERVATION_HELPER_MODE);
        if self.mode == ProcessObservationMode::TermResistantHelper {
            command.arg(TERM_RESISTANT_HELPER_ARGUMENT);
        }
        let mut helper = command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut readiness = String::new();
        io::BufReader::new(helper.stdout.take().expect("helper stdout is piped"))
            .read_line(&mut readiness)?;
        if readiness != "ready\n" {
            return Err(io::Error::other(
                "process observation helper failed readiness",
            ));
        }
        let helper_pid = helper.id();
        let (stop, stop_receiver) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            loop {
                if let Some(status) = helper.try_wait()? {
                    return Ok(status);
                }
                match stop_receiver.recv_timeout(Duration::from_millis(10)) {
                    Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                        let _ = helper.kill();
                        return helper.wait();
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
        });
        self.helper = Some(HelperProcess { stop, waiter });
        self.helper_ready = true;
        self.emit(ProcessObservationEvent::HelperStarted, Some(helper_pid))
    }

    fn should_block_hover(&mut self) -> bool {
        if !self.block_first_hover
            || !self.initialized
            || !self.helper_ready
            || self.first_hover_seen
        {
            return false;
        }
        self.first_hover_seen = true;
        true
    }

    fn shutdown(&mut self) -> io::Result<()> {
        self.emit(ProcessObservationEvent::Shutdown, None)?;
        self.stop_helper()
    }

    fn stop_helper(&mut self) -> io::Result<()> {
        let Some(helper) = self.helper.take() else {
            return Ok(());
        };
        let _ = helper.stop.send(());
        helper
            .waiter
            .join()
            .map_err(|_| io::Error::other("process observation helper waiter panicked"))??;
        Ok(())
    }
}

impl Drop for ProcessObservationState {
    fn drop(&mut self) {
        let _ = self.stop_helper();
    }
}

struct Server {
    mode: String,
    diagnostics_mode: Option<DiagnosticsMode>,
    dispatch_profile: bool,
    log: Option<PathBuf>,
    documents: HashMap<String, String>,
    safe_delete_requests: usize,
    release: Option<PathBuf>,
    diagnostics_published: bool,
    process_observation: Option<ProcessObservationState>,
}

impl Server {
    fn run_initialize_lifecycle(
        mode: InitializeLifecycleMode,
        logged: bool,
        mut action: impl FnMut(InitializeLifecycleAction) -> io::Result<()>,
    ) -> io::Result<()> {
        if let Some(delay) = mode.pre_response_delay() {
            action(InitializeLifecycleAction::Wait(delay))?;
        }
        action(InitializeLifecycleAction::DisconnectStdin)?;
        action(InitializeLifecycleAction::ReplyAndFlush)?;
        if logged {
            action(InitializeLifecycleAction::RecordFlushMarker)?;
        }
        action(match mode {
            InitializeLifecycleMode::InitializedNotificationCrash => {
                InitializeLifecycleAction::ExitWithFailure
            }
            InitializeLifecycleMode::ServerTransportError
            | InitializeLifecycleMode::InitializedNotificationTimeout => {
                InitializeLifecycleAction::KeepStdoutOpen
            }
        })
    }

    fn trace(&self, event: &str, mut fields: Value) -> io::Result<()> {
        if self.process_observation.is_some() {
            return Ok(());
        }
        if let Some(log) = &self.log
            && !self.dispatch_profile
        {
            fields["event"] = json!(event);
            fields["pid"] = json!(std::process::id());
            append_line(
                PathBuf::from(format!("{}.trace", log.display())),
                &fields.to_string(),
            )?;
        }
        Ok(())
    }

    fn capabilities(&self) -> Value {
        if self.mode == "dispatch_unavailable" {
            return json!({});
        }
        let mut capabilities = json!({
            "textDocumentSync": 1,
            "renameProvider": if self.mode == "no_prepare" || self.dispatch_profile { json!(true) } else { json!({"prepareProvider": true}) },
        });
        if self.mode != "provider_absent" {
            for provider in [
                "definitionProvider",
                "referencesProvider",
                "hoverProvider",
                "implementationProvider",
                "typeHierarchyProvider",
            ] {
                capabilities[provider] = json!(
                    self.mode != "provider_false"
                        && (provider != "typeHierarchyProvider"
                            || self.mode != "hierarchy_unavailable")
                );
            }
        }
        if self.mode.starts_with("path_rename_") && self.mode != "path_rename_unsupported" {
            capabilities["workspace"] = json!({"fileOperations": {"willRename": true}});
        }
        if self.mode.starts_with("safe_delete_")
            && !self.mode.starts_with("safe_delete_no_cleanup_")
            && !matches!(
                self.mode.as_str(),
                "safe_delete_no_cleanup_with_references"
                    | "safe_delete_no_cleanup_reference_free"
                    | "safe_delete_reference_lookup_unavailable"
            )
        {
            capabilities["experimental"] = json!({"towerSafeDelete": true});
        }
        if matches!(
            self.mode.as_str(),
            "safe_delete_reference_lookup_unavailable" | "safe_delete_capability_unavailable"
        ) {
            capabilities["referencesProvider"] = json!(false);
        }
        if matches!(
            self.diagnostics_mode,
            Some(
                DiagnosticsMode::PullFull
                    | DiagnosticsMode::PullTimeout
                    | DiagnosticsMode::PullUnchanged
            )
        ) || InitializeLifecycleMode::from_fixture_mode(&self.mode).is_some()
        {
            capabilities["diagnosticProvider"] =
                json!({"interFileDependencies": false, "workspaceDiagnostics": false});
        }
        capabilities
    }

    fn fixture_diagnostic(severity: u8, code: &str, source: &str, message: &str) -> Value {
        json!({
            "range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 1}},
            "severity": severity,
            "code": code,
            "source": source,
            "message": message,
        })
    }

    fn publish_diagnostics(&self, uri: &str, diagnostics: Value) -> io::Result<()> {
        // Trace before sending: once the host has the publication it can
        // answer the test, which then reads a trace that must already hold it.
        self.trace("published", json!({"uri": uri}))?;
        wire::send(&json!({
            "jsonrpc": "2.0",
            "method": "textDocument/publishDiagnostics",
            "params": {"uri": uri, "diagnostics": diagnostics},
        }))
    }

    fn publish_quiescent(&self) -> io::Result<()> {
        wire::send(&json!({
            "jsonrpc": "2.0",
            "method": "experimental/serverStatus",
            "params": {"quiescent": true},
        }))
    }

    fn publish_after_sync(&mut self, uri: &str) -> io::Result<()> {
        match self.diagnostics_mode {
            Some(DiagnosticsMode::PushEmpty) => self.publish_diagnostics(uri, json!([])),
            Some(DiagnosticsMode::PushNonempty) => self.publish_diagnostics(
                uri,
                json!([Self::fixture_diagnostic(
                    1,
                    "fixture-syntax",
                    "fixture-lsp",
                    "fixture syntax error",
                )]),
            ),
            Some(DiagnosticsMode::PushOnce) if !self.diagnostics_published => {
                self.diagnostics_published = true;
                self.publish_diagnostics(
                    uri,
                    json!([Self::fixture_diagnostic(
                        1,
                        "fixture-syntax",
                        "fixture-lsp",
                        "fixture syntax error",
                    )]),
                )
            }
            Some(DiagnosticsMode::PullFull) => self.publish_diagnostics(
                uri,
                json!([Self::fixture_diagnostic(
                    2,
                    "fixture-push-decoy",
                    "fixture-push",
                    "push cache decoy",
                )]),
            ),
            Some(DiagnosticsMode::ByContent) if !uri.ends_with("/timeout.rs") => {
                let diagnostics = if self
                    .documents
                    .get(uri)
                    .is_some_and(|text| text.contains("fixture_invalid"))
                {
                    json!([Self::fixture_diagnostic(
                        1,
                        "fixture-syntax",
                        "fixture-lsp",
                        "fixture syntax error",
                    )])
                } else {
                    json!([])
                };
                self.publish_diagnostics(uri, diagnostics)?;
                self.publish_quiescent()?;
                Ok(())
            }
            Some(DiagnosticsMode::Released) => {
                let release = self.release.as_ref().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidInput, "expected release path")
                })?;
                while !release.exists() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                self.publish_diagnostics(
                    uri,
                    json!([Self::fixture_diagnostic(
                        1,
                        "fixture-released",
                        "fixture-lsp",
                        "released diagnostic",
                    )]),
                )?;
                self.publish_quiescent()
            }
            _ => Ok(()),
        }
    }

    fn synchronize(&mut self, method: &str, params: &Value, uri: &str) -> io::Result<()> {
        match method {
            "textDocument/didOpen" => {
                self.documents.insert(
                    uri.to_owned(),
                    params["textDocument"]["text"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned(),
                );
                self.trace("didOpen", json!({"uri": uri, "text": self.documents[uri]}))?;
                self.publish_after_sync(uri)?;
                if self.dispatch_profile || self.mode == "diagnostics_ready" {
                    wire::send(
                        &json!({"jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": {"uri": uri, "diagnostics": []}}),
                    )?;
                    wire::send(
                        &json!({"jsonrpc": "2.0", "method": "experimental/serverStatus", "params": {"quiescent": true}}),
                    )?;
                } else if self.mode == "server_crashed" {
                    std::process::exit(71);
                } else if self.mode == "server_malformed_response" {
                    io::stdout().write_all(b"Content-Length: nope\r\n\r\n")?;
                    io::stdout().flush()?;
                    std::thread::sleep(Duration::from_secs(30));
                }
            }
            "textDocument/didChange" => {
                if let Some(change) = params["contentChanges"]
                    .as_array()
                    .and_then(|changes| changes.last())
                {
                    self.documents.insert(
                        uri.to_owned(),
                        change["text"].as_str().unwrap_or_default().to_owned(),
                    );
                }
                self.trace("didChange", json!({"uri": uri, "text": self.documents.get(uri).map(String::as_str).unwrap_or_default()}))?;
                self.publish_after_sync(uri)?;
            }
            "textDocument/didClose" => {
                self.trace("didClose", json!({"uri": uri}))?;
                self.documents.remove(uri);
            }
            _ => {}
        }
        Ok(())
    }

    fn run(&mut self) -> io::Result<()> {
        if let Some(observation) = &self.process_observation {
            observation.emit(ProcessObservationEvent::Ready, None)?;
        }
        let mut input = io::stdin().lock();
        while let Some(message) = wire::read(&mut input)? {
            let method = message["method"].as_str().unwrap_or_default();
            if let Some(log) = &self.log {
                let line = if self.dispatch_profile || self.mode.starts_with("path_rename_") {
                    message.to_string()
                } else {
                    method.to_owned()
                };
                append_line(log, &line)?;
            }
            let params = &message["params"];
            let uri = params["textDocument"]["uri"]
                .as_str()
                .or_else(|| params["item"]["uri"].as_str())
                .unwrap_or("file:///workspace/src/lib.rs");
            if self.mode == "watched_files" {
                if method == "initialized" {
                    wire::send(&json!({
                        "jsonrpc":"2.0", "id":"watch", "method":"client/registerCapability",
                        "params":{"registrations":[{"id":"manifests","method":"workspace/didChangeWatchedFiles",
                            "registerOptions":{"watchers":[{"globPattern":"**/Cargo.toml"}]}}]}
                    }))?;
                } else if method.is_empty() && message["id"] == "watch" {
                    self.trace("watchRegistered", json!({"reply":message}))?;
                    continue;
                } else if method == "workspace/didChangeWatchedFiles" {
                    self.trace("watchedFiles", params.clone())?;
                }
            }
            if method == "exit" {
                break;
            }
            if method.starts_with("textDocument/did") {
                self.synchronize(method, params, uri)?;
                continue;
            }
            // Wait for the client to consume initialize before injecting a reader fault.
            // Sending both frames together can kill the reader during initialization.
            if method == "initialized" {
                if let Some(observation) = &mut self.process_observation {
                    observation.start_helper()?;
                }
                let malformed = match self.mode.as_str() {
                    "invalid_framing_after_initialized" => Some("Content-Length: nope\r\n\r\n"),
                    "invalid_json_after_initialized" => Some("Content-Length: 1\r\n\r\n{"),
                    _ => None,
                };
                if let Some(malformed) = malformed {
                    let mut stdout = io::stdout().lock();
                    stdout.write_all(malformed.as_bytes())?;
                    stdout.flush()?;
                }
            }
            let Some(id) = message.get("id") else {
                continue;
            };
            if method == "initialize" {
                if let Some(observation) = &mut self.process_observation {
                    observation.initialized(params["rootUri"].as_str())?;
                }
                if self.diagnostics_mode.is_some() {
                    self.trace("initialized", json!({}))?;
                }
                if let Some(lifecycle) = InitializeLifecycleMode::from_fixture_mode(&self.mode) {
                    return Self::run_initialize_lifecycle(
                        lifecycle,
                        self.log.is_some(),
                        |action| match action {
                            InitializeLifecycleAction::Wait(delay) => {
                                std::thread::sleep(delay);
                                Ok(())
                            }
                            InitializeLifecycleAction::DisconnectStdin => disconnect_stdin(),
                            InitializeLifecycleAction::ReplyAndFlush => {
                                wire::reply(id, json!({"capabilities": self.capabilities()}))
                            }
                            InitializeLifecycleAction::RecordFlushMarker => {
                                self.trace("initializeResponseFlushed", json!({"mode": self.mode}))
                            }
                            InitializeLifecycleAction::ExitWithFailure => std::process::exit(1),
                            InitializeLifecycleAction::KeepStdoutOpen => {
                                std::thread::sleep(Duration::from_secs(300));
                                Ok(())
                            }
                        },
                    );
                }
                wire::reply(id, json!({"capabilities": self.capabilities()}))?;
            } else if method == "shutdown" {
                if let Some(observation) = &mut self.process_observation {
                    observation.shutdown()?;
                }
                wire::reply(id, Value::Null)?;
            } else if method == "textDocument/diagnostic" {
                self.trace(
                    "textDocument/diagnostic",
                    json!({"uri": uri, "requestId": id}),
                )?;
                match self.diagnostics_mode {
                    // Responses are traced before they are sent, like publications.
                    Some(DiagnosticsMode::PullFull) => {
                        self.trace("diagnosticResponse", json!({"uri": uri, "requestId": id}))?;
                        wire::reply(
                            id,
                            json!({"kind": "full", "items": [Self::fixture_diagnostic(1, "fixture-syntax", "fixture-lsp", "fixture syntax error")]}),
                        )?;
                    }
                    Some(DiagnosticsMode::PullTimeout) => {}
                    Some(DiagnosticsMode::PullUnchanged) => {
                        self.trace("diagnosticResponse", json!({"uri": uri, "requestId": id}))?;
                        wire::reply(id, json!({"kind": "unchanged", "resultId": "ungrounded"}))?;
                    }
                    _ => wire::error(id, -32601, "diagnostics unavailable")?,
                }
            } else if method == "textDocument/prepareTypeHierarchy"
                || method.starts_with("typeHierarchy/")
            {
                self.hierarchy(method, id, params, uri)?;
            } else if method == "workspace/willRenameFiles" {
                if matches!(
                    self.mode.as_str(),
                    "path_rename_malformed" | "path_rename_timeout" | "path_rename_crash"
                ) && let Some(log) = &self.log
                {
                    append_line(log, &format!("privacy_fixture_exercised:{}", self.mode))?;
                }
                match self.mode.as_str() {
                    "path_rename_null" => wire::reply(id, Value::Null)?,
                    "path_rename_edit" => {
                        let target = params["files"][0]["oldUri"].clone();
                        wire::reply(
                            id,
                            json!({"changes": {
                                target.as_str().expect("rename URI"): [{
                                    "range": {
                                        "start": {"line": 0, "character": 3},
                                        "end": {"line": 0, "character": 11}
                                    },
                                    "newText": "new_name"
                                }]
                            }}),
                        )?
                    }
                    "path_rename_malformed" => wire::reply(
                        id,
                        json!({
                            "changes": concat!(
                                "PRIVATE_RAW_BACKEND_SENTINEL ",
                                "/absolute/PRIVATE_ABSOLUTE_PATH_SENTINEL ",
                                "file:///PRIVATE_EXTERNAL_URI_SENTINEL ",
                                "PRIVATE_REPLACEMENT_CONTENT_SENTINEL"
                            )
                        }),
                    )?,
                    "path_rename_timeout" => std::thread::sleep(Duration::from_secs(30)),
                    "path_rename_crash" => std::process::exit(71),
                    "path_rename_semantic" => self.path_rename_semantic(id, params)?,
                    _ => wire::reply(id, json!({"changes": {}}))?,
                }
            } else if method == "textDocument/references" && self.mode.starts_with("safe_delete_") {
                self.safe_delete_references(id, uri)?;
            } else if method == "experimental/tower/safeDelete" {
                self.safe_delete_cleanup(id, uri)?;
            } else if method == "textDocument/hover"
                && self
                    .process_observation
                    .as_mut()
                    .is_some_and(ProcessObservationState::should_block_hover)
            {
                continue;
            } else {
                self.navigation(method, id, params, uri)?;
            }
        }
        Ok(())
    }

    fn safe_delete_references(&mut self, id: &Value, uri: &str) -> io::Result<()> {
        self.safe_delete_requests += 1;
        let first = self.safe_delete_requests == 1;
        if self.mode == "safe_delete_backend_timeout" {
            std::thread::sleep(Duration::from_secs(30));
            return Ok(());
        }
        if self.mode == "safe_delete_backend_crashed" {
            std::process::exit(71);
        }
        if self.mode == "safe_delete_backend_text_sentinel" {
            return wire::error(id, -32603, "BACKEND_TEXT_SENTINEL_0a42");
        }
        if self.mode == "safe_delete_backend_credential_sentinel" {
            return wire::error(
                id,
                -32603,
                "RAW_SIDECAR_ERROR_SENTINEL CREDENTIAL_SENTINEL_7d91",
            );
        }
        if self.mode == "safe_delete_absolute_path_sentinel" {
            return wire::reply(
                id,
                json!([location(
                    "file:///private/ABSOLUTE_PATH_SENTINEL_5f14.rs",
                    0,
                    3,
                    11
                )]),
            );
        }
        if self.mode == "safe_delete_external_uri_sentinel" {
            return wire::reply(
                id,
                json!([location("file:///external/URI_SENTINEL_39c1.rs", 0, 3, 11)]),
            );
        }
        if self.mode == "safe_delete_workspace_external" {
            return wire::reply(
                id,
                json!([location("file:///outside/workspace.rs", 0, 3, 11)]),
            );
        }
        if self.mode == "safe_delete_symlink_escape" {
            return wire::reply(
                id,
                json!([location(&replace_file_name(uri, "escape.rs"), 0, 3, 11)]),
            );
        }
        if self.mode == "safe_delete_invalid_location"
            || self.mode == "safe_delete_invalid_utf16_position"
        {
            return wire::reply(id, json!([location(uri, 99, 0, 1)]));
        }
        if self.mode == "safe_delete_split_surrogate_position" {
            return wire::reply(id, json!([location(uri, 0, 999, 1000)]));
        }
        if self.mode.ends_with("_once") && first {
            if self.mode == "safe_delete_malformed_once" {
                return wire::reply(id, json!({"not": "locations"}));
            }
            if matches!(
                self.mode.as_str(),
                "safe_delete_unconfigured_once"
                    | "safe_delete_not_renameable_once"
                    | "safe_delete_language_not_configured_once"
            ) {
                return wire::error(id, -32601, "safe-delete fixture capability unavailable");
            }
            return wire::error(id, -32603, "safe-delete fixture failure");
        }
        if matches!(
            self.mode.as_str(),
            "safe_delete_no_cleanup_reference_free" | "safe_delete_reference_free"
        ) {
            return wire::reply(id, json!([]));
        }
        if self.mode == "safe_delete_null_references" {
            return wire::reply(id, Value::Null);
        }
        if matches!(
            self.mode.as_str(),
            "safe_delete_no_cleanup_internal"
                | "safe_delete_no_cleanup_mixed"
                | "safe_delete_no_cleanup_external_same_file"
                | "safe_delete_no_cleanup_crossing"
        ) {
            let text = &self.documents[uri];
            let offset = text.rfind("old_name").expect("fixture has a reference");
            let prefix = &text[..offset];
            let line = prefix.bytes().filter(|byte| *byte == b'\n').count() as u32;
            let column = prefix.rsplit('\n').next().unwrap().encode_utf16().count() as u32;
            let internal = if self.mode == "safe_delete_no_cleanup_crossing" {
                json!({"uri": uri, "range": {"start": {"line": 0, "character": 3}, "end": {"line": 1, "character": 4}}})
            } else {
                location(uri, line, column, column + 8)
            };
            let mut references = vec![internal];
            if self.mode == "safe_delete_no_cleanup_mixed" {
                references.push(location(&replace_file_name(uri, "consumer.rs"), 0, 0, 8));
            }
            return wire::reply(id, json!(references));
        }
        if self.mode == "safe_delete_no_cleanup_with_references" {
            return wire::reply(
                id,
                json!([location(&replace_file_name(uri, "consumer.rs"), 0, 0, 8)]),
            );
        }
        let reference = if matches!(
            self.mode.as_str(),
            "safe_delete_complete"
                | "safe_delete_complete_triple"
                | "safe_delete_private_replacement"
        ) {
            location(
                &replace_file_name(
                    uri,
                    if self.mode == "safe_delete_complete_triple" {
                        "b.rs"
                    } else {
                        "consumer.rs"
                    },
                ),
                0,
                14,
                22,
            )
        } else if self.mode == "safe_delete_unicode" {
            location(&replace_file_name(uri, "consumer.rs"), 0, 29, 37)
        } else {
            location(uri, 0, 3, 11)
        };
        if self.mode == "safe_delete_complete_triple" {
            return wire::reply(
                id,
                json!([
                    reference,
                    location(&replace_file_name(uri, "c.rs"), 0, 13, 19)
                ]),
            );
        }
        wire::reply(id, json!([reference]))
    }

    fn safe_delete_cleanup(&mut self, id: &Value, uri: &str) -> io::Result<()> {
        if self.mode == "safe_delete_malformed_response" {
            return wire::reply(
                id,
                json!({"coverage": "complete", "edit": [], "extra": true}),
            );
        }
        let coverage = if matches!(
            self.mode.as_str(),
            "safe_delete_incomplete" | "safe_delete_private_replacement"
        ) {
            "incomplete"
        } else {
            "complete"
        };
        let changes = if self.mode == "safe_delete_complete" {
            json!({replace_file_name(uri, "consumer.rs"): [{
                "range": {"start": {"line": 0, "character": 14}, "end": {"line": 0, "character": 22}},
                "newText": ""
            }]})
        } else if self.mode == "safe_delete_complete_triple" {
            json!({
                replace_file_name(uri, "b.rs"): [{
                    "range": {"start": {"line": 0, "character": 14}, "end": {"line": 0, "character": 22}},
                    "newText": ""
                }],
                replace_file_name(uri, "c.rs"): [{
                    "range": {"start": {"line": 0, "character": 13}, "end": {"line": 0, "character": 19}},
                    "newText": ""
                }]
            })
        } else if self.mode == "safe_delete_private_replacement" {
            json!({replace_file_name(uri, "consumer.rs"): [{
                "range": {"start": {"line": 0, "character": 14}, "end": {"line": 0, "character": 22}},
                "newText": "REPLACEMENT_SENTINEL_fa81"
            }]})
        } else if self.mode == "safe_delete_unicode" {
            json!({replace_file_name(uri, "consumer.rs"): [{
                "range": {"start": {"line": 0, "character": 29}, "end": {"line": 0, "character": 37}},
                "newText": ""
            }]})
        } else {
            json!({})
        };
        wire::reply(
            id,
            json!({"coverage": coverage, "edit": {"changes": changes}}),
        )
    }
}

fn location(uri: &str, line: u32, start: u32, end: u32) -> Value {
    json!({
        "uri": uri,
        "range": {
            "start": {"line": line, "character": start},
            "end": {"line": line, "character": end}
        }
    })
}

fn replace_file_name(uri: &str, name: &str) -> String {
    uri.rsplit_once('/')
        .map(|(parent, _)| format!("{parent}/{name}"))
        .unwrap_or_else(|| uri.to_owned())
}

// Emit a complete record in one write so concurrent test readers never observe
// the fragments produced by formatting a JSON Value directly into a File.
fn append_line(path: impl AsRef<std::path::Path>, line: &str) -> io::Result<()> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(format!("{line}\n").as_bytes())
}

// Closing the pipe's read end while keeping the process alive distinguishes
// transport failure from process exit in the host's error classifier.
#[cfg(unix)]
fn disconnect_stdin() -> io::Result<()> {
    rustix::stdio::dup2_stdin(std::fs::File::open("/dev/null")?)?;
    Ok(())
}

#[cfg(not(unix))]
fn disconnect_stdin() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "pipe disconnection fixture requires Unix",
    ))
}

fn run() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let mode = args
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "expected fixture mode"))?;
    if mode == PROCESS_OBSERVATION_HELPER_MODE {
        return run_process_observation_helper(
            args.next().as_deref() == Some(TERM_RESISTANT_HELPER_ARGUMENT),
        );
    }
    validate_process_observation_mode(&mode)?;
    let log = args.next().filter(|value| value != "-").map(PathBuf::from);
    if let Some(pids) = args.next().filter(|value| value != "-") {
        append_line(pids, &std::process::id().to_string())?;
    }
    let release = args.next().filter(|value| value != "-").map(PathBuf::from);
    let dispatch_profile = mode.starts_with("dispatch_");
    let diagnostics_mode = if mode.starts_with("diagnostics_") {
        DiagnosticsMode::from_fixture_mode(&mode)
    } else {
        None
    };
    let process_observation = ProcessObservationMode::from_fixture_mode(&mode)
        .map(|mode| ProcessObservationState::new(mode, log.as_ref()))
        .transpose()?;
    Server {
        mode,
        diagnostics_mode,
        dispatch_profile,
        log,
        documents: HashMap::new(),
        safe_delete_requests: 0,
        release,
        diagnostics_published: false,
        process_observation,
    }
    .run()
}

fn main() {
    if let Err(error) = run() {
        eprintln!("fixture_lsp_server: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::io::{self, BufReader, Write};
    use std::path::PathBuf;
    use std::process::{Child, ChildStdin, Command, ExitStatus, Output, Stdio};
    use std::sync::mpsc::{self, Receiver};
    use std::sync::{Mutex, PoisonError};
    use std::thread::JoinHandle;
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};
    use tempfile::TempDir;

    #[cfg(unix)]
    use rustix::process::{Pid, Signal, kill_process, test_kill_process};

    use super::{
        BLOCK_FIRST_HOVER_MARKER, DiagnosticsMode, InitializeLifecycleAction,
        InitializeLifecycleMode, ProcessObservationMode, Server, validate_process_observation_mode,
        wire,
    };

    const PROCESS_EVENT_TIMEOUT: Duration = Duration::from_secs(2);

    static SPAWN_LOCK: Mutex<()> = Mutex::new(());

    /// Spawn a fixture while no other test in this binary is spawning.
    ///
    /// A child forked by a concurrent test inherits every descriptor the test
    /// process holds at that instant, including the read end of a pipe that
    /// another `spawn` has created but not yet closed in the parent. Until that
    /// sibling reaches `exec`, the pipe still has a reader, so a fixture that
    /// disconnects its stdin is not observed as closed. `Command::spawn` returns
    /// only after the child has exec'd, so serializing spawns guarantees that
    /// the fixture is the only holder of its stdin read end once `spawn` returns.
    fn spawn_exclusively(command: &mut Command) -> io::Result<Child> {
        let _guard = SPAWN_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        command.spawn()
    }

    struct InitializationLifecycleFixture {
        child: Option<Child>,
        stdin: Option<ChildStdin>,
        responses: Receiver<Value>,
        response_reader: Option<JoinHandle<()>>,
        _workspace: TempDir,
        log: PathBuf,
    }

    impl InitializationLifecycleFixture {
        fn spawn(mode: &str, logged: bool) -> Self {
            let workspace = tempfile::tempdir().expect("create initialization lifecycle workspace");
            let log = workspace.path().join("initialization-lifecycle.jsonl");
            let mut command = Command::new(fixture_lsp_server::binary_path());
            command
                .arg(mode)
                .arg(if logged {
                    log.as_os_str()
                } else {
                    std::ffi::OsStr::new("-")
                })
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let mut child =
                spawn_exclusively(&mut command).expect("spawn initialization lifecycle fixture");
            let stdin = child.stdin.take().expect("fixture stdin");
            let stdout = child.stdout.take().expect("fixture stdout");
            let (response_tx, responses) = mpsc::channel();
            let response_reader = std::thread::spawn(move || {
                let mut stdout = BufReader::new(stdout);
                while let Ok(Some(message)) = wire::read(&mut stdout) {
                    if response_tx.send(message).is_err() {
                        break;
                    }
                }
            });
            Self {
                child: Some(child),
                stdin: Some(stdin),
                responses,
                response_reader: Some(response_reader),
                _workspace: workspace,
                log,
            }
        }

        fn pid(&self) -> u32 {
            self.child.as_ref().expect("live fixture child").id()
        }

        fn trace_path(&self) -> PathBuf {
            PathBuf::from(format!("{}.trace", self.log.display()))
        }

        fn send(&mut self, message: &Value) -> io::Result<()> {
            let body = serde_json::to_vec(message)?;
            let stdin = self.stdin.as_mut().expect("live fixture stdin");
            write!(stdin, "Content-Length: {}\r\n\r\n", body.len())?;
            stdin.write_all(&body)?;
            stdin.flush()
        }

        fn wait_for_response(&self) -> Value {
            self.responses
                .recv_timeout(PROCESS_EVENT_TIMEOUT)
                .expect("fixture must flush its initialize response")
        }

        fn status_within(&mut self, timeout: Duration) -> Option<ExitStatus> {
            let deadline = Instant::now() + timeout;
            loop {
                if let Some(status) = self
                    .child
                    .as_mut()
                    .expect("live fixture child")
                    .try_wait()
                    .expect("query fixture status")
                {
                    return Some(status);
                }
                if Instant::now() >= deadline {
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }

        fn trace_records(&self) -> Vec<Value> {
            let Ok(contents) = fs::read_to_string(self.trace_path()) else {
                return Vec::new();
            };
            contents
                .lines()
                .map(|line| serde_json::from_str(line).expect("valid lifecycle trace record"))
                .collect()
        }

        fn wait_for_trace_records(&self, expected_count: usize) -> Vec<Value> {
            let deadline = Instant::now() + PROCESS_EVENT_TIMEOUT;
            loop {
                let records = self.trace_records();
                if records.len() == expected_count || Instant::now() >= deadline {
                    return records;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }

        fn terminate_and_reap(&mut self) {
            self.stdin.take();
            let child = self.child.as_mut().expect("live fixture child");
            if child.try_wait().expect("query fixture status").is_none() {
                child.kill().expect("terminate lifecycle fixture");
                child.wait().expect("reap lifecycle fixture");
            }
        }
    }

    impl Drop for InitializationLifecycleFixture {
        fn drop(&mut self) {
            self.stdin.take();
            if let Some(child) = self.child.as_mut()
                && child.try_wait().ok().flatten().is_none()
            {
                let _ = child.kill();
                let _ = child.wait();
            }
            if let Some(reader) = self.response_reader.take() {
                let _ = reader.join();
            }
        }
    }

    struct ProcessObservationFixture {
        child: Option<Child>,
        stdin: Option<ChildStdin>,
        workspace: TempDir,
        log: PathBuf,
        helper_pids: Vec<u32>,
        responses: Receiver<Value>,
        response_reader: Option<JoinHandle<()>>,
        public_responses: Vec<Value>,
    }

    impl ProcessObservationFixture {
        fn spawn(mode: &str) -> Self {
            Self::spawn_internal(mode, false, false, None, None)
        }

        fn spawn_with_blocked_hover(mode: &str) -> Self {
            Self::spawn_internal(mode, true, false, None, None)
        }

        fn spawn_without_external_runtime(mode: &str) -> Self {
            Self::spawn_internal(mode, false, true, None, None)
        }

        fn spawn_with_private_input(
            mode: &str,
            command_argument: Option<&str>,
            environment_value: Option<&str>,
        ) -> Self {
            Self::spawn_internal(mode, false, false, command_argument, environment_value)
        }

        fn spawn_internal(
            mode: &str,
            block_first_hover: bool,
            restrict_executable_path: bool,
            command_argument: Option<&str>,
            environment_value: Option<&str>,
        ) -> Self {
            let workspace = tempfile::tempdir().expect("create process observation workspace");
            let tower = workspace.path().join(".tower");
            fs::create_dir(&tower).expect("create excluded fixture directory");
            if block_first_hover {
                fs::write(tower.join(BLOCK_FIRST_HOVER_MARKER), b"")
                    .expect("create blocked-hover marker");
            }
            let log = tower.join("process-observation.jsonl");
            let mut command = Command::new(fixture_lsp_server::binary_path());
            command
                .arg(mode)
                .arg(&log)
                .arg("-")
                .current_dir(workspace.path())
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            if let Some(command_argument) = command_argument {
                command.arg(command_argument);
            }
            if let Some(environment_value) = environment_value {
                command.env("FIXTURE_PROCESS_OBSERVATION_PRIVATE", environment_value);
            }
            if restrict_executable_path {
                command.env("PATH", "");
            }
            let mut child =
                spawn_exclusively(&mut command).expect("spawn process observation fixture");
            let stdin = child.stdin.take().expect("fixture stdin");
            let stdout = child.stdout.take().expect("fixture stdout");
            let (response_tx, responses) = mpsc::channel();
            let response_reader = std::thread::spawn(move || {
                let mut stdout = BufReader::new(stdout);
                while let Ok(Some(message)) = wire::read(&mut stdout) {
                    if response_tx.send(message).is_err() {
                        break;
                    }
                }
            });
            Self {
                child: Some(child),
                stdin: Some(stdin),
                workspace,
                log,
                helper_pids: Vec::new(),
                responses,
                response_reader: Some(response_reader),
                public_responses: Vec::new(),
            }
        }

        fn pid(&self) -> u32 {
            self.child.as_ref().expect("live fixture child").id()
        }

        fn trace_path(&self) -> PathBuf {
            PathBuf::from(format!("{}.trace", self.log.display()))
        }

        fn send(&mut self, message: Value) {
            let body = serde_json::to_vec(&message).expect("serialize LSP message");
            let stdin = self.stdin.as_mut().expect("live fixture stdin");
            write!(stdin, "Content-Length: {}\r\n\r\n", body.len()).expect("write LSP header");
            stdin.write_all(&body).expect("write LSP body");
            stdin.flush().expect("flush LSP message");
        }

        fn initialize(&mut self, root: &str) {
            self.send(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"rootUri": root},
            }));
            self.send(json!({
                "jsonrpc": "2.0",
                "method": "initialized",
                "params": {},
            }));
        }

        fn records(&self) -> Vec<Value> {
            let path = self.trace_path();
            let Ok(contents) = fs::read_to_string(path) else {
                return Vec::new();
            };
            contents
                .lines()
                .map(|line| serde_json::from_str(line).expect("valid process observation record"))
                .collect()
        }

        fn track_recorded_helper_pids(&mut self) {
            for helper_pid in self
                .records()
                .into_iter()
                .filter_map(|record| record["helper_pid"].as_u64())
                .filter_map(|pid| u32::try_from(pid).ok())
            {
                if !self.helper_pids.contains(&helper_pid) {
                    self.helper_pids.push(helper_pid);
                }
            }
        }

        fn wait_for_event(&mut self, event: &str) -> Value {
            let deadline = Instant::now() + PROCESS_EVENT_TIMEOUT;
            while Instant::now() < deadline {
                if let Some(record) = self
                    .records()
                    .into_iter()
                    .find(|record| record["event"] == event)
                {
                    if let Some(helper_pid) = record["helper_pid"].as_u64() {
                        let helper_pid = u32::try_from(helper_pid).expect("helper PID fits u32");
                        if !self.helper_pids.contains(&helper_pid) {
                            self.helper_pids.push(helper_pid);
                        }
                    }
                    return record;
                }
                if let Some(status) = self
                    .child
                    .as_mut()
                    .expect("live fixture child")
                    .try_wait()
                    .expect("query fixture status")
                {
                    panic!("fixture exited with {status} before `{event}`");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            panic!(
                "fixture did not emit `{event}` within {PROCESS_EVENT_TIMEOUT:?}: {:?}",
                self.records()
            );
        }

        fn wait_for_response(&mut self, id: u64, timeout: Duration) -> Option<Value> {
            let deadline = Instant::now() + timeout;
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return None;
                }
                let Ok(response) = self.responses.recv_timeout(remaining) else {
                    return None;
                };
                let is_match = response["id"] == id;
                self.public_responses.push(response.clone());
                if is_match {
                    return Some(response);
                }
            }
        }

        fn hover(&mut self, id: u64) {
            self.send(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "textDocument/hover",
                "params": {
                    "textDocument": {"uri": "file:///helper-reaping/src/lib.rs"},
                    "position": {"line": 0, "character": 0},
                },
            }));
        }

        fn finish(mut self) -> (Output, Vec<Value>, Vec<Value>) {
            self.send(json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "shutdown",
                "params": null,
            }));
            self.send(json!({
                "jsonrpc": "2.0",
                "method": "exit",
                "params": null,
            }));
            self.stdin.take();
            let output = self
                .child
                .take()
                .expect("live fixture child")
                .wait_with_output()
                .expect("wait for fixture shutdown");
            if let Some(reader) = self.response_reader.take() {
                reader.join().expect("join fixture response reader");
            }
            self.public_responses.extend(self.responses.try_iter());
            let records = self.records();
            (output, records, std::mem::take(&mut self.public_responses))
        }
    }

    impl Drop for ProcessObservationFixture {
        fn drop(&mut self) {
            self.track_recorded_helper_pids();
            for pid in &self.helper_pids {
                let _ = try_signal_process(*pid, Signal::KILL);
            }
            if let Some(child) = self.child.as_mut() {
                let _ = child.kill();
                let _ = child.wait();
            }
            if let Some(reader) = self.response_reader.take() {
                let _ = reader.join();
            }
            let deadline = Instant::now() + PROCESS_EVENT_TIMEOUT;
            while Instant::now() < deadline
                && self.helper_pids.iter().any(|pid| process_is_running(*pid))
            {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }

    #[cfg(unix)]
    fn try_signal_process(pid: u32, signal: Signal) -> io::Result<()> {
        let pid = Pid::from_raw(pid as i32).expect("process PID is nonzero");
        kill_process(pid, signal).map_err(Into::into)
    }

    #[cfg(unix)]
    fn signal_process(pid: u32, signal: Signal) {
        try_signal_process(pid, signal).expect("signal must reach process");
    }

    #[cfg(unix)]
    fn process_is_running(pid: u32) -> bool {
        Pid::from_raw(pid as i32).is_some_and(|pid| test_kill_process(pid).is_ok())
    }

    fn wait_for_process_exit(pid: u32) {
        let deadline = Instant::now() + PROCESS_EVENT_TIMEOUT;
        while Instant::now() < deadline {
            if !process_is_running(pid) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("process {pid} was not reaped within {PROCESS_EVENT_TIMEOUT:?}");
    }

    fn terminate_process(pid: u32) {
        if process_is_running(pid) {
            signal_process(pid, Signal::KILL);
            wait_for_process_exit(pid);
        }
    }

    fn expected_record_fields() -> BTreeSet<&'static str> {
        BTreeSet::from([
            "event",
            "helper_pid",
            "initialization_root",
            "pid",
            "working_directory",
        ])
    }

    #[test]
    fn process_observation_modes_map_exactly_and_reject_unknown_modes() {
        let mode = "process_observation_unknown";
        let error = validate_process_observation_mode(mode)
            .expect_err("unsupported process observation mode must fail validation");
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            error.to_string(),
            format!("unsupported process observation mode: {mode}")
        );
        let output = spawn_exclusively(
            Command::new(fixture_lsp_server::binary_path())
                .arg(mode)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        )
        .and_then(Child::wait_with_output)
        .expect("run unsupported observation mode");
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(
            String::from_utf8(output.stderr).expect("fixture stderr is UTF-8"),
            format!("fixture_lsp_server: unsupported process observation mode: {mode}\n")
        );

        let cases = [
            ("process_observation", ProcessObservationMode::Observe),
            (
                "process_observation_with_helper",
                ProcessObservationMode::Helper,
            ),
            (
                "process_observation_with_term_resistant_helper",
                ProcessObservationMode::TermResistantHelper,
            ),
        ];
        for (mode, expected) in cases {
            assert_eq!(
                ProcessObservationMode::from_fixture_mode(mode),
                Some(expected)
            );
        }

        assert_eq!(ProcessObservationMode::from_fixture_mode(mode), None);
    }

    #[test]
    fn process_observation_records_include_roots_working_directory_and_process_roles() {
        let mut fixture = ProcessObservationFixture::spawn("process_observation_with_helper");
        let direct_pid = fixture.pid();
        let ready = fixture.wait_for_event("ready");
        assert_eq!(fixture.records().first(), Some(&ready));
        assert_eq!(ready["pid"], direct_pid);
        assert_eq!(ready["helper_pid"], Value::Null);
        assert_eq!(ready["initialization_root"], Value::Null);

        let root = "file:///workspace-root-observation";
        fixture.initialize(root);
        let initialized = fixture.wait_for_event("initialized");
        assert_eq!(initialized["initialization_root"], root);
        assert_eq!(
            initialized["working_directory"],
            fs::canonicalize(fixture.workspace.path())
                .expect("canonical fixture working directory")
                .to_string_lossy()
                .as_ref()
        );

        let helper_started = fixture.wait_for_event("helper_started");
        assert_eq!(helper_started["pid"], direct_pid);
        let helper_pid = helper_started["helper_pid"]
            .as_u64()
            .expect("helper_started carries helper PID");
        assert_ne!(helper_pid, u64::from(direct_pid));

        let (output, records, _) = fixture.finish();
        assert!(
            output.status.success(),
            "fixture shutdown failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(records.iter().any(|record| record["event"] == "shutdown"));
    }

    #[test]
    fn process_observation_helpers_are_deterministically_reaped() {
        for (mode, resists_term, block_first_hover) in [
            ("process_observation_with_helper", false, false),
            (
                "process_observation_with_term_resistant_helper",
                true,
                false,
            ),
            ("process_observation_with_term_resistant_helper", true, true),
        ] {
            let mut fixture = if block_first_hover {
                ProcessObservationFixture::spawn_with_blocked_hover(mode)
            } else {
                ProcessObservationFixture::spawn(mode)
            };
            fixture.wait_for_event("ready");
            fixture.initialize("file:///helper-reaping");
            let helper = fixture.wait_for_event("helper_started");
            let helper_pid = u32::try_from(helper["helper_pid"].as_u64().unwrap()).unwrap();
            assert!(process_is_running(helper_pid));

            fixture.hover(9);
            let first_hover =
                fixture.wait_for_response(9, PROCESS_EVENT_TIMEOUT + Duration::from_millis(250));
            if block_first_hover {
                assert!(
                    first_hover.is_none(),
                    "blocked-hover marker must withhold the first hover after initialization and helper readiness"
                );
                fixture.hover(10);
                assert!(
                    fixture
                        .wait_for_response(10, PROCESS_EVENT_TIMEOUT)
                        .is_some(),
                    "blocked-hover marker must withhold only the first hover"
                );
            } else {
                assert!(
                    first_hover.is_some(),
                    "fixture without the blocked-hover marker must answer the first hover"
                );
            }

            signal_process(helper_pid, Signal::TERM);
            if resists_term {
                std::thread::sleep(Duration::from_millis(100));
                assert!(
                    process_is_running(helper_pid),
                    "TERM-resistant helper must remain available for escalation"
                );
                terminate_process(helper_pid);
            } else {
                wait_for_process_exit(helper_pid);
            }
            assert!(
                !process_is_running(helper_pid),
                "helper must be reaped while its fixture owner is still alive"
            );

            let (output, _, _) = fixture.finish();
            assert!(
                output.status.success(),
                "{mode} fixture must shut down cleanly"
            );
        }
    }

    #[test]
    fn process_observation_guard_reaps_unobserved_helpers() {
        let mut fixture = ProcessObservationFixture::spawn("process_observation_with_helper");
        fixture.wait_for_event("ready");
        fixture.initialize("file:///unobserved-helper-reaping");

        let deadline = Instant::now() + PROCESS_EVENT_TIMEOUT;
        let helper_pid = loop {
            if let Some(pid) = fixture
                .records()
                .into_iter()
                .find(|record| record["event"] == "helper_started")
                .and_then(|record| record["helper_pid"].as_u64())
                .and_then(|pid| u32::try_from(pid).ok())
            {
                break pid;
            }
            assert!(
                Instant::now() < deadline,
                "fixture must record the helper before the process-event timeout"
            );
            std::thread::sleep(Duration::from_millis(10));
        };
        assert!(fixture.helper_pids.is_empty());

        drop(fixture);
        let leaked = process_is_running(helper_pid);
        if leaked {
            terminate_process(helper_pid);
        }
        assert!(
            !leaked,
            "the fixture guard must reap helpers even before a test explicitly observes their PID"
        );
    }

    #[test]
    fn process_observation_helper_uses_only_the_native_fixture_binary() {
        let mut fixture = ProcessObservationFixture::spawn_without_external_runtime(
            "process_observation_with_helper",
        );
        fixture.wait_for_event("ready");
        fixture.initialize("file:///native-helper");
        let helper = fixture.wait_for_event("helper_started");
        assert!(helper["helper_pid"].as_u64().is_some());
        let (output, _, _) = fixture.finish();
        assert!(output.status.success());
    }

    #[test]
    fn process_observation_records_exclude_document_and_environment_data() {
        const DOCUMENT_SENTINEL: &str = "PRIVATE_DOCUMENT_CONTENT_154";
        const COMMAND_SENTINEL: &str = "PRIVATE_COMMAND_ARGUMENT_154";
        const ENVIRONMENT_SENTINEL: &str = "PRIVATE_ENVIRONMENT_VALUE_154";

        let mut fixture = ProcessObservationFixture::spawn_with_private_input(
            "process_observation",
            Some(COMMAND_SENTINEL),
            Some(ENVIRONMENT_SENTINEL),
        );
        fixture.wait_for_event("ready");
        fixture.initialize("file:///privacy-observation-root");
        fixture.wait_for_event("initialized");
        assert!(
            fixture
                .trace_path()
                .starts_with(fixture.workspace.path().join(".tower")),
            "process observation evidence must stay under the excluded .tower directory"
        );
        fixture.send(json!({
            "jsonrpc": "2.0",
            "method": "textDocument/didOpen",
            "params": {
                "textDocument": {
                    "uri": "file:///privacy-observation-root/private.rs",
                    "languageId": "rust",
                    "version": 1,
                    "text": DOCUMENT_SENTINEL,
                }
            },
        }));

        let (output, records, public_responses) = fixture.finish();
        assert!(output.status.success());
        assert!(!records.is_empty());
        for record in &records {
            let fields = record
                .as_object()
                .expect("process observation is a JSON object")
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            assert_eq!(fields, expected_record_fields());
        }
        let evidence = format!(
            "{}\n{}\n{}",
            serde_json::to_string(&records).expect("serialize observed records"),
            serde_json::to_string(&public_responses).expect("serialize public responses"),
            String::from_utf8_lossy(&output.stderr)
        );
        for sentinel in [DOCUMENT_SENTINEL, COMMAND_SENTINEL, ENVIRONMENT_SENTINEL] {
            assert!(!evidence.contains(sentinel), "fixture leaked {sentinel}");
        }
    }

    #[test]
    fn diagnostics_modes_map_exactly_and_reject_unknown_modes() {
        let cases = [
            ("diagnostics_push_empty", DiagnosticsMode::PushEmpty),
            ("diagnostics_push_nonempty", DiagnosticsMode::PushNonempty),
            ("diagnostics_push_absent", DiagnosticsMode::PushAbsent),
            ("diagnostics_pull_full", DiagnosticsMode::PullFull),
            ("diagnostics_pull_timeout", DiagnosticsMode::PullTimeout),
            ("diagnostics_pull_unchanged", DiagnosticsMode::PullUnchanged),
            ("diagnostics_by_content", DiagnosticsMode::ByContent),
            ("diagnostics_released", DiagnosticsMode::Released),
        ];

        for (mode, expected) in cases {
            assert_eq!(DiagnosticsMode::from_fixture_mode(mode), Some(expected));
        }
        assert_eq!(
            DiagnosticsMode::from_fixture_mode("diagnostics_unknown"),
            None
        );
        assert_eq!(DiagnosticsMode::from_fixture_mode("normal"), None);
    }

    #[test]
    fn only_pull_diagnostics_modes_advertise_diagnostic_provider() {
        let cases = [
            ("diagnostics_push_empty", false),
            ("diagnostics_push_nonempty", false),
            ("diagnostics_push_once", false),
            ("diagnostics_push_absent", false),
            ("diagnostics_pull_full", true),
            ("diagnostics_pull_timeout", true),
            ("diagnostics_pull_unchanged", true),
            ("diagnostics_by_content", false),
            ("diagnostics_released", false),
        ];

        for (mode, advertises_pull_diagnostics) in cases {
            let server = Server {
                mode: mode.to_owned(),
                diagnostics_mode: DiagnosticsMode::from_fixture_mode(mode),
                dispatch_profile: false,
                log: None,
                documents: Default::default(),
                safe_delete_requests: 0,
                release: None,
                diagnostics_published: false,
                process_observation: None,
            };
            assert_eq!(
                server.capabilities().get("diagnosticProvider").is_some(),
                advertises_pull_diagnostics,
                "{mode} diagnosticProvider advertisement"
            );
        }
    }

    fn initialization_lifecycle_cases() -> [(&'static str, InitializeLifecycleMode); 3] {
        [
            (
                "server_transport_error",
                InitializeLifecycleMode::ServerTransportError,
            ),
            (
                "initialized_notification_crash",
                InitializeLifecycleMode::InitializedNotificationCrash,
            ),
            (
                "initialized_notification_timeout",
                InitializeLifecycleMode::InitializedNotificationTimeout,
            ),
        ]
    }

    fn assert_initialization_failure_mode(
        mode: &str,
        lifecycle: InitializeLifecycleMode,
        logged: bool,
    ) {
        let mut actions = Vec::new();
        Server::run_initialize_lifecycle(lifecycle, logged, |action| {
            actions.push(action);
            Ok(())
        })
        .expect("lifecycle action dispatch");
        let mut expected = Vec::new();
        if mode == "initialized_notification_timeout" {
            expected.push(InitializeLifecycleAction::Wait(Duration::from_millis(750)));
        }
        expected.extend([
            InitializeLifecycleAction::DisconnectStdin,
            InitializeLifecycleAction::ReplyAndFlush,
        ]);
        if logged {
            expected.push(InitializeLifecycleAction::RecordFlushMarker);
        }
        expected.push(if mode == "initialized_notification_crash" {
            InitializeLifecycleAction::ExitWithFailure
        } else {
            InitializeLifecycleAction::KeepStdoutOpen
        });
        assert_eq!(actions, expected, "{mode} lifecycle ordering");

        let mut fixture = InitializationLifecycleFixture::spawn(mode, logged);
        let pid = fixture.pid();
        fixture
            .send(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"rootUri": "file:///private-root-must-not-be-logged"},
            }))
            .expect("send initialize request");

        let response = fixture.wait_for_response();
        assert_eq!(response["id"], 1, "{mode} initialize response id");
        assert!(
            response["result"]["capabilities"]["diagnosticProvider"].is_object(),
            "{mode} must advertise diagnosticProvider"
        );
        let input_error = fixture
            .send(&json!({
                "jsonrpc": "2.0",
                "method": "initialized",
                "params": {},
            }))
            .expect_err("fixture must close its input before flushing initialize");
        assert_eq!(input_error.kind(), io::ErrorKind::BrokenPipe, "{mode}");

        match lifecycle {
            InitializeLifecycleMode::InitializedNotificationCrash => {
                let status = fixture
                    .status_within(Duration::from_millis(500))
                    .expect("crash fixture must exit after flushing initialize");
                assert_eq!(status.code(), Some(1));
            }
            InitializeLifecycleMode::InitializedNotificationTimeout => {
                assert!(
                    fixture.status_within(Duration::from_millis(100)).is_none(),
                    "timeout fixture must keep stdout open after replying"
                );
            }
            InitializeLifecycleMode::ServerTransportError => assert!(
                fixture.status_within(Duration::from_millis(550)).is_none(),
                "transport fixture must keep stdout open beyond reader grace"
            ),
        }

        fixture.terminate_and_reap();
        let records = fixture.wait_for_trace_records(usize::from(logged));
        if logged {
            assert_eq!(records.len(), 1, "{mode} final marker count");
            assert_eq!(
                records[0],
                json!({
                    "event": "initializeResponseFlushed",
                    "pid": pid,
                    "mode": mode,
                }),
                "{mode} final marker payload"
            );
        } else {
            assert!(
                records.is_empty(),
                "{mode} must not record an unconfigured marker"
            );
            assert!(
                !fixture.trace_path().exists(),
                "{mode} must not create an unconfigured trace"
            );
        }
    }

    #[test]
    fn initialization_failure_modes_close_input_before_publishing_the_initialize_response() {
        let cases = initialization_lifecycle_cases();

        for (mode, expected) in cases {
            assert_eq!(
                InitializeLifecycleMode::from_fixture_mode(mode),
                Some(expected)
            );
        }
        assert_eq!(
            InitializeLifecycleMode::InitializedNotificationTimeout.pre_response_delay(),
            Some(Duration::from_millis(750))
        );
        assert_eq!(
            InitializeLifecycleMode::InitializedNotificationCrash.pre_response_delay(),
            None
        );
        assert_eq!(
            InitializeLifecycleMode::ServerTransportError.pre_response_delay(),
            None
        );
        assert_eq!(
            InitializeLifecycleMode::from_fixture_mode("initialized_notification_unknown"),
            None
        );

        for (mode, lifecycle) in cases {
            for logged in [false, true] {
                assert_initialization_failure_mode(mode, lifecycle, logged);
            }
        }
    }
}
