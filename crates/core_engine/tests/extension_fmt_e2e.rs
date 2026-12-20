//! End-to-end integration tests for the `fmt` native extension.
//!
//! # What this verifies
//!
//! - **EV1**: `event/fileChanged` delivers → `requestFormat` called with that path.
//! - **EV2**: A `.tmp_write` path is NOT forwarded to `requestFormat`.
//! - **T1**: `format` tool with `{"path":"x"}` → a one-file request count.
//! - **T2**: `format` tool with `{}` → lists files and enqueues each, returns
//!   aggregated counts.
//! - **Stress**: Concurrent-spawn stress (≥ 20 iterations) to prove no
//!   hazard-#2 deadlock.
//!
//! # Host capability doubles
//!
//! A `RecordingFormatQueue` is injected via `HostDeps` in the
//! `SidecarHostAdapter`-driven tests. It records every enqueued path and always
//! returns `Accepted`.
//!
//! The raw-protocol (JSON-RPC level) tests drive the binary directly so they
//! can control both the inbound frames and the host-call responses.

#![allow(clippy::pedantic)]

use std::fs;
use std::io::{BufRead, BufReader, Read as _, Write};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::{Arc, Condvar, Mutex, RwLock, mpsc};
use std::time::{Duration, Instant};

use core_engine::adapters::extension::host_deps::UnsupportedApplyEditsHost;
use core_engine::adapters::extension::{HostDeps, SidecarHostAdapter};
use core_engine::adapters::formatter::{EnqueueResult, FormatQueuePort, NoOpFormatQueue};
use core_engine::adapters::mcp::ToolRegistry;
use core_engine::adapters::mcp::diagnostics::NoOpDiagnosticsReader;
use core_engine::adapters::mcp::extension_merged_registry::ExtensionMergedRegistry;
use core_engine::adapters::mcp::lsp_tools::SubscriptionRegistry;
use core_engine::adapters::mcp::native_tools::EngineState;
use core_engine::adapters::mcp::rmcp_server::TowerMcpHandler;
use core_engine::adapters::{InMemoryAstIndex, InMemoryFs, InMemoryStorage};
use core_engine::domain::extension_host::ExtensionRegistry;
use core_engine::ports::{ExtensionHostPort, FileSystemPort};
use extension_protocol::manifest::{Activation, CapabilitiesSection, EventsSection};
use extension_protocol::{Event, ExtensionManifest};
use rmcp::model::CallToolRequestParams;

const TEST_TIMEOUT: Duration = Duration::from_secs(15);

/// A direct formatter-sidecar driver whose protocol and exit waits are bounded.
/// Dropping an armed driver always kills and reaps its child, so failed assertions
/// cannot leave a stress-test sidecar running.
struct RawFmtChild {
    child: Child,
    stdin: Option<ChildStdin>,
    frames: mpsc::Receiver<Result<String, String>>,
    exited: bool,
}

impl RawFmtChild {
    fn spawn(bin: &str) -> Self {
        let mut child = Command::new(bin)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn formatter sidecar");
        let stdin = child.stdin.take().expect("formatter sidecar stdin");
        let stdout = child.stdout.take().expect("formatter sidecar stdout");
        let (sender, frames) = mpsc::channel();
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            loop {
                let mut line = String::new();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) if sender.send(Ok(line)).is_err() => break,
                    Ok(_) => {}
                    Err(error) => {
                        let _ = sender.send(Err(error.to_string()));
                        break;
                    }
                }
            }
        });
        Self {
            child,
            stdin: Some(stdin),
            frames,
            exited: false,
        }
    }

    fn write_frame(&mut self, frame: serde_json::Value) {
        let stdin = self
            .stdin
            .as_mut()
            .expect("formatter sidecar stdin remains open");
        let frame = serde_json::to_string(&frame).expect("serialize formatter frame");
        stdin
            .write_all(frame.as_bytes())
            .expect("write formatter frame");
        stdin.write_all(b"\n").expect("write formatter newline");
        stdin.flush().expect("flush formatter frame");
    }

    fn read_frame_bounded(&self, expected: &str) -> serde_json::Value {
        let line = match self.frames.recv_timeout(TEST_TIMEOUT) {
            Ok(Ok(line)) => line,
            Ok(Err(error)) => panic!("formatter sidecar read failed before {expected}: {error}"),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!("formatter sidecar did not emit {expected} before protocol deadline")
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!("formatter sidecar stdout closed before {expected}")
            }
        };
        serde_json::from_str(line.trim()).expect("valid formatter JSON frame")
    }

    fn wait_for_successful_exit(&mut self, timeout: Duration) -> ExitStatus {
        self.stdin.take();
        let deadline = Instant::now() + timeout;
        loop {
            match self.child.try_wait().expect("poll formatter sidecar exit") {
                Some(status) => {
                    self.exited = true;
                    assert!(
                        status.success(),
                        "formatter sidecar shutdown must succeed: {status}"
                    );
                    return status;
                }
                None if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
                None => {
                    self.child
                        .kill()
                        .expect("kill formatter sidecar after shutdown deadline");
                    let _ = self.child.wait();
                    panic!("formatter sidecar did not exit before shutdown deadline");
                }
            }
        }
    }
}

impl Drop for RawFmtChild {
    fn drop(&mut self) {
        self.stdin.take();
        if !self.exited {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[path = "support/mcp_server.rs"]
mod mcp_server;
use mcp_server::start_server;
#[path = "support/dependency_search.rs"]
mod dependency_search;
use dependency_search::dependency_search_state_with_storage;

// ── Recording test double ─────────────────────────────────────────────────────

/// A `FormatQueuePort` that records every enqueued path and always returns
/// `Accepted`. Used to assert that the `fmt` extension forwards paths correctly.
#[derive(Clone, Default)]
struct RecordingFormatQueue {
    paths: Arc<(Mutex<Vec<String>>, Condvar)>,
}

impl RecordingFormatQueue {
    fn new() -> Self {
        Self::default()
    }

    fn recorded(&self) -> Vec<String> {
        self.paths.0.lock().expect("lock").clone()
    }

    fn assert_count_unchanged_for(&self, expected: usize, window: Duration) {
        let (paths, changed) = &*self.paths;
        let paths = paths.lock().expect("lock");
        let (paths, wait) = changed
            .wait_timeout_while(paths, window, |paths| paths.len() == expected)
            .expect("lock");
        assert!(
            wait.timed_out(),
            "format queue changed during observation window: {paths:?}"
        );
        assert_eq!(paths.len(), expected, "unexpected format queue count");
    }
}

impl FormatQueuePort for RecordingFormatQueue {
    fn enqueue(&self, path: String) -> EnqueueResult {
        let (paths, changed) = &*self.paths;
        paths.lock().expect("lock").push(path);
        changed.notify_all();
        EnqueueResult::Accepted
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn workspace_root() -> std::path::PathBuf {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    std::path::Path::new(manifest_dir)
        .parent() // crates/
        .unwrap()
        .parent() // tower/
        .unwrap()
        .to_path_buf()
}

fn fmt_extension_bin() -> String {
    workspace_root()
        .join("target")
        .join("debug")
        .join("fmt_extension")
        .to_str()
        .unwrap()
        .to_owned()
}

fn fmt_manifest(bin: &str) -> ExtensionManifest {
    ExtensionManifest {
        name: "fmt".to_owned(),
        version: "0.1.0".to_owned(),
        command: vec![bin.to_owned()],
        activation: Activation::Eager,
        tools: vec![],
        events: EventsSection {
            subscribe: vec!["event/fileChanged".to_owned()],
        },
        capabilities: CapabilitiesSection {
            required: vec![
                "request_format".to_owned(),
                "list_files".to_owned(),
                "log".to_owned(),
            ],
        },
    }
}

fn make_deps_with_recording(fq: RecordingFormatQueue) -> HostDeps {
    HostDeps {
        fs: Arc::new(Mutex::new(InMemoryFs::new())),
        ast_index: Arc::new(InMemoryAstIndex::new()),
        format_queue: Arc::new(fq),
        apply_edits: Arc::new(UnsupportedApplyEditsHost),
        push_tx: None,
        agent_memory_storage: None,
        agent_memory_namespace: None,
    }
}

fn make_deps_with_fs_and_recording(fs: InMemoryFs, fq: RecordingFormatQueue) -> HostDeps {
    HostDeps {
        fs: Arc::new(Mutex::new(fs)),
        ast_index: Arc::new(InMemoryAstIndex::new()),
        format_queue: Arc::new(fq),
        apply_edits: Arc::new(UnsupportedApplyEditsHost),
        push_tx: None,
        agent_memory_storage: None,
        agent_memory_namespace: None,
    }
}

fn make_deps() -> HostDeps {
    HostDeps {
        fs: Arc::new(Mutex::new(InMemoryFs::new())),
        ast_index: Arc::new(InMemoryAstIndex::new()),
        format_queue: Arc::new(NoOpFormatQueue),
        apply_edits: Arc::new(UnsupportedApplyEditsHost),
        push_tx: None,
        agent_memory_storage: None,
        agent_memory_namespace: None,
    }
}

fn write_dependency_config(
    workspace: &std::path::Path,
    dependency: &std::path::Path,
    root_id: &str,
) {
    fs::create_dir_all(workspace.join(".tower")).unwrap();
    fs::write(
        workspace.join(".tower/config.toml"),
        format!(
            "[dependencies]\nmax_files = 10\nmax_file_bytes = 1024\nmax_total_bytes = 4096\nignore = []\n\n[[dependencies.roots]]\nid = {:?}\npath = {:?}\n",
            root_id, dependency
        ),
    )
    .unwrap();
}

fn dependency_search_state(workspace_root: &std::path::Path) -> Arc<RwLock<EngineState>> {
    dependency_search_state_with_storage(workspace_root, Box::new(InMemoryStorage::new()))
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(future)
}

fn first_text(result: &rmcp::model::CallToolResult) -> &str {
    result
        .content
        .first()
        .and_then(|content| match content {
            rmcp::model::ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .unwrap_or("")
}

// ── AC1/U1: spawn and initialize ─────────────────────────────────────────────

/// `fmt_extension` spawns, completes the initialize handshake, and declares
/// exactly one tool (`format`).
#[test]
fn fmt_process_spawns_and_declares_format_tool() {
    let bin = fmt_extension_bin();
    let manifest = fmt_manifest(&bin);
    let deps = make_deps();

    let mut adapter = SidecarHostAdapter::spawn(manifest, deps, TEST_TIMEOUT, None)
        .expect("fmt_extension must spawn");

    let m = adapter.manifest();
    let tool_names: Vec<&str> = m.tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(
        tool_names.len(),
        1,
        "must declare exactly 1 tool; got: {tool_names:?}"
    );
    assert!(
        tool_names.contains(&"format"),
        "must declare 'format'; got: {tool_names:?}"
    );

    adapter.shutdown();
}

/// `fmt_extension` subscribes to `event/fileChanged`.
#[test]
fn fmt_process_subscribes_to_file_changed() {
    let bin = fmt_extension_bin();
    let manifest = fmt_manifest(&bin);
    let deps = make_deps();

    let mut adapter = SidecarHostAdapter::spawn(manifest, deps, TEST_TIMEOUT, None)
        .expect("fmt_extension must spawn");

    let m = adapter.manifest();
    assert!(
        m.events.subscribe.contains(&"event/fileChanged".to_owned()),
        "must subscribe to event/fileChanged; got: {:?}",
        m.events.subscribe
    );

    adapter.shutdown();
}

// ── EV1: FileChanged forwards path to requestFormat ──────────────────────────

/// EV1: A `fileChanged` event triggers `requestFormat` with the file path.
/// Verified via the `RecordingFormatQueue` double injected into `HostDeps`.
#[test]
fn fmt_process_file_changed_event_enqueues_path() {
    let bin = fmt_extension_bin();
    let manifest = fmt_manifest(&bin);
    let recording = RecordingFormatQueue::new();
    let deps = make_deps_with_recording(recording.clone());

    let mut adapter = SidecarHostAdapter::spawn(manifest, deps, TEST_TIMEOUT, None)
        .expect("fmt_extension must spawn");

    let event = Event::FileChanged {
        file_id: 1,
        path: "src/main.rs".to_owned(),
    };
    adapter
        .deliver_event(event)
        .expect("fileChanged must succeed");

    // Give the host adapter time to process the host-call before we check.
    adapter.shutdown();

    let recorded = recording.recorded();
    assert_eq!(
        recorded,
        vec!["src/main.rs"],
        "requestFormat must be called with the changed path; got: {recorded:?}"
    );
}

#[test]
fn fmt_public_event_uses_unlimited_host_budget() {
    let recording = RecordingFormatQueue::new();
    let mut adapter = SidecarHostAdapter::spawn(
        fmt_manifest(&fmt_extension_bin()),
        make_deps_with_recording(recording.clone()),
        None,
        None,
    )
    .expect("fmt must initialize without a host request deadline");

    adapter
        .deliver_event(Event::FileChanged {
            file_id: 1,
            path: "src/main.rs".to_owned(),
        })
        .expect("fmt fileChanged must complete without a host request deadline");
    adapter.shutdown();
    assert_eq!(recording.recorded(), vec!["src/main.rs"]);
}

// ── EV2: .tmp_write paths are filtered ───────────────────────────────────────

/// EV2: A `.tmp_write` path is NOT forwarded to `requestFormat`.
#[test]
fn fmt_process_tmp_write_path_not_forwarded() {
    let bin = fmt_extension_bin();
    let manifest = fmt_manifest(&bin);
    let recording = RecordingFormatQueue::new();
    let deps = make_deps_with_recording(recording.clone());

    let mut adapter = SidecarHostAdapter::spawn(manifest, deps, TEST_TIMEOUT, None)
        .expect("fmt_extension must spawn");

    let event = Event::FileChanged {
        file_id: 2,
        path: "src/main.rs.tmp_write".to_owned(),
    };
    adapter
        .deliver_event(event)
        .expect("fileChanged must succeed (even for filtered paths)");

    adapter.shutdown();

    let recorded = recording.recorded();
    assert!(
        recorded.is_empty(),
        ".tmp_write path must NOT be forwarded to requestFormat; got: {recorded:?}"
    );
}

// ── T1: format tool with single path ─────────────────────────────────────────

/// T1: `format` tool with `{"path":"src/lib.rs"}` reports one request and
/// enqueues exactly that path.
#[test]
fn fmt_tool_with_path_enqueues_one_file() {
    let bin = fmt_extension_bin();
    let manifest = fmt_manifest(&bin);
    let recording = RecordingFormatQueue::new();
    let deps = make_deps_with_recording(recording.clone());

    let mut adapter = SidecarHostAdapter::spawn(manifest, deps, TEST_TIMEOUT, None)
        .expect("fmt_extension must spawn");

    let result = adapter
        .call_tool(
            "format",
            serde_json::json!({ "path": "src/lib.rs" }),
            &core_engine::domain::NeverCancelled,
        )
        .expect("format tool must not error");

    adapter.shutdown();

    assert_eq!(
        result["requested"].as_u64(),
        Some(1),
        "requested must be 1; got: {result}"
    );
    assert_eq!(
        result["accepted"].as_u64(),
        Some(1),
        "accepted must be 1; got: {result}"
    );
    assert_eq!(
        result["dropped"].as_u64(),
        Some(0),
        "dropped must be 0; got: {result}"
    );

    let recorded = recording.recorded();
    assert_eq!(
        recorded,
        vec!["src/lib.rs"],
        "requestFormat must be called with exactly that path; got: {recorded:?}"
    );
}

// ── T2: format tool with no path (format-all) ────────────────────────────────

/// T2: `format` tool with `{}` → `workspace/listFiles` then enqueues each file.
/// Verified using a populated `InMemoryFs` so listFiles returns known paths.
#[test]
fn fmt_tool_without_path_enqueues_all_files() {
    let bin = fmt_extension_bin();
    let manifest = fmt_manifest(&bin);

    let mut fs = InMemoryFs::new();
    fs.write(
        core_engine::domain::RelativePath::new("src/main.rs"),
        b"fn main() {}".to_vec(),
    )
    .expect("write");
    fs.write(
        core_engine::domain::RelativePath::new("src/lib.rs"),
        b"pub fn foo() {}".to_vec(),
    )
    .expect("write");

    let recording = RecordingFormatQueue::new();
    let deps = make_deps_with_fs_and_recording(fs, recording.clone());

    let mut adapter = SidecarHostAdapter::spawn(manifest, deps, TEST_TIMEOUT, None)
        .expect("fmt_extension must spawn");

    let result = adapter
        .call_tool(
            "format",
            serde_json::json!({}),
            &core_engine::domain::NeverCancelled,
        )
        .expect("format tool must not error");

    adapter.shutdown();

    let requested = result["requested"].as_u64().expect("requested is u64");
    let accepted = result["accepted"].as_u64().expect("accepted is u64");
    let dropped = result["dropped"].as_u64().expect("dropped is u64");

    assert_eq!(requested, 2, "must request 2 files; got: {result}");
    assert_eq!(accepted, 2, "must accept 2 files; got: {result}");
    assert_eq!(dropped, 0, "must drop 0; got: {result}");
    assert_eq!(
        accepted + dropped,
        requested,
        "accepted + dropped must equal requested"
    );

    let mut recorded = recording.recorded();
    recorded.sort();
    assert_eq!(
        recorded,
        vec!["src/lib.rs", "src/main.rs"],
        "requestFormat must be called for each file; got: {recorded:?}"
    );
}

#[test]
fn formatting_rejects_dependency_paths_before_enqueue() {
    block_on(async {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        let dependency = fixture
            .path()
            .join("PRIVATE_DEPENDENCY_ABSOLUTE_PATH_SENTINEL");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(dependency.join("src")).unwrap();
        fs::write(workspace.join("workspace.rs"), "workspace_anchor\n").unwrap();
        let dependency_file = dependency.join("src/shared.rs");
        fs::write(&dependency_file, "PRIVATE_DEPENDENCY_CONTENT_SENTINEL\n").unwrap();
        write_dependency_config(&workspace, &dependency, "library");

        let mut stderr = gag::BufferRedirect::stderr().expect("stderr capture must install");
        let state = dependency_search_state(&workspace);
        let recording = RecordingFormatQueue::new();
        let adapter = SidecarHostAdapter::spawn(
            fmt_manifest(&fmt_extension_bin()),
            make_deps_with_recording(recording.clone()),
            TEST_TIMEOUT,
            None,
        )
        .expect("real fmt sidecar must initialize");
        let extensions = Arc::new(RwLock::new(ExtensionRegistry::new()));
        extensions
            .write()
            .unwrap()
            .register(adapter)
            .expect("fmt sidecar must register");
        let merged = ExtensionMergedRegistry::new(state, extensions);
        let handler = TowerMcpHandler::new(
            merged,
            Arc::new(NoOpDiagnosticsReader),
            Arc::new(Mutex::new(SubscriptionRegistry::new())),
            vec![],
        );
        let client = start_server(handler).await;

        let search = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_find_file").with_arguments(
                    serde_json::json!({
                        "query": "shared.rs",
                        "scope": {"workspace": true, "dependencies": true}
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                ),
            )
            .await
            .expect("public dependency search must succeed");
        let payload: serde_json::Value =
            serde_json::from_str(first_text(&search)).expect("search payload must be JSON");
        let locator = payload["results"]
            .as_array()
            .unwrap()
            .iter()
            .find(|result| result["origin"] == "dependency")
            .and_then(|result| result["locator"].as_str())
            .expect("public search must return a dependency locator")
            .to_owned();
        assert_eq!(locator, "dependency://library/src/shared.rs");
        let bytes_before = fs::read(&dependency_file).unwrap();

        for (path, expected_message) in [
            (locator, "dependency locator is not a workspace path"),
            (
                "dependency://library/src/shared.rs.tmp_write".to_owned(),
                "dependency locator is not a workspace path",
            ),
            (
                "dependency://library/.tmp_write/..".to_owned(),
                "invalid dependency locator",
            ),
            (
                "dependency://library/%2E%2E/a.rs".to_owned(),
                "invalid dependency locator",
            ),
        ] {
            let result = client
                .peer()
                .call_tool(
                    CallToolRequestParams::new("tower_fmt_format").with_arguments(
                        serde_json::json!({"path": path})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                )
                .await;
            let error = match result.expect_err("formatter locator must be invalid params") {
                rmcp::ServiceError::McpError(error) => {
                    assert_eq!(error.code.0, -32602);
                    assert!(error.data.is_none());
                    error.message.to_string()
                }
                other => panic!("expected MCP invalid-params error, got {other:?}"),
            };
            assert_eq!(error, expected_message);
            assert!(!error.contains("PRIVATE_DEPENDENCY_ABSOLUTE_PATH_SENTINEL"));
            assert!(!error.contains("PRIVATE_DEPENDENCY_CONTENT_SENTINEL"));
            assert!(recording.recorded().is_empty());
            assert_eq!(fs::read(&dependency_file).unwrap(), bytes_before);
        }
        let mut captured_logs = String::new();
        stderr
            .read_to_string(&mut captured_logs)
            .expect("captured logs must be readable");
        assert!(!captured_logs.contains("PRIVATE_DEPENDENCY_ABSOLUTE_PATH_SENTINEL"));
        assert!(!captured_logs.contains("PRIVATE_DEPENDENCY_CONTENT_SENTINEL"));
        client.cancel().await.unwrap();
    });
}

// ── Concurrency stress: no deadlock ──────────────────────────────────────────

/// Spawn ≥ 20 instances concurrently and drive each through
/// initialize → invokeTool(format with path) → deliverEvent(fileChanged) → shutdown.
/// All must complete without deadlock, panic, or error.
///
/// This validates that the deferred-queue hazard mitigation (HAZARD #2) is
/// correct under concurrent load.
#[test]
fn fmt_process_concurrent_spawn_stress_20() {
    use extension_protocol::PROTOCOL_VERSION;

    const N: usize = 20;

    let bin = fmt_extension_bin();
    let handles: Vec<_> = (0..N)
        .map(|i| {
            let bin = bin.clone();
            std::thread::spawn(move || {
                let mut child = RawFmtChild::spawn(&bin);

                // ── initialize ──
                child.write_frame(serde_json::json!({
                    "jsonrpc": "2.0", "id": 0,
                    "method": "initialize",
                    "params": {
                        "protocol_version": PROTOCOL_VERSION,
                        "client_info": "stress-test/0.1.0"
                    }
                }));
                let init = child.read_frame_bounded("initialize response");
                assert!(
                    init.get("result").is_some(),
                    "#{i}: initialize must succeed; got: {init}"
                );

                // ── invokeTool(format, {path}) ──
                // The extension will make a workspace/requestFormat host-call.
                // We respond with "accepted".
                child.write_frame(serde_json::json!({
                    "jsonrpc": "2.0", "id": 1,
                    "method": "invokeTool",
                    "params": {
                        "name": "format",
                        "params": { "path": format!("src/file_{i}.rs") }
                    }
                }));

                // Drain host-calls and collect the invokeTool response.
                let mut invoke_resp: Option<serde_json::Value> = None;
                for _ in 0..10 {
                    let frame = child.read_frame_bounded("invokeTool response or HostCall");
                    if frame.get("method").is_some() {
                        // Host-call from extension — respond with "accepted".
                        let call_id = frame["id"].clone();
                        child.write_frame(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": call_id,
                            "result": "accepted"
                        }));
                    } else {
                        invoke_resp = Some(frame);
                        break;
                    }
                }
                let resp = invoke_resp.unwrap_or_else(|| panic!("#{i}: no invokeTool response"));
                assert!(
                    resp.get("result").is_some(),
                    "#{i}: invokeTool must succeed; got: {resp}"
                );

                // ── deliverEvent(fileChanged) ──
                child.write_frame(serde_json::json!({
                    "jsonrpc": "2.0", "id": 2,
                    "method": "deliverEvent",
                    "params": {
                        "type": "FileChanged",
                        "file_id": i as u64,
                        "path": format!("src/changed_{i}.rs")
                    }
                }));

                // Extension will make a requestFormat host-call then send Ack.
                let mut event_ack: Option<serde_json::Value> = None;
                for _ in 0..10 {
                    let frame =
                        child.read_frame_bounded("deliverEvent acknowledgement or HostCall");
                    if frame.get("method").is_some() {
                        let call_id = frame["id"].clone();
                        child.write_frame(serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": call_id,
                            "result": "accepted"
                        }));
                    } else {
                        event_ack = Some(frame);
                        break;
                    }
                }
                let ack = event_ack.unwrap_or_else(|| panic!("#{i}: no deliverEvent ack"));
                assert!(
                    ack.get("result").is_some(),
                    "#{i}: deliverEvent must ack; got: {ack}"
                );

                // ── shutdown ──
                child.write_frame(serde_json::json!({
                    "jsonrpc": "2.0", "id": 3,
                    "method": "shutdown"
                }));
                let shutdown_ack = child.read_frame_bounded("shutdown acknowledgement");
                assert!(
                    shutdown_ack.get("result").is_some(),
                    "#{i}: shutdown must ack; got: {shutdown_ack}"
                );

                child.wait_for_successful_exit(TEST_TIMEOUT);

                let fixture = tempfile::tempdir().expect("workspace fixture");
                let single_path = format!("src/single_{i}.rs");
                let workspace_paths = [format!("README_{i}.md"), format!("src/lib_{i}.rs")];
                let mut fs = InMemoryFs::new();
                for path in &workspace_paths {
                    fs.write(
                        core_engine::domain::RelativePath::new(path),
                        b"content".to_vec(),
                    )
                    .expect("workspace file write");
                }

                let recording = RecordingFormatQueue::new();
                let adapter = SidecarHostAdapter::spawn(
                    fmt_manifest(&bin),
                    make_deps_with_fs_and_recording(fs, recording.clone()),
                    TEST_TIMEOUT,
                    None,
                )
                .unwrap_or_else(|error| panic!("#{i}: host spawn failed: {error}"));
                let extensions = Arc::new(RwLock::new(ExtensionRegistry::new()));
                extensions
                    .write()
                    .expect("extension registry lock")
                    .register(adapter)
                    .unwrap_or_else(|error| panic!("#{i}: registration failed: {error}"));
                let mut registry = ExtensionMergedRegistry::new(
                    dependency_search_state(fixture.path()),
                    Arc::clone(&extensions),
                );

                let single = registry
                    .call(
                        "tower_fmt_format",
                        serde_json::json!({"path": single_path}),
                        &core_engine::domain::NeverCancelled,
                    )
                    .unwrap_or_else(|error| panic!("#{i}: single-file call failed: {error}"));
                assert_eq!(
                    single,
                    serde_json::json!({"requested": 1, "accepted": 1, "dropped": 0}),
                    "#{i}: unexpected single-file result"
                );

                let workspace = registry
                    .call(
                        "tower_fmt_format",
                        serde_json::json!({}),
                        &core_engine::domain::NeverCancelled,
                    )
                    .unwrap_or_else(|error| panic!("#{i}: workspace call failed: {error}"));
                assert_eq!(
                    workspace,
                    serde_json::json!({"requested": 2, "accepted": 2, "dropped": 0}),
                    "#{i}: unexpected workspace result"
                );

                let mut recorded = recording.recorded();
                recorded.sort();
                let mut expected = vec![single_path.clone()];
                expected.extend(workspace_paths.iter().cloned());
                expected.sort();
                assert_eq!(recorded, expected, "#{i}: unexpected queued paths");

                let temp_path =
                    core_engine::domain::RelativePath::new(format!("src/generated_{i}.fmt.tmp.rs"));
                let mut event_workspace = core_engine::domain::workspace::ProjectWorkspace::new();
                let event_id = event_workspace
                    .insert(
                        temp_path.clone(),
                        core_engine::domain::virtual_file::FileMetadata::default(),
                    )
                    .expect("event file id");
                extensions
                    .read()
                    .expect("extension registry lock")
                    .on_file_changed(event_id, &temp_path);
                recording.assert_count_unchanged_for(3, Duration::from_millis(100));

                drop(registry);
                assert_eq!(Arc::strong_count(&extensions), 1);
                drop(extensions);
            })
        })
        .collect();

    for (i, h) in handles.into_iter().enumerate() {
        h.join().unwrap_or_else(|_| panic!("thread #{i} panicked"));
    }
}
