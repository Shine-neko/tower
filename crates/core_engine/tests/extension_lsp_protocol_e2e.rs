//! Spec 27 — LSP extension protocol e2e tests.
//!
//! Tests the protocol-level behaviour of the LSP sidecar extension:
//!
//! - TDD step 1: `FileDeleted` event round-trips through the host (domain fan-out).
//! - TDD step 3: diagnostics tool parity over the protocol using a fake session.
//! - TDD step 5: document sync from `fileChanged`/`fileDeleted` events.
//! - TDD step 7: push → host re-emit as MCP `notifications/resources/updated`.
//!
//! These tests drive the protocol layer in the domain and adapter crates, NOT
//! the actual `lsp_extension` binary (which requires a language server).
//! Real rust-analyzer e2e tests live in `lsp_rust_analyzer_e2e.rs`.

// Feature: F010

use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use core_engine::adapters::extension::host_deps::UnsupportedApplyEditsHost;
use core_engine::adapters::extension::{HostDeps, SidecarHostAdapter};
use core_engine::adapters::formatter::NoOpFormatQueue;
use core_engine::adapters::mcp::PushEvent;
use core_engine::adapters::mcp::extension_merged_registry::ExtensionMergedRegistry;
use core_engine::adapters::mcp::native_tools::EngineState;
use core_engine::adapters::mcp::registry::ToolRegistry;
use core_engine::adapters::{InMemoryAstIndex, InMemoryFs, InMemoryStorage, RealFs};
use core_engine::domain::extension_host::{ExtensionCallError, ExtensionId, ExtensionRegistry};
use core_engine::domain::index::InvertedIndex;
use core_engine::domain::workspace::ProjectWorkspace;
use core_engine::domain::{ExtensionInstance, FileId, RelativePath};
use core_engine::ports::ExtensionHostPort;
use extension_protocol::manifest::{CapabilitiesSection, EventsSection};
use extension_protocol::{Event, ExtensionFault, ExtensionManifest, ToolDecl};
use serde_json::Value;

// ── Fake ExtensionInstance ────────────────────────────────────────────────────

/// Records every event delivered to it.
struct RecordingExtension {
    manifest: ExtensionManifest,
    events: Arc<Mutex<Vec<Event>>>,
}

impl RecordingExtension {
    fn new(name: &str, subscriptions: Vec<&str>) -> (Self, Arc<Mutex<Vec<Event>>>) {
        Self::with_tools(name, subscriptions, vec![])
    }

    fn with_tools(
        name: &str,
        subscriptions: Vec<&str>,
        tools: Vec<ToolDecl>,
    ) -> (Self, Arc<Mutex<Vec<Event>>>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let ext = Self {
            manifest: ExtensionManifest {
                name: name.to_owned(),
                version: "0.1.0".to_owned(),
                command: vec!["./fake".to_owned()],
                activation: extension_protocol::Activation::Lazy,
                tools,
                events: EventsSection {
                    subscribe: subscriptions.into_iter().map(str::to_owned).collect(),
                },
                capabilities: CapabilitiesSection::default(),
            },
            events: Arc::clone(&events),
        };
        (ext, events)
    }
}

fn workspace_root() -> std::path::PathBuf {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    std::path::Path::new(manifest_dir)
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn spawn_initialized_lsp(mut manifest: ExtensionManifest) -> Box<dyn ExtensionInstance> {
    manifest.command = vec![
        workspace_root()
            .join("target/debug/lsp_extension")
            .to_string_lossy()
            .into_owned(),
    ];
    let deps = HostDeps {
        fs: Arc::new(Mutex::new(InMemoryFs::new())),
        ast_index: Arc::new(InMemoryAstIndex::new()),
        format_queue: Arc::new(NoOpFormatQueue),
        apply_edits: Arc::new(UnsupportedApplyEditsHost),
        push_tx: None,
        agent_memory_storage: None,
        agent_memory_namespace: None,
    };

    SidecarHostAdapter::spawn(
        manifest,
        deps,
        Duration::from_secs(15),
        Some(serde_json::json!({
            "servers": {},
            "idle_timeout_secs": null,
            "diagnostics_timeout_secs": 1,
        })),
    )
    .expect("spawn and initialize shipped lsp_extension")
}

fn spawn_configured_lsp(
    workspace: &std::path::Path,
    mode: &str,
    push_tx: Option<std::sync::mpsc::Sender<PushEvent>>,
) -> Box<dyn ExtensionInstance> {
    let mut manifest: ExtensionManifest =
        toml::from_str(include_str!("../../../extensions/lsp/extension.toml"))
            .expect("parse shipped LSP manifest");
    manifest.command = vec![
        workspace_root()
            .join("target/debug/lsp_extension")
            .to_string_lossy()
            .into_owned(),
    ];
    let deps = HostDeps {
        fs: Arc::new(Mutex::new(RealFs::new(workspace))),
        ast_index: Arc::new(InMemoryAstIndex::new()),
        format_queue: Arc::new(NoOpFormatQueue),
        apply_edits: Arc::new(UnsupportedApplyEditsHost),
        push_tx,
        agent_memory_storage: None,
        agent_memory_namespace: None,
    };

    SidecarHostAdapter::spawn(
        manifest,
        deps,
        Duration::from_secs(15),
        Some(configured_lsp_params(mode)),
    )
    .expect("spawn and initialize configured lsp_extension")
}

fn configured_lsp_params(mode: &str) -> Value {
    serde_json::json!({
        "servers": {
            "rust": {
                "command": fixture_lsp_server::binary_path(),
                "extensions": ["rs"],
                "args": [mode],
            }
        },
        "idle_timeout_secs": null,
        "diagnostics_timeout_secs": 2,
    })
}

struct RawLspProcess {
    child: std::process::Child,
    stdin: std::process::ChildStdin,
    frames: std::sync::mpsc::Receiver<Value>,
    reader: Option<std::thread::JoinHandle<()>>,
}

impl RawLspProcess {
    fn spawn(workspace: &std::path::Path) -> Self {
        let mut child =
            std::process::Command::new(workspace_root().join("target/debug/lsp_extension"))
                .env("TOWER_WORKSPACE", workspace)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::null())
                .spawn()
                .expect("spawn raw LSP sidecar");
        let stdin = child.stdin.take().expect("raw sidecar stdin");
        let stdout = child.stdout.take().expect("raw sidecar stdout");
        let (frame_tx, frames) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                let Ok(frame) = serde_json::from_str(&line) else {
                    continue;
                };
                if frame_tx.send(frame).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdin,
            frames,
            reader: Some(reader),
        }
    }

    fn write_frame(&mut self, frame: Value) {
        use std::io::Write;
        serde_json::to_writer(&mut self.stdin, &frame).unwrap();
        self.stdin.write_all(b"\n").unwrap();
        self.stdin.flush().unwrap();
    }

    fn read_frame(&self, timeout: Duration) -> Result<Value, std::sync::mpsc::RecvTimeoutError> {
        self.frames.recv_timeout(timeout)
    }
}

impl Drop for RawLspProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
    }
}

fn assert_shutdown_waits_for_notification_acknowledgement() {
    let workspace = tempfile::tempdir().expect("temporary raw LSP workspace");
    let mut child = RawLspProcess::spawn(workspace.path());
    child.write_frame(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocol_version": extension_protocol::PROTOCOL_VERSION,
            "client_info": "lsp-notification-ordering",
            "extension_config": configured_lsp_params("diagnostics_by_content"),
        }
    }));
    let initialized = child.read_frame(Duration::from_secs(5)).unwrap();
    assert_eq!(initialized["id"], 1);

    let path = workspace.path().join("src/lib.rs");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "fn fixture_invalid() {}\n").unwrap();
    child.write_frame(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "deliverEvent",
        "params": {"type": "FileChanged", "file_id": 9, "path": "src/lib.rs"}
    }));

    let mut event_acknowledged = false;
    let mut notification_id = None;
    while !event_acknowledged || notification_id.is_none() {
        let frame = child.read_frame(Duration::from_secs(5)).unwrap();
        if frame["id"] == 2 {
            event_acknowledged = true;
        } else if frame["method"] == "workspace/readFile" {
            child.write_frame(serde_json::json!({
                "jsonrpc": "2.0",
                "id": frame["id"],
                "result": {
                    "status": "ok",
                    "content": "fn fixture_invalid() {}\n"
                }
            }));
        } else if frame["method"] == "notify/resourceUpdated" {
            notification_id = frame.get("id").cloned();
        }
    }

    child.write_frame(serde_json::json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "shutdown",
        "params": null
    }));
    assert!(
        matches!(
            child.read_frame(Duration::from_millis(250)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ),
        "shutdown acknowledgement must wait until the forwarder consumes its matching sink acknowledgement"
    );

    child.write_frame(serde_json::json!({
        "jsonrpc": "2.0",
        "id": notification_id.unwrap(),
        "result": true
    }));
    let shutdown = child.read_frame(Duration::from_secs(5)).unwrap();
    assert_eq!(shutdown["id"], 3);
    assert!(shutdown.get("result").is_some());
}

fn empty_engine_state() -> Arc<RwLock<EngineState>> {
    Arc::new(RwLock::new(EngineState::new(
        ProjectWorkspace::new(),
        InvertedIndex::new(),
        Box::new(InMemoryStorage::new()),
        Box::new(InMemoryFs::new()),
    )))
}

fn lsp_tool(name: &str) -> ToolDecl {
    ToolDecl {
        name: name.to_owned(),
        description: format!("LSP {name}"),
        schema_json: "{}".to_owned(),
    }
}

impl core_engine::domain::ExtensionInstance for RecordingExtension {
    fn manifest(&self) -> &ExtensionManifest {
        &self.manifest
    }

    fn call_tool(
        &mut self,
        _name: &str,
        params: Value,
        _cancellation: &dyn core_engine::domain::CancellationSignal,
    ) -> Result<Value, ExtensionCallError> {
        Ok(params)
    }

    fn deliver_event(&mut self, event: Event) -> Result<(), ExtensionFault> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }

    fn shutdown(&mut self) {}
}

// ── TDD step 1: FileDeleted event fan-out (domain) ────────────────────────────

/// Spec 27 TDD step 1: `on_file_deleted` delivers `Event::FileDeleted` to
/// extensions subscribed to `"event/fileDeleted"`.
#[test]
fn spec27_file_deleted_fans_out_to_subscribed_extension() {
    let (lsp_ext, lsp_events) =
        RecordingExtension::new("lsp", vec!["event/fileDeleted", "event/fileChanged"]);
    let (ast_ext, ast_events) =
        RecordingExtension::new("ast", vec!["event/fileIndexed", "event/fileChanged"]);

    let mut registry = ExtensionRegistry::new();
    registry.register(Box::new(lsp_ext)).expect("register lsp");
    registry.register(Box::new(ast_ext)).expect("register ast");

    // Delete a file — only lsp is subscribed.
    registry.on_file_deleted(&RelativePath::new("src/lib.rs"));

    let lsp = lsp_events.lock().unwrap();
    assert_eq!(lsp.len(), 1, "lsp must receive exactly 1 FileDeleted event");
    assert!(
        matches!(&lsp[0], Event::FileDeleted { path } if path == "src/lib.rs"),
        "expected FileDeleted for src/lib.rs; got: {:?}",
        lsp[0]
    );
    drop(lsp);

    // ast is not subscribed to fileDeleted.
    let ast = ast_events.lock().unwrap();
    assert_eq!(
        ast.len(),
        0,
        "ast must NOT receive a FileDeleted event (not subscribed)"
    );
}

/// Spec 27: `on_file_deleted` does NOT fan out to extensions subscribed only
/// to `event/fileChanged`.
#[test]
fn spec27_file_deleted_not_delivered_to_file_changed_subscriber() {
    let (ext, events) = RecordingExtension::new("ext", vec!["event/fileChanged"]);

    let mut registry = ExtensionRegistry::new();
    registry.register(Box::new(ext)).expect("register ext");

    registry.on_file_deleted(&RelativePath::new("src/main.rs"));

    let ev = events.lock().unwrap();
    assert_eq!(
        ev.len(),
        0,
        "fileChanged-only subscriber must not get fileDeleted"
    );
}

// ── TDD step 5: document sync events ─────────────────────────────────────────

/// Spec 27 EV1: An extension that subscribes to both `event/fileChanged` and
/// `event/fileDeleted` receives the correct event for each operation.
#[test]
fn spec27_file_changed_and_deleted_both_route_correctly() {
    let (ext, events) =
        RecordingExtension::new("lsp", vec!["event/fileChanged", "event/fileDeleted"]);

    let mut registry = ExtensionRegistry::new();
    registry.register(Box::new(ext)).expect("register lsp");

    registry.on_file_changed(
        FileId::new_for_testing(1, 0),
        &RelativePath::new("src/main.rs"),
    );
    registry.on_file_deleted(&RelativePath::new("src/lib.rs"));

    let ev = events.lock().unwrap();
    assert_eq!(ev.len(), 2, "must receive 2 events total");
    assert!(
        matches!(&ev[0], Event::FileChanged { path, .. } if path == "src/main.rs"),
        "first event must be FileChanged src/main.rs; got: {:?}",
        ev[0]
    );
    assert!(
        matches!(&ev[1], Event::FileDeleted { path } if path == "src/lib.rs"),
        "second event must be FileDeleted src/lib.rs; got: {:?}",
        ev[1]
    );
}

// ── TDD step 7: push → host re-emit (sidecar adapter) ───────────────────────

#[test]
fn resource_update_notification_reaches_push_channel() {
    let workspace = tempfile::tempdir().expect("temporary LSP workspace");
    let (push_tx, push_rx) = std::sync::mpsc::channel();
    let mut extension =
        spawn_configured_lsp(workspace.path(), "diagnostics_by_content", Some(push_tx));
    let relative_path = "src/lib.rs";
    let absolute_path = workspace.path().join(relative_path);
    std::fs::create_dir_all(absolute_path.parent().unwrap()).unwrap();
    std::fs::write(&absolute_path, "fn fixture_invalid() {}\n").unwrap();

    extension
        .deliver_event(Event::FileChanged {
            file_id: 7,
            path: relative_path.to_owned(),
        })
        .expect("post-initialize watcher event must be acknowledged");

    let push = push_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("diagnostics notification must reach the real host push channel");
    assert_eq!(push.uri, format!("file://{}", absolute_path.display()));
    assert_eq!(push.generation, 0);
    let diagnostics = extension
        .call_tool(
            "diagnostics",
            serde_json::json!({"path": relative_path}),
            &core_engine::domain::NeverCancelled,
        )
        .expect(
            "resident diagnostics must remain available through the public extension entry point",
        );
    assert_eq!(diagnostics["supported"], true);
    assert_eq!(
        diagnostics["diagnostics"][0]["message"], "fixture syntax error",
        "the push must originate from diagnostics retained by the same resident session"
    );
    extension.shutdown();

    assert_shutdown_waits_for_notification_acknowledgement();
}

#[test]
fn navigation_rejects_out_of_range_coordinates() {
    let workspace = tempfile::tempdir().unwrap();
    let mut extension = spawn_configured_lsp(workspace.path(), "diagnostics_by_content", None);
    for tool in ["definition", "references", "hover"] {
        for field in ["line", "character"] {
            let mut params = serde_json::json!({"path":"src/lib.rs","line":0,"character":0});
            params[field] = Value::from(u64::from(u32::MAX) + 1);
            let error = extension
                .call_tool(tool, params, &core_engine::domain::NeverCancelled)
                .unwrap_err();
            let ExtensionCallError::Application(error) = error else {
                panic!("unexpected error for {tool} {field}: {error:?}");
            };
            assert_eq!(error.code, -32_602, "{tool} {field}");
        }
    }
    extension.shutdown();
}

#[test]
fn reader_exit_wakes_response_and_diagnostics_waiters() {
    for (tool, params) in [
        ("diagnostics", serde_json::json!({"path": "src/lib.rs"})),
        (
            "definition",
            serde_json::json!({"path": "src/lib.rs", "line": 0, "character": 3}),
        ),
    ] {
        let workspace = tempfile::tempdir().expect("temporary LSP workspace");
        std::fs::create_dir_all(workspace.path().join("src")).unwrap();
        std::fs::write(workspace.path().join("src/lib.rs"), "fn main() {}\n").unwrap();
        let mut extension =
            spawn_configured_lsp(workspace.path(), "server_malformed_response", None);

        let error = extension
            .call_tool(tool, params, &core_engine::domain::NeverCancelled)
            .expect_err("malformed reader exit must wake the pending operation");
        let ExtensionCallError::Application(error) = error else {
            panic!("reader exit must retain the typed application error: {error:?}");
        };
        assert_eq!(error.code, -32_000);
        assert_eq!(
            error.data.as_ref().and_then(|data| {
                data.get("outcome")
                    .and_then(|outcome| outcome.get("code"))
                    .and_then(Value::as_str)
            }),
            Some("server_malformed_response"),
            "{tool} waiter must observe the published reader exit cause"
        );
        extension.shutdown();
    }
}

// ── TDD step 3: diagnostics tool parity (protocol shape) ─────────────────────

/// `extensions/lsp/extension.toml` declares bare tool names `implementations`
/// and `rename`, plus privileged capability `request_apply_edits`.
#[test]
fn f007_t015_extension_toml_declares_bare_tool_names_implementations_rename_and_request_apply_edits()
 {
    let manifest_path = workspace_root().join("extensions/lsp/extension.toml");
    let toml = std::fs::read_to_string(&manifest_path).expect("read lsp extension.toml");
    let manifest: ExtensionManifest = toml::from_str(&toml).expect("manifest must parse");
    assert_eq!(manifest.name, "lsp");
    let names = manifest
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect::<Vec<_>>();
    assert!(names.contains(&"implementations"));
    assert!(names.contains(&"rename"));
    assert!(
        manifest
            .events
            .subscribe
            .contains(&"event/fileDeleted".to_owned()),
        "manifest must subscribe to fileDeleted"
    );
    assert!(
        manifest
            .capabilities
            .required
            .contains(&"request_apply_edits".to_owned()),
        "manifest must require request_apply_edits capability"
    );
    assert!(
        matches!(manifest.activation, extension_protocol::Activation::Eager),
        "activation must stay eager for event subscribers"
    );
}

/// E2E/protocol tests assert tool discovery parity between `extension.toml` and
/// runtime `InitResult` bare names, and public MCP discovery of the
/// merge-layer-prefixed names.
#[test]
fn f007_t015_mcp_tool_discovery_exposes_tower_lsp_implementations_and_tower_lsp_rename() {
    let (lsp_ext, _) = RecordingExtension::with_tools(
        "lsp",
        vec!["event/fileChanged", "event/fileDeleted"],
        vec![
            lsp_tool("diagnostics"),
            lsp_tool("definition"),
            lsp_tool("references"),
            lsp_tool("hover"),
            lsp_tool("implementations"),
            lsp_tool("rename"),
        ],
    );
    let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
    ext_registry
        .write()
        .unwrap()
        .register(Box::new(lsp_ext))
        .expect("register lsp");

    let merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);
    let names = merged
        .list()
        .into_iter()
        .map(|tool| tool.name)
        .collect::<Vec<_>>();

    assert!(
        names.iter().any(|name| name == "tower_lsp_implementations"),
        "tools/list must expose tower_lsp_implementations; got {names:?}"
    );
    assert!(
        names.iter().any(|name| name == "tower_lsp_rename"),
        "tools/list must expose tower_lsp_rename; got {names:?}"
    );
}

#[test]
fn type_hierarchy_manifest_and_public_discovery_share_request_schema() {
    let manifest_path = workspace_root().join("extensions/lsp/extension.toml");
    let toml = std::fs::read_to_string(&manifest_path).expect("read lsp extension.toml");
    let manifest: ExtensionManifest = toml::from_str(&toml).expect("manifest must parse");
    let manifest_hierarchy = manifest
        .tools
        .iter()
        .find(|tool| tool.name == "type_hierarchy")
        .expect("manifest must declare type_hierarchy")
        .clone();
    let expected_schema: Value =
        serde_json::from_str(&manifest_hierarchy.schema_json).expect("request schema must parse");

    let lsp_ext = spawn_initialized_lsp(manifest);
    let runtime_hierarchy = lsp_ext
        .manifest()
        .tools
        .iter()
        .find(|tool| tool.name == "type_hierarchy")
        .expect("runtime InitResult must declare bare type_hierarchy");
    assert_eq!(runtime_hierarchy, &manifest_hierarchy);

    let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
    ext_registry
        .write()
        .unwrap()
        .register(lsp_ext)
        .expect("register lsp");

    let merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);
    let public = merged
        .list()
        .into_iter()
        .find(|tool| tool.name == "tower_lsp_type_hierarchy")
        .expect("public discovery must expose tower_lsp_type_hierarchy");

    assert_eq!(public.input_schema, expected_schema);
    assert_eq!(
        public.input_schema["required"],
        serde_json::json!(["path", "line", "character", "direction"])
    );
    assert_eq!(
        public.input_schema["properties"]["direction"]["enum"],
        serde_json::json!(["supertypes", "subtypes", "both"])
    );
}

/// Spec 27 U2: The `ExtensionId` for the LSP extension is derived from its
/// manifest name.
#[test]
fn spec27_extension_id_from_manifest_name() {
    let id = ExtensionId::new("lsp");
    assert_eq!(id.as_str(), "lsp");
    assert_eq!(id.to_string(), "lsp");
}
