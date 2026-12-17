//! End-to-end integration tests for the native `tower_*` MCP tools (spec 10b).
//!
//! Most tests use an in-process rmcp server driven via `tokio::io::duplex`.
//! Shell-command scenarios use the production daemon socket and real processes.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::Read as _;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use extension_protocol::messages::{
    PATH_RENAME_REQUEST_SCHEMA_JSON, PathRenameError, PathRenameErrorCode,
    PathRenameRequest as WirePathRenameRequest, PathRenameResult as WirePathRenameResult,
};
use rmcp::RoleClient;
use rmcp::model::CallToolRequestParams;
use serde_json::{Value, json};

use core_engine::adapters::config::{QueryableProjects, load};
use core_engine::adapters::daemon::client::{
    ExternalDaemonClient, ExternalDaemonError, ExternalProjectConnector,
};
use core_engine::adapters::fs::WorkspacePathExclusion;
use core_engine::adapters::fs::dependency_source::FsDependencySource;
use core_engine::adapters::mcp::diagnostics::NoOpDiagnosticsReader;
use core_engine::adapters::mcp::extension_merged_registry::ExtensionMergedRegistry;
use core_engine::adapters::mcp::lsp_tools::SubscriptionRegistry;
use core_engine::adapters::mcp::native_tools::{
    EXPECTED_NATIVE_TOOL_NAMES, EngineState, NativeToolRegistry,
};
use core_engine::adapters::mcp::project_query::ProjectQueryRegistry;
use core_engine::adapters::mcp::registry::ToolRegistry;
use core_engine::adapters::mcp::rmcp_server::TowerMcpHandler;
use core_engine::adapters::{InMemoryFs, InMemoryStorage, RealFs};
use core_engine::domain::extension_host::ExtensionRegistry;
use core_engine::domain::index::InvertedIndex;
use core_engine::domain::mutation::FileMutationService;
use core_engine::domain::refactor::{
    PathRenameError as DomainPathRenameError, PathRenameRequest, PathRenameSemanticPolicy,
};
use core_engine::domain::search::DependencyIndexLimits;
use core_engine::domain::token::tokenize;
use core_engine::domain::virtual_file::FileMetadata;
use core_engine::domain::workspace::ProjectWorkspace;
use core_engine::domain::{ContentHash, FileId, RelativePath, VirtualFile};
use core_engine::ports::{
    FileMutationUseCase, FileSystemPort, NoOpExtensionHost, PortError, ReconciliationDelta,
    StoragePort,
};

#[path = "support/mcp_server.rs"]
mod mcp_server;
use mcp_server::start_server;
#[path = "support/dependency_search.rs"]
mod dependency_search;
use dependency_search::dependency_search_state_with_storage;
#[path = "support/mod.rs"]
mod semantic_support;
#[path = "support/shell_command.rs"]
mod shell_command;

#[cfg(unix)]
static SHELL_SCENARIO_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// gag redirects process-wide stderr for the two dependency privacy checks.
static STDERR_CAPTURE_LOCK: Mutex<()> = Mutex::new(());

#[cfg(unix)]
macro_rules! shell_scenario {
    ($name:ident) => {
        #[test]
        fn $name() {
            // The lock limits simultaneous processes. Each scenario owns its own workspace.
            let _guard = SHELL_SCENARIO_LOCK
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            block_on(shell_command::$name());
        }
    };
}

#[cfg(unix)]
shell_scenario!(disabled_shell_tool_is_absent_from_discovery);
#[cfg(unix)]
shell_scenario!(enabled_shell_tool_executes_allowed_command);
#[cfg(unix)]
shell_scenario!(shell_command_uses_default_and_contained_working_directories);
#[cfg(unix)]
shell_scenario!(escaping_working_directory_is_rejected_before_spawn);
#[cfg(unix)]
shell_scenario!(long_running_shell_command_is_terminated_after_timeout);
#[cfg(unix)]
shell_scenario!(shell_command_output_is_independently_bounded);
#[cfg(unix)]
shell_scenario!(shell_failures_and_logs_do_not_disclose_private_inputs);
#[cfg(unix)]
shell_scenario!(unsuccessful_shell_command_preserves_exit_status_and_output);
#[cfg(unix)]
shell_scenario!(malformed_shell_arguments_are_rejected_before_spawn);

#[test]
#[cfg(unix)]
fn semantic_tools_report_unsupported_without_provider() {
    let mut harness = semantic_support::SemanticMcpHarness::start(false, None, None);
    let listed = harness.await_semantic_tools();
    let names: Vec<_> = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let calls = [
        ("tower_semantic_reindex", json!({})),
        (
            "tower_semantic_search",
            json!({"query":"anything","limit":1}),
        ),
        (
            "tower_semantic_related_files",
            json!({"path":"src.rs","limit":1}),
        ),
        (
            "tower_semantic_context_for_task",
            json!({"task":"anything","token_budget":16,"limit":1}),
        ),
    ];
    assert_eq!(
        calls.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
        semantic_support::SEMANTIC_TOOLS.to_vec()
    );
    for (name, arguments) in calls {
        assert!(names.contains(&name), "missing public semantic tool {name}");
        assert_eq!(
            harness.call(name, arguments),
            json!({"status":"unsupported","reason":"provider_not_configured"})
        );
    }
    assert!(harness.list_tools()["result"]["tools"].is_array());
}

// ── Test helpers ──────────────────────────────────────────────────────────────

/// Empty engine state — nothing indexed.
fn empty_state() -> Arc<RwLock<EngineState>> {
    Arc::new(RwLock::new(EngineState::new(
        ProjectWorkspace::new(),
        InvertedIndex::new(),
        Box::new(InMemoryStorage::new()),
        Box::new(InMemoryFs::new()),
    )))
}

/// State with one indexed file `src/client.rs` containing `"fn client() {}"`.
fn state_with_client_file() -> Arc<RwLock<EngineState>> {
    let mut workspace = ProjectWorkspace::new();
    let mut index = InvertedIndex::new();
    let mut fs = InMemoryFs::new();
    let storage = InMemoryStorage::new();

    let path = RelativePath::new("src/client.rs");
    let id = workspace
        .insert(path.clone(), FileMetadata::default())
        .unwrap();
    index.insert(id, &tokenize("src/client.rs"));
    fs.write(path, b"fn client() {}".to_vec()).unwrap();

    Arc::new(RwLock::new(EngineState::new(
        workspace,
        index,
        Box::new(storage),
        Box::new(fs),
    )))
}

fn state_with_list_dir_files() -> Arc<RwLock<EngineState>> {
    let mut workspace = ProjectWorkspace::new();
    let mut index = InvertedIndex::new();
    let mut fs = InMemoryFs::new();
    let storage = InMemoryStorage::new();

    for (path, content) in [
        ("src/a.rs", "fn a() {}"),
        ("src/b.rs", "fn b() {}"),
        ("src/net/c.rs", "fn c() {}"),
    ] {
        let path = RelativePath::new(path);
        let id = workspace
            .insert(path.clone(), FileMetadata::default())
            .unwrap();
        index.insert(id, &tokenize(path.as_str()));
        fs.write(path, content.as_bytes().to_vec()).unwrap();
    }

    Arc::new(RwLock::new(EngineState::new(
        workspace,
        index,
        Box::new(storage),
        Box::new(fs),
    )))
}

/// Build a `TowerMcpHandler` backed by the given engine state and no extensions.
fn make_handler(state: Arc<RwLock<EngineState>>) -> TowerMcpHandler {
    let ext_reg = Arc::new(RwLock::new(ExtensionRegistry::new()));
    let merged = ExtensionMergedRegistry::new(state, ext_reg);
    let sub_reg = Arc::new(Mutex::new(SubscriptionRegistry::new()));
    let diag_reader = Arc::new(NoOpDiagnosticsReader);
    TowerMcpHandler::new(merged, diag_reader, sub_reg, vec![])
}

/// Run an async test body synchronously using a new tokio runtime.
fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
        .block_on(f)
}

/// Extract the text payload from a `CallToolResult`'s first content item.
fn first_text(result: &rmcp::model::CallToolResult) -> &str {
    result
        .content
        .first()
        .and_then(|c| match c {
            rmcp::model::ContentBlock::Text(t) => Some(t.text.as_str()),
            _ => None,
        })
        .unwrap_or("")
}

async fn call_list_dir(
    client: &rmcp::service::RunningService<RoleClient, ()>,
    args: Value,
) -> Result<rmcp::model::CallToolResult, rmcp::ServiceError> {
    client
        .peer()
        .call_tool(
            CallToolRequestParams::new("tower_list_dir")
                .with_arguments(args.as_object().unwrap().clone()),
        )
        .await
}

fn list_dir_entries(result: &rmcp::model::CallToolResult) -> Vec<(String, String, String)> {
    let text = first_text(result);
    let payload: Value = serde_json::from_str(text).expect("content must be JSON");
    payload["entries"]
        .as_array()
        .expect("payload must contain entries")
        .iter()
        .map(|entry| {
            (
                entry["path"].as_str().unwrap().to_owned(),
                entry["name"].as_str().unwrap().to_owned(),
                entry["kind"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn invalid_params_error(result: Result<rmcp::model::CallToolResult, rmcp::ServiceError>) -> String {
    match result.expect_err("call must return a protocol error") {
        rmcp::ServiceError::McpError(e) => {
            assert_eq!(e.code.0, -32602, "must be -32602 (InvalidParams)");
            e.message.to_string()
        }
        other => panic!("expected McpError, got: {other:?}"),
    }
}

fn native_registry_tool_names(state: Arc<RwLock<EngineState>>) -> Vec<String> {
    NativeToolRegistry::new(state)
        .list()
        .into_iter()
        .map(|tool| tool.name)
        .collect()
}

fn dependency_search_state(workspace_root: &std::path::Path) -> Arc<RwLock<EngineState>> {
    dependency_search_state_with_storage(workspace_root, Box::new(InMemoryStorage::new()))
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct StorageProjection {
    files: BTreeMap<FileId, VirtualFile>,
    blobs: BTreeMap<[u8; 32], Vec<u8>>,
    scan_complete: bool,
}

#[derive(Clone, Default)]
struct StorageProbe {
    write_calls: Arc<Mutex<Vec<&'static str>>>,
    projection: Arc<Mutex<StorageProjection>>,
}

impl StorageProbe {
    fn snapshot(&self) -> StorageProjection {
        self.projection.lock().unwrap().clone()
    }

    fn assert_no_writes_since(&self, before: usize) {
        assert_eq!(self.write_calls.lock().unwrap().len(), before);
    }

    fn write_count(&self) -> usize {
        self.write_calls.lock().unwrap().len()
    }

    fn record_write(&self, operation: &'static str) {
        self.write_calls.lock().unwrap().push(operation);
    }
}

struct ObservedStorage {
    inner: InMemoryStorage,
    probe: StorageProbe,
}

impl ObservedStorage {
    fn new() -> (Self, StorageProbe) {
        let probe = StorageProbe::default();
        (
            Self {
                inner: InMemoryStorage::new(),
                probe: probe.clone(),
            },
            probe,
        )
    }
}

impl StoragePort for ObservedStorage {
    fn apply_reconciliation_delta(&mut self, delta: &ReconciliationDelta) -> Result<(), PortError> {
        self.probe.record_write("apply_reconciliation_delta");
        self.inner.apply_reconciliation_delta(delta)?;
        let mut projection = self.probe.projection.lock().unwrap();
        for id in &delta.removals {
            projection.files.remove(id);
        }
        for file in &delta.additions {
            projection.files.insert(file.id, file.clone());
        }
        Ok(())
    }

    fn get(&self, id: FileId) -> Result<VirtualFile, PortError> {
        self.inner.get(id)
    }

    fn put(&mut self, file: VirtualFile) -> Result<(), PortError> {
        self.probe.record_write("put");
        self.inner.put(file.clone())?;
        self.probe
            .projection
            .lock()
            .unwrap()
            .files
            .insert(file.id, file);
        Ok(())
    }

    fn put_batch(&mut self, files: &[VirtualFile]) -> Result<(), PortError> {
        self.probe.record_write("put_batch");
        self.inner.put_batch(files)?;
        let mut projection = self.probe.projection.lock().unwrap();
        for file in files {
            projection.files.insert(file.id, file.clone());
        }
        Ok(())
    }

    fn delete(&mut self, id: FileId) -> Result<(), PortError> {
        self.probe.record_write("delete");
        self.inner.delete(id)?;
        self.probe.projection.lock().unwrap().files.remove(&id);
        Ok(())
    }

    fn put_blob(&mut self, hash: ContentHash, bytes: Vec<u8>) -> Result<(), PortError> {
        self.probe.record_write("put_blob");
        self.inner.put_blob(hash, bytes.clone())?;
        self.probe
            .projection
            .lock()
            .unwrap()
            .blobs
            .insert(*hash.as_bytes(), bytes);
        Ok(())
    }

    fn get_blob(&self, hash: &ContentHash) -> Result<Vec<u8>, PortError> {
        self.inner.get_blob(hash)
    }

    fn mark_scan_complete(&mut self) -> Result<(), PortError> {
        self.probe.record_write("mark_scan_complete");
        self.inner.mark_scan_complete()?;
        self.probe.projection.lock().unwrap().scan_complete = true;
        Ok(())
    }

    fn is_scan_complete(&self) -> Result<bool, PortError> {
        self.inner.is_scan_complete()
    }
}

fn write_dependency_config(
    workspace: &std::path::Path,
    dependency: &std::path::Path,
    root_id: &str,
    limits: DependencyIndexLimits,
    ignore: &[&str],
) {
    fs::create_dir_all(workspace.join(".tower")).unwrap();
    let ignored = ignore
        .iter()
        .map(|entry| format!("\"{entry}\""))
        .collect::<Vec<_>>()
        .join(", ");
    fs::write(
        workspace.join(".tower/config.toml"),
        format!(
            "[dependencies]\nmax_files = {}\nmax_file_bytes = {}\nmax_total_bytes = {}\nignore = [{}]\n\n[[dependencies.roots]]\nid = {:?}\npath = {:?}\n",
            limits.max_files(),
            limits.max_file_bytes(),
            limits.max_total_bytes(),
            ignored,
            root_id,
            dependency
        ),
    )
    .unwrap();
}

async fn call_search_tool(
    client: &rmcp::service::RunningService<RoleClient, ()>,
    tool: &str,
    arguments: Value,
) -> Result<rmcp::model::CallToolResult, rmcp::ServiceError> {
    client
        .peer()
        .call_tool(
            CallToolRequestParams::new(tool.to_owned())
                .with_arguments(arguments.as_object().unwrap().clone()),
        )
        .await
}

fn search_payload(result: &rmcp::model::CallToolResult) -> Value {
    serde_json::from_str(first_text(result)).expect("search response must be JSON")
}

fn assert_dependency_failure_sentinels_are_private(value: &impl std::fmt::Display) {
    let public = value.to_string();
    assert!(
        !public.contains("PRIVATE_ABSOLUTE_PATH_SENTINEL"),
        "private dependency path must not reach a public boundary: {public}"
    );
    assert!(
        !public.contains("RAW_ERROR_SENTINEL"),
        "raw dependency error must not reach a public boundary: {public}"
    );
}

// ── AC1: tools/list returns native tower_* tools with schemas ────────────────

#[test]
fn tools_list_returns_native_tools_with_schemas() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .list_tools(Default::default())
            .await
            .expect("list_tools failed");

        assert_eq!(
            result.tools.len(),
            EXPECTED_NATIVE_TOOL_NAMES.len(),
            "unexpected tower_* tool count; got {}; names: {:?}",
            result.tools.len(),
            result.tools.iter().map(|t| &t.name).collect::<Vec<_>>()
        );

        let names: Vec<&str> = result.tools.iter().map(|t| t.name.as_ref()).collect();
        let mut registry_names = native_registry_tool_names(empty_state());
        registry_names.sort();
        let registry_actual: Vec<&str> = registry_names.iter().map(String::as_str).collect();
        assert_eq!(
            names, registry_actual,
            "integration tools/list must publish every native registry name in public-name order"
        );

        for expected_name in EXPECTED_NATIVE_TOOL_NAMES {
            assert!(
                names.contains(&expected_name),
                "missing tool '{expected_name}' in tools/list; got {names:?}"
            );
        }

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn configured_queryable_projects_have_stable_identities() {
    block_on(async {
        fn assert_public_connector_types(
            connector: Arc<dyn ExternalProjectConnector>,
        ) -> Arc<dyn ExternalProjectConnector> {
            connector
        }

        fn assert_public_error_type(error: Option<ExternalDaemonError>) {
            assert!(error.is_none());
        }

        let temp = tempfile::tempdir().unwrap();
        let active = temp.path().join("active");
        let alpha = temp.path().join("alpha");
        let beta = temp.path().join("beta");
        let unconfigured = temp.path().join("unconfigured");
        fs::create_dir_all(active.join(".tower")).unwrap();
        fs::create_dir_all(&alpha).unwrap();
        fs::create_dir_all(&beta).unwrap();
        fs::create_dir_all(&unconfigured).unwrap();
        fs::write(
            active.join(".tower/config.toml"),
            format!(
                "[[projects.queryable]]\nid = \"alpha-id\"\nname = \"Alpha\"\npath = \"{}\"\n\
                 [[projects.queryable]]\nid = \"beta-id\"\nname = \"Beta\"\npath = \"{}\"\n",
                alpha.display(),
                beta.display()
            ),
        )
        .unwrap();
        let projects = load(&active).unwrap().projects.queryable().clone();
        let connector = assert_public_connector_types(Arc::new(ExternalDaemonClient::new()));
        assert_public_error_type(None);
        let registry =
            ProjectQueryRegistry::new(active.clone(), projects, Duration::from_secs(1), connector);
        assert_eq!(
            registry
                .list()
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            vec!["tower_list_projects", "tower_query_project"]
        );
        let handler = TowerMcpHandler::new(
            registry,
            Arc::new(NoOpDiagnosticsReader),
            Arc::new(Mutex::new(SubscriptionRegistry::new())),
            vec![],
        );
        let client = start_server(handler).await;

        let listed_tools = client
            .peer()
            .list_tools(Default::default())
            .await
            .expect("list_tools failed");
        assert_eq!(
            listed_tools
                .tools
                .iter()
                .map(|tool| tool.name.as_ref())
                .collect::<Vec<_>>(),
            vec!["tower_list_projects", "tower_query_project"]
        );
        assert_eq!(
            Value::Object((*listed_tools.tools[0].input_schema).clone()),
            json!({"type": "object", "properties": {}})
        );
        assert_eq!(
            Value::Object((*listed_tools.tools[1].input_schema).clone()),
            json!({
                "type": "object",
                "properties": {
                    "project": {
                        "type": "object",
                        "properties": {
                            "id": {"type": "string"},
                            "name": {"type": "string"},
                            "path": {"type": "string"}
                        }
                    },
                    "tool": {"type": "string"},
                    "arguments": {"type": "object"}
                },
                "required": ["project", "tool", "arguments"]
            })
        );

        let result = client
            .peer()
            .call_tool(CallToolRequestParams::new("tower_list_projects"))
            .await
            .expect("listing configured projects must be a successful tool call");
        assert_eq!(result.is_error, Some(false));
        let listed_projects = serde_json::from_str::<Value>(first_text(&result)).unwrap();
        assert_eq!(
            listed_projects,
            json!({
                "projects": [
                    {"id": "alpha-id", "name": "Alpha", "path": alpha},
                    {"id": "beta-id", "name": "Beta", "path": beta}
                ]
            })
        );
        assert!(
            listed_projects["projects"]
                .as_array()
                .unwrap()
                .iter()
                .all(|project| project["path"] != json!(unconfigured))
        );

        // Query validation remains a JSON-RPC InvalidParams response at the
        // public RMCP boundary, rather than a generic tool-result error.
        let invalid_query = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_query_project")
                    .with_arguments(serde_json::Map::new()),
            )
            .await;
        let _ = invalid_params_error(invalid_query);

        // A mutating operation is rejected before `ExternalDaemonClient` can
        // acquire the configured target. Its numeric application code is
        // intentionally internal; RMCP exposes the fixed text and stable
        // string-coded structured payload.
        let denied = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_query_project").with_arguments(
                    serde_json::from_value(json!({
                        "project": {"id": "alpha-id"},
                        "tool": "tower_create_file",
                        "arguments": {"path": "src/new.rs", "content": "ignored"}
                    }))
                    .unwrap(),
                ),
            )
            .await
            .expect("read-only boundary must return a tool result");
        assert_eq!(denied.is_error, Some(true));
        assert_eq!(
            first_text(&denied),
            "external project operation is not permitted"
        );
        assert_eq!(
            denied.structured_content,
            Some(json!({
                "code": "external_read_only_boundary",
                "project": {"id": "alpha-id", "name": "Alpha"},
                "operation": "tower_create_file"
            }))
        );
        assert!(!temp.path().join("alpha/.tower").exists());
        assert!(!temp.path().join("beta/.tower").exists());
        client.cancel().await.expect("cancel failed");

        let empty_registry = ProjectQueryRegistry::new(
            active,
            QueryableProjects::default(),
            Duration::from_secs(1),
            Arc::new(ExternalDaemonClient::new()),
        );
        let empty_handler = TowerMcpHandler::new(
            empty_registry,
            Arc::new(NoOpDiagnosticsReader),
            Arc::new(Mutex::new(SubscriptionRegistry::new())),
            vec![],
        );
        let empty_client = start_server(empty_handler).await;
        let empty_result = empty_client
            .peer()
            .call_tool(CallToolRequestParams::new("tower_list_projects"))
            .await
            .expect("empty listing must be a successful tool call");
        assert_eq!(empty_result.is_error, Some(false));
        assert_eq!(
            serde_json::from_str::<Value>(first_text(&empty_result)).unwrap(),
            json!({"projects": []})
        );
        empty_client.cancel().await.expect("cancel failed");
    });
}

// ── T008: tower_list_dir MCP integration coverage ───────────────────────────

#[test]
fn list_dir_tools_list_exposes_object_schema() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .list_tools(Default::default())
            .await
            .expect("list_tools failed");
        let tool = result
            .tools
            .iter()
            .find(|tool| tool.name == "tower_list_dir")
            .expect("tools/list must expose tower_list_dir");

        assert_eq!(tool.input_schema["type"], "object");
        assert!(
            tool.input_schema["properties"].is_object(),
            "tower_list_dir must expose object input properties"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn list_dir_returns_direct_and_recursive_entries() {
    block_on(async {
        let state = state_with_list_dir_files();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = call_list_dir(&client, json!({ "path": "src" }))
            .await
            .expect("tower_list_dir must not return a protocol error");

        assert_eq!(result.is_error, Some(false));
        assert_eq!(
            list_dir_entries(&result),
            vec![
                ("src/a.rs".to_owned(), "a.rs".to_owned(), "file".to_owned()),
                ("src/b.rs".to_owned(), "b.rs".to_owned(), "file".to_owned()),
                ("src/net".to_owned(), "net".to_owned(), "dir".to_owned()),
            ]
        );

        let text = first_text(&result);
        let payload: Value = serde_json::from_str(text).expect("content must be JSON");
        let entries = payload["entries"]
            .as_array()
            .expect("entries must be array");

        for entry in entries {
            assert!(entry.get("path").and_then(Value::as_str).is_some());
            assert!(entry.get("name").and_then(Value::as_str).is_some());
            assert!(entry.get("kind").and_then(Value::as_str).is_some());
        }

        let recursive_result = call_list_dir(&client, json!({ "path": "src", "recursive": true }))
            .await
            .expect("tower_list_dir must not return a protocol error");
        let recursive_entries = list_dir_entries(&recursive_result);

        assert!(
            recursive_entries
                .iter()
                .any(|(path, name, kind)| path == "src/net/c.rs"
                    && name == "c.rs"
                    && kind == "file"),
            "recursive listing must include src/net/c.rs; got {recursive_entries:?}"
        );

        let depth_limited_result = call_list_dir(
            &client,
            json!({ "path": "src", "recursive": true, "max_depth": 1 }),
        )
        .await
        .expect("tower_list_dir must not return a protocol error");
        let depth_limited_entries = list_dir_entries(&depth_limited_result);

        assert!(
            depth_limited_entries
                .iter()
                .any(|(path, name, kind)| path == "src/net" && name == "net" && kind == "dir"),
            "max_depth:1 listing must include src/net; got {depth_limited_entries:?}"
        );
        assert!(
            !depth_limited_entries
                .iter()
                .any(|(path, _, _)| path == "src/net/c.rs"),
            "max_depth:1 listing must exclude src/net/c.rs; got {depth_limited_entries:?}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn list_dir_missing_prefix_returns_empty_entries() {
    block_on(async {
        let state = state_with_list_dir_files();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = call_list_dir(&client, json!({ "path": "missing" }))
            .await
            .expect("tower_list_dir must not return a protocol error");

        assert_eq!(result.is_error, Some(false));
        assert!(
            list_dir_entries(&result).is_empty(),
            "missing prefix must return an empty entries array"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn list_dir_rejects_invalid_depth_options() {
    block_on(async {
        let state = state_with_list_dir_files();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let message = invalid_params_error(
            call_list_dir(&client, json!({ "path": "src", "max_depth": 1 })).await,
        );

        assert!(
            message.contains("max_depth"),
            "InvalidParams message must mention max_depth; got {message:?}"
        );

        let message = invalid_params_error(
            call_list_dir(
                &client,
                json!({ "path": "src", "recursive": true, "max_depth": 0 }),
            )
            .await,
        );

        assert!(
            message.contains("max_depth"),
            "InvalidParams message must mention max_depth; got {message:?}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn list_dir_tracked_file_path_returns_invalid_params_without_entries_payload() {
    block_on(async {
        let state = state_with_list_dir_files();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let message =
            invalid_params_error(call_list_dir(&client, json!({ "path": "src/a.rs" })).await);

        assert!(
            message.contains("src/a.rs"),
            "NotADirectory InvalidParams message must include requested path; got {message:?}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn list_dir_after_create_file_shows_newly_tracked_file() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let create_result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_file").with_arguments(
                    json!({"path": "src/generated.rs", "content": "pub fn generated() {}"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("create_file call must not return protocol error");
        assert_eq!(create_result.is_error, Some(false));

        let result = call_list_dir(&client, json!({ "path": "src" }))
            .await
            .expect("tower_list_dir must not return a protocol error");
        let entries = list_dir_entries(&result);

        assert!(
            entries.iter().any(|(path, name, kind)| {
                path == "src/generated.rs" && name == "generated.rs" && kind == "file"
            }),
            "list_dir must include newly created file; got {entries:?}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── AC2: tower_find_file round-trip ───────────────────────────────────────────

#[test]
fn ac2_find_file_returns_matching_paths() {
    block_on(async {
        let state = state_with_client_file();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_find_file")
                    .with_arguments(json!({"query": "client"}).as_object().unwrap().clone()),
            )
            .await
            .expect("call_tool must not return a protocol error");

        assert_eq!(
            result.is_error,
            Some(false),
            "find_file must succeed: {result:?}"
        );

        let text = first_text(&result);
        let payload: Value = serde_json::from_str(text).expect("content must be JSON");
        let paths = payload["paths"]
            .as_array()
            .expect("payload must have 'paths'");
        let path_strings: Vec<&str> = paths.iter().filter_map(Value::as_str).collect();

        assert!(
            path_strings.contains(&"src/client.rs"),
            "tower_find_file must return src/client.rs; got {path_strings:?}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── AC3: tower_create_file then tower_find_file finds it ─────────────────────

#[test]
fn ac3_create_file_then_find_file_locates_new_file() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        // Step 1: create.
        let create_result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_file").with_arguments(
                    json!({"path": "src/widget.rs", "content": "pub struct Widget;"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("create_file call must not return protocol error");

        assert_eq!(
            create_result.is_error,
            Some(false),
            "create_file must succeed: {create_result:?}"
        );

        // Step 2: find.
        let find_result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_find_file")
                    .with_arguments(json!({"query": "widget"}).as_object().unwrap().clone()),
            )
            .await
            .expect("find_file call must not return protocol error");

        assert_eq!(
            find_result.is_error,
            Some(false),
            "find_file must succeed: {find_result:?}"
        );

        let text = first_text(&find_result);
        let payload: Value = serde_json::from_str(text).unwrap();
        let paths = payload["paths"].as_array().unwrap();
        let path_strings: Vec<&str> = paths.iter().filter_map(Value::as_str).collect();
        assert!(
            path_strings.contains(&"src/widget.rs"),
            "newly created file must be findable via tower_find_file; got {path_strings:?}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── AC4: malformed args → protocol-level InvalidParams error ─────────────────

#[test]
fn ac4_missing_query_returns_invalid_params() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        // Call tower_find_file without the required 'query' field.
        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_find_file")
                    .with_arguments(serde_json::Map::new()), // missing "query"
            )
            .await;

        // InvalidArgs → rmcp protocol error (Err).
        assert!(
            result.is_err(),
            "missing 'query' must return a protocol error (InvalidParams)"
        );
        let svc_err = result.unwrap_err();
        let code = match svc_err {
            rmcp::ServiceError::McpError(e) => e.code.0,
            other => panic!("expected McpError, got: {other:?}"),
        };
        assert_eq!(code, -32602, "must be -32602 (InvalidParams)");

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn ac4_missing_content_for_create_file_returns_invalid_params() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_file")
                    .with_arguments(json!({"path": "ghost.rs"}).as_object().unwrap().clone()),
            )
            .await;

        assert!(
            result.is_err(),
            "missing 'content' must return a protocol error"
        );
        let code = match result.unwrap_err() {
            rmcp::ServiceError::McpError(e) => e.code.0,
            other => panic!("expected McpError, got: {other:?}"),
        };
        assert_eq!(code, -32602);

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn ac4_invalid_args_cause_no_state_change() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        // Try to create with missing 'content' — must fail without touching state.
        let _ = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_file")
                    .with_arguments(json!({"path": "ghost.rs"}).as_object().unwrap().clone()),
            )
            .await; // error expected; we don't assert here

        // find_file must return nothing — ghost.rs was not created.
        let find_result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_find_file")
                    .with_arguments(json!({"query": "ghost"}).as_object().unwrap().clone()),
            )
            .await
            .expect("find_file must not return protocol error");

        let text = first_text(&find_result);
        let payload: Value = serde_json::from_str(text).unwrap();
        let paths = payload["paths"].as_array().unwrap();
        assert!(
            paths.is_empty(),
            "failed create_file must leave workspace unchanged; ghost.rs must not be findable"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── AC5: tower_delete_file on missing file → is_error:true ───────────────────
//
// In the rmcp migration, tool-execution errors are returned as CallToolResult
// with is_error:true (per MCP spec). ResourceNotFound is a tool execution error,
// not a protocol error, so it comes back as Ok(is_error:true) rather than
// a JSON-RPC error response.

#[test]
fn ac5_delete_missing_file_returns_is_error_true() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_delete_file").with_arguments(
                    json!({"path": "does_not_exist.rs"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("delete_file must succeed at the RPC level");

        assert_eq!(
            result.is_error,
            Some(true),
            "delete of missing file must return is_error:true"
        );

        let text = first_text(&result);
        assert!(
            text.to_lowercase().contains("not found") || text.to_lowercase().contains("resource"),
            "error message must mention not-found; got: {text}"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── Multi-tool sequence: create → search → delete ─────────────────────────────

#[test]
fn full_sequence_create_search_delete() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        // 1. Create a file.
        let r1 = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_file").with_arguments(
                    json!({"path": "src/engine.rs", "content": "pub fn run() {}"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("create must not return protocol error");
        assert_eq!(r1.is_error, Some(false), "create must succeed: {r1:?}");

        // 2. Search for content inside the file.
        let r2 = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_search_text")
                    .with_arguments(json!({"pattern": "run"}).as_object().unwrap().clone()),
            )
            .await
            .expect("search must not return protocol error");
        assert_eq!(r2.is_error, Some(false), "search must succeed: {r2:?}");
        let text2 = first_text(&r2);
        let payload2: Value = serde_json::from_str(text2).unwrap();
        let matches = payload2["matches"].as_array().unwrap();
        assert!(!matches.is_empty(), "search_text must find 'run'");

        // 3. Delete the file.
        let r3 = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_delete_file").with_arguments(
                    json!({"path": "src/engine.rs"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("delete must not return protocol error");
        assert_eq!(r3.is_error, Some(false), "delete must succeed: {r3:?}");

        // 4. Find should now return nothing.
        let r4 = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_find_file")
                    .with_arguments(json!({"query": "engine"}).as_object().unwrap().clone()),
            )
            .await
            .expect("find_file must not return protocol error");
        let text4 = first_text(&r4);
        let payload4: Value = serde_json::from_str(text4).unwrap();
        assert!(
            payload4["paths"].as_array().unwrap().is_empty(),
            "deleted file must not be findable"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn search_text_ignores_invalid_utf8_and_preserves_valid_results() {
    let _guard = STDERR_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    block_on(async {
        const PATTERN: &str = "needle";
        const VALID_LINE_SENTINEL: &str = "PRIVATE_VALID_LINE_SENTINEL";
        const INVALID_BYTES_SENTINEL: &str = "PRIVATE_INVALID_BYTES_SENTINEL";

        let mut workspace = ProjectWorkspace::new();
        let mut index = InvertedIndex::new();
        let mut fs = InMemoryFs::new();

        for (path, content) in [
            (
                "src/a.rs",
                format!("preamble\n{PATTERN} {VALID_LINE_SENTINEL}\n").into_bytes(),
            ),
            (
                "src/middle.bin",
                [
                    PATTERN.as_bytes(),
                    b" ",
                    INVALID_BYTES_SENTINEL.as_bytes(),
                    &[0xff],
                ]
                .concat(),
            ),
            ("src/z.rs", format!("{PATTERN} omega\n").into_bytes()),
        ] {
            let path = RelativePath::new(path);
            let id = workspace
                .insert(path.clone(), FileMetadata::default())
                .unwrap();
            index.insert(id, &tokenize(path.as_str()));
            fs.write(path, content).unwrap();
        }

        let state = Arc::new(RwLock::new(EngineState::new(
            workspace,
            index,
            Box::new(InMemoryStorage::new()),
            Box::new(fs),
        )));
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let listed = client
            .peer()
            .list_tools(Default::default())
            .await
            .expect("list_tools failed");
        let descriptor = listed
            .tools
            .iter()
            .find(|tool| tool.name == "tower_search_text")
            .expect("tools/list must expose tower_search_text");
        assert_eq!(descriptor.input_schema["required"], json!(["pattern"]));
        assert_eq!(
            descriptor.input_schema["examples"],
            json!([
                {
                    "pattern": "needle",
                    "scope": {"workspace": true, "dependencies": false}
                },
                {
                    "pattern": "needle",
                    "scope": {"workspace": false, "dependencies": true}
                }
            ])
        );
        assert!(
            descriptor.input_schema["properties"].get("limit").is_none(),
            "the public search descriptor must not expose the internal result cap"
        );

        let request = json!({"pattern": PATTERN});
        assert!(request.get("scope").is_none());
        assert!(request.get("limit").is_none());
        let mut stderr = gag::BufferRedirect::stderr().expect("stderr capture must install");
        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_search_text")
                    .with_arguments(request.as_object().unwrap().clone()),
            )
            .await
            .expect("invalid UTF-8 files must not turn text search into a protocol error");
        assert_eq!(
            result.is_error,
            Some(false),
            "invalid UTF-8 files must be skipped successfully: {result:?}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(first_text(&result)).unwrap(),
            json!({
                "matches": [
                    {
                        "path": "src/a.rs",
                        "line_number": 2,
                        "line_content": format!("{PATTERN} {VALID_LINE_SENTINEL}")
                    },
                    {
                        "path": "src/z.rs",
                        "line_number": 1,
                        "line_content": format!("{PATTERN} omega")
                    }
                ]
            })
        );

        client.cancel().await.expect("cancel failed");

        let mut captured_stderr = String::new();
        stderr
            .read_to_string(&mut captured_stderr)
            .expect("captured stderr must be readable");
        for sentinel in [PATTERN, VALID_LINE_SENTINEL, INVALID_BYTES_SENTINEL] {
            assert!(
                !captured_stderr.contains(sentinel),
                "public text search must not emit fixture sentinels to stderr"
            );
        }
    });
}

// ── tower_global_replace ──────────────────────────────────────────────────────

#[test]
fn global_replace_returns_files_changed_count() {
    block_on(async {
        let state = state_with_client_file();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_global_replace").with_arguments(
                    json!({"target": "client", "replacement": "server"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("global_replace must not return protocol error");

        assert_eq!(
            result.is_error,
            Some(false),
            "global_replace must succeed: {result:?}"
        );

        let text = first_text(&result);
        let payload: Value = serde_json::from_str(text).unwrap();
        assert!(
            payload["files_changed"].as_u64().unwrap_or(0) >= 1,
            "global_replace must report files_changed >= 1"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── tower_read_file ───────────────────────────────────────────────────────────

#[test]
fn read_file_returns_content() {
    block_on(async {
        let state = state_with_client_file();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_read_file").with_arguments(
                    json!({"path": "src/client.rs"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("read_file must not return protocol error");

        assert_eq!(
            result.is_error,
            Some(false),
            "read_file must succeed: {result:?}"
        );

        let text = first_text(&result);
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(
            payload["content"].as_str().unwrap(),
            "fn client() {}",
            "read_file must return exact content"
        );

        client.cancel().await.expect("cancel failed");
    });
}

#[test]
fn read_file_on_missing_path_returns_is_error_true() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_read_file")
                    .with_arguments(json!({"path": "missing.rs"}).as_object().unwrap().clone()),
            )
            .await
            .expect("read_file must succeed at RPC level");

        assert_eq!(
            result.is_error,
            Some(true),
            "read_file on missing path must return is_error:true"
        );

        client.cancel().await.expect("cancel failed");
    });
}

// ── tower_create_directory ────────────────────────────────────────────────────

#[test]
fn create_directory_succeeds() {
    block_on(async {
        let state = empty_state();
        let handler = make_handler(state);
        let client = start_server(handler).await;

        let result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_directory")
                    .with_arguments(json!({"path": "a/b/c"}).as_object().unwrap().clone()),
            )
            .await
            .expect("create_directory must not return protocol error");

        assert_eq!(
            result.is_error,
            Some(false),
            "create_directory must succeed: {result:?}"
        );

        let text = first_text(&result);
        let payload: Value = serde_json::from_str(text).unwrap();
        assert_eq!(payload["created"], true);

        client.cancel().await.expect("cancel failed");
    });
}

// ── tower_rename_path ───────────────────────────────────────────────────────

fn call_native_rename(
    state: Arc<RwLock<EngineState>>,
    args: Value,
) -> Result<Value, core_engine::adapters::mcp::ToolError> {
    NativeToolRegistry::new(state).call(
        "tower_rename_path",
        args,
        &core_engine::domain::NeverCancelled,
    )
}

/// Canonical public examples.  Keep these literals independent of the
/// serializer under test so a wire-format regression cannot update both sides
/// of an assertion at once.
fn rename_result_fixture(status: &str) -> Value {
    let plan = json!({
        "moves": [{"source": "src/old.rs", "destination": "src/new.rs", "kind": "file"}],
        "edits": [],
        "semantic_policy": "none"
    });

    match status {
        "preview" => json!({"status": "preview", "plan": plan, "errors": []}),
        "applied" => json!({"status": "applied", "plan": plan, "errors": []}),
        "unsupported" => json!({
            "status": "unsupported",
            "plan": plan,
            "errors": [{"code": "semantic_unsupported", "message": "Semantic rename is unavailable"}]
        }),
        "rejected" => json!({
            "status": "rejected",
            "plan": {"moves": [], "edits": [], "semantic_policy": "none"},
            "errors": [{"code": "source_not_found", "path": "missing.rs", "message": "Source path was not found"}]
        }),
        "partial" => json!({
            "status": "partial",
            "plan": plan,
            "errors": [{"code": "persistence_error", "message": "Persistence operation failed"}]
        }),
        other => panic!("unknown path-rename fixture status: {other}"),
    }
}

fn typed_rename_result_fixture(status: &str) -> WirePathRenameResult {
    serde_json::from_value(rename_result_fixture(status)).unwrap_or_else(|error| {
        panic!("{status} fixture must deserialize as PathRenameResult: {error}")
    })
}

fn state_with_paths(paths: &[(&str, &str)]) -> Arc<RwLock<EngineState>> {
    let mut workspace = ProjectWorkspace::new();
    let mut index = InvertedIndex::new();
    let mut fs = InMemoryFs::new();

    for (path, content) in paths {
        let path = RelativePath::new(*path);
        let id = workspace
            .insert(path.clone(), FileMetadata::default())
            .unwrap();
        index.insert(id, &tokenize(path.as_str()));
        fs.write(path, content.as_bytes().to_vec()).unwrap();
    }

    Arc::new(RwLock::new(EngineState::new(
        workspace,
        index,
        Box::new(InMemoryStorage::new()),
        Box::new(fs),
    )))
}

#[derive(Default)]
struct RenamePersistenceFailure {
    inner: InMemoryStorage,
}

impl StoragePort for RenamePersistenceFailure {
    fn apply_reconciliation_delta(&mut self, _: &ReconciliationDelta) -> Result<(), PortError> {
        Err(PortError::WriteFailed(
            "PRIVATE_PERSISTENCE_SENTINEL".to_owned(),
        ))
    }

    fn get(
        &self,
        id: core_engine::domain::FileId,
    ) -> Result<core_engine::domain::VirtualFile, PortError> {
        self.inner.get(id)
    }

    fn put(&mut self, file: core_engine::domain::VirtualFile) -> Result<(), PortError> {
        self.inner.put(file)
    }

    fn put_batch(&mut self, files: &[core_engine::domain::VirtualFile]) -> Result<(), PortError> {
        self.inner.put_batch(files)
    }

    fn delete(&mut self, id: core_engine::domain::FileId) -> Result<(), PortError> {
        self.inner.delete(id)
    }

    fn put_blob(
        &mut self,
        hash: core_engine::domain::ContentHash,
        bytes: Vec<u8>,
    ) -> Result<(), PortError> {
        self.inner.put_blob(hash, bytes)
    }

    fn get_blob(&self, hash: &core_engine::domain::ContentHash) -> Result<Vec<u8>, PortError> {
        self.inner.get_blob(hash)
    }

    fn mark_scan_complete(&mut self) -> Result<(), PortError> {
        self.inner.mark_scan_complete()
    }

    fn is_scan_complete(&self) -> Result<bool, PortError> {
        self.inner.is_scan_complete()
    }
}

#[test]
fn rename_path_is_registered_with_the_exact_public_schema_and_dispatch() {
    let state = empty_state();
    let mut registry = NativeToolRegistry::new(state);
    let descriptor = registry
        .list()
        .into_iter()
        .find(|tool| tool.name == "tower_rename_path")
        .expect("tower_rename_path must be listed");

    assert_eq!(
        descriptor.input_schema,
        json!({
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "dry_run": {"type": "boolean", "default": false},
                "semantic_policy": {"type": "string", "enum": ["none", "best_effort", "required"]},
                "expected_versions": {
                    "type": "object",
                    "additionalProperties": {"type": "string", "pattern": "^[0-9A-Fa-f]{64}$"},
                    "default": {}
                }
            },
            "required": ["source", "destination", "semantic_policy"],
            "additionalProperties": false
        })
    );
    assert_eq!(
        descriptor.input_schema,
        serde_json::from_str::<Value>(PATH_RENAME_REQUEST_SCHEMA_JSON)
            .expect("canonical request schema must be valid JSON"),
        "the registered descriptor must remain independently schema-compatible"
    );

    let request_fixture = json!({
        "source": "src/old.rs",
        "destination": "src/new.rs",
        "dry_run": false,
        "semantic_policy": "none",
        "expected_versions": {"src/old.rs": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
    });
    let typed_request: WirePathRenameRequest = serde_json::from_value(request_fixture.clone())
        .expect("canonical request fixture must deserialize through the public DTO");
    assert_eq!(
        serde_json::to_value(typed_request).expect("request fixture must serialize"),
        request_fixture,
        "typed request serialization must retain the exact public fixture"
    );

    for status in ["preview", "applied", "unsupported", "rejected", "partial"] {
        assert_eq!(
            serde_json::to_value(typed_rename_result_fixture(status))
                .expect("result fixture must serialize"),
            rename_result_fixture(status),
            "typed {status} result serialization must retain the entire public fixture"
        );
    }

    let error = registry
        .call(
            "tower_rename_path",
            json!({"source": "missing.rs", "destination": "renamed.rs", "semantic_policy": "none"}),
            &core_engine::domain::NeverCancelled,
        )
        .expect("domain rejection must be a successful structured payload");
    assert_eq!(error, rename_result_fixture("rejected"));
}

#[test]
fn rename_path_validates_all_public_fields_and_malformed_cas_fails_closed() {
    let malformed = [
        json!({"source": 7, "destination": "b.rs", "semantic_policy": "none"}),
        json!({"source": "a.rs", "destination": false, "semantic_policy": "none"}),
        json!({"source": "a.rs", "destination": "b.rs", "dry_run": "yes", "semantic_policy": "none"}),
        json!({"source": "a.rs", "destination": "b.rs", "semantic_policy": "sometimes"}),
        json!({"source": "a.rs", "destination": "b.rs", "semantic_policy": "none", "expected_versions": []}),
        json!({"source": "a.rs", "destination": "b.rs", "semantic_policy": "none", "expected_versions": {"a.rs": 42}}),
        json!({"source": "a.rs", "destination": "b.rs", "semantic_policy": "none", "expected_versions": {"a.rs": "abc"}}),
        json!({"source": "a.rs", "destination": "b.rs", "semantic_policy": "none", "unknown": true}),
    ];

    for args in malformed {
        let error =
            call_native_rename(empty_state(), args).expect_err("malformed request must fail");
        assert!(
            matches!(error, core_engine::adapters::mcp::ToolError::InvalidArgs(_)),
            "malformed request must map to invalid arguments: {error:?}"
        );
    }
}

#[test]
fn rename_path_error_code_fixtures_are_one_to_one_and_use_public_messages() {
    let cases = [
        (
            PathRenameErrorCode::SourceNotFound,
            "source_not_found",
            "Source path was not found",
        ),
        (
            PathRenameErrorCode::DestinationExists,
            "destination_exists",
            "Destination path already exists",
        ),
        (
            PathRenameErrorCode::IdenticalPaths,
            "identical_paths",
            "Source and destination paths are identical",
        ),
        (
            PathRenameErrorCode::DestinationInsideSource,
            "destination_inside_source",
            "Destination is inside the source path",
        ),
        (
            PathRenameErrorCode::DestinationExcluded,
            "destination_excluded",
            "Destination path is excluded",
        ),
        (
            PathRenameErrorCode::WorkspaceEscape,
            "workspace_escape",
            "Path is outside the workspace",
        ),
        (
            PathRenameErrorCode::DuplicateDestination,
            "duplicate_destination",
            "Multiple moves have the same destination",
        ),
        (
            PathRenameErrorCode::InvalidExpectedVersion,
            "invalid_expected_version",
            "Expected version is invalid",
        ),
        (
            PathRenameErrorCode::SemanticUnsupported,
            "semantic_unsupported",
            "Semantic rename is unavailable",
        ),
        (
            PathRenameErrorCode::SemanticBackend,
            "semantic_backend",
            "Semantic planning failed",
        ),
        (
            PathRenameErrorCode::FilesystemError,
            "filesystem_error",
            "Filesystem operation failed",
        ),
        (
            PathRenameErrorCode::CasConflict,
            "cas_conflict",
            "File changed before semantic edits were applied",
        ),
        (
            PathRenameErrorCode::PersistenceError,
            "persistence_error",
            "Persistence operation failed",
        ),
    ];

    for (code, expected_code, expected_message) in cases {
        let error = PathRenameError {
            code,
            path: Some("src/public.rs".to_owned()),
            // The serializer must discard this backend string, not preserve it.
            message: "PRIVATE_RAW_BACKEND_SENTINEL".to_owned(),
        };
        assert_eq!(
            serde_json::to_value(error).expect("public error fixture must serialize"),
            json!({"code": expected_code, "path": "src/public.rs", "message": expected_message}),
            "{expected_code} must have its own stable public code and message"
        );
    }
}

#[test]
fn rename_path_error_serialization_redacts_all_forbidden_boundary_sentinels() {
    let sentinels = [
        "/absolute/PRIVATE_ABSOLUTE_PATH_SENTINEL",
        "file:///PRIVATE_EXTERNAL_URI_SENTINEL",
        "PRIVATE_REPLACEMENT_CONTENT_SENTINEL",
        "PRIVATE_WORKSPACE_EXTERNAL_CONTENT_SENTINEL",
        "PRIVATE_RAW_BACKEND_SENTINEL",
    ];
    let error = PathRenameError {
        code: PathRenameErrorCode::FilesystemError,
        path: Some(sentinels[0].to_owned()),
        message: sentinels.join(" "),
    };
    let serialized = serde_json::to_string(&error).expect("public error must serialize");

    for sentinel in sentinels {
        assert!(
            !serialized.contains(sentinel),
            "the public error/message boundary must redact {sentinel}"
        );
    }
    assert_eq!(
        serde_json::from_str::<Value>(&serialized).expect("error JSON"),
        json!({"code": "filesystem_error", "message": "Filesystem operation failed"})
    );

    let preview = json!({
        "status": "preview",
        "plan": {
            "moves": [{"source": "src/old.rs", "destination": "src/new.rs", "kind": "file"}],
            "edits": [{
                "path": "src/old.rs",
                "start_byte": 0,
                "end_byte": 2,
                "replacement": "PRIVATE_REPLACEMENT_CONTENT_SENTINEL",
                "base_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }],
            "semantic_policy": "best_effort"
        },
        "errors": []
    });
    let typed_preview: WirePathRenameResult = serde_json::from_value(preview.clone())
        .expect("successful preview fixture must be a typed public result");
    assert_eq!(
        serde_json::to_value(typed_preview).expect("preview serialization"),
        preview,
        "replacement content is intentionally retained in successful preview edits"
    );
}

#[test]
fn rename_path_rejects_an_ignored_destination_via_the_real_exclusion_adapter_without_mutation() {
    let root = tempfile::tempdir().expect("temporary workspace");
    std::fs::write(root.path().join(".towerignore"), b"ignored.rs\n")
        .expect("write real ignore policy");
    std::fs::create_dir_all(root.path().join("src")).expect("create source directory");
    std::fs::write(root.path().join("src/old.rs"), b"fn old() {}").expect("write source file");

    let source = RelativePath::new("src/old.rs");
    let mut workspace = ProjectWorkspace::new();
    let id = workspace
        .insert(source.clone(), FileMetadata::default())
        .expect("seed workspace source");
    let before_workspace: Vec<_> = workspace
        .snapshot()
        .files
        .into_iter()
        .map(|file| (file.path, file.id))
        .collect();
    let mut index = InvertedIndex::new();
    index.insert(id, &tokenize(source.as_str()));
    let mut storage = InMemoryStorage::new();
    let mut filesystem = RealFs::new(root.path());
    let exclusions = WorkspacePathExclusion::new(root.path().to_path_buf())
        .expect("real workspace exclusion adapter");

    let error = FileMutationService::new(
        &mut filesystem,
        &mut workspace,
        &mut index,
        &mut storage,
        &NoOpExtensionHost,
    )
    .plan_path_rename(
        PathRenameRequest {
            source: source.clone(),
            destination: RelativePath::new("ignored.rs"),
            dry_run: false,
            semantic_policy: PathRenameSemanticPolicy::None,
            expected_versions: Default::default(),
        },
        &exclusions,
    )
    .expect_err("a real .towerignore match must reject a native path rename");

    assert!(matches!(
        error,
        DomainPathRenameError::DestinationExcluded { .. }
    ));
    let after_workspace: Vec<_> = workspace
        .snapshot()
        .files
        .into_iter()
        .map(|file| (file.path, file.id))
        .collect();
    assert_eq!(
        after_workspace, before_workspace,
        "workspace must not change"
    );
    assert!(
        filesystem.exists(&source),
        "source file must remain on disk"
    );
    assert!(
        !filesystem.exists(&RelativePath::new("ignored.rs")),
        "destination must not be created"
    );
    assert!(
        storage.get(id).is_err(),
        "rejected planning must not persist a record"
    );
}

#[test]
fn rename_path_applies_native_file_move_and_serializes_the_exact_result() {
    let state = state_with_paths(&[("src/old.rs", "fn old() {}")]);
    let result = call_native_rename(
        Arc::clone(&state),
        json!({"source": "src/old.rs", "destination": "src/new.rs", "semantic_policy": "none"}),
    )
    .unwrap();

    assert_eq!(result, rename_result_fixture("applied"));
    let guard = state.read().unwrap();
    let workspace = guard.workspace.read().unwrap();
    assert!(
        workspace
            .get_by_path(&RelativePath::new("src/old.rs"))
            .is_none()
    );
    assert!(
        workspace
            .get_by_path(&RelativePath::new("src/new.rs"))
            .is_some()
    );
}

#[test]
fn rename_path_applies_native_directory_move_with_one_root_filesystem_mutation() {
    let state = state_with_paths(&[("src/a.rs", "a"), ("src/nested/b.rs", "b")]);
    let result = call_native_rename(
        Arc::clone(&state),
        json!({"source": "src", "destination": "lib", "semantic_policy": "none"}),
    )
    .unwrap();

    assert_eq!(result["status"], "applied");
    assert_eq!(
        result["plan"]["moves"],
        json!([
            {"source": "src", "destination": "lib", "kind": "directory"},
            {"source": "src/a.rs", "destination": "lib/a.rs", "kind": "file"},
            {"source": "src/nested/b.rs", "destination": "lib/nested/b.rs", "kind": "file"}
        ])
    );
    let guard = state.read().unwrap();
    let workspace = guard.workspace.read().unwrap();
    assert!(
        workspace
            .get_by_path(&RelativePath::new("lib/a.rs"))
            .is_some()
    );
    assert!(
        workspace
            .get_by_path(&RelativePath::new("lib/nested/b.rs"))
            .is_some()
    );
}

#[test]
fn rename_path_rejects_missing_and_workspace_external_sources_without_mutation() {
    for (source, expected_code) in [
        ("missing.rs", "source_not_found"),
        ("../PRIVATE_EXTERNAL_SENTINEL.rs", "workspace_escape"),
    ] {
        let state = state_with_paths(&[("src/kept.rs", "kept")]);
        let before = state
            .read()
            .unwrap()
            .workspace
            .read()
            .unwrap()
            .snapshot()
            .files;
        let result = call_native_rename(
            Arc::clone(&state),
            json!({"source": source, "destination": "src/moved.rs", "semantic_policy": "none"}),
        )
        .expect("domain rejection must be returned as a structured result");

        assert_eq!(result["status"], "rejected");
        assert_eq!(result["errors"][0]["code"], expected_code);
        assert!(
            result["errors"][0]["message"].is_string(),
            "{expected_code} must include a stable public error message"
        );
        assert_eq!(
            state
                .read()
                .unwrap()
                .workspace
                .read()
                .unwrap()
                .snapshot()
                .files,
            before
        );
        assert!(!result.to_string().contains("PRIVATE_EXTERNAL_SENTINEL"));
    }
}

#[test]
fn rename_path_required_semantics_without_lsp_returns_structured_unsupported() {
    let result = call_native_rename(
        state_with_paths(&[("src/old.rs", "fn old() {}")]),
        json!({"source": "src/old.rs", "destination": "src/new.rs", "semantic_policy": "required"}),
    )
    .expect("unsupported semantic planning is a successful structured result");

    let mut expected = rename_result_fixture("unsupported");
    expected["plan"]["semantic_policy"] = json!("required");
    assert_eq!(result, expected);
}

#[test]
fn rename_path_dry_run_returns_exact_preview_and_does_not_mutate() {
    let state = state_with_paths(&[("src/old.rs", "fn old() {}")]);
    let result = call_native_rename(
        Arc::clone(&state),
        json!({"source": "src/old.rs", "destination": "src/new.rs", "dry_run": true, "semantic_policy": "none"}),
    )
    .unwrap();

    assert_eq!(result, rename_result_fixture("preview"));
    let guard = state.read().unwrap();
    let workspace = guard.workspace.read().unwrap();
    assert!(
        workspace
            .get_by_path(&RelativePath::new("src/old.rs"))
            .is_some()
    );
    assert!(
        workspace
            .get_by_path(&RelativePath::new("src/new.rs"))
            .is_none()
    );
}

#[test]
fn rename_path_persistence_failure_returns_sanitized_structured_partial() {
    let mut workspace = ProjectWorkspace::new();
    let mut index = InvertedIndex::new();
    let mut fs = InMemoryFs::new();
    let source = RelativePath::new("src/old.rs");
    let id = workspace
        .insert(source.clone(), FileMetadata::default())
        .unwrap();
    index.insert(id, &tokenize(source.as_str()));
    fs.write(source, b"fn old() {}".to_vec()).unwrap();
    let state = Arc::new(RwLock::new(EngineState::new(
        workspace,
        index,
        Box::new(RenamePersistenceFailure::default()),
        Box::new(fs),
    )));

    let result = call_native_rename(
        state,
        json!({"source": "src/old.rs", "destination": "src/new.rs", "semantic_policy": "none"}),
    )
    .expect("post-move persistence failure must remain a successful structured payload");

    assert_eq!(result, rename_result_fixture("partial"));
    assert!(!result.to_string().contains("PRIVATE_PERSISTENCE_SENTINEL"));
}

#[test]
fn search_includes_configured_dependencies_only_when_requested() {
    block_on(async {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        let dependency = fixture.path().join("lib #1");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(dependency.join("src")).unwrap();
        fs::write(workspace.join("workspace.rs"), "workspace_unique\n").unwrap();
        fs::write(dependency.join("src/a b.rs"), "dependency_unique_line\n").unwrap();
        write_dependency_config(
            &workspace,
            &dependency,
            "lib #1",
            DependencyIndexLimits::new(10, 1024, 4096).unwrap(),
            &[],
        );
        let client = start_server(make_handler(dependency_search_state(&workspace))).await;

        let legacy_find = call_search_tool(&client, "tower_find_file", json!({"query": "a b.rs"}))
            .await
            .unwrap();
        let legacy_find_payload = search_payload(&legacy_find);
        assert_eq!(
            legacy_find_payload
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            vec!["match_kinds", "paths", "total"]
        );
        assert!(
            legacy_find_payload["paths"]
                .as_array()
                .unwrap()
                .iter()
                .all(|path| path != "src/a b.rs")
        );
        let legacy_text = call_search_tool(
            &client,
            "tower_search_text",
            json!({"pattern": "dependency_unique_line"}),
        )
        .await
        .unwrap();
        assert_eq!(search_payload(&legacy_text), json!({"matches": []}));

        let scope = json!({"workspace": false, "dependencies": true});
        let scoped_find = search_payload(
            &call_search_tool(
                &client,
                "tower_find_file",
                json!({"query": "a b.rs", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            scoped_find["results"],
            json!([{
                "locator": "dependency://lib%20%231/src/a%20b.rs",
                "path": "src/a b.rs",
                "origin": "dependency",
                "root_id": "lib #1",
                "match_kind": "exact_name"
            }])
        );
        let scoped_text = search_payload(
            &call_search_tool(
                &client,
                "tower_search_text",
                json!({"pattern": "dependency_unique_line", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            scoped_text["matches"],
            json!([{
                "locator": "dependency://lib%20%231/src/a%20b.rs",
                "path": "src/a b.rs",
                "line_number": 1,
                "line_content": "dependency_unique_line",
                "origin": "dependency",
                "root_id": "lib #1"
            }])
        );
        assert_eq!(scoped_text["dependency_report"]["indexed_files"], 1);

        let invalid = call_search_tool(
            &client,
            "tower_find_file",
            json!({"query": "x", "scope": {"workspace": true}}),
        )
        .await;
        let _ = invalid_params_error(invalid);

        client.cancel().await.unwrap();
    });
}

#[test]
fn dependency_limits_and_ignores_are_observable_through_search() {
    block_on(async {
        struct LimitsCase {
            name: &'static str,
            limits: DependencyIndexLimits,
            files: &'static [(&'static str, &'static str)],
            expected_path: &'static str,
            expected_bytes: u64,
            expected_reason: &'static str,
        }
        let cases = [
            LimitsCase {
                name: "file-size",
                limits: DependencyIndexLimits::new(10, 5, 100).unwrap(),
                files: &[("exact.rs", "hit!\n"), ("oversize.rs", "large\n")],
                expected_path: "exact.rs",
                expected_bytes: 5,
                expected_reason: "file_size",
            },
            LimitsCase {
                name: "file-count",
                limits: DependencyIndexLimits::new(1, 100, 100).unwrap(),
                files: &[("a.rs", "a\n"), ("b.rs", "b\n")],
                expected_path: "a.rs",
                expected_bytes: 2,
                expected_reason: "file_count",
            },
            LimitsCase {
                name: "total-bytes",
                limits: DependencyIndexLimits::new(10, 100, 3).unwrap(),
                files: &[("a.rs", "aa\n"), ("b.rs", "bb\n")],
                expected_path: "a.rs",
                expected_bytes: 3,
                expected_reason: "total_bytes",
            },
        ];

        for case in cases {
            let fixture = tempfile::tempdir().unwrap();
            let workspace = fixture.path().join("workspace");
            let dependency = fixture.path().join(case.name);
            fs::create_dir_all(&workspace).unwrap();
            fs::create_dir_all(&dependency).unwrap();
            fs::write(workspace.join("workspace.rs"), "workspace_hit\n").unwrap();
            fs::write(dependency.join("ignored.rs"), "ignored_private_hit\n").unwrap();
            for (path, content) in case.files {
                fs::write(dependency.join(path), content).unwrap();
            }
            write_dependency_config(
                &workspace,
                &dependency,
                "library",
                case.limits,
                &["ignored.rs"],
            );
            let client = start_server(make_handler(dependency_search_state(&workspace))).await;
            let payload = search_payload(
                &call_search_tool(
                    &client,
                    "tower_find_file",
                    json!({"query": ".rs", "scope": {"workspace": true, "dependencies": true}}),
                )
                .await
                .unwrap(),
            );
            assert!(payload["results"].as_array().unwrap().iter().any(|entry| {
                entry["origin"] == "workspace" && entry["path"] == "workspace.rs"
            }));
            let dependencies = payload["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|entry| entry["origin"] == "dependency")
                .collect::<Vec<_>>();
            assert_eq!(dependencies.len(), 1, "{}", case.name);
            assert_eq!(dependencies[0]["path"], case.expected_path, "{}", case.name);
            assert_eq!(payload["dependency_report"]["indexed_files"], 1);
            assert_eq!(
                payload["dependency_report"]["indexed_bytes"],
                case.expected_bytes
            );
            assert_eq!(payload["dependency_report"]["skipped_files"], 1);
            assert_eq!(payload["dependency_report"]["truncated"], true);
            assert_eq!(
                payload["dependency_report"]["limit_reasons"],
                json!([case.expected_reason])
            );
            assert!(!payload.to_string().contains("ignored_private_hit"));
            client.cancel().await.unwrap();
        }
    });
}

#[test]
fn search_does_not_discover_unconfigured_dependency_roots() {
    block_on(async {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        let unconfigured = fixture.path().join("unconfigured-private-root");
        fs::create_dir_all(workspace.join(".tower")).unwrap();
        fs::create_dir_all(&unconfigured).unwrap();
        fs::write(workspace.join("workspace.rs"), "workspace_sentinel\n").unwrap();
        fs::write(
            unconfigured.join("private.rs"),
            "external_private_sentinel\n",
        )
        .unwrap();
        fs::write(workspace.join(".tower/config.toml"), "[dependencies]\n").unwrap();
        let client = start_server(make_handler(dependency_search_state(&workspace))).await;
        let payload = search_payload(
            &call_search_tool(
                &client,
                "tower_search_text",
                json!({"pattern": "external_private_sentinel", "scope": {"workspace": true, "dependencies": true}}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(payload["matches"], json!([]));
        assert_eq!(payload["dependency_report"]["indexed_files"], 0);
        assert_eq!(payload["dependency_report"]["indexed_bytes"], 0);
        assert_eq!(payload["dependency_report"]["skipped_files"], 0);
        assert!(!payload.to_string().contains("unconfigured-private-root"));
        client.cancel().await.unwrap();
    });
}

#[test]
fn dependency_scan_failure_preserves_workspace_results() {
    let _guard = STDERR_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    block_on(async {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        let missing = fixture
            .path()
            .join("PRIVATE_ABSOLUTE_PATH_SENTINEL_missing");
        let non_directory = fixture
            .path()
            .join("PRIVATE_ABSOLUTE_PATH_SENTINEL_not_directory");
        let unreadable = fixture
            .path()
            .join("PRIVATE_ABSOLUTE_PATH_SENTINEL_unreadable");
        let disappearing = fixture
            .path()
            .join("PRIVATE_ABSOLUTE_PATH_SENTINEL_disappearing");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&non_directory).unwrap();
        fs::create_dir_all(&unreadable).unwrap();
        fs::create_dir_all(&disappearing).unwrap();
        #[cfg(unix)]
        let _unreadable_socket =
            std::os::unix::net::UnixListener::bind(unreadable.join("unreadable.rs"))
                .expect("Unix socket is a privilege-independent unreadable file fixture");
        fs::write(workspace.join("workspace.rs"), "workspace_survives\n").unwrap();
        fs::create_dir_all(workspace.join(".tower")).unwrap();
        fs::write(
            workspace.join(".tower/config.toml"),
            format!(
                "[[dependencies.roots]]\nid = \"missing\"\npath = {:?}\n\n[[dependencies.roots]]\nid = \"not-directory\"\npath = {:?}\n\n[[dependencies.roots]]\nid = \"unreadable\"\npath = {:?}\n\n[[dependencies.roots]]\nid = \"disappearing\"\npath = {:?}\n",
                missing, non_directory, unreadable, disappearing
            ),
        )
        .unwrap();
        let config = load(&workspace).unwrap();
        fs::remove_dir(&non_directory).unwrap();
        fs::write(&non_directory, "RAW_ERROR_SENTINEL").unwrap();
        fs::remove_dir(&disappearing).unwrap();
        let mut stderr = gag::BufferRedirect::stderr().expect("stderr capture must install");
        let source = Arc::new(
            FsDependencySource::new(
                config.dependencies.roots.clone(),
                workspace.clone(),
                config.dependencies.ignore.clone(),
            )
            .unwrap(),
        );
        let snapshot = Arc::new(source.build_snapshot(&config.dependencies.limits).unwrap());
        let mut captured_logs = String::new();
        stderr
            .read_to_string(&mut captured_logs)
            .expect("captured stderr must be readable");
        drop(stderr);
        fs::remove_file(&non_directory).unwrap();
        fs::create_dir(&non_directory).unwrap();
        fs::create_dir(&disappearing).unwrap();
        let state = dependency_search_state(&workspace);
        state.write().unwrap().configure_dependency_index(
            source,
            config.dependencies.limits,
            snapshot,
        );
        let client = start_server(make_handler(state)).await;
        let descriptors = client
            .peer()
            .list_tools(Default::default())
            .await
            .expect("tools/list must succeed");
        assert_dependency_failure_sentinels_are_private(&format!("{descriptors:?}"));
        let payload = search_payload(
            &call_search_tool(
                &client,
                "tower_search_text",
                json!({"pattern": "workspace_survives", "scope": {"workspace": true, "dependencies": true}}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(payload["matches"][0]["path"], "workspace.rs");
        assert_eq!(payload["matches"][0]["origin"], "workspace");
        assert_eq!(
            payload["dependency_report"]["issues"],
            json!([
                {"root_id": "disappearing", "path": null, "reason": "root_unavailable"},
                {"root_id": "missing", "path": null, "reason": "root_unavailable"},
                {"root_id": "not-directory", "path": null, "reason": "root_not_directory"},
                {"root_id": "unreadable", "path": "unreadable.rs", "reason": "entry_unreadable"}
            ]),
            "each configured failure producer must yield its own sanitized issue"
        );
        assert_dependency_failure_sentinels_are_private(&payload);

        let invalid_scope = call_search_tool(
            &client,
            "tower_find_file",
            json!({"query": "workspace", "scope": {"workspace": true}}),
        )
        .await;
        let error = invalid_params_error(invalid_scope);
        assert_dependency_failure_sentinels_are_private(&error);

        assert_dependency_failure_sentinels_are_private(&captured_logs);
        client.cancel().await.unwrap();
    });
}

#[test]
fn dependency_changes_require_reindex_and_publish_current_complete_snapshot() {
    block_on(async {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        let dependency = fixture.path().join("dependency");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(&dependency).unwrap();
        fs::write(workspace.join("workspace.rs"), "workspace_current\n").unwrap();
        fs::write(dependency.join("before.rs"), "before_unique\n").unwrap();
        write_dependency_config(
            &workspace,
            &dependency,
            "library",
            DependencyIndexLimits::new(10, 1024, 4096).unwrap(),
            &[],
        );
        let client = start_server(make_handler(dependency_search_state(&workspace))).await;
        let scope = json!({"workspace": false, "dependencies": true});
        let before = search_payload(
            &call_search_tool(
                &client,
                "tower_find_file",
                json!({"query": ".rs", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(before["results"][0]["path"], "before.rs");

        fs::remove_file(dependency.join("before.rs")).unwrap();
        fs::write(dependency.join("after.rs"), "after_unique\n").unwrap();
        let stale = search_payload(
            &call_search_tool(
                &client,
                "tower_find_file",
                json!({"query": ".rs", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(stale["results"][0]["path"], "before.rs");

        let refreshed = call_search_tool(&client, "tower_reindex", json!({}))
            .await
            .unwrap();
        assert_eq!(
            search_payload(&refreshed)["dependency_report"]["indexed_files"],
            1
        );
        let current = search_payload(
            &call_search_tool(
                &client,
                "tower_find_file",
                json!({"query": ".rs", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(current["results"].as_array().unwrap().len(), 1);
        assert_eq!(current["results"][0]["path"], "after.rs");
        assert_eq!(current["dependency_report"]["indexed_files"], 1);
        client.cancel().await.unwrap();
    });
}

#[test]
fn mutating_tools_reject_dependency_paths() {
    let _guard = STDERR_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    block_on(async {
        let fixture = tempfile::tempdir().unwrap();
        let workspace = fixture.path().join("workspace");
        let dependency = fixture
            .path()
            .join("PRIVATE_DEPENDENCY_ABSOLUTE_PATH_SENTINEL");
        fs::create_dir_all(&workspace).unwrap();
        fs::create_dir_all(dependency.join("src")).unwrap();
        fs::write(workspace.join("workspace.rs"), "workspace_anchor\n").unwrap();
        fs::write(
            dependency.join("src/shared.rs"),
            "PRIVATE_DEPENDENCY_CONTENT_SENTINEL\n",
        )
        .unwrap();
        write_dependency_config(
            &workspace,
            &dependency,
            "library",
            DependencyIndexLimits::new(10, 1024, 4096).unwrap(),
            &[],
        );

        let (storage, storage_probe) = ObservedStorage::new();
        let state = dependency_search_state_with_storage(&workspace, Box::new(storage));
        let client = start_server(make_handler(Arc::clone(&state))).await;
        let scope = json!({"workspace": true, "dependencies": true});
        let initial_search = search_payload(
            &call_search_tool(
                &client,
                "tower_find_file",
                json!({"query": "shared.rs", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        let dependency_result = initial_search["results"]
            .as_array()
            .unwrap()
            .iter()
            .find(|result| result["origin"] == "dependency")
            .expect("public dependency search must return the mutation-test locator");
        let locator = dependency_result["locator"].as_str().unwrap().to_owned();
        assert_eq!(locator, "dependency://library/src/shared.rs");

        let dependency_before = fs::read(dependency.join("src/shared.rs")).unwrap();
        let workspace_before = state.read().unwrap().workspace.read().unwrap().snapshot();
        let storage_before = storage_probe.snapshot();

        let attempts = [
            (
                "tower_create_file",
                json!({"path": locator, "content": "changed"}),
            ),
            (
                "tower_edit_range",
                json!({"path": locator, "start_byte": 0, "end_byte": 7, "replacement": "changed"}),
            ),
            (
                "tower_global_replace",
                json!({"target": "PRIVATE", "replacement": "changed", "expected_versions": {locator.clone(): "00"}}),
            ),
            (
                "tower_global_replace",
                json!({"target": "PRIVATE", "replacement": "changed", "expected_versions": {"dependency://PRIVATE_ROOT/PRIVATE_CONTENT.rs": 1}}),
            ),
            ("tower_delete_file", json!({"path": locator})),
        ];

        let mut stderr = gag::BufferRedirect::stderr().expect("stderr capture must install");
        for (tool, arguments) in attempts {
            let writes_before = storage_probe.write_count();
            let error = invalid_params_error(
                client
                    .peer()
                    .call_tool(
                        CallToolRequestParams::new(tool)
                            .with_arguments(arguments.as_object().unwrap().clone()),
                    )
                    .await,
            );
            assert_eq!(error, "dependency locator is not a workspace path");
            assert!(!error.contains("PRIVATE_DEPENDENCY_ABSOLUTE_PATH_SENTINEL"));
            assert!(!error.contains("PRIVATE_DEPENDENCY_CONTENT_SENTINEL"));
            assert_eq!(
                fs::read(dependency.join("src/shared.rs")).unwrap(),
                dependency_before
            );
            assert_eq!(
                state
                    .read()
                    .unwrap()
                    .workspace
                    .read()
                    .unwrap()
                    .snapshot()
                    .files,
                workspace_before.files
            );
            storage_probe.assert_no_writes_since(writes_before);
            assert_eq!(storage_probe.snapshot(), storage_before);
            let search_after = search_payload(
                &call_search_tool(
                    &client,
                    "tower_find_file",
                    json!({"query": "shared.rs", "scope": scope}),
                )
                .await
                .unwrap(),
            );
            assert_eq!(search_after, initial_search);
        }
        let mut captured_logs = String::new();
        stderr.read_to_string(&mut captured_logs).unwrap();
        drop(stderr);
        assert!(!captured_logs.contains("PRIVATE_DEPENDENCY_ABSOLUTE_PATH_SENTINEL"));
        assert!(!captured_logs.contains("PRIVATE_DEPENDENCY_CONTENT_SENTINEL"));

        let workspace_result = client
            .peer()
            .call_tool(
                CallToolRequestParams::new("tower_create_file").with_arguments(
                    json!({"path": "src/shared.rs", "content": "workspace changed\n"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            )
            .await
            .expect("the colliding workspace suffix must remain writable");
        assert_eq!(workspace_result.is_error, Some(false));
        assert_eq!(
            fs::read(workspace.join("src/shared.rs")).unwrap(),
            b"workspace changed\n"
        );
        assert_eq!(
            fs::read(dependency.join("src/shared.rs")).unwrap(),
            dependency_before
        );
        let final_search = search_payload(
            &call_search_tool(
                &client,
                "tower_find_file",
                json!({"query": "shared.rs", "scope": scope}),
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            final_search["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|result| {
                    result["origin"] == "workspace" && result["path"] == "src/shared.rs"
                })
                .count(),
            1
        );
        assert_eq!(
            final_search["results"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|result| result["origin"] == "dependency")
                .count(),
            1
        );

        client.cancel().await.unwrap();
    });
}
