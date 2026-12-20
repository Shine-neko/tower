#![forbid(unsafe_code)]

#[cfg(test)]
mod legacy_dispatch;
mod local;
mod lsp_adapter;
#[cfg(test)]
#[allow(dead_code, unused_imports)]
mod protocol;
mod push;
mod session;
mod tools;

// The frozen T012 commands invoke these names with `--exact`. Keep the scenario
// logic co-located with its owning module while exposing one exact registration
// for each required contract test.
#[cfg(test)]
#[test]
fn diagnostics_are_stored_before_notification_is_forwarded() {
    lsp_adapter::tests::diagnostics_are_stored_before_notification_is_forwarded();
}

#[cfg(test)]
#[test]
fn diagnostics_forwarder_is_best_effort_and_stops_on_channel_close() {
    push::tests::diagnostics_forwarder_is_best_effort_and_stops_on_channel_close();
}

#[cfg(test)]
#[test]
fn shutdown_closes_diagnostics_channel_before_joining_forwarder() {
    session::tests::shutdown_closes_diagnostics_channel_before_joining_forwarder();
}

#[cfg(test)]
#[test]
fn reader_exit_cause_is_published_before_waiters_are_woken() {
    lsp_adapter::tests::reader_exit_cause_is_published_before_waiters_are_woken();
}

use std::path::PathBuf;

use extension_protocol::messages::{PathRenamePlanningRequest, SafeDeleteSemanticRequest};
use extension_protocol::{
    Event, InitParams, LspImplementationRequest, LspOperation, LspOutcome, LspOutcomeCode,
    LspOutcomePhase, LspOutcomeStatus, PROTOCOL_VERSION, ProtocolError, RenameRequest, ToolDecl,
    TypeHierarchyQuery, WorkspaceReadResult,
};
use extension_sdk::{HostContext, Plugin, PluginError, Value};
use local::{LspInitializeError, decode_diagnostics_timeout, decode_lsp_initialize_config};

use push::DiagnosticsForwarder;
use session::LspSessionPool;

const TOOL_BINDINGS: &[&str] = &[
    "diagnostics",
    "definition",
    "references",
    "hover",
    "implementations",
    "type_hierarchy",
    "rename",
    "plan_path_rename",
    "plan_safe_delete",
];

#[derive(Default)]
pub struct LspPlugin {
    state: Option<LspState>,
}

struct LspState {
    pool: LspSessionPool,
    forwarder: DiagnosticsForwarder,
    workspace_root: PathBuf,
    backend_configured: bool,
    processed_events: u64,
}

impl Plugin for LspPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        TOOL_BINDINGS
    }

    fn internal_tools(&self) -> Vec<ToolDecl> {
        vec![ToolDecl {
            name: "_tower_catch_up_fence".to_owned(),
            description: "Host-internal catch-up ordering fence.".to_owned(),
            schema_json: r#"{"type":"object","properties":{"epoch":{"type":"integer","minimum":0},"delivered_events":{"type":"integer","minimum":0}},"required":["epoch","delivered_events"],"additionalProperties":false}"#.to_owned(),
        }]
    }

    fn initialize(
        &mut self,
        params: &InitParams,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        if params.protocol_version != PROTOCOL_VERSION {
            return Err(ProtocolError {
                code: -32_600,
                message: format!(
                    "protocol version mismatch: host={} extension={PROTOCOL_VERSION}",
                    params.protocol_version
                ),
                data: None,
            }
            .into());
        }

        let config = decode_lsp_initialize_config(params.extension_config.as_ref())
            .map_err(invalid_initialize_error)?;
        let operation_timeout = decode_diagnostics_timeout(params.extension_config.as_ref())
            .map_err(invalid_initialize_error)?;
        let workspace_root = std::env::var_os("TOWER_WORKSPACE")
            .map(PathBuf::from)
            .or_else(|| std::env::current_dir().ok())
            .unwrap_or_else(|| PathBuf::from("."));

        let backend_configured = !config.servers.is_empty();
        let sink = host.notification_sink()?;
        let (diagnostics_tx, diagnostics_rx) = std::sync::mpsc::channel();
        let forwarder = DiagnosticsForwarder::start(diagnostics_rx, sink);
        self.state = Some(LspState {
            pool: LspSessionPool::new(
                config,
                workspace_root.clone(),
                Some(diagnostics_tx),
                operation_timeout,
            ),
            forwarder,
            workspace_root,
            backend_configured,
            processed_events: 0,
        });
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if name == "_tower_catch_up_fence" {
            let state = self
                .state
                .as_ref()
                .ok_or_else(|| protocol_error(-32_600, "LSP plugin is not initialized", None))?;
            let epoch = params.get("epoch").and_then(Value::as_u64);
            let delivered_events = params.get("delivered_events").and_then(Value::as_u64);
            return match (epoch, delivered_events) {
                (Some(epoch), Some(delivered_events)) => Ok(serde_json::json!({
                    "epoch": epoch,
                    "processed_events": state.processed_events,
                    "ready": state.backend_configured && delivered_events == state.processed_events,
                })),
                _ => Err(protocol_error(-32_602, "Invalid params", None)),
            };
        }
        if !TOOL_BINDINGS.contains(&name) {
            return Err(protocol_error(-32_601, "Method not found", None));
        }
        validate_tool_params(name, &params)?;
        if let Some(result) = workspace_policy_result(name, &params) {
            return Ok(result);
        }
        let state = self
            .state
            .as_mut()
            .ok_or_else(|| protocol_error(-32_000, "language server operation failed", None))?;
        tools::dispatch_with_host(name, params, &mut state.pool, &state.workspace_root, host)
            .map_err(map_dispatch_error)
    }

    fn deliver_event(
        &mut self,
        event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        let state = self
            .state
            .as_mut()
            .ok_or_else(|| protocol_error(-32_600, "LSP plugin is not initialized", None))?;
        match event {
            Event::FileIndexed { path, .. } => state.pool.on_file_indexed(&path),
            Event::FileChanged { path, .. } => match host.read_file(&path)? {
                WorkspaceReadResult::Ok { content } => {
                    state.pool.on_file_changed_with_text(&path, &content)
                }
                WorkspaceReadResult::Error { .. } => state.pool.on_file_deleted(&path),
            },
            Event::FileDeleted { path } => state.pool.on_file_deleted(&path),
        }
        state.processed_events = state.processed_events.saturating_add(1);
        Ok(())
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        if let Some(state) = self.state.take() {
            let LspState {
                mut pool,
                forwarder,
                ..
            } = state;
            pool.shutdown_all();
            forwarder.join();
        }
        Ok(())
    }
}

fn invalid_initialize_error(error: LspInitializeError) -> PluginError {
    let reason = match error {
        LspInitializeError::MissingConfiguration => "missing_configuration",
        LspInitializeError::InvalidConfiguration => "invalid_configuration",
    };
    protocol_error(
        -32_602,
        "invalid LSP initialization configuration",
        Some(serde_json::json!({
            "kind": "invalid_lsp_initialize_config",
            "reason": reason,
        })),
    )
}

fn protocol_error(code: i32, message: impl Into<String>, data: Option<Value>) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.into(),
            data,
        },
    }
}

fn validate_tool_params(name: &str, params: &Value) -> Result<(), PluginError> {
    let valid = match name {
        "diagnostics" => params.get("path").is_some_and(Value::is_string),
        "definition" | "references" | "hover" => {
            params.get("path").is_some_and(Value::is_string)
                && params.get("line").is_some_and(Value::is_u64)
                && params.get("character").is_some_and(Value::is_u64)
        }
        "implementations" => {
            serde_json::from_value::<LspImplementationRequest>(params.clone()).is_ok()
        }
        "type_hierarchy" => serde_json::from_value::<TypeHierarchyQuery>(params.clone()).is_ok(),
        "rename" => serde_json::from_value::<RenameRequest>(params.clone()).is_ok(),
        "plan_path_rename" => {
            serde_json::from_value::<PathRenamePlanningRequest>(params.clone()).is_ok()
        }
        "plan_safe_delete" => {
            serde_json::from_value::<SafeDeleteSemanticRequest>(params.clone()).is_ok()
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(protocol_error(-32_602, "Invalid params", None))
    }
}

fn workspace_policy_result(name: &str, params: &Value) -> Option<Value> {
    let path = params.get("path")?.as_str()?;
    let path_ref = std::path::Path::new(path);
    let invalid = path_ref.is_absolute()
        || path_ref
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir));
    if !invalid {
        return None;
    }
    let operation = match name {
        "diagnostics" => LspOperation::Diagnostics,
        "definition" => LspOperation::Definition,
        "references" => LspOperation::References,
        "hover" => LspOperation::Hover,
        "implementations" => LspOperation::Implementations,
        "type_hierarchy" => LspOperation::TypeHierarchy,
        "rename" => LspOperation::Rename,
        _ => return None,
    };
    let outcome = LspOutcome {
        status: LspOutcomeStatus::Error,
        code: LspOutcomeCode::WorkspacePolicyError,
        language: None,
        command: None,
        operation: Some(operation),
        path: Some(path.to_owned()),
        timeout: None,
        phase: LspOutcomePhase::Runtime,
        message: "The requested path is outside the verified workspace root.".to_owned(),
    };
    Some(match name {
        "diagnostics" => {
            serde_json::json!({"supported": false, "diagnostics": [], "outcome": outcome})
        }
        "hover" => serde_json::json!({"supported": false, "hover": null, "outcome": outcome}),
        "type_hierarchy" => {
            serde_json::json!({"supported": false, "supertypes": [], "subtypes": [], "outcome": outcome})
        }
        "rename" => serde_json::json!({
            "code": "backend_error",
            "message": "language server request failed",
            "path": path,
            "outcome": outcome,
        }),
        _ => serde_json::json!({"supported": false, "locations": [], "outcome": outcome}),
    })
}

fn map_dispatch_error(error: tools::ToolDispatchError) -> PluginError {
    match error {
        tools::ToolDispatchError::InvalidParams(message) => protocol_error(-32_602, message, None),
        tools::ToolDispatchError::Legacy(_) => {
            protocol_error(-32_000, "language server operation failed", None)
        }
        tools::ToolDispatchError::ReadOnlyOutcome {
            outcome,
            diagnostics,
        } => {
            let message = outcome.message.clone();
            let mut data = serde_json::json!({ "outcome": outcome });
            if data["outcome"]["operation"] == "diagnostics" {
                data["diagnostics"] = Value::Array(diagnostics);
            }
            protocol_error(-32_000, message, Some(data))
        }
    }
}

#[cfg(test)]
fn handle_event(params: Value, pool: &mut LspSessionPool, workspace_root: &std::path::Path) {
    let event = params.get("data").cloned().unwrap_or(params);
    let Some(path) = event.get("path").and_then(Value::as_str) else {
        return;
    };
    match event.get("type").and_then(Value::as_str) {
        Some("FileIndexed") => pool.on_file_indexed(path),
        Some("FileChanged") => pool.on_file_changed(path, workspace_root),
        Some("FileDeleted") => pool.on_file_deleted(path),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::LspPlugin;
    use extension_protocol::messages::{
        PathRenameError, PathRenameErrorCode, PathRenamePlanningResult, SafeDeleteSemanticOutcome,
    };
    use extension_protocol::{
        Capability, InitParams, Location, LspImplementationResult, LspOperation, LspOutcome,
        LspOutcomeCode, LspOutcomePhase, LspOutcomeStatus, PROTOCOL_VERSION, RenameError,
        RenameErrorCode, RenameResult, TypeHierarchyResult, WorkspaceEditSpan,
    };
    use extension_sdk::{InMemoryTestHost, PluginError};
    use serde_json::{Value, json};

    fn init_params(extension_config: Option<Value>) -> InitParams {
        InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "lsp-unit-contract".to_owned(),
            extension_config,
        }
    }

    fn empty_config() -> Value {
        json!({
            "servers": {},
            "idle_timeout_secs": null,
            "diagnostics_timeout_secs": null
        })
    }

    fn host() -> InMemoryTestHost<LspPlugin> {
        InMemoryTestHost::new(
            LspPlugin::default(),
            [
                Capability::ReadFile,
                Capability::Notify,
                Capability::Log,
                Capability::RequestApplyEdits,
            ],
            [
                ("Cargo.toml".to_owned(), "[workspace]\n".to_owned()),
                ("src/lib.rs".to_owned(), "pub fn target() {}\n".to_owned()),
            ],
        )
        .expect("LSP plugin descriptor must be valid")
    }

    fn protocol_code(error: PluginError) -> i32 {
        match error {
            PluginError::Protocol { error } => error.code,
            other => panic!("expected protocol error, got {other:?}"),
        }
    }

    fn protocol_error(error: PluginError) -> extension_protocol::ProtocolError {
        match error {
            PluginError::Protocol { error } => error,
            other => panic!("expected protocol error, got {other:?}"),
        }
    }

    fn unsupported_outcome(operation: &str, path: &str) -> Value {
        json!({
            "status": "unsupported",
            "code": "language_not_configured",
            "language": null,
            "command": null,
            "operation": operation,
            "path": path,
            "timeout": null,
            "phase": "runtime",
            "message": "No language server is configured for this file."
        })
    }

    #[test]
    fn localized_lsp_types_preserve_public_tool_payloads() {
        // These are literal wire contracts: do not derive expected fragments
        // from the serializer under test.
        let location = Location {
            path: "src/answer.rs".to_owned(),
            line: 7,
            character: 2,
            end_line: 7,
            end_character: 8,
        };
        let outcome = LspOutcome {
            status: LspOutcomeStatus::Unsupported,
            code: LspOutcomeCode::LanguageNotConfigured,
            language: None,
            command: None,
            operation: Some(LspOperation::Implementations),
            path: Some("src/lib.rs".to_owned()),
            timeout: None,
            phase: LspOutcomePhase::Runtime,
            message: "No language server is configured for this file.".to_owned(),
        };
        assert_eq!(
            serde_json::to_value(LspImplementationResult {
                supported: false,
                locations: vec![location.clone()],
                outcome: Some(outcome.clone()),
            })
            .expect("implementation result must serialize"),
            json!({
                "supported": false,
                "locations": [{
                    "path": "src/answer.rs",
                    "line": 7,
                    "character": 2,
                    "endLine": 7,
                    "endCharacter": 8
                }],
                "outcome": unsupported_outcome("implementations", "src/lib.rs")
            })
        );
        assert_eq!(
            serde_json::to_value(TypeHierarchyResult {
                supported: false,
                supertypes: vec![],
                subtypes: vec![],
                outcome: Some(LspOutcome {
                    operation: Some(LspOperation::TypeHierarchy),
                    ..outcome
                }),
            })
            .expect("type hierarchy result must serialize"),
            json!({
                "supported": false,
                "supertypes": [],
                "subtypes": [],
                "outcome": unsupported_outcome("type_hierarchy", "src/lib.rs")
            })
        );
        assert_eq!(
            serde_json::to_value(RenameError {
                code: RenameErrorCode::UnsupportedLanguage,
                message: "unsupported language for rename".to_owned(),
                path: Some("src/lib.rs".to_owned()),
                outcome: None,
            })
            .expect("rename error must serialize"),
            json!({
                "code": "unsupported_language",
                "message": "unsupported language for rename",
                "path": "src/lib.rs"
            })
        );
        assert_eq!(
            serde_json::to_value(PathRenamePlanningResult {
                plan: None,
                error: Some(PathRenameError {
                    code: PathRenameErrorCode::SemanticUnsupported,
                    path: None,
                    message: "Semantic rename is unavailable".to_owned(),
                }),
            })
            .expect("path rename result must serialize"),
            json!({"error": {
                "code": "semantic_unsupported",
                "message": "Semantic rename is unavailable"
            }})
        );
        assert_eq!(
            serde_json::to_value(RenameResult {
                applied: true,
                files_changed: 1,
                spans: vec![WorkspaceEditSpan {
                    path: "src/lib.rs".to_owned(),
                    start_byte: 7,
                    end_byte: 13,
                    replacement: "renamed".to_owned(),
                    base_hash: Some(
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                            .to_owned(),
                    ),
                }],
                preview: Some("pub fn renamed() {}\n".to_owned()),
                per_file: vec![],
            })
            .expect("rename result must serialize"),
            json!({
                "applied": true,
                "files_changed": 1,
                "spans": [{
                    "path": "src/lib.rs",
                    "start_byte": 7,
                    "end_byte": 13,
                    "replacement": "renamed",
                    "base_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                }],
                "preview": "pub fn renamed() {}\n",
                "per_file": []
            })
        );
        assert_eq!(
            serde_json::to_value(SafeDeleteSemanticOutcome::CapabilityUnavailable)
                .expect("safe-delete outcome must serialize"),
            json!({"status": "capability_unavailable"})
        );
    }

    #[test]
    fn plugin_initialize_preserves_config_presence_and_verified_roots() {
        let mut absent = host();
        let error = absent
            .initialize(init_params(None))
            .expect_err("absent LSP configuration must be rejected");
        assert_eq!(
            protocol_error(error),
            extension_protocol::ProtocolError {
                code: -32_602,
                message: "invalid LSP initialization configuration".to_owned(),
                data: Some(json!({
                    "kind": "invalid_lsp_initialize_config",
                    "reason": "missing_configuration"
                })),
            }
        );

        let mut explicit_null = host();
        let error = explicit_null
            .initialize(init_params(Some(Value::Null)))
            .expect_err("explicit-null LSP configuration must be rejected");
        assert_eq!(
            protocol_error(error),
            extension_protocol::ProtocolError {
                code: -32_602,
                message: "invalid LSP initialization configuration".to_owned(),
                data: Some(json!({
                    "kind": "invalid_lsp_initialize_config",
                    "reason": "invalid_configuration"
                })),
            }
        );

        let mut configured = host();
        configured
            .initialize(init_params(Some(empty_config())))
            .expect("an explicit empty configuration and verified workspace root must initialize");
        let result = configured
            .invoke_tool(
                "definition",
                json!({"path": "src/lib.rs", "line": 0, "character": 7}),
            )
            .expect("an unconfigured language remains a structured read-only outcome");
        assert_eq!(result["outcome"]["code"], "language_not_configured");

        let out_of_root = configured
            .invoke_tool(
                "definition",
                json!({"path": "../unverified.rs", "line": 0, "character": 0}),
            )
            .expect("paths outside the verified workspace root remain structured outcomes");
        assert_eq!(
            out_of_root,
            json!({
                "supported": false,
                "locations": [],
                "outcome": {
                    "status": "error",
                    "code": "workspace_policy_error",
                    "language": null,
                    "command": null,
                    "operation": "definition",
                    "path": "../unverified.rs",
                    "timeout": null,
                    "phase": "runtime",
                    "message": "The requested path is outside the verified workspace root."
                }
            })
        );
    }

    #[test]
    fn plugin_dispatch_maps_lsp_results_and_errors_exactly() {
        let mut host = host();
        host.initialize(init_params(Some(empty_config())))
            .expect("explicit LSP configuration must initialize");

        let cases = [
            (
                "diagnostics",
                json!({"path": "src/lib.unknown"}),
                "diagnostics",
                json!({"supported": false, "diagnostics": [], "outcome": unsupported_outcome("diagnostics", "src/lib.unknown")}),
            ),
            (
                "definition",
                json!({"path": "src/lib.unknown", "line": 0, "character": 0}),
                "definition",
                json!({"supported": false, "locations": [], "outcome": unsupported_outcome("definition", "src/lib.unknown")}),
            ),
            (
                "references",
                json!({"path": "src/lib.unknown", "line": 0, "character": 0}),
                "references",
                json!({"supported": false, "locations": [], "outcome": unsupported_outcome("references", "src/lib.unknown")}),
            ),
            (
                "hover",
                json!({"path": "src/lib.unknown", "line": 0, "character": 0}),
                "hover",
                json!({"supported": false, "hover": null, "outcome": unsupported_outcome("hover", "src/lib.unknown")}),
            ),
            (
                "implementations",
                json!({"path": "src/lib.unknown", "line": 0, "character": 0}),
                "implementations",
                json!({"supported": false, "locations": [], "outcome": unsupported_outcome("implementations", "src/lib.unknown")}),
            ),
            (
                "type_hierarchy",
                json!({
                    "path": "src/lib.unknown",
                    "line": 0,
                    "character": 0,
                    "direction": "both"
                }),
                "type_hierarchy",
                json!({"supported": false, "supertypes": [], "subtypes": [], "outcome": unsupported_outcome("type_hierarchy", "src/lib.unknown")}),
            ),
        ];
        for (tool, params, operation, expected) in cases {
            let result = host
                .invoke_tool(tool, params)
                .unwrap_or_else(|error| panic!("{tool} must return a typed outcome: {error:?}"));
            assert_eq!(
                result, expected,
                "{tool} must preserve its full public payload"
            );
            assert_eq!(result["outcome"]["operation"], operation, "{tool}");
        }

        let rename = host
            .invoke_tool(
                "rename",
                json!({
                    "path": "src/lib.unknown",
                    "line": 0,
                    "character": 0,
                    "new_name": "renamed"
                }),
            )
            .expect("unsupported rename must retain its typed error payload");
        assert_eq!(
            rename,
            json!({
                "code": "unsupported_language",
                "message": "unsupported language for rename",
                "path": "src/lib.unknown",
                "outcome": {
                    "status": "unsupported",
                    "code": "language_not_configured",
                    "language": null,
                    "command": null,
                    "operation": "rename",
                    "path": "src/lib.unknown",
                    "timeout": null,
                    "phase": "runtime",
                    "message": "unsupported language for rename"
                }
            })
        );

        let path_rename = host
            .invoke_tool(
                "plan_path_rename",
                json!({
                    "moves": [{
                        "source": "src/old.rs",
                        "destination": "src/new.rs",
                        "kind": "file"
                    }],
                    "semantic_policy": "best_effort"
                }),
            )
            .expect("path planning failures must remain typed results");
        assert_eq!(
            path_rename,
            json!({"error": {
                "code": "semantic_unsupported",
                "message": "Semantic rename is unavailable"
            }})
        );

        let safe_delete = host
            .invoke_tool(
                "plan_safe_delete",
                json!({
                    "declaration": {
                        "path": "src/lib.unknown",
                        "symbol_name": "target",
                        "kind": "function",
                        "position": {"line": 0, "character": 7},
                        "deletion_span": {"start_byte": 0, "end_byte": 18},
                        "base_hash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    }
                }),
            )
            .expect("safe-delete capability absence must remain a typed result");
        assert_eq!(safe_delete, json!({"status": "capability_unavailable"}));

        let malformed = host
            .invoke_tool("definition", json!({"path": "src/lib.rs"}))
            .expect_err("malformed params must be rejected");
        assert_eq!(protocol_code(malformed), -32_602);

        let unknown = host
            .invoke_tool("unknown_lsp_tool", json!({}))
            .expect_err("unknown tools must be rejected");
        assert_eq!(protocol_code(unknown), -32_601);
    }

    #[test]
    fn public_plugin_uses_typed_host_context_and_sdk_runtime() {
        assert!(
            include_str!("main.rs").contains("extension_sdk::run(LspPlugin::default())"),
            "the binary must pass the public plugin directly to the SDK runtime"
        );
        let production_library = include_str!("lib.rs")
            .split("#[cfg(test)]\nmod tests")
            .next()
            .expect("the library must have a production section");
        assert!(
            !production_library.contains("HostCallIdAllocator")
                && !production_library.contains("QueuedFrame"),
            "the public plugin path must use typed HostContext operations"
        );
        let production_tools = include_str!("tools.rs")
            .split("#[cfg(test)]\nmod tests")
            .next()
            .expect("the tool facade must have a production section");
        assert!(
            !production_tools.contains("HostCallIdAllocator")
                && !production_tools.contains("QueuedFrame"),
            "production tool dispatch must not own JSON-RPC correlation or queues"
        );
    }
}
