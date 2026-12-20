mod index;
mod outline;
mod persist;
mod protocol;
mod symbols;
mod text;
mod tools;

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Instant;

use extension_protocol::{Event, InitParams, PROTOCOL_VERSION, ProtocolError};
use extension_sdk::{HostContext, Plugin, PluginError, Value};
use serde_json::json;

use crate::index::{SYMBOLS_KEY, SymbolIndex};

const INVALID_PARAMS: i32 = -32_602;
const METHOD_NOT_FOUND: i32 = -32_601;
const INTERNAL_ERROR: i32 = -32_000;
const CATCH_UP_FENCE: &str = "_tower_catch_up_fence";

pub struct AstPlugin {
    index: Mutex<SymbolIndex>,
    content_hashes: Mutex<HashMap<String, u64>>,
    has_restored_index: bool,
    processed_events: u64,
    persistence: persist::Persistence,
}

impl Default for AstPlugin {
    fn default() -> Self {
        Self {
            index: Mutex::new(SymbolIndex::default()),
            content_hashes: Mutex::new(HashMap::new()),
            has_restored_index: false,
            processed_events: 0,
            persistence: persist::Persistence::new(Instant::now()),
        }
    }
}

impl Plugin for AstPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &[
            CATCH_UP_FENCE,
            "get_outline",
            "find_symbols",
            "search_symbols",
            "reindex",
            "read_symbol",
            "replace_symbol_body",
            "insert_before_symbol",
            "insert_after_symbol",
            "delete_symbol",
            "plan_safe_delete_declaration",
        ]
    }

    fn initialize(
        &mut self,
        params: &InitParams,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        if params.protocol_version != PROTOCOL_VERSION {
            return Err(protocol_error(-32_600, "Protocol version mismatch"));
        }

        let persisted = host.index_get(SYMBOLS_KEY).map_err(internal_host_error)?;
        if let Some(bytes) = persisted
            && let Some(index) = SymbolIndex::from_bytes(&bytes)
        {
            *self.index.lock().map_err(|_| internal_error())? = index;
            self.has_restored_index = true;
        }
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if !self.tool_bindings().contains(&name) {
            return Err(protocol_error(METHOD_NOT_FOUND, "Method not found"));
        }
        validate_tool_params(name, &params)?;

        if name == CATCH_UP_FENCE {
            let result = self.catch_up_fence(&params)?;
            let settled = result["ready"].as_bool() == Some(true);
            self.persist_if_due(host, settled)?;
            return Ok(result);
        }

        let result = tools::dispatch(name, params, &self.index, &self.content_hashes, host)
            .map_err(|_| {
                if name == "plan_safe_delete_declaration" {
                    protocol_error(INTERNAL_ERROR, "safe-delete declaration planning failed")
                } else {
                    protocol_error(INTERNAL_ERROR, "Internal error")
                }
            })?;
        self.persist_if_due(host, false)?;
        Ok(result)
    }

    fn deliver_event(
        &mut self,
        event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        match event {
            Event::FileIndexed { path, .. } | Event::FileChanged { path, .. } => {
                if tools::reindex_single_path(&path, &self.index, &self.content_hashes, host)
                    .is_err()
                {
                    host.log("warn", "AST event indexing failed")
                        .map_err(internal_host_error)?;
                    return Err(internal_error());
                }
            }
            Event::FileDeleted { path } => {
                tools::remove_indexed_path(&path, &self.index, &self.content_hashes)
                    .map_err(|_| internal_error())?;
            }
        }
        self.processed_events = self.processed_events.saturating_add(1);
        self.persist_if_due(host, false)?;
        Ok(())
    }

    fn shutdown(&mut self, host: &mut dyn HostContext) -> Result<(), PluginError> {
        self.persist_if_due(host, true)
    }
}

impl AstPlugin {
    fn catch_up_fence(&mut self, params: &Value) -> Result<Value, PluginError> {
        let epoch = params["epoch"]
            .as_u64()
            .ok_or_else(|| protocol_error(INVALID_PARAMS, "Invalid params"))?;
        let delivered_events = params["delivered_events"]
            .as_u64()
            .ok_or_else(|| protocol_error(INVALID_PARAMS, "Invalid params"))?;
        let ready = delivered_events == self.processed_events;
        if ready && self.has_restored_index {
            let hashes = self.content_hashes.lock().map_err(|_| internal_error())?;
            self.index
                .lock()
                .map_err(|_| internal_error())?
                .retain_files(|path| hashes.contains_key(path));
            self.has_restored_index = false;
        }
        Ok(json!({
            "epoch": epoch,
            "processed_events": self.processed_events,
            "ready": ready,
        }))
    }

    fn persist_if_due(
        &mut self,
        host: &mut dyn HostContext,
        settled: bool,
    ) -> Result<(), PluginError> {
        let now = Instant::now();
        let (bytes, changes) = {
            let index = self.index.lock().map_err(|_| internal_error())?;
            if !self
                .persistence
                .due(index.unpersisted_changes(), now, settled)
            {
                return Ok(());
            }
            index.persistence_snapshot()
        };
        host.index_put(SYMBOLS_KEY, bytes)
            .map_err(internal_host_error)?;
        self.index
            .lock()
            .map_err(|_| internal_error())?
            .acknowledge_persisted(changes);
        self.persistence.persisted(now);
        Ok(())
    }
}

fn validate_tool_params(name: &str, params: &Value) -> Result<(), PluginError> {
    let object = params
        .as_object()
        .ok_or_else(|| protocol_error(INVALID_PARAMS, "Invalid params"))?;
    let required_string = |field: &str| {
        object
            .get(field)
            .and_then(Value::as_str)
            .ok_or_else(|| protocol_error(INVALID_PARAMS, "Invalid params"))
    };
    let optional_string = |field: &str| match object.get(field) {
        None | Some(Value::Null) => Ok(()),
        Some(Value::String(_)) => Ok(()),
        Some(_) => Err(protocol_error(INVALID_PARAMS, "Invalid params")),
    };
    let optional_bool = |field: &str| match object.get(field) {
        None | Some(Value::Null | Value::Bool(_)) => Ok(()),
        Some(_) => Err(protocol_error(INVALID_PARAMS, "Invalid params")),
    };
    let optional_kind = || {
        optional_string("kind")?;
        if object
            .get("kind")
            .and_then(Value::as_str)
            .is_some_and(|kind| symbols::SymbolKind::parse_kind(kind).is_none())
        {
            return Err(protocol_error(INVALID_PARAMS, "Invalid params"));
        }
        Ok(())
    };
    let reject_unknown = |allowed: &[&str]| {
        if object
            .keys()
            .any(|field| !allowed.contains(&field.as_str()))
        {
            return Err(protocol_error(INVALID_PARAMS, "Invalid params"));
        }
        Ok(())
    };

    match name {
        CATCH_UP_FENCE => {
            reject_unknown(&["epoch", "delivered_events"])?;
            object
                .get("epoch")
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol_error(INVALID_PARAMS, "Invalid params"))?;
            object
                .get("delivered_events")
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol_error(INVALID_PARAMS, "Invalid params"))?;
        }
        "get_outline" => {
            required_string("path")?;
        }
        "find_symbols" => {
            required_string("path")?;
            required_string("symbol_name")?;
            required_string("kind")?;
            optional_kind()?;
        }
        "search_symbols" => {
            if object
                .get("name")
                .or_else(|| object.get("query"))
                .and_then(Value::as_str)
                .is_none()
            {
                return Err(protocol_error(INVALID_PARAMS, "Invalid params"));
            }
            optional_kind()?;
        }
        "reindex" => reject_unknown(&[])?,
        "read_symbol" | "delete_symbol" | "plan_safe_delete_declaration" => {
            required_string("path")?;
            required_string("symbol_name")?;
            optional_kind()?;
            if name == "delete_symbol" {
                optional_bool("dry_run")?;
            } else if name == "plan_safe_delete_declaration" {
                reject_unknown(&["path", "symbol_name", "kind"])?;
            }
        }
        "replace_symbol_body" | "insert_before_symbol" | "insert_after_symbol" => {
            required_string("path")?;
            required_string("symbol_name")?;
            required_string("replacement")?;
            optional_kind()?;
            optional_bool("dry_run")?;
        }
        _ => return Err(protocol_error(METHOD_NOT_FOUND, "Method not found")),
    }
    Ok(())
}

fn protocol_error(code: i32, message: &'static str) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.to_owned(),
            data: None,
        },
    }
}

fn internal_host_error(_: extension_sdk::HostCallError) -> PluginError {
    internal_error()
}

fn internal_error() -> PluginError {
    protocol_error(INTERNAL_ERROR, "Internal error")
}

#[cfg(test)]
mod tests {
    use extension_protocol::messages::SafeDeleteDeclarationOutcome;
    use extension_protocol::{
        AnchoredSymbolEditError, AnchoredSymbolEditErrorCode, AnchoredSymbolEditResult, Capability,
        Event, InitParams, PerFileEditResult, WorkspaceApplyEditsError,
        WorkspaceApplyEditsErrorCode, WorkspaceApplyEditsResult, WorkspaceReadResult,
    };
    use extension_sdk::{
        HostCall, HostCallError, HostContext, InMemoryHostResult, InMemoryTestHost,
        WorkspaceApplyEditsRequest,
    };
    use serde_json::json;

    use super::*;

    const SOURCE: &str = "pub fn target() {\n    let value = 1;\n}\n";

    fn init_params() -> InitParams {
        InitParams {
            protocol_version: 1,
            client_info: "ast-plugin-test".to_owned(),
            extension_config: None,
        }
    }

    fn capabilities() -> Vec<Capability> {
        vec![
            Capability::ReadFile,
            Capability::ListFiles,
            Capability::IndexGet,
            Capability::IndexPut,
            Capability::RequestApplyEdits,
            Capability::Log,
        ]
    }

    fn initialized_host() -> InMemoryTestHost<AstPlugin> {
        let mut host = InMemoryTestHost::new(
            AstPlugin::default(),
            capabilities(),
            [("src/lib.rs".to_owned(), SOURCE.to_owned())],
        )
        .expect("AST plugin descriptor must be valid");
        host.initialize(init_params())
            .expect("AST plugin initialization must succeed");
        host
    }

    fn protocol_code(error: PluginError) -> Option<i32> {
        match error {
            PluginError::Protocol { error } => Some(error.code),
            PluginError::HostCall { .. } => None,
        }
    }

    #[test]
    fn plugin_bindings_dispatch_ast_handler_families() {
        let plugin = AstPlugin::default();
        assert!(
            plugin
                .manifest_toml()
                .lines()
                .any(|line| line.trim() == "protocol_version = 1")
        );
        assert_eq!(
            plugin.tool_bindings(),
            &[
                "_tower_catch_up_fence",
                "get_outline",
                "find_symbols",
                "search_symbols",
                "reindex",
                "read_symbol",
                "replace_symbol_body",
                "insert_before_symbol",
                "insert_after_symbol",
                "delete_symbol",
                "plan_safe_delete_declaration",
            ]
        );

        let mut host = initialized_host();
        let outline = host
            .invoke_tool("get_outline", json!({"path": "src/lib.rs"}))
            .expect("outline dispatch must succeed");
        assert_eq!(outline["items"][0]["name"], "target");

        let found = host
            .invoke_tool(
                "find_symbols",
                json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function"
                }),
            )
            .expect("find-symbol dispatch must succeed");
        assert_eq!(found["matches"][0]["name"], "target");

        let searched = host
            .invoke_tool(
                "search_symbols",
                json!({"name": "target", "kind": "function"}),
            )
            .expect("search-symbol dispatch must succeed");
        assert_eq!(searched["matches"][0]["path"], "src/lib.rs");

        let read = host
            .invoke_tool(
                "read_symbol",
                json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function"
                }),
            )
            .expect("read-symbol dispatch must succeed");
        assert_eq!(read["matches"][0]["content"], SOURCE.trim_end());

        let reindexed = host
            .invoke_tool("reindex", json!({}))
            .expect("reindex dispatch must succeed");
        assert_eq!(reindexed, json!({"indexed_files": 1, "symbols": 1}));

        for tool in [
            "replace_symbol_body",
            "insert_before_symbol",
            "insert_after_symbol",
            "delete_symbol",
        ] {
            host.seed_host_result(InMemoryHostResult::RequestApplyEdits(
                workspace_error_result(WorkspaceApplyEditsErrorCode::Conflict),
            ));
            let params = if tool == "delete_symbol" {
                json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function"
                })
            } else {
                json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function",
                    "replacement": "// inserted\n"
                })
            };
            let edited = host
                .invoke_tool(tool, params)
                .expect("anchored edit failures must remain successful tool payloads");
            let result: AnchoredSymbolEditResult = serde_json::from_value(edited)
                .expect("every write handler must retain its result payload type");
            assert_eq!(
                result.per_file[0].error.as_ref().map(|error| &error.code),
                Some(&WorkspaceApplyEditsErrorCode::Conflict)
            );
        }

        for code in [
            WorkspaceApplyEditsErrorCode::CapabilityDenied,
            WorkspaceApplyEditsErrorCode::InvalidPath,
            WorkspaceApplyEditsErrorCode::EmptyEdits,
            WorkspaceApplyEditsErrorCode::OverlappingSpans,
            WorkspaceApplyEditsErrorCode::InvalidRange,
            WorkspaceApplyEditsErrorCode::Conflict,
            WorkspaceApplyEditsErrorCode::Unsupported,
            WorkspaceApplyEditsErrorCode::Internal,
        ] {
            host.seed_host_result(InMemoryHostResult::RequestApplyEdits(
                workspace_error_result(code.clone()),
            ));
            let payload = host
                .invoke_tool(
                    "insert_before_symbol",
                    json!({
                        "path": "src/lib.rs",
                        "symbol_name": "target",
                        "kind": "function",
                        "replacement": "// inserted\n"
                    }),
                )
                .expect("workspace failures must remain successful tool payloads");
            let result: AnchoredSymbolEditResult = serde_json::from_value(payload)
                .expect("workspace failure must retain AnchoredSymbolEditResult");
            assert_eq!(
                result.per_file[0].error.as_ref().map(|error| &error.code),
                Some(&code)
            );
        }

        // These are successful JSON payloads, rather than transport errors.  Keep every
        // declared anchored-edit code covered at the public value boundary as well.
        for code in [
            AnchoredSymbolEditErrorCode::NotFound,
            AnchoredSymbolEditErrorCode::AmbiguousSymbol,
            AnchoredSymbolEditErrorCode::UnsupportedLanguage,
            AnchoredSymbolEditErrorCode::InvalidRange,
            AnchoredSymbolEditErrorCode::BackendError,
        ] {
            let payload = serde_json::to_value(AnchoredSymbolEditError {
                code: code.clone(),
                message: "structured edit failure".to_owned(),
                path: Some("src/lib.rs".to_owned()),
                candidates: None,
            })
            .expect("anchored edit error must serialize");
            assert_eq!(
                serde_json::from_value::<AnchoredSymbolEditError>(payload)
                    .expect("plugin payload must preserve anchored-edit errors")
                    .code,
                code
            );
        }

        let planned = host
            .invoke_tool(
                "plan_safe_delete_declaration",
                json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function"
                }),
            )
            .expect("safe-delete planning dispatch must succeed");
        assert!(matches!(
            serde_json::from_value::<SafeDeleteDeclarationOutcome>(planned)
                .expect("safe-delete payload must retain its shared protocol type"),
            SafeDeleteDeclarationOutcome::Planned { .. }
        ));
    }

    fn workspace_error_result(code: WorkspaceApplyEditsErrorCode) -> WorkspaceApplyEditsResult {
        WorkspaceApplyEditsResult {
            files_changed: 0,
            per_file: vec![PerFileEditResult {
                path: "src/lib.rs".to_owned(),
                applied: false,
                edits_applied: 0,
                edits_skipped: 1,
                new_version: None,
                preview: None,
                error: Some(WorkspaceApplyEditsError {
                    code,
                    message: "host rejected edit".to_owned(),
                    path: Some("src/lib.rs".to_owned()),
                }),
            }],
        }
    }

    #[derive(Default)]
    struct RejectingHost {
        calls: usize,
    }

    impl HostContext for RejectingHost {
        fn read_file(&mut self, _path: &str) -> Result<WorkspaceReadResult, HostCallError> {
            self.calls += 1;
            Err(HostCallError::Rejected)
        }

        fn request_apply_edits(
            &mut self,
            _request: WorkspaceApplyEditsRequest,
        ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
            self.calls += 1;
            Err(HostCallError::Rejected)
        }
    }

    #[derive(Default)]
    struct FailFirstIndexPutHost {
        index_put_calls: usize,
    }

    impl HostContext for FailFirstIndexPutHost {
        fn read_file(&mut self, _path: &str) -> Result<WorkspaceReadResult, HostCallError> {
            Err(HostCallError::CapabilityDenied {
                capability: Capability::ReadFile,
            })
        }

        fn request_apply_edits(
            &mut self,
            _request: WorkspaceApplyEditsRequest,
        ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
            Err(HostCallError::CapabilityDenied {
                capability: Capability::RequestApplyEdits,
            })
        }

        fn index_put(&mut self, _key: &str, _bytes: Vec<u8>) -> Result<(), HostCallError> {
            self.index_put_calls += 1;
            if self.index_put_calls == 1 {
                Err(HostCallError::Rejected)
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn failed_index_persistence_remains_dirty_for_shutdown_retry() {
        let mut plugin = AstPlugin::default();
        plugin
            .index
            .lock()
            .expect("test index lock must be available")
            .index_file("src/lib.rs", &crate::outline::Outline { items: vec![] });
        let mut host = FailFirstIndexPutHost::default();

        let first = plugin
            .shutdown(&mut host)
            .expect_err("the first index write must surface as a sanitized error");
        assert_eq!(protocol_code(first), Some(INTERNAL_ERROR));

        plugin
            .shutdown(&mut host)
            .expect("the dirty index must be retried on the next shutdown");
        assert_eq!(host.index_put_calls, 2);
    }

    #[test]
    fn poisoned_plugin_state_maps_to_sanitized_internal_error() {
        let mut plugin = AstPlugin::default();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = plugin
                .index
                .lock()
                .expect("test must acquire the index lock before poisoning it");
            panic!("poison AST index for the boundary test");
        }));
        let mut host = RejectingHost::default();

        let error = plugin
            .invoke_tool("search_symbols", json!({"name": "target"}), &mut host)
            .expect_err("poisoned state must become a typed plugin failure");

        assert_eq!(protocol_code(error), Some(INTERNAL_ERROR));
        assert_eq!(host.calls, 0);

        let mut plugin = AstPlugin {
            has_restored_index: true,
            ..AstPlugin::default()
        };
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = plugin
                .content_hashes
                .lock()
                .expect("test must acquire the content hash lock before poisoning it");
            panic!("poison AST content hashes for the boundary test");
        }));

        let error = plugin
            .invoke_tool(
                CATCH_UP_FENCE,
                json!({"epoch": 1, "delivered_events": 0}),
                &mut host,
            )
            .expect_err("poisoned content hashes must become a typed plugin failure");

        assert_eq!(protocol_code(error), Some(INTERNAL_ERROR));
        assert_eq!(host.calls, 0);
    }

    #[test]
    fn plugin_dispatch_maps_ast_protocol_errors_exactly() {
        let mut plugin = AstPlugin::default();
        let mut host = RejectingHost::default();

        let invalid = plugin
            .invoke_tool("get_outline", json!({}), &mut host)
            .expect_err("missing path must be invalid params");
        assert_eq!(protocol_code(invalid), Some(-32_602));
        assert_eq!(host.calls, 0, "invalid params must not call the host");

        let wrong_type = plugin
            .invoke_tool("get_outline", json!({"path": 17}), &mut host)
            .expect_err("wrong-typed path must be invalid params");
        assert_eq!(protocol_code(wrong_type), Some(-32_602));
        assert_eq!(host.calls, 0, "wrong-typed params must not call the host");

        let unknown = plugin
            .invoke_tool("unknown_ast_tool", json!({}), &mut host)
            .expect_err("unknown tool must be method-not-found");
        assert_eq!(protocol_code(unknown), Some(-32_601));
        assert_eq!(host.calls, 0, "unknown tools must not call the host");

        let internal = plugin
            .invoke_tool(
                "get_outline",
                json!({"path": "PRIVATE_WORKSPACE_PATH.rs"}),
                &mut host,
            )
            .expect_err("host rejection must become a sanitized server error");
        if let PluginError::Protocol { error } = &internal {
            assert_eq!(error.code, -32_000);
            assert!(!error.message.contains("PRIVATE_WORKSPACE_PATH"));
        }
        assert!(
            matches!(internal, PluginError::Protocol { .. }),
            "host failure must be sanitized as a protocol error"
        );
        assert_eq!(host.calls, 1);
    }

    #[test]
    fn plugin_events_use_typed_index_host_calls() {
        let mut host = initialized_host();
        host.deliver_event(Event::FileIndexed {
            file_id: 7,
            path: "src/lib.rs".to_owned(),
        })
        .expect("file-indexed event must update the AST index");

        let indexed = host
            .invoke_tool("search_symbols", json!({"name": "target"}))
            .expect("updated index must be searchable");
        assert_eq!(indexed["matches"][0]["path"], "src/lib.rs");

        host.deliver_event(Event::FileDeleted {
            path: "src/lib.rs".to_owned(),
        })
        .expect("file-deleted event must evict the AST index entry");
        let deleted = host
            .invoke_tool("search_symbols", json!({"name": "target"}))
            .expect("search after deletion must succeed");
        assert_eq!(deleted, json!({"matches": []}));

        host.shutdown()
            .expect("shutdown must flush the typed AST index state");
        let calls = host
            .recorded_host_calls()
            .iter()
            .map(|record| &record.call)
            .collect::<Vec<_>>();
        assert!(calls.iter().any(|call| matches!(
            call,
            HostCall::IndexGet { key } if key == "symbols"
        )));
        assert!(calls.iter().any(|call| matches!(
            call,
            HostCall::ReadFile { path, strict: Some(true) } if path == "src/lib.rs"
        )));
        assert!(calls.iter().any(|call| matches!(
            call,
            HostCall::IndexPut { key, .. } if key == "symbols"
        )));
    }
}
