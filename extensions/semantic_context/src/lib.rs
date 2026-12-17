pub mod adapters;
pub mod application;
pub mod chunking;
pub mod domain;
pub mod ports;
pub mod retrieval;
pub mod runtime;
pub mod task_query;

#[cfg(test)]
mod application_tests;
#[cfg(test)]
mod domain_tests;
#[cfg(test)]
mod task_query_tests;

pub use domain::*;
pub use ports::*;
pub use runtime::{
    SemanticContextForTaskResponse, SemanticReindexResponse, SemanticRelatedFilesResponse,
    SemanticSearchResponse,
};

use extension_protocol::{PROTOCOL_VERSION, ProtocolError};
use extension_sdk::{Event, HostContext, InitParams, Plugin, PluginError, Value};

const TOOL_BINDINGS: &[&str] = &[
    "semantic_reindex",
    "semantic_search",
    "semantic_related_files",
    "semantic_context_for_task",
    "_tower_catch_up_fence",
];

pub struct SemanticContextPlugin {
    runtime: Option<runtime::Runtime>,
    executor: Result<tokio::runtime::Runtime, ()>,
    runtime_factory: fn(Value) -> Result<runtime::Runtime, runtime::RuntimeConfigError>,
}

impl Default for SemanticContextPlugin {
    fn default() -> Self {
        Self {
            runtime: None,
            executor: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|_| ()),
            runtime_factory: runtime::Runtime::new,
        }
    }
}

impl Plugin for SemanticContextPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        TOOL_BINDINGS
    }

    fn initialize(
        &mut self,
        params: &InitParams,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        if params.protocol_version != PROTOCOL_VERSION {
            return Err(protocol_error(-32_600, "Protocol version mismatch"));
        }
        if self.executor.is_err() {
            return Err(protocol_error(-32_000, "Internal error"));
        }
        let config = params
            .extension_config
            .clone()
            .ok_or_else(|| protocol_error(-32_602, "Invalid semantic configuration"))?;
        self.runtime = Some((self.runtime_factory)(config).map_err(|error| match error {
            runtime::RuntimeConfigError::Invalid => {
                protocol_error(-32_602, "Invalid semantic configuration")
            }
            runtime::RuntimeConfigError::Operational => protocol_error(-32_000, "Internal error"),
        })?);
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if !TOOL_BINDINGS.contains(&name) {
            return Err(protocol_error(-32_601, "Method not found"));
        }
        let Self {
            runtime, executor, ..
        } = self;
        let runtime = runtime
            .as_mut()
            .ok_or_else(|| protocol_error(-32_600, "Semantic plugin is not initialized"))?;
        executor
            .as_mut()
            .map_err(|_| protocol_error(-32_000, "Internal error"))?
            .block_on(runtime.dispatch(name, params, host))
            .map_err(map_runtime_error)
    }

    fn deliver_event(
        &mut self,
        event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        let Self {
            runtime, executor, ..
        } = self;
        let runtime = runtime
            .as_mut()
            .ok_or_else(|| protocol_error(-32_600, "Semantic plugin is not initialized"))?;
        executor
            .as_mut()
            .map_err(|_| protocol_error(-32_000, "Internal error"))?
            .block_on(runtime.event(event, host))
            .map_err(map_runtime_error)
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        self.runtime = None;
        Ok(())
    }
}

fn map_runtime_error(error: runtime::RuntimeError) -> PluginError {
    match error {
        runtime::RuntimeError::InvalidParams => protocol_error(-32_602, "Invalid params"),
        runtime::RuntimeError::Host(_) => protocol_error(-32_000, "Internal error"),
        runtime::RuntimeError::Serialization => protocol_error(-32_000, "Internal error"),
    }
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

#[cfg(test)]
mod plugin_contract_tests {
    use std::time::Duration;

    use extension_protocol::{
        Capability, Event, InitParams, PROTOCOL_VERSION, WorkspaceApplyEditsRequest,
        WorkspaceApplyEditsResult, WorkspaceReadResult,
    };
    use extension_sdk::{
        HostCallError, HostContext, HostOperation, InMemoryTestHost, Plugin, PluginError,
    };
    use serde_json::{Value, json};

    use super::SemanticContextPlugin;

    #[derive(Default)]
    struct BoundaryHost {
        fail_index_get: bool,
    }

    impl HostContext for BoundaryHost {
        fn read_file(&mut self, _path: &str) -> Result<WorkspaceReadResult, HostCallError> {
            Err(HostCallError::Rejected)
        }

        fn request_apply_edits(
            &mut self,
            _request: WorkspaceApplyEditsRequest,
        ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
            Err(HostCallError::Rejected)
        }

        fn index_get(&mut self, _key: &str) -> Result<Option<Vec<u8>>, HostCallError> {
            if self.fail_index_get {
                Err(HostCallError::Transport)
            } else {
                Ok(None)
            }
        }

        fn log(&mut self, _level: &str, _msg: &str) -> Result<(), HostCallError> {
            Ok(())
        }
    }

    fn config(enabled: bool) -> Value {
        json!({
            "enabled": enabled,
            "embedding": {
                "provider": "openai_compatible",
                "base_url": "http://127.0.0.1:9/v1",
                "model": "nomic-embed-text",
                "timeout_ms": 100,
                "batch_size": 32,
                "allow_remote": false
            },
            "timeouts": {"search_ms": 30_000},
            "chunking": {
                "target_bytes": 4096,
                "overlap_bytes": 512,
                "max_file_bytes": 2_097_152
            },
            "store": {"backend": "sqlite_memory", "path": ":memory:"}
        })
    }

    fn initialized_host(enabled: bool) -> InMemoryTestHost<SemanticContextPlugin> {
        let mut host = InMemoryTestHost::new(
            SemanticContextPlugin::default(),
            [
                Capability::ReadFile,
                Capability::ListFiles,
                Capability::IndexGet,
                Capability::Log,
            ],
            [],
        )
        .expect("semantic plugin manifest and tool bindings must be valid");
        host.initialize(InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "semantic-unit-contract".to_owned(),
            extension_config: Some(config(enabled)),
        })
        .expect("disabled semantic configuration must initialize");
        host
    }

    fn initialized_plugin(enabled: bool) -> (SemanticContextPlugin, BoundaryHost) {
        let mut plugin = SemanticContextPlugin::default();
        let mut host = BoundaryHost::default();
        plugin
            .initialize(
                &InitParams {
                    protocol_version: PROTOCOL_VERSION,
                    client_info: "semantic-unit-contract".to_owned(),
                    extension_config: Some(config(enabled)),
                },
                &mut host,
            )
            .expect("semantic configuration must initialize");
        (plugin, host)
    }

    #[test]
    fn plugin_dispatch_preserves_semantic_result_contracts() {
        let mut host = initialized_host(true);
        for (tool, params, expected) in [
            (
                "semantic_reindex",
                json!({}),
                json!({"status":"ok","indexed_files":0,"indexed_chunks":0,"generation":1}),
            ),
            (
                "semantic_search",
                json!({"query": "ownership boundary", "limit": 0}),
                json!({"status":"ok","hits":[],"truncated":false}),
            ),
            (
                "semantic_related_files",
                json!({"path": "src/lib.rs", "limit": 0}),
                json!({"status":"ok","files":[],"truncated":false}),
            ),
            (
                "semantic_context_for_task",
                json!({"task": "explain ownership", "token_budget": 0, "limit": 5}),
                json!({"status":"ok","chunks":[],"estimated_tokens":0,"truncated":false,"eligible_unfitted":0}),
            ),
        ] {
            assert_eq!(
                host.invoke_tool(tool, params)
                    .unwrap_or_else(|error| panic!("{tool} dispatch failed: {error}")),
                expected,
                "{tool} must serialize its exact public result DTO"
            );
        }

        host.deliver_event(Event::FileDeleted {
            path: "src/lib.rs".to_owned(),
        })
        .expect("disabled semantic event delivery must remain a no-op");
        host.shutdown()
            .expect("semantic plugin shutdown must complete");
    }

    #[test]
    fn plugin_dispatch_maps_semantic_failures_exactly() {
        let mut host = initialized_host(false);
        for (tool, params) in [
            ("semantic_reindex", json!({"unexpected": true})),
            ("semantic_search", json!({"limit": 5})),
            ("semantic_related_files", json!({"path": 17, "limit": 5})),
            (
                "semantic_context_for_task",
                json!({"task": "explain", "limit": 5}),
            ),
        ] {
            let error = host
                .invoke_tool(tool, params)
                .expect_err("malformed semantic parameters must be rejected");
            assert!(
                matches!(error, PluginError::Protocol { ref error } if error.code == -32_602),
                "{tool} returned {error:?}"
            );
        }

        let error = host
            .invoke_tool("unknown_semantic_tool", json!({}))
            .expect_err("unknown semantic tools must be rejected");
        assert!(
            matches!(error, PluginError::Protocol { ref error } if error.code == -32_601),
            "unknown tool returned {error:?}"
        );
        host.shutdown()
            .expect("semantic plugin shutdown must complete");

        let mut provider_failure = initialized_host(true);
        assert_eq!(
            provider_failure
                .invoke_tool(
                    "semantic_search",
                    json!({"query":"provider failure", "limit":1}),
                )
                .expect("expected provider failures remain public semantic results"),
            json!({
                "status":"error",
                "code":"provider_unavailable",
                "message":"Semantic provider is unavailable"
            })
        );
        provider_failure
            .shutdown()
            .expect("semantic plugin shutdown must complete");

        let (mut index_failure, mut index_host) = initialized_plugin(true);
        index_failure
            .runtime
            .as_ref()
            .expect("initialized runtime")
            .fail_next_index_read_for_test();
        assert_eq!(
            index_failure
                .invoke_tool(
                    "semantic_search",
                    json!({"query":"index failure", "limit":1}),
                    &mut index_host,
                )
                .expect("expected index failures remain public semantic results"),
            json!({
                "status":"error",
                "code":"storage_error",
                "message":"Semantic index storage failed"
            })
        );

        let (mut operation_failure, mut operation_host) = initialized_plugin(true);
        operation_failure
            .runtime
            .as_mut()
            .expect("initialized runtime")
            .set_operation_timeout_for_test(Duration::ZERO);
        assert_eq!(
            operation_failure
                .invoke_tool(
                    "semantic_search",
                    json!({"query":"expired operation", "limit":1}),
                    &mut operation_host,
                )
                .expect("expected operation failures remain public semantic results"),
            json!({
                "status":"error",
                "code":"operation_timeout",
                "message":"Semantic operation timed out",
                "timeout":{
                    "operation":"search",
                    "layer":"semantic",
                    "budget_ms":0
                }
            })
        );

        let (mut adapter_failure, mut adapter_host) = initialized_plugin(true);
        adapter_host.fail_index_get = true;
        let error = adapter_failure
            .invoke_tool(
                "semantic_search",
                json!({"query":"adapter failure", "limit":1}),
                &mut adapter_host,
            )
            .expect_err("unexpected adapter failures must be sanitized");
        assert!(
            matches!(
                error,
                PluginError::Protocol { ref error }
                    if error.code == -32_000
                        && error.message == "Internal error"
                        && error.data.is_none()
            ),
            "unexpected adapter failure returned {error:?}"
        );
    }

    #[test]
    fn failed_snapshot_event_does_not_advance_the_catch_up_fence() {
        let mut host = initialized_host(true);
        host.inject_host_failure(HostOperation::ReadFile, HostCallError::Transport);

        let error = host
            .deliver_event(Event::FileIndexed {
                file_id: 1,
                path: "src/lib.rs".to_owned(),
            })
            .expect_err("failed workspace reads must reject event delivery");
        assert!(
            matches!(error, PluginError::Protocol { ref error } if error.code == -32_000),
            "workspace transport failure returned {error:?}"
        );

        assert_eq!(
            host.invoke_tool(
                "_tower_catch_up_fence",
                json!({"epoch": 1, "delivered_events": 1}),
            )
            .expect("the fence must report incomplete delivery"),
            json!({
                "epoch": 1,
                "processed_events": 0,
                "ready": false,
                "generation": 0
            })
        );
    }

    #[test]
    fn initialization_distinguishes_invalid_config_from_operational_failure() {
        let mut invalid = SemanticContextPlugin::default();
        let mut host = BoundaryHost::default();
        let error = invalid
            .initialize(
                &InitParams {
                    protocol_version: PROTOCOL_VERSION,
                    client_info: "semantic-unit-contract".to_owned(),
                    extension_config: Some(json!({"enabled": true})),
                },
                &mut host,
            )
            .expect_err("malformed configuration must be rejected");
        assert!(
            matches!(error, PluginError::Protocol { ref error } if error.code == -32_602),
            "malformed configuration returned {error:?}"
        );

        let mut operational = SemanticContextPlugin {
            runtime_factory: |_| Err(super::runtime::RuntimeConfigError::Operational),
            ..SemanticContextPlugin::default()
        };
        let error = operational
            .initialize(
                &InitParams {
                    protocol_version: PROTOCOL_VERSION,
                    client_info: "semantic-unit-contract".to_owned(),
                    extension_config: Some(config(true)),
                },
                &mut host,
            )
            .expect_err("operational setup failures must be sanitized");
        assert!(
            matches!(
                error,
                PluginError::Protocol { ref error }
                    if error.code == -32_000
                        && error.message == "Internal error"
                        && error.data.is_none()
            ),
            "operational initialization failure returned {error:?}"
        );
    }

    #[test]
    fn executor_initialization_failure_is_sanitized() {
        let mut plugin = SemanticContextPlugin {
            executor: Err(()),
            ..SemanticContextPlugin::default()
        };
        let mut host = BoundaryHost::default();

        let error = plugin
            .initialize(
                &InitParams {
                    protocol_version: PROTOCOL_VERSION,
                    client_info: "semantic-unit-contract".to_owned(),
                    extension_config: Some(config(false)),
                },
                &mut host,
            )
            .expect_err("executor setup failure must reject initialization");
        assert!(
            matches!(
                error,
                PluginError::Protocol { ref error }
                    if error.code == -32_000
                        && error.message == "Internal error"
                        && error.data.is_none()
            ),
            "executor setup failure returned {error:?}"
        );
    }
}
