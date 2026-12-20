use std::sync::Arc;

use extension_protocol::{
    AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryScanRequest, AgentMemoryScanResult,
    AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest, Capability, Event, InitParams,
    ProtocolError, ToolDecl, WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult,
    WorkspaceReadResult,
};
use serde_json::Value;
use thiserror::Error;

pub trait HostContext {
    fn read_file(&mut self, path: &str) -> Result<WorkspaceReadResult, HostCallError>;

    fn request_apply_edits(
        &mut self,
        request: WorkspaceApplyEditsRequest,
    ) -> Result<WorkspaceApplyEditsResult, HostCallError>;

    fn list_files(&mut self) -> Result<Vec<String>, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::ListFiles,
        })
    }

    fn index_get(&mut self, _key: &str) -> Result<Option<Vec<u8>>, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::IndexGet,
        })
    }

    fn index_put(&mut self, _key: &str, _bytes: Vec<u8>) -> Result<(), HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::IndexPut,
        })
    }

    fn request_format(&mut self, _path: &str) -> Result<String, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::RequestFormat,
        })
    }

    fn log(&mut self, _level: &str, _msg: &str) -> Result<(), HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::Log,
        })
    }

    fn notification_sink(&mut self) -> Result<NotificationSink, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::Notify,
        })
    }

    fn agent_memory_get(
        &mut self,
        _request: AgentMemoryGetRequest,
    ) -> Result<AgentMemoryGetResult, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::AgentMemoryStorage,
        })
    }

    fn agent_memory_scan(
        &mut self,
        _request: AgentMemoryScanRequest,
    ) -> Result<AgentMemoryScanResult, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::AgentMemoryStorage,
        })
    }

    fn agent_memory_transact(
        &mut self,
        _request: AgentMemoryTransactionRequest,
    ) -> Result<AgentMemoryTransactionOutcome, HostCallError> {
        Err(HostCallError::CapabilityDenied {
            capability: Capability::AgentMemoryStorage,
        })
    }
}

#[derive(Clone)]
pub struct NotificationSink {
    // The public constructor intentionally accepts the concrete callback type so
    // only the SDK runtime can install the shared stdio sender.
    #[allow(clippy::type_complexity)]
    send: Arc<dyn Fn(&str) -> Result<(), HostCallError> + Send + Sync>,
}

impl NotificationSink {
    #[allow(dead_code, clippy::type_complexity)]
    pub(crate) fn new(send: Arc<dyn Fn(&str) -> Result<(), HostCallError> + Send + Sync>) -> Self {
        Self { send }
    }

    pub fn notify_resource_updated(&self, uri: &str) -> Result<(), HostCallError> {
        (self.send)(uri)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum HostCallError {
    #[error("host capability denied")]
    CapabilityDenied { capability: Capability },
    #[error("host call transport failed")]
    Transport,
    #[error("host call failed")]
    Rejected,
    #[error("malformed host response")]
    MalformedResponse,
    #[error("invalid host response")]
    InvalidResult,
}

#[derive(Debug, Error)]
pub enum PluginError {
    #[error("plugin protocol error")]
    Protocol { error: ProtocolError },
    #[error("Host call failed")]
    HostCall { source: HostCallError },
}

impl From<ProtocolError> for PluginError {
    fn from(error: ProtocolError) -> Self {
        Self::Protocol { error }
    }
}

impl From<HostCallError> for PluginError {
    fn from(source: HostCallError) -> Self {
        Self::HostCall { source }
    }
}

pub trait Plugin {
    fn manifest_toml(&self) -> &'static str;

    fn tool_bindings(&self) -> &'static [&'static str];

    fn internal_tools(&self) -> Vec<ToolDecl> {
        Vec::new()
    }

    /// Overrides the manifest tool list reported after successful initialization.
    /// Plugins with configuration-gated tools can return their active subset;
    /// `None` preserves the descriptor's static manifest declarations.
    fn active_tools(&self) -> Option<Vec<ToolDecl>> {
        None
    }

    fn initialize(
        &mut self,
        _params: &InitParams,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError>;

    fn deliver_event(
        &mut self,
        _event: Event,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::error::Error as _;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use extension_protocol::HostCall;
    use serde_json::json;

    use super::*;
    struct UnusedHost;

    impl HostContext for UnusedHost {
        fn read_file(&mut self, _path: &str) -> Result<WorkspaceReadResult, HostCallError> {
            Err(HostCallError::Rejected)
        }

        fn request_apply_edits(
            &mut self,
            _request: WorkspaceApplyEditsRequest,
        ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
            Err(HostCallError::Rejected)
        }
    }

    struct DefaultHooksPlugin;

    impl Plugin for DefaultHooksPlugin {
        fn manifest_toml(&self) -> &'static str {
            ""
        }

        fn tool_bindings(&self) -> &'static [&'static str] {
            &[]
        }

        fn invoke_tool(
            &mut self,
            _name: &str,
            params: Value,
            _host: &mut dyn HostContext,
        ) -> Result<Value, PluginError> {
            Ok(params)
        }
    }

    fn init_params() -> InitParams {
        InitParams {
            protocol_version: 1,
            client_info: "sdk-test".to_owned(),
            extension_config: None,
        }
    }

    #[test]
    fn typed_host_context_methods_use_canonical_calls_and_results() {
        struct CanonicalHost {
            calls: Vec<HostCall>,
        }

        impl HostContext for CanonicalHost {
            fn read_file(&mut self, _path: &str) -> Result<WorkspaceReadResult, HostCallError> {
                Err(HostCallError::Rejected)
            }

            fn request_apply_edits(
                &mut self,
                _request: WorkspaceApplyEditsRequest,
            ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
                Err(HostCallError::Rejected)
            }

            fn list_files(&mut self) -> Result<Vec<String>, HostCallError> {
                self.calls.push(HostCall::ListFiles);
                Ok(vec!["src/lib.rs".to_owned()])
            }

            fn index_get(&mut self, key: &str) -> Result<Option<Vec<u8>>, HostCallError> {
                self.calls.push(HostCall::IndexGet {
                    key: key.to_owned(),
                });
                Ok(None)
            }

            fn index_put(&mut self, key: &str, bytes: Vec<u8>) -> Result<(), HostCallError> {
                self.calls.push(HostCall::IndexPut {
                    key: key.to_owned(),
                    bytes,
                });
                Ok(())
            }

            fn request_format(&mut self, path: &str) -> Result<String, HostCallError> {
                self.calls.push(HostCall::RequestFormat {
                    path: path.to_owned(),
                });
                Ok("dropped".to_owned())
            }

            fn log(&mut self, level: &str, msg: &str) -> Result<(), HostCallError> {
                self.calls.push(HostCall::Log {
                    level: level.to_owned(),
                    msg: msg.to_owned(),
                });
                Ok(())
            }

            fn agent_memory_get(
                &mut self,
                request: AgentMemoryGetRequest,
            ) -> Result<AgentMemoryGetResult, HostCallError> {
                self.calls.push(HostCall::AgentMemoryStorageGet { request });
                Ok(AgentMemoryGetResult {
                    value: Some(vec![7]),
                    generation: 8,
                })
            }

            fn agent_memory_scan(
                &mut self,
                request: AgentMemoryScanRequest,
            ) -> Result<AgentMemoryScanResult, HostCallError> {
                self.calls
                    .push(HostCall::AgentMemoryStorageScan { request });
                Ok(AgentMemoryScanResult {
                    entries: Vec::new(),
                    next_cursor: Some(vec![9]),
                    generation: 10,
                })
            }

            fn agent_memory_transact(
                &mut self,
                request: AgentMemoryTransactionRequest,
            ) -> Result<AgentMemoryTransactionOutcome, HostCallError> {
                self.calls
                    .push(HostCall::AgentMemoryStorageTransact { request });
                Ok(AgentMemoryTransactionOutcome::Committed {
                    generation: 11,
                    durable: true,
                })
            }
        }

        let mut host = CanonicalHost { calls: Vec::new() };
        assert_eq!(host.list_files().unwrap(), ["src/lib.rs"]);
        assert_eq!(host.index_get("ast/src/lib.rs").unwrap(), None);
        assert_eq!(host.index_put("ast/src/lib.rs", vec![9]), Ok(()));
        assert_eq!(host.request_format("src/lib.rs").unwrap(), "dropped");
        assert_eq!(host.log("info", "indexed"), Ok(()));
        assert_eq!(
            host.agent_memory_get(AgentMemoryGetRequest { key: vec![3] })
                .unwrap(),
            AgentMemoryGetResult {
                value: Some(vec![7]),
                generation: 8,
            }
        );
        assert_eq!(
            host.agent_memory_scan(AgentMemoryScanRequest {
                prefix: vec![4],
                cursor: Some(vec![5]),
                limit: 6,
            })
            .unwrap(),
            AgentMemoryScanResult {
                entries: Vec::new(),
                next_cursor: Some(vec![9]),
                generation: 10,
            }
        );
        assert_eq!(
            host.agent_memory_transact(AgentMemoryTransactionRequest {
                conditions: Vec::new(),
                mutations: Vec::new(),
            })
            .unwrap(),
            AgentMemoryTransactionOutcome::Committed {
                generation: 11,
                durable: true,
            }
        );
        assert_eq!(
            host.calls,
            [
                HostCall::ListFiles,
                HostCall::IndexGet {
                    key: "ast/src/lib.rs".to_owned(),
                },
                HostCall::IndexPut {
                    key: "ast/src/lib.rs".to_owned(),
                    bytes: vec![9],
                },
                HostCall::RequestFormat {
                    path: "src/lib.rs".to_owned(),
                },
                HostCall::Log {
                    level: "info".to_owned(),
                    msg: "indexed".to_owned(),
                },
                HostCall::AgentMemoryStorageGet {
                    request: AgentMemoryGetRequest { key: vec![3] },
                },
                HostCall::AgentMemoryStorageScan {
                    request: AgentMemoryScanRequest {
                        prefix: vec![4],
                        cursor: Some(vec![5]),
                        limit: 6,
                    },
                },
                HostCall::AgentMemoryStorageTransact {
                    request: AgentMemoryTransactionRequest {
                        conditions: Vec::new(),
                        mutations: Vec::new(),
                    },
                },
            ]
        );
    }

    #[test]
    fn typed_host_context_defaults_deny_the_required_capability() {
        fn assert_denied<T>(result: Result<T, HostCallError>, capability: Capability) {
            match result {
                Err(error) => assert_eq!(error, HostCallError::CapabilityDenied { capability }),
                Ok(_) => panic!("default host operation unexpectedly granted capability"),
            }
        }

        let mut host = UnusedHost;
        assert_denied(host.list_files(), Capability::ListFiles);
        assert_denied(host.index_get("private-key"), Capability::IndexGet);
        assert_denied(host.index_put("private-key", vec![1]), Capability::IndexPut);
        assert_denied(
            host.request_format("private/path"),
            Capability::RequestFormat,
        );
        assert_denied(host.log("info", "private message"), Capability::Log);
        assert_denied(host.notification_sink(), Capability::Notify);
        assert_denied(
            host.agent_memory_get(AgentMemoryGetRequest { key: vec![1] }),
            Capability::AgentMemoryStorage,
        );
        assert_denied(
            host.agent_memory_scan(AgentMemoryScanRequest {
                prefix: vec![1],
                cursor: None,
                limit: 1,
            }),
            Capability::AgentMemoryStorage,
        );
        assert_denied(
            host.agent_memory_transact(AgentMemoryTransactionRequest {
                conditions: Vec::new(),
                mutations: Vec::new(),
            }),
            Capability::AgentMemoryStorage,
        );
    }

    #[test]
    fn notification_sink_only_emits_resource_updates() {
        fn assert_handle_traits<T: Clone + Send + Sync + 'static>() {}

        assert_handle_traits::<NotificationSink>();

        let emitted = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&emitted);
        let next_id = Arc::new(AtomicU64::new(400));
        let sender_ids = Arc::clone(&next_id);
        let replies = Arc::new(Mutex::new(VecDeque::from([
            Value::Bool(true),
            Value::String("true".to_owned()),
            Value::Bool(false),
        ])));
        let sender_replies = Arc::clone(&replies);
        let sink = NotificationSink::new(Arc::new(move |uri| {
            let id = sender_ids.fetch_add(1, Ordering::Relaxed);
            recorded.lock().unwrap().push(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "notify/resourceUpdated",
                "params": HostCall::NotifyResourceUpdated {
                    uri: uri.to_owned(),
                },
            }));
            match sender_replies.lock().unwrap().pop_front() {
                Some(Value::Bool(true)) => Ok(()),
                Some(_) | None => Err(HostCallError::InvalidResult),
            }
        }));

        assert!(emitted.lock().unwrap().is_empty());
        assert_eq!(sink.notify_resource_updated("file:///src/lib.rs"), Ok(()));
        assert_eq!(
            sink.clone()
                .notify_resource_updated("file:///string-result"),
            Err(HostCallError::InvalidResult)
        );
        assert_eq!(
            sink.notify_resource_updated("file:///false-result"),
            Err(HostCallError::InvalidResult)
        );
        assert_eq!(
            *emitted.lock().unwrap(),
            [
                json!({
                    "jsonrpc": "2.0",
                    "id": 400,
                    "method": "notify/resourceUpdated",
                    "params": {
                        "type": "NotifyResourceUpdated",
                        "uri": "file:///src/lib.rs",
                    },
                }),
                json!({
                    "jsonrpc": "2.0",
                    "id": 401,
                    "method": "notify/resourceUpdated",
                    "params": {
                        "type": "NotifyResourceUpdated",
                        "uri": "file:///string-result",
                    },
                }),
                json!({
                    "jsonrpc": "2.0",
                    "id": 402,
                    "method": "notify/resourceUpdated",
                    "params": {
                        "type": "NotifyResourceUpdated",
                        "uri": "file:///false-result",
                    },
                }),
            ]
        );
        assert_eq!(next_id.load(Ordering::Relaxed), 403);
        assert!(replies.lock().unwrap().is_empty());
    }

    #[test]
    fn default_hooks_succeed() {
        let mut plugin = DefaultHooksPlugin;
        let mut host = UnusedHost;

        assert!(plugin.initialize(&init_params(), &mut host).is_ok());
        assert!(
            plugin
                .deliver_event(
                    Event::FileIndexed {
                        file_id: 7,
                        path: "src/lib.rs".to_owned(),
                    },
                    &mut host,
                )
                .is_ok()
        );
        assert!(plugin.shutdown(&mut host).is_ok());
    }

    #[test]
    fn hook_overrides_are_invoked() {
        #[derive(Default)]
        struct OverriddenHooks {
            initialized: bool,
            event_delivered: bool,
            shut_down: bool,
        }

        impl Plugin for OverriddenHooks {
            fn manifest_toml(&self) -> &'static str {
                ""
            }

            fn tool_bindings(&self) -> &'static [&'static str] {
                &[]
            }

            fn initialize(
                &mut self,
                _params: &InitParams,
                _host: &mut dyn HostContext,
            ) -> Result<(), PluginError> {
                self.initialized = true;
                Ok(())
            }

            fn invoke_tool(
                &mut self,
                _name: &str,
                params: Value,
                _host: &mut dyn HostContext,
            ) -> Result<Value, PluginError> {
                Ok(params)
            }

            fn deliver_event(
                &mut self,
                _event: Event,
                _host: &mut dyn HostContext,
            ) -> Result<(), PluginError> {
                self.event_delivered = true;
                Ok(())
            }

            fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
                self.shut_down = true;
                Ok(())
            }
        }

        let mut plugin = OverriddenHooks::default();
        let mut host = UnusedHost;

        assert!(plugin.initialize(&init_params(), &mut host).is_ok());
        assert!(
            plugin
                .deliver_event(
                    Event::FileDeleted {
                        path: "src/lib.rs".to_owned(),
                    },
                    &mut host,
                )
                .is_ok()
        );
        assert!(plugin.shutdown(&mut host).is_ok());
        assert!(plugin.initialized);
        assert!(plugin.event_delivered);
        assert!(plugin.shut_down);
    }

    #[test]
    fn plugin_error_preserves_protocol_error_and_categorizes_host_call() {
        let protocol = ProtocolError {
            code: -32_602,
            message: "private protocol detail".to_owned(),
            data: Some(json!({"private": "payload"})),
        };
        let error = PluginError::from(protocol.clone());

        assert_eq!(error.to_string(), "plugin protocol error");
        assert!(!error.to_string().contains(&protocol.message));
        assert!(error.source().is_none());
        match error {
            PluginError::Protocol { error } => assert_eq!(error, protocol),
            PluginError::HostCall { .. } => panic!("expected protocol error"),
        }

        let displays = [
            (HostCallError::Transport, "host call transport failed"),
            (HostCallError::Rejected, "host call failed"),
            (HostCallError::MalformedResponse, "malformed host response"),
            (HostCallError::InvalidResult, "invalid host response"),
        ];
        for (category, display) in displays {
            assert_eq!(category.to_string(), display);
        }

        let error = PluginError::from(HostCallError::MalformedResponse);
        assert_eq!(error.to_string(), "Host call failed");
        assert!(!error.to_string().contains("private"));
        assert!(matches!(
            error
                .source()
                .and_then(|source| source.downcast_ref::<HostCallError>()),
            Some(HostCallError::MalformedResponse)
        ));
        assert!(matches!(
            error,
            PluginError::HostCall {
                source: HostCallError::MalformedResponse
            }
        ));
    }
}
