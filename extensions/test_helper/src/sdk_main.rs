use extension_sdk::{
    AgentMemoryGetRequest, AgentMemoryScanRequest, AgentMemoryTransactionRequest, Event,
    HostCallError, HostContext, InitParams, Plugin, PluginError, ProtocolError, Value,
    WorkspaceApplyEditsRequest, WorkspaceEditSpan, WorkspaceReadResult,
};

struct ObservedEvent {
    file_id: u64,
    path: String,
}

#[derive(Default)]
struct SdkProtocolPlugin {
    #[cfg_attr(not(test), allow(dead_code))]
    initialized: bool,
    event_count: u64,
    last_event: Option<ObservedEvent>,
    #[cfg_attr(not(test), allow(dead_code))]
    shutdown_calls: u64,
    lifecycle_probe: bool,
}

impl Plugin for SdkProtocolPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../sdk_extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["observe"]
    }

    fn initialize(
        &mut self,
        params: &InitParams,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        self.initialized = false;
        self.lifecycle_probe = params
            .extension_config
            .as_ref()
            .and_then(|config| config.get("probe"))
            .and_then(Value::as_str)
            == Some("lifecycle");

        match host.read_file("fixture.txt")? {
            WorkspaceReadResult::Ok { content } if content == "fixture-content" => {
                if params
                    .extension_config
                    .as_ref()
                    .and_then(|config| config.get("probe"))
                    .and_then(Value::as_str)
                    == Some("typed-host-operations")
                {
                    exercise_typed_host_operations(host)?;
                }
                if let Some(expected) = params
                    .extension_config
                    .as_ref()
                    .and_then(|config| config.get("classify"))
                    .and_then(Value::as_str)
                {
                    let error = host
                        .list_files()
                        .expect_err("classification probe requires a failed host call");
                    let actual = host_call_error_name(&error);
                    if actual != expected {
                        return Err(PluginError::Protocol {
                            error: ProtocolError {
                                code: -32_099,
                                message: "unexpected host-call classification".to_owned(),
                                data: Some(
                                    serde_json::json!({"expected": expected, "actual": actual}),
                                ),
                            },
                        });
                    }
                }
                self.initialized = true;
                Ok(())
            }
            WorkspaceReadResult::Ok { .. } => Err(PluginError::HostCall {
                source: HostCallError::InvalidResult,
            }),
            WorkspaceReadResult::Error { .. } => Err(PluginError::HostCall {
                source: HostCallError::Rejected,
            }),
        }
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if let Some(uri) = params
            .get("notify_resource_updated")
            .and_then(Value::as_str)
        {
            host.notification_sink()?.notify_resource_updated(uri)?;
            return Ok(serde_json::json!({"notified": uri}));
        }

        if !matches!(params, Value::Object(ref fields) if fields.is_empty()) {
            return Err(invalid_params());
        }

        let last_event = self.last_event.as_ref().map_or(Value::Null, |event| {
            serde_json::json!({
                "kind": "fileChanged",
                "file_id": event.file_id,
                "path": event.path,
            })
        });

        Ok(serde_json::json!({
            "initialized": self.initialized,
            "event_count": self.event_count,
            "last_event": last_event,
        }))
    }

    fn deliver_event(
        &mut self,
        event: Event,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        match event {
            Event::FileChanged { file_id: 7, path } if path == "src/lib.rs" => {
                self.event_count += 1;
                self.last_event = Some(ObservedEvent { file_id: 7, path });
                Ok(())
            }
            _ => Err(invalid_params()),
        }
    }

    fn shutdown(&mut self, host: &mut dyn HostContext) -> Result<(), PluginError> {
        if self.lifecycle_probe {
            host.log("info", "shutdown-hook-complete")?;
        }
        self.shutdown_calls += 1;
        Ok(())
    }
}

fn exercise_typed_host_operations(host: &mut dyn HostContext) -> Result<(), HostCallError> {
    host.list_files()?;
    host.index_get("ast/src/lib.rs")?;
    host.index_put("ast/src/lib.rs", vec![1, 2])?;
    host.request_format("src/lib.rs")?;
    host.log("info", "indexed")?;
    host.request_apply_edits(WorkspaceApplyEditsRequest {
        edits: vec![WorkspaceEditSpan {
            path: "src/lib.rs".to_owned(),
            start_byte: 1,
            end_byte: 2,
            replacement: "x".to_owned(),
            base_hash: None,
        }],
        dry_run: Some(true),
    })?;
    host.agent_memory_get(AgentMemoryGetRequest { key: vec![3] })?;
    host.agent_memory_scan(AgentMemoryScanRequest {
        prefix: vec![4],
        cursor: Some(vec![5]),
        limit: 6,
    })?;
    host.agent_memory_transact(AgentMemoryTransactionRequest {
        conditions: Vec::new(),
        mutations: Vec::new(),
    })?;
    Ok(())
}

fn host_call_error_name(error: &HostCallError) -> &'static str {
    match error {
        HostCallError::Transport => "Transport",
        HostCallError::Rejected => "Rejected",
        HostCallError::MalformedResponse => "MalformedResponse",
        HostCallError::InvalidResult => "InvalidResult",
        HostCallError::CapabilityDenied { .. } => "CapabilityDenied",
    }
}

fn invalid_params() -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code: -32602,
            message: "Invalid params".to_owned(),
            data: None,
        },
    }
}

fn main() {
    if extension_sdk::run(SdkProtocolPlugin::default()).is_err() {
        eprintln!("sdk protocol fixture failed");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use extension_sdk::{WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult};

    use super::*;

    #[derive(Default)]
    struct UnexpectedReadHost {
        requested_paths: Vec<String>,
    }

    impl HostContext for UnexpectedReadHost {
        fn read_file(&mut self, path: &str) -> Result<WorkspaceReadResult, HostCallError> {
            self.requested_paths.push(path.to_owned());
            Ok(WorkspaceReadResult::Ok {
                content: "unexpected-content".to_owned(),
            })
        }

        fn request_apply_edits(
            &mut self,
            _request: WorkspaceApplyEditsRequest,
        ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
            panic!("test plugin must not request edits")
        }
    }

    fn init_params() -> InitParams {
        InitParams {
            protocol_version: 1,
            client_info: "sdk-fixture-test".to_owned(),
            extension_config: None,
        }
    }

    #[test]
    fn unexpected_read_content_returns_invalid_result() {
        let mut plugin = SdkProtocolPlugin::default();
        let mut host = UnexpectedReadHost::default();

        let error = plugin
            .initialize(&init_params(), &mut host)
            .expect_err("unexpected fixture content must reject initialization");

        assert!(matches!(
            error,
            PluginError::HostCall {
                source: HostCallError::InvalidResult
            }
        ));
        assert_eq!(host.requested_paths, ["fixture.txt"]);
        assert!(!plugin.initialized);
        assert_eq!(plugin.shutdown_calls, 0);
    }

    #[test]
    fn shutdown_records_one_call() {
        let mut plugin = SdkProtocolPlugin::default();
        let mut host = UnexpectedReadHost::default();

        plugin
            .shutdown(&mut host)
            .expect("fixture shutdown must succeed");

        assert_eq!(plugin.shutdown_calls, 1);
    }
}
