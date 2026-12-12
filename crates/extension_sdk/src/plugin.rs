use extension_protocol::{
    Capability, Event, InitParams, ProtocolError, WorkspaceApplyEditsRequest,
    WorkspaceApplyEditsResult, WorkspaceReadResult,
};
use serde_json::Value;
use thiserror::Error;

pub trait HostContext {
    fn read_file(&mut self, path: &str) -> Result<WorkspaceReadResult, HostCallError>;

    fn request_apply_edits(
        &mut self,
        request: WorkspaceApplyEditsRequest,
    ) -> Result<WorkspaceApplyEditsResult, HostCallError>;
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
    use std::error::Error as _;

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
