use extension_sdk::{HostContext, Plugin, PluginError, ProtocolError, Value};

/// A manifest-backed [`HelloPlugin`] is enough to author the greeting extension.
///
/// ```
/// use extension_sdk::Plugin;
/// use hello_extension::HelloPlugin;
///
/// let plugin = HelloPlugin::default();
/// assert!(plugin.manifest_toml().contains("[[tools]]"));
/// assert_eq!(plugin.tool_bindings(), &["greet"]);
/// ```
#[derive(Default)]
pub struct HelloPlugin;

impl Plugin for HelloPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["greet"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        let Value::Object(fields) = params else {
            return Err(invalid_params());
        };
        if fields.keys().any(|field| field != "name") {
            return Err(invalid_params());
        }

        let name = match fields.get("name") {
            Some(Value::String(name)) => name.as_str(),
            Some(_) => return Err(invalid_params()),
            None => "World",
        };

        Ok(Value::String(format!("Hello, {name}!")))
    }
}

fn invalid_params() -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code: -32_602,
            message: "Invalid params".to_owned(),
            data: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use extension_sdk::{
        HostCallError, HostContext, WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult,
        WorkspaceReadResult,
    };

    use super::*;

    #[derive(Default)]
    struct NoCallHost {
        called: bool,
    }

    impl HostContext for NoCallHost {
        fn read_file(&mut self, _path: &str) -> Result<WorkspaceReadResult, HostCallError> {
            self.called = true;
            Err(HostCallError::Rejected)
        }

        fn request_apply_edits(
            &mut self,
            _request: WorkspaceApplyEditsRequest,
        ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
            self.called = true;
            Err(HostCallError::Rejected)
        }
    }

    fn assert_invalid_params(params: Value) {
        let mut plugin = HelloPlugin;
        let mut host = NoCallHost::default();

        let error = plugin
            .invoke_tool("greet", params, &mut host)
            .expect_err("invalid greeting parameters must be rejected");

        match error {
            PluginError::Protocol { error } => assert_eq!(
                error,
                ProtocolError {
                    code: -32_602,
                    message: "Invalid params".to_owned(),
                    data: None,
                }
            ),
            PluginError::HostCall { source } => {
                panic!("expected invalid-params protocol error, got host call {source:?}")
            }
        }
        assert!(!host.called, "greeting validation must not call the host");
    }

    fn assert_greeting(params: Value, expected: &str) {
        let mut plugin = HelloPlugin;
        let mut host = NoCallHost::default();

        let result = plugin
            .invoke_tool("greet", params, &mut host)
            .expect("valid greeting parameters must succeed");

        assert_eq!(result, Value::String(expected.to_owned()));
        assert!(!host.called, "greeting must not call the host");
    }

    #[test]
    fn greeting_includes_supplied_name() {
        assert_greeting(
            Value::Object(
                [("name".to_owned(), Value::String("Tower".to_owned()))]
                    .into_iter()
                    .collect(),
            ),
            "Hello, Tower!",
        );
    }

    #[test]
    fn greeting_defaults_to_world() {
        assert_greeting(Value::Object(Default::default()), "Hello, World!");
    }

    #[test]
    fn invalid_name_type_returns_invalid_params() {
        assert_invalid_params(Value::Object(
            [("name".to_owned(), Value::Bool(true))]
                .into_iter()
                .collect(),
        ));
    }

    #[test]
    fn unknown_greeting_field_returns_invalid_params() {
        assert_invalid_params(Value::Object(
            [("unknown".to_owned(), Value::String("field".to_owned()))]
                .into_iter()
                .collect(),
        ));
    }

    #[test]
    fn non_object_greeting_params_return_invalid_params() {
        assert_invalid_params(Value::Array(Vec::new()));
    }
}
