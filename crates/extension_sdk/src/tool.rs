use std::collections::HashSet;

use extension_protocol::{Capability, ExtensionManifest, InitResult, ManifestValidationError};
use thiserror::Error;

use crate::Plugin;

pub struct PluginDescriptor {
    manifest: ExtensionManifest,
    capabilities: Vec<Capability>,
    internal_tools: Vec<extension_protocol::ToolDecl>,
}

#[derive(Debug, Error)]
pub enum DescriptorError {
    #[error("invalid embedded extension manifest")]
    ManifestParse { source: toml::de::Error },
    #[error("invalid extension declaration")]
    ManifestValidation { source: ManifestValidationError },
    #[error("unknown required capability '{name}'")]
    InvalidCapability { name: String },
    #[error("unknown tool binding '{name}'")]
    UnknownToolBinding { name: String },
    #[error("duplicate tool binding '{name}'")]
    DuplicateToolBinding { name: String },
    #[error("missing tool binding '{name}'")]
    MissingToolBinding { name: String },
}

impl PluginDescriptor {
    pub fn from_plugin<P: Plugin>(plugin: &P) -> Result<PluginDescriptor, DescriptorError> {
        let manifest = toml::from_str::<ExtensionManifest>(plugin.manifest_toml())
            .map_err(|source| DescriptorError::ManifestParse { source })?;
        manifest
            .validate()
            .map_err(|source| DescriptorError::ManifestValidation { source })?;

        let capabilities = manifest
            .capabilities
            .required
            .iter()
            .map(|name| {
                serde_json::from_value(serde_json::Value::String(name.clone()))
                    .map_err(|_| DescriptorError::InvalidCapability { name: name.clone() })
            })
            .collect::<Result<Vec<Capability>, DescriptorError>>()?;

        let declared_tools = manifest
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<HashSet<_>>();
        let mut bound_tools = HashSet::with_capacity(plugin.tool_bindings().len());

        for &binding in plugin.tool_bindings() {
            if !declared_tools.contains(binding) {
                return Err(DescriptorError::UnknownToolBinding {
                    name: binding.to_owned(),
                });
            }
            if !bound_tools.insert(binding) {
                return Err(DescriptorError::DuplicateToolBinding {
                    name: binding.to_owned(),
                });
            }
        }

        if let Some(tool) = manifest
            .tools
            .iter()
            .find(|tool| !bound_tools.contains(tool.name.as_str()))
        {
            return Err(DescriptorError::MissingToolBinding {
                name: tool.name.clone(),
            });
        }

        let internal_tools = plugin.internal_tools();
        if let Some(tool) = internal_tools
            .iter()
            .find(|tool| declared_tools.contains(tool.name.as_str()))
        {
            return Err(DescriptorError::DuplicateToolBinding {
                name: tool.name.clone(),
            });
        }

        Ok(Self {
            manifest,
            capabilities,
            internal_tools,
        })
    }

    pub fn manifest(&self) -> &ExtensionManifest {
        &self.manifest
    }

    pub fn init_result(&self) -> InitResult {
        let mut tools = self.internal_tools.clone();
        tools.extend(self.manifest.tools.clone());
        InitResult {
            tools,
            events: self.manifest.events.subscribe.clone(),
            capabilities: self.capabilities.clone(),
        }
    }

    pub fn declares_tool(&self, name: &str) -> bool {
        self.manifest.tools.iter().any(|tool| tool.name == name)
            || self.internal_tools.iter().any(|tool| tool.name == name)
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, error::Error as _};

    use extension_protocol::Capability;
    use serde_json::Value;

    use super::*;
    use crate::{HostContext, PluginError};

    const MANIFEST: &str = r#"
name = "contract_test"
version = "0.1.0"
command = ["contract_test_extension"]
activation = "eager"

[[tools]]
name = "inspect"
description = "Inspect a workspace item"
schema_json = '{ "type": "object", "properties": { "path": { "type": "string" } } }'

[events]
subscribe = ["event/fileIndexed", "event/fileChanged"]

[capabilities]
required = ["read_file", "request_apply_edits"]
"#;

    const TWO_TOOL_MANIFEST: &str = r#"
name = "contract_test"
version = "0.1.0"
command = ["contract_test_extension"]

[[tools]]
name = "inspect"
description = "Inspect a workspace item"
schema_json = '{"type":"object","properties":{}}'

[[tools]]
name = "summarize"
description = "Summarize a workspace item"
schema_json = '{"type":"object","properties":{}}'
"#;

    struct TestPlugin {
        manifest: &'static str,
        bindings: &'static [&'static str],
        manifest_calls: Cell<usize>,
    }

    impl TestPlugin {
        fn new(manifest: &'static str, bindings: &'static [&'static str]) -> Self {
            Self {
                manifest,
                bindings,
                manifest_calls: Cell::new(0),
            }
        }
    }

    impl Plugin for TestPlugin {
        fn manifest_toml(&self) -> &'static str {
            self.manifest_calls.set(self.manifest_calls.get() + 1);
            self.manifest
        }

        fn tool_bindings(&self) -> &'static [&'static str] {
            self.bindings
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

    fn descriptor_error(plugin: &TestPlugin) -> DescriptorError {
        match PluginDescriptor::from_plugin(plugin) {
            Ok(_) => panic!("expected descriptor construction to fail"),
            Err(error) => error,
        }
    }

    #[test]
    fn tool_declaration_drives_discovery_and_initialization_metadata() {
        let plugin = TestPlugin::new(MANIFEST, &["inspect"]);
        let descriptor = match PluginDescriptor::from_plugin(&plugin) {
            Ok(descriptor) => descriptor,
            Err(error) => panic!("descriptor construction failed: {error}"),
        };

        assert_eq!(plugin.manifest_calls.get(), 1);
        let manifest = descriptor.manifest();
        let init = descriptor.init_result();
        assert_eq!(init.tools, manifest.tools);
        assert_eq!(
            init.tools,
            vec![extension_protocol::ToolDecl {
                name: "inspect".to_owned(),
                description: "Inspect a workspace item".to_owned(),
                schema_json:
                    "{ \"type\": \"object\", \"properties\": { \"path\": { \"type\": \"string\" } } }"
                        .to_owned(),
            }]
        );
        assert_eq!(
            init.events,
            vec![
                "event/fileIndexed".to_owned(),
                "event/fileChanged".to_owned()
            ]
        );
        assert_eq!(
            init.capabilities,
            vec![Capability::ReadFile, Capability::RequestApplyEdits]
        );
    }

    #[test]
    fn malformed_manifest_is_rejected() {
        const MALFORMED: &str = "name = [\"private-manifest-marker\"";
        let error = descriptor_error(&TestPlugin::new(MALFORMED, &[]));

        assert!(matches!(error, DescriptorError::ManifestParse { .. }));
        assert_eq!(error.to_string(), "invalid embedded extension manifest");
        assert!(!error.to_string().contains("private-manifest-marker"));
        assert!(
            error
                .source()
                .and_then(|source| source.downcast_ref::<toml::de::Error>())
                .is_some()
        );
    }

    #[test]
    fn invalid_manifest_declaration_is_rejected() {
        const INVALID: &str = r#"
name = "contract_test"
version = "0.1.0"
command = ["contract_test_extension"]

[[tools]]
name = "inspect"
description = "Inspect a workspace item"
schema_json = 'private-schema-marker'
"#;
        let error = descriptor_error(&TestPlugin::new(INVALID, &["inspect"]));

        assert!(matches!(
            error,
            DescriptorError::ManifestValidation {
                source: ManifestValidationError::InvalidInputSchema { ref name }
            } if name == "inspect"
        ));
        assert_eq!(error.to_string(), "invalid extension declaration");
        assert!(!error.to_string().contains("private-schema-marker"));
        assert!(matches!(
            error
                .source()
                .and_then(|source| source.downcast_ref::<ManifestValidationError>()),
            Some(ManifestValidationError::InvalidInputSchema { name }) if name == "inspect"
        ));
    }

    #[test]
    fn invalid_capability_is_rejected() {
        const INVALID_CAPABILITY: &str = r#"
name = "contract_test"
version = "0.1.0"
command = ["contract_test_extension"]

[capabilities]
required = ["private_host_access"]
"#;
        let error = descriptor_error(&TestPlugin::new(INVALID_CAPABILITY, &[]));

        assert!(matches!(
            error,
            DescriptorError::InvalidCapability { ref name } if name == "private_host_access"
        ));
        assert_eq!(
            error.to_string(),
            "unknown required capability 'private_host_access'"
        );
        assert!(error.source().is_none());
    }

    #[test]
    fn unknown_tool_binding_is_rejected() {
        let error = descriptor_error(&TestPlugin::new(MANIFEST, &["not_declared"]));

        assert!(matches!(
            error,
            DescriptorError::UnknownToolBinding { ref name } if name == "not_declared"
        ));
        assert_eq!(error.to_string(), "unknown tool binding 'not_declared'");
        assert!(error.source().is_none());
    }

    #[test]
    fn duplicate_tool_binding_is_rejected() {
        let error = descriptor_error(&TestPlugin::new(MANIFEST, &["inspect", "inspect"]));

        assert!(matches!(
            error,
            DescriptorError::DuplicateToolBinding { ref name } if name == "inspect"
        ));
        assert_eq!(error.to_string(), "duplicate tool binding 'inspect'");
        assert!(error.source().is_none());
    }

    #[test]
    fn missing_tool_binding_is_rejected() {
        let error = descriptor_error(&TestPlugin::new(TWO_TOOL_MANIFEST, &["inspect"]));

        assert!(matches!(
            error,
            DescriptorError::MissingToolBinding { ref name } if name == "summarize"
        ));
        assert_eq!(error.to_string(), "missing tool binding 'summarize'");
        assert!(error.source().is_none());
    }
}
