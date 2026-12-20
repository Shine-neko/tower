pub(super) struct Template {
    pub(super) path: &'static str,
    pub(super) content: String,
}

pub(super) fn render_templates(package_identity: &str) -> Vec<Template> {
    vec![
        Template {
            path: "Cargo.toml",
            content: r#"[package]
name = "__PACKAGE__"
version = "0.1.0"
edition = "2024"
rust-version = "__RUST_VERSION__"
publish = false

[[bin]]
name = "__PACKAGE__"
path = "src/main.rs"

[dependencies]
extension_sdk = { git = "https://github.com/awf-project/tower.git", rev = "987e24f24bd0d238a97acfbfc90f8a08c9133579", version = "=0.1.0" }
serde_json = "1"

[workspace]
"#
            .replace("__RUST_VERSION__", env!("CARGO_PKG_RUST_VERSION"))
            .replace("__PACKAGE__", package_identity),
        },
        Template {
            path: "extension.toml",
            content: r#"protocol_version = 1
name = "__PACKAGE__"
version = "0.1.0"
command = ["target/debug/__PACKAGE__"]
activation = "eager"

[[tools]]
name = "hello"
description = "Return a greeting from the starter extension."
schema_json = '{"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}'
"#
            .replace("__PACKAGE__", package_identity),
        },
        Template {
            path: "src/lib.rs",
            content: r#"use extension_sdk::{HostContext, Plugin, PluginError, ProtocolError, Value};
use serde_json::json;

#[derive(Default)]
pub struct StarterPlugin;

impl Plugin for StarterPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["hello"]
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if name != "hello" || params.get("name").and_then(Value::as_str) != Some("Tower") {
            return Err(PluginError::Protocol {
                error: ProtocolError {
                    code: -32_602,
                    message: "Invalid params".to_owned(),
                    data: None,
                },
            });
        }

        Ok(json!({"message":"Hello, Tower!"}))
    }
}
"#
            .to_owned(),
        },
        Template {
            path: "src/main.rs",
            content: r#"use __PACKAGE__::StarterPlugin;

fn main() {
    if extension_sdk::run(StarterPlugin::default()).is_err() {
        eprintln!("extension failed");
        std::process::exit(1);
    }
}
"#
            .replace("__PACKAGE__", package_identity),
        },
        Template {
            path: "tests/starter_tool.rs",
            content: r#"use extension_sdk::InMemoryTestHost;
use __PACKAGE__::StarterPlugin;
use serde_json::json;

#[test]
fn hello_returns_the_starter_greeting() {
    let mut host = InMemoryTestHost::new(StarterPlugin::default(), [], [])
        .expect("starter manifest is valid");
    let result = host
        .invoke_tool("hello", json!({"name":"Tower"}))
        .expect("hello tool succeeds");

    assert_eq!(result, json!({"message":"Hello, Tower!"}));
}
"#
            .replace("__PACKAGE__", package_identity),
        },
    ]
}
