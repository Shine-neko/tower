use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{SystemTime, UNIX_EPOCH};

const GENERATED_FILES: [&str; 5] = [
    "Cargo.toml",
    "src/lib.rs",
    "src/main.rs",
    "extension.toml",
    "tests/public_contract.rs",
];

struct ExternalProject {
    root: PathBuf,
}

impl ExternalProject {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock must be after the Unix epoch")
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "tower-external-extension-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&root).expect("create isolated external extension workspace");
        fs::create_dir(root.join("src")).expect("create external extension source directory");
        fs::create_dir(root.join("tests")).expect("create external extension test directory");
        Self { root }
    }

    fn write(&self, relative: &str, content: &str) {
        fs::write(self.root.join(relative), content)
            .unwrap_or_else(|error| panic!("write generated {relative}: {error}"));
    }

    fn cargo(&self, rust_version: &str, arguments: &[&str]) -> Output {
        Command::new("rustup")
            .args(["run", rust_version, "cargo"])
            .current_dir(&self.root)
            .args(arguments)
            .output()
            .expect("run Cargo in isolated external extension workspace")
    }
}

impl Drop for ExternalProject {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn external_extension_satisfies_public_contracts() {
    let workspace = workspace_root();
    let rust_version = env!("CARGO_PKG_RUST_VERSION");
    let toolchain: toml::Value = toml::from_str(include_str!("../../../rust-toolchain.toml"))
        .expect("parse pinned Rust toolchain");
    assert_eq!(
        toolchain["toolchain"]["channel"].as_str(),
        Some(rust_version),
        "the SDK minimum Rust version must match the pinned toolchain"
    );
    let project = ExternalProject::new();
    project.write(
        "Cargo.toml",
        &format!(
            r#"[workspace]

[package]
name = "external_contract_fixture"
version = "0.1.0"
edition = "2024"
rust-version = "{rust_version}"

[dependencies]
extension_sdk = {{ path = "{}" }}
extension_protocol = {{ path = "{}" }}
serde_json = "1"
"#,
            toml_path(&workspace.join("crates/extension_sdk")),
            toml_path(&workspace.join("crates/extension_protocol")),
        ),
    );
    project.write("extension.toml", EXTENSION_MANIFEST);
    project.write("src/lib.rs", PLUGIN_SOURCE);
    project.write("src/main.rs", MAIN_SOURCE);
    project.write("tests/public_contract.rs", PUBLIC_CONTRACT_SOURCE);

    assert_generated_structure(&project.root, rust_version);

    let listed = project.cargo(rust_version, &["test", "--all-targets", "--", "--list"]);
    assert_command_succeeded("list generated public contracts", &listed);
    let listed_stdout = String::from_utf8_lossy(&listed.stdout);
    for expected in [
        "public_contract_initializes_declares_and_dispatches: test",
        "public_contract_rejects_invalid_tool_input: test",
        "public_contract_enforces_host_call_capabilities: test",
    ] {
        assert!(
            listed_stdout.lines().any(|line| line == expected),
            "generated public contract target did not list {expected}"
        );
    }

    let executed = project.cargo(rust_version, &["test", "--all-targets"]);
    assert_command_succeeded("execute generated public contracts", &executed);
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("extension_sdk must belong to the Tower workspace")
        .to_path_buf()
}

fn toml_path(path: &Path) -> String {
    path.to_string_lossy()
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

fn assert_generated_structure(root: &Path, rust_version: &str) {
    for relative in GENERATED_FILES {
        let path = root.join(relative);
        assert!(path.is_file(), "generated fixture is missing {relative}");
        assert!(
            fs::metadata(&path)
                .unwrap_or_else(|error| panic!("read metadata for {relative}: {error}"))
                .len()
                > 0,
            "generated fixture file {relative} must not be empty"
        );
    }

    let cargo_toml = read_generated(root, "Cargo.toml");
    let cargo: toml::Value =
        toml::from_str(&cargo_toml).expect("generated Cargo manifest must be valid TOML");
    assert_eq!(
        cargo["package"]["rust-version"].as_str(),
        Some(rust_version)
    );
    let dependencies = cargo["dependencies"]
        .as_table()
        .expect("generated Cargo manifest must declare dependencies");
    assert!(dependencies.contains_key("extension_sdk"));
    assert!(dependencies.contains_key("extension_protocol"));

    let library = read_generated(root, "src/lib.rs");
    for method in [
        "fn manifest_toml",
        "fn tool_bindings",
        "fn initialize",
        "fn invoke_tool",
        "fn deliver_event",
        "fn shutdown",
    ] {
        assert!(library.contains(method), "generated Plugin omits {method}");
    }
    assert_eq!(
        library.matches("host.read_file(").count(),
        1,
        "generated Plugin must issue one typed read HostCall"
    );

    let main_source = read_generated(root, "src/main.rs");
    assert!(main_source.contains("extension_sdk::run("));
    assert!(main_source.contains("ExternalPlugin::default()"));
    let manifest_source = read_generated(root, "extension.toml");
    let manifest: toml::Value =
        toml::from_str(&manifest_source).expect("generated extension manifest must be valid TOML");
    assert_eq!(manifest["protocol_version"].as_integer(), Some(1));
    assert_eq!(
        manifest["tools"]
            .as_array()
            .expect("generated extension must declare tools")
            .len(),
        1
    );

    let contracts = read_generated(root, "tests/public_contract.rs");
    assert!(contracts.contains("run_contract_scenarios"));
    for name in [
        "public_contract_initializes_declares_and_dispatches",
        "public_contract_rejects_invalid_tool_input",
        "public_contract_enforces_host_call_capabilities",
    ] {
        assert!(contracts.contains(&format!("fn {name}()")));
    }

    for relative in GENERATED_FILES {
        let content = read_generated(root, relative);
        for forbidden in ["core_engine", "extension_sidecar_harness"] {
            assert!(
                !content.contains(forbidden),
                "generated {relative} must not depend on or import {forbidden}"
            );
        }
    }
}

fn read_generated(root: &Path, relative: &str) -> String {
    fs::read_to_string(root.join(relative))
        .unwrap_or_else(|error| panic!("read generated {relative}: {error}"))
}

fn assert_command_succeeded(operation: &str, output: &Output) {
    assert!(
        output.status.success(),
        "{operation} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

const EXTENSION_MANIFEST: &str = r#"name = "external_contract_fixture"
version = "0.1.0"
protocol_version = 1
command = ["external_contract_fixture"]
activation = "lazy"

[capabilities]
required = ["read_file"]

[[tools]]
name = "read"
description = "Read one workspace file through the typed host capability"
schema_json = '{"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}'
"#;

const MAIN_SOURCE: &str = r#"use external_contract_fixture::ExternalPlugin;

fn main() -> Result<(), extension_sdk::RunError> {
    extension_sdk::run(ExternalPlugin::default())
}
"#;

const PLUGIN_SOURCE: &str = r#"use extension_sdk::{
    Event, HostContext, InitParams, Plugin, PluginError, ProtocolError, Value,
    WorkspaceReadResult,
};
use serde_json::json;

#[derive(Default)]
pub struct ExternalPlugin {
    initialized: bool,
    delivered_events: usize,
}

impl Plugin for ExternalPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["read"]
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
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if name != "read" {
            return Err(protocol_error(-32_601, "Method not found"));
        }
        let fields = params.as_object().ok_or_else(invalid_params)?;
        if fields.len() != 1 {
            return Err(invalid_params());
        }
        let path = fields
            .get("path")
            .and_then(Value::as_str)
            .ok_or_else(invalid_params)?;
        match host.read_file(path).map_err(|_| host_call_failed())? {
            WorkspaceReadResult::Ok { content } => Ok(json!({ "content": content })),
            WorkspaceReadResult::Error { .. } => Err(host_call_failed()),
        }
    }

    fn deliver_event(
        &mut self,
        _event: Event,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        self.delivered_events += 1;
        Ok(())
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        self.initialized = false;
        Ok(())
    }
}

fn invalid_params() -> PluginError {
    protocol_error(-32_602, "Invalid params")
}

fn host_call_failed() -> PluginError {
    protocol_error(-32_000, "Host call failed")
}

fn protocol_error(code: i32, message: &str) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.to_owned(),
            data: None,
        },
    }
}
"#;

const PUBLIC_CONTRACT_SOURCE: &str = r#"use extension_protocol::HostCall;
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use extension_sdk::{Capability, InitParams};
use external_contract_fixture::ExternalPlugin;
use serde_json::json;

fn initialize(capabilities: Vec<Capability>) -> ContractScenario {
    ContractScenario {
        name: "initialize".to_owned(),
        action: ContractAction::Initialize {
            capabilities,
            files: vec![("fixture.txt".to_owned(), "external content".to_owned())],
            params: InitParams {
                protocol_version: 1,
                client_info: "external-public-contract".to_owned(),
                extension_config: None,
            },
            tools: vec!["read".to_owned()],
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }
}

fn read_fixture(expected: ContractExpectation, calls: Vec<HostCall>) -> ContractScenario {
    ContractScenario {
        name: "read fixture".to_owned(),
        action: ContractAction::Invoke {
            name: "read".to_owned(),
            params: json!({ "path": "fixture.txt" }),
        },
        expected,
        calls,
    }
}

fn shutdown() -> ContractScenario {
    ContractScenario {
        name: "shutdown".to_owned(),
        action: ContractAction::Shutdown,
        expected: ContractExpectation::Done,
        calls: vec![],
    }
}

#[test]
fn public_contract_initializes_declares_and_dispatches() {
    let scenarios = [
        initialize(vec![Capability::ReadFile]),
        read_fixture(
            ContractExpectation::Returned(json!({ "content": "external content" })),
            vec![HostCall::ReadFile {
                path: "fixture.txt".to_owned(),
                strict: Some(true),
            }],
        ),
        shutdown(),
    ];
    let report = run_contract_scenarios(ExternalPlugin::default(), &scenarios)
        .expect("external Plugin lifecycle and dispatch contract must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 1);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(vec![Capability::ReadFile]),
        ContractScenario {
            name: "missing path".to_owned(),
            action: ContractAction::Invoke {
                name: "read".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        shutdown(),
    ];
    let report = run_contract_scenarios(ExternalPlugin::default(), &scenarios)
        .expect("external Plugin must reject invalid input");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 0);
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let scenarios = [
        initialize(vec![]),
        read_fixture(ContractExpectation::ProtocolCode(-32_000), vec![]),
        shutdown(),
    ];
    let report = run_contract_scenarios(ExternalPlugin::default(), &scenarios)
        .expect("external Plugin must deny an undeclared read capability");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 0);
}
"#;
