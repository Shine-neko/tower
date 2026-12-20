use debug_extension::DebugPlugin;
use extension_protocol::{HostCall, InitParams, PROTOCOL_VERSION};
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use serde_json::{Value, json};

fn init_params(extension_config: Option<Value>) -> InitParams {
    InitParams {
        protocol_version: PROTOCOL_VERSION,
        client_info: "debug-public-contract".to_owned(),
        extension_config,
    }
}

fn valid_config() -> Value {
    json!({
        "languages": {
            "rust": {
                "extensions": ["rs"],
                "command": "debug-adapter-fixture",
                "args": [],
                "adapter_type": "fixture",
                "launch": {},
                "default_timeout_secs": 1,
                "idle_ttl_secs": 60
            }
        }
    })
}

fn declared_tools() -> Vec<String> {
    [
        "launch",
        "set_breakpoints",
        "continue",
        "step",
        "pause",
        "threads",
        "stack",
        "variables",
        "evaluate",
        "eval_at",
        "record",
        "replay",
        "reverse_continue",
        "step_back",
        "watchpoint",
        "traces",
        "delete_trace",
        "find_origin",
        "record_and_find_origin",
        "terminate",
        "disconnect",
        "sessions",
    ]
    .map(str::to_owned)
    .to_vec()
}

fn initialize() -> ContractScenario {
    ContractScenario {
        name: "initialize".to_owned(),
        action: ContractAction::Initialize {
            capabilities: vec![],
            files: vec![],
            params: init_params(Some(valid_config())),
            tools: declared_tools(),
        },
        expected: ContractExpectation::Done,
        calls: vec![],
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

fn sessions() -> ContractScenario {
    ContractScenario {
        name: "sessions".to_owned(),
        action: ContractAction::Invoke {
            name: "sessions".to_owned(),
            params: json!({}),
        },
        expected: ContractExpectation::Returned(json!({"sessions": []})),
        calls: vec![HostCall::Log {
            level: "debug".to_owned(),
            msg: "debug tool sessions entered dispatch".to_owned(),
        }],
    }
}

fn malformed_dispatch_scenarios() -> Vec<ContractScenario> {
    declared_tools()
        .into_iter()
        .map(|name| ContractScenario {
            name: format!("malformed {name} parameters"),
            action: ContractAction::Invoke {
                name: name.clone(),
                params: json!("not debug tool parameters"),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![HostCall::Log {
                level: "debug".to_owned(),
                msg: format!("debug tool {name} entered dispatch"),
            }],
        })
        .collect()
}

#[test]
fn public_contract_initializes_declares_and_dispatches() {
    let scenarios = [initialize(), sessions(), shutdown()];
    let report = run_contract_scenarios(DebugPlugin::default(), &scenarios)
        .expect("debug public lifecycle and dispatch contract must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 1);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let mut scenarios = vec![initialize()];
    scenarios.extend(malformed_dispatch_scenarios());
    scenarios.push(ContractScenario {
        name: "unknown tool".to_owned(),
        action: ContractAction::Invoke {
            name: "unknown_debug_tool".to_owned(),
            params: json!({}),
        },
        expected: ContractExpectation::ProtocolCode(-32_601),
        calls: vec![],
    });
    scenarios.push(shutdown());
    let report = run_contract_scenarios(DebugPlugin::default(), &scenarios)
        .expect("every malformed debug request and unknown name must retain protocol error codes");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, declared_tools().len());
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let scenarios = [initialize(), sessions(), shutdown()];
    let report = run_contract_scenarios(DebugPlugin::default(), &scenarios)
        .expect("debug logging must not require a manifest HostCall grant");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 1);
}
