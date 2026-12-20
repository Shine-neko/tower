use extension_protocol::{Capability, Event, HostCall, InitParams, PROTOCOL_VERSION};
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use semantic_context_extension::SemanticContextPlugin;
use serde_json::{Value, json};

fn disabled_config() -> Value {
    json!({
        "enabled": false,
        "embedding": {
            "provider": "openai_compatible",
            "base_url": "http://127.0.0.1:11434/v1",
            "model": "nomic-embed-text",
            "timeout_ms": 30_000,
            "batch_size": 32,
            "allow_remote": false
        },
        "timeouts": {"search_ms": 30_000},
        "chunking": {
            "target_bytes": 4096,
            "overlap_bytes": 512,
            "max_file_bytes": 2_097_152
        },
        "store": {
            "backend": "sqlite_memory",
            "path": ":memory:"
        }
    })
}

fn enabled_config() -> Value {
    let mut config = disabled_config();
    config["enabled"] = json!(true);
    config
}

fn init_params(config: Value) -> InitParams {
    InitParams {
        protocol_version: PROTOCOL_VERSION,
        client_info: "semantic-public-contract".to_owned(),
        extension_config: Some(config),
    }
}

fn declared_tools() -> Vec<String> {
    [
        "semantic_reindex",
        "semantic_search",
        "semantic_related_files",
        "semantic_context_for_task",
        "_tower_catch_up_fence",
    ]
    .map(str::to_owned)
    .to_vec()
}

fn initialize_with_config(capabilities: Vec<Capability>, config: Value) -> ContractScenario {
    ContractScenario {
        name: "initialize semantic plugin".to_owned(),
        action: ContractAction::Initialize {
            capabilities,
            files: vec![("src/lib.rs".to_owned(), String::new())],
            params: init_params(config),
            tools: declared_tools(),
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }
}

fn initialize(capabilities: Vec<Capability>) -> ContractScenario {
    initialize_with_config(capabilities, disabled_config())
}

fn shutdown() -> ContractScenario {
    ContractScenario {
        name: "shutdown semantic plugin".to_owned(),
        action: ContractAction::Shutdown,
        expected: ContractExpectation::Done,
        calls: vec![],
    }
}

#[test]
fn public_contract_initializes_declares_and_dispatches() {
    let scenarios = [
        initialize(vec![
            Capability::ReadFile,
            Capability::ListFiles,
            Capability::IndexGet,
            Capability::Log,
        ]),
        ContractScenario {
            name: "bounded context query".to_owned(),
            action: ContractAction::Invoke {
                name: "semantic_context_for_task".to_owned(),
                params: json!({
                    "task": "explain target",
                    "token_budget": 256,
                    "limit": 5
                }),
            },
            expected: ContractExpectation::Returned(
                json!({"status": "unsupported", "reason": "provider_not_configured"}),
            ),
            calls: vec![],
        },
        ContractScenario {
            name: "file event".to_owned(),
            action: ContractAction::Deliver(Event::FileChanged {
                file_id: 1,
                path: "src/lib.rs".to_owned(),
            }),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(SemanticContextPlugin::default(), &scenarios)
        .expect("semantic public lifecycle and context dispatch must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 0);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(vec![]),
        ContractScenario {
            name: "missing context token budget".to_owned(),
            action: ContractAction::Invoke {
                name: "semantic_context_for_task".to_owned(),
                params: json!({"task": "explain target", "limit": 5}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown semantic tool".to_owned(),
            action: ContractAction::Invoke {
                name: "unknown_semantic_tool".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(SemanticContextPlugin::default(), &scenarios)
        .expect("semantic invalid and unknown input codes must remain stable");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 0);
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let denied = [
        initialize_with_config(
            vec![Capability::ListFiles, Capability::IndexGet, Capability::Log],
            enabled_config(),
        ),
        ContractScenario {
            name: "read without capability".to_owned(),
            action: ContractAction::Deliver(Event::FileIndexed {
                file_id: 1,
                path: "src/lib.rs".to_owned(),
            }),
            expected: ContractExpectation::ProtocolCode(-32_000),
            calls: vec![],
        },
        shutdown(),
    ];
    let denied_report = run_contract_scenarios(SemanticContextPlugin::default(), &denied)
        .expect("missing read capability must fail before adapter access");
    assert_eq!(denied_report.passed, denied.len());
    assert_eq!(denied_report.host_calls, 0);

    let allowed = [
        initialize_with_config(
            vec![
                Capability::ReadFile,
                Capability::ListFiles,
                Capability::IndexGet,
                Capability::Log,
            ],
            enabled_config(),
        ),
        ContractScenario {
            name: "read with declared capability".to_owned(),
            action: ContractAction::Deliver(Event::FileIndexed {
                file_id: 1,
                path: "src/lib.rs".to_owned(),
            }),
            expected: ContractExpectation::Done,
            calls: vec![HostCall::ReadFile {
                path: "src/lib.rs".to_owned(),
                strict: Some(true),
            }],
        },
        shutdown(),
    ];
    let allowed_report = run_contract_scenarios(SemanticContextPlugin::default(), &allowed)
        .expect("declared read capability must permit the semantic workspace adapter");
    assert_eq!(allowed_report.passed, allowed.len());
    assert_eq!(allowed_report.host_calls, 1);
}
