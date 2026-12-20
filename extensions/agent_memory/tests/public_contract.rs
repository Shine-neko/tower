use agent_memory_extension::AgentMemoryPlugin;
use extension_protocol::{
    AgentMemoryCondition, AgentMemoryGetRequest, AgentMemoryMutation, AgentMemoryScanRequest,
    AgentMemoryTransactionRequest, Capability, Event, HostCall, InitParams, PROTOCOL_VERSION,
};
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use extension_sdk::{InMemoryTestHost, PluginError};
use serde_json::json;

fn init_params() -> InitParams {
    InitParams {
        protocol_version: PROTOCOL_VERSION,
        client_info: "agent-memory-public-contract".to_owned(),
        extension_config: Some(json!({
            "project_key":"host-derived-project",
            "persistence_mode":"durable",
            "durable_data_unavailable":false,
            "limits":{
                "max_title_bytes":1024,"max_body_bytes":65536,
                "max_metadata_items":100,"max_metadata_string_bytes":1024,
                "max_batch_items":100,"default_results":20,"max_results":100,
                "default_response_bytes":32768,"max_response_bytes":131072,
                "max_query_bytes":4096
            },
            "privacy":{"rules":[]},
            "provider":null
        })),
    }
}

fn declared_tools() -> Vec<String> {
    [
        "memory_remember",
        "memory_update",
        "memory_forget",
        "memory_search",
        "memory_timeline",
        "memory_get",
        "memory_context_for_task",
    ]
    .map(str::to_owned)
    .to_vec()
}

fn initialization_calls() -> Vec<HostCall> {
    vec![
        HostCall::AgentMemoryStorageGet {
            request: AgentMemoryGetRequest {
                key: b"meta/schema".to_vec(),
            },
        },
        HostCall::AgentMemoryStorageScan {
            request: AgentMemoryScanRequest {
                prefix: Vec::new(),
                cursor: None,
                limit: 100,
            },
        },
        HostCall::AgentMemoryStorageTransact {
            request: AgentMemoryTransactionRequest {
                conditions: vec![AgentMemoryCondition::KeyAbsent {
                    key: b"meta/schema".to_vec(),
                }],
                mutations: vec![AgentMemoryMutation::Put {
                    key: b"meta/schema".to_vec(),
                    value: br#"{"version":1}"#.to_vec(),
                }],
            },
        },
    ]
}

fn initialize() -> ContractScenario {
    ContractScenario {
        name: "initialize agent memory plugin".to_owned(),
        action: ContractAction::Initialize {
            capabilities: vec![Capability::AgentMemoryStorage],
            files: vec![],
            params: init_params(),
            tools: declared_tools(),
        },
        expected: ContractExpectation::Done,
        calls: initialization_calls(),
    }
}

fn shutdown() -> ContractScenario {
    ContractScenario {
        name: "shutdown agent memory plugin".to_owned(),
        action: ContractAction::Shutdown,
        expected: ContractExpectation::Done,
        calls: vec![],
    }
}

#[test]
fn public_contract_initializes_declares_and_dispatches() {
    let scenarios = [
        initialize(),
        ContractScenario {
            name: "retrieve a missing memory".to_owned(),
            action: ContractAction::Invoke {
                name: "memory_get".to_owned(),
                params: json!({"ids":["id-1"]}),
            },
            expected: ContractExpectation::Returned(json!({
                "code":"ok",
                "items":[{"id":"id-1","code":"not_found"}],
                "persistence_mode":"durable",
                "durable_data_unavailable":false
            })),
            calls: vec![
                HostCall::AgentMemoryStorageGet {
                    request: AgentMemoryGetRequest {
                        key: b"meta/schema".to_vec(),
                    },
                },
                HostCall::AgentMemoryStorageGet {
                    request: AgentMemoryGetRequest {
                        key: b"record/aWQtMQ".to_vec(),
                    },
                },
            ],
        },
        ContractScenario {
            name: "unrelated workspace event".to_owned(),
            action: ContractAction::Deliver(Event::FileChanged {
                file_id: 7,
                path: "src/lib.rs".to_owned(),
            }),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(AgentMemoryPlugin, &scenarios)
        .expect("agent-memory public lifecycle and operation dispatch must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 5);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(),
        ContractScenario {
            name: "missing required ids".to_owned(),
            action: ContractAction::Invoke {
                name: "memory_get".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown memory tool".to_owned(),
            action: ContractAction::Invoke {
                name: "unknown_memory_tool".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(AgentMemoryPlugin, &scenarios)
        .expect("invalid and unknown agent-memory input codes must remain stable");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 3);
}

#[test]
fn public_contract_uses_host_derived_storage_namespace() {
    let scenarios = [
        initialize(),
        ContractScenario {
            name: "caller supplied namespace".to_owned(),
            action: ContractAction::Invoke {
                name: "memory_get".to_owned(),
                params: json!({"ids":["id-1"],"namespace":"caller-controlled"}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(AgentMemoryPlugin, &scenarios)
        .expect("caller namespaces must be rejected before storage access");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 3);
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let mut allowed =
        InMemoryTestHost::new(AgentMemoryPlugin, [Capability::AgentMemoryStorage], [])
            .expect("agent-memory plugin descriptor must be valid");
    allowed
        .initialize(init_params())
        .expect("declared agent-memory storage capability must permit initialization");
    assert_eq!(
        allowed
            .recorded_host_calls()
            .iter()
            .map(|record| record.call.clone())
            .collect::<Vec<_>>(),
        initialization_calls()
    );

    let mut denied = InMemoryTestHost::new(AgentMemoryPlugin, [], [])
        .expect("agent-memory plugin descriptor must be valid");
    let error = denied
        .initialize(init_params())
        .expect_err("storage must be denied before adapter access");
    assert!(matches!(
        error,
        PluginError::Protocol { error } if error.code == -32_000
    ));
    assert!(denied.recorded_host_calls().is_empty());
}
