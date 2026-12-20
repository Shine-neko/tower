use extension_protocol::{Capability, Event, HostCall, InitParams, PROTOCOL_VERSION};
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use extension_sdk::{
    HostCallError, HostOperation, InMemoryHostResult, InMemoryTestHost, PluginError,
};
use fmt_extension::FormatterPlugin;
use serde_json::json;

fn init_params() -> InitParams {
    InitParams {
        protocol_version: PROTOCOL_VERSION,
        client_info: "fmt-public-contract".to_owned(),
        extension_config: None,
    }
}

fn initialize(capabilities: Vec<Capability>) -> ContractScenario {
    ContractScenario {
        name: "initialize".to_owned(),
        action: ContractAction::Initialize {
            capabilities,
            files: vec![],
            params: init_params(),
            tools: vec!["format".to_owned()],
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

#[test]
fn public_contract_initializes_declares_and_dispatches() {
    let scenarios = [
        initialize(vec![Capability::ListFiles, Capability::RequestFormat]),
        ContractScenario {
            name: "seed single-file result".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::RequestFormat("accepted".to_owned())),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "single-file format".to_owned(),
            action: ContractAction::Invoke {
                name: "format".to_owned(),
                params: json!({"path": "src/main.rs"}),
            },
            expected: ContractExpectation::Returned(
                json!({"requested": 1_u64, "accepted": 1_u64, "dropped": 0_u64}),
            ),
            calls: vec![HostCall::RequestFormat {
                path: "src/main.rs".to_owned(),
            }],
        },
        ContractScenario {
            name: "seed workspace paths".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::ListFiles(vec![
                "src/lib.rs".to_owned(),
                "README.md".to_owned(),
            ])),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "seed accepted workspace result".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::RequestFormat("accepted".to_owned())),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "seed dropped workspace result".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::RequestFormat("dropped".to_owned())),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "workspace format".to_owned(),
            action: ContractAction::Invoke {
                name: "format".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::Returned(
                json!({"requested": 2_u64, "accepted": 1_u64, "dropped": 1_u64}),
            ),
            calls: vec![
                HostCall::ListFiles,
                HostCall::RequestFormat {
                    path: "src/lib.rs".to_owned(),
                },
                HostCall::RequestFormat {
                    path: "README.md".to_owned(),
                },
            ],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(FormatterPlugin, &scenarios)
        .expect("formatter public lifecycle and both dispatch modes must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 4);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(vec![Capability::ListFiles, Capability::RequestFormat]),
        ContractScenario {
            name: "missing argument object".to_owned(),
            action: ContractAction::Invoke {
                name: "format".to_owned(),
                params: serde_json::Value::Null,
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "wrong-typed path".to_owned(),
            action: ContractAction::Invoke {
                name: "format".to_owned(),
                params: json!({"path": 17}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown argument".to_owned(),
            action: ContractAction::Invoke {
                name: "format".to_owned(),
                params: json!({"unexpected": true}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown tool".to_owned(),
            action: ContractAction::Invoke {
                name: "unknown_formatter_tool".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(FormatterPlugin, &scenarios)
        .expect("invalid and unknown formatter calls must retain protocol error codes");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 0);

    let mut host = InMemoryTestHost::new(FormatterPlugin, [Capability::RequestFormat], [])
        .expect("formatter descriptor must remain valid");
    host.initialize(init_params())
        .expect("formatter initialization must succeed");
    let error = host
        .invoke_tool(
            "format",
            json!({"path": "dependency://library/%2E%2E/a.rs"}),
        )
        .expect_err("encoded traversal must be rejected as a malformed dependency locator");
    assert!(matches!(
        error,
        PluginError::Protocol { error }
            if error.code == -32_602
                && error.message == "invalid dependency locator"
                && error.data == Some(json!({"kind": "validation_data_sentinel"}))
    ));
    assert!(host.recorded_host_calls().is_empty());
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let allowed = [
        initialize(vec![
            Capability::ListFiles,
            Capability::RequestFormat,
            Capability::Log,
        ]),
        ContractScenario {
            name: "seed workspace paths".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::ListFiles(vec![
                "src/lib.rs".to_owned(),
            ])),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "seed format result".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::RequestFormat("accepted".to_owned())),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "allowed workspace formatting".to_owned(),
            action: ContractAction::Invoke {
                name: "format".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::Returned(
                json!({"requested": 1_u64, "accepted": 1_u64, "dropped": 0_u64}),
            ),
            calls: vec![
                HostCall::ListFiles,
                HostCall::RequestFormat {
                    path: "src/lib.rs".to_owned(),
                },
            ],
        },
        shutdown(),
    ];
    let report = run_contract_scenarios(FormatterPlugin, &allowed)
        .expect("declared formatter capabilities must allow list and format calls");
    assert_eq!(report.passed, allowed.len());
    assert_eq!(report.host_calls, 2);

    let mut logging_host = InMemoryTestHost::new(
        FormatterPlugin,
        [Capability::RequestFormat, Capability::Log],
        [],
    )
    .expect("formatter descriptor must remain valid");
    logging_host
        .initialize(init_params())
        .expect("formatter initialization must succeed");
    logging_host.inject_host_failure(HostOperation::RequestFormat, HostCallError::Transport);
    logging_host
        .deliver_event(Event::FileChanged {
            file_id: 9,
            path: "src/lib.rs".to_owned(),
        })
        .expect("best-effort event failures must remain acknowledged");
    assert!(logging_host.recorded_host_calls().iter().any(
        |record| matches!(&record.call, HostCall::Log { level, msg } if level == "warn" && !msg.is_empty())
    ));

    for params in [json!({"path": "src/lib.rs"}), json!({})] {
        let scenarios = [
            initialize(vec![]),
            ContractScenario {
                name: "denied formatter operation".to_owned(),
                action: ContractAction::Invoke {
                    name: "format".to_owned(),
                    params,
                },
                expected: ContractExpectation::ProtocolCode(-32_000),
                calls: vec![],
            },
            shutdown(),
        ];
        let denied = run_contract_scenarios(FormatterPlugin, &scenarios)
            .expect("undeclared formatter capabilities must fail before adapter access");
        assert_eq!(denied.passed, scenarios.len());
        assert_eq!(denied.host_calls, 0);
    }

    let error = logging_host
        .invoke_tool("format", json!({"path": ""}))
        .expect_err("invalid paths must be rejected before requesting formatting");
    assert!(matches!(
        error,
        PluginError::Protocol { error } if error.code == -32_602
    ));
}
