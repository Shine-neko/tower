use ast_extension::AstPlugin;
use extension_protocol::{Capability, HostCall, InitParams};
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use extension_sdk::{HostCallError, HostOperation, InMemoryTestHost};
use serde_json::json;

const SOURCE: &str = "pub fn target() {}\n";

fn init_params() -> InitParams {
    InitParams {
        protocol_version: 1,
        client_info: "ast-public-contract".to_owned(),
        extension_config: None,
    }
}

fn declared_tools() -> Vec<String> {
    [
        "_tower_catch_up_fence",
        "get_outline",
        "find_symbols",
        "search_symbols",
        "reindex",
        "read_symbol",
        "replace_symbol_body",
        "insert_before_symbol",
        "insert_after_symbol",
        "delete_symbol",
        "plan_safe_delete_declaration",
    ]
    .map(str::to_owned)
    .to_vec()
}

fn initialize(capabilities: Vec<Capability>) -> ContractScenario {
    ContractScenario {
        name: "initialize".to_owned(),
        action: ContractAction::Initialize {
            capabilities,
            files: vec![("src/lib.rs".to_owned(), SOURCE.to_owned())],
            params: init_params(),
            tools: declared_tools(),
        },
        expected: ContractExpectation::Done,
        calls: vec![HostCall::IndexGet {
            key: "symbols".to_owned(),
        }],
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
        initialize(vec![Capability::IndexGet, Capability::ReadFile]),
        ContractScenario {
            name: "read symbol".to_owned(),
            action: ContractAction::Invoke {
                name: "read_symbol".to_owned(),
                params: json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function"
                }),
            },
            expected: ContractExpectation::Returned(json!({
                "matches": [{
                    "kind": "function",
                    "name": "target",
                    "start_byte": 0,
                    "end_byte": 18,
                    "start_row": 0,
                    "end_row": 0,
                    "content": "pub fn target() {}"
                }]
            })),
            calls: vec![HostCall::ReadFile {
                path: "src/lib.rs".to_owned(),
                strict: Some(true),
            }],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(AstPlugin::default(), &scenarios)
        .expect("AST public lifecycle and dispatch contract must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 2);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(vec![Capability::IndexGet]),
        ContractScenario {
            name: "missing required path".to_owned(),
            action: ContractAction::Invoke {
                name: "get_outline".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "wrong-typed required path".to_owned(),
            action: ContractAction::Invoke {
                name: "get_outline".to_owned(),
                params: json!({"path": 17}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown tool".to_owned(),
            action: ContractAction::Invoke {
                name: "unknown_ast_tool".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(AstPlugin::default(), &scenarios)
        .expect("invalid and unknown AST calls must retain protocol error codes");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 1);
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let read_symbol = || ContractScenario {
        name: "read symbol".to_owned(),
        action: ContractAction::Invoke {
            name: "read_symbol".to_owned(),
            params: json!({
                "path": "src/lib.rs",
                "symbol_name": "target",
                "kind": "function"
            }),
        },
        expected: ContractExpectation::Returned(json!({
            "matches": [{
                "kind": "function",
                "name": "target",
                "start_byte": 0,
                "end_byte": 18,
                "start_row": 0,
                "end_row": 0,
                "content": "pub fn target() {}"
            }]
        })),
        calls: vec![HostCall::ReadFile {
            path: "src/lib.rs".to_owned(),
            strict: Some(true),
        }],
    };
    let allowed = [
        initialize(vec![Capability::IndexGet, Capability::ReadFile]),
        read_symbol(),
        shutdown(),
    ];
    let allowed_report = run_contract_scenarios(AstPlugin::default(), &allowed)
        .expect("declared read capability must permit the AST HostCall");
    assert_eq!(allowed_report.passed, allowed.len());

    // The shared runner proves the public ReadFile call and rejection path above.
    // Exercise the remaining declared HostCall families through the same public Plugin
    // entry point, so a GREEN implementation cannot silently bypass its host authority.
    let mut all_capabilities = InMemoryTestHost::new(
        AstPlugin::default(),
        [
            Capability::ReadFile,
            Capability::ListFiles,
            Capability::IndexGet,
            Capability::IndexPut,
            Capability::RequestApplyEdits,
            Capability::Log,
        ],
        [("src/lib.rs".to_owned(), SOURCE.to_owned())],
    )
    .expect("AST plugin descriptor must remain valid");
    all_capabilities
        .initialize(init_params())
        .expect("initialization must use the declared index capability");
    all_capabilities
        .invoke_tool("reindex", json!({}))
        .expect("reindex must use the declared list/read/index capabilities");
    all_capabilities
        .invoke_tool(
            "insert_before_symbol",
            json!({
                "path": "src/lib.rs",
                "symbol_name": "target",
                "kind": "function",
                "replacement": "// inserted\\n"
            }),
        )
        .expect("anchored edits must use the declared apply-edits capability");
    all_capabilities.inject_host_failure(HostOperation::ReadFile, HostCallError::Rejected);
    let safe_delete_failure = all_capabilities
        .invoke_tool(
            "plan_safe_delete_declaration",
            json!({
                "path": "src/lib.rs",
                "symbol_name": "target",
                "kind": "function"
            }),
        )
        .expect_err("safe-delete read failures must be surfaced as sanitized protocol errors");
    assert!(
        matches!(safe_delete_failure, extension_sdk::PluginError::Protocol { error } if error.code == -32_000)
    );
    let calls = all_capabilities
        .recorded_host_calls()
        .iter()
        .map(|record| &record.call)
        .collect::<Vec<_>>();
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, HostCall::ReadFile { .. }))
    );
    assert!(calls.iter().any(|call| matches!(call, HostCall::ListFiles)));
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, HostCall::IndexGet { .. }))
    );
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, HostCall::IndexPut { .. }))
    );
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, HostCall::RequestApplyEdits { .. }))
    );
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, HostCall::Log { .. }))
    );

    let denied = [
        initialize(vec![Capability::IndexGet]),
        ContractScenario {
            name: "read without capability".to_owned(),
            action: ContractAction::Invoke {
                name: "read_symbol".to_owned(),
                params: json!({
                    "path": "src/lib.rs",
                    "symbol_name": "target",
                    "kind": "function"
                }),
            },
            expected: ContractExpectation::ProtocolCode(-32_000),
            calls: vec![],
        },
        shutdown(),
    ];
    let denied_report = run_contract_scenarios(AstPlugin::default(), &denied)
        .expect("omitted read capability must produce the sanitized server error");
    assert_eq!(denied_report.passed, denied.len());
    assert_eq!(denied_report.host_calls, 1);

    let mut denied_list = InMemoryTestHost::new(
        AstPlugin::default(),
        [Capability::IndexGet],
        [("src/lib.rs".to_owned(), SOURCE.to_owned())],
    )
    .expect("AST plugin descriptor must remain valid");
    denied_list
        .initialize(init_params())
        .expect("initialization needs only IndexGet");
    let calls_before = denied_list.recorded_host_calls().len();
    let error = denied_list
        .invoke_tool("reindex", json!({}))
        .expect_err("undeclared list-files capability must be rejected");
    assert!(
        matches!(error, extension_sdk::PluginError::Protocol { error } if error.code == -32_000)
    );
    assert_eq!(
        denied_list.recorded_host_calls().len(),
        calls_before,
        "a denied undeclared capability must not produce a HostCall"
    );
}
