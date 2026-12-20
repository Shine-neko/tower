use extension_protocol::{
    ApplyEditsHostCallTextEdit, Capability, Event, HostCall, InitParams, PROTOCOL_VERSION,
    PerFileEditResult, WorkspaceApplyEditsResult,
};
use extension_sdk::InMemoryHostResult;
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use lsp_extension::LspPlugin;
use serde_json::json;

const SOURCE: &str = "pub fn target() {}\n";
const RENAME_SOURCE: &str = "fn old_name() {}\n";
const RENAME_SOURCE_HASH: &str = "406d35e3189e161844967405e4f1acdfca5c07b150d3b3322f256bf69d8d3e69";

fn init_params(configured: bool) -> InitParams {
    InitParams {
        protocol_version: PROTOCOL_VERSION,
        client_info: "lsp-public-contract".to_owned(),
        extension_config: configured.then(|| {
            json!({
                "servers": {},
                "idle_timeout_secs": null,
                "diagnostics_timeout_secs": null
            })
        }),
    }
}

fn declared_tools() -> Vec<String> {
    [
        "diagnostics",
        "definition",
        "references",
        "hover",
        "implementations",
        "type_hierarchy",
        "rename",
        "plan_path_rename",
        "plan_safe_delete",
    ]
    .map(str::to_owned)
    .to_vec()
}

fn initialize(capabilities: Vec<Capability>) -> ContractScenario {
    ContractScenario {
        name: "initialize".to_owned(),
        action: ContractAction::Initialize {
            capabilities,
            files: vec![
                ("Cargo.toml".to_owned(), "[workspace]\n".to_owned()),
                ("src/lib.rs".to_owned(), SOURCE.to_owned()),
            ],
            params: init_params(true),
            tools: declared_tools(),
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }
}

fn configured_fixture() -> serde_json::Value {
    json!({
        "servers": {
            "rust": {
                "command": fixture_lsp_server::binary_path(),
                "extensions": ["rs"],
                "args": ["normal"]
            }
        },
        "idle_timeout_secs": null,
        "diagnostics_timeout_secs": null
    })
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
        ContractScenario {
            name: "initialize configured semantic fixture".to_owned(),
            action: ContractAction::Initialize {
                capabilities: vec![Capability::ReadFile, Capability::Notify],
                files: vec![
                    ("Cargo.toml".to_owned(), "[workspace]\n".to_owned()),
                    ("src/main.rs".to_owned(), SOURCE.to_owned()),
                ],
                params: InitParams {
                    extension_config: Some(configured_fixture()),
                    ..init_params(true)
                },
                tools: declared_tools(),
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "configured definition".to_owned(),
            action: ContractAction::Invoke {
                name: "definition".to_owned(),
                params: json!({"path": "src/main.rs", "line": 0, "character": 7}),
            },
            expected: ContractExpectation::Returned(json!({
                "supported": true,
                "locations": [{
                    "path": "src/main.rs",
                    "line": 0,
                    "character": 3,
                    "endLine": 0,
                    "endCharacter": 11
                }]
            })),
            calls: vec![HostCall::ReadFile {
                path: "src/main.rs".to_owned(),
                strict: Some(true),
            }],
        },
        ContractScenario {
            name: "file change event".to_owned(),
            action: ContractAction::Deliver(Event::FileChanged {
                file_id: 1,
                path: "src/main.rs".to_owned(),
            }),
            expected: ContractExpectation::Done,
            calls: vec![HostCall::ReadFile {
                path: "src/main.rs".to_owned(),
                strict: Some(true),
            }],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(LspPlugin::default(), &scenarios)
        .expect("LSP public lifecycle and semantic dispatch contract must pass");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 2);
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(vec![Capability::Notify]),
        ContractScenario {
            name: "missing definition position".to_owned(),
            action: ContractAction::Invoke {
                name: "definition".to_owned(),
                params: json!({"path": "src/lib.rs"}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "wrong-typed diagnostics path".to_owned(),
            action: ContractAction::Invoke {
                name: "diagnostics".to_owned(),
                params: json!({"path": 17}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown tool".to_owned(),
            action: ContractAction::Invoke {
                name: "unknown_lsp_tool".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(LspPlugin::default(), &scenarios)
        .expect("invalid and unknown LSP calls must retain protocol error codes");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 0);
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let invoke = || ContractScenario {
        name: "configured rename".to_owned(),
        action: ContractAction::Invoke {
            name: "rename".to_owned(),
            params: json!({
                "path": "src/lib.rs",
                "line": 0,
                "character": 3,
                "new_name": "renamed"
            }),
        },
        expected: ContractExpectation::Returned(json!({
            "applied": true,
            "files_changed": 1,
            "spans": [{
                "path": "src/lib.rs",
                "start_byte": 3,
                "end_byte": 11,
                "replacement": "renamed",
                "base_hash": RENAME_SOURCE_HASH
            }],
            "preview": "fn renamed() {}\n",
            "per_file": [{
                "path": "src/lib.rs",
                "applied": true,
                "edits_applied": 1,
                "edits_skipped": 0,
                "new_version": "abc123",
                "preview": "fn renamed() {}\n"
            }]
        })),
        calls: vec![
            HostCall::ReadFile {
                path: "src/lib.rs".to_owned(),
                strict: Some(true),
            },
            HostCall::RequestApplyEdits {
                path: "src/lib.rs".to_owned(),
                expected_version: RENAME_SOURCE_HASH.to_owned(),
                edits: vec![ApplyEditsHostCallTextEdit {
                    start_byte: 3,
                    end_byte: 11,
                    replacement: "renamed".to_owned(),
                }],
                dry_run: false,
            },
        ],
    };
    let apply_result = WorkspaceApplyEditsResult {
        files_changed: 1,
        per_file: vec![PerFileEditResult {
            path: "src/lib.rs".to_owned(),
            applied: true,
            edits_applied: 1,
            edits_skipped: 0,
            new_version: Some("abc123".to_owned()),
            preview: Some("fn renamed() {}\n".to_owned()),
            error: None,
        }],
    };

    let allowed = [
        ContractScenario {
            name: "initialize configured server".to_owned(),
            action: ContractAction::Initialize {
                capabilities: vec![
                    Capability::ReadFile,
                    Capability::RequestApplyEdits,
                    Capability::Notify,
                ],
                files: vec![
                    ("Cargo.toml".to_owned(), "[workspace]\n".to_owned()),
                    ("src/lib.rs".to_owned(), RENAME_SOURCE.to_owned()),
                ],
                params: InitParams {
                    extension_config: Some(configured_fixture()),
                    ..init_params(true)
                },
                tools: declared_tools(),
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "seed apply-edits result".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::RequestApplyEdits(apply_result)),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        invoke(),
        shutdown(),
    ];
    let allowed_report = run_contract_scenarios(LspPlugin::default(), &allowed)
        .expect("declared read capability must permit the LSP HostCall");
    assert_eq!(allowed_report.passed, allowed.len());
    assert_eq!(allowed_report.host_calls, 2);

    let denied = [
        ContractScenario {
            name: "initialize without apply-edits capability".to_owned(),
            action: ContractAction::Initialize {
                capabilities: vec![Capability::ReadFile, Capability::Notify],
                files: vec![
                    ("Cargo.toml".to_owned(), "[workspace]\n".to_owned()),
                    ("src/lib.rs".to_owned(), RENAME_SOURCE.to_owned()),
                ],
                params: InitParams {
                    extension_config: Some(configured_fixture()),
                    ..init_params(true)
                },
                tools: declared_tools(),
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            expected: ContractExpectation::ProtocolCode(-32_000),
            calls: vec![HostCall::ReadFile {
                path: "src/lib.rs".to_owned(),
                strict: Some(true),
            }],
            ..invoke()
        },
        shutdown(),
    ];
    let denied_report = run_contract_scenarios(LspPlugin::default(), &denied)
        .expect("omitted read capability must fail before host access");
    assert_eq!(denied_report.passed, denied.len());
    assert_eq!(denied_report.host_calls, 1);
}
