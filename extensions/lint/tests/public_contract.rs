use extension_protocol::{
    ApplyEditsHostCallTextEdit, Capability, Event, HostCall, InitParams, PROTOCOL_VERSION,
    PerFileEditResult, WorkspaceApplyEditsResult,
};
use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, run_contract_scenarios,
};
use extension_sdk::{
    HostCallError, HostOperation, InMemoryHostResult, InMemoryTestHost, PluginError,
};
use lint_extension::LintPlugin;
use serde_json::json;

const SOURCE: &str = "let old = 1;\n";
const SOURCE_HASH: &str = "3627f93f1ec4d9bd62c37689babddaec02c3e192208105123a12d2aafa6b8931";
const RUSTC_CONFIG: &str = r#"
[lint.fixture]
command = "/bin/echo"
args = ['{"reason":"compiler-message","message":{"message":"replace old","level":"warning","spans":[{"file_name":"src/lib.rs","is_primary":true,"line_start":1,"column_start":5,"line_end":1,"column_end":8,"byte_start":4,"byte_end":7,"suggested_replacement":"new","applicability":"MachineApplicable"}]}}']
extensions = ["rs"]
format = "rustc-json"
target = "none"
source = "fixture-lint"
"#;

fn init_params() -> InitParams {
    InitParams {
        protocol_version: PROTOCOL_VERSION,
        client_info: "lint-public-contract".to_owned(),
        extension_config: None,
    }
}

fn initialize(capabilities: Vec<Capability>) -> ContractScenario {
    ContractScenario {
        name: "initialize".to_owned(),
        action: ContractAction::Initialize {
            capabilities,
            files: vec![
                (".tower/config.toml".to_owned(), RUSTC_CONFIG.to_owned()),
                ("src/lib.rs".to_owned(), SOURCE.to_owned()),
            ],
            params: init_params(),
            tools: vec!["check".to_owned(), "fix".to_owned()],
        },
        expected: ContractExpectation::Done,
        calls: vec![HostCall::ReadFile {
            path: ".tower/config.toml".to_owned(),
            strict: Some(true),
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
        initialize(vec![Capability::ReadFile, Capability::RequestApplyEdits]),
        ContractScenario {
            name: "supported check returns diagnostics".to_owned(),
            action: ContractAction::Invoke {
                name: "check".to_owned(),
                params: json!({"path": "src/lib.rs"}),
            },
            expected: ContractExpectation::Returned(json!({
                "supported": true,
                "diagnostics": [{
                    "path": "src/lib.rs",
                    "line": 0,
                    "character": 4,
                    "endLine": 0,
                    "endCharacter": 7,
                    "severity": "warning",
                    "message": "replace old",
                    "source": "fixture-lint"
                }]
            })),
            calls: vec![HostCall::ReadFile {
                path: "src/lib.rs".to_owned(),
                strict: Some(true),
            }],
        },
        ContractScenario {
            name: "seed dry-run edit result".to_owned(),
            action: ContractAction::Seed(InMemoryHostResult::RequestApplyEdits(
                WorkspaceApplyEditsResult {
                    files_changed: 0,
                    per_file: vec![PerFileEditResult {
                        path: "src/lib.rs".to_owned(),
                        applied: true,
                        edits_applied: 1,
                        edits_skipped: 0,
                        new_version: None,
                        preview: Some("let new = 1;\\n".to_owned()),
                        error: None,
                    }],
                },
            )),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "supported dry-run unsafe fix".to_owned(),
            action: ContractAction::Invoke {
                name: "fix".to_owned(),
                params: json!({"path": "src/lib.rs", "dry_run": true, "unsafe": true}),
            },
            expected: ContractExpectation::Returned(json!({
                "files_changed": 0,
                "fixes_applied": 1,
                "fixes_skipped": [],
                "remaining_diagnostics": [],
                "previews": [{
                    "path": "src/lib.rs",
                    "edits": [{"start_byte": 4, "end_byte": 7, "replacement": "new"}],
                    "preview_content": "let new = 1;\\n"
                }]
            })),
            calls: vec![
                HostCall::ReadFile {
                    path: "src/lib.rs".to_owned(),
                    strict: Some(true),
                },
                HostCall::RequestApplyEdits {
                    path: "src/lib.rs".to_owned(),
                    expected_version: SOURCE_HASH.to_owned(),
                    edits: vec![ApplyEditsHostCallTextEdit {
                        start_byte: 4,
                        end_byte: 7,
                        replacement: "new".to_owned(),
                    }],
                    dry_run: true,
                },
            ],
        },
        ContractScenario {
            name: "event delivery".to_owned(),
            action: ContractAction::Deliver(Event::FileChanged {
                file_id: 1,
                path: "src/lib.rs".to_owned(),
            }),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(LintPlugin::default(), &scenarios)
        .expect("lint public lifecycle and representative dispatch must pass");
    assert_eq!(report.passed, scenarios.len());
    assert!(
        report.host_calls >= 2,
        "supported handlers must use host context"
    );
}

#[test]
fn public_contract_rejects_invalid_tool_input() {
    let scenarios = [
        initialize(vec![Capability::ReadFile]),
        ContractScenario {
            name: "non-object check params".to_owned(),
            action: ContractAction::Invoke {
                name: "check".to_owned(),
                params: serde_json::Value::Null,
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "wrong-typed fix path".to_owned(),
            action: ContractAction::Invoke {
                name: "fix".to_owned(),
                params: json!({"path": 17}),
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown tool".to_owned(),
            action: ContractAction::Invoke {
                name: "unknown_lint_tool".to_owned(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        shutdown(),
    ];

    let report = run_contract_scenarios(LintPlugin::default(), &scenarios)
        .expect("invalid and unknown lint calls must retain protocol error codes");
    assert_eq!(report.passed, scenarios.len());
    assert_eq!(report.host_calls, 1);
}

#[test]
fn public_contract_enforces_host_call_capabilities() {
    let mut allowed = InMemoryTestHost::new(
        LintPlugin::default(),
        [
            Capability::ReadFile,
            Capability::ListFiles,
            Capability::RequestApplyEdits,
            Capability::Log,
        ],
        [
            (".tower/config.toml".to_owned(), RUSTC_CONFIG.to_owned()),
            ("src/lib.rs".to_owned(), SOURCE.to_owned()),
        ],
    )
    .expect("lint plugin descriptor must be valid");
    allowed
        .initialize(init_params())
        .expect("lint plugin initialization must succeed");
    allowed.seed_host_result(InMemoryHostResult::ListFiles(vec!["src/lib.rs".to_owned()]));
    allowed.seed_host_result(InMemoryHostResult::RequestApplyEdits(
        WorkspaceApplyEditsResult {
            files_changed: 0,
            per_file: vec![PerFileEditResult {
                path: "src/lib.rs".to_owned(),
                applied: true,
                edits_applied: 1,
                edits_skipped: 0,
                new_version: None,
                preview: Some("let new = 1;\n".to_owned()),
                error: None,
            }],
        },
    ));
    let result = allowed
        .invoke_tool("fix", json!({"dry_run": true}))
        .expect("declared read, list, and edit capabilities must permit a dry-run fix");
    assert_eq!(result["fixes_applied"], 1);
    assert_eq!(result["previews"][0]["preview_content"], "let new = 1;\n");
    let calls = allowed
        .recorded_host_calls()
        .iter()
        .map(|record| &record.call)
        .collect::<Vec<_>>();
    assert!(calls.iter().any(|call| matches!(call, HostCall::ListFiles)));
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, HostCall::ReadFile { path, .. } if path == "src/lib.rs"))
    );
    assert!(calls.iter().any(|call| {
        matches!(
            call,
            HostCall::RequestApplyEdits { expected_version, dry_run, .. }
                if expected_version == SOURCE_HASH && *dry_run
        )
    }));

    allowed.inject_host_failure(HostOperation::ReadFile, HostCallError::Transport);
    let failure = allowed
        .invoke_tool("check", json!({"path": "src/lib.rs"}))
        .expect_err("unexpected read failures must be sanitized");
    assert!(matches!(
        failure,
        PluginError::Protocol { error } if error.code == -32_000
    ));
    assert!(allowed.recorded_host_calls().iter().any(
        |record| matches!(&record.call, HostCall::Log { level, msg } if level == "warn" && !msg.is_empty())
    ));

    let denied = [
        ContractScenario {
            name: "initialize without capabilities".to_owned(),
            action: ContractAction::Initialize {
                capabilities: vec![],
                files: vec![],
                params: init_params(),
                tools: vec!["check".to_owned(), "fix".to_owned()],
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "read without capability".to_owned(),
            action: ContractAction::Invoke {
                name: "check".to_owned(),
                params: json!({"path": "src/lib.rs"}),
            },
            expected: ContractExpectation::ProtocolCode(-32_000),
            calls: vec![],
        },
        shutdown(),
    ];
    let report = run_contract_scenarios(LintPlugin::default(), &denied)
        .expect("missing lint capabilities must fail before adapter access");
    assert_eq!(report.passed, denied.len());
    assert_eq!(report.host_calls, 0);
}
