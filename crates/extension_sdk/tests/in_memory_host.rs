use std::cell::RefCell;
use std::rc::Rc;

use extension_sdk::{
    Capability, Event, HostCallError, HostContext, InMemoryTestHost, PerFileEditResult, Plugin,
    PluginError, Value, WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult, WorkspaceEditSpan,
    WorkspaceReadFailure, WorkspaceReadResult,
};
use serde_json::json;

const MANIFEST: &str = r#"
name = "in_memory_scenario"
version = "0.1.0"
command = ["in_memory_scenario_extension"]

[[tools]]
name = "inspect_and_propose"
description = "Read files and optionally propose edits"
schema_json = '{"type":"object"}'

[events]
subscribe = ["event/fileChanged"]
"#;

#[derive(Clone, Debug, Default, PartialEq)]
struct Observed {
    tool: Option<(String, Value)>,
    event: Option<Event>,
    reads: Vec<WorkspaceReadResult>,
    edit_result: Option<WorkspaceApplyEditsResult>,
}

struct ScenarioPlugin {
    observed: Rc<RefCell<Observed>>,
}

impl ScenarioPlugin {
    fn new(observed: Rc<RefCell<Observed>>) -> Self {
        Self { observed }
    }

    fn read_and_maybe_edit(
        &mut self,
        params: &Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        let paths = params["paths"]
            .as_array()
            .expect("scenario paths must be an array");
        let mut reads = Vec::new();
        for path in paths {
            reads.push(host.read_file(path.as_str().expect("scenario path must be a string"))?);
        }
        self.observed.borrow_mut().reads = reads.clone();

        let edit_result = if params["propose"].as_bool().unwrap_or(false)
            && reads
                .iter()
                .all(|read| matches!(read, WorkspaceReadResult::Ok { .. }))
        {
            let result = host.request_apply_edits(edit_request())?;
            self.observed.borrow_mut().edit_result = Some(result.clone());
            Some(result)
        } else {
            None
        };

        Ok(json!({
            "reads": reads,
            "edit_result": edit_result,
            "hook_private": params["hook_private"],
        }))
    }
}

impl Plugin for ScenarioPlugin {
    fn manifest_toml(&self) -> &'static str {
        MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["inspect_and_propose"]
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        self.observed.borrow_mut().tool = Some((name.to_owned(), params.clone()));
        self.read_and_maybe_edit(&params, host)
    }

    fn deliver_event(
        &mut self,
        event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        let path = match &event {
            Event::FileIndexed { path, .. }
            | Event::FileChanged { path, .. }
            | Event::FileDeleted { path } => path.clone(),
        };
        self.observed.borrow_mut().event = Some(event);
        self.read_and_maybe_edit(
            &json!({
                "paths": [path],
                "propose": true,
                "hook_private": "hook-event-private-sentinel",
            }),
            host,
        )?;
        Ok(())
    }
}

fn edit_request() -> WorkspaceApplyEditsRequest {
    WorkspaceApplyEditsRequest {
        edits: vec![
            WorkspaceEditSpan {
                path: "src/alpha.rs".to_owned(),
                start_byte: 1,
                end_byte: 3,
                replacement: "replacement-private-sentinel-a".to_owned(),
                base_hash: Some(
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                ),
            },
            WorkspaceEditSpan {
                path: "src/beta.rs".to_owned(),
                start_byte: 0,
                end_byte: 0,
                replacement: "replacement-private-sentinel-b".to_owned(),
                base_hash: None,
            },
            WorkspaceEditSpan {
                path: "src/alpha.rs".to_owned(),
                start_byte: 4,
                end_byte: 5,
                replacement: String::new(),
                base_hash: Some(
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                ),
            },
        ],
        dry_run: Some(true),
    }
}

fn expected_edit_result() -> WorkspaceApplyEditsResult {
    WorkspaceApplyEditsResult {
        files_changed: 0,
        per_file: vec![
            PerFileEditResult {
                path: "src/alpha.rs".to_owned(),
                applied: false,
                edits_applied: 0,
                edits_skipped: 2,
                new_version: None,
                preview: None,
                error: None,
            },
            PerFileEditResult {
                path: "src/beta.rs".to_owned(),
                applied: false,
                edits_applied: 0,
                edits_skipped: 1,
                new_version: None,
                preview: None,
                error: None,
            },
        ],
    }
}

fn seed_files() -> Vec<(String, String)> {
    vec![
        (
            "src/alpha.rs".to_owned(),
            "alpha-seed-private-sentinel".to_owned(),
        ),
        (
            "src/beta.rs".to_owned(),
            "beta-seed-private-sentinel".to_owned(),
        ),
    ]
}

#[derive(Clone, Debug, PartialEq)]
struct ToolSnapshot {
    returned: Value,
    requested_paths: Vec<String>,
    edits: Vec<WorkspaceApplyEditsRequest>,
    observed: Observed,
    unchanged_reads: Vec<WorkspaceReadResult>,
    read_only_edits: Vec<WorkspaceApplyEditsRequest>,
}

fn primary_tool_snapshot() -> ToolSnapshot {
    let observed = Rc::new(RefCell::new(Observed::default()));
    let params = json!({
        "paths": ["src/alpha.rs", "src/beta.rs"],
        "propose": true,
        "hook_private": "hook-argument-private-sentinel",
    });
    let mut host = InMemoryTestHost::new(
        ScenarioPlugin::new(Rc::clone(&observed)),
        [Capability::ReadFile, Capability::RequestApplyEdits],
        seed_files(),
    )
    .expect("valid scenario host");
    let returned = host
        .invoke_tool("inspect_and_propose", params.clone())
        .expect("scenario invocation succeeds");

    assert_eq!(
        returned,
        json!({
            "reads": [
                {"status": "ok", "content": "alpha-seed-private-sentinel"},
                {"status": "ok", "content": "beta-seed-private-sentinel"},
            ],
            "edit_result": expected_edit_result(),
            "hook_private": "hook-argument-private-sentinel",
        })
    );
    assert_eq!(
        observed.borrow().tool.as_ref(),
        Some(&("inspect_and_propose".to_owned(), params))
    );
    assert_eq!(observed.borrow().edit_result, Some(expected_edit_result()));
    assert_eq!(host.requested_paths(), ["src/alpha.rs", "src/beta.rs"]);
    assert_eq!(host.recorded_edits(), [edit_request()]);
    let primary_observed = observed.borrow().clone();

    let read_only_params = json!({
        "paths": ["src/alpha.rs", "src/beta.rs"],
        "propose": false,
        "hook_private": "read-only-private-sentinel",
    });
    let read_only_result = host
        .invoke_tool("inspect_and_propose", read_only_params.clone())
        .expect("read-only invocation succeeds");
    let unchanged_reads: Vec<WorkspaceReadResult> =
        serde_json::from_value(read_only_result["reads"].clone()).expect("typed read results");
    assert_eq!(
        unchanged_reads,
        vec![
            WorkspaceReadResult::Ok {
                content: "alpha-seed-private-sentinel".to_owned(),
            },
            WorkspaceReadResult::Ok {
                content: "beta-seed-private-sentinel".to_owned(),
            },
        ]
    );
    assert_eq!(host.recorded_edits(), [edit_request()]);

    let mut read_back = InMemoryTestHost::new(
        ScenarioPlugin::new(Rc::new(RefCell::new(Observed::default()))),
        [Capability::ReadFile],
        seed_files(),
    )
    .expect("valid read-only host");
    read_back
        .invoke_tool("inspect_and_propose", read_only_params)
        .expect("fresh read-only invocation succeeds");
    assert!(read_back.recorded_edits().is_empty());

    ToolSnapshot {
        returned,
        requested_paths: host.requested_paths().to_vec(),
        edits: host.recorded_edits().to_vec(),
        observed: primary_observed,
        unchanged_reads,
        read_only_edits: read_back.recorded_edits().to_vec(),
    }
}

#[test]
fn invoked_tool_reads_seeded_files_and_records_proposed_edit() {
    let expected = primary_tool_snapshot();
    let mut runs = 1;
    for _ in 1..100 {
        assert_eq!(primary_tool_snapshot(), expected);
        runs += 1;
    }
    assert_eq!(runs, 100);
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ErrorOutcome {
    Denied(Capability),
    Missing(WorkspaceReadFailure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ErrorSnapshot {
    outcome: ErrorOutcome,
    requested_paths: Vec<String>,
    edit_log: Vec<WorkspaceApplyEditsRequest>,
    observed_tool: (String, Value),
}

fn error_case(
    grants: impl IntoIterator<Item = Capability>,
    files: Vec<(String, String)>,
    paths: &[&str],
    expected: ErrorOutcome,
) -> ErrorSnapshot {
    let observed = Rc::new(RefCell::new(Observed::default()));
    let mut host = InMemoryTestHost::new(ScenarioPlugin::new(Rc::clone(&observed)), grants, files)
        .expect("valid scenario host");
    let propose = expected == ErrorOutcome::Denied(Capability::RequestApplyEdits);
    let mut params = json!({"paths": paths, "propose": propose});
    if propose {
        params["hook_private"] = json!("denied-edit-private-sentinel");
    }
    let tool = "inspect_and_propose";
    let outcome = match host.invoke_tool(tool, params.clone()) {
        Err(error) => {
            assert_eq!(error.to_string(), "Host call failed");
            match error {
                PluginError::HostCall {
                    source: HostCallError::CapabilityDenied { capability },
                } => ErrorOutcome::Denied(capability),
                _ => panic!("expected typed capability denial"),
            }
        }
        Ok(result) => {
            let read: WorkspaceReadResult =
                serde_json::from_value(result["reads"][0].clone()).expect("typed missing result");
            match read {
                WorkspaceReadResult::Error { kind } => ErrorOutcome::Missing(kind),
                WorkspaceReadResult::Ok { .. } => panic!("expected typed missing result"),
            }
        }
    };
    assert_eq!(outcome, expected);
    assert_eq!(host.requested_paths(), paths);
    assert!(host.recorded_edits().is_empty());
    let observed_tool = observed.borrow_mut().tool.take().expect("tool was invoked");
    assert_eq!(observed_tool, (tool.to_owned(), params));

    ErrorSnapshot {
        outcome,
        requested_paths: host.requested_paths().to_vec(),
        edit_log: host.recorded_edits().to_vec(),
        observed_tool,
    }
}

fn error_snapshot() -> [ErrorSnapshot; 4] {
    let private_path = "src/seeded-private-path.rs";
    [
        error_case(
            [],
            vec![(private_path.to_owned(), "seed-private-sentinel".to_owned())],
            &[private_path],
            ErrorOutcome::Denied(Capability::ReadFile),
        ),
        error_case(
            [],
            vec![],
            &[private_path],
            ErrorOutcome::Denied(Capability::ReadFile),
        ),
        error_case(
            [Capability::ReadFile],
            vec![],
            &["src/missing-private-path.rs"],
            ErrorOutcome::Missing(WorkspaceReadFailure::NotFound),
        ),
        error_case(
            [Capability::ReadFile],
            seed_files(),
            &["src/alpha.rs", "src/beta.rs"],
            ErrorOutcome::Denied(Capability::RequestApplyEdits),
        ),
    ]
}

#[test]
fn handler_observes_production_host_read_errors() {
    let expected = error_snapshot();
    let mut runs = 1;
    for _ in 1..100 {
        assert_eq!(error_snapshot(), expected);
        runs += 1;
    }
    assert_eq!(runs, 100);
}

#[derive(Clone, Debug, PartialEq)]
struct EventSnapshot {
    event: Event,
    requested_paths: Vec<String>,
    edits: Vec<WorkspaceApplyEditsRequest>,
    edit_result: WorkspaceApplyEditsResult,
    missing_read: WorkspaceReadResult,
    missing_paths: Vec<String>,
    missing_edits: Vec<WorkspaceApplyEditsRequest>,
}

fn event_snapshot() -> EventSnapshot {
    let observed = Rc::new(RefCell::new(Observed::default()));
    let event = Event::FileChanged {
        file_id: 17,
        path: "src/alpha.rs".to_owned(),
    };
    let mut host = InMemoryTestHost::new(
        ScenarioPlugin::new(Rc::clone(&observed)),
        [Capability::ReadFile, Capability::RequestApplyEdits],
        seed_files(),
    )
    .expect("valid event host");
    host.deliver_event(event.clone())
        .expect("event handler succeeds");
    assert_eq!(observed.borrow().event, Some(event.clone()));
    assert_eq!(observed.borrow().edit_result, Some(expected_edit_result()));
    assert_eq!(host.requested_paths(), ["src/alpha.rs"]);
    assert_eq!(host.recorded_edits(), [edit_request()]);

    let missing_observed = Rc::new(RefCell::new(Observed::default()));
    let mut missing_host = InMemoryTestHost::new(
        ScenarioPlugin::new(Rc::clone(&missing_observed)),
        [Capability::ReadFile, Capability::RequestApplyEdits],
        Vec::<(String, String)>::new(),
    )
    .expect("valid missing event host");
    let missing_event = Event::FileChanged {
        file_id: 18,
        path: "src/missing-event.rs".to_owned(),
    };
    missing_host
        .deliver_event(missing_event.clone())
        .expect("missing read remains a typed event outcome");
    assert_eq!(missing_observed.borrow().event, Some(missing_event));
    assert_eq!(
        missing_observed.borrow().reads,
        [WorkspaceReadResult::Error {
            kind: WorkspaceReadFailure::NotFound,
        }]
    );
    assert!(missing_host.recorded_edits().is_empty());

    EventSnapshot {
        event,
        requested_paths: host.requested_paths().to_vec(),
        edits: host.recorded_edits().to_vec(),
        edit_result: observed.borrow().edit_result.clone().expect("edit result"),
        missing_read: missing_observed.borrow().reads[0].clone(),
        missing_paths: missing_host.requested_paths().to_vec(),
        missing_edits: missing_host.recorded_edits().to_vec(),
    }
}

#[test]
fn delivered_file_event_uses_registered_handler_and_records_edit() {
    let expected = event_snapshot();
    let mut runs = 1;
    for _ in 1..100 {
        assert_eq!(event_snapshot(), expected);
        runs += 1;
    }
    assert_eq!(runs, 100);
}
