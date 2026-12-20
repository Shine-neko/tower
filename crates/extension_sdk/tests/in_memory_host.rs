use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

use extension_sdk::contract_tests::{
    ContractAction, ContractExpectation, ContractScenario, ContractTestError,
    run_contract_scenarios,
};
use extension_sdk::{
    AgentMemoryCondition, AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryKeyValue,
    AgentMemoryMutation, AgentMemoryScanRequest, AgentMemoryScanResult,
    AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest, Capability, DescriptorError,
    Event, HostCall, HostCallError, HostContext, HostOperation, InMemoryHostResult,
    InMemoryTestHost, InMemoryTestHostBuildError, InitParams, LifecycleObservation,
    PerFileEditResult, Plugin, PluginError, ProtocolError, Value, WorkspaceApplyEditsRequest,
    WorkspaceApplyEditsResult, WorkspaceEditSpan, WorkspaceReadFailure, WorkspaceReadResult,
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

const PROBE_MANIFEST: &str = r#"
name = "contract_probe"
version = "0.1.0"
command = ["contract_probe_extension"]

[[tools]]
name = "probe"
description = "Exercise one host operation"
schema_json = '{"type":"object"}'
"#;

#[derive(Default)]
struct ProbePlugin;

impl Plugin for ProbePlugin {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        invoke_probe(params, host)
    }
}

fn invoke_probe(params: Value, host: &mut dyn HostContext) -> Result<Value, PluginError> {
    if !params.is_object() {
        return Err(PluginError::Protocol {
            error: ProtocolError {
                code: -32_602,
                message: "Invalid params".to_owned(),
                data: None,
            },
        });
    }
    match params["operation"].as_str().unwrap_or("read") {
        "read" => {
            host.read_file("a.rs")?;
            Ok(Value::Bool(true))
        }
        "read_value" => match host.read_file("a.rs")? {
            WorkspaceReadResult::Ok { content } => Ok(Value::String(content)),
            result => Ok(serde_json::to_value(result).expect("serialize seeded read result")),
        },
        "invalid_read" => {
            host.read_file("../private.rs")?;
            Ok(Value::Bool(true))
        }
        "list" => Ok(serde_json::to_value(host.list_files()?).expect("serialize file list")),
        operation => panic!("unknown test operation: {operation}"),
    }
}

struct OperationProbe;

impl Plugin for OperationProbe {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        match params["operation"].as_str().expect("operation name") {
            "read" => {
                host.read_file("a.rs")?;
            }
            "list" => {
                host.list_files()?;
            }
            "index_get" => {
                host.index_get("key")?;
            }
            "index_put" => {
                host.index_put("key", vec![1])?;
            }
            "format" => {
                host.request_format("a.rs")?;
            }
            "apply_edits" => {
                host.request_apply_edits(single_edit_request())?;
            }
            "log" => {
                host.log("info", "fixture")?;
            }
            "notify" => {
                host.notification_sink()?
                    .notify_resource_updated("file:///a.rs")?;
            }
            "memory_get" => {
                host.agent_memory_get(memory_get_request())?;
            }
            "memory_scan" => {
                host.agent_memory_scan(memory_scan_request())?;
            }
            "memory_transact" => {
                host.agent_memory_transact(memory_transaction_request())?;
            }
            operation => panic!("unknown test operation: {operation}"),
        }
        Ok(Value::Bool(true))
    }
}

struct MismatchedBindingPlugin;

impl Plugin for MismatchedBindingPlugin {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["other"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        _params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        Ok(Value::Null)
    }
}

struct CleanupProbe {
    shutdowns: Rc<RefCell<usize>>,
}

impl Plugin for CleanupProbe {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        invoke_probe(params, host)
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        *self.shutdowns.borrow_mut() += 1;
        Ok(())
    }
}

struct ManifestPlugin(&'static str);

impl Plugin for ManifestPlugin {
    fn manifest_toml(&self) -> &'static str {
        self.0
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        _params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        Ok(Value::Null)
    }
}

#[derive(Default)]
struct LifecycleState {
    initialized: usize,
    events: usize,
    shutdowns: usize,
}

struct LifecyclePlugin {
    state: Rc<RefCell<LifecycleState>>,
    fail_at: Option<&'static str>,
}

impl Plugin for LifecyclePlugin {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn initialize(
        &mut self,
        _params: &InitParams,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        self.state.borrow_mut().initialized += 1;
        lifecycle_result(self.fail_at == Some("initialize"))
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        _params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        Ok(Value::Null)
    }

    fn deliver_event(
        &mut self,
        _event: Event,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        self.state.borrow_mut().events += 1;
        lifecycle_result(self.fail_at == Some("event"))
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        self.state.borrow_mut().shutdowns += 1;
        lifecycle_result(self.fail_at == Some("shutdown"))
    }
}

fn lifecycle_result(fail: bool) -> Result<(), PluginError> {
    if fail {
        Err(PluginError::Protocol {
            error: ProtocolError {
                code: -32_000,
                message: "lifecycle failed".to_owned(),
                data: None,
            },
        })
    } else {
        Ok(())
    }
}

struct EveryOperationPlugin;

impl Plugin for EveryOperationPlugin {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        _params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        let read = host.read_file("src/lib.rs")?;
        let files = host.list_files()?;
        let index_value = host.index_get("index-key")?;
        host.index_put("index-key", vec![7, 8])?;
        let formatted = host.request_format("src/lib.rs")?;
        let edit_result = host.request_apply_edits(single_edit_request())?;
        host.log("info", "log-private-sentinel")?;
        host.notification_sink()?
            .notify_resource_updated("file:///workspace/src/lib.rs")?;
        let memory_get = host.agent_memory_get(memory_get_request())?;
        let memory_scan = host.agent_memory_scan(memory_scan_request())?;
        let memory_transaction = host.agent_memory_transact(memory_transaction_request())?;

        Ok(json!({
            "read": read,
            "files": files,
            "index_value": index_value,
            "formatted": formatted,
            "edit_result": edit_result,
            "memory_get": memory_get,
            "memory_scan": memory_scan,
            "memory_transaction": memory_transaction,
        }))
    }
}

struct RetainedNotificationPlugin {
    release: Arc<Barrier>,
    completed: mpsc::Sender<Result<(), HostCallError>>,
}

impl Plugin for RetainedNotificationPlugin {
    fn manifest_toml(&self) -> &'static str {
        PROBE_MANIFEST
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["probe"]
    }

    fn invoke_tool(
        &mut self,
        _name: &str,
        _params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        let sink = host.notification_sink()?;
        let release = Arc::clone(&self.release);
        let completed = self.completed.clone();
        std::thread::spawn(move || {
            release.wait();
            let result = sink.notify_resource_updated("file:///workspace/background.rs");
            completed
                .send(result)
                .expect("completion receiver remains connected");
        });
        Ok(Value::Bool(true))
    }
}

fn init_params() -> InitParams {
    InitParams {
        protocol_version: 1,
        client_info: "test".to_owned(),
        extension_config: None,
    }
}

fn single_edit_request() -> WorkspaceApplyEditsRequest {
    WorkspaceApplyEditsRequest {
        edits: vec![WorkspaceEditSpan {
            path: "src/lib.rs".to_owned(),
            start_byte: 1,
            end_byte: 2,
            replacement: "replacement-private-sentinel".to_owned(),
            base_hash: Some("a".repeat(64)),
        }],
        dry_run: Some(true),
    }
}

fn seeded_edit_result() -> WorkspaceApplyEditsResult {
    WorkspaceApplyEditsResult {
        files_changed: 1,
        per_file: vec![PerFileEditResult {
            path: "src/lib.rs".to_owned(),
            applied: true,
            edits_applied: 1,
            edits_skipped: 0,
            new_version: Some("b".repeat(64)),
            preview: None,
            error: None,
        }],
    }
}

fn memory_get_request() -> AgentMemoryGetRequest {
    AgentMemoryGetRequest { key: vec![1] }
}

fn memory_scan_request() -> AgentMemoryScanRequest {
    AgentMemoryScanRequest {
        prefix: vec![2],
        cursor: Some(vec![3]),
        limit: 4,
    }
}

fn memory_transaction_request() -> AgentMemoryTransactionRequest {
    AgentMemoryTransactionRequest {
        conditions: vec![AgentMemoryCondition::KeyAbsent { key: vec![5] }],
        mutations: vec![AgentMemoryMutation::Put {
            key: vec![5],
            value: vec![6],
        }],
    }
}

fn all_capabilities() -> [Capability; 9] {
    [
        Capability::ReadFile,
        Capability::ListFiles,
        Capability::IndexGet,
        Capability::IndexPut,
        Capability::RequestFormat,
        Capability::RequestApplyEdits,
        Capability::Log,
        Capability::Notify,
        Capability::AgentMemoryStorage,
    ]
}

#[test]
fn test_host_configuration_reports_typed_build_errors() {
    let descriptor_error = InMemoryTestHost::new(
        ManifestPlugin("not = [valid"),
        [],
        Vec::<(String, String)>::new(),
    )
    .err()
    .expect("invalid descriptor is rejected");
    assert!(matches!(
        descriptor_error,
        InMemoryTestHostBuildError::Descriptor {
            source: DescriptorError::ManifestParse { .. }
        }
    ));

    let invalid_path = "/private-seed.rs";
    let seed_error = InMemoryTestHost::new(
        ProbePlugin,
        [],
        [(invalid_path.to_owned(), "private-body".to_owned())],
    )
    .err()
    .expect("invalid seed path is rejected");
    assert!(matches!(
        seed_error,
        InMemoryTestHostBuildError::InvalidSeedPath { path } if path == invalid_path
    ));
}

#[test]
fn test_host_records_every_typed_host_operation_in_order() {
    let get_result = AgentMemoryGetResult {
        value: Some(vec![9]),
        generation: 10,
    };
    let scan_result = AgentMemoryScanResult {
        entries: vec![AgentMemoryKeyValue {
            key: vec![11],
            value: vec![12],
        }],
        next_cursor: Some(vec![13]),
        generation: 14,
    };
    let transaction_result = AgentMemoryTransactionOutcome::Committed {
        generation: 15,
        durable: true,
    };
    let mut host = InMemoryTestHost::new(
        EveryOperationPlugin,
        all_capabilities(),
        [("src/lib.rs".to_owned(), "fallback".to_owned())],
    )
    .expect("valid operation host");
    for result in [
        InMemoryHostResult::ReadFile(WorkspaceReadResult::Ok {
            content: "seeded-read-result".to_owned(),
        }),
        InMemoryHostResult::ListFiles(vec!["seeded-list-result.rs".to_owned()]),
        InMemoryHostResult::IndexGet(Some(vec![1, 2, 3])),
        InMemoryHostResult::IndexPut,
        InMemoryHostResult::RequestFormat("formatted-result".to_owned()),
        InMemoryHostResult::RequestApplyEdits(seeded_edit_result()),
        InMemoryHostResult::Log,
        InMemoryHostResult::NotifyResourceUpdated,
        InMemoryHostResult::AgentMemoryGet(get_result.clone()),
        InMemoryHostResult::AgentMemoryScan(scan_result.clone()),
        InMemoryHostResult::AgentMemoryTransact(transaction_result.clone()),
    ] {
        host.seed_host_result(result);
    }

    let returned = host
        .invoke_tool("probe", json!({}))
        .expect("all configured operations succeed");
    assert_eq!(returned["read"]["content"], "seeded-read-result");
    assert_eq!(returned["files"], json!(["seeded-list-result.rs"]));
    assert_eq!(returned["index_value"], json!([1, 2, 3]));
    assert_eq!(returned["formatted"], "formatted-result");
    assert_eq!(returned["edit_result"], json!(seeded_edit_result()));
    assert_eq!(returned["memory_get"], json!(get_result));
    assert_eq!(returned["memory_scan"], json!(scan_result));
    assert_eq!(returned["memory_transaction"], json!(transaction_result));

    let calls: Vec<&HostCall> = host
        .recorded_host_calls()
        .iter()
        .map(|record| &record.call)
        .collect();
    assert_eq!(calls.len(), 11);
    assert!(
        matches!(calls[0], HostCall::ReadFile { path, strict: Some(true) } if path == "src/lib.rs")
    );
    assert!(matches!(calls[1], HostCall::ListFiles));
    assert!(matches!(calls[2], HostCall::IndexGet { key } if key == "index-key"));
    assert!(
        matches!(calls[3], HostCall::IndexPut { key, bytes } if key == "index-key" && bytes == &[7, 8])
    );
    assert!(matches!(calls[4], HostCall::RequestFormat { path } if path == "src/lib.rs"));
    assert!(matches!(
        calls[5],
        HostCall::RequestApplyEdits { path, expected_version, edits, dry_run }
            if path == "src/lib.rs"
                && expected_version == &"a".repeat(64)
                && edits.len() == 1
                && edits[0].start_byte == 1
                && edits[0].end_byte == 2
                && edits[0].replacement == "replacement-private-sentinel"
                && *dry_run
    ));
    assert!(
        matches!(calls[6], HostCall::Log { level, msg } if level == "info" && msg == "log-private-sentinel")
    );
    assert!(
        matches!(calls[7], HostCall::NotifyResourceUpdated { uri } if uri == "file:///workspace/src/lib.rs")
    );
    assert!(
        matches!(calls[8], HostCall::AgentMemoryStorageGet { request } if request == &memory_get_request())
    );
    assert!(
        matches!(calls[9], HostCall::AgentMemoryStorageScan { request } if request == &memory_scan_request())
    );
    assert!(
        matches!(calls[10], HostCall::AgentMemoryStorageTransact { request } if request == &memory_transaction_request())
    );
}

#[test]
fn completed_background_notification_is_immediately_recorded() {
    let release = Arc::new(Barrier::new(2));
    let (completed_tx, completed_rx) = mpsc::channel();
    let mut host = InMemoryTestHost::new(
        RetainedNotificationPlugin {
            release: Arc::clone(&release),
            completed: completed_tx,
        },
        [Capability::Notify],
        Vec::<(String, String)>::new(),
    )
    .expect("valid retained notification host");

    assert_eq!(
        host.invoke_tool("probe", json!({}))
            .expect("the plugin retains its notification sink"),
        Value::Bool(true)
    );
    assert!(host.recorded_host_calls().is_empty());

    release.wait();
    completed_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("background notification completes")
        .expect("background notification succeeds");
    host.synchronize_host_calls();

    assert!(matches!(
        host.recorded_host_calls(),
        [record] if matches!(
            &record.call,
            HostCall::NotifyResourceUpdated { uri }
                if uri == "file:///workspace/background.rs"
        )
    ));
}

#[test]
fn test_host_failure_injection_is_typed_and_side_effect_free() {
    let mut host = InMemoryTestHost::new(
        OperationProbe,
        all_capabilities(),
        [("a.rs".to_owned(), "fixture".to_owned())],
    )
    .expect("valid probe host");
    let cases = [
        (
            HostOperation::ReadFile,
            "read",
            HostCallError::CapabilityDenied {
                capability: Capability::ReadFile,
            },
        ),
        (HostOperation::ListFiles, "list", HostCallError::Rejected),
        (
            HostOperation::IndexGet,
            "index_get",
            HostCallError::MalformedResponse,
        ),
        (
            HostOperation::IndexPut,
            "index_put",
            HostCallError::InvalidResult,
        ),
        (
            HostOperation::RequestFormat,
            "format",
            HostCallError::Transport,
        ),
        (
            HostOperation::RequestApplyEdits,
            "apply_edits",
            HostCallError::CapabilityDenied {
                capability: Capability::ReadFile,
            },
        ),
        (HostOperation::Log, "log", HostCallError::Rejected),
        (
            HostOperation::NotifyResourceUpdated,
            "notify",
            HostCallError::MalformedResponse,
        ),
        (
            HostOperation::AgentMemoryGet,
            "memory_get",
            HostCallError::InvalidResult,
        ),
        (
            HostOperation::AgentMemoryScan,
            "memory_scan",
            HostCallError::Transport,
        ),
        (
            HostOperation::AgentMemoryTransact,
            "memory_transact",
            HostCallError::Rejected,
        ),
    ];
    for (operation, action, expected) in &cases {
        let calls_before = host.recorded_host_calls().len();
        host.inject_host_failure(operation.clone(), expected.clone());
        let error = host
            .invoke_tool("probe", json!({"operation": action}))
            .expect_err("injected host failure is returned");
        assert!(matches!(
            error,
            PluginError::HostCall { source } if source == *expected
        ));
        assert_eq!(host.recorded_host_calls().len(), calls_before);
        assert_eq!(
            host.invoke_tool("probe", json!({"operation": action}))
                .expect("the injected result is consumed after one matching call"),
            Value::Bool(true)
        );
        assert_eq!(host.recorded_host_calls().len(), calls_before + 1);
    }
    assert_eq!(host.recorded_host_calls().len(), cases.len());
}

#[test]
fn test_host_records_successful_lifecycle_order() {
    let state = Rc::new(RefCell::new(LifecycleState::default()));
    let mut host = InMemoryTestHost::new(
        LifecyclePlugin {
            state: Rc::clone(&state),
            fail_at: None,
        },
        [],
        Vec::<(String, String)>::new(),
    )
    .expect("valid lifecycle host");
    let event = Event::FileChanged {
        file_id: 7,
        path: "src/lib.rs".to_owned(),
    };
    host.initialize(init_params()).expect("initialize succeeds");
    host.deliver_event(event.clone()).expect("event succeeds");
    host.shutdown().expect("shutdown succeeds");
    assert_eq!(
        host.lifecycle_observations(),
        [
            LifecycleObservation::Initialized,
            LifecycleObservation::EventDelivered(event),
            LifecycleObservation::Shutdown,
        ]
    );
    assert_eq!(state.borrow().initialized, 1);
    assert_eq!(state.borrow().events, 1);
    assert_eq!(state.borrow().shutdowns, 1);

    for failure in ["initialize", "shutdown"] {
        let failed_state = Rc::new(RefCell::new(LifecycleState::default()));
        let mut failed_host = InMemoryTestHost::new(
            LifecyclePlugin {
                state: Rc::clone(&failed_state),
                fail_at: Some(failure),
            },
            [],
            Vec::<(String, String)>::new(),
        )
        .expect("valid failing lifecycle host");
        if failure == "initialize" {
            failed_host
                .initialize(init_params())
                .expect_err("initialize failure is returned");
            assert!(failed_host.lifecycle_observations().is_empty());
            assert_eq!(failed_state.borrow().initialized, 1);
            assert_eq!(failed_state.borrow().shutdowns, 0);
        } else {
            failed_host
                .initialize(init_params())
                .expect("initialize succeeds");
            failed_host
                .shutdown()
                .expect_err("shutdown failure is returned");
            assert_eq!(
                failed_host.lifecycle_observations(),
                [LifecycleObservation::Initialized]
            );
            assert_eq!(failed_state.borrow().initialized, 1);
            assert_eq!(failed_state.borrow().shutdowns, 1);
        }
    }
}

#[test]
fn mismatched_host_result_does_not_consume_the_matching_result() {
    let mut host = InMemoryTestHost::new(
        ProbePlugin,
        [Capability::ReadFile, Capability::ListFiles],
        [("a.rs".to_owned(), "fixture".to_owned())],
    )
    .expect("valid probe host");
    host.seed_host_result(InMemoryHostResult::ListFiles(vec![
        "preserved.rs".to_owned(),
    ]));
    host.inject_host_failure(
        HostOperation::ReadFile,
        HostCallError::CapabilityDenied {
            capability: Capability::ReadFile,
        },
    );
    assert!(matches!(
        host.invoke_tool("probe", json!({"operation": "read"})),
        Err(PluginError::HostCall {
            source: HostCallError::CapabilityDenied {
                capability: Capability::ReadFile
            }
        })
    ));
    assert!(host.recorded_host_calls().is_empty());

    host.seed_host_result(InMemoryHostResult::ReadFile(WorkspaceReadResult::Ok {
        content: "matching-read".to_owned(),
    }));
    assert_eq!(
        host.invoke_tool("probe", json!({"operation": "read"}))
            .expect("matching read result succeeds"),
        Value::Bool(true)
    );
    assert_eq!(
        host.invoke_tool("probe", json!({"operation": "list"}))
            .expect("preserved list result succeeds"),
        json!(["preserved.rs"])
    );
}

#[test]
fn shared_contract_runner_executes_declared_scenarios() {
    let empty: [ContractScenario; 0] = [];
    assert!(matches!(
        run_contract_scenarios(ProbePlugin, &empty),
        Err(ContractTestError::Expectation { .. })
    ));
    let misordered = [ContractScenario {
        name: "stop before start".into(),
        action: ContractAction::Shutdown,
        expected: ContractExpectation::Done,
        calls: vec![],
    }];
    assert!(matches!(
        run_contract_scenarios(ProbePlugin, &misordered),
        Err(ContractTestError::Expectation { .. })
    ));
    let no_shutdown = [ContractScenario {
        name: "start only".into(),
        action: ContractAction::Initialize {
            capabilities: vec![Capability::ReadFile],
            files: vec![("a.rs".into(), "fixture".into())],
            params: init_params(),
            tools: vec!["probe".into()],
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }];
    assert!(matches!(
        run_contract_scenarios(ProbePlugin, &no_shutdown),
        Err(ContractTestError::Expectation { .. })
    ));
    let binding_mismatch = [ContractScenario {
        name: "binding mismatch".into(),
        action: ContractAction::Initialize {
            capabilities: vec![],
            files: vec![],
            params: init_params(),
            tools: vec!["probe".into()],
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }];
    assert!(matches!(
        run_contract_scenarios(MismatchedBindingPlugin, &binding_mismatch),
        Err(ContractTestError::Expectation { .. })
    ));
    let build_failure = [ContractScenario {
        name: "invalid seed".into(),
        action: ContractAction::Initialize {
            capabilities: vec![],
            files: vec![("/invalid.rs".into(), "fixture".into())],
            params: init_params(),
            tools: vec!["probe".into()],
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }];
    assert!(matches!(
        run_contract_scenarios(ProbePlugin, &build_failure),
        Err(ContractTestError::Build(
            InMemoryTestHostBuildError::InvalidSeedPath { .. }
        ))
    ));
    let plugin_failure = [ContractScenario {
        name: "plugin initialize failure".into(),
        action: ContractAction::Initialize {
            capabilities: vec![],
            files: vec![],
            params: init_params(),
            tools: vec!["probe".into()],
        },
        expected: ContractExpectation::Done,
        calls: vec![],
    }];
    assert!(matches!(
        run_contract_scenarios(
            LifecyclePlugin {
                state: Rc::new(RefCell::new(LifecycleState::default())),
                fail_at: Some("initialize"),
            },
            &plugin_failure,
        ),
        Err(ContractTestError::Plugin(PluginError::Protocol { .. }))
    ));

    for allowed in [false, true] {
        let scenarios = [
            ContractScenario {
                name: "start".into(),
                action: ContractAction::Initialize {
                    capabilities: if allowed {
                        vec![Capability::ReadFile]
                    } else {
                        vec![]
                    },
                    files: vec![("a.rs".into(), "fixture".into())],
                    params: init_params(),
                    tools: vec!["probe".into()],
                },
                expected: ContractExpectation::Done,
                calls: vec![],
            },
            ContractScenario {
                name: "probe".into(),
                action: ContractAction::Invoke {
                    name: "probe".into(),
                    params: json!({}),
                },
                expected: if allowed {
                    ContractExpectation::Returned(Value::Bool(true))
                } else {
                    ContractExpectation::HostFailure(HostCallError::CapabilityDenied {
                        capability: Capability::ReadFile,
                    })
                },
                calls: if allowed {
                    vec![HostCall::ReadFile {
                        path: "a.rs".into(),
                        strict: Some(true),
                    }]
                } else {
                    vec![]
                },
            },
            ContractScenario {
                name: "stop".into(),
                action: ContractAction::Shutdown,
                expected: ContractExpectation::Done,
                calls: vec![],
            },
        ];
        let report =
            run_contract_scenarios(ProbePlugin, &scenarios).expect("probe contract succeeds");
        assert_eq!(report.passed, 3);
        assert_eq!(report.host_calls, usize::from(allowed));
    }

    let seeded_and_failed = [
        ContractScenario {
            name: "start".into(),
            action: ContractAction::Initialize {
                capabilities: vec![Capability::ReadFile],
                files: vec![("a.rs".into(), "fallback".into())],
                params: init_params(),
                tools: vec!["probe".into()],
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "seed read".into(),
            action: ContractAction::Seed(InMemoryHostResult::ReadFile(WorkspaceReadResult::Ok {
                content: "seeded".into(),
            })),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "fail read".into(),
            action: ContractAction::Fail(HostOperation::ReadFile, HostCallError::Rejected),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "rejected read".into(),
            action: ContractAction::Invoke {
                name: "probe".into(),
                params: json!({"operation": "read_value"}),
            },
            expected: ContractExpectation::HostFailure(HostCallError::Rejected),
            calls: vec![],
        },
        ContractScenario {
            name: "seeded read".into(),
            action: ContractAction::Invoke {
                name: "probe".into(),
                params: json!({"operation": "read_value"}),
            },
            expected: ContractExpectation::Returned(Value::String("seeded".into())),
            calls: vec![HostCall::ReadFile {
                path: "a.rs".into(),
                strict: Some(true),
            }],
        },
        ContractScenario {
            name: "stop".into(),
            action: ContractAction::Shutdown,
            expected: ContractExpectation::Done,
            calls: vec![],
        },
    ];
    let report = run_contract_scenarios(ProbePlugin, &seeded_and_failed)
        .expect("seed and failure actions execute in order");
    assert_eq!(report.passed, seeded_and_failed.len());
    assert_eq!(report.host_calls, 1);

    let scenarios = [
        ContractScenario {
            name: "start".into(),
            action: ContractAction::Initialize {
                capabilities: vec![Capability::ReadFile],
                files: vec![("a.rs".into(), "fixture".into())],
                params: init_params(),
                tools: vec!["probe".into()],
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "invalid input".into(),
            action: ContractAction::Invoke {
                name: "probe".into(),
                params: Value::Null,
            },
            expected: ContractExpectation::ProtocolCode(-32_602),
            calls: vec![],
        },
        ContractScenario {
            name: "unknown tool".into(),
            action: ContractAction::Invoke {
                name: "unknown".into(),
                params: json!({}),
            },
            expected: ContractExpectation::ProtocolCode(-32_601),
            calls: vec![],
        },
        ContractScenario {
            name: "event".into(),
            action: ContractAction::Deliver(Event::FileChanged {
                file_id: 9,
                path: "a.rs".into(),
            }),
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "stop".into(),
            action: ContractAction::Shutdown,
            expected: ContractExpectation::Done,
            calls: vec![],
        },
    ];
    let report = run_contract_scenarios(ProbePlugin, &scenarios)
        .expect("dispatch and lifecycle scenarios succeed");
    assert_eq!(report.passed, 5);
    assert_eq!(
        report.lifecycle,
        [
            LifecycleObservation::Initialized,
            LifecycleObservation::EventDelivered(Event::FileChanged {
                file_id: 9,
                path: "a.rs".into(),
            }),
            LifecycleObservation::Shutdown,
        ]
    );
}

#[test]
fn test_host_reports_do_not_expose_private_fixture_values() {
    let path_sentinel = "private-path-sentinel.rs";
    let body_sentinel = "private-body-sentinel";
    let log_sentinel = "private-log-sentinel";
    let scenarios = [
        ContractScenario {
            name: "start".into(),
            action: ContractAction::Initialize {
                capabilities: vec![Capability::ReadFile],
                files: vec![
                    ("a.rs".into(), body_sentinel.into()),
                    (path_sentinel.into(), "other".into()),
                ],
                params: init_params(),
                tools: vec!["probe".into()],
            },
            expected: ContractExpectation::Done,
            calls: vec![],
        },
        ContractScenario {
            name: "scenario-private-sentinel".into(),
            action: ContractAction::Invoke {
                name: "probe".into(),
                params: json!({}),
            },
            expected: ContractExpectation::Returned(Value::Bool(false)),
            calls: vec![HostCall::Log {
                level: "info".into(),
                msg: log_sentinel.into(),
            }],
        },
        ContractScenario {
            name: "stop".into(),
            action: ContractAction::Shutdown,
            expected: ContractExpectation::Done,
            calls: vec![],
        },
    ];

    let shutdowns = Rc::new(RefCell::new(0));
    let error = match run_contract_scenarios(
        CleanupProbe {
            shutdowns: Rc::clone(&shutdowns),
        },
        &scenarios,
    ) {
        Ok(_) => panic!("mismatched expectation must be rejected"),
        Err(error) => error,
    };
    assert_eq!(*shutdowns.borrow(), 1);
    assert!(matches!(error, ContractTestError::Expectation { .. }));
    let report = format!("{error:?} {error}");
    for private in [
        path_sentinel,
        body_sentinel,
        log_sentinel,
        "scenario-private-sentinel",
    ] {
        assert!(
            !report.contains(private),
            "leaked private fixture: {private}"
        );
    }
}
