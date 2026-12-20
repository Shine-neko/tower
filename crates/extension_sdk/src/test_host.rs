use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use extension_protocol::{
    AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryScanRequest, AgentMemoryScanResult,
    AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest, ApplyEditsHostCallTextEdit,
    Capability, Event, HostCall, InitParams, PerFileEditResult, ProtocolError,
    WorkspaceApplyEditsError, WorkspaceApplyEditsErrorCode, WorkspaceApplyEditsRequest,
    WorkspaceApplyEditsResult, WorkspaceReadFailure, WorkspaceReadResult,
};
use serde_json::Value;
use thiserror::Error;

use crate::{
    DescriptorError, HostCallError, HostContext, NotificationSink, Plugin, PluginDescriptor,
    PluginError,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum HostOperation {
    ReadFile,
    ListFiles,
    IndexGet,
    IndexPut,
    RequestFormat,
    RequestApplyEdits,
    Log,
    NotifyResourceUpdated,
    AgentMemoryGet,
    AgentMemoryScan,
    AgentMemoryTransact,
}

#[derive(Clone, Debug, PartialEq)]
pub enum InMemoryHostResult {
    ReadFile(WorkspaceReadResult),
    ListFiles(Vec<String>),
    IndexGet(Option<Vec<u8>>),
    IndexPut,
    RequestFormat(String),
    RequestApplyEdits(WorkspaceApplyEditsResult),
    Log,
    NotifyResourceUpdated,
    AgentMemoryGet(extension_protocol::AgentMemoryGetResult),
    AgentMemoryScan(extension_protocol::AgentMemoryScanResult),
    AgentMemoryTransact(extension_protocol::AgentMemoryTransactionOutcome),
}

#[derive(Clone, Debug, PartialEq)]
pub struct RecordedHostCall {
    pub call: extension_protocol::HostCall,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LifecycleObservation {
    Initialized,
    EventDelivered(Event),
    Shutdown,
}

/// A pure, instance-local host for exercising extension handlers directly.
///
/// ```rust
/// use extension_sdk::{
///     Capability, HostContext, InMemoryTestHost, Plugin, PluginError, Value,
/// };
///
/// struct Echo;
/// impl Plugin for Echo {
///     fn manifest_toml(&self) -> &'static str {
///         r#"
/// name = "echo"
/// version = "0.1.0"
/// command = ["echo_extension"]
/// [[tools]]
/// name = "echo"
/// description = "Echo input"
/// schema_json = '{"type":"object"}'
/// "#
///     }
///     fn tool_bindings(&self) -> &'static [&'static str] { &["echo"] }
///     fn invoke_tool(
///         &mut self,
///         _name: &str,
///         params: Value,
///         _host: &mut dyn HostContext,
///     ) -> Result<Value, PluginError> { Ok(params) }
/// }
///
/// let mut host = InMemoryTestHost::new(
///     Echo,
///     [Capability::ReadFile],
///     [("src/lib.rs".to_owned(), "content".to_owned())],
/// )?;
/// let result = host.invoke_tool("echo", serde_json::json!({"ok": true}))?;
/// assert_eq!(result, serde_json::json!({"ok": true}));
/// assert!(host.requested_paths().is_empty());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct InMemoryTestHost<P: Plugin> {
    plugin: P,
    registered_tools: HashSet<String>,
    context: InMemoryContext,
}

#[derive(Debug, Error)]
pub enum InMemoryTestHostBuildError {
    #[error("plugin descriptor rejected")]
    Descriptor { source: DescriptorError },
    #[error("invalid seeded workspace path")]
    InvalidSeedPath { path: String },
}

impl<P: Plugin> InMemoryTestHost<P> {
    pub fn new(
        plugin: P,
        capabilities: impl IntoIterator<Item = Capability>,
        files: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, InMemoryTestHostBuildError> {
        let descriptor = PluginDescriptor::from_plugin(&plugin)
            .map_err(|source| InMemoryTestHostBuildError::Descriptor { source })?;
        let registered_tools = descriptor
            .manifest()
            .tools
            .iter()
            .map(|tool| tool.name.clone())
            .collect();
        let mut seeded_files = BTreeMap::new();
        for (path, content) in files {
            if validate_capability_path(&path).is_err() {
                return Err(InMemoryTestHostBuildError::InvalidSeedPath { path });
            }
            seeded_files.insert(path, content);
        }

        Ok(Self {
            plugin,
            registered_tools,
            context: InMemoryContext {
                capabilities: capabilities.into_iter().collect(),
                files: seeded_files,
                index: HashMap::new(),
                requested_paths: Vec::new(),
                recorded_edits: Vec::new(),
                recorded_calls: Vec::new(),
                lifecycle: Vec::new(),
                shared: Arc::new(Mutex::new(SharedContextState::default())),
            },
        })
    }

    pub fn invoke_tool(&mut self, name: &str, params: Value) -> Result<Value, PluginError> {
        if !self.registered_tools.contains(name) {
            return Err(PluginError::Protocol {
                error: ProtocolError {
                    code: -32_601,
                    message: "Method not found".to_owned(),
                    data: None,
                },
            });
        }

        let result = self.plugin.invoke_tool(name, params, &mut self.context);
        self.synchronize_host_calls();
        result
    }

    pub fn initialize(&mut self, params: InitParams) -> Result<(), PluginError> {
        let result = self.plugin.initialize(&params, &mut self.context);
        self.synchronize_host_calls();
        result?;
        self.context
            .lifecycle
            .push(LifecycleObservation::Initialized);
        Ok(())
    }

    pub fn shutdown(&mut self) -> Result<(), PluginError> {
        let result = self.plugin.shutdown(&mut self.context);
        self.synchronize_host_calls();
        result?;
        self.context.lifecycle.push(LifecycleObservation::Shutdown);
        Ok(())
    }

    pub fn seed_host_result(&mut self, result: InMemoryHostResult) {
        self.context.shared_state().results.push_back(result);
    }

    pub fn inject_host_failure(&mut self, operation: HostOperation, error: HostCallError) {
        self.context
            .shared_state()
            .failures
            .push_back((operation, error));
    }

    pub fn recorded_host_calls(&self) -> &[RecordedHostCall] {
        &self.context.recorded_calls
    }

    /// Moves resource notifications completed before this call into the ordered recorder.
    pub fn synchronize_host_calls(&mut self) {
        self.context.flush_pending_calls();
    }

    pub fn lifecycle_observations(&self) -> &[LifecycleObservation] {
        &self.context.lifecycle
    }

    pub fn deliver_event(&mut self, event: Event) -> Result<(), PluginError> {
        let result = self.plugin.deliver_event(event.clone(), &mut self.context);
        self.synchronize_host_calls();
        result?;
        self.context
            .lifecycle
            .push(LifecycleObservation::EventDelivered(event));
        Ok(())
    }

    pub fn requested_paths(&self) -> &[String] {
        &self.context.requested_paths
    }

    pub fn recorded_edits(&self) -> &[WorkspaceApplyEditsRequest] {
        &self.context.recorded_edits
    }
}

struct InMemoryContext {
    capabilities: HashSet<Capability>,
    files: BTreeMap<String, String>,
    index: HashMap<String, Vec<u8>>,
    requested_paths: Vec<String>,
    recorded_edits: Vec<WorkspaceApplyEditsRequest>,
    recorded_calls: Vec<RecordedHostCall>,
    lifecycle: Vec<LifecycleObservation>,
    shared: Arc<Mutex<SharedContextState>>,
}

#[derive(Default)]
struct SharedContextState {
    results: VecDeque<InMemoryHostResult>,
    failures: VecDeque<(HostOperation, HostCallError)>,
    pending_calls: Vec<RecordedHostCall>,
}

impl InMemoryHostResult {
    fn operation(&self) -> HostOperation {
        match self {
            Self::ReadFile(_) => HostOperation::ReadFile,
            Self::ListFiles(_) => HostOperation::ListFiles,
            Self::IndexGet(_) => HostOperation::IndexGet,
            Self::IndexPut => HostOperation::IndexPut,
            Self::RequestFormat(_) => HostOperation::RequestFormat,
            Self::RequestApplyEdits(_) => HostOperation::RequestApplyEdits,
            Self::Log => HostOperation::Log,
            Self::NotifyResourceUpdated => HostOperation::NotifyResourceUpdated,
            Self::AgentMemoryGet(_) => HostOperation::AgentMemoryGet,
            Self::AgentMemoryScan(_) => HostOperation::AgentMemoryScan,
            Self::AgentMemoryTransact(_) => HostOperation::AgentMemoryTransact,
        }
    }
}

impl InMemoryContext {
    fn shared_state(&self) -> std::sync::MutexGuard<'_, SharedContextState> {
        self.shared
            .lock()
            .expect("in-memory host state lock poisoned")
    }

    fn require(&self, capability: Capability) -> Result<(), HostCallError> {
        if self.capabilities.contains(&capability) {
            Ok(())
        } else {
            Err(HostCallError::CapabilityDenied { capability })
        }
    }

    fn take_failure(&self, operation: HostOperation) -> Result<(), HostCallError> {
        let mut state = self.shared_state();
        if let Some(position) = state
            .failures
            .iter()
            .position(|(queued, _)| *queued == operation)
        {
            let (_, error) = state
                .failures
                .remove(position)
                .expect("located failure remains queued");
            Err(error)
        } else {
            Ok(())
        }
    }

    fn take_result(&self, operation: HostOperation) -> Option<InMemoryHostResult> {
        let mut state = self.shared_state();
        let position = state
            .results
            .iter()
            .position(|result| result.operation() == operation)?;
        state.results.remove(position)
    }

    fn flush_pending_calls(&mut self) {
        let mut state = self.shared_state();
        let pending = std::mem::take(&mut state.pending_calls);
        drop(state);
        self.recorded_calls.extend(pending);
    }

    fn record(&mut self, call: HostCall) {
        self.flush_pending_calls();
        self.recorded_calls.push(RecordedHostCall { call });
    }
}

impl HostContext for InMemoryContext {
    fn read_file(&mut self, path: &str) -> Result<WorkspaceReadResult, HostCallError> {
        self.requested_paths.push(path.to_owned());
        self.require(Capability::ReadFile)?;
        if validate_capability_path(path).is_err() {
            return Ok(WorkspaceReadResult::Error {
                kind: WorkspaceReadFailure::InvalidPath,
            });
        }
        self.take_failure(HostOperation::ReadFile)?;

        let result = match self.take_result(HostOperation::ReadFile) {
            Some(InMemoryHostResult::ReadFile(result)) => result,
            _ => match self.files.get(path) {
                Some(content) => WorkspaceReadResult::Ok {
                    content: content.clone(),
                },
                None => WorkspaceReadResult::Error {
                    kind: WorkspaceReadFailure::NotFound,
                },
            },
        };
        self.record(HostCall::ReadFile {
            path: path.to_owned(),
            strict: Some(true),
        });
        Ok(result)
    }

    fn request_apply_edits(
        &mut self,
        request: WorkspaceApplyEditsRequest,
    ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
        self.require(Capability::RequestApplyEdits)?;

        let mut per_file = Vec::<PerFileEditResult>::new();
        let mut path_indexes = HashMap::<String, usize>::new();
        let mut invalid = false;
        for edit in &request.edits {
            if let Some(index) = path_indexes.get(&edit.path) {
                per_file[*index].edits_skipped += 1;
                continue;
            }

            let error = validate_capability_path(&edit.path).err().map(|message| {
                WorkspaceApplyEditsError {
                    code: WorkspaceApplyEditsErrorCode::InvalidPath,
                    message,
                    path: Some(edit.path.clone()),
                }
            });
            invalid |= error.is_some();
            path_indexes.insert(edit.path.clone(), per_file.len());
            per_file.push(PerFileEditResult {
                path: edit.path.clone(),
                applied: false,
                edits_applied: 0,
                edits_skipped: 1,
                new_version: None,
                preview: None,
                error,
            });
        }

        if invalid {
            return Ok(WorkspaceApplyEditsResult {
                files_changed: 0,
                per_file,
            });
        }

        self.take_failure(HostOperation::RequestApplyEdits)?;
        let calls = apply_edits_host_calls(&request);
        let result = match self.take_result(HostOperation::RequestApplyEdits) {
            Some(InMemoryHostResult::RequestApplyEdits(result)) => result,
            _ => WorkspaceApplyEditsResult {
                files_changed: 0,
                per_file,
            },
        };
        self.recorded_edits.push(request);
        for call in calls {
            self.record(call);
        }
        Ok(result)
    }

    fn list_files(&mut self) -> Result<Vec<String>, HostCallError> {
        self.require(Capability::ListFiles)?;
        self.take_failure(HostOperation::ListFiles)?;
        let result = match self.take_result(HostOperation::ListFiles) {
            Some(InMemoryHostResult::ListFiles(result)) => result,
            _ => self.files.keys().cloned().collect(),
        };
        self.record(HostCall::ListFiles);
        Ok(result)
    }

    fn index_get(&mut self, key: &str) -> Result<Option<Vec<u8>>, HostCallError> {
        self.require(Capability::IndexGet)?;
        self.take_failure(HostOperation::IndexGet)?;
        let result = match self.take_result(HostOperation::IndexGet) {
            Some(InMemoryHostResult::IndexGet(result)) => result,
            _ => self.index.get(key).cloned(),
        };
        self.record(HostCall::IndexGet {
            key: key.to_owned(),
        });
        Ok(result)
    }

    fn index_put(&mut self, key: &str, bytes: Vec<u8>) -> Result<(), HostCallError> {
        self.require(Capability::IndexPut)?;
        self.take_failure(HostOperation::IndexPut)?;
        let seeded = matches!(
            self.take_result(HostOperation::IndexPut),
            Some(InMemoryHostResult::IndexPut)
        );
        if !seeded {
            self.index.insert(key.to_owned(), bytes.clone());
        }
        self.record(HostCall::IndexPut {
            key: key.to_owned(),
            bytes,
        });
        Ok(())
    }

    fn request_format(&mut self, path: &str) -> Result<String, HostCallError> {
        self.require(Capability::RequestFormat)?;
        if validate_capability_path(path).is_err() {
            return Err(HostCallError::Rejected);
        }
        self.take_failure(HostOperation::RequestFormat)?;
        let result = match self.take_result(HostOperation::RequestFormat) {
            Some(InMemoryHostResult::RequestFormat(result)) => result,
            _ => path.to_owned(),
        };
        self.record(HostCall::RequestFormat {
            path: path.to_owned(),
        });
        Ok(result)
    }

    fn log(&mut self, level: &str, msg: &str) -> Result<(), HostCallError> {
        self.take_failure(HostOperation::Log)?;
        let _ = self.take_result(HostOperation::Log);
        self.record(HostCall::Log {
            level: level.to_owned(),
            msg: msg.to_owned(),
        });
        Ok(())
    }

    fn notification_sink(&mut self) -> Result<NotificationSink, HostCallError> {
        self.require(Capability::Notify)?;
        let shared = Arc::clone(&self.shared);
        Ok(NotificationSink::new(Arc::new(move |uri| {
            let mut state = shared.lock().expect("in-memory host state lock poisoned");
            if let Some(position) = state
                .failures
                .iter()
                .position(|(operation, _)| *operation == HostOperation::NotifyResourceUpdated)
            {
                let (_, error) = state
                    .failures
                    .remove(position)
                    .expect("located failure remains queued");
                return Err(error);
            }
            if let Some(position) = state
                .results
                .iter()
                .position(|result| result.operation() == HostOperation::NotifyResourceUpdated)
            {
                state.results.remove(position);
            }
            state.pending_calls.push(RecordedHostCall {
                call: HostCall::NotifyResourceUpdated {
                    uri: uri.to_owned(),
                },
            });
            Ok(())
        })))
    }

    fn agent_memory_get(
        &mut self,
        request: AgentMemoryGetRequest,
    ) -> Result<AgentMemoryGetResult, HostCallError> {
        self.require(Capability::AgentMemoryStorage)?;
        self.take_failure(HostOperation::AgentMemoryGet)?;
        let result = match self.take_result(HostOperation::AgentMemoryGet) {
            Some(InMemoryHostResult::AgentMemoryGet(result)) => result,
            _ => AgentMemoryGetResult {
                value: None,
                generation: 0,
            },
        };
        self.record(HostCall::AgentMemoryStorageGet { request });
        Ok(result)
    }

    fn agent_memory_scan(
        &mut self,
        request: AgentMemoryScanRequest,
    ) -> Result<AgentMemoryScanResult, HostCallError> {
        self.require(Capability::AgentMemoryStorage)?;
        self.take_failure(HostOperation::AgentMemoryScan)?;
        let result = match self.take_result(HostOperation::AgentMemoryScan) {
            Some(InMemoryHostResult::AgentMemoryScan(result)) => result,
            _ => AgentMemoryScanResult {
                entries: Vec::new(),
                next_cursor: None,
                generation: 0,
            },
        };
        self.record(HostCall::AgentMemoryStorageScan { request });
        Ok(result)
    }

    fn agent_memory_transact(
        &mut self,
        request: AgentMemoryTransactionRequest,
    ) -> Result<AgentMemoryTransactionOutcome, HostCallError> {
        self.require(Capability::AgentMemoryStorage)?;
        self.take_failure(HostOperation::AgentMemoryTransact)?;
        let result = match self.take_result(HostOperation::AgentMemoryTransact) {
            Some(InMemoryHostResult::AgentMemoryTransact(result)) => result,
            _ => AgentMemoryTransactionOutcome::Committed {
                generation: 0,
                durable: false,
            },
        };
        self.record(HostCall::AgentMemoryStorageTransact { request });
        Ok(result)
    }
}

fn apply_edits_host_calls(request: &WorkspaceApplyEditsRequest) -> Vec<HostCall> {
    let mut groups = Vec::<(String, String, Vec<ApplyEditsHostCallTextEdit>)>::new();
    for edit in &request.edits {
        let expected_version = edit.base_hash.clone().unwrap_or_default();
        if let Some((_, _, edits)) = groups
            .iter_mut()
            .find(|(path, version, _)| path == &edit.path && version == &expected_version)
        {
            edits.push(ApplyEditsHostCallTextEdit {
                start_byte: edit.start_byte,
                end_byte: edit.end_byte,
                replacement: edit.replacement.clone(),
            });
        } else {
            groups.push((
                edit.path.clone(),
                expected_version,
                vec![ApplyEditsHostCallTextEdit {
                    start_byte: edit.start_byte,
                    end_byte: edit.end_byte,
                    replacement: edit.replacement.clone(),
                }],
            ));
        }
    }
    groups
        .into_iter()
        .map(
            |(path, expected_version, edits)| HostCall::RequestApplyEdits {
                path,
                expected_version,
                edits,
                dry_run: request.dry_run.unwrap_or(false),
            },
        )
        .collect()
}

fn validate_capability_path(path: &str) -> Result<(), String> {
    if path.is_empty() {
        return Err("path must not be empty".to_owned());
    }
    if path.starts_with('/') {
        return Err(format!("path must not be absolute: {path:?}"));
    }
    if path == ".." {
        return Err("path must not be '..'".to_owned());
    }
    if path.starts_with("../") {
        return Err(format!("path must not start with '../': {path:?}"));
    }
    if path.contains("/../") {
        return Err(format!("path must not contain '/../': {path:?}"));
    }
    if path.ends_with("/..") {
        return Err(format!("path must not end with '/..': {path:?}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use extension_protocol::WorkspaceEditSpan;
    use serde_json::json;

    use super::*;

    const MANIFEST: &str = r#"
name = "test_host"
version = "0.1.0"
command = ["test_host_extension"]
[[tools]]
name = "tool"
description = "test tool"
schema_json = '{"type":"object"}'
"#;

    #[derive(Default)]
    struct HookState {
        tool_calls: Vec<(String, Value)>,
        events: Vec<Event>,
    }

    struct TestPlugin {
        manifest: &'static str,
        bindings: &'static [&'static str],
        state: HookState,
        fail_tool: bool,
        fail_event: bool,
    }

    impl TestPlugin {
        fn new() -> Self {
            Self {
                manifest: MANIFEST,
                bindings: &["tool"],
                state: HookState::default(),
                fail_tool: false,
                fail_event: false,
            }
        }
    }

    impl Plugin for TestPlugin {
        fn manifest_toml(&self) -> &'static str {
            self.manifest
        }

        fn tool_bindings(&self) -> &'static [&'static str] {
            self.bindings
        }

        fn invoke_tool(
            &mut self,
            name: &str,
            params: Value,
            _host: &mut dyn HostContext,
        ) -> Result<Value, PluginError> {
            self.state
                .tool_calls
                .push((name.to_owned(), params.clone()));
            if self.fail_tool {
                return Err(protocol_error("tool failed"));
            }
            Ok(json!({"name": name, "params": params}))
        }

        fn deliver_event(
            &mut self,
            event: Event,
            _host: &mut dyn HostContext,
        ) -> Result<(), PluginError> {
            self.state.events.push(event);
            if self.fail_event {
                return Err(protocol_error("event failed"));
            }
            Ok(())
        }
    }

    fn protocol_error(message: &str) -> PluginError {
        PluginError::Protocol {
            error: ProtocolError {
                code: -32_000,
                message: message.to_owned(),
                data: Some(json!({"private": "structured"})),
            },
        }
    }

    fn host(
        capabilities: impl IntoIterator<Item = Capability>,
        files: impl IntoIterator<Item = (String, String)>,
    ) -> InMemoryTestHost<TestPlugin> {
        InMemoryTestHost::new(TestPlugin::new(), capabilities, files).expect("valid test host")
    }

    fn edit(path: &str, replacement: &str) -> WorkspaceEditSpan {
        WorkspaceEditSpan {
            path: path.to_owned(),
            start_byte: 1,
            end_byte: 2,
            replacement: replacement.to_owned(),
            base_hash: Some("a".repeat(64)),
        }
    }

    fn request(edits: Vec<WorkspaceEditSpan>) -> WorkspaceApplyEditsRequest {
        WorkspaceApplyEditsRequest {
            edits,
            dry_run: Some(true),
        }
    }

    #[test]
    fn invalid_plugin_descriptor_is_rejected_at_construction() {
        let mut plugin = TestPlugin::new();
        plugin.manifest = "not = [valid";
        let error = InMemoryTestHost::new(plugin, [], Vec::<(String, String)>::new())
            .err()
            .expect("invalid descriptor is rejected");
        assert!(matches!(
            error,
            InMemoryTestHostBuildError::Descriptor {
                source: DescriptorError::ManifestParse { .. }
            }
        ));
    }

    #[test]
    fn invalid_seed_path_is_rejected_at_construction() {
        let private_path = "/private/seed.rs";
        let error = InMemoryTestHost::new(
            TestPlugin::new(),
            [],
            [(private_path.to_owned(), "private-content".to_owned())],
        )
        .err()
        .expect("invalid seed is rejected");
        match &error {
            InMemoryTestHostBuildError::InvalidSeedPath { path } => {
                assert_eq!(path, private_path)
            }
            _ => panic!("expected invalid seed path"),
        }
        assert_eq!(error.to_string(), "invalid seeded workspace path");
        assert!(!error.to_string().contains(private_path));
    }

    #[test]
    fn seeded_workspace_returns_file_contents() {
        let mut host = host(
            [Capability::ReadFile],
            [("src/lib.rs".to_owned(), "seeded".to_owned())],
        );
        assert_eq!(
            host.context.read_file("src/lib.rs"),
            Ok(WorkspaceReadResult::Ok {
                content: "seeded".to_owned()
            })
        );
        assert_eq!(host.requested_paths(), ["src/lib.rs"]);
    }

    #[test]
    fn duplicate_seeded_path_uses_latest_content() {
        let mut host = host(
            [Capability::ReadFile],
            [
                ("src/lib.rs".to_owned(), "first".to_owned()),
                ("src/lib.rs".to_owned(), "".to_owned()),
            ],
        );
        assert_eq!(
            host.context.read_file("src/lib.rs"),
            Ok(WorkspaceReadResult::Ok {
                content: String::new()
            })
        );
    }

    #[test]
    fn empty_content_is_distinct_from_missing_file() {
        let mut host = host(
            [Capability::ReadFile],
            [("empty.rs".to_owned(), String::new())],
        );
        assert_eq!(
            host.context.read_file("empty.rs"),
            Ok(WorkspaceReadResult::Ok {
                content: String::new()
            })
        );
        assert_eq!(
            host.context.read_file("missing.rs"),
            Ok(WorkspaceReadResult::Error {
                kind: WorkspaceReadFailure::NotFound
            })
        );
    }

    #[test]
    fn read_requires_workspace_read_capability() {
        let mut host = host([], [("seeded.rs".to_owned(), "private".to_owned())]);
        for path in ["seeded.rs", "absent.rs", "/invalid.rs"] {
            assert_eq!(
                host.context.read_file(path),
                Err(HostCallError::CapabilityDenied {
                    capability: Capability::ReadFile
                })
            );
        }
        assert_eq!(
            host.requested_paths(),
            ["seeded.rs", "absent.rs", "/invalid.rs"]
        );
    }

    #[test]
    fn missing_seeded_file_returns_not_found() {
        let mut host = host([Capability::ReadFile], Vec::<(String, String)>::new());
        for path in ["src/a.rs", "src//b.rs", "C:/src/c.rs"] {
            assert_eq!(
                host.context.read_file(path),
                Ok(WorkspaceReadResult::Error {
                    kind: WorkspaceReadFailure::NotFound
                })
            );
        }
        assert_eq!(
            host.requested_paths(),
            ["src/a.rs", "src//b.rs", "C:/src/c.rs"]
        );
    }

    #[test]
    fn invalid_workspace_path_is_rejected() {
        let mut host = host(
            [Capability::ReadFile, Capability::RequestApplyEdits],
            Vec::<(String, String)>::new(),
        );
        let cases = [
            ("", "path must not be empty".to_owned()),
            (
                "/absolute.rs",
                "path must not be absolute: \"/absolute.rs\"".to_owned(),
            ),
            ("..", "path must not be '..'".to_owned()),
            (
                "../outside.rs",
                "path must not start with '../': \"../outside.rs\"".to_owned(),
            ),
            (
                "src/../outside.rs",
                "path must not contain '/../': \"src/../outside.rs\"".to_owned(),
            ),
            (
                "src/..",
                "path must not end with '/..': \"src/..\"".to_owned(),
            ),
        ];
        for (path, message) in cases {
            assert_eq!(
                host.context.read_file(path),
                Ok(WorkspaceReadResult::Error {
                    kind: WorkspaceReadFailure::InvalidPath
                })
            );
            let result = host
                .context
                .request_apply_edits(request(vec![edit(path, "replacement")]))
                .expect("invalid edit path is a structured result");
            assert_eq!(result.files_changed, 0);
            assert_eq!(result.per_file.len(), 1);
            assert_eq!(
                result.per_file[0].error,
                Some(WorkspaceApplyEditsError {
                    code: WorkspaceApplyEditsErrorCode::InvalidPath,
                    message,
                    path: Some(path.to_owned()),
                })
            );
        }
        assert!(host.recorded_edits().is_empty());
    }

    #[test]
    fn production_valid_unusual_paths_are_accepted() {
        let mut host = host(
            [Capability::ReadFile, Capability::RequestApplyEdits],
            [
                ("src//lib.rs".to_owned(), "double".to_owned()),
                ("C:/src/lib.rs".to_owned(), "drive".to_owned()),
            ],
        );
        assert!(matches!(
            host.context.read_file("src//lib.rs"),
            Ok(WorkspaceReadResult::Ok { .. })
        ));
        assert!(matches!(
            host.context.read_file("C:/src/lib.rs"),
            Ok(WorkspaceReadResult::Ok { .. })
        ));
        let proposed = request(vec![edit("src//lib.rs", "a"), edit("C:/src/lib.rs", "b")]);
        host.context
            .request_apply_edits(proposed.clone())
            .expect("production-valid paths are accepted");
        assert_eq!(host.recorded_edits(), [proposed]);
    }

    #[test]
    fn successful_edit_request_is_recorded_in_order() {
        let mut host = host(
            [Capability::RequestApplyEdits],
            Vec::<(String, String)>::new(),
        );
        let proposed = request(vec![
            edit("src/a.rs", "first"),
            edit("src/b.rs", "second"),
            edit("src/a.rs", "third"),
        ]);
        let result = host
            .context
            .request_apply_edits(proposed.clone())
            .expect("valid proposal is accepted");
        assert_eq!(host.recorded_edits(), [proposed]);
        assert_eq!(
            result,
            WorkspaceApplyEditsResult {
                files_changed: 0,
                per_file: vec![
                    PerFileEditResult {
                        path: "src/a.rs".to_owned(),
                        applied: false,
                        edits_applied: 0,
                        edits_skipped: 2,
                        new_version: None,
                        preview: None,
                        error: None,
                    },
                    PerFileEditResult {
                        path: "src/b.rs".to_owned(),
                        applied: false,
                        edits_applied: 0,
                        edits_skipped: 1,
                        new_version: None,
                        preview: None,
                        error: None,
                    },
                ],
            }
        );
    }

    #[test]
    fn denied_edit_request_is_not_recorded() {
        let mut host = host([], [("src/lib.rs".to_owned(), "seed".to_owned())]);
        assert_eq!(
            host.context
                .request_apply_edits(request(vec![edit("/invalid.rs", "private")])),
            Err(HostCallError::CapabilityDenied {
                capability: Capability::RequestApplyEdits
            })
        );
        assert!(host.recorded_edits().is_empty());
        assert_eq!(host.context.files["src/lib.rs"], "seed");
    }

    #[test]
    fn invalid_edit_batch_is_not_partially_recorded() {
        let mut host = host(
            [Capability::RequestApplyEdits],
            [("src/a.rs".to_owned(), "seed".to_owned())],
        );
        let accepted = request(vec![edit("src/earlier.rs", "earlier")]);
        host.context
            .request_apply_edits(accepted.clone())
            .expect("earlier proposal is accepted");
        let invalid = request(vec![
            edit("src/a.rs", "one"),
            edit("/private.rs", "two"),
            edit("src/a.rs", "three"),
            edit("../private.rs", "four"),
        ]);
        let result = host
            .context
            .request_apply_edits(invalid)
            .expect("invalid batch is reported structurally");
        assert_eq!(host.recorded_edits(), [accepted]);
        assert_eq!(host.context.files["src/a.rs"], "seed");
        assert_eq!(
            result,
            WorkspaceApplyEditsResult {
                files_changed: 0,
                per_file: vec![
                    PerFileEditResult {
                        path: "src/a.rs".to_owned(),
                        applied: false,
                        edits_applied: 0,
                        edits_skipped: 2,
                        new_version: None,
                        preview: None,
                        error: None,
                    },
                    PerFileEditResult {
                        path: "/private.rs".to_owned(),
                        applied: false,
                        edits_applied: 0,
                        edits_skipped: 1,
                        new_version: None,
                        preview: None,
                        error: Some(WorkspaceApplyEditsError {
                            code: WorkspaceApplyEditsErrorCode::InvalidPath,
                            message: "path must not be absolute: \"/private.rs\"".to_owned(),
                            path: Some("/private.rs".to_owned()),
                        }),
                    },
                    PerFileEditResult {
                        path: "../private.rs".to_owned(),
                        applied: false,
                        edits_applied: 0,
                        edits_skipped: 1,
                        new_version: None,
                        preview: None,
                        error: Some(WorkspaceApplyEditsError {
                            code: WorkspaceApplyEditsErrorCode::InvalidPath,
                            message: "path must not start with '../': \"../private.rs\"".to_owned(),
                            path: Some("../private.rs".to_owned()),
                        }),
                    },
                ],
            }
        );
    }

    #[test]
    fn test_host_instances_do_not_share_state() {
        let mut first = host(
            [Capability::ReadFile, Capability::RequestApplyEdits],
            [("first.rs".to_owned(), "first".to_owned())],
        );
        let mut second = host(
            [Capability::ReadFile, Capability::RequestApplyEdits],
            [("second.rs".to_owned(), "second".to_owned())],
        );
        first.context.read_file("first.rs").unwrap();
        first
            .context
            .request_apply_edits(request(vec![edit("first.rs", "proposal")]))
            .unwrap();
        assert!(second.requested_paths().is_empty());
        assert!(second.recorded_edits().is_empty());
        assert!(matches!(
            second.context.read_file("first.rs"),
            Ok(WorkspaceReadResult::Error { .. })
        ));
    }

    #[test]
    fn registered_tool_forwards_arguments_and_result() {
        let mut host = host([], []);
        let params = json!({"private": [1, 2, 3]});
        assert_eq!(
            host.invoke_tool("tool", params.clone()).unwrap(),
            json!({"name": "tool", "params": params})
        );
        assert_eq!(
            host.plugin.state.tool_calls,
            [("tool".to_owned(), json!({"private": [1, 2, 3]}))]
        );
    }

    #[test]
    fn tool_hook_error_is_propagated() {
        let mut host = host([], []);
        host.plugin.fail_tool = true;
        let error = host.invoke_tool("tool", json!({})).unwrap_err();
        match error {
            PluginError::Protocol { error } => {
                assert_eq!(error.code, -32_000);
                assert_eq!(error.message, "tool failed");
                assert_eq!(error.data, Some(json!({"private": "structured"})));
            }
            _ => panic!("hook error was wrapped"),
        }
    }

    #[test]
    fn unregistered_tool_is_rejected_without_invoking_plugin() {
        let mut host = host([], []);
        match host.invoke_tool("unknown", json!({"private": true})) {
            Err(PluginError::Protocol { error }) => {
                assert_eq!(error.code, -32_601);
                assert_eq!(error.message, "Method not found");
                assert_eq!(error.data, None);
            }
            _ => panic!("expected method-not-found protocol error"),
        }
        assert!(host.plugin.state.tool_calls.is_empty());
    }

    #[test]
    fn file_event_forwards_event_and_success() {
        let mut host = host([], []);
        let event = Event::FileDeleted {
            path: "src/lib.rs".to_owned(),
        };
        host.deliver_event(event.clone()).unwrap();
        assert_eq!(host.plugin.state.events, [event]);
    }

    #[test]
    fn file_event_hook_error_is_propagated() {
        let mut host = host([], []);
        host.plugin.fail_event = true;
        let event = Event::FileDeleted {
            path: "private.rs".to_owned(),
        };
        let error = host.deliver_event(event.clone()).unwrap_err();
        assert!(matches!(error, PluginError::Protocol { .. }));
        assert_eq!(host.plugin.state.events, [event]);
    }

    #[test]
    fn public_errors_do_not_render_private_values() {
        let private_path = "/private/seed.rs";
        let build_error = InMemoryTestHost::new(
            TestPlugin::new(),
            [],
            [(private_path.to_owned(), "private-content".to_owned())],
        )
        .err()
        .unwrap();
        assert_eq!(build_error.to_string(), "invalid seeded workspace path");
        assert!(!build_error.to_string().contains(private_path));
        let denied = HostCallError::CapabilityDenied {
            capability: Capability::ReadFile,
        };
        assert_eq!(denied.to_string(), "host capability denied");
        assert!(!denied.to_string().contains("read_file"));
    }
}
