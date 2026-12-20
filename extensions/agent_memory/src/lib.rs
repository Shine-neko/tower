#![forbid(unsafe_code)]

pub mod application;
pub mod domain;
pub mod ports;
pub mod privacy;
pub mod protocol;
pub mod runtime;

#[cfg(test)]
mod application_tests;
#[cfg(test)]
mod domain_tests;

pub use application::*;
pub use domain::*;
pub use ports::*;
pub use privacy::*;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    time::{Duration, Instant, SystemTime},
};

use extension_protocol::{
    AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryScanRequest, AgentMemoryScanResult,
    AgentMemoryStorageFailure, AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest,
    ProtocolError,
};
use extension_sdk::{Event, HostCallError, HostContext, InitParams, Plugin, PluginError, Value};
use serde::Deserialize;

const TOOL_BINDINGS: &[&str] = &[
    "memory_remember",
    "memory_update",
    "memory_forget",
    "memory_search",
    "memory_timeline",
    "memory_get",
    "memory_context_for_task",
];

pub struct AgentMemoryPlugin {
    config: Option<PluginConfig>,
    enrichment_worker: Option<PluginEnrichmentWorker>,
}

#[allow(non_upper_case_globals)]
pub const AgentMemoryPlugin: AgentMemoryPlugin = AgentMemoryPlugin {
    config: None,
    enrichment_worker: None,
};

impl Default for AgentMemoryPlugin {
    fn default() -> Self {
        AgentMemoryPlugin
    }
}

impl Plugin for AgentMemoryPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        TOOL_BINDINGS
    }

    fn initialize(
        &mut self,
        params: &InitParams,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        runtime::MemoryRuntime::initialize(params.clone())
            .map_err(|_| protocol_error(-32_602, "Invalid params"))?;
        let config = PluginConfig::parse(params)?;
        run_with_host(config.clone(), host, |application| {
            application.initialize_store()
        })
        .and_then(|result| result.map_err(|_| internal_error()))?;
        self.enrichment_worker = config.provider.clone().map(PluginEnrichmentWorker::spawn);
        self.config = Some(config);
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        protocol::validate_tool_arguments(name, params.clone()).map_err(map_tool_error)?;
        self.publish_ready_enrichment(host)?;
        let config = self.config.clone().ok_or_else(internal_error)?;
        let enrichment_privacy = config.privacy.clone();
        let enrichment_limits = config.limits.clone();
        let enrichment_params = params.clone();
        let (result, enrichment) = run_with_host(config, host, move |application| {
            let result = protocol::handle_tool(name, params, application)?;
            let enrichment = enrichment_candidate(
                name,
                &enrichment_params,
                &result,
                &enrichment_privacy,
                &enrichment_limits,
            );
            Ok::<_, protocol::ToolProtocolError>((result, enrichment))
        })?
        .map_err(map_tool_error)?;
        if let (Some(worker), Some(record)) = (&self.enrichment_worker, enrichment) {
            let _ = worker
                .sender
                .as_ref()
                .expect("active worker")
                .try_send(record);
        }
        Ok(result)
    }

    fn deliver_event(
        &mut self,
        _event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        self.publish_ready_enrichment(host)
    }

    fn shutdown(&mut self, host: &mut dyn HostContext) -> Result<(), PluginError> {
        self.publish_ready_enrichment(host)?;
        self.enrichment_worker = None;
        self.config = None;
        Ok(())
    }
}

impl AgentMemoryPlugin {
    fn publish_ready_enrichment(&mut self, host: &mut dyn HostContext) -> Result<(), PluginError> {
        let Some(config) = self.config.clone() else {
            return Ok(());
        };
        let Some(worker) = &self.enrichment_worker else {
            return Ok(());
        };
        let ready = worker.results.try_iter().collect::<Vec<_>>();
        if ready.is_empty() {
            return Ok(());
        }
        run_with_host(config, host, move |application| {
            for enrichment in ready {
                let _ = application.publish_enrichment(enrichment);
            }
        })
    }
}

#[derive(Clone)]
struct PluginConfig {
    limits: AgentMemoryLimitsConfig,
    persistence_mode: PersistenceMode,
    durable_data_unavailable: bool,
    privacy: PrivacyFilter,
    provider: Option<PluginProviderConfig>,
}

impl PluginConfig {
    fn parse(params: &InitParams) -> Result<Self, PluginError> {
        let config = serde_json::from_value::<PluginConfigDto>(
            params.extension_config.clone().ok_or_else(internal_error)?,
        )
        .map_err(|_| internal_error())?;
        let privacy = PrivacyFilter::try_from_configs(
            config
                .privacy
                .rules
                .into_iter()
                .map(PluginPrivacyRuleDto::into_config)
                .collect(),
        )
        .map_err(|_| internal_error())?;
        Ok(Self {
            limits: config.limits.into(),
            persistence_mode: config.persistence_mode.into(),
            durable_data_unavailable: config.durable_data_unavailable,
            privacy,
            provider: config.provider.map(Into::into),
        })
    }
}

#[derive(Deserialize)]
struct PluginConfigDto {
    persistence_mode: PluginPersistenceModeDto,
    durable_data_unavailable: bool,
    limits: PluginLimitsDto,
    privacy: PluginPrivacyDto,
    provider: Option<PluginProviderDto>,
}

#[derive(Clone)]
struct PluginProviderConfig {
    endpoint: String,
    deadline: Duration,
}

#[derive(Deserialize)]
struct PluginProviderDto {
    name: String,
    timeout_ms: u64,
}

impl From<PluginProviderDto> for PluginProviderConfig {
    fn from(value: PluginProviderDto) -> Self {
        Self {
            endpoint: value.name,
            deadline: Duration::from_millis(value.timeout_ms),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum PluginPersistenceModeDto {
    Durable,
    ReadOnly,
    InMemory,
}

impl From<PluginPersistenceModeDto> for PersistenceMode {
    fn from(value: PluginPersistenceModeDto) -> Self {
        match value {
            PluginPersistenceModeDto::Durable => Self::Durable,
            PluginPersistenceModeDto::ReadOnly => Self::ReadOnly,
            PluginPersistenceModeDto::InMemory => Self::InMemory,
        }
    }
}

#[derive(Deserialize)]
struct PluginLimitsDto {
    max_title_bytes: u32,
    max_body_bytes: u32,
    max_metadata_items: u32,
    max_metadata_string_bytes: u32,
    max_batch_items: u32,
    default_results: u32,
    max_results: u32,
    default_response_bytes: u32,
    max_response_bytes: u32,
    max_query_bytes: u32,
}

impl From<PluginLimitsDto> for AgentMemoryLimitsConfig {
    fn from(value: PluginLimitsDto) -> Self {
        Self {
            max_title_bytes: value.max_title_bytes,
            max_body_bytes: value.max_body_bytes,
            max_metadata_items: value.max_metadata_items,
            max_metadata_string_bytes: value.max_metadata_string_bytes,
            max_batch_items: value.max_batch_items,
            default_results: value.default_results,
            max_results: value.max_results,
            default_response_bytes: value.default_response_bytes,
            max_response_bytes: value.max_response_bytes,
            max_query_bytes: value.max_query_bytes,
        }
    }
}

#[derive(Deserialize)]
struct PluginPrivacyDto {
    rules: Vec<PluginPrivacyRuleDto>,
}

#[derive(Deserialize)]
struct PluginPrivacyRuleDto {
    id: String,
    pattern: String,
    action: PluginPrivacyActionDto,
    replacement: Option<String>,
}

impl PluginPrivacyRuleDto {
    fn into_config(self) -> PrivacyRuleConfig {
        PrivacyRuleConfig {
            id: self.id,
            pattern: self.pattern,
            action: match self.action {
                PluginPrivacyActionDto::Reject => PrivacyAction::Reject,
                PluginPrivacyActionDto::Redact => PrivacyAction::Redact {
                    replacement: self.replacement.unwrap_or_default(),
                },
            },
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum PluginPrivacyActionDto {
    Reject,
    Redact,
}

type PluginApplication =
    MemoryApplication<HostContextStore, PluginClock, PluginIdGenerator, PluginProvider>;

fn run_with_host<T: Send>(
    config: PluginConfig,
    host: &mut dyn HostContext,
    operation: impl FnOnce(&PluginApplication) -> T + Send,
) -> Result<T, PluginError> {
    let (request_sender, request_receiver) = sync_channel(0);
    let mut host_failure = None;
    let worker_result = std::thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let application = MemoryApplication::new_configured(
                HostContextStore {
                    requests: request_sender,
                },
                PluginClock::new(),
                PluginIdGenerator::default(),
                None,
                config.privacy,
                config.limits,
                config.persistence_mode,
                config.durable_data_unavailable,
                Duration::from_secs(5),
            );
            operation(&application)
        });
        while let Ok(request) = request_receiver.recv() {
            dispatch_host_request(host, request, &mut host_failure);
        }
        worker.join()
    });
    if let Some(error) = host_failure {
        return Err(internal_host_error(error));
    }
    worker_result.map_err(|_| internal_error())
}

enum HostStorageRequest {
    Get {
        request: AgentMemoryGetRequest,
        response: SyncSender<Result<AgentMemoryGetResult, AgentMemoryStorageFailure>>,
    },
    Scan {
        request: AgentMemoryScanRequest,
        response: SyncSender<Result<AgentMemoryScanResult, AgentMemoryStorageFailure>>,
    },
    Transact {
        request: AgentMemoryTransactionRequest,
        response: SyncSender<Result<AgentMemoryTransactionOutcome, AgentMemoryStorageFailure>>,
    },
}

fn dispatch_host_request(
    host: &mut dyn HostContext,
    request: HostStorageRequest,
    host_failure: &mut Option<HostCallError>,
) {
    match request {
        HostStorageRequest::Get { request, response } => {
            let result = call_host(host_failure, || host.agent_memory_get(request));
            let _ = response.send(result);
        }
        HostStorageRequest::Scan { request, response } => {
            let result = call_host(host_failure, || host.agent_memory_scan(request));
            let _ = response.send(result);
        }
        HostStorageRequest::Transact { request, response } => {
            let result = call_host(host_failure, || host.agent_memory_transact(request));
            let _ = response.send(result);
        }
    }
}

fn call_host<T>(
    host_failure: &mut Option<HostCallError>,
    call: impl FnOnce() -> Result<T, HostCallError>,
) -> Result<T, AgentMemoryStorageFailure> {
    if host_failure.is_some() {
        return Err(AgentMemoryStorageFailure::Unavailable);
    }
    call().map_err(|error| match error {
        HostCallError::Transport | HostCallError::Rejected => {
            AgentMemoryStorageFailure::Unavailable
        }
        error @ (HostCallError::CapabilityDenied { .. }
        | HostCallError::MalformedResponse
        | HostCallError::InvalidResult) => {
            *host_failure = Some(error);
            AgentMemoryStorageFailure::Unavailable
        }
    })
}

#[derive(Clone)]
struct HostContextStore {
    requests: SyncSender<HostStorageRequest>,
}

impl MemoryStore for HostContextStore {
    fn get(
        &self,
        request: AgentMemoryGetRequest,
    ) -> Result<AgentMemoryGetResult, AgentMemoryStorageFailure> {
        let (response, receiver) = sync_channel(0);
        self.requests
            .send(HostStorageRequest::Get { request, response })
            .map_err(|_| AgentMemoryStorageFailure::Unavailable)?;
        receiver
            .recv()
            .unwrap_or(Err(AgentMemoryStorageFailure::Unavailable))
    }

    fn scan(
        &self,
        request: AgentMemoryScanRequest,
    ) -> Result<AgentMemoryScanResult, AgentMemoryStorageFailure> {
        let (response, receiver) = sync_channel(0);
        self.requests
            .send(HostStorageRequest::Scan { request, response })
            .map_err(|_| AgentMemoryStorageFailure::Unavailable)?;
        receiver
            .recv()
            .unwrap_or(Err(AgentMemoryStorageFailure::Unavailable))
    }

    fn transact(
        &self,
        request: AgentMemoryTransactionRequest,
    ) -> Result<AgentMemoryTransactionOutcome, AgentMemoryStorageFailure> {
        let (response, receiver) = sync_channel(0);
        self.requests
            .send(HostStorageRequest::Transact { request, response })
            .map_err(|_| AgentMemoryStorageFailure::Unavailable)?;
        receiver
            .recv()
            .unwrap_or(Err(AgentMemoryStorageFailure::Unavailable))
    }
}

#[derive(Clone)]
struct PluginClock {
    started: Instant,
}

impl PluginClock {
    fn new() -> Self {
        Self {
            started: Instant::now(),
        }
    }
}

impl Clock for PluginClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    fn monotonic_now(&self) -> Duration {
        self.started.elapsed()
    }
}

#[derive(Default)]
struct PluginIdGenerator {
    next: AtomicU64,
}

impl IdGenerator for PluginIdGenerator {
    fn next_id(&self) -> MemoryId {
        let sequence = self.next.fetch_add(1, Ordering::Relaxed) + 1;
        let epoch_nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        MemoryId::try_from(format!(
            "memory-{}-{epoch_nanos}-{sequence}",
            std::process::id()
        ))
        .expect("generated memory identifier is nonempty and bounded")
    }
}

struct PluginProvider;

impl EnrichmentProvider for PluginProvider {
    fn enrich(
        &self,
        _request: EnrichmentRequest,
        _deadline: Duration,
        _cancelled: &std::sync::atomic::AtomicBool,
    ) -> Result<EnrichmentResult, EnrichmentProviderError> {
        Err(EnrichmentProviderError::Unavailable)
    }
}

fn enrichment_candidate(
    name: &str,
    params: &Value,
    result: &Value,
    privacy: &PrivacyFilter,
    limits: &AgentMemoryLimitsConfig,
) -> Option<PluginEnrichmentCandidate> {
    if name != "memory_remember" || result.get("code").and_then(Value::as_str) != Some("ok") {
        return None;
    }
    let id = MemoryId::try_from(result.get("id")?.as_str()?.to_owned()).ok()?;
    let revision = Revision::try_from(result.get("revision")?.as_str()?.to_owned()).ok()?;
    let record = params.get("record")?;
    Some(PluginEnrichmentCandidate {
        id,
        revision,
        title: privacy
            .apply(
                "title",
                record.get("title")?.as_str()?,
                limits.max_title_bytes,
            )
            .ok()?,
        body: privacy
            .apply("body", record.get("body")?.as_str()?, limits.max_body_bytes)
            .ok()?,
    })
}

struct PluginEnrichmentCandidate {
    id: MemoryId,
    revision: Revision,
    title: String,
    body: String,
}

struct PluginEnrichmentWorker {
    sender: Option<SyncSender<PluginEnrichmentCandidate>>,
    results: Receiver<EnrichmentResult>,
    cancelled: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl PluginEnrichmentWorker {
    fn spawn(config: PluginProviderConfig) -> Self {
        let (sender, receiver) = sync_channel::<PluginEnrichmentCandidate>(1);
        let (results_sender, results) = sync_channel(1);
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        let stopped = Arc::new(AtomicBool::new(false));
        let worker_stopped = Arc::clone(&stopped);
        let handle = std::thread::spawn(move || {
            let provider = runtime::RuntimeProvider::configured(config.endpoint);
            while let Ok(candidate) = receiver.recv() {
                worker_cancelled.store(false, Ordering::Release);
                if worker_stopped.load(Ordering::Acquire) {
                    break;
                }
                let deadline = provider.deadline_after(config.deadline);
                if let Ok(enrichment) = provider.enrich_fields(
                    candidate.id,
                    candidate.revision,
                    &candidate.title,
                    &candidate.body,
                    deadline,
                    worker_cancelled.as_ref(),
                ) {
                    if worker_cancelled.load(Ordering::Acquire) {
                        break;
                    }
                    let _ = results_sender.try_send(enrichment);
                }
            }
        });
        Self {
            sender: Some(sender),
            results,
            cancelled,
            stopped,
            handle: Some(handle),
        }
    }
}

impl Drop for PluginEnrichmentWorker {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        self.cancelled.store(true, Ordering::Release);
        self.sender.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn map_tool_error(error: protocol::ToolProtocolError) -> PluginError {
    match error {
        protocol::ToolProtocolError::InvalidParams => protocol_error(-32_602, "Invalid params"),
        protocol::ToolProtocolError::UnknownTool => protocol_error(-32_601, "Method not found"),
    }
}

fn internal_host_error(_error: HostCallError) -> PluginError {
    internal_error()
}

fn internal_error() -> PluginError {
    protocol_error(-32_000, "Internal error")
}

fn protocol_error(code: i32, message: &'static str) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.to_owned(),
            data: None,
        },
    }
}

#[cfg(test)]
mod plugin_tests {
    use std::{
        io::{Read, Write},
        net::TcpListener,
        thread,
        time::{Duration, Instant},
    };

    use extension_protocol::{Capability, Event, InitParams, PROTOCOL_VERSION};
    use extension_sdk::{HostCallError, HostOperation, InMemoryTestHost, PluginDescriptor};
    use serde::{Serialize, de::DeserializeOwned};
    use serde_json::{Value, json};

    use super::{
        AgentMemoryPlugin, MemoryId, PluginEnrichmentCandidate, PluginEnrichmentWorker,
        PluginProviderConfig, Revision,
        protocol::{
            ContextForTaskResult, ForgetResult, GetResult, RememberResult, SearchResult,
            TimelineResult, UpdateResult,
        },
    };

    #[test]
    fn enrichment_worker_uses_fresh_deadline_after_idle() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("test provider must bind");
        listener
            .set_nonblocking(true)
            .expect("test provider must become nonblocking");
        let endpoint = format!(
            "http://{}",
            listener.local_addr().expect("test provider has an address")
        );
        let provider = thread::spawn(move || {
            let accept_deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let mut request = [0_u8; 4096];
                        let request_bytes = stream
                            .read(&mut request)
                            .expect("test provider must read request");
                        assert!(request_bytes > 0, "test provider request must not be empty");
                        let body = r#"{"projection":"enriched"}"#;
                        write!(
                            stream,
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .expect("test provider must write response");
                        return true;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() >= accept_deadline {
                            return false;
                        }
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("test provider accept failed: {error}"),
                }
            }
        });
        let worker = PluginEnrichmentWorker::spawn(PluginProviderConfig {
            endpoint,
            deadline: Duration::from_millis(100),
        });

        thread::sleep(Duration::from_millis(150));
        worker
            .sender
            .as_ref()
            .expect("worker sender remains active")
            .send(PluginEnrichmentCandidate {
                id: MemoryId::try_from("memory-delayed".to_owned())
                    .expect("test memory id is valid"),
                revision: Revision::try_from("revision-delayed".to_owned())
                    .expect("test revision is valid"),
                title: "title".to_owned(),
                body: "body".to_owned(),
            })
            .expect("candidate must reach worker");

        let enrichment = worker
            .results
            .recv_timeout(Duration::from_secs(2))
            .expect("first request after idle must retain its full timeout budget");
        assert_eq!(enrichment.projection, b"enriched");
        assert!(provider.join().expect("test provider must stop"));
    }

    fn init_params() -> InitParams {
        InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "agent-memory-plugin-unit".to_owned(),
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

    fn initialized_host() -> InMemoryTestHost<AgentMemoryPlugin> {
        let mut host =
            InMemoryTestHost::new(AgentMemoryPlugin, [Capability::AgentMemoryStorage], [])
                .expect("agent-memory plugin descriptor must be valid");
        host.initialize(init_params())
            .expect("agent-memory plugin must initialize through bounded storage calls");
        host
    }

    fn assert_typed<T: DeserializeOwned + Serialize>(value: Value) -> Value {
        let typed: T = serde_json::from_value(value.clone())
            .expect("plugin result must retain its public protocol DTO");
        assert_eq!(
            serde_json::to_value(typed).expect("public protocol DTO must serialize"),
            value
        );
        value
    }

    #[test]
    fn plugin_dispatch_preserves_memory_result_contracts() {
        let descriptor = PluginDescriptor::from_plugin(&AgentMemoryPlugin)
            .expect("manifest_toml and tool_bindings must describe one valid plugin");
        assert_eq!(descriptor.manifest().tools.len(), 7);
        let manifest: toml::Value =
            toml::from_str(extension_sdk::Plugin::manifest_toml(&AgentMemoryPlugin))
                .expect("manifest_toml must remain valid TOML");
        assert_eq!(manifest["protocol_version"].as_integer(), Some(1));

        let mut host = initialized_host();
        let remember = assert_typed::<RememberResult>(
            host.invoke_tool(
                "memory_remember",
                json!({
                    "record":{
                        "record_type":"observation","title":"title","body":"body",
                        "provenance":{}
                    },
                    "idempotency_key":"remember-key"
                }),
            )
            .expect("remember must return a typed payload"),
        );
        assert_eq!(remember["code"], "ok");

        let update = assert_typed::<UpdateResult>(
            host.invoke_tool(
                "memory_update",
                json!({"items":[{
                    "id":"missing","expected_revision":"1",
                    "record":{"record_type":"observation","title":"t","body":"b","provenance":{}}
                }]}),
            )
            .expect("expected update failures remain typed payloads"),
        );
        assert_eq!(update["items"][0]["code"], "not_found");
        assert_eq!(update["items"][0]["durable"], false);

        let forget = assert_typed::<ForgetResult>(
            host.invoke_tool(
                "memory_forget",
                json!({"items":[{"id":"missing","expected_revision":"1"}]}),
            )
            .expect("expected forget failures remain typed payloads"),
        );
        assert_eq!(forget["items"][0]["code"], "not_found");
        assert_eq!(forget["items"][0]["durable"], false);

        let search = assert_typed::<SearchResult>(
            host.invoke_tool(
                "memory_search",
                json!({"query":"missing","page":{"limit":1,"response_bytes":1024}}),
            )
            .expect("search must return its public DTO"),
        );
        assert_eq!(search["hits"], json!([]));

        let timeline = assert_typed::<TimelineResult>(
            host.invoke_tool(
                "memory_timeline",
                json!({
                    "anchor":{"kind":"window","from":"2026-01-01T00:00:00Z","to":"2026-01-02T00:00:00Z"},
                    "page":{"limit":1,"response_bytes":1024}
                }),
            )
            .expect("timeline must return its public DTO"),
        );
        assert_eq!(timeline["events"], json!([]));

        let get = assert_typed::<GetResult>(
            host.invoke_tool("memory_get", json!({"ids":["missing"]}))
                .expect("get must return its public DTO"),
        );
        assert_eq!(get["items"][0]["code"], "not_found");

        let context = assert_typed::<ContextForTaskResult>(
            host.invoke_tool(
                "memory_context_for_task",
                json!({"query":"missing","page":{"limit":1,"response_bytes":1024}}),
            )
            .expect("context-for-task must return its public DTO"),
        );
        assert_eq!(context["hits"], json!([]));

        host.deliver_event(Event::FileChanged {
            file_id: 1,
            path: "src/lib.rs".to_owned(),
        })
        .expect("unrelated events must be acknowledged");
        host.shutdown().expect("plugin shutdown must succeed");
    }

    #[test]
    fn plugin_dispatch_maps_memory_protocol_errors_exactly() {
        let mut host = initialized_host();

        let invalid = host
            .invoke_tool("memory_get", json!({}))
            .expect_err("missing ids must be invalid params");
        assert!(
            matches!(invalid, extension_sdk::PluginError::Protocol { error } if error.code == -32_602)
        );

        let unknown = host
            .invoke_tool("unknown_memory_tool", json!({}))
            .expect_err("unknown tools must remain method-not-found");
        assert!(
            matches!(unknown, extension_sdk::PluginError::Protocol { error } if error.code == -32_601)
        );

        host.inject_host_failure(
            HostOperation::AgentMemoryGet,
            HostCallError::MalformedResponse,
        );
        let unexpected = host
            .invoke_tool("memory_get", json!({"ids":["private-record-id"]}))
            .expect_err("malformed host results must be sanitized server errors");
        match unexpected {
            extension_sdk::PluginError::Protocol { error } => {
                assert_eq!(error.code, -32_000);
                let serialized = serde_json::to_string(&error).unwrap();
                assert!(!serialized.contains("private-record-id"));
                assert!(!serialized.contains("malformed"));
            }
            other => panic!("unexpected plugin error: {other:?}"),
        }
    }
}
