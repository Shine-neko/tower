use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use extension_protocol::{InitParams, PROTOCOL_VERSION};
use serde::Deserialize;

use crate::{
    EnrichmentProvider, EnrichmentProviderError, EnrichmentRequest, EnrichmentResult, MemoryId,
};

const MAX_CONFIG_BOUND: u32 = 16_777_216;
const MAX_PROVIDER_TIMEOUT_MS: u64 = 86_400_000;

#[derive(Debug, Clone, Copy)]
pub struct RuntimeError;

pub struct MemoryRuntime;

impl MemoryRuntime {
    pub fn initialize(params: InitParams) -> Result<(), RuntimeError> {
        validate_init_params(params)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentMemoryInitConfig {
    project_key: String,
    persistence_mode: PersistenceModeDto,
    durable_data_unavailable: bool,
    limits: AgentMemoryLimitsConfigDto,
    privacy: PrivacyConfigDto,
    provider: Option<ProviderConfigDto>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum PersistenceModeDto {
    Durable,
    ReadOnly,
    InMemory,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentMemoryLimitsConfigDto {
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

impl AgentMemoryLimitsConfigDto {
    fn validate(&self) -> Result<(), RuntimeError> {
        let values = [
            self.max_title_bytes,
            self.max_body_bytes,
            self.max_metadata_items,
            self.max_metadata_string_bytes,
            self.max_batch_items,
            self.default_results,
            self.max_results,
            self.default_response_bytes,
            self.max_response_bytes,
            self.max_query_bytes,
        ];
        if values
            .iter()
            .any(|value| !(1..=MAX_CONFIG_BOUND).contains(value))
            || self.default_results > self.max_results
            || self.max_results > self.max_batch_items
            || self.default_response_bytes > self.max_response_bytes
        {
            return Err(RuntimeError);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivacyConfigDto {
    rules: Vec<PrivacyRuleDto>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivacyRuleDto {
    id: String,
    pattern: String,
    action: PrivacyActionDto,
    replacement: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum PrivacyActionDto {
    Reject,
    Redact,
}

impl PrivacyRuleDto {
    fn validate(&self) -> Result<(), RuntimeError> {
        let _ = &self.pattern;
        if self.id.is_empty() || self.id.len() > 128 {
            return Err(RuntimeError);
        }
        match (&self.action, &self.replacement) {
            (PrivacyActionDto::Reject, None) | (PrivacyActionDto::Redact, Some(_)) => Ok(()),
            _ => Err(RuntimeError),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderConfigDto {
    name: String,
    #[serde(default = "default_provider_timeout_ms")]
    timeout_ms: u64,
}

fn default_provider_timeout_ms() -> u64 {
    5_000
}

fn validate_init_params(params: InitParams) -> Result<(), RuntimeError> {
    if params.protocol_version != PROTOCOL_VERSION {
        return Err(RuntimeError);
    }
    let config: AgentMemoryInitConfig =
        serde_json::from_value(params.extension_config.ok_or(RuntimeError)?)
            .map_err(|_| RuntimeError)?;
    if config.project_key.is_empty() {
        return Err(RuntimeError);
    }
    let _ = (config.persistence_mode, config.durable_data_unavailable);
    config.limits.validate()?;
    let mut rule_ids = HashSet::new();
    for rule in &config.privacy.rules {
        rule.validate()?;
        if !rule_ids.insert(&rule.id) {
            return Err(RuntimeError);
        }
    }
    if let Some(provider) = &config.provider
        && (provider.name.is_empty()
            || provider.name.len() > 128
            || !(1..=MAX_PROVIDER_TIMEOUT_MS).contains(&provider.timeout_ms))
    {
        return Err(RuntimeError);
    }
    Ok(())
}

pub struct RuntimeProvider {
    started: Arc<Instant>,
    endpoint: Option<String>,
}

impl RuntimeProvider {
    pub fn new() -> Self {
        Self {
            started: Arc::new(Instant::now()),
            endpoint: None,
        }
    }

    pub(crate) fn configured(endpoint: String) -> Self {
        Self {
            started: Arc::new(Instant::now()),
            endpoint: Some(endpoint),
        }
    }

    pub(crate) fn deadline_after(&self, timeout: Duration) -> Duration {
        self.started.elapsed().saturating_add(timeout)
    }

    pub(crate) fn enrich_fields(
        &self,
        id: MemoryId,
        revision: crate::Revision,
        title: &str,
        body: &str,
        deadline: Duration,
        cancelled: &AtomicBool,
    ) -> Result<EnrichmentResult, EnrichmentProviderError> {
        let Some(endpoint) = &self.endpoint else {
            loop {
                if cancelled.load(Ordering::Acquire) {
                    return Err(EnrichmentProviderError::Cancelled);
                }
                let remaining = deadline.saturating_sub(self.started.elapsed());
                if remaining.is_zero() {
                    cancelled.store(true, Ordering::Release);
                    return Err(EnrichmentProviderError::Timeout);
                }
                std::thread::park_timeout(remaining.min(Duration::from_millis(1)));
            }
        };
        if cancelled.load(Ordering::Acquire) {
            return Err(EnrichmentProviderError::Cancelled);
        }
        let remaining = deadline.saturating_sub(self.started.elapsed());
        if remaining.is_zero() {
            cancelled.store(true, Ordering::Release);
            return Err(EnrichmentProviderError::Timeout);
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| EnrichmentProviderError::Unavailable)?;
        let projection = runtime.block_on(async {
            let request_future = async {
                let response = reqwest::Client::builder()
                    .timeout(remaining)
                    .build()
                    .map_err(|_| EnrichmentProviderError::Unavailable)?
                    .post(endpoint)
                    .json(&serde_json::json!({
                        "id": id.as_str(),
                        "revision": revision.as_str(),
                        "title": title,
                        "body": body,
                    }))
                    .send()
                    .await
                    .map_err(|error| {
                        if error.is_timeout() {
                            cancelled.store(true, Ordering::Release);
                            EnrichmentProviderError::Timeout
                        } else {
                            EnrichmentProviderError::Unavailable
                        }
                    })?;
                if !response.status().is_success() {
                    return Err(EnrichmentProviderError::Unavailable);
                }
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct ProviderResponse {
                    projection: String,
                }
                response
                    .json::<ProviderResponse>()
                    .await
                    .map(|response| response.projection)
                    .map_err(|_| EnrichmentProviderError::Unavailable)
            };
            tokio::pin!(request_future);
            loop {
                tokio::select! {
                    result = &mut request_future => return result,
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {
                        if cancelled.load(Ordering::Acquire) {
                            return Err(EnrichmentProviderError::Cancelled);
                        }
                    }
                }
            }
        })?;
        Ok(EnrichmentResult {
            id,
            expected_revision: revision,
            projection: projection.into_bytes(),
        })
    }
}

impl EnrichmentProvider for RuntimeProvider {
    fn enrich(
        &self,
        request: EnrichmentRequest,
        deadline: Duration,
        cancelled: &AtomicBool,
    ) -> Result<EnrichmentResult, EnrichmentProviderError> {
        self.enrich_fields(
            request.record.id().clone(),
            request.record.revision().clone(),
            request.record.title(),
            request.record.body(),
            deadline,
            cancelled,
        )
    }
}

impl Default for RuntimeProvider {
    fn default() -> Self {
        Self::new()
    }
}
