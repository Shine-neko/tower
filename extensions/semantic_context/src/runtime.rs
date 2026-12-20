//! Production composition of the semantic ports at the public plugin boundary.
use crate::{
    adapters::{
        embedding::{OpenAiCompatibleEmbeddingProvider, ValidatedEmbeddingConfig},
        sqlite::SqliteSemanticIndex,
        workspace::HostContextWorkspaceReadAdapter,
    },
    application::{
        PendingPath, PreparedPath, PublicSemanticOutcome, SemanticApplication,
        SemanticApplicationError, SemanticCancellation, SemanticClock, SemanticTimeouts,
        StagedPath, map_public_outcome,
    },
    *,
};
use extension_protocol::Event;
use extension_sdk::{HostCallError, HostContext};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};

const SEMANTIC_INDEX_METADATA_KEY: &str = "semantic_context_runtime";

#[derive(Debug)]
pub enum RuntimeError {
    InvalidParams,
    Host(HostCallError),
    Serialization,
}

#[derive(Debug)]
pub enum RuntimeConfigError {
    Invalid,
    Operational,
}

impl From<HostCallError> for RuntimeError {
    fn from(error: HostCallError) -> Self {
        Self::Host(error)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticReindexRequest {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticSearchRequestDto {
    query: String,
    limit: u32,
    path_prefixes: Option<Vec<String>>,
    languages: Option<Vec<String>>,
    lexical_rerank: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticRelatedFilesRequest {
    path: String,
    limit: u32,
    path_prefixes: Option<Vec<String>>,
    languages: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticContextForTaskRequest {
    task: String,
    token_budget: u32,
    limit: u32,
    path_prefixes: Option<Vec<String>>,
    languages: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
pub struct SemanticReindexResponse {
    pub status: String,
    pub indexed_files: u64,
    pub indexed_chunks: u64,
    pub generation: u64,
}

#[derive(Debug, Serialize)]
pub struct SemanticSearchHit {
    pub path: String,
    pub start_byte: u64,
    pub end_byte: u64,
    pub score: f32,
    pub language: String,
    pub snippet: String,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct SemanticSearchResponse {
    pub status: String,
    pub hits: Vec<SemanticSearchHit>,
    pub truncated: bool,
}

#[derive(Debug, Serialize)]
pub struct SemanticRelatedFile {
    pub path: String,
    pub score: f32,
    pub reason: String,
}

#[derive(Debug, Serialize)]
pub struct SemanticRelatedFilesResponse {
    pub status: String,
    pub files: Vec<SemanticRelatedFile>,
    pub truncated: bool,
}

#[derive(Debug, Serialize)]
pub struct SemanticContextForTaskResponse {
    pub status: String,
    pub chunks: Vec<SemanticSearchHit>,
    pub estimated_tokens: u32,
    pub truncated: bool,
    pub eligible_unfitted: u32,
}

#[derive(Deserialize)]
struct Config {
    enabled: bool,
    embedding: EmbeddingConfig,
    timeouts: Timeouts,
    chunking: Chunking,
    store: Store,
}
#[derive(Deserialize)]
struct EmbeddingConfig {
    base_url: String,
    model: String,
    timeout_ms: u64,
    batch_size: usize,
    dimensions: Option<usize>,
    #[serde(default)]
    allow_remote: bool,
    api_key_env: Option<String>,
}
#[derive(Deserialize)]
struct Timeouts {
    search_ms: u64,
    reindex_ms: Option<u64>,
}
#[derive(Deserialize)]
struct Chunking {
    target_bytes: usize,
    overlap_bytes: usize,
    max_file_bytes: usize,
}
#[derive(Deserialize)]
struct Store {
    backend: String,
    path: String,
}
struct Clock {
    control: Option<PathBuf>,
}
impl Clock {
    fn production() -> Self {
        Self {
            control: std::env::var_os("TOWER_SEMANTIC_TEST_CLOCK").map(PathBuf::from),
        }
    }
}
impl SemanticClock for Clock {
    fn now(&self) -> Instant {
        match &self.control {
            Some(path) => {
                let offset_ms = std::fs::read_to_string(path)
                    .ok()
                    .and_then(|value| value.trim().parse::<u64>().ok())
                    .unwrap_or(0);
                // HTTP deadlines use real Instants too. Advance that clock
                // rather than freezing it at startup: otherwise short provider
                // budgets expire before a request even starts on a busy host.
                Instant::now() + Duration::from_millis(offset_ms)
            }
            None => Instant::now(),
        }
    }
}

struct Cancellation;
impl SemanticCancellation for Cancellation {
    fn is_cancelled(&self) -> bool {
        false
    }
}

pub struct Runtime {
    provider: Option<OpenAiCompatibleEmbeddingProvider>,
    index: Option<SqliteSemanticIndex>,
    chunking: ChunkingConfig,
    timeouts: SemanticTimeouts,
    processed: u64,
    revision: u64,
    reconciled: bool,
    pending_error: Option<Value>,
    staged: BTreeMap<WorkspacePath, StagedPath>,
    /// Catch-up paths awaiting embeddings, flushed in provider batches.
    pending: BTreeMap<WorkspacePath, PendingPath>,
    batch_size: usize,
    epoch: Option<OperationDeadline>,
    catch_up_retry_required: bool,
    index_fault: bool,
    clock: Clock,
    observe_lifecycle: bool,
}

struct RuntimeComponents {
    provider: Option<OpenAiCompatibleEmbeddingProvider>,
    index: Option<SqliteSemanticIndex>,
    chunking: ChunkingConfig,
    timeouts: SemanticTimeouts,
    batch_size: usize,
}

fn configure_runtime(config: Config) -> Result<RuntimeComponents, RuntimeConfigError> {
    if config.timeouts.search_ms == 0
        || config.timeouts.reindex_ms == Some(0)
        || config.chunking.target_bytes < 4
        || config.chunking.overlap_bytes >= config.chunking.target_bytes
        || config.chunking.max_file_bytes < config.chunking.target_bytes
    {
        return Err(RuntimeConfigError::Invalid);
    }
    let chunking = ChunkingConfig {
        algorithm_version: "v1".into(),
        target_bytes: config.chunking.target_bytes,
        overlap_bytes: config.chunking.overlap_bytes,
        max_file_bytes: config.chunking.max_file_bytes,
    };
    let timeouts = SemanticTimeouts {
        operation: Duration::from_millis(config.timeouts.search_ms),
        rebuild: config.timeouts.reindex_ms.map(Duration::from_millis),
        provider: Duration::from_millis(config.embedding.timeout_ms),
    };
    let batch_size = config.embedding.batch_size;
    if !config.enabled {
        return Ok(RuntimeComponents {
            provider: None,
            index: None,
            chunking,
            timeouts,
            batch_size,
        });
    }

    let provider = OpenAiCompatibleEmbeddingProvider::new(ValidatedEmbeddingConfig {
        base_url: config.embedding.base_url,
        model: config.embedding.model,
        timeout_ms: config.embedding.timeout_ms,
        batch_size: config.embedding.batch_size,
        dimensions: config.embedding.dimensions,
        allow_remote: config.embedding.allow_remote,
        api_key_env: config.embedding.api_key_env,
    })
    .map_err(|_| RuntimeConfigError::Invalid)?;
    if config.store.backend == "sqlite_memory" && config.store.path == ":memory:" {
        let compatibility = IndexCompatibility {
            schema_version: 1,
            chunking_fingerprint: ChunkingFingerprint {
                algorithm_version: chunking.algorithm_version.clone(),
                target_bytes: chunking.target_bytes as u64,
                overlap_bytes: chunking.overlap_bytes as u64,
                max_file_bytes: chunking.max_file_bytes as u64,
            },
            embedding_space: provider.identity(),
            dimensions: config.embedding.dimensions,
        };
        let index = SqliteSemanticIndex::open_in_memory(compatibility)
            .map_err(|_| RuntimeConfigError::Operational)?;
        return Ok(RuntimeComponents {
            provider: Some(provider),
            index: Some(index),
            chunking,
            timeouts,
            batch_size,
        });
    }
    if config.store.backend != "sqlite"
        || config.store.path != ".tower/semantic_context/index.sqlite3"
    {
        return Err(RuntimeConfigError::Invalid);
    }
    // The host validates confinement before spawn; check it again at the
    // only direct filesystem boundary before opening the derived store.
    let root = std::env::current_dir()
        .map_err(|_| RuntimeConfigError::Operational)?
        .canonicalize()
        .map_err(|_| RuntimeConfigError::Operational)?;
    let directory = root.join(".tower/semantic_context");
    std::fs::create_dir_all(&directory).map_err(|_| RuntimeConfigError::Operational)?;
    let directory = directory
        .canonicalize()
        .map_err(|_| RuntimeConfigError::Operational)?;
    if !directory.starts_with(&root) {
        return Err(RuntimeConfigError::Operational);
    }
    let path = directory.join("index.sqlite3");
    if path.exists()
        && !path
            .canonicalize()
            .map_err(|_| RuntimeConfigError::Operational)?
            .starts_with(&root)
    {
        return Err(RuntimeConfigError::Operational);
    }
    let compatibility = IndexCompatibility {
        schema_version: 1,
        chunking_fingerprint: ChunkingFingerprint {
            algorithm_version: chunking.algorithm_version.clone(),
            target_bytes: chunking.target_bytes as u64,
            overlap_bytes: chunking.overlap_bytes as u64,
            max_file_bytes: chunking.max_file_bytes as u64,
        },
        embedding_space: provider.identity(),
        dimensions: config.embedding.dimensions,
    };
    let index = SqliteSemanticIndex::open(path, compatibility)
        .map_err(|_| RuntimeConfigError::Operational)?;
    Ok(RuntimeComponents {
        provider: Some(provider),
        index: Some(index),
        chunking,
        timeouts,
        batch_size,
    })
}

impl Runtime {
    pub fn new(config: Value) -> Result<Self, RuntimeConfigError> {
        let config: Config =
            serde_json::from_value(config).map_err(|_| RuntimeConfigError::Invalid)?;
        let components = configure_runtime(config)?;
        Ok(Self {
            provider: components.provider,
            index: components.index,
            chunking: components.chunking,
            timeouts: components.timeouts,
            processed: 0,
            revision: 0,
            reconciled: false,
            pending_error: None,
            staged: BTreeMap::new(),
            pending: BTreeMap::new(),
            batch_size: components.batch_size,
            epoch: None,
            catch_up_retry_required: false,
            index_fault: false,
            clock: Clock::production(),
            observe_lifecycle: std::env::var_os("TOWER_SEMANTIC_TEST_OBSERVER").is_some(),
        })
    }

    #[cfg(test)]
    pub(crate) fn fail_next_index_read_for_test(&self) {
        self.index
            .as_ref()
            .expect("enabled semantic runtime")
            .fail_next_read();
    }

    #[cfg(test)]
    pub(crate) fn set_operation_timeout_for_test(&mut self, timeout: Duration) {
        self.timeouts.operation = timeout;
    }

    fn observe(&self, marker: &str, host: &mut dyn HostContext) -> Result<(), HostCallError> {
        if !self.observe_lifecycle {
            return Ok(());
        }
        host.log(
            "debug",
            &format!(
                "semantic-test-observer {marker} processed={}",
                self.processed
            ),
        )
    }
    fn app<'a>(
        &'a self,
        workspace: &'a HostContextWorkspaceReadAdapter,
    ) -> SemanticApplication<'a> {
        SemanticApplication::new(
            self.provider.as_ref().expect("enabled"),
            self.index.as_ref().expect("enabled"),
            workspace,
            &self.clock,
            &Cancellation,
            self.timeouts,
        )
        .with_embedding_batch_size(self.batch_size)
    }
    fn disabled(&self) -> bool {
        self.provider.is_none()
    }
    fn prepare_search_host(&self, host: &mut dyn HostContext) -> Result<(), HostCallError> {
        if self.disabled() {
            return Ok(());
        }
        host.index_get(SEMANTIC_INDEX_METADATA_KEY).map(|_| ())
    }
    fn prepare_context_host(&self, host: &mut dyn HostContext) -> Result<(), HostCallError> {
        if self.disabled() {
            return Ok(());
        }
        host.log("debug", "Semantic context query started")
    }
    fn recover_index_fault(&mut self) -> Result<(), SemanticApplicationError> {
        if !self.index_fault {
            return Ok(());
        }
        self.index
            .as_ref()
            .expect("enabled")
            .abort_generation()
            .map_err(SemanticApplicationError::Index)?;
        self.index_fault = false;
        Ok(())
    }
    fn generation(&self) -> u64 {
        self.index
            .as_ref()
            .and_then(|index| index.snapshot().ok())
            .map_or(0, |snapshot| snapshot.generation.0)
    }
    pub async fn event(
        &mut self,
        event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), RuntimeError> {
        let observation = if self.reconciled {
            "live-event-delivered"
        } else {
            "snapshot-event-delivered"
        };
        if self.provider.is_none() {
            self.observe(observation, host)?;
            self.processed = self.processed.saturating_add(1);
            return Ok(());
        }
        let (path, deleted) = match event {
            Event::FileIndexed { path, .. } | Event::FileChanged { path, .. } => (path, false),
            Event::FileDeleted { path } => (path, true),
        };
        let path = WorkspacePath::new(path).map_err(|_| RuntimeError::InvalidParams)?;
        let workspace = if deleted {
            None
        } else {
            Some(HostContextWorkspaceReadAdapter::path(host, path.as_str())?)
        };
        // A fence may only count an event after every fallible HostContext
        // preparation step has completed. Otherwise a rejected event can make
        // an empty staged snapshot appear complete.
        self.observe(observation, host)?;
        self.processed = self.processed.saturating_add(1);
        self.revision += 1;
        // Snapshot events are reconciled together at the first ordering fence.
        // Live changes use the same application and durable path mutations.
        if !self.reconciled {
            let epoch = self
                .epoch
                .get_or_insert_with(|| {
                    OperationDeadline::for_operation(
                        self.timeouts
                            .rebuild
                            .map(|budget| self.clock.now() + budget),
                        SemanticOperation::CatchUp,
                        self.timeouts
                            .rebuild
                            .map(|budget| budget.as_millis() as u64),
                    )
                })
                .clone();
            if deleted {
                self.staged.remove(&path);
                self.pending.remove(&path);
                return Ok(());
            }
            match self
                .app(
                    workspace
                        .as_ref()
                        .expect("non-deleted event has workspace view"),
                )
                .plan_path(&path, PathRevision(self.revision), &self.chunking, &epoch)
                .await
            {
                Ok(PreparedPath::Ready(replacement)) => {
                    self.pending.remove(&path);
                    self.staged.insert(
                        path,
                        StagedPath {
                            replacement,
                            reused: true,
                        },
                    );
                }
                Ok(PreparedPath::NeedsEmbedding(pending)) => {
                    self.staged.remove(&path);
                    self.pending.insert(path, pending);
                    let outstanding: usize =
                        self.pending.values().map(PendingPath::outstanding).sum();
                    if outstanding >= self.batch_size
                        && let Err(error) = self.flush_full_batches(&epoch).await
                    {
                        self.pending_error = Some(public_error(error));
                    }
                }
                Err(SemanticApplicationError::Workspace(
                    WorkspaceReadError::NotFound
                    | WorkspaceReadError::UnsupportedFileType
                    | WorkspaceReadError::InvalidUtf8,
                ))
                | Err(SemanticApplicationError::Domain(SemanticDomainError::DocumentTooLarge {
                    ..
                })) => {
                    self.staged.remove(&path);
                    self.pending.remove(&path);
                }
                Err(error) => {
                    self.pending_error = Some(public_error(error));
                }
            }
            return Ok(());
        }
        if let Err(error) = self.recover_index_fault() {
            self.pending_error = Some(public_error(error));
            return Ok(());
        }
        let result = if deleted {
            self.index
                .as_ref()
                .expect("enabled")
                .delete_path(&path, PathRevision(self.revision))
                .map_err(SemanticApplicationError::Index)
        } else {
            self.app(
                workspace
                    .as_ref()
                    .expect("non-deleted event has workspace view"),
            )
            .replace_path(&path, PathRevision(self.revision), &self.chunking)
            .await
        };
        if let Err(error) = result {
            self.pending_error = Some(public_error(error));
        }
        Ok(())
    }
    /// Send the complete batches available among pending paths, stage the
    /// paths they finish and keep the remainder for later events or the fence.
    async fn flush_full_batches(
        &mut self,
        epoch: &OperationDeadline,
    ) -> Result<(), SemanticApplicationError> {
        let pending: Vec<_> = std::mem::take(&mut self.pending).into_values().collect();
        let workspace = HostContextWorkspaceReadAdapter::default();
        let (ready, remainder) = self
            .app(&workspace)
            .embed_full_batches(pending, epoch)
            .await?;
        for replacement in ready {
            self.staged.insert(
                replacement.path.clone(),
                StagedPath {
                    replacement,
                    reused: false,
                },
            );
        }
        for path in remainder {
            self.pending.insert(path.path().clone(), path);
        }
        Ok(())
    }
    /// Embed what is still pending, then align vector widths across reused
    /// and fresh paths before the epoch is published.
    async fn finish_epoch(
        &mut self,
        epoch: &OperationDeadline,
    ) -> Result<Vec<PathReplacement>, SemanticApplicationError> {
        self.flush_pending(epoch).await?;
        let staged = std::mem::take(&mut self.staged).into_values().collect();
        let workspace = HostContextWorkspaceReadAdapter::default();
        self.app(&workspace).reconcile_widths(staged, epoch).await
    }
    /// Embed every pending catch-up path and stage its replacement.
    async fn flush_pending(
        &mut self,
        epoch: &OperationDeadline,
    ) -> Result<(), SemanticApplicationError> {
        let pending: Vec<_> = std::mem::take(&mut self.pending).into_values().collect();
        if pending.is_empty() {
            return Ok(());
        }
        let workspace = HostContextWorkspaceReadAdapter::default();
        for replacement in self.app(&workspace).embed_pending(pending, epoch).await? {
            self.staged.insert(
                replacement.path.clone(),
                StagedPath {
                    replacement,
                    reused: false,
                },
            );
        }
        Ok(())
    }
    async fn rebuild(
        &mut self,
        operation: SemanticOperation,
        workspace: &HostContextWorkspaceReadAdapter,
    ) -> Result<Value, SemanticApplicationError> {
        // Prepare through domain ports before touching SQLite's shadow generation.
        // Failed provider/deadline work cannot publish or divert later live writes.
        let replacements = self
            .app(workspace)
            .prepare_rebuild(&self.chunking, operation)
            .await?;
        self.publish(replacements)
    }
    fn publish(
        &mut self,
        replacements: Vec<PathReplacement>,
    ) -> Result<Value, SemanticApplicationError> {
        let index = self.index.as_ref().expect("enabled");
        let previous = index.snapshot().map_err(SemanticApplicationError::Index)?;
        let generation = RebuiltGeneration {
            id: GenerationId(previous.generation.0 + 1),
        };
        index
            .begin_generation(generation.clone())
            .map_err(SemanticApplicationError::Index)?;
        let files = replacements.len();
        let chunks: usize = replacements
            .iter()
            .map(|path| path.indexed_chunks.len())
            .sum();
        let commit = (|| {
            for replacement in replacements {
                index.replace_path(replacement)?;
            }
            index.publish_generation(generation)
        })();
        let id = match commit {
            Ok(id) => id,
            Err(error) => {
                if let Err(abort_error) = index.abort_generation() {
                    self.index_fault = true;
                    return Err(SemanticApplicationError::Index(abort_error));
                }
                return Err(SemanticApplicationError::Index(error));
            }
        };
        self.revision = self.revision.max(1);
        serialize(SemanticReindexResponse {
            status: "ok".to_owned(),
            indexed_files: u64::try_from(files).unwrap_or(u64::MAX),
            indexed_chunks: u64::try_from(chunks).unwrap_or(u64::MAX),
            generation: id.0,
        })
        .map_err(|_| SemanticApplicationError::Index(SemanticIndexError::Storage))
    }
    fn request(
        &self,
        text: String,
        limit: u32,
        prefixes: Option<Vec<String>>,
        languages: Option<Vec<String>>,
        lexical: bool,
    ) -> Result<SemanticSearchRequest, ()> {
        if limit > 1000 {
            return Err(());
        }
        let prefixes = prefixes.unwrap_or_default();
        for prefix in &prefixes {
            if !prefix.is_empty() && WorkspacePath::new(prefix.clone()).is_err() {
                return Err(());
            }
        }
        let paths = if prefixes.is_empty() || prefixes.iter().any(String::is_empty) {
            Vec::new()
        } else {
            self.index
                .as_ref()
                .and_then(|i| i.snapshot().ok())
                .map(|s| {
                    s.paths
                        .into_iter()
                        .filter(|p| prefixes.iter().any(|prefix| p.as_str().starts_with(prefix)))
                        .collect()
                })
                .unwrap_or_default()
        };
        // An unmatched prefix must not become an unrestricted empty filter.
        let paths =
            if !prefixes.is_empty() && !prefixes.iter().any(String::is_empty) && paths.is_empty() {
                vec![WorkspacePath::new("__no_matching_semantic_path__".into()).map_err(|_| ())?]
            } else {
                paths
            };
        Ok(SemanticSearchRequest {
            query_text: text,
            limit: limit as usize,
            filters: SemanticFilter {
                paths,
                languages: languages.unwrap_or_default(),
            },
            lexical_reranking: lexical,
        })
    }
    pub async fn dispatch(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, RuntimeError> {
        match name {
            "semantic_reindex" => self.dispatch_reindex(params, host).await,
            "semantic_search" => self.dispatch_search(params, host).await,
            "semantic_related_files" => self.dispatch_related_files(params, host).await,
            "semantic_context_for_task" => self.dispatch_context_for_task(params, host).await,
            "_tower_catch_up_fence" => self.dispatch_catch_up_fence(params, host).await,
            _ => Err(RuntimeError::InvalidParams),
        }
    }

    async fn dispatch_reindex(
        &mut self,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, RuntimeError> {
        serde_json::from_value::<SemanticReindexRequest>(params)
            .map_err(|_| RuntimeError::InvalidParams)?;
        if self.provider.is_none() {
            return Ok(unsupported());
        }
        if let Err(error) = self.recover_index_fault() {
            return Ok(public_error(error));
        }
        let workspace = HostContextWorkspaceReadAdapter::inventory(host)?;
        Ok(self
            .rebuild(SemanticOperation::Reindex, &workspace)
            .await
            .unwrap_or_else(public_error))
    }

    async fn dispatch_search(
        &self,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, RuntimeError> {
        let q: SemanticSearchRequestDto =
            serde_json::from_value(params).map_err(|_| RuntimeError::InvalidParams)?;
        let request = self
            .request(
                q.query,
                q.limit,
                q.path_prefixes,
                q.languages,
                q.lexical_rerank.unwrap_or(false),
            )
            .map_err(|_| RuntimeError::InvalidParams)?;
        if self.provider.is_none() {
            return Ok(unsupported());
        }
        self.prepare_search_host(host)?;
        if request.query_text.is_empty() || request.limit == 0 {
            return serialize(SemanticSearchResponse {
                status: "ok".to_owned(),
                hits: Vec::new(),
                truncated: false,
            });
        }
        let workspace = HostContextWorkspaceReadAdapter::default();
        Ok(match self.app(&workspace).search(&request).await {
            Ok(hits) => serialize(SemanticSearchResponse {
                status: "ok".to_owned(),
                hits: hits.iter().map(hit).collect(),
                truncated: false,
            })?,
            Err(error) => {
                let _ = host.log("warn", "Embedding provider request failed");
                public_error(error)
            }
        })
    }

    async fn dispatch_related_files(
        &self,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, RuntimeError> {
        let q: SemanticRelatedFilesRequest =
            serde_json::from_value(params).map_err(|_| RuntimeError::InvalidParams)?;
        let path = WorkspacePath::new(q.path).map_err(|_| RuntimeError::InvalidParams)?;
        let request = self
            .request(String::new(), q.limit, q.path_prefixes, q.languages, false)
            .map_err(|_| RuntimeError::InvalidParams)?;
        if self.provider.is_none() {
            return Ok(unsupported());
        }
        self.prepare_search_host(host)?;
        if request.limit == 0 {
            return serialize(SemanticRelatedFilesResponse {
                status: "ok".to_owned(),
                files: Vec::new(),
                truncated: false,
            });
        }
        let workspace = HostContextWorkspaceReadAdapter::path(host, path.as_str())?;
        Ok(
            match self
                .app(&workspace)
                .related_files(&path, &request, &self.chunking)
                .await
            {
                Ok(files) => serialize(SemanticRelatedFilesResponse {
                    status: "ok".to_owned(),
                    files: files
                        .iter()
                        .map(|file| SemanticRelatedFile {
                            path: file.path.as_str().to_owned(),
                            score: file.score,
                            reason: "semantic_similarity".to_owned(),
                        })
                        .collect(),
                    truncated: false,
                })?,
                Err(error) => public_error(error),
            },
        )
    }

    async fn dispatch_context_for_task(
        &self,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, RuntimeError> {
        let q: SemanticContextForTaskRequest =
            serde_json::from_value(params).map_err(|_| RuntimeError::InvalidParams)?;
        if q.token_budget > 1_000_000 {
            return Err(RuntimeError::InvalidParams);
        }
        let mut request = self
            .request(q.task, q.limit, q.path_prefixes, q.languages, false)
            .map_err(|_| RuntimeError::InvalidParams)?;
        if self.provider.is_none() {
            return Ok(unsupported());
        }
        self.prepare_context_host(host)?;
        if request.query_text.is_empty() || q.token_budget == 0 || q.limit == 0 {
            return Ok(self.empty_task_context(&request));
        }
        request.limit = usize::MAX;
        let workspace = HostContextWorkspaceReadAdapter::default();
        Ok(
            match self
                .app(&workspace)
                .context_for_task_with_hits(&request, q.token_budget, q.limit as usize)
                .await
            {
                Ok((hits, context)) => {
                    let chunks: Vec<_> = context
                        .chunks
                        .iter()
                        .filter_map(|chunk| {
                            hits.iter()
                                .find(|hit| hit.chunk.chunk_hash == chunk.chunk_hash)
                        })
                        .map(hit)
                        .collect();
                    serialize(SemanticContextForTaskResponse {
                        status: "ok".to_owned(),
                        chunks,
                        estimated_tokens: context.tokens_used,
                        truncated: context.truncated,
                        eligible_unfitted: u32::try_from(context.eligible_unfitted)
                            .unwrap_or(u32::MAX),
                    })?
                }
                Err(error) => public_error(error),
            },
        )
    }

    fn empty_task_context(&self, request: &SemanticSearchRequest) -> Value {
        match self.index.as_ref().expect("enabled").snapshot() {
            Ok(snapshot) => {
                let eligible = snapshot
                    .chunks
                    .iter()
                    .filter(|indexed| {
                        (request.filters.paths.is_empty()
                            || request.filters.paths.contains(&indexed.chunk.path))
                            && (request.filters.languages.is_empty()
                                || request.filters.languages.contains(&indexed.chunk.language))
                    })
                    .count();
                serialize(SemanticContextForTaskResponse {
                    status: "ok".to_owned(),
                    chunks: Vec::new(),
                    estimated_tokens: 0,
                    truncated: eligible > 0,
                    eligible_unfitted: u32::try_from(eligible).unwrap_or(u32::MAX),
                })
                .unwrap_or_else(|_| {
                    public_error(SemanticApplicationError::Index(SemanticIndexError::Storage))
                })
            }
            Err(error) => public_error(SemanticApplicationError::Index(error)),
        }
    }

    async fn dispatch_catch_up_fence(
        &mut self,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, RuntimeError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Fence {
            epoch: u64,
            delivered_events: u64,
        }
        let fence: Fence =
            serde_json::from_value(params).map_err(|_| RuntimeError::InvalidParams)?;
        if fence.delivered_events != self.processed {
            return Ok(
                json!({"epoch":fence.epoch,"processed_events":self.processed,"ready":false,"generation":self.generation()}),
            );
        }
        if self.provider.is_some() && !self.reconciled {
            if let Err(error) = self.recover_index_fault() {
                return Ok(self.catch_up_failure(error));
            }
            if let Some(error) = self.take_pending_catch_up_failure() {
                return Ok(error);
            }
            if let Some(epoch) = &self.epoch
                && epoch
                    .deadline()
                    .is_some_and(|deadline| self.clock.now() >= deadline)
            {
                let budget_ms = epoch.budget_ms();
                self.epoch = None;
                self.staged.clear();
                self.pending.clear();
                self.pending_error = None;
                self.catch_up_retry_required = true;
                let error = SemanticApplicationError::Operation(SemanticOperationError::TimedOut {
                    operation: SemanticOperation::CatchUp,
                    layer: DeadlineLayer::Semantic,
                    budget_ms,
                });
                return Ok(self.catch_up_failure(error));
            }
            if self.catch_up_retry_required {
                let workspace = HostContextWorkspaceReadAdapter::inventory(host)?;
                if let Err(error) = self.rebuild(SemanticOperation::CatchUp, &workspace).await {
                    return Ok(self.catch_up_failure(error));
                }
                self.catch_up_retry_required = false;
            } else {
                let prepared = match self.epoch.clone() {
                    Some(epoch) => self.finish_epoch(&epoch).await,
                    None => Ok(Vec::new()),
                };
                let replacements = match prepared {
                    Ok(replacements) => replacements,
                    Err(error) => {
                        self.epoch = None;
                        self.staged.clear();
                        self.pending.clear();
                        self.catch_up_retry_required = true;
                        return Ok(self.catch_up_failure(error));
                    }
                };
                if let Err(error) = self.publish(replacements) {
                    return Ok(self.catch_up_failure(error));
                }
            }
            self.epoch = None;
            self.staged.clear();
            self.pending.clear();
        }
        if let Some(error) = self.pending_error.take() {
            return Ok(error);
        }
        self.reconciled = true;
        let generation = self
            .index
            .as_ref()
            .and_then(|index| index.snapshot().ok())
            .map_or(0, |snapshot| snapshot.generation.0);
        self.observe("catch-up-fence-complete", host)?;
        Ok(
            json!({"epoch":fence.epoch,"processed_events":self.processed,"ready":true,"generation":generation}),
        )
    }

    fn catch_up_failure(&self, error: SemanticApplicationError) -> Value {
        let mut result = public_error(error);
        result["ready"] = json!(false);
        result["generation"] = json!(self.generation());
        result
    }

    fn take_pending_catch_up_failure(&mut self) -> Option<Value> {
        let mut result = self.pending_error.take()?;
        self.epoch = None;
        self.staged.clear();
        self.pending.clear();
        self.catch_up_retry_required = true;
        result["ready"] = json!(false);
        result["generation"] = json!(self.generation());
        Some(result)
    }
}

fn unsupported() -> Value {
    json!({"status":"unsupported","reason":"provider_not_configured"})
}
fn hit(hit: &RankedHit) -> SemanticSearchHit {
    SemanticSearchHit {
        path: hit.chunk.path.as_str().to_owned(),
        start_byte: u64::try_from(hit.chunk.start_byte).unwrap_or(u64::MAX),
        end_byte: u64::try_from(hit.chunk.end_byte).unwrap_or(u64::MAX),
        score: hit.final_score,
        language: hit.chunk.language.clone(),
        snippet: hit.chunk.snippet.as_str().to_owned(),
        reason: "semantic_similarity".to_owned(),
    }
}
fn serialize(value: impl Serialize) -> Result<Value, RuntimeError> {
    serde_json::to_value(value).map_err(|_| RuntimeError::Serialization)
}
fn public_error(error: SemanticApplicationError) -> Value {
    let outcome = match error {
        SemanticApplicationError::Provider(e) => PublicSemanticOutcome::Provider(e),
        SemanticApplicationError::Index(e) => PublicSemanticOutcome::Index(e),
        SemanticApplicationError::Operation(e) => PublicSemanticOutcome::Operation(e),
        SemanticApplicationError::Workspace(_) | SemanticApplicationError::Domain(_) => {
            PublicSemanticOutcome::Index(SemanticIndexError::Storage)
        }
    };
    let response = map_public_outcome(outcome);
    let mut value = json!({"status":response.status,"message":response.message});
    if let Some(code) = response.code {
        value["code"] = json!(code);
    }
    if let Some(reason) = response.reason {
        value["reason"] = json!(reason);
    }
    if let Some(timeout) = response.timeout {
        let operation = match timeout.operation {
            SemanticOperation::Search => "search",
            SemanticOperation::RelatedFiles => "related_files",
            SemanticOperation::ContextForTask => "context_for_task",
            SemanticOperation::Reindex => "reindex",
            SemanticOperation::CatchUp => "catch_up",
            SemanticOperation::FileUpdate => "file_update",
            SemanticOperation::Embedding => "embedding",
        };
        value["timeout"] = json!({"operation":operation,"layer":match timeout.layer { DeadlineLayer::Semantic => "semantic", DeadlineLayer::Provider => "provider" },"budget_ms":timeout.budget_ms});
    }
    value
}

#[cfg(test)]
mod clock_tests {
    use super::*;

    #[test]
    fn controlled_clock_tracks_real_time_and_applies_the_requested_offset() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("clock-ms");
        std::fs::write(&path, "0").unwrap();
        let clock = Clock {
            control: Some(path.clone()),
        };
        let first = clock.now();
        std::thread::sleep(Duration::from_millis(20));
        let real_now = Instant::now();
        let later = clock.now();
        assert!(later >= real_now);
        assert!(later > first);

        std::fs::write(&path, "101").unwrap();
        let real_now = Instant::now();
        assert!(clock.now() >= real_now + Duration::from_millis(101));
    }
}
