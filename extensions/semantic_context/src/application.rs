use std::time::{Duration, Instant};

use crate::{
    ChunkingConfig, DeadlineLayer, EmbeddingOrigin, EmbeddingProviderError, EmbeddingProviderPort,
    EmbeddingRequest, EmbeddingVector, IndexedChunk, IndexedEmbedding, OperationDeadline,
    PathReplacement, PathRevision, RankedHit, RelatedFile, SemanticChunk, SemanticDomainError,
    SemanticIndexError, SemanticIndexPort, SemanticOperation, SemanticOperationError,
    SemanticSearchRequest, TaskContext, WorkspacePath, WorkspaceReadError, WorkspaceReadPort,
    chunking::chunk_document,
    retrieval::{
        context_for_task_with_check, fused_task_search_with_check, related_files_with_check,
        semantic_search_with_check,
    },
    task_query::{split_task_queries, task_identifiers},
};

pub trait SemanticClock: Send + Sync {
    fn now(&self) -> Instant;
}

pub trait SemanticCancellation: Send + Sync {
    fn is_cancelled(&self) -> bool;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SemanticTimeouts {
    pub operation: Duration,
    pub rebuild: Option<Duration>,
    pub provider: Duration,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SemanticApplicationError {
    Operation(SemanticOperationError),
    Provider(EmbeddingProviderError),
    Index(SemanticIndexError),
    Workspace(WorkspaceReadError),
    Domain(SemanticDomainError),
}

/// A path whose chunks could not be reused and still need embeddings. It may
/// be partly embedded when a batch boundary split it.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingPath {
    path: WorkspacePath,
    revision: PathRevision,
    chunks: Vec<SemanticChunk>,
    embedded: Vec<EmbeddingVector>,
}

impl PendingPath {
    pub fn new(path: WorkspacePath, revision: PathRevision, chunks: Vec<SemanticChunk>) -> Self {
        Self {
            path,
            revision,
            chunks,
            embedded: Vec::new(),
        }
    }

    pub fn path(&self) -> &WorkspacePath {
        &self.path
    }

    /// Chunks still waiting for a vector.
    pub fn outstanding(&self) -> usize {
        self.chunks.len() - self.embedded.len()
    }

    fn into_replacement(self, origin: EmbeddingOrigin) -> PathReplacement {
        PathReplacement {
            path: self.path,
            revision: self.revision,
            indexed_chunks: self
                .chunks
                .into_iter()
                .zip(self.embedded)
                .map(|(chunk, embedding)| IndexedChunk { chunk, embedding })
                .collect(),
            embedded_by: Some(origin),
        }
    }
}

/// A catch-up replacement ready for publication, and whether its vectors were
/// reused from the index rather than embedded in this epoch.
#[derive(Clone, Debug, PartialEq)]
pub struct StagedPath {
    pub replacement: PathReplacement,
    pub reused: bool,
}

/// The outcome of planning one catch-up path.
#[derive(Clone, Debug, PartialEq)]
pub enum PreparedPath {
    /// Every chunk was reused from the index (or the file has none).
    Ready(PathReplacement),
    /// The path changed, or the stored chunks came from another chunking or
    /// embedding configuration.
    NeedsEmbedding(PendingPath),
}

pub struct SemanticApplication<'a> {
    provider: &'a dyn EmbeddingProviderPort,
    index: &'a dyn SemanticIndexPort,
    workspace: &'a dyn WorkspaceReadPort,
    clock: &'a dyn SemanticClock,
    cancellation: &'a dyn SemanticCancellation,
    timeouts: SemanticTimeouts,
    embedding_batch_size: usize,
}

impl<'a> SemanticApplication<'a> {
    pub fn new(
        provider: &'a dyn EmbeddingProviderPort,
        index: &'a dyn SemanticIndexPort,
        workspace: &'a dyn WorkspaceReadPort,
        clock: &'a dyn SemanticClock,
        cancellation: &'a dyn SemanticCancellation,
        timeouts: SemanticTimeouts,
    ) -> Self {
        Self {
            provider,
            index,
            workspace,
            clock,
            cancellation,
            timeouts,
            embedding_batch_size: 1,
        }
    }

    /// Maximum inputs per provider request when catch-up or rebuild embeds
    /// pending chunks. Defaults to one input per request.
    pub fn with_embedding_batch_size(mut self, batch_size: usize) -> Self {
        self.embedding_batch_size = batch_size.max(1);
        self
    }

    pub async fn search(
        &self,
        request: &SemanticSearchRequest,
    ) -> Result<Vec<RankedHit>, SemanticApplicationError> {
        self.query_hits(request, SemanticOperation::Search).await
    }

    pub async fn context_candidates(
        &self,
        request: &SemanticSearchRequest,
    ) -> Result<Vec<RankedHit>, SemanticApplicationError> {
        let operation = self.operation_deadline(
            SemanticOperation::ContextForTask,
            Some(self.timeouts.operation),
        );
        self.task_hits(request, &operation).await
    }

    async fn query_hits(
        &self,
        request: &SemanticSearchRequest,
        kind: SemanticOperation,
    ) -> Result<Vec<RankedHit>, SemanticApplicationError> {
        let operation = self.operation_deadline(kind, Some(self.timeouts.operation));
        self.check_active(&operation)?;
        let snapshot = self
            .index
            .snapshot()
            .map_err(SemanticApplicationError::Index)?;
        let vectors = self
            .embed_once(vec![request.query_text.clone()], &operation)
            .await?;
        self.check_active(&operation)?;
        semantic_search_with_check(&snapshot, &vectors[0], request, || {
            self.check_active(&operation)
        })
    }

    pub async fn related_files(
        &self,
        source_path: &WorkspacePath,
        request: &SemanticSearchRequest,
        chunking: &ChunkingConfig,
    ) -> Result<Vec<RelatedFile>, SemanticApplicationError> {
        let operation = self.operation_deadline(
            SemanticOperation::RelatedFiles,
            Some(self.timeouts.operation),
        );
        self.check_active(&operation)?;
        let mut document = self
            .workspace
            .read_file(source_path)
            .await
            .map_err(SemanticApplicationError::Workspace)?;
        if let Some(spans) = self
            .workspace
            .symbol_spans(source_path)
            .await
            .map_err(SemanticApplicationError::Workspace)?
        {
            document.symbol_spans = spans;
        }
        let chunks =
            chunk_document(&document, chunking).map_err(SemanticApplicationError::Domain)?;
        let snapshot = self
            .index
            .snapshot()
            .map_err(SemanticApplicationError::Index)?;
        let mut hits = Vec::new();
        for chunk in chunks {
            let vectors = self
                .embed_once(vec![chunk.snippet.as_str().to_owned()], &operation)
                .await?;
            hits.extend(semantic_search_with_check(
                &snapshot,
                &vectors[0],
                request,
                || self.check_active(&operation),
            )?);
        }
        self.check_active(&operation)?;
        related_files_with_check(&hits, request.limit, || self.check_active(&operation))
    }

    pub async fn context_for_task(
        &self,
        request: &SemanticSearchRequest,
        token_budget: u32,
    ) -> Result<TaskContext, SemanticApplicationError> {
        self.context_for_task_with_hits(request, token_budget, request.limit)
            .await
            .map(|(_, context)| context)
    }

    pub async fn context_for_task_with_hits(
        &self,
        request: &SemanticSearchRequest,
        token_budget: u32,
        limit: usize,
    ) -> Result<(Vec<RankedHit>, TaskContext), SemanticApplicationError> {
        let operation = self.operation_deadline(
            SemanticOperation::ContextForTask,
            Some(self.timeouts.operation),
        );
        let hits = self.task_hits(request, &operation).await?;
        let context = context_for_task_with_check(&hits, token_budget, limit, || {
            self.check_active(&operation)
        })?;
        self.check_active(&operation)?;
        Ok((hits, context))
    }

    /// Rank the chunks for a task. A short task is one query, as for a search.
    /// A long one is split into sub-queries embedded in one batched provider
    /// call, scored together in one pass over the index, keeping each chunk's
    /// best score, with the identifiers the task names promoting the chunks
    /// which mention them.
    async fn task_hits(
        &self,
        request: &SemanticSearchRequest,
        operation: &OperationDeadline,
    ) -> Result<Vec<RankedHit>, SemanticApplicationError> {
        self.check_active(operation)?;
        let snapshot = self
            .index
            .snapshot()
            .map_err(SemanticApplicationError::Index)?;
        let queries = split_task_queries(&request.query_text);
        let single = queries.len() == 1;
        let vectors = self.embed_once(queries, operation).await?;
        self.check_active(operation)?;
        if single {
            return semantic_search_with_check(&snapshot, &vectors[0], request, || {
                self.check_active(operation)
            });
        }
        fused_task_search_with_check(
            &snapshot,
            &vectors,
            request,
            &task_identifiers(&request.query_text),
            || self.check_active(operation),
        )
    }

    pub async fn replace_path(
        &self,
        path: &crate::WorkspacePath,
        revision: PathRevision,
        chunking: &ChunkingConfig,
    ) -> Result<crate::RevisionOutcome, SemanticApplicationError> {
        let operation =
            self.operation_deadline(SemanticOperation::FileUpdate, self.timeouts.rebuild);
        self.check_active(&operation)?;
        let document = self
            .workspace
            .read_file(path)
            .await
            .map_err(SemanticApplicationError::Workspace)?;
        let chunks =
            chunk_document(&document, chunking).map_err(SemanticApplicationError::Domain)?;
        let inputs = chunks
            .iter()
            .map(|chunk| chunk.snippet.as_str().to_owned())
            .collect();
        let vectors = self.embed_once(inputs, &operation).await?;
        self.check_active(&operation)?;
        self.index
            .replace_path(PathReplacement {
                path: path.clone(),
                revision,
                indexed_chunks: chunks
                    .into_iter()
                    .zip(vectors)
                    .map(|(chunk, embedding)| IndexedChunk { chunk, embedding })
                    .collect(),
                embedded_by: Some(self.origin()),
            })
            .map_err(SemanticApplicationError::Index)
    }

    /// Read and chunk one path under an enclosing epoch or rebuild deadline,
    /// reusing the stored embeddings when the index already holds the same
    /// chunks from the same embedding space.
    pub async fn plan_path(
        &self,
        path: &WorkspacePath,
        revision: PathRevision,
        chunking: &ChunkingConfig,
        operation: &OperationDeadline,
    ) -> Result<PreparedPath, SemanticApplicationError> {
        self.plan(path, revision, chunking, operation, true).await
    }

    async fn plan(
        &self,
        path: &WorkspacePath,
        revision: PathRevision,
        chunking: &ChunkingConfig,
        operation: &OperationDeadline,
        reuse: bool,
    ) -> Result<PreparedPath, SemanticApplicationError> {
        self.check_active(operation)?;
        let document = self
            .workspace
            .read_file(path)
            .await
            .map_err(SemanticApplicationError::Workspace)?;
        let chunks =
            chunk_document(&document, chunking).map_err(SemanticApplicationError::Domain)?;
        let endpoint = self.provider.endpoint();
        let reused = if chunks.is_empty() {
            Some(Vec::new())
        } else if reuse {
            // A failed lookup only costs the reuse: the path is embedded again.
            self.index
                .indexed_path(path)
                .ok()
                .flatten()
                .and_then(|stored| {
                    stored.reusable_for(&chunks, &self.provider.identity(), &endpoint)
                })
        } else {
            None
        };
        self.check_active(operation)?;
        Ok(match reused {
            Some(indexed_chunks) => PreparedPath::Ready(PathReplacement {
                path: path.clone(),
                revision,
                indexed_chunks,
                embedded_by: Some(EmbeddingOrigin {
                    space: self.provider.identity(),
                    endpoint,
                }),
            }),
            None => PreparedPath::NeedsEmbedding(PendingPath::new(path.clone(), revision, chunks)),
        })
    }

    /// Embed every outstanding chunk of `pending`, packing chunks across paths
    /// into requests of at most `embedding_batch_size` inputs. Each request
    /// gets a fresh provider deadline bounded by `operation`.
    pub async fn embed_pending(
        &self,
        pending: Vec<PendingPath>,
        operation: &OperationDeadline,
    ) -> Result<Vec<PathReplacement>, SemanticApplicationError> {
        let (ready, remainder) = self.embed_batches(pending, operation, false).await?;
        debug_assert!(remainder.is_empty());
        Ok(ready)
    }

    /// Like `embed_pending`, but sends only complete batches. Paths that are
    /// not fully embedded come back, keeping the vectors they already have, so
    /// a later call can finish them in a full batch.
    pub async fn embed_full_batches(
        &self,
        pending: Vec<PendingPath>,
        operation: &OperationDeadline,
    ) -> Result<(Vec<PathReplacement>, Vec<PendingPath>), SemanticApplicationError> {
        self.embed_batches(pending, operation, true).await
    }

    async fn embed_batches(
        &self,
        mut pending: Vec<PendingPath>,
        operation: &OperationDeadline,
        complete_only: bool,
    ) -> Result<(Vec<PathReplacement>, Vec<PendingPath>), SemanticApplicationError> {
        self.check_active(operation)?;
        let batch_size = self.embedding_batch_size;
        let outstanding: usize = pending.iter().map(PendingPath::outstanding).sum();
        let requests = if complete_only {
            outstanding / batch_size
        } else {
            outstanding.div_ceil(batch_size)
        };
        let mut cursor = 0;
        for _ in 0..requests {
            // Only one request's snippets are copied at a time.
            let mut targets = Vec::with_capacity(batch_size);
            let mut inputs = Vec::with_capacity(batch_size);
            let mut in_flight = 0;
            while inputs.len() < batch_size && cursor < pending.len() {
                let path = &pending[cursor];
                let next = path.embedded.len() + in_flight;
                if next == path.chunks.len() {
                    cursor += 1;
                    in_flight = 0;
                    continue;
                }
                inputs.push(path.chunks[next].snippet.as_str().to_owned());
                targets.push(cursor);
                in_flight += 1;
            }
            let vectors = self.embed_once(inputs, operation).await?;
            for (target, vector) in targets.into_iter().zip(vectors) {
                pending[target].embedded.push(vector);
            }
        }
        self.check_active(operation)?;
        let origin = self.origin();
        let (complete, remainder): (Vec<_>, Vec<_>) = pending
            .into_iter()
            .partition(|path| path.outstanding() == 0);
        Ok((
            complete
                .into_iter()
                .map(|path| path.into_replacement(origin.clone()))
                .collect(),
            remainder,
        ))
    }

    /// Make every vector of an epoch share one width before publication.
    ///
    /// With configured dimensions the provider and the reuse rule already
    /// enforce them. Without, the width is learned from this epoch's fresh
    /// vectors, or from one probe request when everything was reused, and any
    /// reused path of another width is embedded again: the provider changed
    /// its output under the same model and endpoint.
    pub async fn reconcile_widths(
        &self,
        staged: Vec<StagedPath>,
        operation: &OperationDeadline,
    ) -> Result<Vec<PathReplacement>, SemanticApplicationError> {
        if self.provider.identity().dimensions.is_some() {
            return Ok(staged.into_iter().map(|path| path.replacement).collect());
        }
        let widths = |path: &StagedPath| {
            path.replacement
                .indexed_chunks
                .iter()
                .map(|indexed| indexed.embedding.values.len())
                .collect::<Vec<_>>()
        };
        let mut fresh: Vec<usize> = staged
            .iter()
            .filter(|path| !path.reused)
            .flat_map(widths)
            .collect();
        if fresh.is_empty()
            && let Some(probe) = staged
                .iter()
                .filter(|path| path.reused)
                .find_map(|path| path.replacement.indexed_chunks.first())
        {
            let vectors = self
                .embed_once(vec![probe.chunk.snippet.as_str().to_owned()], operation)
                .await?;
            fresh.extend(vectors.iter().map(|vector| vector.values.len()));
        }
        let Some(&reference) = fresh.first() else {
            return Ok(staged.into_iter().map(|path| path.replacement).collect());
        };
        let consistent = |found: &[usize]| match found.iter().find(|width| **width != reference) {
            Some(&actual) => Err(SemanticApplicationError::Provider(
                EmbeddingProviderError::DimensionMismatch {
                    expected: reference,
                    actual,
                },
            )),
            None => Ok(()),
        };
        consistent(&fresh)?;
        let (stale, mut current): (Vec<_>, Vec<_>) = staged
            .into_iter()
            .partition(|path| path.reused && widths(path).iter().any(|width| *width != reference));
        if !stale.is_empty() {
            let redone = self
                .embed_pending(
                    stale
                        .into_iter()
                        .map(|path| {
                            let replacement = path.replacement;
                            PendingPath::new(
                                replacement.path,
                                replacement.revision,
                                replacement
                                    .indexed_chunks
                                    .into_iter()
                                    .map(|indexed| indexed.chunk)
                                    .collect(),
                            )
                        })
                        .collect(),
                    operation,
                )
                .await?;
            for replacement in redone {
                let path = StagedPath {
                    replacement,
                    reused: false,
                };
                consistent(&widths(&path))?;
                current.push(path);
            }
        }
        Ok(current.into_iter().map(|path| path.replacement).collect())
    }

    fn origin(&self) -> EmbeddingOrigin {
        EmbeddingOrigin {
            space: self.provider.identity(),
            endpoint: self.provider.endpoint(),
        }
    }

    /// Prepare a complete replacement under one cumulative rebuild deadline.
    /// The caller publishes these paths atomically only after this succeeds.
    /// A catch-up rebuild reuses unchanged embeddings; an explicit reindex
    /// recomputes every one.
    pub async fn prepare_rebuild(
        &self,
        chunking: &ChunkingConfig,
        kind: SemanticOperation,
    ) -> Result<Vec<PathReplacement>, SemanticApplicationError> {
        let reuse = kind == SemanticOperation::CatchUp;
        let operation = self.operation_deadline(kind, self.timeouts.rebuild);
        self.check_active(&operation)?;
        let paths = self
            .workspace
            .list_files()
            .await
            .map_err(SemanticApplicationError::Workspace)?;
        let mut staged = Vec::new();
        let mut pending = Vec::new();
        for path in paths {
            match self
                .plan(&path, PathRevision(1), chunking, &operation, reuse)
                .await
            {
                Ok(PreparedPath::Ready(replacement)) => staged.push(StagedPath {
                    replacement,
                    reused: true,
                }),
                Ok(PreparedPath::NeedsEmbedding(path)) => pending.push(path),
                Err(SemanticApplicationError::Workspace(
                    WorkspaceReadError::NotFound
                    | WorkspaceReadError::UnsupportedFileType
                    | WorkspaceReadError::InvalidUtf8,
                ))
                | Err(SemanticApplicationError::Domain(SemanticDomainError::DocumentTooLarge {
                    ..
                })) => continue,
                Err(error) => return Err(error),
            }
        }
        staged.extend(
            self.embed_pending(pending, &operation)
                .await?
                .into_iter()
                .map(|replacement| StagedPath {
                    replacement,
                    reused: false,
                }),
        );
        let mut replacements = self.reconcile_widths(staged, &operation).await?;
        replacements.sort_by(|left, right| left.path.cmp(&right.path));
        self.check_active(&operation)?;
        Ok(replacements)
    }

    async fn embed_once(
        &self,
        inputs: Vec<String>,
        operation: &OperationDeadline,
    ) -> Result<Vec<EmbeddingVector>, SemanticApplicationError> {
        let provider_deadline = self.provider_deadline(operation);
        self.embed_with_deadline(inputs, &provider_deadline).await
    }

    fn provider_deadline(&self, operation: &OperationDeadline) -> OperationDeadline {
        let provider_deadline = OperationDeadline::for_provider(
            self.clock.now() + self.timeouts.provider,
            SemanticOperation::Embedding,
            duration_ms(self.timeouts.provider),
        );
        OperationDeadline::select_earlier(operation.clone(), provider_deadline)
    }

    async fn embed_with_deadline(
        &self,
        inputs: Vec<String>,
        deadline: &OperationDeadline,
    ) -> Result<Vec<EmbeddingVector>, SemanticApplicationError> {
        self.check_active(deadline)?;
        let batch_len = inputs.len();
        let response = self
            .provider
            .embed(&EmbeddingRequest { inputs }, deadline.clone())
            .await
            .map_err(|error| match error {
                EmbeddingProviderError::TimedOut {
                    operation,
                    layer: DeadlineLayer::Semantic,
                    budget_ms,
                } => SemanticApplicationError::Operation(SemanticOperationError::TimedOut {
                    operation,
                    layer: DeadlineLayer::Semantic,
                    budget_ms,
                }),
                error => SemanticApplicationError::Provider(error),
            })?;
        self.check_active(deadline)?;
        validate_embedding_batch(response, batch_len, self.provider.identity().dimensions)
            .map_err(SemanticApplicationError::Provider)
    }

    fn operation_deadline(
        &self,
        operation: SemanticOperation,
        budget: Option<Duration>,
    ) -> OperationDeadline {
        OperationDeadline::for_operation(
            budget.map(|duration| self.clock.now() + duration),
            operation,
            budget.map(duration_ms),
        )
    }

    fn check_active(&self, deadline: &OperationDeadline) -> Result<(), SemanticApplicationError> {
        if self.cancellation.is_cancelled() {
            return Err(SemanticApplicationError::Operation(
                SemanticOperationError::Cancelled,
            ));
        }
        if deadline
            .deadline()
            .is_some_and(|expires| self.clock.now() >= expires)
        {
            let error = match deadline.layer() {
                DeadlineLayer::Semantic => {
                    SemanticApplicationError::Operation(SemanticOperationError::TimedOut {
                        operation: deadline.operation().clone(),
                        layer: DeadlineLayer::Semantic,
                        budget_ms: deadline.budget_ms(),
                    })
                }
                DeadlineLayer::Provider => {
                    SemanticApplicationError::Provider(EmbeddingProviderError::TimedOut {
                        operation: deadline.operation().clone(),
                        layer: DeadlineLayer::Provider,
                        budget_ms: deadline.budget_ms(),
                    })
                }
            };
            return Err(error);
        }
        Ok(())
    }
}

impl From<SemanticDomainError> for SemanticApplicationError {
    fn from(error: SemanticDomainError) -> Self {
        Self::Domain(error)
    }
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Application-level results which the protocol boundary can render without
/// exposing provider, index, or workspace implementation details.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PublicSemanticOutcome {
    Success,
    ProviderNotConfigured,
    Provider(EmbeddingProviderError),
    Index(SemanticIndexError),
    Operation(SemanticOperationError),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicSemanticResponse {
    pub status: &'static str,
    pub reason: Option<&'static str>,
    pub code: Option<&'static str>,
    pub message: &'static str,
    pub timeout: Option<PublicTimeoutDetails>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicTimeoutDetails {
    pub operation: SemanticOperation,
    pub layer: DeadlineLayer,
    pub budget_ms: u64,
}

pub fn map_public_outcome(outcome: PublicSemanticOutcome) -> PublicSemanticResponse {
    let response = |status, reason, code, message, timeout| PublicSemanticResponse {
        status,
        reason,
        code,
        message,
        timeout,
    };
    match outcome {
        PublicSemanticOutcome::Success => {
            response("ok", None, None, "Semantic operation completed", None)
        }
        PublicSemanticOutcome::ProviderNotConfigured => response(
            "unsupported",
            Some("provider_not_configured"),
            None,
            "Semantic provider is not configured",
            None,
        ),
        PublicSemanticOutcome::Index(SemanticIndexError::Incompatible(_)) => response(
            "reindex_required",
            Some("incompatible_index"),
            None,
            "Semantic index is incompatible",
            None,
        ),
        PublicSemanticOutcome::Index(SemanticIndexError::Corrupt) => response(
            "reindex_required",
            Some("corrupt_index"),
            None,
            "Semantic index is corrupt",
            None,
        ),
        PublicSemanticOutcome::Index(SemanticIndexError::UnsupportedSchema) => response(
            "reindex_required",
            Some("unsupported_schema"),
            None,
            "Semantic index schema is unsupported",
            None,
        ),
        PublicSemanticOutcome::Provider(EmbeddingProviderError::Unavailable) => response(
            "error",
            None,
            Some("provider_unavailable"),
            "Semantic provider is unavailable",
            None,
        ),
        PublicSemanticOutcome::Provider(EmbeddingProviderError::TimedOut {
            operation,
            layer,
            budget_ms,
        }) => response(
            "error",
            None,
            Some("provider_timeout"),
            "Semantic provider timed out",
            Some(PublicTimeoutDetails {
                operation,
                layer,
                budget_ms,
            }),
        ),
        PublicSemanticOutcome::Provider(EmbeddingProviderError::DimensionMismatch { .. }) => {
            response(
                "error",
                None,
                Some("provider_dimension_mismatch"),
                "Semantic provider dimensions do not match",
                None,
            )
        }
        PublicSemanticOutcome::Provider(EmbeddingProviderError::Cancelled)
        | PublicSemanticOutcome::Operation(SemanticOperationError::Cancelled) => response(
            "error",
            None,
            Some("cancelled"),
            "Semantic operation was cancelled",
            None,
        ),
        PublicSemanticOutcome::Provider(_) => response(
            "error",
            None,
            Some("provider_invalid_response"),
            "Semantic provider returned an invalid response",
            None,
        ),
        PublicSemanticOutcome::Operation(SemanticOperationError::TimedOut {
            operation,
            layer,
            budget_ms,
        }) => response(
            "error",
            None,
            Some("operation_timeout"),
            "Semantic operation timed out",
            Some(PublicTimeoutDetails {
                operation,
                layer,
                budget_ms,
            }),
        ),
        PublicSemanticOutcome::Index(_) => response(
            "error",
            None,
            Some("storage_error"),
            "Semantic index storage failed",
            None,
        ),
    }
}

pub fn validate_embedding_batch(
    batch: Vec<IndexedEmbedding>,
    batch_len: usize,
    expected_dimensions: Option<usize>,
) -> Result<Vec<EmbeddingVector>, EmbeddingProviderError> {
    let mut vectors = Vec::with_capacity(batch_len);
    let mut previous = None;
    let mut dimensions = expected_dimensions;
    let mut seen = vec![false; batch_len];

    for item in &batch {
        if item.index >= batch_len {
            return Err(EmbeddingProviderError::OutOfRangeIndex {
                index: item.index,
                batch_len,
            });
        }
        if seen[item.index] {
            return Err(EmbeddingProviderError::DuplicateIndex { index: item.index });
        }
        seen[item.index] = true;
        if let Some(previous) = previous
            && item.index < previous
        {
            return Err(EmbeddingProviderError::UnorderedIndex {
                previous,
                current: item.index,
            });
        }
        if item.vector.values.iter().any(|value| !value.is_finite()) {
            return Err(EmbeddingProviderError::NonFiniteVector { index: item.index });
        }
        if item.vector.values.iter().all(|value| *value == 0.0) {
            return Err(EmbeddingProviderError::ZeroNormVector { index: item.index });
        }
        let expected = dimensions.get_or_insert(item.vector.values.len());
        if item.vector.values.len() != *expected {
            return Err(EmbeddingProviderError::DimensionMismatch {
                expected: *expected,
                actual: item.vector.values.len(),
            });
        }
        previous = Some(item.index);
        vectors.push(item.vector.clone());
    }
    for expected in 0..vectors.len() {
        if batch.get(expected).map(|entry| entry.index) != Some(expected) {
            return Err(EmbeddingProviderError::MissingIndex { index: expected });
        }
    }
    if vectors.len() != batch_len {
        return Err(EmbeddingProviderError::MissingIndex {
            index: vectors.len(),
        });
    }
    Ok(vectors)
}
