use std::{
    future::Future,
    pin::Pin,
    sync::{Mutex, atomic::AtomicBool},
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    time::{Duration, Instant},
};

use crate::{
    ChunkingFingerprint, EmbeddingProviderError, EmbeddingProviderPort, EmbeddingRequest,
    EmbeddingSpaceIdentity, EmbeddingVector, GenerationId, IndexCompatibility,
    IndexCompatibilityStatus, IndexedChunk, IndexedEmbedding, OperationDeadline, PathReplacement,
    PathRevision, PortFuture, RebuiltGeneration, RevisionOutcome, SemanticChunk,
    SemanticChunkInput, SemanticFilter, SemanticIndexError, SemanticIndexPort,
    SemanticSearchRequest, SemanticSnapshot, SymbolSpan, WorkspaceDocument, WorkspacePath,
    WorkspaceReadError, WorkspaceReadPort,
    application::{SemanticApplication, SemanticCancellation, SemanticClock, SemanticTimeouts},
    retrieval::{fused_task_search, semantic_search},
    task_query::{
        MAX_TASK_QUERIES, MAX_TASK_QUERY_CHARS, TaskIdentifiers, split_task_queries,
        task_identifiers,
    },
};

const TICKET: &str = "# Task: feat(space): record the last push and the repository size
Roadmap 3.3. Record repository metadata on the Space itself (no separate Repository entity: the default branch is already read from the bare repo's HEAD by RepositoryReader::defaultBranch, so it is not stored).
Plan:
1. Space: add `?\\DateTimeInterface $lastPushAt` (datetimetz, nullable) and `?int $repositorySize` (bytes, nullable), with getters and void setters. Hand-written migration.
2. RepositoryManager: add `size(Space): int` (sum of the bare repo's files on disk, or `git count-objects -v` size-pack + size).
3. src/PullRequest/PushTracker (called by RefsPushedHandler on every push): stamp `lastPushAt = now` and refresh `repositorySize`. Keep it in one place, not in the controller.
4. Show \"Last push <relative date>\" and the human-readable size on the space page (translations in every locale file).
5. API: expose `lastPushAt` and `repositorySize` read-only on the Space resource (serialization groups).
";

#[test]
fn short_task_stays_one_query_exactly_as_given() {
    for task in [
        "needle",
        "  update the space when a push lands  ",
        "Fix the parser\nso that it accepts trailing commas",
    ] {
        assert_eq!(split_task_queries(task), vec![task.to_owned()]);
    }
    let bound = "a".repeat(MAX_TASK_QUERY_CHARS);
    assert_eq!(split_task_queries(&bound), vec![bound.clone()]);
}

#[test]
fn long_task_splits_into_title_then_steps() {
    let queries = split_task_queries(TICKET);
    assert_eq!(
        queries[0],
        "Task: feat(space): record the last push and the repository size"
    );
    assert_eq!(
        queries.len(),
        7,
        "title, intro and five steps: {queries:#?}"
    );
    assert!(queries[1].starts_with("Roadmap 3.3. Record repository metadata"));
    assert!(queries[2].starts_with("Space: add `?\\DateTimeInterface $lastPushAt`"));
    assert!(queries[3].starts_with("RepositoryManager: add"));
    assert!(queries[4].starts_with("src/PullRequest/PushTracker (called by"));
    assert!(queries[6].starts_with("API: expose"));
    assert!(!queries.iter().any(|query| query == "Plan:"));
}

#[test]
fn split_is_bounded_in_count_and_length() {
    let many: String = (0..30)
        .map(|i| format!("- step {i} touches a different part of the code base\n"))
        .collect();
    let queries = split_task_queries(&many);
    assert_eq!(queries.len(), MAX_TASK_QUERIES);
    assert_eq!(
        queries[0],
        "step 0 touches a different part of the code base"
    );

    let sentences: String = (0..12)
        .map(|i| format!("Handler {i} must refresh the cached repository size after a push. "))
        .collect();
    let long_line = format!("Title of the task here\n{sentences}");
    let queries = split_task_queries(&long_line);
    assert!(queries.len() > 2, "{queries:#?}");
    assert!(queries.len() <= MAX_TASK_QUERIES);
    for query in &queries {
        assert!(query.chars().count() <= MAX_TASK_QUERY_CHARS, "{query}");
    }

    let unbroken = format!("{}\n{}", "word ".repeat(100), "word ".repeat(100));
    let queries = split_task_queries(&unbroken);
    assert_eq!(queries.len(), 1, "duplicate lines fold into one segment");
    assert_eq!(queries[0], unbroken);

    let wall = "x".repeat(MAX_TASK_QUERY_CHARS * 3);
    let queries = split_task_queries(&wall);
    assert_eq!(queries, vec![wall.clone()]);
}

#[test]
fn identifiers_keep_code_names_and_paths_not_prose() {
    let identifiers = task_identifiers(TICKET);
    for expected in [
        "Space",
        "Repository",
        "RepositoryReader",
        "defaultBranch",
        "DateTimeInterface",
        "lastPushAt",
        "repositorySize",
        "RepositoryManager",
        "PushTracker",
        "RefsPushedHandler",
    ] {
        assert!(
            identifiers
                .symbols()
                .iter()
                .any(|symbol| symbol == expected),
            "{expected} missing from {:?}",
            identifiers.symbols()
        );
    }
    for prose in [
        "Task", "Roadmap", "Record", "Plan", "Show", "Keep", "HEAD", "API", "Hand", "size",
    ] {
        assert!(
            !identifiers.symbols().iter().any(|symbol| symbol == prose),
            "{prose} kept in {:?}",
            identifiers.symbols()
        );
    }
    assert_eq!(identifiers.paths(), vec!["src/pullrequest/pushtracker"]);
    assert!(task_identifiers("make the tests pass").is_empty());
    assert_eq!(
        task_identifiers("rename parse_config in the loader").symbols(),
        vec!["parse_config"]
    );
}

#[test]
fn identifier_score_favours_named_files_then_mentions() {
    let identifiers = task_identifiers(TICKET);
    let named_file = identifiers.score(&chunk("src/Entity/Space.php", "class Space {}"));
    let named_path = identifiers.score(&chunk(
        "src/PullRequest/PushTracker.php",
        "final class Tracker {}",
    ));
    let mentions = identifiers.score(&chunk(
        "src/Controller/Other.php",
        "$this->repositoryManager = new RepositoryManager(); $tracker = new PushTracker();",
    ));
    let unrelated = identifiers.score(&chunk("src/Other.php", "class Approvals {}"));
    assert!(named_file > mentions, "{named_file} > {mentions}");
    assert!(named_path >= 0.6);
    assert!(mentions > 0.0);
    assert_eq!(unrelated, 0.0);
    assert_eq!(
        TaskIdentifiers::default().score(&chunk("src/Space.php", "Space")),
        0.0
    );
}

#[test]
fn identifiers_recognize_pascal_case_with_a_leading_acronym() {
    let identifiers = task_identifiers(
        "move HTTPServer, the JSONParser and URLBuilder behind the API so HTTP calls and IDs stay out of the XMLHttpRequest shim",
    );
    assert_eq!(
        identifiers.symbols(),
        ["HTTPServer", "JSONParser", "URLBuilder", "XMLHttpRequest"]
    );
    for acronym in ["API", "HTTP", "IDs", "ID", "URL"] {
        assert!(
            task_identifiers(&format!("use the {acronym} here")).is_empty(),
            "{acronym} kept"
        );
    }
    let named = task_identifiers("rename HTTPServer to something clearer");
    assert!(named.score(&chunk("src/net/HTTPServer.rs", "struct Server;")) >= 0.6);
    assert!(named.score(&chunk("src/main.rs", "let s = HTTPServer::new();")) > 0.0);
}

#[test]
fn symbol_score_counts_distinct_mentions_up_to_three() {
    let identifiers = task_identifiers(
        "touch AlphaOne, BetaTwo, GammaThree, DeltaFour and EpsilonFive in the module",
    );
    let score = |snippet: &str| identifiers.score(&chunk("src/other.rs", snippet));
    let one = score("AlphaOne AlphaOne AlphaOne AlphaOne");
    let two = score("AlphaOne BetaTwo AlphaOne");
    let three = score("AlphaOne BetaTwo GammaThree");
    let five = score("AlphaOne BetaTwo GammaThree DeltaFour EpsilonFive");
    assert!(one > 0.0);
    assert!(two > one, "repeats of one symbol count once");
    assert!(three > two);
    assert_eq!(five, three, "mentions saturate at three");
    assert_eq!(
        score("alphaone AlphaOnex xAlphaOne"),
        0.0,
        "whole tokens only"
    );
}

#[test]
fn fusion_keeps_best_score_per_chunk_and_ranks_deterministically() {
    let snapshot = snapshot(vec![
        indexed2("src/c.rs", "gamma", [0.8, 0.6]),
        indexed2("src/a.rs", "alpha", [1.0, 0.0]),
        indexed2("src/b.rs", "beta", [0.6, 0.8]),
    ]);
    let queries = vec![vector2([1.0, 0.0]), vector2([0.0, 1.0])];
    let none = TaskIdentifiers::default();
    let fused = fused_task_search(&snapshot, &queries, &search_request("t"), &none).unwrap();
    let order: Vec<_> = fused.iter().map(|hit| hit.chunk.path.as_str()).collect();
    // b's best score comes from the second query, c's from the first; their
    // tie at 0.8 breaks on the path.
    assert_eq!(order, ["src/a.rs", "src/b.rs", "src/c.rs"]);
    assert_eq!(
        fused.iter().map(|hit| hit.rank).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert!((fused[1].cosine_score - 0.8).abs() < 1e-6);
    assert_eq!(fused[0].lexical_score, Some(0.0));

    let mut limited = search_request("t");
    limited.limit = 2;
    assert_eq!(
        fused_task_search(&snapshot, &queries, &limited, &none)
            .unwrap()
            .len(),
        2
    );
    let reversed: Vec<_> = queries.iter().rev().cloned().collect();
    assert_eq!(
        fused_task_search(&snapshot, &reversed, &search_request("t"), &none).unwrap(),
        fused
    );

    let mut filtered = search_request("t");
    filtered.filters.paths = vec![path("src/c.rs")];
    let only = fused_task_search(&snapshot, &queries, &filtered, &none).unwrap();
    assert_eq!(only.len(), 1);
    assert_eq!(only[0].chunk.path.as_str(), "src/c.rs");
}

#[test]
fn identifiers_named_in_the_task_promote_chunks_which_contain_them() {
    let identifiers = task_identifiers(TICKET);
    let snapshot = snapshot(vec![
        scored("src/Approvals.php", "class PullRequestApprovals {}", 0.72),
        scored("tests/SshTestFixtures.php", "class Fixtures {}", 0.71),
        scored(
            "src/Git/RepositoryManager.php",
            "final class Manager {}",
            0.66,
        ),
        scored(
            "src/Controller/SpaceController.php",
            "$this->manager->size($space); new PushTracker(); RefsPushedHandler",
            0.67,
        ),
    ]);
    let fused = fused_task_search(
        &snapshot,
        &[vector2([1.0, 0.0])],
        &search_request("t"),
        &identifiers,
    )
    .unwrap();
    let order: Vec<_> = fused.iter().map(|hit| hit.chunk.path.as_str()).collect();
    assert_eq!(
        order,
        [
            "src/Git/RepositoryManager.php",
            "src/Controller/SpaceController.php",
            "src/Approvals.php",
            "tests/SshTestFixtures.php",
        ]
    );
}

#[test]
fn identifier_extraction_is_bounded_on_a_very_large_task() {
    // Two million bytes of distinct identifiers and paths: only the first
    // ones are kept, in task order, without a quadratic uniqueness scan.
    let mut task = String::from("Title of a huge task\n");
    let mut i = 0;
    while task.len() < 2_000_000 {
        task.push_str(&format!(
            "- touch fooBar{i} and src/module{i}/File{i} then fooBar{i} again\n"
        ));
        i += 1;
    }
    let started = Instant::now();
    let identifiers = task_identifiers(&task);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(identifiers.symbols().len(), 32);
    assert_eq!(identifiers.paths().len(), 32);
    assert_eq!(identifiers.symbols()[0], "fooBar0");
    assert_eq!(identifiers.paths()[0], "src/module0/file0");
    assert_eq!(identifiers.paths()[31], "src/module31/file31");
    let queries = split_task_queries(&task);
    assert_eq!(queries.len(), MAX_TASK_QUERIES);
}

#[test]
fn long_task_embeds_all_sub_queries_in_one_provider_call() {
    let provider = KeywordProvider::default();
    let index = FixedIndex(SemanticSnapshot {
        generation: GenerationId(1),
        paths: vec![
            path("src/alpha.rs"),
            path("src/beta.rs"),
            path("src/noise.rs"),
        ],
        chunks: vec![
            indexed("src/alpha.rs", "fn alpha() {}", [1.0, 0.0, 0.0]),
            indexed("src/beta.rs", "fn beta() {}", [0.0, 1.0, 0.0]),
            indexed("src/noise.rs", "fn noise() {}", [0.6, 0.6, 0.5]),
        ],
    });
    let clock = FixedClock(Instant::now());
    let cancellation = NeverCancelled(AtomicBool::new(false));
    let workspace = NoWorkspace;
    let app = SemanticApplication::new(
        &provider,
        &index,
        &workspace,
        &clock,
        &cancellation,
        SemanticTimeouts {
            operation: Duration::from_secs(1),
            rebuild: None,
            provider: Duration::from_secs(1),
        },
    );
    let task = format!(
        "Rework the two halves of the pipeline\n1. {}\n2. {}\n",
        "alpha: make the first stage stream its records instead of buffering the whole input in memory before handing it over to the next stage",
        "beta: make the second stage write its output in batches so that a slow sink does not stall the first stage of the pipeline",
    );
    let mut request = search_request(&task);
    let (hits, context) = block_on(app.context_for_task_with_hits(&request, 1_000, 10)).unwrap();
    let batches = provider.batches.lock().unwrap().clone();
    assert_eq!(batches, vec![3], "one batched call with every sub-query");
    let top: Vec<_> = hits
        .iter()
        .take(2)
        .map(|hit| hit.chunk.path.as_str())
        .collect();
    assert_eq!(top, ["src/alpha.rs", "src/beta.rs"]);
    assert_eq!(context.chunks[0].path.as_str(), "src/alpha.rs");

    request.limit = 1;
    let candidates = block_on(app.context_candidates(&request)).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(provider.batches.lock().unwrap().len(), 2);
}

#[test]
fn short_task_keeps_the_single_query_ranking() {
    let provider = KeywordProvider::default();
    let index = FixedIndex(SemanticSnapshot {
        generation: GenerationId(1),
        paths: vec![path("src/alpha.rs"), path("src/beta.rs")],
        chunks: vec![
            indexed("src/alpha.rs", "fn alpha() {}", [1.0, 0.0, 0.0]),
            indexed("src/beta.rs", "fn Beta() {}", [0.3, 1.0, 0.0]),
        ],
    });
    let clock = FixedClock(Instant::now());
    let cancellation = NeverCancelled(AtomicBool::new(false));
    let workspace = NoWorkspace;
    let app = SemanticApplication::new(
        &provider,
        &index,
        &workspace,
        &clock,
        &cancellation,
        SemanticTimeouts {
            operation: Duration::from_secs(1),
            rebuild: None,
            provider: Duration::from_secs(1),
        },
    );
    let request = search_request("alpha stage, see the Beta type");
    let (hits, _) = block_on(app.context_for_task_with_hits(&request, 1_000, 10)).unwrap();
    assert_eq!(provider.batches.lock().unwrap().clone(), vec![1]);
    let expected = semantic_search(
        &index.0,
        &EmbeddingVector {
            values: vec![1.0, 0.0, 0.0],
        },
        &request,
    )
    .unwrap();
    assert_eq!(hits, expected);
    assert!(hits.iter().all(|hit| hit.lexical_score.is_none()));
}

#[derive(Default)]
struct KeywordProvider {
    batches: Mutex<Vec<usize>>,
}

impl EmbeddingProviderPort for KeywordProvider {
    fn endpoint(&self) -> String {
        "keyword".into()
    }

    fn identity(&self) -> EmbeddingSpaceIdentity {
        EmbeddingSpaceIdentity {
            provider: "keyword".into(),
            model: "keyword".into(),
            dimensions: Some(3),
        }
    }

    fn embed<'a>(
        &'a self,
        request: &'a EmbeddingRequest,
        _: OperationDeadline,
    ) -> PortFuture<'a, Result<Vec<IndexedEmbedding>, EmbeddingProviderError>> {
        self.batches.lock().unwrap().push(request.inputs.len());
        Box::pin(async move {
            Ok(request
                .inputs
                .iter()
                .enumerate()
                .map(|(index, input)| IndexedEmbedding {
                    index,
                    vector: EmbeddingVector {
                        values: if input.starts_with("alpha") {
                            vec![1.0, 0.0, 0.0]
                        } else if input.starts_with("beta") {
                            vec![0.0, 1.0, 0.0]
                        } else if input.starts_with("Rework") {
                            vec![0.0, 0.0, 1.0]
                        } else {
                            vec![1.0, 0.0, 0.0]
                        },
                    },
                })
                .collect())
        })
    }
}

struct FixedIndex(SemanticSnapshot);

impl SemanticIndexPort for FixedIndex {
    fn indexed_path(
        &self,
        _: &WorkspacePath,
    ) -> Result<Option<crate::IndexedPath>, SemanticIndexError> {
        Ok(None)
    }
    fn compatibility(
        &self,
        _: &IndexCompatibility,
    ) -> Result<IndexCompatibilityStatus, SemanticIndexError> {
        Err(SemanticIndexError::Storage)
    }
    fn snapshot(&self) -> Result<SemanticSnapshot, SemanticIndexError> {
        Ok(self.0.clone())
    }
    fn replace_path(&self, _: PathReplacement) -> Result<RevisionOutcome, SemanticIndexError> {
        Err(SemanticIndexError::Storage)
    }
    fn delete_path(
        &self,
        _: &WorkspacePath,
        _: PathRevision,
    ) -> Result<RevisionOutcome, SemanticIndexError> {
        Err(SemanticIndexError::Storage)
    }
    fn publish_generation(&self, _: RebuiltGeneration) -> Result<GenerationId, SemanticIndexError> {
        Err(SemanticIndexError::Storage)
    }
}

struct NoWorkspace;

impl WorkspaceReadPort for NoWorkspace {
    fn list_files<'a>(&'a self) -> PortFuture<'a, Result<Vec<WorkspacePath>, WorkspaceReadError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn read_file<'a>(
        &'a self,
        _: &'a WorkspacePath,
    ) -> PortFuture<'a, Result<WorkspaceDocument, WorkspaceReadError>> {
        Box::pin(async { Err(WorkspaceReadError::NotFound) })
    }
    fn symbol_spans<'a>(
        &'a self,
        _: &'a WorkspacePath,
    ) -> PortFuture<'a, Result<Option<Vec<SymbolSpan>>, WorkspaceReadError>> {
        Box::pin(async { Ok(None) })
    }
}

struct FixedClock(Instant);

impl SemanticClock for FixedClock {
    fn now(&self) -> Instant {
        self.0
    }
}

struct NeverCancelled(AtomicBool);

impl SemanticCancellation for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

fn block_on<T>(mut future: impl Future<Output = T>) -> T {
    fn raw_waker() -> RawWaker {
        fn clone(_: *const ()) -> RawWaker {
            raw_waker()
        }
        fn noop(_: *const ()) {}
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
        RawWaker::new(std::ptr::null(), &VTABLE)
    }
    let waker = unsafe { Waker::from_raw(raw_waker()) };
    let mut context = Context::from_waker(&waker);
    let mut future = unsafe { Pin::new_unchecked(&mut future) };
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
            return value;
        }
    }
}

fn search_request(text: &str) -> SemanticSearchRequest {
    SemanticSearchRequest {
        query_text: text.to_owned(),
        limit: usize::MAX,
        filters: SemanticFilter {
            paths: Vec::new(),
            languages: Vec::new(),
        },
        lexical_reranking: false,
    }
}

fn path(value: &str) -> WorkspacePath {
    WorkspacePath::new(value.to_owned()).unwrap()
}

fn chunk(path_value: &str, source: &str) -> SemanticChunk {
    SemanticChunk::new(SemanticChunkInput {
        path: path(path_value),
        source,
        start_byte: 0,
        end_byte: source.len(),
        language: "rust".to_owned(),
        symbol: None,
        chunking_fingerprint: ChunkingFingerprint {
            algorithm_version: "semantic-v1".to_owned(),
            target_bytes: 4_096,
            overlap_bytes: 512,
            max_file_bytes: 2 * 1024 * 1024,
        },
        expected_chunk_hash: None,
    })
    .unwrap()
}

fn snapshot(chunks: Vec<IndexedChunk>) -> SemanticSnapshot {
    SemanticSnapshot {
        generation: GenerationId(1),
        paths: chunks
            .iter()
            .map(|indexed| indexed.chunk.path.clone())
            .collect(),
        chunks,
    }
}

fn vector2(values: [f32; 2]) -> EmbeddingVector {
    EmbeddingVector {
        values: values.to_vec(),
    }
}

fn indexed2(path_value: &str, snippet: &str, values: [f32; 2]) -> IndexedChunk {
    IndexedChunk {
        chunk: chunk(path_value, snippet),
        embedding: vector2(values),
    }
}

/// A chunk whose cosine against `[1, 0]` is `score`.
fn scored(path_value: &str, snippet: &str, score: f32) -> IndexedChunk {
    indexed2(path_value, snippet, [score, (1.0 - score * score).sqrt()])
}

fn indexed(path_value: &str, snippet: &str, values: [f32; 3]) -> IndexedChunk {
    IndexedChunk {
        chunk: chunk(path_value, snippet),
        embedding: EmbeddingVector {
            values: values.to_vec(),
        },
    }
}
