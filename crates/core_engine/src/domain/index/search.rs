//! `FileSearch` — concrete `SearchUseCase` implementation (spec 03b / EV3).
//!
//! Combines an [`InvertedIndex`] with a borrow of [`ProjectWorkspace`] to
//! implement [`SearchUseCase::find_file`] entirely in memory (spec U2 / AC4).
//! No I/O, no persistence.
//!
//! `search_text` is delegated to [`crate::domain::grep::TextSearch`] when a
//! [`FileSystemPort`] is supplied via [`FileSearch::with_fs`] (spec 07). When
//! no `fs` is provided (as in the spec-03b tests) `search_text` returns an
//! empty vec — the stub behaviour from the original placeholder.
//!
//! # Ranking
//!
//! `find_file` walks the workspace once and classifies every path with a
//! [`FileQuery`]: exact file name (case-sensitive, then case-insensitive),
//! path suffix, file-name prefix, substring, then fuzzy. A path is fuzzy when
//! it shares a whole query word with the token index. Within a kind, paths
//! sharing more query words come first, then paths sort lexicographically for
//! determinism (AC2). A glob query keeps only the paths it matches, sorted by
//! path.
//!
//! # Decision: whole query words against the prefix index
//!
//! The index stores every path word and its prefixes, so the query side looks
//! up whole words only ([`crate::domain::token::query_words`]). `cli` still
//! finds `client.rs`, but `handler` no longer also looks up `han`, and a
//! multi-word query still unions its words for recall. The linear pass keeps
//! the cost proportional to the number of indexed paths and finds substring
//! hits (`pushedhandler` in `RefsPushedHandler.php`) that the word index
//! cannot.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use crate::domain::grep::TextSearch;
use crate::domain::search::{
    DependencyIndexReport, DependencyIndexSnapshot, ScopedFileSearchResult, ScopedTextSearchResult,
    SearchScope, compose_filename_results, compose_text_results,
};
use crate::domain::token::query_words;
use crate::domain::workspace::ProjectWorkspace;
use crate::domain::{DomainError, FileId, RelativePath};
use crate::ports::FileSystemPort;
use crate::ports::inbound::{
    DirectoryEntry, DirectoryEntryKind, ListDirRequest, ListDirResult, Match, SearchUseCase,
};

use super::InvertedIndex;
use super::file_query::{FileMatch, FileMatchKind, FileQuery, RankedFiles};

// ── FileSearch ────────────────────────────────────────────────────────────────

/// In-memory file search backed by an [`InvertedIndex`] and a
/// [`ProjectWorkspace`] borrow (spec 03b).
///
/// Optionally holds a [`FileSystemPort`] reference for `search_text` (spec 07).
/// When no `fs` is supplied, `search_text` returns empty (stub behaviour).
///
/// # Examples
///
/// ```
/// use core_engine::domain::index::{InvertedIndex, FileSearch};
/// use core_engine::domain::token::tokenize;
/// use core_engine::domain::workspace::ProjectWorkspace;
/// use core_engine::domain::virtual_file::FileMetadata;
/// use core_engine::domain::{RelativePath};
/// use core_engine::ports::inbound::SearchUseCase;
///
/// let mut workspace = ProjectWorkspace::new();
/// let mut index = InvertedIndex::new();
///
/// let path = RelativePath::new("src/http/Client.rs");
/// let id = workspace.insert(path.clone(), FileMetadata::default()).unwrap();
/// index.insert(id, &tokenize("src/http/Client.rs"));
///
/// let search = FileSearch::new(&index, &workspace);
/// let results = search.find_file("client").unwrap();
/// assert_eq!(results, vec![path]);
/// ```
pub struct FileSearch<'ws> {
    index: &'ws InvertedIndex,
    workspace: &'ws ProjectWorkspace,
    /// Optional fs port for `search_text` delegation (spec 07).
    ///
    /// `Sync` bound required so the reference can be shared across Rayon
    /// worker threads inside `TextSearch`.
    fs: Option<&'ws (dyn FileSystemPort + Sync)>,
    dependency_snapshot: Option<&'ws DependencyIndexSnapshot>,
}

impl<'ws> FileSearch<'ws> {
    /// Create a `FileSearch` for `find_file` only (spec 03b).
    ///
    /// `search_text` returns empty until an `fs` is attached via
    /// [`FileSearch::with_fs`].
    #[must_use]
    pub fn new(index: &'ws InvertedIndex, workspace: &'ws ProjectWorkspace) -> Self {
        Self {
            index,
            workspace,
            fs: None,
            dependency_snapshot: None,
        }
    }

    /// Attach a [`FileSystemPort`] so that `search_text` is fully implemented
    /// via [`TextSearch`] (spec 07).
    ///
    /// # Examples
    ///
    /// ```
    /// use core_engine::domain::index::{InvertedIndex, FileSearch};
    /// use core_engine::domain::workspace::ProjectWorkspace;
    /// use core_engine::domain::virtual_file::FileMetadata;
    /// use core_engine::domain::RelativePath;
    /// use core_engine::adapters::InMemoryFs;
    /// use core_engine::ports::{FileSystemPort, inbound::SearchUseCase};
    ///
    /// let mut workspace = ProjectWorkspace::new();
    /// let index = InvertedIndex::new();
    /// let mut fs = InMemoryFs::new();
    ///
    /// let path = RelativePath::new("src/lib.rs");
    /// workspace.insert(path.clone(), FileMetadata::default()).unwrap();
    /// fs.write(path, b"fn lib() {}\n".to_vec()).unwrap();
    ///
    /// let search = FileSearch::new(&index, &workspace).with_fs(&fs);
    /// let results = search.search_text("lib").unwrap();
    /// assert_eq!(results.len(), 1);
    /// ```
    #[must_use]
    pub fn with_fs(mut self, fs: &'ws (dyn FileSystemPort + Sync)) -> Self {
        self.fs = Some(fs);
        self
    }

    #[must_use]
    pub fn with_dependency_snapshot(mut self, snapshot: &'ws DependencyIndexSnapshot) -> Self {
        self.dependency_snapshot = Some(snapshot);
        self
    }

    /// Rank every workspace path against `query` in one linear pass.
    ///
    /// Each live path is classified by structure ([`FileQuery::classify`]); a
    /// text query also keeps paths that share a whole query word in the token
    /// index, as `Fuzzy`, scored by how many words they share. Hits sort by
    /// match kind, then score (more shared words first), then path. With a
    /// `limit`, only the best `limit` hits are fully sorted.
    fn rank(&self, query: &FileQuery, limit: Option<NonZeroUsize>) -> RankedFiles {
        if query.is_empty() {
            return RankedFiles::default();
        }

        let shared_words = query
            .text_str()
            .map(|text| SharedWords::count(self.index, text))
            .unwrap_or_default();

        let mut hits: Vec<(FileMatchKind, core::cmp::Reverse<u32>, &RelativePath)> = Vec::new();
        for file in self.workspace.files() {
            let shared = shared_words.get(file.id);
            let kind = match query.classify(file.path.as_str()) {
                Some(kind) => kind,
                None if shared > 0 => FileMatchKind::Fuzzy,
                None => continue,
            };
            hits.push((kind, core::cmp::Reverse(shared), &file.path));
        }

        let total = hits.len();
        if let Some(limit) = limit
            && limit.get() < total
        {
            hits.select_nth_unstable(limit.get() - 1);
            hits.truncate(limit.get());
        }
        hits.sort_unstable();

        RankedFiles {
            matches: hits
                .into_iter()
                .map(|(kind, shared, path)| FileMatch {
                    path: path.clone(),
                    kind,
                    shared_words: shared.0,
                })
                .collect(),
            total,
        }
    }
}

impl SearchUseCase for FileSearch<'_> {
    fn find_file_scoped(
        &self,
        query: &FileQuery,
        scope: SearchScope,
        limit: Option<NonZeroUsize>,
    ) -> Result<ScopedFileSearchResult, DomainError> {
        // Cutting the workspace to `limit` first is safe: the best `limit`
        // hits overall are among the best `limit` of each origin.
        let workspace_hits = if scope.workspace {
            self.rank(query, limit)
        } else {
            RankedFiles::default()
        };
        let empty_snapshot = empty_dependency_snapshot();
        let snapshot = self.dependency_snapshot.unwrap_or(&empty_snapshot);

        Ok(compose_filename_results(
            workspace_hits,
            snapshot,
            query,
            scope,
            limit,
        ))
    }

    /// Find files matching `query`, ranked by relevance (spec EV3 / AC1/AC2).
    ///
    /// Returns `Ok(Vec::new())` for empty or whitespace queries (spec UN1 / AC5).
    ///
    /// # Errors
    ///
    /// Currently infallible for well-formed queries — returns `Ok` always.
    /// The `Result` wrapper is kept for API compatibility with `SearchUseCase`.
    fn find_file(&self, query: &str) -> Result<Vec<RelativePath>, DomainError> {
        let query = FileQuery::parse(query).unwrap_or_else(|_| FileQuery::text(query));
        Ok(self
            .rank(&query, None)
            .matches
            .into_iter()
            .map(|hit| hit.path)
            .collect())
    }

    fn find_file_ranked(
        &self,
        query: &FileQuery,
        limit: Option<NonZeroUsize>,
    ) -> Result<RankedFiles, DomainError> {
        Ok(self.rank(query, limit))
    }

    /// Search all tracked files for lines containing `pattern` (spec 07 EV1).
    ///
    /// Delegates to [`TextSearch`] when a [`FileSystemPort`] was supplied via
    /// [`FileSearch::with_fs`]. Returns empty when no `fs` is available (the
    /// stub behaviour preserved for spec-03b tests that do not supply an `fs`).
    fn search_text(&self, pattern: &str) -> Result<Vec<Match>, DomainError> {
        match self.fs {
            Some(fs) => TextSearch::new(self.workspace, fs).search(pattern, None),
            None => Ok(Vec::new()),
        }
    }

    fn search_text_scoped(
        &self,
        pattern: &str,
        scope: SearchScope,
    ) -> Result<ScopedTextSearchResult, DomainError> {
        let workspace_hits = if scope.workspace {
            self.search_text(pattern)?
        } else {
            Vec::new()
        };
        let empty_snapshot = empty_dependency_snapshot();
        let snapshot = self.dependency_snapshot.unwrap_or(&empty_snapshot);

        Ok(compose_text_results(
            workspace_hits,
            snapshot,
            pattern,
            scope,
        ))
    }

    fn list_dir(&self, request: ListDirRequest) -> Result<ListDirResult, DomainError> {
        let request_path = normalize_list_dir_path(&request.path);
        let requested = RelativePath::new(request_path);

        if !request_path.is_empty() && self.workspace.get_by_path(&requested).is_some() {
            return Err(DomainError::NotADirectory(requested));
        }

        let mut entries: BTreeMap<RelativePath, DirectoryEntryKind> = BTreeMap::new();

        for id in self.workspace.all_file_ids() {
            let Ok(file) = self.workspace.get(id) else {
                continue;
            };
            let Some(descendant) = descendant_path(request_path, file.path.as_str()) else {
                continue;
            };
            if descendant.is_empty() {
                continue;
            }

            if request.recursive {
                add_recursive_entries(
                    &mut entries,
                    request_path,
                    descendant,
                    request.max_depth.map(core::num::NonZeroUsize::get),
                );
            } else {
                add_direct_entry(&mut entries, request_path, descendant);
            }
        }

        Ok(ListDirResult {
            entries: entries
                .into_iter()
                .map(|(path, kind)| DirectoryEntry {
                    name: last_component(path.as_str()).to_string(),
                    path,
                    kind,
                })
                .collect(),
        })
    }

    /// Search with an early-stop cap (spec 07 OP1).
    ///
    /// Overrides the default trait implementation to pass the cap directly to
    /// [`TextSearch`], stopping parallel workers as soon as `cap` matches are
    /// collected rather than buffering the full result set first.
    fn search_text_capped(&self, pattern: &str, cap: usize) -> Result<Vec<Match>, DomainError> {
        match self.fs {
            Some(fs) => TextSearch::new(self.workspace, fs).search(pattern, Some(cap)),
            None => Ok(Vec::new()),
        }
    }
}

/// Per-file count of the query words found in the token index, stored by
/// slot index so the linear pass over the workspace needs no hashing.
///
/// A slot keeps the highest generation seen: the live file always has the
/// newest generation, so a stale `FileId` left in a posting list never adds to
/// the count of the file that reused its slot.
#[derive(Default)]
struct SharedWords {
    by_slot: Vec<(u32, u32)>,
}

impl SharedWords {
    fn count(index: &InvertedIndex, text: &str) -> Self {
        let mut by_slot: Vec<(u32, u32)> = Vec::new();
        for word in query_words(text) {
            for id in index.query(&word) {
                let slot = id.index() as usize;
                if slot >= by_slot.len() {
                    by_slot.resize(slot + 1, (0, 0));
                }
                let entry = &mut by_slot[slot];
                if id.generation() > entry.0 || entry.1 == 0 {
                    *entry = (id.generation(), 1);
                } else if id.generation() == entry.0 {
                    entry.1 += 1;
                }
            }
        }
        Self { by_slot }
    }

    fn get(&self, id: FileId) -> u32 {
        match self.by_slot.get(id.index() as usize) {
            Some(&(generation, count)) if generation == id.generation() => count,
            _ => 0,
        }
    }
}

fn empty_dependency_snapshot() -> DependencyIndexSnapshot {
    DependencyIndexSnapshot::new(
        Vec::new(),
        DependencyIndexReport {
            indexed_files: 0,
            indexed_bytes: 0,
            skipped_files: 0,
            truncated: false,
            limit_reasons: Vec::new(),
            issues: Vec::new(),
        },
    )
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Extract the last path component (filename) from a slash-separated path.
///
/// Returns the full string if no slash is present.
fn last_component(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn normalize_list_dir_path(path: &RelativePath) -> &str {
    match path.as_str() {
        "" | "." => "",
        path => path.trim_end_matches('/'),
    }
}

fn descendant_path<'a>(request_path: &str, tracked_path: &'a str) -> Option<&'a str> {
    if request_path.is_empty() {
        return Some(tracked_path);
    }

    tracked_path
        .strip_prefix(request_path)
        .and_then(|rest| rest.strip_prefix('/'))
}

fn add_direct_entry(
    entries: &mut BTreeMap<RelativePath, DirectoryEntryKind>,
    request_path: &str,
    descendant: &str,
) {
    let (name, kind) = match descendant.split_once('/') {
        Some((directory, _)) => (directory, DirectoryEntryKind::Dir),
        None => (descendant, DirectoryEntryKind::File),
    };

    entries.insert(join_path(request_path, name), kind);
}

fn add_recursive_entries(
    entries: &mut BTreeMap<RelativePath, DirectoryEntryKind>,
    request_path: &str,
    descendant: &str,
    max_depth: Option<usize>,
) {
    let components: Vec<&str> = descendant.split('/').collect();
    let file_depth = components.len();
    let entry_depth = max_depth.map_or(file_depth, |depth| depth.min(file_depth));

    for depth in 1..entry_depth {
        entries.insert(
            join_path(request_path, &components[..depth].join("/")),
            DirectoryEntryKind::Dir,
        );
    }

    let kind = if entry_depth == file_depth {
        DirectoryEntryKind::File
    } else {
        DirectoryEntryKind::Dir
    };

    entries.insert(
        join_path(request_path, &components[..entry_depth].join("/")),
        kind,
    );
}

fn join_path(base: &str, child: &str) -> RelativePath {
    if base.is_empty() {
        RelativePath::new(child)
    } else {
        RelativePath::new(format!("{base}/{child}"))
    }
}

// ── PartialOrd / Ord for RelativePath (needed for sort) ───────────────────────
//
// RelativePath derives PartialEq + Eq + Hash but not Ord. We implement it here
// via the inner string so `.sort()` works without pulling in extra types.

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::InMemoryFs;
    use crate::domain::search::{
        DependencyIndexIssue, DependencyIndexIssueReason, DependencyIndexReport, DependencyPath,
        DependencyRootId, IndexedDependencyFile, SearchResultLocator, SearchResultOrigin,
    };
    use crate::domain::token::tokenize;
    use crate::domain::virtual_file::FileMetadata;
    use crate::domain::workspace::ProjectWorkspace;
    use crate::ports::inbound::{DirectoryEntry, DirectoryEntryKind};
    use std::time::{Duration, Instant};

    // ── Helpers ───────────────────────────────────────────────────────────────

    fn path(s: &str) -> RelativePath {
        RelativePath::new(s)
    }

    /// Insert a file into both workspace and index; return the assigned FileId.
    fn add_file(ws: &mut ProjectWorkspace, idx: &mut InvertedIndex, p: &str) -> FileId {
        let rel = path(p);
        let id = ws.insert(rel.clone(), FileMetadata::default()).unwrap();
        idx.insert(id, &tokenize(p));
        id
    }

    fn make_search<'a>(idx: &'a InvertedIndex, ws: &'a ProjectWorkspace) -> FileSearch<'a> {
        FileSearch::new(idx, ws)
    }

    fn dependency_root(value: &str) -> DependencyRootId {
        DependencyRootId::new(value.to_owned()).expect("valid dependency root")
    }

    fn dependency_path(root: &str, relative_path: &str) -> DependencyPath {
        DependencyPath::new(dependency_root(root), path(relative_path))
            .expect("valid dependency path")
    }

    fn dependency_file(root: &str, relative_path: &str, content: &str) -> IndexedDependencyFile {
        IndexedDependencyFile::new(
            dependency_path(root, relative_path),
            content.len() as u64,
            content.to_owned(),
        )
    }

    fn dependency_snapshot(files: Vec<IndexedDependencyFile>) -> DependencyIndexSnapshot {
        let indexed_files = files.len();
        DependencyIndexSnapshot::new(
            files,
            DependencyIndexReport {
                indexed_files,
                indexed_bytes: 0,
                skipped_files: 0,
                truncated: false,
                limit_reasons: Vec::new(),
                issues: Vec::new(),
            },
        )
    }

    #[test]
    fn filename_search_respects_workspace_dependency_combined_and_empty_scopes() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "workspace/lib.rs");
        let snapshot = dependency_snapshot(vec![dependency_file(
            "library",
            "dependency/lib.rs",
            "dependency",
        )]);
        let search = make_search(&idx, &ws).with_dependency_snapshot(&snapshot);

        for (scope, expected) in [
            (
                SearchScope::workspace_only(),
                vec![SearchResultOrigin::Workspace],
            ),
            (
                SearchScope::dependencies_only(),
                vec![SearchResultOrigin::Dependency {
                    root_id: dependency_root("library"),
                }],
            ),
            (
                SearchScope::all(),
                vec![
                    SearchResultOrigin::Workspace,
                    SearchResultOrigin::Dependency {
                        root_id: dependency_root("library"),
                    },
                ],
            ),
            (SearchScope::none(), Vec::new()),
        ] {
            let result = search
                .find_file_scoped(&FileQuery::parse("lib").unwrap(), scope, None)
                .unwrap();
            assert_eq!(
                result
                    .results
                    .into_iter()
                    .map(|entry| entry.origin)
                    .collect::<Vec<_>>(),
                expected
            );
        }

        let without_snapshot = make_search(&idx, &ws)
            .find_file_scoped(&FileQuery::parse("lib").unwrap(), SearchScope::all(), None)
            .unwrap();
        assert_eq!(without_snapshot.results.len(), 1);
        assert_eq!(
            without_snapshot.results[0].origin,
            SearchResultOrigin::Workspace
        );
    }

    #[test]
    fn filename_search_orders_and_deduplicates_owned_results() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/lib.rs");
        let duplicate = dependency_file("zeta", "src/lib.rs", "dependency");
        let snapshot = dependency_snapshot(vec![
            duplicate.clone(),
            dependency_file("alpha", "src/a_lib.rs", "dependency"),
            duplicate,
        ]);

        let result = make_search(&idx, &ws)
            .with_dependency_snapshot(&snapshot)
            .find_file_scoped(&FileQuery::parse("lib").unwrap(), SearchScope::all(), None)
            .unwrap();

        // Dependency hits rank like workspace hits: the `lib.rs` name prefix
        // beats the `a_lib.rs` substring, whatever the root order.
        assert_eq!(
            result
                .results
                .into_iter()
                .map(|entry| entry.locator)
                .collect::<Vec<_>>(),
            vec![
                SearchResultLocator::Workspace(path("src/lib.rs")),
                SearchResultLocator::Dependency(dependency_path("zeta", "src/lib.rs")),
                SearchResultLocator::Dependency(dependency_path("alpha", "src/a_lib.rs")),
            ]
        );
    }

    #[test]
    fn scoped_search_ranks_an_exact_dependency_name_above_fuzzy_workspace_hits() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/Server.rs");
        add_file(&mut ws, &mut idx, "src/Client.rs");
        let snapshot = dependency_snapshot(vec![
            dependency_file("library", "src/Client.rs", "dependency"),
            dependency_file("library", "src/Server.rs", "dependency"),
        ]);

        let result = make_search(&idx, &ws)
            .with_dependency_snapshot(&snapshot)
            .find_file_scoped(
                &FileQuery::parse("Client.rs").unwrap(),
                SearchScope::all(),
                None,
            )
            .unwrap();

        assert_eq!(
            result
                .results
                .iter()
                .map(|entry| (entry.locator.clone(), entry.match_kind))
                .collect::<Vec<_>>(),
            vec![
                (
                    SearchResultLocator::Workspace(path("src/Client.rs")),
                    FileMatchKind::ExactName
                ),
                (
                    SearchResultLocator::Dependency(dependency_path("library", "src/Client.rs")),
                    FileMatchKind::ExactName
                ),
                (
                    SearchResultLocator::Workspace(path("src/Server.rs")),
                    FileMatchKind::Fuzzy
                ),
                (
                    SearchResultLocator::Dependency(dependency_path("library", "src/Server.rs")),
                    FileMatchKind::Fuzzy
                ),
            ]
        );
    }

    #[test]
    fn scoped_search_limit_keeps_the_best_hits_and_counts_them_all() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/Server.rs");
        add_file(&mut ws, &mut idx, "src/Client.rs");
        add_file(&mut ws, &mut idx, "src/b.rs");
        let snapshot = dependency_snapshot(vec![
            dependency_file("library", "src/Client.rs", "dependency"),
            dependency_file("library", "src/Server.rs", "dependency"),
            dependency_file("library", "src/a.rs", "dependency"),
        ]);
        let search = make_search(&idx, &ws).with_dependency_snapshot(&snapshot);

        for (text, scope) in [
            ("Client.rs", SearchScope::all()),
            ("*", SearchScope::all()),
            ("*", SearchScope::workspace_only()),
            ("*.rs", SearchScope::dependencies_only()),
        ] {
            let query = FileQuery::parse(text).unwrap();
            let unlimited = search.find_file_scoped(&query, scope, None).unwrap();
            assert_eq!(unlimited.total, unlimited.results.len(), "{text}");
            for limit in 1..=unlimited.total + 1 {
                let limited = search
                    .find_file_scoped(&query, scope, NonZeroUsize::new(limit))
                    .unwrap();
                assert_eq!(limited.total, unlimited.total, "{text} limit {limit}");
                assert_eq!(
                    limited.results,
                    unlimited.results[..limit.min(unlimited.total)],
                    "{text} limit {limit}"
                );
            }
        }
    }

    #[test]
    fn filename_search_preserves_workspace_only_compatibility_and_empty_queries() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "workspace/lib.rs");
        let snapshot = dependency_snapshot(vec![dependency_file(
            "library",
            "dependency/lib.rs",
            "dependency",
        )]);
        let search = make_search(&idx, &ws).with_dependency_snapshot(&snapshot);

        assert_eq!(
            search.find_file("lib").unwrap(),
            vec![path("workspace/lib.rs")]
        );
        assert!(search.find_file("").unwrap().is_empty());
        assert!(search.find_file("  ").unwrap().is_empty());
        assert!(
            search
                .find_file_scoped(&FileQuery::parse("").unwrap(), SearchScope::all(), None)
                .unwrap()
                .results
                .is_empty()
        );
    }

    #[test]
    fn filename_search_propagates_dependency_report_without_converting_issues_to_errors() {
        let issue = DependencyIndexIssue {
            root_id: dependency_root("library"),
            path: Some(path("unreadable.rs")),
            reason: DependencyIndexIssueReason::EntryUnreadable,
        };
        let report = DependencyIndexReport {
            indexed_files: 0,
            indexed_bytes: 0,
            skipped_files: 1,
            truncated: false,
            limit_reasons: Vec::new(),
            issues: vec![issue],
        };
        let snapshot = DependencyIndexSnapshot::new(Vec::new(), report.clone());
        let ws = ProjectWorkspace::new();
        let idx = InvertedIndex::new();

        let result = make_search(&idx, &ws)
            .with_dependency_snapshot(&snapshot)
            .find_file_scoped(
                &FileQuery::parse("lib").unwrap(),
                SearchScope::dependencies_only(),
                None,
            )
            .unwrap();

        assert!(result.results.is_empty());
        assert_eq!(result.dependency_report, report);
    }

    #[test]
    fn filename_search_preserves_infallible_workspace_behavior() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        let stale = add_file(&mut ws, &mut idx, "stale/lib.rs");
        ws.remove(stale).unwrap();
        add_file(&mut ws, &mut idx, "valid/lib.rs");

        let result = make_search(&idx, &ws)
            .find_file_scoped(
                &FileQuery::parse("lib").unwrap(),
                SearchScope::workspace_only(),
                None,
            )
            .unwrap();

        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].path, path("valid/lib.rs"));
        assert_eq!(
            result.results[0].locator,
            SearchResultLocator::Workspace(path("valid/lib.rs"))
        );
    }

    mod list_dir {
        use super::*;
        use std::num::NonZeroUsize;

        #[test]
        fn directory_entry_kind_exists_and_represents_exactly_file_and_dir_entry_kinds() {
            assert_eq!(
                serde_json::to_value(DirectoryEntryKind::File).unwrap(),
                serde_json::json!("file")
            );
            assert_eq!(
                serde_json::to_value(DirectoryEntryKind::Dir).unwrap(),
                serde_json::json!("dir")
            );
        }

        #[test]
        fn directory_entry_exists_with_public_path_name_and_kind_fields_using_relative_path() {
            let entry = DirectoryEntry {
                path: path("src/lib.rs"),
                name: "lib.rs".to_string(),
                kind: DirectoryEntryKind::File,
            };

            assert_eq!(entry.path.as_str(), "src/lib.rs");
            assert_eq!(entry.name, "lib.rs");
            assert_eq!(entry.kind, DirectoryEntryKind::File);
        }

        #[test]
        fn list_dir_request_exists_with_public_path_recursive_and_max_depth_fields() {
            let request = ListDirRequest {
                path: path("src"),
                recursive: true,
                max_depth: Some(NonZeroUsize::new(2).unwrap()),
            };

            assert_eq!(request.path.as_str(), "src");
            assert!(request.recursive);
            assert_eq!(request.max_depth.map(NonZeroUsize::get), Some(2));
        }

        #[test]
        fn list_dir_result_exists_with_public_entries_field_containing_directory_entry_values() {
            let result = ListDirResult {
                entries: vec![DirectoryEntry {
                    path: path("src"),
                    name: "src".to_string(),
                    kind: DirectoryEntryKind::Dir,
                }],
            };

            assert_eq!(result.entries.len(), 1);
            assert_eq!(result.entries[0].path.as_str(), "src");
            assert_eq!(result.entries[0].kind, DirectoryEntryKind::Dir);
        }

        #[test]
        fn search_use_case_declares_list_dir_returning_list_dir_result_or_domain_error() {
            fn assert_signature<T: SearchUseCase>(
                use_case: &T,
                request: ListDirRequest,
            ) -> Result<ListDirResult, DomainError> {
                use_case.list_dir(request)
            }

            let mut ws = ProjectWorkspace::new();
            let mut idx = InvertedIndex::new();
            add_file(&mut ws, &mut idx, "src/lib.rs");
            add_file(&mut ws, &mut idx, "src/main.rs");

            let result = assert_signature(
                &make_search(&idx, &ws),
                ListDirRequest {
                    path: path("src"),
                    recursive: false,
                    max_depth: None,
                },
            )
            .unwrap();

            let entries: Vec<(&str, DirectoryEntryKind)> = result
                .entries
                .iter()
                .map(|entry| (entry.path.as_str(), entry.kind))
                .collect();

            assert_eq!(
                entries,
                vec![
                    ("src/lib.rs", DirectoryEntryKind::File),
                    ("src/main.rs", DirectoryEntryKind::File),
                ]
            );
        }

        fn entry(path: &str, kind: DirectoryEntryKind) -> DirectoryEntry {
            DirectoryEntry {
                path: super::path(path),
                name: path.rsplit('/').next().unwrap_or(path).to_string(),
                kind,
            }
        }

        fn list_paths(
            tracked_paths: &[&str],
            request_path: &str,
            recursive: bool,
            max_depth: Option<usize>,
        ) -> Result<ListDirResult, DomainError> {
            let mut ws = ProjectWorkspace::new();
            let mut idx = InvertedIndex::new();
            for tracked_path in tracked_paths {
                add_file(&mut ws, &mut idx, tracked_path);
            }

            make_search(&idx, &ws).list_dir(ListDirRequest {
                path: super::path(request_path),
                recursive,
                max_depth: max_depth.map(|depth| NonZeroUsize::new(depth).unwrap()),
            })
        }

        #[test]
        fn list_dir_returns_src_a_rs_and_src_b_rs_as_files_and_src_net_as_dir_for_src_direct_listing()
         {
            let result = list_paths(
                &["src/a.rs", "src/b.rs", "src/net/c.rs"],
                "src",
                false,
                None,
            )
            .unwrap();

            assert_eq!(
                result.entries,
                vec![
                    entry("src/a.rs", DirectoryEntryKind::File),
                    entry("src/b.rs", DirectoryEntryKind::File),
                    entry("src/net", DirectoryEntryKind::Dir),
                ]
            );
        }

        #[test]
        fn list_dir_treats_empty_path_as_workspace_root_and_returns_direct_root_entries() {
            let result = list_paths(
                &["README.md", "src/lib.rs", "tests/search.rs"],
                "",
                false,
                None,
            )
            .unwrap();

            assert_eq!(
                result.entries,
                vec![
                    entry("README.md", DirectoryEntryKind::File),
                    entry("src", DirectoryEntryKind::Dir),
                    entry("tests", DirectoryEntryKind::Dir),
                ]
            );
        }

        #[test]
        fn list_dir_treats_dot_path_as_workspace_root_with_same_entries_and_order_as_empty_path() {
            let tracked_paths = ["README.md", "src/lib.rs", "tests/search.rs"];

            let empty_path = list_paths(&tracked_paths, "", false, None).unwrap();
            let dot_path = list_paths(&tracked_paths, ".", false, None).unwrap();

            assert_eq!(dot_path.entries, empty_path.entries);
        }

        #[test]
        fn list_dir_treats_trailing_slash_path_as_same_directory_for_direct_listing() {
            let tracked_paths = ["src/a.rs", "src/b.rs", "src/net/c.rs"];

            let without_slash = list_paths(&tracked_paths, "src", false, None).unwrap();
            let with_slash = list_paths(&tracked_paths, "src/", false, None).unwrap();

            assert_eq!(with_slash.entries, without_slash.entries);
        }

        #[test]
        fn list_dir_recursive_includes_synthesized_directories_and_descendant_files() {
            let result = list_paths(&["src/net/c.rs"], "src", true, None).unwrap();

            assert_eq!(
                result.entries,
                vec![
                    entry("src/net", DirectoryEntryKind::Dir),
                    entry("src/net/c.rs", DirectoryEntryKind::File),
                ]
            );
        }

        #[test]
        fn list_dir_treats_trailing_slash_path_as_same_directory_for_recursive_listing() {
            let tracked_paths = ["src/net/c.rs"];

            let without_slash = list_paths(&tracked_paths, "src", true, None).unwrap();
            let with_slash = list_paths(&tracked_paths, "src/", true, None).unwrap();

            assert_eq!(with_slash.entries, without_slash.entries);
        }

        #[test]
        fn list_dir_recursive_with_max_depth_one_includes_src_net_dir_and_excludes_src_net_c_rs() {
            let result = list_paths(&["src/net/c.rs"], "src", true, Some(1)).unwrap();

            assert_eq!(
                result.entries,
                vec![entry("src/net", DirectoryEntryKind::Dir)]
            );
            assert!(
                result
                    .entries
                    .iter()
                    .all(|entry| entry.path.as_str() != "src/net/c.rs"),
                "max_depth:1 must exclude src/net/c.rs; got {:?}",
                result.entries
            );
        }

        #[test]
        fn list_dir_de_duplicates_synthesized_directories_for_shared_directory_prefixes() {
            let result = list_paths(
                &["src/net/client.rs", "src/net/server.rs", "src/ui/view.rs"],
                "src",
                false,
                None,
            )
            .unwrap();

            assert_eq!(
                result.entries,
                vec![
                    entry("src/net", DirectoryEntryKind::Dir),
                    entry("src/ui", DirectoryEntryKind::Dir),
                ]
            );
        }

        #[test]
        fn list_dir_sorts_all_returned_entries_deterministically_by_workspace_relative_path() {
            let result = list_paths(
                &["src/z.rs", "src/a.rs", "src/net/c.rs", "src/m.rs"],
                "src",
                false,
                None,
            )
            .unwrap();

            assert_eq!(
                result.entries,
                vec![
                    entry("src/a.rs", DirectoryEntryKind::File),
                    entry("src/m.rs", DirectoryEntryKind::File),
                    entry("src/net", DirectoryEntryKind::Dir),
                    entry("src/z.rs", DirectoryEntryKind::File),
                ]
            );
        }

        #[test]
        fn list_dir_returns_empty_entries_for_path_with_no_tracked_descendants() {
            let result = list_paths(&["src/lib.rs"], "missing", false, None).unwrap();

            assert_eq!(result, ListDirResult { entries: vec![] });
        }

        #[test]
        fn list_dir_returns_not_a_directory_error_when_request_path_exactly_matches_tracked_file() {
            let err = list_paths(&["src/lib.rs"], "src/lib.rs", false, None).unwrap_err();

            assert_eq!(err, DomainError::NotADirectory(super::path("src/lib.rs")));
        }

        #[test]
        fn list_dir_returns_not_a_directory_error_when_trailing_slash_path_matches_tracked_file() {
            let err = list_paths(&["src/lib.rs"], "src/lib.rs/", false, None).unwrap_err();

            assert_eq!(err, DomainError::NotADirectory(super::path("src/lib.rs")));
        }

        #[test]
        fn domain_error_has_exactly_not_a_directory_variant_carrying_requested_relative_path() {
            let requested = path("src/lib.rs");
            let err = DomainError::NotADirectory(requested.clone());

            assert_eq!(err, DomainError::NotADirectory(requested));
        }

        #[test]
        fn domain_error_not_a_directory_display_includes_path_as_str() {
            let path = path("src/lib.rs");
            let rendered = DomainError::NotADirectory(path.clone()).to_string();

            assert!(
                rendered.contains(path.as_str()),
                "NotADirectory display must include requested path; got {rendered:?}"
            );
        }

        #[test]
        fn existing_search_use_case_methods_and_dtos_remain_source_compatible_except_implementors_needing_list_dir()
         {
            let mut ws = ProjectWorkspace::new();
            let mut idx = InvertedIndex::new();
            let file_id = add_file(&mut ws, &mut idx, "src/lib.rs");
            let search = make_search(&idx, &ws);

            let file_results = search.find_file("lib").unwrap();
            let text_results = search.search_text("lib").unwrap();
            let search_match = Match {
                path: path("src/lib.rs"),
                line_number: 1,
                line_content: "fn lib() {}".to_string(),
                file_id,
            };

            assert_eq!(file_results, vec![path("src/lib.rs")]);
            assert!(text_results.is_empty());
            assert_eq!(search_match.path.as_str(), "src/lib.rs");
        }
    }

    // ── TDD step 5/6: find_file basics ────────────────────────────────────────

    /// AC1 — both client files returned for query "client".
    #[test]
    fn ac1_both_client_files_returned() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/http/Client.rs");
        add_file(&mut ws, &mut idx, "src/db/client.rs");

        let results = make_search(&idx, &ws).find_file("client").unwrap();
        let paths: Vec<&str> = results.iter().map(|p| p.as_str()).collect();

        assert!(
            paths.contains(&"src/http/Client.rs"),
            "expected src/http/Client.rs; got {paths:?}"
        );
        assert!(
            paths.contains(&"src/db/client.rs"),
            "expected src/db/client.rs; got {paths:?}"
        );
    }

    /// AC2 — exact-filename match ranks first.
    #[test]
    fn ac2_exact_filename_ranks_first() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/http/Client.rs");
        add_file(&mut ws, &mut idx, "src/db/client.rs");

        let results = make_search(&idx, &ws).find_file("Client.rs").unwrap();
        assert!(
            !results.is_empty(),
            "expected at least one result for 'Client.rs'"
        );
        assert_eq!(
            results[0].as_str(),
            "src/http/Client.rs",
            "exact-filename match must rank first; got {results:?}"
        );
    }

    /// AC3 — removed file is absent from results for a token it held uniquely.
    #[test]
    fn ac3_removed_file_absent() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        let id = add_file(&mut ws, &mut idx, "src/http/Client.rs");
        add_file(&mut ws, &mut idx, "src/db/client.rs");

        // Remove from workspace AND index.
        ws.remove(id).unwrap();
        idx.remove(id);

        let results = make_search(&idx, &ws).find_file("http").unwrap();
        let paths: Vec<&str> = results.iter().map(|p| p.as_str()).collect();
        assert!(
            !paths.contains(&"src/http/Client.rs"),
            "removed file must not appear; got {paths:?}"
        );
    }

    /// AC5 — whitespace-only query returns empty, no error.
    #[test]
    fn ac5_whitespace_query_returns_empty() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/main.rs");

        let result = make_search(&idx, &ws).find_file("  ");
        assert!(result.is_ok(), "whitespace query must not error");
        assert!(
            result.unwrap().is_empty(),
            "whitespace query must return empty vec"
        );
    }

    /// UN1 — empty query returns empty, no error.
    #[test]
    fn empty_query_returns_empty() {
        let ws = ProjectWorkspace::new();
        let idx = InvertedIndex::new();
        let result = make_search(&idx, &ws).find_file("");
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());
    }

    /// Stale handles in the index (workspace removed but index not cleaned up)
    /// are silently skipped.
    #[test]
    fn stale_handle_in_index_is_silently_skipped() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        let id = add_file(&mut ws, &mut idx, "src/http/Client.rs");
        // Remove from workspace only (simulating a lag between workspace and index).
        ws.remove(id).unwrap();
        // Index still contains the stale FileId.

        let result = make_search(&idx, &ws).find_file("client");
        assert!(result.is_ok());
        // Stale entry must not appear in results.
        assert!(
            result.unwrap().is_empty(),
            "stale handle must be silently skipped"
        );
    }

    /// A stale `FileId` whose slot was reused must not lend its words to the
    /// file that now lives in that slot.
    #[test]
    fn stale_handle_words_do_not_leak_into_a_reused_slot() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        let stale = add_file(&mut ws, &mut idx, "src/handler.rs");
        ws.remove(stale).unwrap();
        let reused = add_file(&mut ws, &mut idx, "src/other.txt");
        assert_eq!(reused.index(), stale.index(), "slot must be reused");

        let paths = make_search(&idx, &ws).find_file("handler").unwrap();
        assert!(paths.is_empty(), "got {paths:?}");
    }

    // ── TDD step 7/8: ranking determinism ────────────────────────────────────

    /// Ranking is deterministic: same workspace + query produces same order.
    #[test]
    fn ranking_is_deterministic() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/http/Client.rs");
        add_file(&mut ws, &mut idx, "src/db/client.rs");
        add_file(&mut ws, &mut idx, "src/client_utils.rs");

        let search = make_search(&idx, &ws);
        let first = search.find_file("client").unwrap();
        let second = search.find_file("client").unwrap();
        assert_eq!(first, second, "find_file must be deterministic");
    }

    /// Within the same tier paths are sorted lexicographically.
    #[test]
    fn within_tier_paths_sorted_lexicographically() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        // All are "other" tier (token hit, not exact/prefix filename match for "rs")
        // Actually "rs" is a full token; filenames ending in ".rs" have "rs" component.
        // Insert in reverse alphabetical order to confirm sorting.
        add_file(&mut ws, &mut idx, "src/z_module.rs");
        add_file(&mut ws, &mut idx, "src/a_module.rs");
        add_file(&mut ws, &mut idx, "src/m_module.rs");

        let results = make_search(&idx, &ws).find_file("module").unwrap();
        let paths: Vec<&str> = results.iter().map(|p| p.as_str()).collect();

        let mut sorted = paths.clone();
        sorted.sort_unstable();
        assert_eq!(
            paths, sorted,
            "results within each tier must be lexicographically sorted"
        );
    }

    /// Prefix match ranks above plain token match.
    #[test]
    fn prefix_tier_ranks_above_other_tier() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        // "client_utils.rs" — filename starts with "client" → prefix tier
        // "http_client.rs"  — filename contains "client" but doesn't start with it → other tier
        add_file(&mut ws, &mut idx, "src/http_client.rs");
        add_file(&mut ws, &mut idx, "src/client_utils.rs");

        let results = make_search(&idx, &ws).find_file("client").unwrap();
        let paths: Vec<&str> = results.iter().map(|p| p.as_str()).collect();

        let pos_prefix = paths
            .iter()
            .position(|p| *p == "src/client_utils.rs")
            .expect("client_utils.rs must be present");
        let pos_other = paths
            .iter()
            .position(|p| *p == "src/http_client.rs")
            .expect("http_client.rs must be present");

        assert!(
            pos_prefix < pos_other,
            "prefix-filename match must rank above other; got {paths:?}"
        );
    }

    /// Build a workspace of `count` files named `src/module_{i}/file_{i}.rs`.
    ///
    /// Every path shares the `file` token, so a `file_42` query hits all of
    /// them and `find_file` has to resolve and rank `count` candidates.
    fn numbered_workspace(count: u32) -> (ProjectWorkspace, InvertedIndex) {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        for i in 0..count {
            add_file(&mut ws, &mut idx, &format!("src/module_{i}/file_{i}.rs"));
        }
        (ws, idx)
    }

    /// Fastest of several `find_file` runs, so a preemption on a loaded
    /// machine inflates at most some samples, not the measurement.
    fn fastest_find_file(idx: &InvertedIndex, ws: &ProjectWorkspace, query: &str) -> Duration {
        (0..7)
            .map(|_| {
                let start = Instant::now();
                let results = FileSearch::new(idx, ws).find_file(query).unwrap();
                let elapsed = start.elapsed();
                assert!(!results.is_empty(), "{query} must match");
                elapsed
            })
            .min()
            .expect("at least one sample")
    }

    /// AC4: a 10k-file workspace resolves the requested file.
    #[test]
    fn ac4_ten_thousand_files_resolve_correctly() {
        let (ws, idx) = numbered_workspace(10_000);

        let results = FileSearch::new(&idx, &ws).find_file("file_42").unwrap();

        let paths: Vec<&str> = results.iter().map(|r| r.as_str()).collect();
        assert_eq!(paths.len(), 10_000, "every file shares the `file` token");
        assert_eq!(
            paths.first(),
            Some(&"src/module_42/file_42.rs"),
            "the prefix match must rank first; got {:?}",
            &paths[..paths.len().min(5)]
        );
    }

    /// AC4 complexity guard, independent of machine speed: ten times the
    /// candidates must cost roughly ten times as much. Linear resolution plus
    /// an n log n sort lands near 13x; a quadratic regression lands near 100x.
    #[test]
    fn ac4_find_file_cost_grows_linearly_with_candidate_count() {
        let (small_ws, small_idx) = numbered_workspace(1_000);
        let (large_ws, large_idx) = numbered_workspace(10_000);

        let small = fastest_find_file(&small_idx, &small_ws, "file_42");
        let large = fastest_find_file(&large_idx, &large_ws, "file_42");

        let ratio = large.as_secs_f64() / small.as_secs_f64().max(1e-9);
        assert!(
            ratio < 40.0,
            "find_file over 10x the files took {ratio:.1}x as long ({small:?} -> {large:?})"
        );
    }

    /// AC4 absolute bound: find_file over 10k files stays under 100 ms.
    ///
    /// Wall-clock bounds are meaningless in a debug build on a loaded machine,
    /// so this runs on demand against an optimized build:
    /// `cargo test --release -p core_engine --lib -- --ignored ac4_`
    #[test]
    #[ignore = "wall-clock bound: run with --release -- --ignored"]
    fn ac4_ten_thousand_files_find_file_under_100ms_in_release() {
        let (ws, idx) = numbered_workspace(10_000);

        let elapsed = fastest_find_file(&idx, &ws, "file_42");

        assert!(
            elapsed < Duration::from_millis(100),
            "find_file over 10k files took {elapsed:?} (expected < 100ms)"
        );
    }

    // ── Ranked find_file: exact name, path suffix, glob, limit ──────────────

    /// The PHP repository that motivated the ranking: an exact file name must
    /// beat every file that only shares the `php` extension or a short word.
    fn php_workspace() -> (ProjectWorkspace, InvertedIndex) {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        for p in [
            "bin/phpunit",
            "castor.php",
            "config/bundles.php",
            "config/preload.php",
            "migrations/Version20260101.php",
            "src/MessageHandler/RefsPushedHandler.php",
            "src/MessageHandler/IssueClosedHandler.php",
            "src/Message/RefsPushed.php",
            "tests/MessageHandler/RefsPushedHandlerTest.php",
            "cypress/e2e/refs.cy.ts",
        ] {
            add_file(&mut ws, &mut idx, p);
        }
        (ws, idx)
    }

    fn ranked(
        idx: &InvertedIndex,
        ws: &ProjectWorkspace,
        query: &str,
        limit: Option<usize>,
    ) -> RankedFiles {
        let query = FileQuery::parse(query).unwrap();
        make_search(idx, ws)
            .find_file_ranked(&query, limit.and_then(NonZeroUsize::new))
            .unwrap()
    }

    fn hits(result: &RankedFiles) -> Vec<(&str, FileMatchKind)> {
        result
            .matches
            .iter()
            .map(|hit| (hit.path.as_str(), hit.kind))
            .collect()
    }

    #[test]
    fn exact_file_name_ranks_above_fuzzy_extension_matches() {
        let (ws, idx) = php_workspace();
        let result = ranked(&idx, &ws, "RefsPushedHandler.php", None);
        let hits = hits(&result);
        assert_eq!(
            hits[0],
            (
                "src/MessageHandler/RefsPushedHandler.php",
                FileMatchKind::ExactName
            ),
            "{hits:?}"
        );
        let fuzzy: Vec<&str> = hits[1..].iter().map(|(p, _)| *p).collect();
        assert!(
            hits[1..]
                .iter()
                .all(|(_, kind)| *kind == FileMatchKind::Fuzzy),
            "{hits:?}"
        );
        assert_eq!(
            &fuzzy[..3],
            &[
                // refs + pushed + handler + php
                "tests/MessageHandler/RefsPushedHandlerTest.php",
                // refs + pushed + php
                "src/Message/RefsPushed.php",
                // handler + php
                "src/MessageHandler/IssueClosedHandler.php",
            ],
            "files sharing more query words rank first among fuzzy hits: {hits:?}"
        );
    }

    #[test]
    fn query_words_do_not_match_through_their_own_short_prefixes() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "src/Handler.php");
        add_file(&mut ws, &mut idx, "src/hanoi.rs");
        add_file(&mut ws, &mut idx, "src/client.rs");

        let paths = make_search(&idx, &ws).find_file("handler").unwrap();
        assert_eq!(paths, vec![path("src/Handler.php")]);
        // A short query still finds longer path words through the index.
        let paths = make_search(&idx, &ws).find_file("cli").unwrap();
        assert_eq!(paths, vec![path("src/client.rs")]);
    }

    #[test]
    fn case_sensitive_exact_name_beats_case_insensitive_one() {
        let mut ws = ProjectWorkspace::new();
        let mut idx = InvertedIndex::new();
        add_file(&mut ws, &mut idx, "a/readme.md");
        add_file(&mut ws, &mut idx, "b/README.md");
        let result = ranked(&idx, &ws, "README.md", None);
        assert_eq!(
            hits(&result),
            vec![
                ("b/README.md", FileMatchKind::ExactName),
                ("a/readme.md", FileMatchKind::ExactNameIgnoreCase),
            ]
        );
    }

    #[test]
    fn bare_name_puts_prefix_hits_before_fuzzy_ones() {
        let (ws, idx) = php_workspace();
        let result = ranked(&idx, &ws, "RefsPushedHandler", None);
        let hits = hits(&result);
        assert_eq!(
            &hits[..2],
            &[
                (
                    "src/MessageHandler/RefsPushedHandler.php",
                    FileMatchKind::NamePrefix
                ),
                (
                    "tests/MessageHandler/RefsPushedHandlerTest.php",
                    FileMatchKind::NamePrefix
                ),
            ],
            "{hits:?}"
        );
        assert_eq!(
            hits[2],
            ("src/Message/RefsPushed.php", FileMatchKind::Fuzzy),
            "two shared words beat one: {hits:?}"
        );
    }

    #[test]
    fn lowercase_query_still_finds_camel_case_file() {
        let (ws, idx) = php_workspace();
        let result = ranked(&idx, &ws, "pushedhandler", None);
        assert_eq!(
            hits(&result)[0],
            (
                "src/MessageHandler/RefsPushedHandler.php",
                FileMatchKind::Substring
            )
        );
    }

    #[test]
    fn path_suffix_ranks_above_name_prefix_and_fuzzy() {
        let (ws, idx) = php_workspace();
        let result = ranked(&idx, &ws, "MessageHandler/RefsPushedHandler.php", None);
        assert_eq!(
            hits(&result)[0],
            (
                "src/MessageHandler/RefsPushedHandler.php",
                FileMatchKind::PathSuffix
            )
        );
    }

    #[test]
    fn glob_returns_only_matching_paths() {
        let (ws, idx) = php_workspace();
        let result = ranked(&idx, &ws, "**/RefsPushedHandler.php", None);
        assert_eq!(
            hits(&result),
            vec![(
                "src/MessageHandler/RefsPushedHandler.php",
                FileMatchKind::Glob
            )]
        );
        assert_eq!(result.total, 1);

        let result = ranked(&idx, &ws, "src/**/*Handler.php", None);
        assert_eq!(
            hits(&result),
            vec![
                (
                    "src/MessageHandler/IssueClosedHandler.php",
                    FileMatchKind::Glob
                ),
                (
                    "src/MessageHandler/RefsPushedHandler.php",
                    FileMatchKind::Glob
                ),
            ]
        );

        let result = ranked(&idx, &ws, "config/*.php", None);
        assert_eq!(
            hits(&result),
            vec![
                ("config/bundles.php", FileMatchKind::Glob),
                ("config/preload.php", FileMatchKind::Glob),
            ]
        );
    }

    #[test]
    fn limit_keeps_the_best_hits_and_reports_the_total() {
        let (ws, idx) = php_workspace();
        let all = ranked(&idx, &ws, "RefsPushedHandler.php", None);
        let limited = ranked(&idx, &ws, "RefsPushedHandler.php", Some(2));
        assert_eq!(limited.matches.len(), 2);
        assert_eq!(limited.matches, all.matches[..2]);
        assert_eq!(limited.total, all.matches.len());
        assert_eq!(all.total, all.matches.len());

        let glob = ranked(&idx, &ws, "**/*.php", Some(3));
        assert_eq!(glob.matches.len(), 3);
        assert_eq!(glob.total, 8);
    }

    #[test]
    fn find_file_keeps_returning_paths_in_ranked_order() {
        let (ws, idx) = php_workspace();
        let paths = make_search(&idx, &ws)
            .find_file("**/RefsPushedHandler.php")
            .unwrap();
        assert_eq!(
            paths,
            vec![path("src/MessageHandler/RefsPushedHandler.php")]
        );
        // An invalid glob still searches literally instead of failing.
        assert!(make_search(&idx, &ws).find_file("src/[*.php").is_ok());
    }

    // ── TDD step 9/10: search_text_capped (OP1 reachable from trait) ─────────

    #[test]
    fn search_text_capped_delegates_the_requested_limit() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let idx = InvertedIndex::new();
        let file_path = path("searchable.rs");
        let file_id = ws
            .insert(file_path.clone(), FileMetadata::default())
            .unwrap();
        fs.write(
            file_path.clone(),
            b"needle first\nneedle second\nneedle third\n".to_vec(),
        )
        .unwrap();

        let results = FileSearch::new(&idx, &ws)
            .with_fs(&fs)
            .search_text_capped("needle", 2)
            .unwrap();

        assert_eq!(
            results,
            vec![
                Match {
                    path: file_path.clone(),
                    line_number: 1,
                    line_content: "needle first".to_owned(),
                    file_id,
                },
                Match {
                    path: file_path,
                    line_number: 2,
                    line_content: "needle second".to_owned(),
                    file_id,
                },
            ]
        );
    }

    // ── Property test: deterministic ranking ─────────────────────────────────

    #[cfg(test)]
    mod prop_tests {
        use super::*;
        use crate::domain::token::tokenize;
        use proptest::prelude::*;

        proptest! {
            /// Two identical calls to find_file on the same index+workspace must
            /// return exactly the same ordered result.
            #[test]
            fn prop_find_file_is_deterministic(
                query in "[a-z]{3,8}",
                paths in prop::collection::vec("[a-z]{3,6}/[a-z]{3,8}\\.rs", 1..20),
            ) {
                let mut ws = ProjectWorkspace::new();
                let mut idx = InvertedIndex::new();

                for p in &paths {
                    // Deduplicate paths before inserting.
                    if ws.get_by_path(&RelativePath::new(p)).is_none() {
                        let rel = RelativePath::new(p.clone());
                        let id = ws.insert(rel, FileMetadata::default()).unwrap();
                        idx.insert(id, &tokenize(p));
                    }
                }

                let search = FileSearch::new(&idx, &ws);
                let first = search.find_file(&query).unwrap();
                let second = search.find_file(&query).unwrap();
                prop_assert_eq!(first, second);
            }
        }
    }
}
