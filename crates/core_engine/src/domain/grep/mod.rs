//! `TextSearch` — brute-force, CPU-parallel content search (spec 07).
//!
//! # Architecture
//!
//! ```text
//!  search_text(pattern, cap):
//!    file_ids = workspace.all_file_ids()      (read lock, snapshot — O(n))
//!         │ par_iter (Rayon work-stealing pool — U1)
//!         ▼
//!    for each FileId:
//!      path = workspace.get(file_id).path
//!      bytes = fs_port.read(path)             (through FileSystemPort — DI)
//!          └── NotFound / ReadFailed  → skip  (UN1)
//!      SIMD scan of the bytes for the pattern (memchr::memmem)
//!          ├── no occurrence          → done (most files: one scan)
//!          └── occurrences            → their lines, as `lines()` splits them
//!                                       non-UTF-8 file → skip (UN2, policy: skip binary)
//!          │ early-stop when AtomicUsize cap reached (OP1)
//!          ▼
//!      collect Match { path, line_number (1-based), line_content, file_id }
//!         │
//!         ▼
//!    flatten → sort by (path, line_number) → Vec<Match>   (bounded by cap / deterministic AC1)
//! ```
//!
//! # Design decisions
//!
//! **Pattern matching — literal substring (YAGNI)**
//!
//! The spec permits literal+regex via the `regex` crate but does not require it.
//! A literal substring is sufficient for spec 07 acceptance criteria and
//! avoids a ~3 MB transitive dependency. It is found in a file's bytes with
//! `memchr::memmem` rather than line by line with `str::contains`: the file is
//! split into lines, and checked to be UTF-8, only when it holds the pattern,
//! with the very lines and line numbers `lines()` + `contains` would give. Regex support is deferred to the spec
//! that explicitly requires it.
//!
//! **Determinism — sort by `(path, line_number)` before returning**
//!
//! Rayon `par_iter` delivers results in non-deterministic order. We collect into
//! a `Vec<Match>` and then sort once. `Match` derives `Ord` with `path` first so
//! `Vec::sort` is stable across test runs regardless of core count or scheduling.
//!
//! **Cancellation / cap (OP1) — shared `AtomicUsize`**
//!
//! A `cap: Option<usize>` parameter bounds the result count. Each parallel
//! closure reserves result slots with an `AtomicUsize` counter. When the counter
//! reaches the cap the closure returns an empty `Vec`, which costs nothing and
//! terminates the work item without a panic.
//!
//! **Rayon inside domain**
//!
//! Rayon provides CPU parallelism with no I/O API surface. It is in the same
//! category as `std::collections` — an algorithmic tool, not infrastructure.
//! The hexagonal-boundary invariant forbids `sled`, `std::fs`, `wasmtime`, and
//! `notify`; `rayon` is not on that list. The domain depends only on the
//! `FileSystemPort` *trait*, never a concrete adapter.
//!
//! **Binary-file policy (UN2) — skip**
//!
//! `std::str::from_utf8` failure means the file is binary or uses a non-UTF-8
//! encoding. We skip such files silently: returning garbage matches from a lossy
//! decode is worse than returning no matches. The policy is documented here so
//! future callers know what to expect.
#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicUsize, Ordering};

use rayon::prelude::*;

use crate::domain::workspace::ProjectWorkspace;
use crate::domain::{DomainError, FileId};
use crate::ports::FileSystemPort;
use crate::ports::inbound::Match;

// ── TextSearch ────────────────────────────────────────────────────────────────

/// Brute-force parallel content search over all tracked files (spec 07).
///
/// # Examples
///
/// ```
/// use core_engine::domain::grep::TextSearch;
/// use core_engine::domain::workspace::ProjectWorkspace;
/// use core_engine::domain::virtual_file::FileMetadata;
/// use core_engine::domain::RelativePath;
/// use core_engine::adapters::InMemoryFs;
/// use core_engine::ports::FileSystemPort;
///
/// let mut workspace = ProjectWorkspace::new();
/// let mut fs = InMemoryFs::new();
///
/// let path = RelativePath::new("src/main.rs");
/// workspace.insert(path.clone(), FileMetadata::default()).unwrap();
/// fs.write(path, b"fn main() { println!(\"hello\"); }\n".to_vec()).unwrap();
///
/// let results = TextSearch::new(&workspace, &fs)
///     .search("hello", None)
///     .unwrap();
///
/// assert_eq!(results.len(), 1);
/// assert_eq!(results[0].line_number, 1);
/// ```
pub struct TextSearch<'a> {
    workspace: &'a ProjectWorkspace,
    // Decision: `dyn FileSystemPort + Sync` so the reference can be shared
    // across Rayon worker threads. `Sync` is satisfied by every concrete
    // adapter we have (InMemoryFs, RealFs) since none uses interior mutability
    // visible to readers. The search only *reads* through the port.
    fs: &'a (dyn FileSystemPort + Sync),
}

impl<'a> TextSearch<'a> {
    /// Create a `TextSearch` that reads workspace metadata from `workspace` and
    /// file contents from `fs`.
    ///
    /// # Sync bound
    ///
    /// `fs` must be `Sync` so the reference can be shared across Rayon worker
    /// threads. All provided adapters (`InMemoryFs`, `RealFs`) satisfy this
    /// bound. The search never mutates the file system.
    #[must_use]
    pub fn new(workspace: &'a ProjectWorkspace, fs: &'a (dyn FileSystemPort + Sync)) -> Self {
        Self { workspace, fs }
    }

    /// Search all tracked files for lines containing `pattern` (literal
    /// substring, case-sensitive).
    ///
    /// # Parameters
    ///
    /// - `pattern` — the literal string to search for.
    /// - `cap` — optional upper bound on the number of matches to collect.
    ///   When the cap is reached the search stops early and returns partial
    ///   results (OP1). Pass `None` for an unbounded search.
    ///
    /// # Errors
    ///
    /// Currently infallible — returns `Ok` always. The `Result` wrapper is
    /// preserved for `SearchUseCase` compatibility.
    ///
    /// # Notes
    ///
    /// - Unreadable files (deleted, permissions) are skipped — not fatal (UN1).
    /// - Binary / non-UTF-8 files are skipped without panicking (UN2).
    /// - Results are sorted by `(path, line_number)` for determinism (AC1).
    pub fn search(&self, pattern: &str, cap: Option<usize>) -> Result<Vec<Match>, DomainError> {
        self.search_with_validation(pattern, cap, validate_utf8)
    }

    fn search_with_validation<V>(
        &self,
        pattern: &str,
        cap: Option<usize>,
        validate_utf8: V,
    ) -> Result<Vec<Match>, DomainError>
    where
        V: Fn(&[u8]) -> Result<(), std::str::Utf8Error> + Sync,
    {
        self.search_with_observers(pattern, cap, validate_utf8, || {})
    }

    fn search_with_observers<V, D>(
        &self,
        pattern: &str,
        cap: Option<usize>,
        validate_utf8: V,
        candidate_demand: D,
    ) -> Result<Vec<Match>, DomainError>
    where
        V: Fn(&[u8]) -> Result<(), std::str::Utf8Error> + Sync,
        D: Fn() + Sync,
    {
        let file_ids: Vec<FileId> = self.workspace.all_file_ids();

        // Shared match counter for the early-stop cap (OP1).
        // Decision: plain &AtomicUsize rather than Arc<AtomicUsize> — Rayon's
        // par_iter closures require Sync + Send but not 'static, so a borrow
        // bounded by this stack frame compiles directly. AtomicUsize is Sync,
        // so &AtomicUsize is Send + Sync. No heap allocation needed.
        let counter = AtomicUsize::new(0);
        let effective_cap = cap.unwrap_or(usize::MAX);
        // Built once, shared by the workers: SIMD substring search over a
        // file's bytes, so a file without the pattern is scanned once.
        let finder = memchr::memmem::Finder::new(pattern.as_bytes());

        let mut matches: Vec<Match> = file_ids
            .par_iter()
            .flat_map(|&file_id| {
                // Check cap before doing any work for this file.
                if counter.load(Ordering::Relaxed) >= effective_cap {
                    return vec![];
                }

                // Resolve the path (workspace is read-only here — no lock needed).
                let path = match self.workspace.get(file_id) {
                    Ok(vf) => vf.path.clone(),
                    // Stale handle — skip (UN1).
                    Err(_) => return vec![],
                };

                // Read file contents through the port (UN1: skip on any error).
                let bytes = match self.fs.read(&path) {
                    Ok(b) => b,
                    Err(_) => return vec![],
                };

                let Some(first_candidate) = finder.find(&bytes) else {
                    return vec![];
                };
                if validate_utf8(&bytes).is_err() {
                    return vec![];
                }

                collect_candidates(
                    CandidateDemand::new(
                        CandidateLines::new(&bytes, pattern.as_bytes(), first_candidate),
                        &candidate_demand,
                    ),
                    &path,
                    file_id,
                    &counter,
                    effective_cap,
                )
            })
            .collect();

        // Sort by (path, line_number) so results are deterministic regardless
        // of Rayon scheduling order (AC1).
        matches.sort();
        Ok(matches)
    }
}

fn validate_utf8(bytes: &[u8]) -> Result<(), std::str::Utf8Error> {
    std::str::from_utf8(bytes).map(|_| ())
}

struct CandidateLines<'a> {
    bytes: &'a [u8],
    finder: memchr::memmem::Finder<'a>,
    next_candidate: Option<usize>,
    line_start: usize,
    line_index: usize,
}

impl<'a> CandidateLines<'a> {
    fn new(bytes: &'a [u8], pattern: &'a [u8], first_candidate: usize) -> Self {
        Self {
            bytes,
            finder: memchr::memmem::Finder::new(pattern),
            next_candidate: (!bytes.is_empty()).then_some(first_candidate),
            line_start: 0,
            line_index: 0,
        }
    }
}

impl<'a> Iterator for CandidateLines<'a> {
    type Item = (usize, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        while let Some(candidate) = self.next_candidate {
            let skipped = &self.bytes[self.line_start..candidate];
            self.line_index += memchr::memchr_iter(b'\n', skipped).count();
            if let Some(last_newline) = memchr::memrchr(b'\n', skipped) {
                self.line_start += last_newline + 1;
            }

            let line_end = memchr::memchr(b'\n', &self.bytes[candidate..])
                .map_or(self.bytes.len(), |offset| candidate + offset);
            let mut line = &self.bytes[self.line_start..line_end];
            if line_end < self.bytes.len()
                && let Some(without_carriage_return) = line.strip_suffix(b"\r")
            {
                line = without_carriage_return;
            }

            let current_line_index = self.line_index;
            if line_end == self.bytes.len() {
                self.next_candidate = None;
            } else {
                self.line_start = line_end + 1;
                self.line_index += 1;
                self.next_candidate = if self.line_start == self.bytes.len() {
                    None
                } else {
                    self.finder
                        .find(&self.bytes[self.line_start..])
                        .map(|offset| self.line_start + offset)
                };
            }

            if self.finder.find(line).is_some() {
                return Some((current_line_index, line));
            }
        }

        None
    }
}

/// Observes every request for a candidate item without changing candidate
/// selection. Production uses a no-op observer; tests use it to prove that
/// invalid UTF-8 is rejected before candidate enumeration begins.
struct CandidateDemand<I, D> {
    candidates: I,
    on_demand: D,
}

impl<I, D> CandidateDemand<I, D> {
    fn new(candidates: I, on_demand: D) -> Self {
        Self {
            candidates,
            on_demand,
        }
    }
}

impl<I, D> Iterator for CandidateDemand<I, D>
where
    I: Iterator,
    D: Fn(),
{
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        (self.on_demand)();
        self.candidates.next()
    }
}

fn collect_candidates<'a, I>(
    candidates: I,
    path: &crate::domain::RelativePath,
    file_id: FileId,
    counter: &AtomicUsize,
    effective_cap: usize,
) -> Vec<Match>
where
    I: Iterator<Item = (usize, &'a [u8])>,
{
    let mut matches = Vec::new();
    let mut candidates = candidates;
    while counter.load(Ordering::Relaxed) < effective_cap {
        let Some((zero_based_line, line)) = candidates.next() else {
            break;
        };
        let line_number = (zero_based_line as u64 + 1).min(u64::from(u32::MAX)) as u32;
        if counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (current < effective_cap).then_some(current + 1)
            })
            .is_err()
        {
            break;
        }

        matches.push(Match {
            path: path.clone(),
            line_number,
            line_content: String::from_utf8_lossy(line).into_owned(),
            file_id,
        });
    }
    matches
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::*;
    use crate::adapters::InMemoryFs;
    use crate::domain::RelativePath;
    use crate::domain::index::{FileSearch, InvertedIndex};
    use crate::domain::search::{
        DependencyIndexIssue, DependencyIndexIssueReason, DependencyIndexReport,
        DependencyIndexSnapshot, DependencyPath, DependencyRootId, IndexedDependencyFile,
        SearchResultLocator, SearchResultOrigin, SearchScope,
    };
    use crate::domain::token::tokenize;
    use crate::domain::virtual_file::FileMetadata;
    use crate::ports::FileSystemPort;
    use crate::ports::inbound::SearchUseCase;

    // ── Helpers ───────────────────────────────────────────────────────────────

    fn path(s: &str) -> RelativePath {
        RelativePath::new(s)
    }

    /// Insert a file into the workspace and write its content to the fs.
    fn add_file(ws: &mut ProjectWorkspace, fs: &mut InMemoryFs, p: &str, content: &[u8]) -> FileId {
        let rel = path(p);
        let id = ws.insert(rel.clone(), FileMetadata::default()).unwrap();
        fs.write(rel, content.to_vec()).unwrap();
        id
    }

    fn add_searchable_file(
        ws: &mut ProjectWorkspace,
        fs: &mut InMemoryFs,
        index: &mut InvertedIndex,
        p: &str,
        content: &[u8],
    ) -> FileId {
        let id = add_file(ws, fs, p, content);
        index.insert(id, &tokenize(p));
        id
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
    fn text_search_respects_workspace_dependency_combined_and_empty_scopes() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let mut index = InvertedIndex::new();
        add_searchable_file(
            &mut ws,
            &mut fs,
            &mut index,
            "workspace.rs",
            b"needle workspace\n",
        );
        let snapshot = dependency_snapshot(vec![dependency_file(
            "library",
            "dependency.rs",
            "needle dependency\n",
        )]);
        let search = FileSearch::new(&index, &ws)
            .with_fs(&fs)
            .with_dependency_snapshot(&snapshot);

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
            let result = search.search_text_scoped("needle", scope).unwrap();
            assert_eq!(
                result
                    .matches
                    .into_iter()
                    .map(|entry| entry.origin)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn text_search_orders_and_deduplicates_owned_results() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let mut index = InvertedIndex::new();
        add_searchable_file(
            &mut ws,
            &mut fs,
            &mut index,
            "src/lib.rs",
            b"needle workspace\n",
        );
        let duplicate = dependency_file("zeta", "src/lib.rs", "needle dependency\n");
        let snapshot = dependency_snapshot(vec![
            duplicate.clone(),
            dependency_file("alpha", "src/a.rs", "needle alpha\n"),
            duplicate,
        ]);

        let result = FileSearch::new(&index, &ws)
            .with_fs(&fs)
            .with_dependency_snapshot(&snapshot)
            .search_text_scoped("needle", SearchScope::all())
            .unwrap();

        assert_eq!(
            result
                .matches
                .into_iter()
                .map(|entry| entry.locator)
                .collect::<Vec<_>>(),
            vec![
                SearchResultLocator::Workspace(path("src/lib.rs")),
                SearchResultLocator::Dependency(dependency_path("alpha", "src/a.rs")),
                SearchResultLocator::Dependency(dependency_path("zeta", "src/lib.rs")),
            ]
        );
    }

    #[test]
    fn text_search_preserves_workspace_only_and_capped_compatibility() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let mut index = InvertedIndex::new();
        add_searchable_file(
            &mut ws,
            &mut fs,
            &mut index,
            "workspace.rs",
            b"needle one\nneedle two\n",
        );
        let snapshot = dependency_snapshot(vec![dependency_file(
            "library",
            "dependency.rs",
            "needle dependency\n",
        )]);
        let search = FileSearch::new(&index, &ws)
            .with_fs(&fs)
            .with_dependency_snapshot(&snapshot);

        let compatible = search.search_text("needle").unwrap();
        assert_eq!(compatible.len(), 2);
        assert!(
            compatible
                .iter()
                .all(|entry| entry.path == path("workspace.rs"))
        );

        let capped = search.search_text_capped("needle", 1).unwrap();
        assert_eq!(capped.len(), 1);
        assert_eq!(capped[0].path, path("workspace.rs"));
    }

    #[test]
    fn text_search_preserves_empty_pattern_behavior() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let mut index = InvertedIndex::new();
        add_searchable_file(
            &mut ws,
            &mut fs,
            &mut index,
            "workspace.rs",
            b"workspace one\nworkspace two\n",
        );
        let snapshot = dependency_snapshot(vec![dependency_file(
            "library",
            "dependency.rs",
            "dependency one\ndependency two\n",
        )]);

        let result = FileSearch::new(&index, &ws)
            .with_fs(&fs)
            .with_dependency_snapshot(&snapshot)
            .search_text_scoped("", SearchScope::all())
            .unwrap();

        assert_eq!(result.matches.len(), 4);
        assert_eq!(
            result
                .matches
                .iter()
                .map(|entry| entry.line_content.as_str())
                .collect::<Vec<_>>(),
            vec![
                "workspace one",
                "workspace two",
                "dependency one",
                "dependency two",
            ]
        );
    }

    #[test]
    fn text_search_propagates_dependency_report_without_converting_issues_to_errors() {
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
        let fs = InMemoryFs::new();
        let index = InvertedIndex::new();

        let result = FileSearch::new(&index, &ws)
            .with_fs(&fs)
            .with_dependency_snapshot(&snapshot)
            .search_text_scoped("needle", SearchScope::dependencies_only())
            .unwrap();

        assert!(result.matches.is_empty());
        assert_eq!(result.dependency_report, report);
    }

    #[test]
    fn text_search_preserves_workspace_read_failure_skipping() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let mut index = InvertedIndex::new();
        add_searchable_file(
            &mut ws,
            &mut fs,
            &mut index,
            "readable.rs",
            b"needle readable\n",
        );
        let missing_path = path("missing.rs");
        let missing_id = ws
            .insert(missing_path.clone(), FileMetadata::default())
            .unwrap();
        index.insert(missing_id, &tokenize(missing_path.as_str()));

        let result = FileSearch::new(&index, &ws)
            .with_fs(&fs)
            .search_text_scoped("needle", SearchScope::workspace_only())
            .unwrap();

        assert_eq!(result.matches.len(), 1);
        assert_eq!(result.matches[0].path, path("readable.rs"));
        assert_eq!(result.matches[0].origin, SearchResultOrigin::Workspace);
    }

    // ── Scanning bytes for the pattern, as `str::lines` + `contains` would ──

    /// The search's former scan, kept as the oracle of [`CandidateLines`].
    fn reference(text: &str, pattern: &str) -> Vec<(usize, String)> {
        text.lines()
            .enumerate()
            .filter(|(_, line)| line.contains(pattern))
            .map(|(i, line)| (i, line.to_owned()))
            .collect()
    }

    /// Lines found by scanning the bytes are the ones `lines()` + `contains`
    /// finds: line endings `\n` and `\r\n`, a bare `\r`, no final newline,
    /// several matches on a line, patterns holding `\r` or `\n`, the empty
    /// pattern, and multi-byte characters.
    #[test]
    fn scanning_bytes_finds_the_lines_contains_finds() {
        let texts = [
            "",
            "\n",
            "\n\n",
            "needle",
            "needle\n",
            "a needle b needle c\nno\nneedle",
            "x\r\nneedle\r\ny\r\n",
            "needle\r",
            "needle\r\r\n",
            "a\rneedle\rb\n",
            "line\r\n\r\nneedle\r\n\r\n",
            "é needle ü\nneedleneedle\n日本 needle",
            "needl\needle\n",
        ];
        let patterns = [
            "needle",
            "\r",
            "e\r",
            "\n",
            "e\ne",
            "",
            "l\r",
            "日本",
            "zzz",
            "needleneedle",
        ];
        for text in texts {
            for pattern in patterns {
                let finder = memchr::memmem::Finder::new(pattern);
                let found: Vec<(usize, String)> = finder
                    .find(text.as_bytes())
                    .into_iter()
                    .flat_map(|first_candidate| {
                        CandidateLines::new(text.as_bytes(), pattern.as_bytes(), first_candidate)
                    })
                    .map(|(i, line)| (i, String::from_utf8(line.to_vec()).unwrap()))
                    .collect();
                assert_eq!(
                    found,
                    reference(text, pattern),
                    "text {text:?}, pattern {pattern:?}"
                );
            }
        }
    }

    // ── TDD step 1/2: single-file match with line numbers ────────────────────

    /// AC1 — single file: correct line numbers and content returned.
    #[test]
    fn single_file_match_returns_correct_line_numbers() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let id = add_file(
            &mut ws,
            &mut fs,
            "src/main.rs",
            b"fn main() {}\nlet x = needle;\nprintln!();\n",
        );

        let results = TextSearch::new(&ws, &fs).search("needle", None).unwrap();

        assert_eq!(results.len(), 1, "expected exactly one match");
        assert_eq!(results[0].file_id, id);
        assert_eq!(results[0].path, path("src/main.rs"));
        assert_eq!(results[0].line_number, 2, "needle is on line 2");
        assert_eq!(results[0].line_content, "let x = needle;");
    }

    /// Multiple matches in one file preserve all line numbers.
    #[test]
    fn multiple_matches_in_one_file_all_returned() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        add_file(
            &mut ws,
            &mut fs,
            "src/lib.rs",
            b"needle first\nsomething else\nneedle second\n",
        );

        let results = TextSearch::new(&ws, &fs).search("needle", None).unwrap();

        assert_eq!(results.len(), 2);
        assert_eq!(results[0].line_number, 1);
        assert_eq!(results[0].line_content, "needle first");
        assert_eq!(results[1].line_number, 3);
        assert_eq!(results[1].line_content, "needle second");
    }

    /// Pattern not in file returns empty vec.
    #[test]
    fn no_match_returns_empty() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        add_file(&mut ws, &mut fs, "a.txt", b"hello world\n");

        let results = TextSearch::new(&ws, &fs).search("zzz", None).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn search_skips_utf8_validation_when_pattern_is_absent() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        add_file(&mut ws, &mut fs, "invalid.bin", b"unrelated\xffbytes");
        let validation_calls = AtomicUsize::new(0);

        let results = TextSearch::new(&ws, &fs)
            .search_with_validation("needle", None, |bytes| {
                validation_calls.fetch_add(1, Ordering::Relaxed);
                validate_utf8(bytes)
            })
            .unwrap();

        assert!(results.is_empty());
        assert_eq!(validation_calls.load(Ordering::Relaxed), 0);
    }

    // ── TDD step 3/4: multi-file match set ───────────────────────────────────

    /// AC1 — pattern in 3 files: exactly those matches returned with correct
    /// line numbers, sorted deterministically by (path, line_number).
    #[test]
    fn ac1_three_files_all_matches_with_correct_metadata() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();

        let id_a = add_file(&mut ws, &mut fs, "a.rs", b"no match\nfoo here\n");
        let id_b = add_file(&mut ws, &mut fs, "b.rs", b"foo bar\nnothing\n");
        let id_c = add_file(&mut ws, &mut fs, "c.rs", b"other\nfoo end\n");

        let results = TextSearch::new(&ws, &fs).search("foo", None).unwrap();

        // 3 matches total across 3 files.
        assert_eq!(results.len(), 3, "expected 3 matches; got {results:#?}");

        // Sorted by (path, line_number): a.rs:2, b.rs:1, c.rs:2
        assert_eq!(results[0].file_id, id_a);
        assert_eq!(results[0].path, path("a.rs"));
        assert_eq!(results[0].line_number, 2);
        assert_eq!(results[0].line_content, "foo here");

        assert_eq!(results[1].file_id, id_b);
        assert_eq!(results[1].path, path("b.rs"));
        assert_eq!(results[1].line_number, 1);
        assert_eq!(results[1].line_content, "foo bar");

        assert_eq!(results[2].file_id, id_c);
        assert_eq!(results[2].path, path("c.rs"));
        assert_eq!(results[2].line_number, 2);
        assert_eq!(results[2].line_content, "foo end");
    }

    /// Results are deterministic across repeated calls (AC1 / Rayon nondeterminism).
    #[test]
    fn results_are_deterministic_across_calls() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();

        for i in 0..20u32 {
            add_file(
                &mut ws,
                &mut fs,
                &format!("file_{i:02}.rs"),
                format!("line one\ntarget here {i}\nline three\n").as_bytes(),
            );
        }

        let searcher = TextSearch::new(&ws, &fs);
        let first = searcher.search("target", None).unwrap();
        let second = searcher.search("target", None).unwrap();

        assert_eq!(first, second, "search must be deterministic");
    }

    // ── TDD step 5/6: skip unreadable + binary safety ────────────────────────

    /// AC3 — file deleted between snapshot and read is skipped, search completes.
    #[test]
    fn ac3_unreadable_file_skipped_search_completes() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();

        // File A exists and has a match.
        let id_a = add_file(&mut ws, &mut fs, "a.rs", b"target line\n");

        // File B is inserted into the workspace but not the fs (simulates a file
        // that disappeared after the workspace snapshot).
        let id_b = ws
            .insert(path("missing.rs"), FileMetadata::default())
            .unwrap();
        // Confirm id_b is distinct.
        assert_ne!(id_a, id_b);

        let results = TextSearch::new(&ws, &fs).search("target", None).unwrap();

        // Only the readable file contributes matches.
        assert_eq!(results.len(), 1, "missing file must be skipped");
        assert_eq!(results[0].path, path("a.rs"));
    }

    #[test]
    fn search_rejects_invalid_utf8_without_collecting_candidate_lines() {
        let mut cases = vec![
            ("before first candidate", b"\xffneedle".to_vec(), "needle"),
            // An invalid byte cannot be part of a candidate equal to a UTF-8 `str`;
            // placing it between valid occurrences exercises the "within" boundary.
            (
                "between valid occurrences",
                b"needle\xffneedle".to_vec(),
                "needle",
            ),
            ("after last candidate", b"needle\n\xff".to_vec(), "needle"),
        ];
        let mut frequent_candidates = b"x\n".repeat(500_000);
        frequent_candidates.push(0xff);
        cases.push(("after 500,000 candidate lines", frequent_candidates, "x"));

        for (case, content, pattern) in cases {
            let mut ws = ProjectWorkspace::new();
            let mut fs = InMemoryFs::new();
            add_file(&mut ws, &mut fs, "invalid.bin", &content);
            let validation_calls = AtomicUsize::new(0);
            let candidate_demands = AtomicUsize::new(0);

            let results = TextSearch::new(&ws, &fs)
                .search_with_observers(
                    pattern,
                    None,
                    |bytes| {
                        validation_calls.fetch_add(1, Ordering::Relaxed);
                        validate_utf8(bytes)
                    },
                    || {
                        candidate_demands.fetch_add(1, Ordering::Relaxed);
                    },
                )
                .unwrap();

            assert!(results.is_empty(), "{case}");
            assert_eq!(
                validation_calls.load(Ordering::Relaxed),
                1,
                "{case} must validate the whole file exactly once"
            );
            assert_eq!(
                candidate_demands.load(Ordering::Relaxed),
                0,
                "{case} must not request a candidate before validation succeeds"
            );
        }
    }

    // ── TDD step 7/8: cancellation / result cap ───────────────────────────────

    #[test]
    fn search_text_capped_stops_enumerating_when_limit_is_reached() {
        struct CountingCandidates<'a> {
            candidates: std::vec::IntoIter<(usize, &'a [u8])>,
            demands: &'a AtomicUsize,
        }

        impl<'a> Iterator for CountingCandidates<'a> {
            type Item = (usize, &'a [u8]);

            fn next(&mut self) -> Option<Self::Item> {
                self.demands.fetch_add(1, Ordering::Relaxed);
                self.candidates.next()
            }
        }

        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let file_id = add_file(
            &mut ws,
            &mut fs,
            "only.rs",
            b"needle first\nneedle second\n",
        );
        let demands = AtomicUsize::new(0);
        let counter = AtomicUsize::new(0);
        let candidates = CountingCandidates {
            candidates: vec![(0, &b"needle first"[..]), (1, &b"needle second"[..])].into_iter(),
            demands: &demands,
        };

        let results = collect_candidates(candidates, &path("only.rs"), file_id, &counter, 1);

        assert_eq!(
            results,
            vec![Match {
                path: path("only.rs"),
                line_number: 1,
                line_content: "needle first".to_owned(),
                file_id,
            }]
        );
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        assert_eq!(demands.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn capped_search_respects_global_limit_across_parallel_files() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let id_a = add_file(&mut ws, &mut fs, "a.rs", b"needle alpha\nneedle again\n");
        let id_b = add_file(&mut ws, &mut fs, "b.rs", b"needle beta\nneedle again\n");
        let entered = AtomicUsize::new(0);
        let release = Barrier::new(2);
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(2)
            .build()
            .unwrap();

        let results = pool
            .install(|| {
                TextSearch::new(&ws, &fs).search_with_observers(
                    "needle",
                    Some(1),
                    validate_utf8,
                    || {
                        if entered.fetch_add(1, Ordering::Relaxed) < 2 {
                            release.wait();
                        }
                    },
                )
            })
            .unwrap();

        assert!(entered.load(Ordering::Relaxed) >= 2);
        assert_eq!(results.len(), 1);
        let published = &results[0];
        assert!(
            published
                == &Match {
                    path: path("a.rs"),
                    line_number: 1,
                    line_content: "needle alpha".to_owned(),
                    file_id: id_a,
                }
                || published
                    == &Match {
                        path: path("b.rs"),
                        line_number: 1,
                        line_content: "needle beta".to_owned(),
                        file_id: id_b,
                    }
        );
    }

    #[test]
    fn search_text_capped_returns_all_matches_in_order_when_limit_exceeds_total() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let id_b = add_file(&mut ws, &mut fs, "b.rs", b"needle beta\n");
        let id_a = add_file(&mut ws, &mut fs, "a.rs", b"skip\nneedle alpha\n");

        let results = TextSearch::new(&ws, &fs).search("needle", Some(3)).unwrap();

        assert_eq!(
            results,
            vec![
                Match {
                    path: path("a.rs"),
                    line_number: 2,
                    line_content: "needle alpha".to_owned(),
                    file_id: id_a,
                },
                Match {
                    path: path("b.rs"),
                    line_number: 1,
                    line_content: "needle beta".to_owned(),
                    file_id: id_b,
                },
            ]
        );
    }

    /// Cap of 0 returns empty results.
    #[test]
    fn cap_of_zero_returns_empty() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        add_file(&mut ws, &mut fs, "a.rs", b"target\ntarget\n");

        let results = TextSearch::new(&ws, &fs).search("target", Some(0)).unwrap();
        assert!(results.is_empty(), "cap=0 must return empty results");
    }

    /// Empty workspace returns empty results without error.
    #[test]
    fn empty_workspace_returns_empty() {
        let ws = ProjectWorkspace::new();
        let fs = InMemoryFs::new();
        let results = TextSearch::new(&ws, &fs).search("anything", None).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn search_preserves_empty_pattern_results() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let id_a = add_file(&mut ws, &mut fs, "a.rs", b"first\nsecond\n");
        let id_z = add_file(&mut ws, &mut fs, "z.rs", b"last");

        let results = TextSearch::new(&ws, &fs).search("", None).unwrap();

        assert_eq!(
            results,
            vec![
                Match {
                    path: path("a.rs"),
                    line_number: 1,
                    line_content: "first".to_owned(),
                    file_id: id_a,
                },
                Match {
                    path: path("a.rs"),
                    line_number: 2,
                    line_content: "second".to_owned(),
                    file_id: id_a,
                },
                Match {
                    path: path("z.rs"),
                    line_number: 1,
                    line_content: "last".to_owned(),
                    file_id: id_z,
                },
            ]
        );
    }

    #[test]
    fn search_preserves_crlf_line_contents_and_order() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        let id_a = add_file(
            &mut ws,
            &mut fs,
            "a.rs",
            b"needle first\r\nignored\r\nneedle final",
        );
        let id_z = add_file(&mut ws, &mut fs, "z.rs", b"needle only\r\n");

        let results = TextSearch::new(&ws, &fs).search("needle", None).unwrap();

        assert_eq!(
            results,
            vec![
                Match {
                    path: path("a.rs"),
                    line_number: 1,
                    line_content: "needle first".to_owned(),
                    file_id: id_a,
                },
                Match {
                    path: path("a.rs"),
                    line_number: 3,
                    line_content: "needle final".to_owned(),
                    file_id: id_a,
                },
                Match {
                    path: path("z.rs"),
                    line_number: 1,
                    line_content: "needle only".to_owned(),
                    file_id: id_z,
                },
            ]
        );
    }

    /// First line is reported with line_number = 1 (1-based spec U2).
    #[test]
    fn first_line_has_line_number_one() {
        let mut ws = ProjectWorkspace::new();
        let mut fs = InMemoryFs::new();
        add_file(&mut ws, &mut fs, "a.rs", b"target\n");

        let results = TextSearch::new(&ws, &fs).search("target", None).unwrap();
        assert_eq!(results[0].line_number, 1);
    }
}
