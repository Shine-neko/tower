//! Inbound port traits — the use-case API that external drivers (CLI, MCP,
//! language-server) call into the domain.
//!
//! # Status: declaration only (spec 02 scope)
//!
//! The trait signatures and minimal supporting value types are defined here so
//! adapters can be written against a stable API. Method bodies live in:
//! - `SearchUseCase`: spec 03b (find_file) and spec 07 (search_text).
//! - `FileMutationUseCase`: specs 08 / 09.
//!
//! The placeholder types ([`Match`], [`TxReport`]) are deliberately minimal.
//! They will gain fields in the specs cited above.

use std::num::NonZeroUsize;

use extension_protocol::messages::{
    SafeDeleteDeclarationOutcome, SafeDeleteMutationRequest, SafeDeleteMutationResult,
    SafeDeleteReport, SafeDeleteRequest, SafeDeleteSemanticOutcome,
};
use serde::{Deserialize, Serialize};

use crate::domain::index::{FileQuery, RankedFiles};
use crate::domain::refactor::{
    PathRenameError, PathRenamePlan, PathRenameRequest, PathRenameResult, SafeDeleteSnapshot,
};
use crate::domain::search::{ScopedFileSearchResult, ScopedTextSearchResult, SearchScope};
use crate::domain::{DomainError, FileId, RelativePath};
use crate::ports::PathExclusionPort;

// ── Supporting value types ───────────────────────────────────────────────────

/// A single text-search hit returned by [`SearchUseCase::search_text`].
///
/// Fleshed out in spec 07 with all four fields required by EV1/U2.
///
/// # Ordering
///
/// Implements `Ord` so that a `Vec<Match>` can be sorted deterministically by
/// `(path, line_number)` regardless of Rayon scheduling order (spec 07 AC1).
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Match {
    /// The path of the file that contains the match.
    ///
    /// Listed first so the derived `Ord` sorts by path before `line_number`.
    pub path: RelativePath,

    /// 1-based line number of the matching line (spec U2).
    pub line_number: u32,

    /// Full content of the matching line, trimmed of the trailing newline.
    pub line_content: String,

    /// Stable identity of the file (spec U2).
    ///
    /// Listed last in the struct so it does not participate in the primary sort
    /// key — path + line_number already uniquely identify a hit.
    pub file_id: FileId,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DirectoryEntryKind {
    File,
    Dir,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
pub struct DirectoryEntry {
    pub path: RelativePath,
    pub name: String,
    pub kind: DirectoryEntryKind,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ListDirRequest {
    pub path: RelativePath,
    pub recursive: bool,
    pub max_depth: Option<NonZeroUsize>,
}

#[derive(Clone, PartialEq, Eq, Debug, Default, Serialize, Deserialize)]
pub struct ListDirResult {
    pub entries: Vec<DirectoryEntry>,
}

/// A per-file error recorded by a [`global_replace`] transaction.
///
/// Partial-failure semantics (UN1/AC2): if a single file cannot be rewritten
/// (e.g. read-only on disk, FS port rejects the write), the operation is
/// recorded here and the transaction continues with the remaining files.
/// Errors are sorted by `path` for deterministic output.
///
/// [`global_replace`]: FileMutationUseCase::global_replace
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct FileReplaceError {
    /// Workspace-relative path of the file that could not be rewritten.
    pub path: RelativePath,
    /// Human-readable reason (from the underlying port error).
    pub reason: String,
}

/// Summary of a `global_replace` transaction (spec 09).
///
/// Returned by [`FileMutationUseCase::global_replace`] after attempting to
/// rewrite every file that contains the search target.
///
/// # Determinism
///
/// `errors` is sorted by `path` so callers get stable output regardless of
/// Rayon scheduling order.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct TxReport {
    /// Number of files that were successfully rewritten.
    pub files_changed: usize,
    /// Total number of individual string replacements performed across all
    /// successfully rewritten files.
    pub replacements: usize,
    /// Files that could not be rewritten. Empty on full success.
    ///
    /// A non-empty `errors` vec does **not** mean the transaction failed: the
    /// successfully rewritten files are committed regardless (UN1/AC2).
    pub errors: Vec<FileReplaceError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextEdit {
    pub start_byte: usize,
    pub end_byte: usize,
    pub replacement: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyEditsRequest {
    pub path: RelativePath,
    pub expected_version: String,
    pub edits: Vec<TextEdit>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedEdit {
    pub edit: TextEdit,
    pub reason: SkippedEditReason,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SkippedEditReason {
    Conflict,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyEditsPreview {
    pub path: RelativePath,
    pub edits: Vec<TextEdit>,
    pub skipped: Vec<SkippedEdit>,
    pub preview_content: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyEditsFileResult {
    pub path: RelativePath,
    pub applied: Vec<TextEdit>,
    pub skipped: Vec<SkippedEdit>,
    pub new_version: Option<String>,
    pub preview: Option<ApplyEditsPreview>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceApplyEditsRequest {
    pub edits: Vec<WorkspaceEditSpan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dry_run: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceEditSpan {
    pub path: RelativePath,
    pub start_byte: usize,
    pub end_byte: usize,
    pub replacement: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_hash: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceApplyEditsResult {
    pub files_changed: usize,
    pub per_file: Vec<PerFileEditResult>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PerFileEditResult {
    pub path: RelativePath,
    pub applied: bool,
    pub edits_applied: usize,
    pub edits_skipped: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<WorkspaceApplyEditsError>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceApplyEditsError {
    pub code: WorkspaceApplyEditsErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<RelativePath>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceApplyEditsErrorCode {
    CapabilityDenied,
    InvalidPath,
    #[serde(rename = "empty_edit_list")]
    EmptyEdits,
    #[serde(rename = "overlapping_edits")]
    OverlappingSpans,
    InvalidRange,
    #[serde(rename = "cas_conflict")]
    Conflict,
    #[serde(rename = "unsupported_operation")]
    Unsupported,
    #[serde(rename = "backend_error")]
    Internal,
}

// ── Inbound port traits ──────────────────────────────────────────────────────

/// Read-only search over the workspace.
///
/// # Object safety
///
/// Object-safe by design: all methods take `&self` and return owned values.
pub trait SearchUseCase {
    /// [`SearchUseCase::find_file_ranked`] over the workspace, the configured
    /// dependency roots, or both, ranked together and cut to `limit`.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] if the workspace state is inconsistent.
    fn find_file_scoped(
        &self,
        query: &FileQuery,
        scope: SearchScope,
        limit: Option<NonZeroUsize>,
    ) -> Result<ScopedFileSearchResult, DomainError>;

    /// Find files matching `query`, best first (see [`FileQuery`] for the
    /// ranking). A query with glob characters that does not compile is
    /// searched as literal text.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] if the workspace state is inconsistent.
    fn find_file(&self, query: &str) -> Result<Vec<RelativePath>, DomainError>;

    /// Find files matching a parsed `query`, best first, each with its
    /// [`crate::domain::index::FileMatchKind`]. `limit` cuts the list;
    /// [`RankedFiles::total`] still counts every hit.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] if the workspace state is inconsistent.
    fn find_file_ranked(
        &self,
        query: &FileQuery,
        limit: Option<NonZeroUsize>,
    ) -> Result<RankedFiles, DomainError>;

    /// Return all text matches of `pattern` across indexed file content.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] on workspace inconsistency.
    fn search_text(&self, pattern: &str) -> Result<Vec<Match>, DomainError>;

    fn search_text_scoped(
        &self,
        pattern: &str,
        scope: SearchScope,
    ) -> Result<ScopedTextSearchResult, DomainError>;

    fn list_dir(&self, request: ListDirRequest) -> Result<ListDirResult, DomainError>;

    /// Return up to `cap` text matches of `pattern` across indexed file content.
    ///
    /// When the cap is reached the search stops early and returns partial results
    /// promptly (spec 07 OP1). The default implementation calls [`Self::search_text`]
    /// and truncates after the fact — implementors should override this method to
    /// stop work at the source.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] on workspace inconsistency.
    fn search_text_capped(&self, pattern: &str, cap: usize) -> Result<Vec<Match>, DomainError> {
        let mut results = self.search_text(pattern)?;
        results.truncate(cap);
        Ok(results)
    }
}

pub trait SafeDeleteUseCase {
    fn safe_delete(
        &mut self,
        request: SafeDeleteRequest,
        declaration: SafeDeleteDeclarationOutcome,
        semantic: SafeDeleteSemanticOutcome,
        snapshots: Vec<SafeDeleteSnapshot>,
    ) -> Result<SafeDeleteReport, DomainError>;
}

/// Mutation operations over the workspace.
///
/// # Object safety
///
/// Object-safe: mutation methods take `&mut self` and return owned values.
pub trait FileMutationUseCase {
    fn plan_path_rename(
        &self,
        request: PathRenameRequest,
        exclusions: &dyn PathExclusionPort,
    ) -> Result<PathRenamePlan, PathRenameError>;

    fn complete_path_rename_plan(
        &self,
        plan: PathRenamePlan,
        semantic: Result<Vec<WorkspaceEditSpan>, PathRenameError>,
    ) -> Result<PathRenamePlan, PathRenameError>;

    fn apply_path_rename(
        &mut self,
        plan: PathRenamePlan,
        exclusions: &dyn PathExclusionPort,
    ) -> Result<PathRenameResult, PathRenameError>;

    /// Create or overwrite the file at `path` with `content` (upsert semantics).
    ///
    /// If the path already exists the file is overwritten atomically; the
    /// existing `FileId` is preserved and metadata is updated in-place.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] only on I/O failure (e.g. the FS port rejects
    /// the write or rename). A pre-existing path is never an error condition.
    fn create_file(&mut self, path: RelativePath, content: Vec<u8>) -> Result<(), DomainError>;

    /// Create a directory entry at `path` recursively.
    ///
    /// Directories are not tracked in the VFS; this is a pure FS operation.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] if the FS port rejects the mkdir.
    fn create_directory(&mut self, path: RelativePath) -> Result<(), DomainError>;

    /// Delete the file at `path`.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError::NotFound`] if the path does not exist.
    fn delete_file(&mut self, path: &RelativePath) -> Result<(), DomainError>;

    /// Replace every occurrence of `target` with `replacement` across all
    /// indexed files, in a single logical transaction.
    ///
    /// Each file is rewritten atomically (shadow-file pattern — spec 08).
    /// If one file fails to rewrite, it is recorded in [`TxReport::errors`]
    /// and the remaining files are still committed (partial-failure semantics,
    /// UN1/AC2).
    ///
    /// The operation is parallelised with Rayon work-stealing (U2).
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] only on a catastrophic failure that prevents
    /// the transaction from starting (e.g. workspace inconsistency). Per-file
    /// failures are reported in [`TxReport::errors`], not as an `Err`.
    fn global_replace(&mut self, target: &str, replacement: &str) -> Result<TxReport, DomainError>;

    /// Dry-run variant of [`global_replace`]: compute the would-change report
    /// without writing any file or mutating any state (OP1/AC4).
    ///
    /// Returns the same [`TxReport`] shape as `global_replace`, but all
    /// `files_changed` and `replacements` counts reflect what *would* happen;
    /// no files are written and no VFS/index/storage state is updated.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError`] only if the workspace cannot be read.
    fn global_replace_dry_run(
        &mut self,
        target: &str,
        replacement: &str,
    ) -> Result<TxReport, DomainError>;

    /// Create or overwrite the file at `path` with `content`, with an optional
    /// optimistic concurrency guard (spec 18).
    ///
    /// When `expected_version` is `Some(hex)`, the domain recomputes the current
    /// SHA-256 hash of the file **under the write-lock** before writing. If the
    /// hash does not match, no write occurs and
    /// [`DomainError::VersionConflict`] is returned.
    ///
    /// When `expected_version` is `None`, the write is unconditional (legacy
    /// behaviour — U2).
    ///
    /// If the target file does not exist while `expected_version` is `Some`, the
    /// guard fails with [`DomainError::VersionConflict`] whose `actual` is the
    /// empty string (an unambiguous "absent" sentinel) — never `NotFound` — so a
    /// caller treats a vanished file the same as any other drift: re-read, retry.
    ///
    /// # Errors
    ///
    /// Returns [`DomainError::VersionConflict`] on CAS mismatch (including an
    /// absent file under a `Some` guard).
    /// Returns [`DomainError::IoError`] on write failure.
    fn create_file_cas(
        &mut self,
        path: RelativePath,
        content: Vec<u8>,
        expected_version: Option<String>,
    ) -> Result<(), DomainError>;

    /// Replace the byte range `[start_byte, end_byte)` in the file at `path`
    /// with `replacement` (spec 17 — surgical range edit).
    ///
    /// # Wireframe
    ///
    /// ```text
    ///  edit_range(path, start_byte, end_byte, replacement):
    ///    bytes  ← FileSystemPort.read(path)           ← must exist (not create)
    ///    validate 0 ≤ start ≤ end ≤ len               ← DomainError::InvalidRange
    ///    validate start and end on UTF-8 char boundary ← DomainError::InvalidRange
    ///    spliced ← bytes[0..start] ++ replacement ++ bytes[end..]
    ///    atomic_write(fs, path, spliced)               ← shadow-file pattern
    ///         │
    ///         ├─ workspace.update (stable FileId)      ┐
    ///         ├─ index.remove + index.insert           ├─ VFS + index in sync
    ///         ├─ storage.put                           ┘
    ///         └─ extension_host.on_file_changed        ← broadcast after commit
    /// ```
    ///
    /// # Contract
    ///
    /// - **Existing files only**: `path` must already be tracked in the VFS.
    ///   Returns [`DomainError::NotFound`] when the path is absent (UN2).
    /// - **Range validation (UN1/AC3/AC4)**: both `start_byte` and `end_byte`
    ///   must satisfy `0 ≤ start ≤ end ≤ file_len`, and both must fall on a
    ///   UTF-8 character boundary of the current file content. Any violation
    ///   returns [`DomainError::InvalidRange`] and leaves the file **unchanged**.
    /// - **Byte-exact (U2)**: the spliced content is
    ///   `bytes[..start] ++ replacement.as_bytes() ++ bytes[end..]`. No
    ///   normalisation, no re-encoding, no formatting.
    /// - **Atomicity (AC2)**: the write goes through the spec-08 shadow-file
    ///   primitive (`atomic_write`) — a crash mid-write never corrupts the target.
    /// - **Empty replacement** deletes the span; an equal `start == end` inserts
    ///   without removing any content.
    ///
    /// # Return value
    ///
    /// Returns a [`TxReport`] with `files_changed: 1`, `replacements: 1`, and
    /// an empty `errors` vec on success.  A single-file edit either fully
    /// succeeds or returns an `Err` — partial failure is not possible here.
    ///
    /// # Errors
    ///
    /// | Condition                              | Error variant                  |
    /// |----------------------------------------|--------------------------------|
    /// | `path` not in VFS                      | [`DomainError::NotFound`]      |
    /// | `end > len` or `start > end`           | [`DomainError::InvalidRange`]  |
    /// | `start`/`end` not on char boundary     | [`DomainError::InvalidRange`]  |
    /// | FS read/write failure                  | [`DomainError::IoError`]       |
    fn edit_range(
        &mut self,
        path: &RelativePath,
        start_byte: usize,
        end_byte: usize,
        replacement: &str,
    ) -> Result<TxReport, DomainError>;

    /// Surgical range edit with an optional optimistic concurrency guard
    /// (spec 18).
    ///
    /// Identical to [`edit_range`] except that when `expected_version` is
    /// `Some(hex)`, the domain re-reads and hashes the file **under the
    /// write-lock** and rejects the mutation with
    /// [`DomainError::VersionConflict`] if the hash has changed since the
    /// caller's read (AC1–AC3, U3).
    ///
    /// When `expected_version` is `None`, behaviour is identical to `edit_range`
    /// (unconditional — U2).
    ///
    /// # Errors
    ///
    /// All errors of [`edit_range`] plus:
    ///
    /// | Condition                    | Error variant                          |
    /// |------------------------------|----------------------------------------|
    /// | CAS hash mismatch            | [`DomainError::VersionConflict`]       |
    ///
    /// [`edit_range`]: FileMutationUseCase::edit_range
    fn edit_range_cas(
        &mut self,
        path: &RelativePath,
        start_byte: usize,
        end_byte: usize,
        replacement: &str,
        expected_version: Option<String>,
    ) -> Result<TxReport, DomainError>;

    fn apply_edits_cas(
        &mut self,
        request: ApplyEditsRequest,
    ) -> Result<ApplyEditsFileResult, DomainError>;

    fn apply_edits_dry_run(
        &self,
        request: ApplyEditsRequest,
    ) -> Result<ApplyEditsFileResult, DomainError>;

    fn apply_batch_edits(
        &mut self,
        request: WorkspaceApplyEditsRequest,
    ) -> Result<WorkspaceApplyEditsResult, DomainError>;

    fn apply_safe_delete_edits(
        &mut self,
        request: SafeDeleteMutationRequest,
    ) -> Result<SafeDeleteMutationResult, DomainError>;

    /// Global find-and-replace with per-file optimistic concurrency guards
    /// (spec 18, AC6).
    ///
    /// Identical to [`global_replace`] except that when `expected_version` is
    /// `Some(hex)`, each file is checked under the write-lock before being
    /// written. Files whose hash has drifted are recorded as
    /// [`FileReplaceError`] entries in `TxReport::errors` while non-conflicting
    /// files still commit (partial semantics, AC6).
    ///
    /// When `expected_version` is `None`, behaviour is identical to
    /// `global_replace` (unconditional — U2).
    ///
    /// [`global_replace`]: FileMutationUseCase::global_replace
    fn global_replace_cas(
        &mut self,
        target: &str,
        replacement: &str,
        expected_versions: std::collections::HashMap<RelativePath, String>,
    ) -> Result<TxReport, DomainError>;
}
