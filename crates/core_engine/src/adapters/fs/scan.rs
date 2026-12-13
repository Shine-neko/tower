//! Initial workspace scan — spec 05b.
//!
//! # Wireframe
//!
//! ```text
//!  scan(root, storage, workspace, index):
//!    ┌─ is_scan_complete? ──► return ScanReport { already_indexed: true }
//!    │
//!    └─ walk(root) respecting ignore rules (ignore crate)
//!         for each eligible file:
//!           metadata via std::fs::metadata  → FileMetadata
//!           workspace.insert(path, meta)    → FileId   (new path)
//!             OR get_by_path(path)          → FileId   (rescan: path already known)
//!           tokenize(path)                  → Vec<Token>
//!           batch.push((VirtualFile, tokens))
//!         flush batch → storage.put_batch (atomic) + index.insert
//!       storage.mark_scan_complete()
//!       return ScanReport { indexed, skipped_permission, skipped_ignore }
//! ```
//!
//! # Walker decision
//!
//! The [`ignore`] crate (ripgrep's) is used because it handles ignore-pattern
//! matching (same syntax as `.gitignore`, including `!` negation and cascading
//! per-directory files), hidden files (dot-prefix), and symlink-loop detection
//! in a single well-tested crate. The alternative (walkdir + a hand-rolled
//! ignore parser) would re-implement everything the crate already does
//! correctly.
//!
//! # Ignore rules — authoritative and independent of git
//!
//! tower's walker is the source of truth for what gets indexed and is
//! **deliberately independent of git**: `.gitignore`, `.git/info/exclude` and
//! the global gitignore are **not** consulted. The sole ignore source is a
//! dedicated [`.towerignore`](TOWERIGNORE_FILE_NAME) file (same syntax as
//! `.gitignore`, with `!` negation and cascading per-directory files).
//!
//! - `.git/` is always skipped (structural, implicit in `WalkBuilder`).
//! - Hidden files (names starting with `.`) are skipped via `hidden(true)`.
//! - `.towerignore` patterns are honored via `add_custom_ignore_filename`.
//! - `.gitignore` / git excludes are explicitly disabled.
//!
//! # Restart / no-rescan
//!
//! The restart guard checks `StoragePort::is_scan_complete()` rather than the
//! workspace file count.  This is the key correctness fix for the
//! partial-scan-then-crash bug: if the process crashes mid-scan, partial data
//! is persisted but the marker is never written, so on restart the guard sees
//! `false` and performs a full rescan.  Re-inserting already-persisted files
//! is idempotent (`put_batch` overwrites), so the rescan cannot corrupt or
//! duplicate state.
//!
//! # Batching (OP1)
//!
//! Files are accumulated into a batch of up to [`BATCH_SIZE`] entries.  Each
//! batch is flushed by calling `StoragePort::put_batch`, which persists all N
//! files in a single atomic sled transaction.  This reduces write amplification
//! compared to N individual `put` transactions while still bounding heap usage
//! to `batch_size` entries at a time.
//!
//! # Scan-completion marker
//!
//! `StoragePort::mark_scan_complete()` is called once, after the final batch
//! flush.  On persistent backends (sled) the flag is written to the `meta`
//! tree and flushed synchronously so it survives a process restart.
//!
//! # Permission errors (UN1/AC3)
//!
//! `std::fs::metadata` failures for individual files (e.g. EACCES) are
//! recorded in `ScanReport::skipped_permission` and the scan continues.
//! The walk never aborts.
//!
//! # Symlink loops (UN2/AC4)
//!
//! The `ignore` walker follows links with `follow_links(false)` (default),
//! so symlinks are never dereferenced and cycles are impossible.
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use super::WorkspacePathExclusion;
use crate::domain::index::InvertedIndex;
use crate::domain::mutation::is_tmp_artifact;
use crate::domain::token::tokenize;
use crate::domain::virtual_file::{ContentHash, FileMetadata, RelativePath, Timestamp};
use crate::domain::workspace::{ProjectWorkspace, WorkspaceSnapshot};
use crate::ports::{PortError, ReconciliationDelta, StoragePort};

/// Number of files accumulated per flush cycle (OP1 batching).
///
/// Decision: 256 entries. At typical path lengths this keeps each batch
/// under ~100 KiB of heap while still amortising the per-file overhead of
/// individual `put` calls on the sled transaction path. Adjusted via the
/// batch argument when the caller has different needs (tests use 1 or small
/// values to verify flushing behaviour).
pub const BATCH_SIZE: usize = 256;

/// Summary of a completed scan.
///
/// Returned by [`scan`] so callers can report progress without a logging
/// dependency (YAGNI — logging framework not yet in the project).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScanReport {
    /// Number of files successfully indexed.
    pub indexed: usize,
    /// Files skipped due to permission errors (EACCES, etc.).
    pub skipped_permission: Vec<PathBuf>,
    /// Files skipped because their path contains non-UTF-8 bytes.
    ///
    /// On Linux, file names may contain arbitrary byte sequences.
    /// [`RelativePath`] requires valid UTF-8 strings, so non-UTF-8 paths
    /// are explicitly skipped rather than silently mangled by
    /// `to_string_lossy`, which would replace invalid bytes with U+FFFD
    /// and could cause two distinct OS paths to collide.
    pub skipped_encoding: usize,
    /// `true` when the workspace was already populated and no walk was performed.
    pub already_indexed: bool,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReconciliationReport {
    pub added: usize,
    pub removed: usize,
    pub unchanged: usize,
}

#[derive(Debug)]
pub enum ScanError {
    MarkerRead {
        source: PortError,
    },
    Enumeration {
        path: PathBuf,
        source: ignore::Error,
    },
    Metadata {
        path: PathBuf,
        source: std::io::Error,
    },
    ContentRead {
        path: PathBuf,
        source: std::io::Error,
    },
    Persistence {
        operation: &'static str,
        source: PortError,
    },
}

impl fmt::Display for ScanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MarkerRead { source } => {
                write!(formatter, "failed to read scan marker: {source}")
            }
            Self::Enumeration { path, source } => {
                write!(
                    formatter,
                    "failed to enumerate {}: {source}",
                    path.display()
                )
            }
            Self::Metadata { path, source } => {
                write!(
                    formatter,
                    "failed to read metadata for {}: {source}",
                    path.display()
                )
            }
            Self::ContentRead { path, source } => {
                write!(
                    formatter,
                    "failed to read content for {}: {source}",
                    path.display()
                )
            }
            Self::Persistence { operation, source } => {
                write!(formatter, "{operation} failed: {source}")
            }
        }
    }
}

impl std::error::Error for ScanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::MarkerRead { source } | Self::Persistence { source, .. } => Some(source),
            Self::Enumeration { source, .. } => Some(source),
            Self::Metadata { source, .. } | Self::ContentRead { source, .. } => Some(source),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReconciliationMetrics {
    pub(crate) content_reads: usize,
    pub(crate) content_hashes: usize,
    pub(crate) file_record_rewrites: usize,
}

#[cfg(all(not(test), feature = "testing"))]
static RECONCILIATION_METRICS: std::sync::Mutex<
    Option<std::sync::Arc<std::sync::Mutex<ReconciliationMetrics>>>,
> = std::sync::Mutex::new(None);

#[cfg(all(not(test), feature = "testing"))]
static RECONCILIATION_METRICS_COLLECTOR: std::sync::Mutex<()> = std::sync::Mutex::new(());

// Unit tests reconcile independent workspaces in parallel. Only their own
// synchronous operations belong in each collection; startup instrumentation in
// feature-enabled binaries still aggregates the watcher worker's operations.
#[cfg(test)]
std::thread_local! {
    static TEST_RECONCILIATION_METRICS: std::cell::Cell<Option<ReconciliationMetrics>> = const {
        std::cell::Cell::new(None)
    };
}

fn record_reconciliation_metric(update: impl FnOnce(&mut ReconciliationMetrics)) {
    #[cfg(test)]
    TEST_RECONCILIATION_METRICS.with(|collector| {
        if let Some(mut metrics) = collector.get() {
            update(&mut metrics);
            collector.set(Some(metrics));
        }
    });
    #[cfg(all(not(test), feature = "testing"))]
    if let Some(metrics) = RECONCILIATION_METRICS
        .lock()
        .expect("reconciliation metrics registry lock poisoned")
        .clone()
        && let Ok(mut metrics) = metrics.lock()
    {
        update(&mut metrics);
    }
    #[cfg(not(any(test, feature = "testing")))]
    let _ = update;
}

#[cfg(test)]
pub(crate) fn collect_reconciliation_metrics<T>(
    operation: impl FnOnce() -> T,
) -> (T, ReconciliationMetrics) {
    struct RestoreCollector(Option<ReconciliationMetrics>);
    impl Drop for RestoreCollector {
        fn drop(&mut self) {
            TEST_RECONCILIATION_METRICS.set(self.0);
        }
    }

    let _restore = RestoreCollector(
        TEST_RECONCILIATION_METRICS.replace(Some(ReconciliationMetrics::default())),
    );
    let result = operation();
    let collected = TEST_RECONCILIATION_METRICS
        .get()
        .expect("active metrics collector");
    (result, collected)
}

#[cfg(all(not(test), feature = "testing"))]
#[allow(dead_code)]
pub(crate) fn collect_reconciliation_metrics<T>(
    operation: impl FnOnce() -> T,
) -> (T, ReconciliationMetrics) {
    let _collector = RECONCILIATION_METRICS_COLLECTOR
        .lock()
        .expect("reconciliation metrics collector lock poisoned");
    let metrics = std::sync::Arc::new(std::sync::Mutex::new(ReconciliationMetrics::default()));
    *RECONCILIATION_METRICS
        .lock()
        .expect("reconciliation metrics registry lock poisoned") = Some(metrics.clone());
    let result = operation();
    *RECONCILIATION_METRICS
        .lock()
        .expect("reconciliation metrics registry lock poisoned") = None;
    let collected = *metrics
        .lock()
        .expect("reconciliation metrics value lock poisoned");
    (result, collected)
}

#[cfg(any(test, feature = "testing"))]
#[allow(dead_code)]
pub(crate) fn record_reconciliation_file_record_rewrites(count: usize) {
    record_reconciliation_metric(|metrics| metrics.file_record_rewrites += count);
}

pub(crate) trait ReconciliationOperations {
    fn checkpoint(&self) -> Result<(), ScanError> {
        Ok(())
    }
    fn enumerate(&mut self, root: &Path) -> Result<Vec<PathBuf>, ScanError>;
    fn metadata(&mut self, path: &Path) -> Result<std::fs::Metadata, std::io::Error>;
    fn read_content(&mut self, path: &Path) -> Result<Vec<u8>, std::io::Error>;
    fn hash_content(&mut self, content: &[u8]) -> ContentHash;
    fn hash_content_checked(&mut self, content: &[u8]) -> Result<ContentHash, ScanError> {
        self.checkpoint()?;
        Ok(self.hash_content(content))
    }
}

struct RealReconciliationOperations<'a> {
    cancelled: Option<&'a std::sync::atomic::AtomicBool>,
}
impl RealReconciliationOperations<'_> {
    fn check_io(&self) -> std::io::Result<()> {
        if self
            .cancelled
            .is_some_and(|cancelled| cancelled.load(std::sync::atomic::Ordering::Acquire))
        {
            Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "reconciliation cancelled",
            ))
        } else {
            Ok(())
        }
    }
}

impl ReconciliationOperations for RealReconciliationOperations<'_> {
    fn checkpoint(&self) -> Result<(), ScanError> {
        self.check_io().map_err(|_| ScanError::Persistence {
            operation: "cancelled",
            source: PortError::ReadFailed("reconciliation cancelled".into()),
        })
    }
    fn enumerate(&mut self, root: &Path) -> Result<Vec<PathBuf>, ScanError> {
        let mut paths = Vec::new();
        for entry in WorkspacePathExclusion::walker(root) {
            self.checkpoint()?;
            let entry = match entry {
                Ok(entry) => entry,
                // A directory removed mid-walk has nothing left to inventory.
                // The root itself is not: its absence must fail the walk.
                Err(source)
                    if vanished_during_walk(&source)
                        && ignore_error_path(&source).is_some_and(|path| path != root) =>
                {
                    continue;
                }
                Err(source) => {
                    return Err(ScanError::Enumeration {
                        path: ignore_error_path(&source).unwrap_or_else(|| root.to_path_buf()),
                        source,
                    });
                }
            };
            if matches!(entry.file_type(), Some(file_type) if file_type.is_file()) {
                paths.push(entry.into_path());
            }
        }
        Ok(paths)
    }

    fn metadata(&mut self, path: &Path) -> Result<std::fs::Metadata, std::io::Error> {
        self.check_io()?;
        std::fs::metadata(path)
    }

    fn read_content(&mut self, path: &Path) -> Result<Vec<u8>, std::io::Error> {
        use std::io::Read;
        self.check_io()?;
        let mut file = std::fs::File::open(path)?;
        let mut content = Vec::new();
        let mut chunk = [0u8; 64 * 1024];
        loop {
            self.check_io()?;
            let count = file.read(&mut chunk)?;
            if count == 0 {
                return Ok(content);
            }
            content.extend_from_slice(&chunk[..count]);
        }
    }

    fn hash_content(&mut self, content: &[u8]) -> ContentHash {
        content_hash_of(content)
    }
    fn hash_content_checked(&mut self, content: &[u8]) -> Result<ContentHash, ScanError> {
        let mut digest = Sha256::new();
        for chunk in content.chunks(64 * 1024) {
            self.checkpoint()?;
            digest.update(chunk);
        }
        Ok(ContentHash::new(digest.finalize().into()))
    }
}

pub fn reconcile_workspace(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
) -> Result<ReconciliationReport, ScanError> {
    reconcile_workspace_before_commit(root, storage, workspace, index, || Ok(()))
}

pub(crate) fn reconcile_workspace_before_commit(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
    before_commit: impl FnOnce() -> Result<(), ScanError>,
) -> Result<ReconciliationReport, ScanError> {
    let _marker = storage
        .is_scan_complete()
        .map_err(|source| ScanError::MarkerRead { source })?;
    reconcile_workspace_with_before_commit(
        root,
        storage,
        workspace,
        index,
        &mut RealReconciliationOperations { cancelled: None },
        before_commit,
    )
}

/// Cancellable adapter entry point; cancellation never commits a partial inventory.
pub(crate) fn reconcile_workspace_cancellable(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
    cancelled: &std::sync::atomic::AtomicBool,
    before_commit: impl FnOnce() -> Result<(), ScanError>,
) -> Result<ReconciliationReport, ScanError> {
    let mut operations = RealReconciliationOperations {
        cancelled: Some(cancelled),
    };
    operations.checkpoint()?;
    storage
        .is_scan_complete()
        .map_err(|source| ScanError::MarkerRead { source })?;
    reconcile_workspace_with_before_commit(
        root,
        storage,
        workspace,
        index,
        &mut operations,
        before_commit,
    )
}

#[cfg(test)]
pub(crate) fn reconcile_workspace_with<O: ReconciliationOperations>(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
    operations: &mut O,
) -> Result<ReconciliationReport, ScanError> {
    reconcile_workspace_with_before_commit(root, storage, workspace, index, operations, || Ok(()))
}

fn reconcile_workspace_with_before_commit<O: ReconciliationOperations>(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
    operations: &mut O,
    before_commit: impl FnOnce() -> Result<(), ScanError>,
) -> Result<ReconciliationReport, ScanError> {
    operations.checkpoint()?;
    let inventory = collect_reconciliation_inventory(root, operations)?;
    let staged = stage_reconciliation(workspace.snapshot(), &inventory, operations)?;
    operations.checkpoint()?;
    let staged_index = build_reconciliation_index(&staged.workspace, operations)?;
    before_commit()?;
    operations.checkpoint()?;
    storage
        .apply_reconciliation_delta(&staged.delta)
        .map_err(|source| ScanError::Persistence {
            operation: "apply_reconciliation_delta",
            source,
        })?;

    let report = ReconciliationReport {
        added: staged.delta.additions.len(),
        removed: staged.delta.removals.len(),
        unchanged: staged.unchanged,
    };
    *workspace = staged.workspace;
    *index = staged_index;
    Ok(report)
}

type ReconciliationInventory = BTreeMap<RelativePath, (PathBuf, std::fs::Metadata)>;

fn collect_reconciliation_inventory<O: ReconciliationOperations>(
    root: &Path,
    operations: &mut O,
) -> Result<ReconciliationInventory, ScanError> {
    let mut inventory = BTreeMap::new();
    for absolute_path in operations.enumerate(root)? {
        operations.checkpoint()?;
        let Some(relative_path) = eligible_relative_path(root, &absolute_path) else {
            continue;
        };
        let metadata = match operations.metadata(&absolute_path) {
            Ok(metadata) => metadata,
            // Build tools delete temporary files between the walk and this
            // stat. A vanished path is absent from disk: leaving it out of the
            // inventory removes it from the index, which is the truth.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(source) => {
                return Err(ScanError::Metadata {
                    path: relative_path_buf(&relative_path),
                    source,
                });
            }
        };
        if !metadata.is_file() {
            continue;
        }
        inventory.insert(relative_path, (absolute_path, metadata));
    }
    // Skipping vanished paths must not turn a vanished workspace into an empty
    // inventory, which would drop every indexed file.
    operations
        .metadata(root)
        .map_err(|source| ScanError::Metadata {
            path: root.to_path_buf(),
            source,
        })?;
    Ok(inventory)
}

struct StagedReconciliation {
    workspace: ProjectWorkspace,
    delta: ReconciliationDelta,
    unchanged: usize,
}

fn stage_reconciliation<O: ReconciliationOperations>(
    current: WorkspaceSnapshot,
    inventory: &ReconciliationInventory,
    operations: &mut O,
) -> Result<StagedReconciliation, ScanError> {
    let current_paths: HashSet<_> = current.files.iter().map(|file| file.path.clone()).collect();
    let inventory_paths: HashSet<_> = inventory.keys().cloned().collect();
    let removed_files: Vec<_> = current
        .files
        .iter()
        .filter(|file| !inventory_paths.contains(&file.path))
        .cloned()
        .collect();
    let added_paths: Vec<_> = inventory
        .keys()
        .filter(|path| !current_paths.contains(*path))
        .cloned()
        .collect();

    let mut staged_workspace =
        ProjectWorkspace::from_snapshot(current).map_err(|source| ScanError::Persistence {
            operation: "stage_reconciliation",
            source: PortError::WriteFailed(source.to_string()),
        })?;
    for file in &removed_files {
        operations.checkpoint()?;
        staged_workspace
            .remove(file.id)
            .expect("reconciliation removals originate from a live workspace snapshot");
    }

    let mut additions = Vec::with_capacity(added_paths.len());
    for path in added_paths {
        operations.checkpoint()?;
        let (absolute_path, std_metadata) = inventory
            .get(&path)
            .expect("added paths originate from the completed inventory");
        record_reconciliation_metric(|metrics| metrics.content_reads += 1);
        let content = match operations.read_content(absolute_path) {
            Ok(content) => content,
            // As in the initial scan, leave an unreadable addition unindexed.
            // A later modify event or reconciliation can pick it up once readable.
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => continue,
            // Deleted since the inventory: nothing to add.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(source) => {
                return Err(ScanError::ContentRead {
                    path: relative_path_buf(&path),
                    source,
                });
            }
        };
        record_reconciliation_metric(|metrics| metrics.content_hashes += 1);
        let metadata = FileMetadata {
            size: content.len() as u64,
            modified: modified_from_std(std_metadata),
            content_hash: Some(operations.hash_content_checked(&content)?),
        };
        let id = staged_workspace
            .insert(path, metadata)
            .expect("inventory additions are unique and absent from the workspace");
        additions.push(
            staged_workspace
                .get(id)
                .expect("newly inserted reconciliation file must be live")
                .clone(),
        );
    }

    let delta = ReconciliationDelta {
        additions,
        removals: removed_files.iter().map(|file| file.id).collect(),
    };
    Ok(StagedReconciliation {
        workspace: staged_workspace,
        delta,
        unchanged: current_paths.len() - removed_files.len(),
    })
}

fn build_reconciliation_index(
    workspace: &ProjectWorkspace,
    operations: &impl ReconciliationOperations,
) -> Result<InvertedIndex, ScanError> {
    let mut staged_index = InvertedIndex::new();
    for file in &workspace.snapshot().files {
        operations.checkpoint()?;
        staged_index.insert(file.id, &tokenize(file.path.as_str()));
    }
    Ok(staged_index)
}

/// Scan `root`, indexing every eligible file.
///
/// # Arguments
///
/// - `root`: the directory to walk.
/// - `storage`: outbound storage port (sled-backed in production).
/// - `workspace`: the domain aggregate. Must be either empty (first run) or
///   pre-populated from a previous session (restart path).
/// - `index`: in-memory inverted index updated in-place.
///
/// # Returns
///
/// A [`ScanReport`] describing what happened.
///
/// # Restart behaviour (AC5)
///
/// If `workspace` already contains any files the walk is skipped entirely
/// and `ScanReport::already_indexed` is `true`.
///
/// # Errors
///
/// Individual file metadata failures are recorded in `ScanReport::skipped_permission`.
/// Storage `put` failures abort the entire scan with the returned error so
/// callers can decide whether to retry or surface the failure.
///
/// # Example
///
/// ```rust,no_run
/// use std::path::Path;
/// use core_engine::adapters::fs::scan::scan;
/// use core_engine::adapters::storage::SledStorageAdapter;
/// use core_engine::domain::workspace::ProjectWorkspace;
/// use core_engine::domain::index::InvertedIndex;
///
/// let root = Path::new("/tmp/my-workspace");
/// let db_dir = Path::new("/tmp/my-workspace-db");
/// let (mut storage, mut workspace, mut index) = SledStorageAdapter::open(db_dir).unwrap();
/// let report = scan(root, &mut storage, &mut workspace, &mut index).unwrap();
/// println!("indexed {} files", report.indexed);
/// ```
pub fn scan(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
) -> Result<ScanReport, crate::ports::PortError> {
    scan_with_batch_size(root, storage, workspace, index, BATCH_SIZE)
}

/// Internal entry point that exposes `batch_size` for tests.
pub(crate) fn scan_with_batch_size(
    root: &Path,
    storage: &mut dyn StoragePort,
    workspace: &mut ProjectWorkspace,
    index: &mut InvertedIndex,
    batch_size: usize,
) -> Result<ScanReport, crate::ports::PortError> {
    // Restart guard: skip the walk only when a previous scan COMPLETED.
    //
    // Decision: use StoragePort::is_scan_complete() rather than the workspace
    // file count. The file-count check was the source of the
    // partial-scan-then-crash bug: a crash mid-scan persists partial data so
    // the file count is non-zero, but the index is incomplete. The scan-
    // complete marker is written atomically only after the final batch flush,
    // so it can never be set for a partial scan.
    //
    // Idempotency: re-inserting already-persisted files via put_batch is safe
    // because put_batch overwrites existing records.
    if storage.is_scan_complete()? {
        return Ok(ScanReport {
            already_indexed: true,
            ..Default::default()
        });
    }

    // NOTE: the absent-.towerignore warning is intentionally NOT emitted here.
    // The binary's `run()` warns unconditionally on every boot (the scan's
    // restart guard above would otherwise silence the warning on subsequent
    // boots). `collect_workspace_files` (the forced reindex path) keeps its own
    // warn since it is a separate, on-demand trigger.
    let mut report = ScanReport::default();

    // Accumulate (VirtualFile, tokens) pairs; flush every `batch_size` files.
    //
    // Decision: collect into a Vec<_> batch rather than writing one-by-one so
    // the hot-path is a tight loop over entries before hitting sled I/O.
    // Trade-off: up to `batch_size` entries in heap at once — acceptable.
    let mut batch: Vec<(crate::domain::VirtualFile, Vec<crate::domain::token::Token>)> =
        Vec::with_capacity(batch_size);

    let walker = WorkspacePathExclusion::walker(root);

    for entry in walker {
        let entry = match entry {
            Ok(e) => e,
            Err(ignore_err) => {
                // Extract all paths from the error.
                //
                // The ignore crate wraps I/O errors in several variants:
                // - `WithPath { path, .. }` carries a single actionable path.
                // - `Partial(vec)` wraps multiple sub-errors, some of which
                //   may themselves be `WithPath` variants.
                // - Other variants (Glob, InvalidDefinition, etc.) carry no
                //   path but still represent a non-fatal failure.
                //
                // Decision: extract paths recursively from Partial so callers
                // can observe all skipped paths. Non-path variants are still
                // counted implicitly — the scan continues regardless.
                collect_ignore_error_paths(&ignore_err, &mut report.skipped_permission);
                continue;
            }
        };

        // Only process regular files (not directories, symlinks, etc.).
        let file_type = match entry.file_type() {
            Some(ft) => ft,
            // stdin pseudo-entry — skip.
            None => continue,
        };
        if !file_type.is_file() {
            continue;
        }

        let abs_path = entry.path();

        // Build a workspace-relative path from the root-relative portion.
        // strip_prefix panics only if abs_path does not start with root,
        // which the walker guarantees.
        let rel_path_os = match abs_path.strip_prefix(root) {
            Ok(rel) => rel,
            Err(_) => {
                // Defensive: skip paths that cannot be made relative.
                report.skipped_permission.push(abs_path.to_path_buf());
                continue;
            }
        };

        // Decision: use `to_str()` (returns None for non-UTF-8 paths) rather
        // than `to_string_lossy()` (which replaces invalid bytes with U+FFFD).
        // `to_string_lossy()` would silently mangle non-UTF-8 names, possibly
        // producing collisions that land in `skipped_permission` under a
        // misleading label. An explicit skip with a dedicated counter is honest.
        let rel_str_raw = match rel_path_os.to_str() {
            Some(s) => s,
            None => {
                report.skipped_encoding += 1;
                continue;
            }
        };

        // Normalise path separators to forward-slash on all platforms.
        #[cfg(not(windows))]
        let rel_str: &str = rel_str_raw;
        #[cfg(windows)]
        let rel_str: String = rel_str_raw.replace('\\', "/");

        let rel_path = RelativePath::new(rel_str);

        // UN2/AC5: skip shadow-file temp artifacts — never index them as user files.
        if is_tmp_artifact(&rel_path) {
            continue;
        }

        // Obtain metadata (size, mtime, content hash). A read/permission error
        // here is not fatal — the file is skipped and recorded.
        let metadata = match file_metadata_with_content(abs_path) {
            Some(m) => m,
            None => {
                report.skipped_permission.push(abs_path.to_path_buf());
                continue;
            }
        };

        // Assign a FileId via the workspace aggregate.
        //
        // During a rescan (crash-recovery path), the workspace may already
        // contain this path because it was rebuilt from persisted storage on
        // open().  In that case workspace.insert returns DuplicatePath — we
        // must NOT skip: we reuse the existing FileId and still push the entry
        // into the batch so that put_batch re-persists it and index.insert
        // re-adds the tokens to the in-memory index.
        //
        // Decision: use get_by_path on DuplicatePath rather than treating it
        // as an error.  Any other DomainError (there are none today, but
        // defensive) is treated as a skip.
        let file_id = match workspace.insert(rel_path.clone(), metadata) {
            Ok(id) => id,
            Err(crate::domain::error::DomainError::DuplicatePath) => {
                // Path was already registered (rescan path).  Reuse the
                // existing FileId so the entry still flows through flush_batch
                // and gets added to the in-memory index.
                match workspace.get_by_path(&rel_path) {
                    Some(id) => id,
                    None => {
                        // Workspace invariant violated — treat as a skip.
                        report.skipped_permission.push(abs_path.to_path_buf());
                        continue;
                    }
                }
            }
            Err(_) => {
                // Unexpected domain error — treat as a skip.
                report.skipped_permission.push(abs_path.to_path_buf());
                continue;
            }
        };

        let virtual_file = workspace
            .get(file_id)
            .expect("file_id was just inserted or looked up — slot must be live")
            .clone();

        let tokens = tokenize(rel_path.as_str());

        batch.push((virtual_file, tokens));

        if batch.len() >= batch_size {
            flush_batch(&mut batch, storage, index)?;
        }
    }

    // Flush any remaining entries.
    if !batch.is_empty() {
        flush_batch(&mut batch, storage, index)?;
    }

    // Mark the scan as complete AFTER all data is persisted.
    //
    // Decision: write the marker here, not inside flush_batch, so it is set
    // exactly once — after the full walk — and never mid-scan.  On sled this
    // flushes synchronously, so a crash after this point sees the marker and
    // correctly skips the rescan on restart.  A crash before this point leaves
    // the marker absent; the restart guard then reruns the full walk (idempotent).
    storage.mark_scan_complete()?;

    report.indexed = workspace.snapshot().files.len();
    Ok(report)
}

/// Flush one batch: persist all files atomically via `StoragePort::put_batch`
/// and insert their tokens into the in-memory index. Clears `batch` on success.
///
/// Using `put_batch` instead of individual `put` calls reduces the number of
/// sled transactions from N to 1 per batch (OP1 true batching).
fn flush_batch(
    batch: &mut Vec<(crate::domain::VirtualFile, Vec<crate::domain::token::Token>)>,
    storage: &mut dyn StoragePort,
    index: &mut InvertedIndex,
) -> Result<(), crate::ports::PortError> {
    let files: Vec<crate::domain::VirtualFile> = batch.iter().map(|(f, _)| f.clone()).collect();
    storage.put_batch(&files)?;
    for (file, tokens) in batch.iter() {
        index.insert(file.id, tokens);
    }
    batch.clear();
    Ok(())
}

/// Recursively collect file paths from an [`ignore::Error`] into `out`.
///
/// The ignore crate uses several error variants:
/// - [`ignore::Error::WithPath`] carries a single path for the failing entry.
/// - [`ignore::Error::Partial`] wraps a `Vec` of sub-errors, each of which
///   may itself be a `WithPath` (or another `Partial`).
/// - All other variants (Glob, InvalidDefinition, etc.) carry no path; they
///   are silently skipped here but the scan still continues past them.
///
/// This ensures that permission errors nested inside `Partial` batches are
/// surfaced in `ScanReport::skipped_permission` rather than silently dropped.
fn collect_ignore_error_paths(err: &ignore::Error, out: &mut Vec<PathBuf>) {
    match err {
        ignore::Error::WithPath { path, .. } => {
            out.push(path.clone());
        }
        ignore::Error::Partial(errors) => {
            for sub in errors {
                collect_ignore_error_paths(sub, out);
            }
        }
        // Glob, InvalidDefinition, WithDepth, WithLineNumber, Loop, Io:
        // no actionable path — do not push anything.
        _ => {}
    }
}

/// File name of tower's dedicated, git-independent ignore file.
pub use super::path_exclusion::TOWERIGNORE_FILE_NAME;

/// Default `.towerignore` content written by `tower init`.
///
/// Authoritative and independent of `.gitignore`; same syntax, with `!` to
/// re-include. Secrets are excluded so they are never fed to the agent/LLM.
pub const DEFAULT_TOWERIGNORE: &str = "# tower index ignore — authoritative, independent of .gitignore.\n# Same syntax as .gitignore. Negate with ! to re-include a path.\n\n# Build artifacts\ntarget/\nnode_modules/\ndist/\nvendor/\n\n# Secrets (must never be fed to the agent/LLM)\n*.key\n*.pem\n.env\n.env.*\nsecrets/\n";

fn eligible_relative_path(root: &Path, absolute_path: &Path) -> Option<RelativePath> {
    let relative = absolute_path.strip_prefix(root).ok()?;
    let raw = relative.to_str()?;
    #[cfg(not(windows))]
    let normalized: &str = raw;
    #[cfg(windows)]
    let normalized: String = raw.replace('\\', "/");
    let path = RelativePath::new(normalized);
    (!is_tmp_artifact(&path)).then_some(path)
}

fn relative_path_buf(path: &RelativePath) -> PathBuf {
    PathBuf::from(path.as_str())
}

/// Whether a walk error only reports an entry deleted after its parent was read.
fn vanished_during_walk(error: &ignore::Error) -> bool {
    error
        .io_error()
        .is_some_and(|source| source.kind() == std::io::ErrorKind::NotFound)
}

fn ignore_error_path(error: &ignore::Error) -> Option<PathBuf> {
    match error {
        ignore::Error::WithPath { path, .. } => Some(path.clone()),
        ignore::Error::Partial(errors) => errors.iter().find_map(ignore_error_path),
        _ => None,
    }
}

/// Emit a warning if `<root>/.towerignore` does not exist.
///
/// Indexing proceeds normally when the file is absent (everything except `.git/`
/// and hidden files is indexed). Called from the binary's `run()` on every boot
/// (so the warning is not silenced by the scan restart guard) and from
/// [`collect_workspace_files`] (the on-demand forced-reindex path). It is NOT
/// called from [`scan`] or `workspace_walker` to avoid double-warning on a fresh
/// boot.
///
/// Convention: `eprintln!` is the project's warning channel in this crate (no
/// `tracing` dependency).
pub fn warn_if_towerignore_absent(root: &Path) {
    if !root.join(TOWERIGNORE_FILE_NAME).exists() {
        eprintln!(
            "tower: warning — no {TOWERIGNORE_FILE_NAME} found at {}; \
             indexing all non-hidden files. Run `tower init` to scaffold one.",
            root.display()
        );
    }
}

/// Scaffold a default [`.towerignore`](DEFAULT_TOWERIGNORE) at `root`.
///
/// Refuses to overwrite an existing file: returns `Err` if `<root>/.towerignore`
/// already exists, leaving it untouched. Backs `tower init`.
pub fn init_towerignore(root: &Path) -> std::io::Result<PathBuf> {
    let path = root.join(TOWERIGNORE_FILE_NAME);
    if path.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!("{} already exists; refusing to overwrite", path.display()),
        ));
    }
    std::fs::write(&path, DEFAULT_TOWERIGNORE)?;
    Ok(path)
}

/// Recursively walk `root` and return `(path, metadata)` for every eligible
/// file, with **real** size, mtime and content hash.
///
/// This is the disk-walk used by the forced `tower_reindex` tool. Unlike
/// `RealFs::scan()` (which only reports paths written through the adapter this
/// session), this performs a true filesystem walk — so it reflects files created
/// or edited outside the engine. Errors on individual files (permission, vanished
/// mid-walk, non-UTF-8 name) skip that file and continue.
pub(crate) fn collect_workspace_files(root: &Path) -> Vec<(RelativePath, FileMetadata)> {
    // Warn once if the sole ignore source is absent (see warn_if_towerignore_absent).
    warn_if_towerignore_absent(root);

    let mut out = Vec::new();
    for entry in WorkspacePathExclusion::walker(root) {
        let Ok(entry) = entry else { continue };
        match entry.file_type() {
            Some(ft) if ft.is_file() => {}
            _ => continue,
        }
        let abs_path = entry.path();
        let Some(rel_path) = eligible_relative_path(root, abs_path) else {
            continue;
        };
        if let Some(meta) = file_metadata_with_content(abs_path) {
            out.push((rel_path, meta));
        }
    }
    out
}

/// Build a [`FileMetadata`] for the file at `abs_path`, reading its content to
/// compute a SHA-256 [`ContentHash`].
///
/// `size` is the authoritative content length, `modified` the mtime mapped to a
/// `Timestamp(unix_secs)` (or `0` where unavailable). Returns `None` if the file
/// cannot be stat'd or read (permission, vanished mid-walk).
///
/// Reading content (rather than just `stat`) is what wires `content_hash`; the
/// trade-off is one read per file. The initial scan is guarded by
/// `is_scan_complete`, so this cost is paid once per fresh index, not per restart.
fn file_metadata_with_content(abs_path: &Path) -> Option<FileMetadata> {
    let std_meta = std::fs::metadata(abs_path).ok()?;
    let bytes = std::fs::read(abs_path).ok()?;
    Some(FileMetadata {
        size: bytes.len() as u64,
        modified: modified_from_std(&std_meta),
        content_hash: Some(content_hash_of(&bytes)),
    })
}

/// Map a `std::fs::Metadata` modification time to a domain [`Timestamp`].
fn modified_from_std(m: &std::fs::Metadata) -> Timestamp {
    m.modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| Timestamp(d.as_secs()))
        .unwrap_or(Timestamp(0))
}

/// Compute the SHA-256 [`ContentHash`] of `bytes`.
pub(crate) fn content_hash_of(bytes: &[u8]) -> ContentHash {
    let digest = Sha256::digest(bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    ContentHash::new(out)
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    #[test]
    fn cancellation_during_inventory_leaves_storage_and_workspace_untouched() {
        struct CancelAfter {
            steps: AtomicUsize,
            real: RealReconciliationOperations<'static>,
        }
        impl ReconciliationOperations for CancelAfter {
            fn checkpoint(&self) -> Result<(), ScanError> {
                if self.steps.fetch_add(1, Ordering::SeqCst) >= 5 {
                    Err(ScanError::Persistence {
                        operation: "cancelled",
                        source: PortError::ReadFailed("cancelled".into()),
                    })
                } else {
                    Ok(())
                }
            }
            fn enumerate(&mut self, root: &Path) -> Result<Vec<PathBuf>, ScanError> {
                self.real.enumerate(root)
            }
            fn metadata(&mut self, path: &Path) -> std::io::Result<std::fs::Metadata> {
                self.real.metadata(path)
            }
            fn read_content(&mut self, path: &Path) -> std::io::Result<Vec<u8>> {
                self.real.read_content(path)
            }
            fn hash_content(&mut self, content: &[u8]) -> ContentHash {
                self.real.hash_content(content)
            }
        }
        let root = tempfile::tempdir().unwrap();
        for n in 0..20 {
            std::fs::write(root.path().join(format!("file{n}.rs")), "fn f() {}").unwrap();
        }
        let mut storage = crate::adapters::InMemoryStorage::new();
        let mut workspace = ProjectWorkspace::new();
        let mut index = InvertedIndex::new();
        let mut operations = CancelAfter {
            steps: AtomicUsize::new(0),
            real: RealReconciliationOperations { cancelled: None },
        };
        let error = reconcile_workspace_with(
            root.path(),
            &mut storage,
            &mut workspace,
            &mut index,
            &mut operations,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            ScanError::Persistence {
                operation: "cancelled",
                ..
            }
        ));
        assert!(workspace.snapshot().files.is_empty());
        assert!(!storage.is_scan_complete().unwrap());
    }

    #[test]
    fn cancellation_after_staging_prevents_atomic_persistence() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("new.rs"), "fn new() {}").unwrap();
        let cancelled = AtomicBool::new(false);
        let mut storage = crate::adapters::InMemoryStorage::new();
        let mut workspace = ProjectWorkspace::new();
        let mut index = InvertedIndex::new();
        let result = reconcile_workspace_cancellable(
            root.path(),
            &mut storage,
            &mut workspace,
            &mut index,
            &cancelled,
            || {
                cancelled.store(true, Ordering::Release);
                Ok(())
            },
        );
        assert!(result.is_err());
        assert!(workspace.snapshot().files.is_empty());
        assert!(!storage.is_scan_complete().unwrap());
    }
}

#[cfg(test)]
mod walk_error_tests {
    use super::vanished_during_walk;

    fn walk_error(kind: std::io::ErrorKind) -> ignore::Error {
        ignore::Error::WithPath {
            path: "target/debug/build/out".into(),
            err: Box::new(ignore::Error::Io(std::io::Error::from(kind))),
        }
    }

    #[test]
    fn a_directory_removed_mid_walk_is_a_vanished_entry() {
        assert!(vanished_during_walk(&walk_error(
            std::io::ErrorKind::NotFound
        )));
    }

    #[test]
    fn other_walk_failures_are_not_vanished_entries() {
        assert!(!vanished_during_walk(&walk_error(
            std::io::ErrorKind::PermissionDenied
        )));
        assert!(!vanished_during_walk(&ignore::Error::Loop {
            ancestor: "a".into(),
            child: "a/b".into(),
        }));
    }
}
