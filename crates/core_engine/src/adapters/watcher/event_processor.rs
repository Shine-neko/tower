//! `EventProcessor` — the testable core of the watcher adapter (spec 06).
//!
//! # Architecture
//!
//! ```text
//!  WatchEvent (injectable) ──channel──► EventProcessor::process_event
//!                                              │
//!         Filter (parity with scan walker):    │
//!           tmp-artifact? → drop                │
//!           is root .towerignore? → rebuild matcher, drop
//!           hidden (any '.'-component)? → drop  │
//!           ignored (root .towerignore)? → drop │
//!                                              │
//!               ┌───────────────────────────────┼────────────────────────┐
//!               │ Create  → ws.insert + idx.insert + storage.put         │
//!               │ Modify  → ws.update (in-place) + delta reindex + put   │
//!               │ Delete  → ws.remove + idx.remove + storage.delete      │
//!               │ Rename  → single-lock (remove+insert) + storage ops    │
//!               └───────────────────────────────┬────────────────────────┘
//!                                               ▼ broadcast on_file_changed
//!               Shared state: Arc<RwLock<ProjectWorkspace>>
//!                             Arc<RwLock<InvertedIndex>>
//!               Lock order: workspace first, then index (anti-deadlock)
//! ```
//!
//! # Testability
//!
//! `EventProcessor` is constructed with injected `Arc<RwLock<_>>` state and a
//! `Box<dyn StoragePort>` so tests can drive it deterministically with synthetic
//! `WatchEvent` values, no wall-clock sleeps, and no OS notify subscription.
//!
//! # Lock acquisition order
//!
//! To prevent deadlock the processor ALWAYS acquires locks in this order:
//! 1. `workspace` write lock
//! 2. `index` write lock
//!
//! Read-only callers (MCP find/search) take read locks in the same order.
//! This total order ensures no two threads can be waiting on each other.
//!
//! # Critical section minimality (ST1)
//!
//! Write locks are held for the **domain mutation only** (workspace + index
//! update). The storage `put`/`delete` call — which may do I/O — happens
//! *outside* the lock so readers are not blocked during disk I/O.
#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};

use crate::adapters::fs::WorkspacePathExclusion;
use crate::adapters::fs::scan::{self, ReconciliationReport, ScanError, TOWERIGNORE_FILE_NAME};
use crate::adapters::watcher::{
    RenameCoordinationError, RenameCoordinator, RenameEventDisposition,
};
use crate::domain::index::InvertedIndex;
use crate::domain::mutation::is_tmp_artifact;
use crate::domain::token::tokenize;
use crate::domain::virtual_file::{FileMetadata, RelativePath, Timestamp};
use crate::domain::workspace::ProjectWorkspace;
use crate::ports::{
    DocumentSyncPort, ExtensionHostPort, NoOpDocumentSync, PathExclusionDecision,
    PathExclusionPort, StoragePort,
};

/// Disk reads a create of a tracked path retries when newer commits keep
/// landing between its read and the workspace lock.
const MAX_CREATE_ATTEMPTS: usize = 3;

// ── WatchEvent ────────────────────────────────────────────────────────────────

/// An event that the watcher adapter emits after debouncing OS filesystem
/// events.
///
/// This is the canonical shape that crosses the producer/consumer boundary.
/// Tests inject these directly into [`EventProcessor::process_event`] without
/// any OS machinery (spec NOTE: injectable channel, no wall-clock sleeps).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchEvent {
    /// A new file appeared at `path` (absolute).
    Create(PathBuf),
    /// An existing file's content or metadata changed (absolute path).
    Modify(PathBuf),
    /// A file was removed (absolute path).
    Delete(PathBuf),
    /// A file was moved from `from` to `to` (both absolute).
    Rename { from: PathBuf, to: PathBuf },
}

// ── EventProcessor ────────────────────────────────────────────────────────────

/// Processes [`WatchEvent`]s, keeping workspace + index + storage in sync.
///
/// Constructed once and shared with the watcher thread. Tests drive it
/// directly by calling [`EventProcessor::process_event`] with synthetic events.
pub struct EventProcessor {
    publication: Option<Arc<crate::adapters::daemon::CommittedEventPublisher>>,
    staged_delta: Arc<Mutex<Option<crate::ports::storage::ReconciliationDelta>>>,
    /// Absolute workspace root; events outside it are silently ignored (UN1/AC5).
    root: PathBuf,
    workspace: Arc<RwLock<ProjectWorkspace>>,
    index: Arc<RwLock<InvertedIndex>>,
    storage: Box<dyn StoragePort + Send>,
    extension_host: Box<dyn ExtensionHostPort + Send + Sync>,
    /// Mirrors file lifecycle into a resident language server (spec 14b).
    /// Defaults to [`NoOpDocumentSync`] when no server is configured.
    doc_sync: Arc<dyn DocumentSyncPort + Send + Sync>,
    /// Formatter echo set (spec 13a), shared with the `FormatQueue`. A Modify
    /// for a path present here is a formatter-induced write — its `didChange`
    /// is suppressed (UN1) so formatter output never churns diagnostics. Peeked
    /// here (non-consuming); the plugin host's `fan_out` consumes the entry.
    echo_set: Arc<Mutex<HashMap<String, ()>>>,
    path_exclusion: Option<Arc<dyn PathExclusionPort>>,
    rename_coordinator: Option<Arc<RenameCoordinator>>,
    watcher_cancelled: Option<Arc<AtomicBool>>,
    #[cfg(test)]
    before_commit: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stagings: usize,
}

impl std::fmt::Debug for EventProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventProcessor")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl EventProcessor {
    /// Create a new processor.
    ///
    /// # Arguments
    ///
    /// - `root`         — absolute workspace root directory.
    /// - `workspace`    — shared workspace aggregate.
    /// - `index`        — shared inverted index.
    /// - `storage`      — outbound storage port (sled or in-memory fake).
    /// - `extension_host` — lifecycle hook receiver; use `NoOpExtensionHost` when
    ///   none is registered.
    pub fn new(
        root: PathBuf,
        workspace: Arc<RwLock<ProjectWorkspace>>,
        index: Arc<RwLock<InvertedIndex>>,
        storage: Box<dyn StoragePort + Send>,
        extension_host: Box<dyn ExtensionHostPort + Send + Sync>,
    ) -> Self {
        let path_exclusion = WorkspacePathExclusion::new(root.clone())
            .ok()
            .map(|adapter| Arc::new(adapter) as Arc<dyn PathExclusionPort>);
        let staged_delta = Arc::new(Mutex::new(None));
        let storage = Box::new(super::staged_storage::StagedStorage::new(
            storage,
            Arc::clone(&staged_delta),
        ));
        Self {
            publication: None,
            staged_delta,
            root,
            workspace,
            index,
            storage,
            extension_host,
            doc_sync: Arc::new(NoOpDocumentSync),
            echo_set: Arc::new(Mutex::new(HashMap::new())),
            path_exclusion,
            rename_coordinator: None,
            watcher_cancelled: None,
            #[cfg(test)]
            before_commit: None,
            #[cfg(test)]
            stagings: 0,
        }
    }

    /// Attach a language-server document-sync sink and the shared formatter
    /// `echo_set` (spec 14b). Without this the processor uses
    /// [`NoOpDocumentSync`] and an empty echo set (no LSP sync, no suppression).
    #[must_use]
    pub fn with_document_sync(
        mut self,
        doc_sync: Arc<dyn DocumentSyncPort + Send + Sync>,
        echo_set: Arc<Mutex<HashMap<String, ()>>>,
    ) -> Self {
        self.doc_sync = doc_sync;
        self.echo_set = echo_set;
        self
    }

    #[must_use]
    pub fn with_rename_coordination(
        mut self,
        path_exclusion: Arc<dyn PathExclusionPort>,
        rename_coordinator: Arc<RenameCoordinator>,
        watcher_cancelled: Arc<AtomicBool>,
    ) -> Self {
        self.path_exclusion = Some(path_exclusion);
        self.rename_coordinator = Some(rename_coordinator);
        self.watcher_cancelled = Some(watcher_cancelled);
        self
    }

    /// `true` if `rel_path` is a formatter-induced write (present in the shared
    /// `echo_set`). Non-consuming peek — the plugin host's `fan_out` removes the
    /// entry, so the peek must precede that call within an event (UN1 ordering).
    fn is_echo(&self, rel_path: &RelativePath) -> bool {
        self.echo_set
            .lock()
            .map(|set| set.contains_key(rel_path.as_str()))
            .unwrap_or(false)
    }

    /// Process a single [`WatchEvent`].
    ///
    /// - Paths outside `root` are silently ignored (UN1/AC5).
    /// - Lock acquisition order: workspace → index (anti-deadlock invariant).
    /// - Storage I/O occurs **outside** the write lock (ST1 — short critical
    ///   sections).
    /// - `on_file_changed` is broadcast **after** the VFS update commits (OP1).
    ///
    /// Errors from storage are returned but do not corrupt the in-memory state
    /// (the domain mutation has already committed).
    pub(crate) fn with_publication(
        mut self,
        publication: Option<Arc<crate::adapters::daemon::CommittedEventPublisher>>,
    ) -> Self {
        self.publication = publication;
        self
    }

    pub fn process_event(&mut self, event: WatchEvent) -> Result<(), crate::ports::PortError> {
        // Before any staging: the daemon's own runtime files are never
        // indexed, and processing their events would write to the database
        // they hold, which would make another event.
        if self.is_runtime_event(&event) {
            return Ok(());
        }
        if !self.coordinate_event(&event)? {
            return Ok(());
        }
        // After coordination, which may consume a registered echo: an event
        // on shadow files alone changes nothing, and atomic writes make three
        // of them per write.
        if self.is_shadow_event(&event) {
            return Ok(());
        }
        let Some(publisher) = self.publication.clone() else {
            return self.apply_event(event);
        };
        // A watched directory can contain ignored entries. Staging a full
        // index for every ignored write can starve subsequent source events.
        let untracked_and_excluded = |path: &Path| {
            self.to_relative(path).is_some_and(|rel| {
                self.is_excluded(&rel)
                    && self
                        .workspace
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .get_by_path(&rel)
                        .is_none()
            })
        };
        let ignored = match &event {
            WatchEvent::Create(path) | WatchEvent::Modify(path) | WatchEvent::Delete(path) => {
                untracked_and_excluded(path)
            }
            WatchEvent::Rename { from, to } => {
                untracked_and_excluded(from) && untracked_and_excluded(to)
            }
        };
        if ignored {
            return Ok(());
        }
        loop {
            if self
                .watcher_cancelled
                .as_ref()
                .is_some_and(|cancelled| cancelled.load(std::sync::atomic::Ordering::Acquire))
            {
                return Ok(());
            }
            let cut = publisher.capture_cut().map_err(|_| {
                crate::ports::PortError::WriteFailed("commit publication unavailable".to_owned())
            })?;

            // Event handlers work on an isolated allocator/index and stage storage
            // writes. Only the successful atomic delta makes that state visible.
            // Both are read under their locks together, in the writers' order:
            // every writer changes them together, so the copies agree.
            let (snapshot, staged_index) = {
                let workspace = self.workspace.read().unwrap_or_else(|p| p.into_inner());
                let index = self.index.read().unwrap_or_else(|p| p.into_inner());
                (workspace.snapshot(), index.clone())
            };
            let staged_workspace =
                ProjectWorkspace::from_snapshot(snapshot).expect("valid live workspace snapshot");
            #[cfg(test)]
            {
                self.stagings += 1;
            }
            let workspace =
                std::mem::replace(&mut self.workspace, Arc::new(RwLock::new(staged_workspace)));
            let index = std::mem::replace(&mut self.index, Arc::new(RwLock::new(staged_index)));
            let callbacks =
                Arc::new(crate::adapters::daemon::publication::BufferedEvents::default());
            let host = std::mem::replace(
                &mut self.extension_host,
                Box::new(ArcBufferedEvents(Arc::clone(&callbacks))),
            );
            *self.staged_delta.lock().unwrap_or_else(|p| p.into_inner()) =
                Some(crate::ports::storage::ReconciliationDelta {
                    additions: Vec::new(),
                    removals: Vec::new(),
                });
            let result = self.apply_event(event.clone());
            let delta = self
                .staged_delta
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
                .expect("active watcher transaction");
            let staged_workspace = std::mem::replace(&mut self.workspace, workspace);
            let staged_index = std::mem::replace(&mut self.index, index);
            self.extension_host = host;
            // All workspace-size staging and filesystem reads run outside the
            // publication gate. Revalidate the cut before accepting even an error:
            // a concurrent successful producer may have invalidated this snapshot.
            let _commit = publisher.commit_lock();
            if publisher.capture_cut().ok() != Some(cut) {
                continue;
            }
            publisher.check_capacity().map_err(|_| {
                crate::ports::PortError::WriteFailed("commit publication unavailable".to_owned())
            })?;
            result?;
            // Only the existing atomic durable delta, state swap and enqueue retain
            // the gate. Publisher metrics measure this unavoidable commit scope.
            let mut workspace = self.workspace.write().unwrap_or_else(|p| p.into_inner());
            let mut index = self.index.write().unwrap_or_else(|p| p.into_inner());
            // An event that changed nothing writes nothing.
            if !delta.is_empty() {
                self.storage.apply_reconciliation_delta(&delta)?;
            }
            *workspace =
                std::mem::take(&mut *staged_workspace.write().unwrap_or_else(|p| p.into_inner()));
            *index = std::mem::take(&mut *staged_index.write().unwrap_or_else(|p| p.into_inner()));
            publisher.commit_events(callbacks.take()).map_err(|_| {
                crate::ports::PortError::WriteFailed("commit publication unavailable".to_owned())
            })?;
            return Ok(());
        }
    }

    fn apply_event(&mut self, event: WatchEvent) -> Result<(), crate::ports::PortError> {
        match event {
            WatchEvent::Create(path) => self.handle_create(path),
            WatchEvent::Modify(path) => self.handle_modify(path),
            WatchEvent::Delete(path) => self.handle_delete(path),
            WatchEvent::Rename { from, to } => self.handle_rename(from, to),
        }
    }

    /// Wait for overlapping explicit renames before any filesystem or VFS read.
    /// A complete native rename pair may be consumed exactly once; decomposed
    /// events only wait and then continue through ordinary idempotent handling.
    fn coordinate_event(&self, event: &WatchEvent) -> Result<bool, crate::ports::PortError> {
        let (Some(coordinator), Some(cancelled)) =
            (&self.rename_coordinator, &self.watcher_cancelled)
        else {
            return Ok(true);
        };

        let result: Result<bool, RenameCoordinationError> = (|| match event {
            WatchEvent::Rename { from, to } => {
                let (Some(source), Some(destination)) =
                    (self.to_relative(from), self.to_relative(to))
                else {
                    return Ok(true);
                };

                coordinator.wait_until_released(&source, &destination, cancelled)?;
                let Some(observed) = read_identity_metadata(to) else {
                    return Ok(true);
                };
                Ok(!matches!(
                    coordinator.classify_verified_event(&source, &destination, &observed)?,
                    RenameEventDisposition::ConsumeEcho
                ))
            }
            WatchEvent::Create(path) | WatchEvent::Modify(path) | WatchEvent::Delete(path) => {
                if let Some(path) = self.to_relative(path) {
                    coordinator.wait_for_path(&path, cancelled)?;
                }
                Ok(true)
            }
        })();

        match result {
            Ok(process) => Ok(process),
            Err(RenameCoordinationError::Cancelled) => Ok(false),
            Err(error) => Err(crate::ports::PortError::ReadFailed(format!(
                "rename coordination failed: {error:?}"
            ))),
        }
    }

    fn reconcile_with_publication(
        &mut self,
        publisher: &crate::adapters::daemon::CommittedEventPublisher,
    ) -> Result<ReconciliationReport, ScanError> {
        let never_cancelled = AtomicBool::new(false);
        let cancelled = self.watcher_cancelled.clone();
        let cancelled = cancelled.as_deref().unwrap_or(&never_cancelled);
        loop {
            let cut = publisher
                .capture_cut()
                .map_err(|_| ScanError::Persistence {
                    operation: "publication",
                    source: crate::ports::PortError::ReadFailed("publication closed".into()),
                })?;
            let before = self
                .workspace
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .snapshot();
            let mut staged =
                ProjectWorkspace::from_snapshot(before.clone()).expect("valid workspace snapshot");
            let mut index = InvertedIndex::new();
            *self.staged_delta.lock().unwrap_or_else(|p| p.into_inner()) =
                Some(crate::ports::storage::ReconciliationDelta {
                    additions: vec![],
                    removals: vec![],
                });
            let report = scan::reconcile_workspace_cancellable(
                &self.root,
                self.storage.as_mut(),
                &mut staged,
                &mut index,
                cancelled,
                || Ok(()),
            );
            let delta = self
                .staged_delta
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
                .expect("active reconciliation");
            let events =
                crate::adapters::daemon::publication::snapshot_events(&before, &staged.snapshot());
            let _commit = publisher.commit_lock();
            if publisher.capture_cut().ok() != Some(cut) {
                continue;
            }
            let report = report?;
            publisher
                .check_capacity()
                .map_err(|_| ScanError::Persistence {
                    operation: "publication",
                    source: crate::ports::PortError::WriteFailed("publication closed".into()),
                })?;
            let mut workspace = self.workspace.write().unwrap_or_else(|p| p.into_inner());
            let mut live_index = self.index.write().unwrap_or_else(|p| p.into_inner());
            self.storage
                .apply_reconciliation_delta(&delta)
                .map_err(|source| ScanError::Persistence {
                    operation: "apply_reconciliation_delta",
                    source,
                })?;
            *workspace = staged;
            *live_index = index;
            publisher
                .commit_events(events)
                .map_err(|_| ScanError::Persistence {
                    operation: "publication",
                    source: crate::ports::PortError::WriteFailed("publication closed".into()),
                })?;
            return Ok(report);
        }
    }

    #[allow(dead_code)]
    pub(crate) fn reconcile_workspace(&mut self) -> Result<ReconciliationReport, ScanError> {
        if let Some(publisher) = self.publication.clone() {
            return self.reconcile_with_publication(&publisher);
        }
        let publication = self.publication.clone();
        let _commit = publication
            .as_ref()
            .map(|publisher| publisher.commit_lock());
        if let Some(publisher) = &publication {
            publisher
                .check_capacity()
                .map_err(|_| ScanError::Persistence {
                    operation: "publication",
                    source: crate::ports::PortError::WriteFailed(
                        "commit publication unavailable".to_owned(),
                    ),
                })?;
        }
        let mut workspace = self
            .workspace
            .write()
            .expect("workspace lock poisoned — unrecoverable");
        let mut index = self
            .index
            .write()
            .expect("index lock poisoned — unrecoverable");
        let before = workspace.snapshot();
        let never_cancelled = AtomicBool::new(false);
        let cancelled = self
            .watcher_cancelled
            .as_deref()
            .unwrap_or(&never_cancelled);
        let report = scan::reconcile_workspace_cancellable(
            &self.root,
            self.storage.as_mut(),
            &mut workspace,
            &mut index,
            cancelled,
            || Ok(()),
        )?;
        if let Some(publisher) = &publication {
            publisher
                .commit_events(crate::adapters::daemon::publication::snapshot_events(
                    &before,
                    &workspace.snapshot(),
                ))
                .map_err(|_| ScanError::Persistence {
                    operation: "publication",
                    source: crate::ports::PortError::WriteFailed(
                        "commit publication unavailable".to_owned(),
                    ),
                })?;
        }
        Ok(report)
    }

    // ── Event handlers ────────────────────────────────────────────────────────

    /// EV1: Create → insert VirtualFile + index + persist.
    fn handle_create(&mut self, abs_path: PathBuf) -> Result<(), crate::ports::PortError> {
        let Some(rel_path) = self.to_relative(&abs_path) else {
            // UN1/AC5: outside root — ignore.
            return Ok(());
        };

        // UN2/AC5: never index shadow-file temp artifacts as real user files.
        if is_tmp_artifact(&rel_path) {
            return Ok(());
        }

        // An event on the root .towerignore rebuilds the matcher so subsequent
        // events honor the new rules. The file itself is hidden — never indexed.
        if Self::is_root_towerignore(&rel_path) {
            return Ok(());
        }

        // Parity with the scan walker: skip hidden paths and .towerignore matches.
        if self.is_excluded(&rel_path) {
            return Ok(());
        }

        // A queued create/modify may outlive a later native delete. Never
        // resurrect a nonexistent path from default metadata.
        if !abs_path.is_file() {
            return self.handle_delete(abs_path);
        }
        let tokens = tokenize(rel_path.as_str());
        let mut attempt = 0;
        let (file_id, virtual_file) = loop {
            attempt += 1;
            // Without a publication gate, a native write or reindex can commit
            // newer content between the disk read below and the lock. The
            // record seen before the read tells whether that happened.
            let before = self.tracked_record(&rel_path);
            let metadata =
                read_identity_metadata(&abs_path).unwrap_or_else(|| read_metadata(&abs_path));

            #[cfg(test)]
            if let Some(hook) = self.before_commit.take() {
                hook();
            }

            // ── Write lock: minimal critical section ──────────────────────────
            // Acquire workspace lock first, then index lock (anti-deadlock order).
            let mut ws = self
                .workspace
                .write()
                .expect("workspace lock poisoned — unrecoverable");

            // Native mutations hold this lock across their disk and VFS changes.
            // The metadata read above may predate a rename that completed while
            // we waited for the lock; never reinsert its now-missing source.
            if !abs_path.is_file() {
                drop(ws);
                return self.handle_delete(abs_path);
            }

            // Idempotency: if already tracked, do not re-insert. The debouncer
            // splits a native rename into Delete(from) + Create(to), so an
            // atomic save (temp file renamed over a tracked file) arrives here:
            // new content is a modification of the tracked file. Without a
            // recorded hash the content cannot be proven unchanged (mtime has
            // whole-second precision), so it is reindexed. The engine's own
            // rename echoes need nothing more: a hashed record compares equal.
            if let Some(file_id) = ws.get_by_path(&rel_path) {
                let current = ws.get(file_id).ok().cloned();
                let unchanged = current.as_ref().is_some_and(|file| {
                    file.content_hash.is_some() && file.content_hash == metadata.content_hash
                });
                drop(ws);
                if unchanged {
                    return Ok(());
                }
                // A record committed after our read may hold newer content
                // than our snapshot: read again rather than overwrite it.
                if current == before
                    && self.update_tracked(
                        abs_path.clone(),
                        rel_path.clone(),
                        metadata,
                        current.as_ref(),
                    )?
                {
                    return Ok(());
                }
                if attempt < MAX_CREATE_ATTEMPTS {
                    continue;
                }
                // Each retry met a newer commit; the latest one is authoritative.
                return Ok(());
            }

            let file_id = match ws.insert(rel_path.clone(), metadata) {
                Ok(id) => id,
                Err(crate::domain::DomainError::DuplicatePath) => {
                    // Concurrent event already inserted it.
                    return Ok(());
                }
                Err(e) => {
                    return Err(crate::ports::PortError::WriteFailed(e.to_string()));
                }
            };

            let virtual_file = ws
                .get(file_id)
                .expect("just inserted — slot must be live")
                .clone();

            // Acquire index lock while still holding workspace write lock.
            // Order: workspace → index (total order invariant).
            {
                let mut idx = self
                    .index
                    .write()
                    .expect("index lock poisoned — unrecoverable");
                idx.insert(file_id, &tokens);
            }

            break (file_id, virtual_file);
        }; // workspace write lock released here

        // Storage I/O outside the lock (ST1).
        self.storage.put(virtual_file)?;

        // 14b EV1: open the document on the resident language server.
        if self.doc_sync.serves(&rel_path)
            && let Ok(text) = std::fs::read_to_string(&abs_path)
        {
            self.doc_sync.document_opened(&rel_path, &text);
        }

        // OP1: broadcast after VFS update commits.
        self.extension_host.on_file_changed(file_id, &rel_path);

        Ok(())
    }

    /// EV2: Modify → update metadata/hash in place, preserving the `FileId`.
    ///
    /// Uses `ProjectWorkspace::update` to mutate the existing slot rather than
    /// remove + re-insert, so existing `FileId` handles remain valid after a
    /// Modify event (generational arena stability invariant).
    ///
    /// The index delta-reindex is still performed (remove old id, re-insert same
    /// id) to keep the index consistent; because the id is unchanged, this is
    /// effectively a no-op at the posting-list level but handles any future case
    /// where token computation could change.
    fn handle_modify(&mut self, abs_path: PathBuf) -> Result<(), crate::ports::PortError> {
        let Some(rel_path) = self.to_relative(&abs_path) else {
            return Ok(());
        };

        // UN2/AC5: never process shadow-file temp artifacts.
        if is_tmp_artifact(&rel_path) {
            return Ok(());
        }

        // An event on the root .towerignore rebuilds the matcher so subsequent
        // events honor the new rules. The file itself is hidden — never indexed.
        if Self::is_root_towerignore(&rel_path) {
            return Ok(());
        }

        // Parity with the scan walker: a path that is hidden or now matches an
        // ignore rule must not be indexed. If it was previously tracked (e.g. a
        // later .towerignore edit now covers it), remove it instead of updating.
        if self.is_excluded(&rel_path) {
            return self.handle_delete(abs_path);
        }

        if let Err(e) = std::fs::metadata(&abs_path)
            && e.kind() == std::io::ErrorKind::NotFound
        {
            return self.handle_delete(abs_path);
        }

        // A queued create/modify may outlive a later native delete. Never
        // resurrect a nonexistent path from default metadata.
        if !abs_path.is_file() {
            return self.handle_delete(abs_path);
        }
        let metadata =
            read_identity_metadata(&abs_path).unwrap_or_else(|| read_metadata(&abs_path));
        self.update_tracked(abs_path, rel_path, metadata, None)
            .map(|_| ())
    }

    /// The workspace record tracked at `rel_path`, if any.
    fn tracked_record(&self, rel_path: &RelativePath) -> Option<crate::domain::VirtualFile> {
        let workspace = self.workspace.read().unwrap_or_else(|p| p.into_inner());
        workspace
            .get_by_path(rel_path)
            .and_then(|id| workspace.get(id).ok())
            .cloned()
    }

    /// Update a tracked file in place from `metadata` already read from disk,
    /// preserving its `FileId`; shared by Modify and by a Create of a tracked
    /// path, so neither reads and hashes the file twice. An untracked path is
    /// handled as a late Create. With `expected`, the update only applies
    /// while the record is still that one, and `Ok(false)` reports a newer
    /// commit that the caller must read again.
    fn update_tracked(
        &mut self,
        abs_path: PathBuf,
        rel_path: RelativePath,
        metadata: FileMetadata,
        expected: Option<&crate::domain::VirtualFile>,
    ) -> Result<bool, crate::ports::PortError> {
        let new_tokens = tokenize(rel_path.as_str());

        let content_unchanged = {
            let workspace = self.workspace.read().unwrap_or_else(|p| p.into_inner());
            workspace
                .get_by_path(&rel_path)
                .and_then(|id| workspace.get(id).ok())
                .is_some_and(|file| {
                    file.content_hash.is_some() && file.content_hash == metadata.content_hash
                })
        };
        // ── Write lock ────────────────────────────────────────────────────────
        let (file_id, virtual_file) = {
            let mut ws = self
                .workspace
                .write()
                .expect("workspace lock poisoned — unrecoverable");

            let Some(file_id) = ws.get_by_path(&rel_path) else {
                // Not tracked — treat as a late Create.
                drop(ws);
                return self.handle_create(abs_path).map(|()| true);
            };
            if expected.is_some_and(|expected| ws.get(file_id).ok() != Some(expected)) {
                return Ok(false);
            }

            // Update metadata in-place; FileId and path are preserved.
            ws.update(file_id, metadata)
                .expect("get_by_path returned a valid id — slot must be live");

            let virtual_file = ws
                .get(file_id)
                .expect("just updated — slot is live")
                .clone();

            // Delta reindex with the same file_id so posting lists stay coherent.
            {
                let mut idx = self
                    .index
                    .write()
                    .expect("index lock poisoned — unrecoverable");
                idx.remove(file_id);
                idx.insert(file_id, &new_tokens);
            }

            (file_id, virtual_file)
        };

        // Storage I/O outside the lock (ST1).
        self.storage.put(virtual_file)?;

        // 14b EV1/UN1: push the new content to the language server, unless this
        // Modify is a formatter echo. The echo peek precedes `on_file_changed`
        // below (which consumes the echo entry for the fmt plugin).
        if self.doc_sync.serves(&rel_path)
            && !self.is_echo(&rel_path)
            && let Ok(text) = std::fs::read_to_string(&abs_path)
        {
            self.doc_sync.document_changed(&rel_path, &text);
        }

        // OP1: broadcast after VFS update commits.
        if !content_unchanged {
            self.extension_host.on_file_changed(file_id, &rel_path);
        }

        Ok(true)
    }

    /// EV3: Delete → remove from workspace + index + persist, free FileId.
    fn handle_delete(&mut self, abs_path: PathBuf) -> Result<(), crate::ports::PortError> {
        let Some(rel_path) = self.to_relative(&abs_path) else {
            return Ok(());
        };

        // Deleting the root .towerignore rebuilds the matcher (it now matches
        // nothing). The file is hidden, so it was never tracked — nothing to
        // remove from the VFS.
        if Self::is_root_towerignore(&rel_path) {
            return Ok(());
        }

        // A queued deletion (including the source half of a rename) may arrive
        // after this path was recreated and indexed by a full scan. Reconcile
        // the current file instead of deleting that newer entry. Excluded
        // files still need removal even when they remain on disk.
        if !self.is_excluded(&rel_path) && abs_path.is_file() {
            return self.handle_modify(abs_path);
        }

        #[cfg(test)]
        if let Some(hook) = self.before_commit.take() {
            hook();
        }

        // ── Write lock ────────────────────────────────────────────────────────
        // `rel_path` is cloned before the lock is taken so it is available for
        // the post-lock extension_host call (OP1) without holding the lock during
        // the notification (ST1 — short critical sections).
        let file_id = {
            let mut ws = self
                .workspace
                .write()
                .expect("workspace lock poisoned — unrecoverable");

            // A scan may have indexed a recreated file while this event waited.
            if !self.is_excluded(&rel_path) && abs_path.is_file() {
                drop(ws);
                return self.handle_modify(abs_path);
            }

            let Some(file_id) = ws.get_by_path(&rel_path) else {
                // Already removed or never tracked — idempotent no-op.
                return Ok(());
            };

            ws.remove(file_id).expect("get_by_path returned a valid id");

            {
                let mut idx = self
                    .index
                    .write()
                    .expect("index lock poisoned — unrecoverable");
                idx.remove(file_id);
            }

            file_id
        };

        // Storage I/O outside the lock (ST1).
        // Ignore NotFound from storage — the file may never have been persisted
        // (e.g. it was created and deleted between flush cycles).
        match self.storage.delete(file_id) {
            Ok(()) | Err(crate::ports::PortError::NotFound) => {}
            Err(e) => return Err(e),
        }

        // 14b: close the document on the language server.
        if self.doc_sync.serves(&rel_path) {
            self.doc_sync.document_closed(&rel_path);
        }

        // OP1: broadcast after VFS update commits (delete side).
        self.extension_host.on_file_deleted(&rel_path);

        Ok(())
    }

    /// EV4/AC3: Rename → remap path while preserving path↔FileId bijection.
    ///
    /// The delete of `from` and the insert of `to` are executed inside a
    /// **single** write-lock critical section so concurrent readers never observe
    /// a state where neither path exists (atomicity gap). After the lock is
    /// released two storage operations (delete old, put new) happen outside the
    /// lock (ST1 — short critical sections). Two `on_file_changed` calls follow:
    /// one for the deleted path and one for the created path (OP1).
    ///
    /// # Tmp-artifact guard (UN2/AC5)
    ///
    /// If `to` resolves to a `.tmp_write` or `.~tmp` path the destination is a
    /// temp artifact and must never be indexed. The rename is treated as a plain
    /// delete of the source (mirroring the `RealFs::write` internal `.~tmp →
    /// <dst>` pattern in reverse). This prevents external agents that rename a
    /// real file to a tmp-suffixed name from polluting the VFS.
    fn handle_rename(&mut self, from: PathBuf, to: PathBuf) -> Result<(), crate::ports::PortError> {
        let from_rel = self.to_relative(&from);
        let to_rel = self.to_relative(&to);

        // If the source is the root .towerignore, its rules are moving away —
        // rebuild the matcher from disk so subsequent events stop honoring the
        // removed file. Destination handling below still applies to `to`.
        // If the destination is outside the root, fall back to a plain delete.
        let Some(to_rel_path) = to_rel else {
            if from_rel.is_some() {
                return self.handle_delete(from);
            }
            return Ok(());
        };

        // UN2/AC5: if the destination is a tmp artifact, never insert it into
        // the VFS. Treat it as a delete of the source (the real file moved away).
        if is_tmp_artifact(&to_rel_path) {
            if from_rel.is_some() {
                return self.handle_delete(from);
            }
            return Ok(());
        }

        // Atomic writes rename an unindexed shadow over an existing target.
        // Reuse content-aware modify handling so native/formatter echoes are
        // not published as a second committed content transition.
        if from_rel.as_ref().is_some_and(is_tmp_artifact) {
            return self.handle_modify(to);
        }

        // If the destination is the root .towerignore, rebuild the matcher and
        // treat the source as moved away (delete it if it was tracked). The
        // .towerignore file itself is hidden and never indexed.
        if Self::is_root_towerignore(&to_rel_path) {
            if from_rel.is_some() {
                return self.handle_delete(from);
            }
            return Ok(());
        }

        // Parity with the scan walker: if the destination is hidden or matches an
        // ignore rule, never insert it. Treat it as a delete of the source.
        if self.is_excluded(&to_rel_path) {
            if from_rel.is_some() {
                return self.handle_delete(from);
            }
            return Ok(());
        }

        // If the source is outside the root, treat as a plain create.
        let Some(from_rel_path) = from_rel else {
            return self.handle_create(to);
        };

        // A delayed rename can outlive recreation of its source. Reconcile both
        // endpoints from disk instead of removing that newer source from the VFS.
        if from.is_file() {
            self.handle_modify(from)?;
            return self.handle_modify(to);
        }

        if !to.is_file() {
            return self.handle_delete(from);
        }
        let to_metadata = read_identity_metadata(&to).unwrap_or_else(|| read_metadata(&to));
        let to_tokens = tokenize(to_rel_path.as_str());

        #[cfg(test)]
        if let Some(hook) = self.before_commit.take() {
            hook();
        }

        // ── Single write-lock critical section ────────────────────────────────
        // Both the remove(from) and insert(to) happen atomically from the
        // perspective of concurrent readers. No gap where neither path exists.
        let (from_file_id, to_file_id, to_virtual_file) = {
            let mut ws = self
                .workspace
                .write()
                .expect("workspace lock poisoned — unrecoverable");

            // Reindex or a native mutation can complete after our endpoint reads.
            // Reconcile their current state rather than replaying a stale move.
            if from.is_file() || !to.is_file() {
                drop(ws);
                self.handle_modify(from)?;
                return self.handle_modify(to);
            }

            // Remove the source entry (if tracked).
            let from_file_id = ws.get_by_path(&from_rel_path);
            if let Some(fid) = from_file_id {
                ws.remove(fid).expect("get_by_path returned a valid id");
            }

            // Insert the destination entry (idempotent if already present).
            let to_file_id = match ws.insert(to_rel_path.clone(), to_metadata) {
                Ok(id) => id,
                Err(crate::domain::DomainError::DuplicatePath) => {
                    // The path can already exist when an external rename
                    // overwrites the destination of a retained engine-owned
                    // rename. Refresh its metadata instead of preserving the
                    // stale committed destination state.
                    let id = ws
                        .get_by_path(&to_rel_path)
                        .expect("DuplicatePath implies get_by_path succeeds");
                    ws.update(id, to_metadata)
                        .expect("get_by_path returned a valid id");
                    id
                }
                Err(e) => return Err(crate::ports::PortError::WriteFailed(e.to_string())),
            };

            let to_virtual_file = ws
                .get(to_file_id)
                .expect("just inserted — slot must be live")
                .clone();

            // Update the index under the same lock scope.
            {
                let mut idx = self
                    .index
                    .write()
                    .expect("index lock poisoned — unrecoverable");
                if let Some(fid) = from_file_id {
                    idx.remove(fid);
                }
                idx.insert(to_file_id, &to_tokens);
            }

            (from_file_id, to_file_id, to_virtual_file)
        }; // both locks released here — no gap visible to readers

        // Storage I/O outside the lock (ST1).
        if let Some(fid) = from_file_id {
            match self.storage.delete(fid) {
                Ok(()) | Err(crate::ports::PortError::NotFound) => {}
                Err(e) => return Err(e),
            }
        }
        self.storage.put(to_virtual_file)?;

        // 14b: mirror the rename to the language server — close the source
        // document, open the destination with its current content.
        if self.doc_sync.serves(&from_rel_path) {
            self.doc_sync.document_closed(&from_rel_path);
        }
        if self.doc_sync.serves(&to_rel_path)
            && let Ok(text) = std::fs::read_to_string(&to)
        {
            self.doc_sync.document_opened(&to_rel_path, &text);
        }

        // OP1: broadcast after VFS update commits.
        if let Some(fid) = from_file_id {
            self.extension_host.on_file_changed(fid, &from_rel_path);
        }
        self.extension_host
            .on_file_changed(to_file_id, &to_rel_path);

        Ok(())
    }

    // ── Ignore / hidden filtering (parity with the scan walker) ────────────────

    /// `true` if `rel_path` is the root `.towerignore` file itself.
    fn is_root_towerignore(rel_path: &RelativePath) -> bool {
        rel_path.as_str() == TOWERIGNORE_FILE_NAME
    }

    /// `true` if `rel_path` must be excluded from the index (hidden OR ignored).
    fn is_excluded(&self, rel_path: &RelativePath) -> bool {
        // Formatter workers use an extension-preserving `.fmt.tmp` infix
        // (`file.fmt.tmp.rs`) as well as a terminal suffix (`file.fmt.tmp`).
        // These files must never reach the format queue again.
        let formatter_temporary = rel_path
            .as_str()
            .rsplit('/')
            .next()
            .is_some_and(|name| name.ends_with(".fmt.tmp") || name.contains(".fmt.tmp."));
        if formatter_temporary {
            return true;
        }
        self.path_exclusion.as_ref().is_none_or(|path_exclusion| {
            !matches!(
                path_exclusion.classify(rel_path),
                Ok(PathExclusionDecision::Allowed)
            )
        })
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /// Whether every path of `event` is in the workspace's `.tower/`
    /// directory (the daemon's database, socket, logs and config): a rename
    /// out of it still counts, as it brings a file into the workspace.
    fn is_runtime_event(&self, event: &WatchEvent) -> bool {
        let is_runtime = |abs: &Path| {
            abs.strip_prefix(&self.root)
                .ok()
                .and_then(|rel| rel.components().next())
                .is_some_and(|first| first.as_os_str() == ".tower")
        };
        match event {
            WatchEvent::Create(path) | WatchEvent::Modify(path) | WatchEvent::Delete(path) => {
                is_runtime(path)
            }
            WatchEvent::Rename { from, to } => is_runtime(from) && is_runtime(to),
        }
    }

    /// Whether every path of `event` is a shadow-write artifact the workspace
    /// does not hold. The handlers ignore those (a delete of one removes
    /// nothing), so the event can skip staging a copy of the workspace.
    fn is_shadow_event(&self, event: &WatchEvent) -> bool {
        let is_shadow = |abs: &Path| {
            self.to_relative(abs).is_some_and(|rel| {
                is_tmp_artifact(&rel)
                    && self
                        .workspace
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .get_by_path(&rel)
                        .is_none()
            })
        };
        match event {
            WatchEvent::Create(path) | WatchEvent::Modify(path) | WatchEvent::Delete(path) => {
                is_shadow(path)
            }
            WatchEvent::Rename { from, to } => is_shadow(from) && is_shadow(to),
        }
    }

    /// Convert an absolute path to a workspace-relative [`RelativePath`].
    ///
    /// Returns `None` if the path is outside the workspace root (UN1/AC5).
    fn to_relative(&self, abs: &Path) -> Option<RelativePath> {
        let rel = abs.strip_prefix(&self.root).ok()?;
        let rel_str = rel.to_str()?;
        // Normalise path separators to forward-slash on all platforms.
        #[cfg(not(windows))]
        let normalised: &str = rel_str;
        #[cfg(windows)]
        let normalised: String = rel_str.replace('\\', "/");
        if normalised.is_empty() {
            return None;
        }
        Some(RelativePath::new(normalised))
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Read filesystem metadata for an absolute path.
///
/// Falls back to default metadata (size=0, mtime=0) on any I/O error so that
/// a race between the OS event and the metadata read never crashes the watcher.
fn read_metadata(abs: &Path) -> FileMetadata {
    match std::fs::metadata(abs) {
        Ok(m) => {
            let modified = m
                .modified()
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| Timestamp(d.as_secs()))
                .unwrap_or(Timestamp(0));
            FileMetadata {
                size: m.len(),
                modified,
                content_hash: None,
            }
        }
        Err(_) => FileMetadata::default(),
    }
}

fn read_identity_metadata(abs: &Path) -> Option<FileMetadata> {
    let bytes = std::fs::read(abs).ok()?;
    let mut metadata = read_metadata(abs);
    metadata.content_hash = Some(scan::content_hash_of(&bytes));
    Some(metadata)
}

struct ArcBufferedEvents(Arc<crate::adapters::daemon::publication::BufferedEvents>);
impl ExtensionHostPort for ArcBufferedEvents {
    fn on_file_indexed(&self, id: crate::domain::FileId, path: &RelativePath) {
        self.0.on_file_indexed(id, path);
    }
    fn on_file_changed(&self, id: crate::domain::FileId, path: &RelativePath) {
        self.0.on_file_changed(id, path);
    }
    fn on_file_deleted(&self, path: &RelativePath) {
        self.0.on_file_deleted(path);
    }
    fn declared_tools(&self) -> Vec<(crate::domain::ExtensionId, extension_protocol::ToolDecl)> {
        Vec::new()
    }
    fn invoke(
        &self,
        name: &str,
        _: serde_json::Value,
        _: &dyn crate::domain::CancellationSignal,
    ) -> Result<serde_json::Value, crate::domain::InvokeError> {
        Err(crate::domain::InvokeError::ToolNotFound(name.to_owned()))
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, RwLock, mpsc};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::adapters::fs::scan::{ScanError, collect_reconciliation_metrics};
    use crate::adapters::in_memory_storage::InMemoryStorage;
    use crate::domain::index::{FileSearch, InvertedIndex};
    use crate::domain::refactor::PathMove;
    use crate::domain::token::Token;
    use crate::domain::workspace::ProjectWorkspace;
    use crate::domain::{ContentHash, FileId, RelativePath, VirtualFile};
    use crate::ports::inbound::{DirectoryEntryKind, SearchUseCase as _};
    use crate::ports::{NoOpExtensionHost, PortError, ReconciliationDelta, StoragePort};
    use crate::test_support::{InMemoryPathExclusion, PathExclusionFixture};

    // ── Test helpers ──────────────────────────────────────────────────────────

    /// An `ExtensionHostPort` that records file lifecycle notifications.
    #[derive(Debug, Default)]
    struct RecordingExtensionHost {
        changed: std::sync::Mutex<Vec<(crate::domain::FileId, RelativePath)>>,
        deleted: std::sync::Mutex<Vec<RelativePath>>,
    }

    impl ExtensionHostPort for RecordingExtensionHost {
        fn on_file_indexed(&self, _id: crate::domain::FileId, _path: &RelativePath) {}
        fn on_file_changed(&self, id: crate::domain::FileId, path: &RelativePath) {
            self.changed.lock().unwrap().push((id, path.clone()));
        }
        fn on_file_deleted(&self, path: &RelativePath) {
            self.deleted.lock().unwrap().push(path.clone());
        }
        fn declared_tools(
            &self,
        ) -> Vec<(crate::domain::ExtensionId, extension_protocol::ToolDecl)> {
            Vec::new()
        }
        fn invoke(
            &self,
            tool_name: &str,
            _params: serde_json::Value,
            _: &dyn crate::domain::CancellationSignal,
        ) -> Result<serde_json::Value, crate::domain::InvokeError> {
            Err(crate::domain::InvokeError::ToolNotFound(
                tool_name.to_owned(),
            ))
        }
    }

    fn make_processor_with_extension_host(
        root: PathBuf,
        host: Box<dyn ExtensionHostPort + Send + Sync>,
    ) -> (
        EventProcessor,
        Arc<RwLock<ProjectWorkspace>>,
        Arc<RwLock<InvertedIndex>>,
    ) {
        let workspace = Arc::new(RwLock::new(ProjectWorkspace::new()));
        let index = Arc::new(RwLock::new(InvertedIndex::new()));
        let storage = Box::new(InMemoryStorage::new());
        let processor = EventProcessor::new(
            root,
            Arc::clone(&workspace),
            Arc::clone(&index),
            storage,
            host,
        );
        (processor, workspace, index)
    }

    fn make_processor(
        root: PathBuf,
    ) -> (
        EventProcessor,
        Arc<RwLock<ProjectWorkspace>>,
        Arc<RwLock<InvertedIndex>>,
    ) {
        make_processor_with_extension_host(root, Box::new(NoOpExtensionHost))
    }

    fn file_move(source: &str, destination: &str) -> PathMove {
        PathMove {
            source: RelativePath::new(source),
            destination: RelativePath::new(destination),
            kind: DirectoryEntryKind::File,
        }
    }

    fn configured_processor(
        root: PathBuf,
        host: Box<dyn ExtensionHostPort + Send + Sync>,
        exclusion: InMemoryPathExclusion,
        coordinator: Arc<RenameCoordinator>,
    ) -> (
        EventProcessor,
        Arc<RwLock<ProjectWorkspace>>,
        Arc<RwLock<InvertedIndex>>,
    ) {
        let (processor, workspace, index) = make_processor_with_extension_host(root, host);
        let processor = processor.with_rename_coordination(
            Arc::new(exclusion),
            coordinator,
            Arc::new(AtomicBool::new(false)),
        );
        (processor, workspace, index)
    }

    #[test]
    fn create_staged_before_native_rename_does_not_resurrect_source() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("old.rs");
        let destination = root.path().join("new.rs");
        std::fs::write(&source, "fn value() {}\n").unwrap();
        let (mut processor, workspace, index) = make_processor(root.path().to_path_buf());
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();

        let (entered, observed) = mpsc::channel();
        let (release, resumed) = mpsc::channel();
        processor.before_commit = Some(Box::new(move || {
            entered.send(()).unwrap();
            resumed.recv_timeout(Duration::from_secs(5)).unwrap();
        }));
        let worker =
            std::thread::spawn(move || processor.process_event(WatchEvent::Create(source)));
        observed.recv_timeout(Duration::from_secs(5)).unwrap();

        // The native mutation owns the workspace lock for both the disk move
        // and the indexed remap. Release the stale watcher read only afterward.
        {
            let mut ws = workspace.write().unwrap();
            std::fs::rename(root.path().join("old.rs"), destination).unwrap();
            ws.remap_paths(&[file_move("old.rs", "new.rs")]).unwrap();
            let id = ws.get_by_path(&RelativePath::new("new.rs")).unwrap();
            let mut idx = index.write().unwrap();
            idx.remove(id);
            idx.insert(id, &tokenize("new.rs"));
        }
        release.send(()).unwrap();
        worker.join().unwrap().unwrap();

        let ws = workspace.read().unwrap();
        assert!(ws.get_by_path(&RelativePath::new("old.rs")).is_none());
        assert!(ws.get_by_path(&RelativePath::new("new.rs")).is_some());
        assert_eq!(ws.snapshot().files.len(), 1);
        let idx = index.read().unwrap();
        assert!(
            FileSearch::new(&idx, &ws)
                .find_file("old")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn stale_delete_and_rename_preserve_source_recreated_by_reindex() {
        for rename in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = root.path().join("old.rs");
            let destination = root.path().join("new.rs");
            std::fs::write(&source, "fn original() {}\n").unwrap();
            let (mut processor, workspace, index) = make_processor(root.path().to_path_buf());
            processor
                .process_event(WatchEvent::Create(source.clone()))
                .unwrap();
            let event = if rename {
                std::fs::rename(&source, &destination).unwrap();
                WatchEvent::Rename {
                    from: source.clone(),
                    to: destination.clone(),
                }
            } else {
                std::fs::remove_file(&source).unwrap();
                WatchEvent::Delete(source.clone())
            };
            let (entered, observed) = mpsc::channel();
            let (release, resumed) = mpsc::channel();
            processor.before_commit = Some(Box::new(move || {
                entered.send(()).unwrap();
                resumed.recv_timeout(Duration::from_secs(5)).unwrap();
            }));
            let worker = std::thread::spawn(move || processor.process_event(event));
            observed.recv_timeout(Duration::from_secs(5)).unwrap();

            // Recreate and reindex while the event retains obsolete disk reads.
            {
                let mut ws = workspace.write().unwrap();
                if rename {
                    std::fs::remove_file(&destination).unwrap();
                }
                std::fs::write(&source, "fn recreated() {}\n").unwrap();
                let id = ws.get_by_path(&RelativePath::new("old.rs")).unwrap();
                ws.update(id, read_identity_metadata(&source).unwrap())
                    .unwrap();
            }
            release.send(()).unwrap();
            worker.join().unwrap().unwrap();

            let ws = workspace.read().unwrap();
            assert_eq!(ws.snapshot().files.len(), 1, "rename={rename}");
            assert!(
                ws.get_by_path(&RelativePath::new("old.rs")).is_some(),
                "rename={rename}"
            );
            assert!(
                ws.get_by_path(&RelativePath::new("new.rs")).is_none(),
                "rename={rename}"
            );
            assert_eq!(
                FileSearch::new(&index.read().unwrap(), &ws)
                    .find_file("old")
                    .unwrap()
                    .len(),
                1
            );
        }
    }

    #[test]
    fn staging_does_not_hold_publication_gate_and_retries_concurrent_commits() {
        struct BlockOnce {
            entered: mpsc::Sender<()>,
            release: Mutex<mpsc::Receiver<()>>,
            blocked: AtomicBool,
        }
        impl DocumentSyncPort for BlockOnce {
            fn serves(&self, _: &RelativePath) -> bool {
                true
            }
            fn document_opened(&self, _: &RelativePath, _: &str) {
                if !self.blocked.swap(true, std::sync::atomic::Ordering::AcqRel) {
                    self.entered.send(()).unwrap();
                    self.release
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(2))
                        .unwrap();
                }
            }
            fn document_changed(&self, _: &RelativePath, _: &str) {}
            fn document_closed(&self, _: &RelativePath) {}
        }
        let root = tempfile::tempdir().unwrap();
        let (storage, ws, idx) =
            crate::adapters::SledStorageAdapter::open(&root.path().join(".tower/db")).unwrap();
        let workspace = Arc::new(RwLock::new(ws));
        let index = Arc::new(RwLock::new(idx));
        let publisher = Arc::new(crate::adapters::daemon::CommittedEventPublisher::new(1));
        let (entered, observed) = mpsc::channel();
        let (release, resumed) = mpsc::channel();
        let mut first = EventProcessor::new(
            root.path().to_path_buf(),
            Arc::clone(&workspace),
            Arc::clone(&index),
            Box::new(storage.try_clone()),
            Box::new(NoOpExtensionHost),
        )
        .with_publication(Some(Arc::clone(&publisher)))
        .with_document_sync(
            Arc::new(BlockOnce {
                entered,
                release: Mutex::new(resumed),
                blocked: AtomicBool::new(false),
            }),
            Arc::new(Mutex::new(HashMap::new())),
        );
        let mut second = EventProcessor::new(
            root.path().to_path_buf(),
            Arc::clone(&workspace),
            Arc::clone(&index),
            Box::new(storage),
            Box::new(NoOpExtensionHost),
        )
        .with_publication(Some(Arc::clone(&publisher)));
        let first_path = root.path().join("first.rs");
        let second_path = root.path().join("second.rs");
        std::fs::write(&first_path, "fn first() {}").unwrap();
        std::fs::write(&second_path, "fn second() {}").unwrap();
        let worker =
            std::thread::spawn(move || first.process_event(WatchEvent::Create(first_path)));
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        let (committed, result) = mpsc::channel();
        let other = std::thread::spawn(move || {
            let result = second.process_event(WatchEvent::Create(second_path));
            committed.send(result).unwrap();
        });
        let concurrent = result.recv_timeout(Duration::from_secs(1));
        release.send(()).unwrap();
        worker.join().unwrap().unwrap();
        other.join().unwrap();
        concurrent
            .expect("another commit must finish while staging is blocked")
            .unwrap();
        let snapshot = workspace.read().unwrap().snapshot();
        assert_eq!(snapshot.files.len(), 2, "retry preserves both commits");
        assert_eq!(publisher.capture_cut().unwrap().sequence, 2);
    }

    #[test]
    #[ignore = "manual real-storage publication contention evidence"]
    fn publication_contention_evidence_on_real_storage() {
        let root = tempfile::tempdir().unwrap();
        for n in 0..1396 {
            std::fs::write(root.path().join(format!("file{n}.rs")), "fn seed() {}\n").unwrap();
        }
        let (storage, ws, idx) =
            crate::adapters::SledStorageAdapter::open(&root.path().join(".tower/db")).unwrap();
        let workspace = Arc::new(RwLock::new(ws));
        let index = Arc::new(RwLock::new(idx));
        let publisher = Arc::new(crate::adapters::daemon::CommittedEventPublisher::new(1));
        let mut first = EventProcessor::new(
            root.path().to_path_buf(),
            Arc::clone(&workspace),
            Arc::clone(&index),
            Box::new(storage.try_clone()),
            Box::new(NoOpExtensionHost),
        )
        .with_publication(Some(Arc::clone(&publisher)));
        assert_eq!(first.reconcile_workspace().unwrap().added, 1396);
        let mut second = EventProcessor::new(
            root.path().to_path_buf(),
            Arc::clone(&workspace),
            Arc::clone(&index),
            Box::new(storage),
            Box::new(NoOpExtensionHost),
        )
        .with_publication(Some(Arc::clone(&publisher)));
        let baseline = publisher.metrics();
        let started = Instant::now();
        let root_path = root.path();
        std::thread::scope(|scope| {
            for (processor, offset) in [(&mut first, 0), (&mut second, 32)] {
                scope.spawn(move || {
                    for n in offset..offset + 32 {
                        let path = root_path.join(format!("file{n}.rs"));
                        std::fs::write(&path, format!("fn changed_{n}() {{}}\n")).unwrap();
                        processor.process_event(WatchEvent::Modify(path)).unwrap();
                    }
                });
            }
        });
        assert_eq!(workspace.read().unwrap().snapshot().files.len(), 1396);
        assert_eq!(publisher.capture_cut().unwrap().sequence, 65);
        let metrics = publisher.metrics();
        let evidence = serde_json::json!({"files":1396,"concurrent_producers":2,"successful_changes":64,"elapsed_ms":started.elapsed().as_millis(),"baseline":baseline,"final":metrics});
        let encoded = serde_json::to_vec_pretty(&evidence).unwrap();
        assert!(encoded.len() < 4096);
        assert!(!String::from_utf8_lossy(&encoded).contains(root.path().to_str().unwrap()));
        let destination = std::env::var_os("TOWER_COMMIT_EVIDENCE")
            .expect("set TOWER_COMMIT_EVIDENCE to an absolute artifact path");
        assert!(std::path::Path::new(&destination).is_absolute());
        std::fs::write(destination, encoded).unwrap();
        eprintln!("{evidence}");
    }

    #[test]
    fn engine_owned_rename_uses_shared_workspace_path_exclusion() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let excluded = root.join("src/private.rs");
        std::fs::create_dir_all(excluded.parent().unwrap()).unwrap();
        std::fs::write(&excluded, b"secret").unwrap();
        let fixture = PathExclusionFixture {
            files: vec![(
                RelativePath::new("src/.towerignore"),
                b"private.rs\n".to_vec(),
            )],
            directories: Vec::new(),
        };
        let coordinator = Arc::new(RenameCoordinator::default());
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(NoOpExtensionHost),
            InMemoryPathExclusion::new(fixture),
            coordinator,
        );

        processor
            .process_event(WatchEvent::Create(excluded))
            .unwrap();

        assert!(workspace.read().unwrap().snapshot().files.is_empty());
    }

    #[test]
    fn engine_owned_rename_exact_native_pair_is_consumed_once_without_duplicate_notification() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        std::fs::write(&source, b"fn renamed() {}").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let coordinator = Arc::new(RenameCoordinator::default());
        coordinator.set_watcher_active(true);
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(ArcExtHost(Arc::clone(&recording))),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        std::fs::rename(&source, &destination).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source.clone(),
                to: destination.clone(),
            })
            .unwrap();
        recording.changed.lock().unwrap().clear();

        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let committed = {
            let workspace = workspace.read().unwrap();
            let id = workspace.get_by_path(&RelativePath::new("new.rs")).unwrap();
            workspace.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);

        processor
            .process_event(WatchEvent::Rename {
                from: source.clone(),
                to: destination.clone(),
            })
            .unwrap();
        assert!(recording.changed.lock().unwrap().is_empty());

        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: destination,
            })
            .unwrap();
        assert_eq!(recording.changed.lock().unwrap().len(), 1);
    }

    #[test]
    fn engine_owned_rename_does_not_consume_external_pair_with_different_destination_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        std::fs::write(&source, b"original").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let coordinator = Arc::new(RenameCoordinator::default());
        coordinator.set_watcher_active(true);
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(ArcExtHost(Arc::clone(&recording))),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        std::fs::rename(&source, &destination).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source.clone(),
                to: destination.clone(),
            })
            .unwrap();

        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let committed = {
            let workspace = workspace.read().unwrap();
            let id = workspace.get_by_path(&RelativePath::new("new.rs")).unwrap();
            workspace.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);
        recording.changed.lock().unwrap().clear();

        std::fs::write(&source, b"different external contents").unwrap();
        std::fs::rename(&source, &destination).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: destination,
            })
            .unwrap();

        assert_eq!(recording.changed.lock().unwrap().len(), 1);
        let workspace = workspace.read().unwrap();
        let id = workspace.get_by_path(&RelativePath::new("new.rs")).unwrap();
        assert_eq!(workspace.get(id).unwrap().size, 27);
    }

    #[test]
    fn engine_owned_rename_decomposed_event_waits_then_reconciles_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let destination = root.join("new.rs");
        std::fs::write(&destination, b"fn renamed() {}").unwrap();
        let coordinator = Arc::new(RenameCoordinator::default());
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        guard.commit(&[crate::test_support::make_virtual_file(0, 0, "new.rs")]);
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(NoOpExtensionHost),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        let (entered_tx, entered_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            entered_tx.send(()).unwrap();
            let result = processor.process_event(WatchEvent::Create(destination));
            done_tx.send(result).unwrap();
        });
        entered_rx.recv().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_millis(100)).is_err());

        drop(guard);
        done_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("decomposed event did not resume after commit release")
            .unwrap();
        worker.join().unwrap();
        assert!(
            workspace
                .read()
                .unwrap()
                .get_by_path(&RelativePath::new("new.rs"))
                .is_some()
        );
    }

    #[test]
    fn engine_owned_rename_completes_with_inactive_watcher_and_reconciles_external_pair() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        std::fs::write(&source, b"x").unwrap();
        let coordinator = Arc::new(RenameCoordinator::default());
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(NoOpExtensionHost),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        guard.commit(&[crate::test_support::make_virtual_file(0, 0, "new.rs")]);
        drop(guard);
        std::fs::rename(&source, &destination).unwrap();

        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: destination,
            })
            .unwrap();

        assert!(
            workspace
                .read()
                .unwrap()
                .get_by_path(&RelativePath::new("new.rs"))
                .is_some()
        );
    }

    #[test]
    fn engine_owned_rename_keeps_unrelated_external_events_reconciling() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let unrelated = root.join("external.rs");
        std::fs::write(&unrelated, b"external").unwrap();
        let coordinator = Arc::new(RenameCoordinator::default());
        let _guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(NoOpExtensionHost),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            coordinator,
        );

        processor
            .process_event(WatchEvent::Create(unrelated))
            .unwrap();

        assert!(
            workspace
                .read()
                .unwrap()
                .get_by_path(&RelativePath::new("external.rs"))
                .is_some()
        );
    }

    #[test]
    fn engine_owned_rename_cancellation_returns_without_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let coordinator = Arc::new(RenameCoordinator::default());
        let _guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let cancelled = Arc::new(AtomicBool::new(true));
        let (processor, workspace, index) = make_processor(root);
        let _processor = processor.with_rename_coordination(
            Arc::new(InMemoryPathExclusion::new(PathExclusionFixture::default())),
            Arc::clone(&coordinator),
            Arc::clone(&cancelled),
        );

        let result = coordinator.wait_for_path(&RelativePath::new("new.rs"), &cancelled);
        assert_eq!(
            result,
            Err(crate::adapters::watcher::RenameCoordinationError::Cancelled)
        );
        assert!(workspace.read().unwrap().snapshot().files.is_empty());
        assert!(
            workspace.try_write().is_ok(),
            "cancellation must not retain the workspace lock"
        );
        assert!(
            index.try_write().is_ok(),
            "cancellation must not retain the index lock"
        );
    }

    #[test]
    fn engine_owned_rename_retained_echo_allows_later_source_recreation_and_destination_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        std::fs::write(&source, b"old").unwrap();
        let coordinator = Arc::new(RenameCoordinator::default());
        coordinator.set_watcher_active(true);
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(NoOpExtensionHost),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        std::fs::rename(&source, &destination).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source.clone(),
                to: destination.clone(),
            })
            .unwrap();
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let committed = {
            let workspace = workspace.read().unwrap();
            let id = workspace.get_by_path(&RelativePath::new("new.rs")).unwrap();
            workspace.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);

        std::fs::write(&source, b"recreated").unwrap();
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        std::fs::remove_file(&destination).unwrap();
        processor
            .process_event(WatchEvent::Delete(destination.clone()))
            .unwrap();

        // The original native rename notification can arrive after both external
        // changes (or a full reindex). It must not delete the recreated source.
        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: destination,
            })
            .unwrap();

        let workspace = workspace.read().unwrap();
        assert!(
            workspace
                .get_by_path(&RelativePath::new("old.rs"))
                .is_some()
        );
        assert!(
            workspace
                .get_by_path(&RelativePath::new("new.rs"))
                .is_none()
        );
    }

    #[test]
    fn engine_owned_rename_expired_echo_reconciles_as_external_event() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        std::fs::write(&source, b"old").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let coordinator = Arc::new(RenameCoordinator::default());
        coordinator.set_watcher_active(true);
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(ArcExtHost(Arc::clone(&recording))),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        std::fs::rename(&source, &destination).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source.clone(),
                to: destination.clone(),
            })
            .unwrap();
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let committed = {
            let workspace = workspace.read().unwrap();
            let id = workspace.get_by_path(&RelativePath::new("new.rs")).unwrap();
            workspace.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);
        recording.changed.lock().unwrap().clear();

        assert_eq!(
            coordinator.classify_event_at(
                &RelativePath::new("old.rs"),
                &RelativePath::new("new.rs"),
                Instant::now() + Duration::from_secs(2),
            ),
            Ok(crate::adapters::watcher::RenameEventDisposition::External)
        );
        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: destination,
            })
            .unwrap();

        assert_eq!(recording.changed.lock().unwrap().len(), 1);
    }

    #[test]
    fn engine_owned_rename_evicted_echo_reconciles_as_external_event() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        std::fs::write(&source, b"old").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let coordinator = Arc::new(RenameCoordinator::default());
        coordinator.set_watcher_active(true);
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(ArcExtHost(Arc::clone(&recording))),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        std::fs::rename(&source, &destination).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source.clone(),
                to: destination.clone(),
            })
            .unwrap();
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        let committed = {
            let workspace = workspace.read().unwrap();
            let id = workspace.get_by_path(&RelativePath::new("new.rs")).unwrap();
            workspace.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);
        for index in 0..1_024 {
            let mut guard = coordinator
                .register_engine_owned(&[file_move(
                    &format!("old-{index}.rs"),
                    &format!("new-{index}.rs"),
                )])
                .unwrap();
            guard.commit(&[crate::test_support::make_virtual_file(
                index + 1,
                0,
                &format!("new-{index}.rs"),
            )]);
            drop(guard);
        }
        recording.changed.lock().unwrap().clear();

        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: destination,
            })
            .unwrap();

        assert_eq!(recording.changed.lock().unwrap().len(), 1);
    }

    #[test]
    fn engine_owned_rename_preserves_decomposed_missing_delete_and_duplicate_create_idempotence() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let destination = root.join("new.rs");
        std::fs::write(&destination, b"new").unwrap();
        let coordinator = Arc::new(RenameCoordinator::default());
        let (mut processor, workspace, _) = configured_processor(
            root.clone(),
            Box::new(NoOpExtensionHost),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        guard.commit(&[crate::test_support::make_virtual_file(0, 0, "new.rs")]);
        drop(guard);

        processor
            .process_event(WatchEvent::Delete(root.join("old.rs")))
            .unwrap();
        processor
            .process_event(WatchEvent::Create(destination.clone()))
            .unwrap();
        processor
            .process_event(WatchEvent::Create(destination))
            .unwrap();

        assert_eq!(workspace.read().unwrap().snapshot().files.len(), 1);
        assert!(
            workspace
                .read()
                .unwrap()
                .get_by_path(&RelativePath::new("new.rs"))
                .is_some()
        );
    }

    #[test]
    fn engine_owned_rename_preserves_missing_modify_delete_and_formatter_temp_suppression() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let tracked = root.join("tracked.rs");
        let formatter_temp = root.join("tracked.rs.fmt.tmp");
        std::fs::write(&tracked, b"x").unwrap();
        std::fs::write(&formatter_temp, b"formatted").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let coordinator = Arc::new(RenameCoordinator::default());
        let (mut processor, workspace, _) = configured_processor(
            root,
            Box::new(ArcExtHost(Arc::clone(&recording))),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            coordinator,
        );
        processor
            .process_event(WatchEvent::Create(tracked.clone()))
            .unwrap();
        recording.changed.lock().unwrap().clear();
        std::fs::remove_file(&tracked).unwrap();

        processor
            .process_event(WatchEvent::Modify(tracked))
            .unwrap();
        processor
            .process_event(WatchEvent::Create(formatter_temp))
            .unwrap();

        assert!(workspace.read().unwrap().snapshot().files.is_empty());
        assert_eq!(
            recording.deleted.lock().unwrap().as_slice(),
            &[RelativePath::new("tracked.rs")]
        );
        assert!(recording.changed.lock().unwrap().is_empty());
    }

    #[test]
    fn journal_watcher_failure_keeps_committed_snapshot_and_watermark_unchanged() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("failed.rs");
        std::fs::write(&path, "pub fn failed() {}\n").unwrap();
        let workspace = Arc::new(RwLock::new(ProjectWorkspace::new()));
        let index = Arc::new(RwLock::new(InvertedIndex::new()));
        let mut storage = InMemoryStorage::new();
        storage.fail_next_reconciliation_before_commit_for_test();
        let publisher = Arc::new(crate::adapters::daemon::CommittedEventPublisher::new(11));
        let mut processor = EventProcessor::new(
            directory.path().to_path_buf(),
            Arc::clone(&workspace),
            Arc::clone(&index),
            Box::new(storage),
            Box::new(NoOpExtensionHost),
        )
        .with_publication(Some(Arc::clone(&publisher)));
        assert!(
            processor
                .process_event(WatchEvent::Create(path.clone()))
                .is_err()
        );
        assert!(workspace.read().unwrap().snapshot().files.is_empty());
        assert_eq!(publisher.capture_cut().unwrap().sequence, 0);
        assert_eq!(*index.read().unwrap(), InvertedIndex::new());
        processor
            .process_event(WatchEvent::Create(path.clone()))
            .unwrap();
        assert_eq!(workspace.read().unwrap().snapshot().files.len(), 1);
        assert_eq!(publisher.capture_cut().unwrap().sequence, 1);
        // Duplicate OS notifications do not create duplicate committed events.
        processor
            .process_event(WatchEvent::Modify(path.clone()))
            .unwrap();
        assert_eq!(publisher.capture_cut().unwrap().sequence, 1);
        std::fs::remove_file(&path).unwrap();
        processor
            .process_event(WatchEvent::Delete(path.clone()))
            .unwrap();
        processor.process_event(WatchEvent::Create(path)).unwrap();
        assert!(workspace.read().unwrap().snapshot().files.is_empty());
        assert_eq!(publisher.capture_cut().unwrap().sequence, 2);
    }

    /// The path index the workspace's files make.
    fn path_index_of(workspace: &ProjectWorkspace) -> InvertedIndex {
        let mut index = InvertedIndex::new();
        for file in workspace.snapshot().files {
            index.insert(file.id, &tokenize(file.path.as_str()));
        }
        index
    }

    /// After every committed event the live index is exactly the path index
    /// of the live workspace, whatever the event did.
    #[test]
    fn committed_index_is_the_path_index_of_the_committed_workspace() {
        let root = tempfile::tempdir().unwrap();
        let (mut processor, _) = counting_processor(root.path());
        let at = |name: &str| root.path().join(name);
        std::fs::write(at("alpha.rs"), "fn a() {}").unwrap();
        std::fs::write(at("beta_client.rs"), "fn b() {}").unwrap();
        let mut steps: Vec<Box<dyn FnOnce() -> WatchEvent>> = vec![
            Box::new(|| WatchEvent::Create(at("alpha.rs"))),
            Box::new(|| WatchEvent::Create(at("beta_client.rs"))),
            Box::new(|| {
                std::fs::write(at("alpha.rs"), "fn a() { 1 }").unwrap();
                WatchEvent::Modify(at("alpha.rs"))
            }),
            Box::new(|| {
                std::fs::rename(at("alpha.rs"), at("gamma_server.rs")).unwrap();
                WatchEvent::Rename {
                    from: at("alpha.rs"),
                    to: at("gamma_server.rs"),
                }
            }),
            Box::new(|| {
                std::fs::remove_file(at("beta_client.rs")).unwrap();
                WatchEvent::Delete(at("beta_client.rs"))
            }),
            Box::new(|| {
                std::fs::write(at("beta_client.rs"), "fn again() {}").unwrap();
                WatchEvent::Create(at("beta_client.rs"))
            }),
        ];
        for step in steps.drain(..) {
            processor.process_event(step()).unwrap();
            let workspace = processor.workspace.read().unwrap();
            assert_eq!(*processor.index.read().unwrap(), path_index_of(&workspace));
        }
        assert_eq!(
            processor.workspace.read().unwrap().snapshot().files.len(),
            2
        );
    }

    /// A processor publishing its commits, over storage counting the deltas
    /// it is asked to write.
    fn counting_processor(root: &Path) -> (EventProcessor, Arc<Mutex<ReconciliationCalls>>) {
        let calls = Arc::new(Mutex::new(ReconciliationCalls::default()));
        let storage = CountingFailureStorage {
            inner: InMemoryStorage::new(),
            calls: Arc::clone(&calls),
        };
        let processor = EventProcessor::new(
            root.to_path_buf(),
            Arc::new(RwLock::new(ProjectWorkspace::new())),
            Arc::new(RwLock::new(InvertedIndex::new())),
            Box::new(storage),
            Box::new(NoOpExtensionHost),
        )
        .with_publication(Some(Arc::new(
            crate::adapters::daemon::CommittedEventPublisher::new(1),
        )));
        (processor, calls)
    }

    /// The daemon's own runtime files (its Sled database, socket, logs)
    /// change all the time and are never indexed: their events are dropped
    /// before any work, or each write to the database would make another.
    #[test]
    fn drops_events_of_its_own_runtime_directory() {
        let root = tempfile::tempdir().unwrap();
        let db = root.path().join(".tower/db/db");
        std::fs::create_dir_all(db.parent().unwrap()).unwrap();
        std::fs::write(&db, b"x").unwrap();
        let (mut processor, calls) = counting_processor(root.path());
        processor
            .process_event(WatchEvent::Modify(db.clone()))
            .unwrap();
        processor.process_event(WatchEvent::Create(db)).unwrap();
        assert_eq!(calls.lock().unwrap().attempts, 0);
    }

    /// An event that changes nothing (a hidden file never indexed) writes
    /// nothing to storage.
    #[test]
    fn writes_nothing_for_an_event_that_changes_nothing() {
        let root = tempfile::tempdir().unwrap();
        let hidden = root.path().join(".env");
        std::fs::write(&hidden, b"x").unwrap();
        let (mut processor, calls) = counting_processor(root.path());
        processor.process_event(WatchEvent::Modify(hidden)).unwrap();
        assert_eq!(calls.lock().unwrap().attempts, 0);
        // A real change is still written.
        let source = root.path().join("lib.rs");
        std::fs::write(&source, b"fn f() {}").unwrap();
        processor.process_event(WatchEvent::Create(source)).unwrap();
        assert_eq!(calls.lock().unwrap().attempts, 1);
    }

    /// Atomic writes make three events on their shadow files for one on the
    /// real path. The shadow-only ones change nothing, so they are dropped
    /// before staging a copy of the workspace; the rename onto the real path
    /// and a rename of a real file onto a shadow name are still processed.
    #[test]
    fn drops_events_that_only_touch_unindexed_shadow_files() {
        let holds = |processor: &EventProcessor, path: &RelativePath| {
            processor
                .workspace
                .read()
                .unwrap()
                .get_by_path(path)
                .is_some()
        };
        let root = tempfile::tempdir().unwrap();
        let shadow = root.path().join("lib.rs.tmp_write");
        let inner = root.path().join("lib.rs.tmp_write.~tmp");
        let source = root.path().join("lib.rs");
        std::fs::write(&shadow, b"fn f() {}").unwrap();
        let (mut processor, _) = counting_processor(root.path());
        for event in [
            WatchEvent::Create(inner.clone()),
            WatchEvent::Modify(inner.clone()),
            WatchEvent::Rename {
                from: inner.clone(),
                to: shadow.clone(),
            },
            WatchEvent::Delete(inner),
        ] {
            processor.process_event(event).unwrap();
        }
        assert_eq!(processor.stagings, 0);

        std::fs::rename(&shadow, &source).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: shadow,
                to: source.clone(),
            })
            .unwrap();
        let path = RelativePath::new("lib.rs");
        assert!(holds(&processor, &path));

        let moved = root.path().join("lib.rs.~tmp");
        std::fs::rename(&source, &moved).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: source,
                to: moved,
            })
            .unwrap();
        assert!(!holds(&processor, &path));
        assert_eq!(processor.stagings, 2);

        // A shadow name the workspace does hold is still removed.
        let held = RelativePath::new("held.rs.~tmp");
        processor
            .workspace
            .write()
            .unwrap()
            .insert(held.clone(), FileMetadata::default())
            .unwrap();
        processor
            .process_event(WatchEvent::Delete(root.path().join("held.rs.~tmp")))
            .unwrap();
        assert!(!holds(&processor, &held));
    }

    #[derive(Debug, Default, PartialEq, Eq)]
    struct ReconciliationCalls {
        attempts: usize,
        additions: Vec<usize>,
        removals: Vec<usize>,
    }

    struct CountingFailureStorage {
        inner: InMemoryStorage,
        calls: Arc<Mutex<ReconciliationCalls>>,
    }

    impl StoragePort for CountingFailureStorage {
        fn apply_reconciliation_delta(
            &mut self,
            delta: &ReconciliationDelta,
        ) -> Result<(), PortError> {
            let mut calls = self.calls.lock().unwrap();
            calls.attempts += 1;
            calls.additions.push(delta.additions.len());
            calls.removals.push(delta.removals.len());
            drop(calls);
            self.inner.apply_reconciliation_delta(delta)
        }

        fn get(&self, id: FileId) -> Result<VirtualFile, PortError> {
            self.inner.get(id)
        }

        fn put(&mut self, file: VirtualFile) -> Result<(), PortError> {
            self.inner.put(file)
        }

        fn put_batch(&mut self, files: &[VirtualFile]) -> Result<(), PortError> {
            self.inner.put_batch(files)
        }

        fn delete(&mut self, id: FileId) -> Result<(), PortError> {
            self.inner.delete(id)
        }

        fn put_blob(&mut self, hash: ContentHash, bytes: Vec<u8>) -> Result<(), PortError> {
            self.inner.put_blob(hash, bytes)
        }

        fn get_blob(&self, hash: &ContentHash) -> Result<Vec<u8>, PortError> {
            self.inner.get_blob(hash)
        }

        fn mark_scan_complete(&mut self) -> Result<(), PortError> {
            self.inner.mark_scan_complete()
        }

        fn is_scan_complete(&self) -> Result<bool, PortError> {
            self.inner.is_scan_complete()
        }
    }

    #[test]
    fn catch_up_uses_authoritative_reconciliation_contract() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::write(root.join("survivor.rs"), b"fn survivor() {}").unwrap();
        std::fs::write(root.join("addition.rs"), b"fn addition() {}").unwrap();

        let workspace = Arc::new(RwLock::new(ProjectWorkspace::new()));
        let index = Arc::new(RwLock::new(InvertedIndex::new()));
        let survivor_path = RelativePath::new("survivor.rs");
        let stale_path = RelativePath::new("stale.rs");
        let survivor_id = workspace
            .write()
            .unwrap()
            .insert(survivor_path.clone(), FileMetadata::default())
            .unwrap();
        let stale_id = workspace
            .write()
            .unwrap()
            .insert(stale_path.clone(), FileMetadata::default())
            .unwrap();
        index
            .write()
            .unwrap()
            .insert(survivor_id, &tokenize(survivor_path.as_str()));
        index
            .write()
            .unwrap()
            .insert(stale_id, &tokenize(stale_path.as_str()));
        let (survivor, stale) = {
            let workspace = workspace.read().unwrap();
            (
                workspace.get(survivor_id).unwrap().clone(),
                workspace.get(stale_id).unwrap().clone(),
            )
        };
        let workspace_before = workspace.read().unwrap().snapshot();

        let calls = Arc::new(Mutex::new(ReconciliationCalls::default()));
        let mut inner = InMemoryStorage::new();
        inner.put(survivor).unwrap();
        inner.put(stale).unwrap();
        inner.fail_next_reconciliation_before_commit_for_test();
        let storage = CountingFailureStorage {
            inner,
            calls: Arc::clone(&calls),
        };
        let mut processor = EventProcessor::new(
            root,
            Arc::clone(&workspace),
            Arc::clone(&index),
            Box::new(storage),
            Box::new(NoOpExtensionHost),
        );

        let (failure, failure_metrics) =
            collect_reconciliation_metrics(|| processor.reconcile_workspace());
        assert!(matches!(
            failure,
            Err(ScanError::Persistence {
                operation: "apply_reconciliation_delta",
                source: PortError::ReconciliationFailed {
                    operation: "apply_reconciliation_delta",
                    ..
                }
            })
        ));
        let workspace_after_failure = workspace.read().unwrap().snapshot();
        assert_eq!(workspace_after_failure.files, workspace_before.files);
        assert_eq!(
            workspace_after_failure.slot_generations,
            workspace_before.slot_generations
        );
        assert_eq!(
            workspace_after_failure.free_slots,
            workspace_before.free_slots
        );
        assert_eq!(
            index.read().unwrap().posting_count(&Token::new("survivor")),
            1
        );
        assert_eq!(
            index.read().unwrap().posting_count(&Token::new("addition")),
            0
        );
        assert_eq!(index.read().unwrap().posting_count(&Token::new("stale")), 1);
        assert_eq!(failure_metrics.content_reads, 1);
        assert_eq!(failure_metrics.file_record_rewrites, 0);

        let (retry, retry_metrics) =
            collect_reconciliation_metrics(|| processor.reconcile_workspace());
        assert_eq!(
            retry.unwrap(),
            crate::adapters::fs::scan::ReconciliationReport {
                added: 1,
                removed: 1,
                unchanged: 1,
            }
        );
        assert_eq!(retry_metrics.content_reads, 1);
        assert_eq!(retry_metrics.file_record_rewrites, 0);
        assert_eq!(
            workspace
                .read()
                .unwrap()
                .snapshot()
                .files
                .into_iter()
                .map(|file| file.path)
                .collect::<std::collections::BTreeSet<_>>(),
            [RelativePath::new("addition.rs"), survivor_path]
                .into_iter()
                .collect()
        );
        assert_eq!(
            index.read().unwrap().posting_count(&Token::new("survivor")),
            1
        );
        assert_eq!(
            index.read().unwrap().posting_count(&Token::new("addition")),
            1
        );
        assert_eq!(index.read().unwrap().posting_count(&Token::new("stale")), 0);
        assert_eq!(
            *calls.lock().unwrap(),
            ReconciliationCalls {
                attempts: 2,
                additions: vec![1, 1],
                removals: vec![1, 1],
            }
        );
    }

    // ── Document-sync wiring (spec 14b) ───────────────────────────────────────

    /// Records the document-sync calls the processor makes, for `.rs` files only.
    #[derive(Default)]
    struct RecordingDocSync {
        opened: Mutex<Vec<String>>,
        changed: Mutex<Vec<String>>,
        closed: Mutex<Vec<String>>,
    }

    impl DocumentSyncPort for RecordingDocSync {
        fn serves(&self, path: &RelativePath) -> bool {
            path.as_str().ends_with(".rs")
        }
        fn document_opened(&self, path: &RelativePath, _text: &str) {
            self.opened.lock().unwrap().push(path.as_str().to_owned());
        }
        fn document_changed(&self, path: &RelativePath, _text: &str) {
            self.changed.lock().unwrap().push(path.as_str().to_owned());
        }
        fn document_closed(&self, path: &RelativePath) {
            self.closed.lock().unwrap().push(path.as_str().to_owned());
        }
    }

    fn make_processor_with_doc_sync(
        root: PathBuf,
        doc_sync: Arc<dyn DocumentSyncPort + Send + Sync>,
        echo_set: Arc<Mutex<HashMap<String, ()>>>,
    ) -> EventProcessor {
        let workspace = Arc::new(RwLock::new(ProjectWorkspace::new()));
        let index = Arc::new(RwLock::new(InvertedIndex::new()));
        let storage = Box::new(InMemoryStorage::new());
        EventProcessor::new(root, workspace, index, storage, Box::new(NoOpExtensionHost))
            .with_document_sync(doc_sync, echo_set)
    }

    /// EV1: a Create for a served file opens it on the server.
    #[test]
    fn create_opens_document_on_server() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file = root.join("a.rs");
        std::fs::write(&file, b"fn main() {}").unwrap();

        let sync = Arc::new(RecordingDocSync::default());
        let echo: Arc<Mutex<HashMap<String, ()>>> = Arc::new(Mutex::new(HashMap::new()));
        let mut proc = make_processor_with_doc_sync(root, Arc::clone(&sync) as _, echo);

        proc.process_event(WatchEvent::Create(file)).unwrap();

        assert_eq!(*sync.opened.lock().unwrap(), vec!["a.rs".to_owned()]);
    }

    /// AC5/EV1: a Modify pushes the new content as `didChange`.
    #[test]
    fn modify_syncs_changed_content() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file = root.join("a.rs");
        std::fs::write(&file, b"fn main() {}").unwrap();

        let sync = Arc::new(RecordingDocSync::default());
        let echo: Arc<Mutex<HashMap<String, ()>>> = Arc::new(Mutex::new(HashMap::new()));
        let mut proc = make_processor_with_doc_sync(root, Arc::clone(&sync) as _, echo);

        proc.process_event(WatchEvent::Create(file.clone()))
            .unwrap();
        std::fs::write(&file, b"fn main() { let x = 1; }").unwrap();
        proc.process_event(WatchEvent::Modify(file)).unwrap();

        assert_eq!(*sync.changed.lock().unwrap(), vec!["a.rs".to_owned()]);
    }

    /// AC6/UN1: a Modify for a path in the echo set is NOT synced.
    #[test]
    fn echo_suppressed_modify_does_not_sync() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file = root.join("a.rs");
        std::fs::write(&file, b"fn main() {}").unwrap();

        let sync = Arc::new(RecordingDocSync::default());
        let echo: Arc<Mutex<HashMap<String, ()>>> = Arc::new(Mutex::new(HashMap::new()));
        echo.lock().unwrap().insert("a.rs".to_owned(), ());
        let mut proc = make_processor_with_doc_sync(root, Arc::clone(&sync) as _, echo);

        proc.process_event(WatchEvent::Create(file.clone()))
            .unwrap();
        std::fs::write(&file, b"fn main() { let x = 1; }").unwrap();
        proc.process_event(WatchEvent::Modify(file)).unwrap();

        assert!(
            sync.changed.lock().unwrap().is_empty(),
            "formatter-echo Modify must not emit a document_changed"
        );
    }

    /// A Delete closes the document on the server.
    #[test]
    fn delete_closes_document_on_server() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file = root.join("a.rs");
        std::fs::write(&file, b"fn main() {}").unwrap();

        let sync = Arc::new(RecordingDocSync::default());
        let echo: Arc<Mutex<HashMap<String, ()>>> = Arc::new(Mutex::new(HashMap::new()));
        let mut proc = make_processor_with_doc_sync(root, Arc::clone(&sync) as _, echo);

        proc.process_event(WatchEvent::Create(file.clone()))
            .unwrap();
        std::fs::remove_file(&file).unwrap();
        proc.process_event(WatchEvent::Delete(file)).unwrap();

        assert_eq!(*sync.closed.lock().unwrap(), vec!["a.rs".to_owned()]);
    }

    /// A file whose language has no server (`serves` false) is never synced.
    #[test]
    fn unserved_extension_is_not_synced() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file = root.join("notes.md");
        std::fs::write(&file, b"# hi").unwrap();

        let sync = Arc::new(RecordingDocSync::default());
        let echo: Arc<Mutex<HashMap<String, ()>>> = Arc::new(Mutex::new(HashMap::new()));
        let mut proc = make_processor_with_doc_sync(root, Arc::clone(&sync) as _, echo);

        proc.process_event(WatchEvent::Create(file)).unwrap();

        assert!(sync.opened.lock().unwrap().is_empty());
    }

    /// Helper: run `find_file` against current index+workspace state.
    fn find_file(
        ws: &Arc<RwLock<ProjectWorkspace>>,
        idx: &Arc<RwLock<InvertedIndex>>,
        query: &str,
    ) -> Vec<RelativePath> {
        use crate::domain::index::FileSearch;
        use crate::ports::inbound::SearchUseCase as _;
        let ws_guard = ws.read().unwrap();
        let idx_guard = idx.read().unwrap();
        FileSearch::new(&idx_guard, &ws_guard)
            .find_file(query)
            .unwrap()
    }

    // ── TDD step 1/2: Create → searchable ─────────────────────────────────────

    /// AC1: After a Create event, find_file returns the new file.
    #[test]
    fn create_event_makes_file_searchable() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();

        // Create an actual file so read_metadata does not fall back to default.
        let file_path = root.join("src").join("http_client.rs");
        std::fs::create_dir_all(file_path.parent().unwrap()).unwrap();
        std::fs::write(&file_path, b"// content").unwrap();

        let (mut processor, ws, idx) = make_processor(root);

        processor
            .process_event(WatchEvent::Create(file_path))
            .unwrap();

        let results = find_file(&ws, &idx, "client");
        let paths: Vec<&str> = results.iter().map(|p| p.as_str()).collect();
        assert!(
            paths.contains(&"src/http_client.rs"),
            "expected src/http_client.rs in {paths:?}"
        );
    }

    /// Create event on a path already tracked is idempotent (no DuplicatePath error).
    #[test]
    fn duplicate_create_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("file.rs");
        std::fs::write(&file_path, b"x").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);

        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();
        // Second create must not panic or error.
        processor
            .process_event(WatchEvent::Create(file_path))
            .unwrap();

        let ws_guard = ws.read().unwrap();
        let count = ws_guard.snapshot().files.len();
        assert_eq!(count, 1, "idempotent create must not insert a duplicate");
    }

    // ── TDD step 3/4: Delete + Rename consistency ──────────────────────────────

    #[test]
    fn delayed_delete_preserves_recreated_file_already_indexed_by_scan() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let path = root.join("recreated.rs");
        std::fs::write(&path, b"original").unwrap();
        let (mut processor, workspace, index) = make_processor(root);
        processor
            .process_event(WatchEvent::Create(path.clone()))
            .unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, b"recreated content").unwrap();
        processor.reconcile_workspace().unwrap();
        let relative = RelativePath::new("recreated.rs");
        let id = workspace.read().unwrap().get_by_path(&relative).unwrap();

        processor.process_event(WatchEvent::Delete(path)).unwrap();

        assert_eq!(workspace.read().unwrap().get_by_path(&relative), Some(id));
        assert!(!find_file(&workspace, &index, "recreated").is_empty());
        assert_eq!(workspace.read().unwrap().get(id).unwrap().size, 17);
    }

    /// AC2: After a Delete event, the file disappears from search.
    #[test]
    fn delete_event_removes_file_from_search() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("unique_module.rs");
        std::fs::write(&file_path, b"x").unwrap();

        let (mut processor, ws, idx) = make_processor(root);

        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();

        // Verify it was indexed.
        let before = find_file(&ws, &idx, "unique");
        assert!(
            !before.is_empty(),
            "file must be searchable after create: {before:?}"
        );

        // Delete on disk then send Delete event.
        std::fs::remove_file(&file_path).unwrap();
        processor
            .process_event(WatchEvent::Delete(file_path))
            .unwrap();

        let after = find_file(&ws, &idx, "unique");
        assert!(
            after.is_empty(),
            "file must be gone after delete: {after:?}"
        );

        // FileId must be freed (workspace should have no live files).
        let ws_guard = ws.read().unwrap();
        assert_eq!(
            ws_guard.snapshot().files.len(),
            0,
            "workspace must be empty"
        );
    }

    /// Some OS/editor combinations report deletion of a tracked path as Modify.
    /// If the path no longer exists, Modify must clean up the tracked entry.
    #[test]
    fn modify_on_deleted_tracked_path_removes_file_from_search() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("deleted_by_modify.rs");
        std::fs::write(&file_path, b"fn gone() {}").unwrap();

        let (mut processor, workspace, index) = make_processor(root);
        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();

        std::fs::remove_file(&file_path).unwrap();
        processor
            .process_event(WatchEvent::Modify(file_path))
            .unwrap();

        let ws_guard = workspace.read().unwrap();
        let idx_guard = index.read().unwrap();
        let results = FileSearch::new(&idx_guard, &ws_guard)
            .find_file("deleted_by_modify")
            .unwrap();
        assert!(
            results.is_empty(),
            "Modify on a deleted tracked path must remove it from search; got {results:?}"
        );
    }

    /// Delete on an unknown path is a silent no-op (not an error).
    #[test]
    fn delete_unknown_path_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let (mut processor, _, _) = make_processor(root.clone());

        let result = processor.process_event(WatchEvent::Delete(root.join("ghost.rs")));
        assert!(result.is_ok(), "delete on unknown path must not error");
    }

    /// AC3: Rename a.rs → b.rs: find_file("b") hits, find_file("a") misses.
    #[test]
    fn rename_event_remaps_path_bijection() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let a = root.join("alpha_service.rs");
        let b = root.join("beta_service.rs");
        std::fs::write(&a, b"x").unwrap();

        let (mut processor, ws, idx) = make_processor(root);

        // Insert the original file.
        processor
            .process_event(WatchEvent::Create(a.clone()))
            .unwrap();

        // Simulate the rename on disk.
        std::fs::rename(&a, &b).unwrap();

        processor
            .process_event(WatchEvent::Rename {
                from: a.clone(),
                to: b.clone(),
            })
            .unwrap();

        let hits_beta = find_file(&ws, &idx, "beta");
        let paths_beta: Vec<&str> = hits_beta.iter().map(|p| p.as_str()).collect();
        assert!(
            paths_beta.contains(&"beta_service.rs"),
            "beta_service.rs must be searchable after rename; got {paths_beta:?}"
        );

        // "alpha" must no longer resolve to anything unique.
        let hits_alpha = find_file(&ws, &idx, "alpha");
        let paths_alpha: Vec<&str> = hits_alpha
            .iter()
            .filter(|p| p.as_str() == "alpha_service.rs")
            .map(|p| p.as_str())
            .collect();
        assert!(
            paths_alpha.is_empty(),
            "alpha_service.rs must be gone after rename; got {paths_alpha:?}"
        );

        // Bijection: only one file in workspace.
        let ws_guard = ws.read().unwrap();
        assert_eq!(
            ws_guard.snapshot().files.len(),
            1,
            "exactly one file after rename"
        );
        assert_eq!(
            ws_guard.snapshot().files[0].path.as_str(),
            "beta_service.rs",
            "remaining file must be beta_service.rs"
        );
    }

    // ── TDD step 5/6: out-of-root ignore + Modify ─────────────────────────────

    /// AC5/UN1: Events outside the workspace root are silently ignored.
    #[test]
    fn event_outside_root_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let outside = std::env::temp_dir().join("outside_file.rs");

        let (mut processor, ws, _idx) = make_processor(root);

        // All three event types must be no-ops when outside root.
        processor
            .process_event(WatchEvent::Create(outside.clone()))
            .unwrap();
        processor
            .process_event(WatchEvent::Modify(outside.clone()))
            .unwrap();
        processor
            .process_event(WatchEvent::Delete(outside.clone()))
            .unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: outside.clone(),
                to: outside,
            })
            .unwrap();

        let ws_guard = ws.read().unwrap();
        assert_eq!(
            ws_guard.snapshot().files.len(),
            0,
            "no files must be added for out-of-root events"
        );
    }

    /// EV2/Modify: metadata is updated after a Modify event.
    #[test]
    fn modify_event_updates_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("config.rs");
        std::fs::write(&file_path, b"v1").unwrap();

        let (mut processor, ws, idx) = make_processor(root);

        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();

        // Update file content and send Modify.
        std::fs::write(&file_path, b"v2 with more content").unwrap();
        processor
            .process_event(WatchEvent::Modify(file_path))
            .unwrap();

        // File must still be searchable after modify.
        let results = find_file(&ws, &idx, "config");
        assert!(
            !results.is_empty(),
            "file must remain searchable after modify"
        );

        // Only one file in workspace (not duplicated by modify).
        let ws_guard = ws.read().unwrap();
        assert_eq!(
            ws_guard.snapshot().files.len(),
            1,
            "no duplicate after modify"
        );
    }

    /// EV2: Modify must not change the FileId — callers holding a FileId from
    /// an earlier Create or search must still resolve to the same file after Modify.
    #[test]
    fn modify_preserves_file_id() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("stable.rs");
        std::fs::write(&file_path, b"v1").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);

        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();

        // Capture the FileId after Create.
        let rel = crate::domain::virtual_file::RelativePath::new("stable.rs");
        let id_before = ws
            .read()
            .unwrap()
            .get_by_path(&rel)
            .expect("must be tracked");

        // Modify the file and send a Modify event.
        std::fs::write(&file_path, b"v2 different content").unwrap();
        processor
            .process_event(WatchEvent::Modify(file_path))
            .unwrap();

        // FileId must be identical — the slot was updated, not reallocated.
        let id_after = ws.read().unwrap().get_by_path(&rel).expect("still tracked");
        assert_eq!(
            id_before, id_after,
            "Modify must not reallocate the FileId (generational handle stability)"
        );
    }

    /// Modify on an untracked path behaves as a late Create (EV2 fallback).
    #[test]
    fn modify_on_untracked_path_acts_as_create() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("new_file.rs");
        std::fs::write(&file_path, b"x").unwrap();

        let (mut processor, ws, idx) = make_processor(root);

        processor
            .process_event(WatchEvent::Modify(file_path))
            .unwrap();

        let results = find_file(&ws, &idx, "new");
        assert!(!results.is_empty(), "Modify on untracked acts as Create");

        let ws_guard = ws.read().unwrap();
        assert_eq!(ws_guard.snapshot().files.len(), 1);
    }

    // ── TDD step 7/8: ExtensionHost broadcast ─────────────────────────────────

    /// Helper wrapper to allow Arc<RecordingExtensionHost> to satisfy Box<dyn ExtensionHostPort>.
    struct ArcExtHost(Arc<RecordingExtensionHost>);

    impl ExtensionHostPort for ArcExtHost {
        fn on_file_indexed(&self, id: crate::domain::FileId, path: &RelativePath) {
            self.0.on_file_indexed(id, path);
        }
        fn on_file_changed(&self, id: crate::domain::FileId, path: &RelativePath) {
            self.0.on_file_changed(id, path);
        }
        fn on_file_deleted(&self, path: &RelativePath) {
            self.0.on_file_deleted(path);
        }
        fn declared_tools(
            &self,
        ) -> Vec<(crate::domain::ExtensionId, extension_protocol::ToolDecl)> {
            Vec::new()
        }
        fn invoke(
            &self,
            tool_name: &str,
            params: serde_json::Value,
            _: &dyn crate::domain::CancellationSignal,
        ) -> Result<serde_json::Value, crate::domain::InvokeError> {
            self.0
                .invoke(tool_name, params, &crate::domain::NeverCancelled)
        }
    }

    /// The debouncer splits a native rename into Delete(from) + Create(to), so
    /// an atomic save (temp file renamed over a tracked file) reaches the
    /// processor as a create of a path it already tracks. The new content must
    /// be indexed in place, under the same `FileId`, and broadcast once.
    #[test]
    fn create_of_a_tracked_path_with_new_content_reindexes_it_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("service.rs");
        std::fs::write(&file_path, b"fn before() {}").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let (mut processor, workspace, _) = make_processor_with_extension_host(
            root.clone(),
            Box::new(ArcExtHost(Arc::clone(&recording))),
        );
        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();
        let path = RelativePath::new("service.rs");
        let id_before = workspace.read().unwrap().get_by_path(&path).unwrap();
        recording.changed.lock().unwrap().clear();

        let temp = root.join(".service.rs.swp");
        std::fs::write(&temp, b"fn after_the_save() {}").unwrap();
        std::fs::rename(&temp, &file_path).unwrap();
        processor.process_event(WatchEvent::Delete(temp)).unwrap();
        processor
            .process_event(WatchEvent::Create(file_path))
            .unwrap();

        let ws = workspace.read().unwrap();
        let id_after = ws.get_by_path(&path).unwrap();
        assert_eq!(id_before, id_after, "an atomic save keeps the FileId");
        assert_eq!(
            ws.get(id_after).unwrap().content_hash,
            Some(scan::content_hash_of(b"fn after_the_save() {}"))
        );
        assert_eq!(
            recording.changed.lock().unwrap().as_slice(),
            &[(id_after, path)]
        );
    }

    /// A record without a content hash (e.g. left by a global replace) cannot
    /// prove its content unchanged: size and mtime (whole seconds) miss an
    /// equal-length save within the same second. An atomic save over it must
    /// still be reindexed and broadcast.
    #[test]
    fn create_of_a_hashless_tracked_path_with_same_size_and_second_is_reindexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("service.rs");
        std::fs::write(&file_path, b"fn before() {}").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let (mut processor, workspace, _) = make_processor_with_extension_host(
            root.clone(),
            Box::new(ArcExtHost(Arc::clone(&recording))),
        );
        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();
        let path = RelativePath::new("service.rs");
        let id = workspace.read().unwrap().get_by_path(&path).unwrap();
        recording.changed.lock().unwrap().clear();

        let temp = root.join(".service.rs.swp");
        std::fs::write(&temp, b"fn after() {}\n").unwrap();
        std::fs::rename(&temp, &file_path).unwrap();
        // The record matches the new file on size and whole-second mtime, and
        // carries no hash.
        let on_disk = read_metadata(&file_path);
        workspace
            .write()
            .unwrap()
            .update(
                id,
                FileMetadata {
                    size: on_disk.size,
                    modified: on_disk.modified,
                    content_hash: None,
                },
            )
            .unwrap();
        processor
            .process_event(WatchEvent::Create(file_path))
            .unwrap();

        let ws = workspace.read().unwrap();
        assert_eq!(ws.get_by_path(&path), Some(id));
        assert_eq!(
            ws.get(id).unwrap().content_hash,
            Some(scan::content_hash_of(b"fn after() {}\n"))
        );
        assert_eq!(recording.changed.lock().unwrap().as_slice(), &[(id, path)]);
    }

    /// Commit an engine-owned rename of `old.rs` to `new.rs` the way native
    /// tools do: register, rename on disk, remap, commit, release. The
    /// committed record carries `content_hash` (or none).
    fn engine_rename(
        root: &Path,
        coordinator: &RenameCoordinator,
        workspace: &RwLock<ProjectWorkspace>,
        hashed: bool,
    ) -> crate::domain::FileId {
        let source = root.join("old.rs");
        let destination = root.join("new.rs");
        let id = workspace
            .write()
            .unwrap()
            .insert(RelativePath::new("old.rs"), read_metadata(&source))
            .unwrap();
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        std::fs::rename(&source, &destination).unwrap();
        let committed = {
            let mut ws = workspace.write().unwrap();
            ws.remap_paths(&[file_move("old.rs", "new.rs")]).unwrap();
            let metadata = if hashed {
                read_identity_metadata(&destination).unwrap()
            } else {
                read_metadata(&destination)
            };
            ws.update(id, metadata).unwrap();
            ws.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);
        id
    }

    fn echo_processor(
        root: &Path,
    ) -> (
        EventProcessor,
        Arc<RwLock<ProjectWorkspace>>,
        Arc<RecordingExtensionHost>,
        Arc<RenameCoordinator>,
    ) {
        let recording = Arc::new(RecordingExtensionHost::default());
        let coordinator = Arc::new(RenameCoordinator::default());
        coordinator.set_watcher_active(true);
        let (processor, workspace, _) = configured_processor(
            root.to_path_buf(),
            Box::new(ArcExtHost(Arc::clone(&recording))),
            InMemoryPathExclusion::new(PathExclusionFixture::default()),
            Arc::clone(&coordinator),
        );
        (processor, workspace, recording, coordinator)
    }

    /// The engine's own rename reaches the worker as creates of its
    /// destination (the debouncer splits it, and inotify reports it twice).
    /// The record carries the content hash, so those echoes compare equal and
    /// stay silent.
    #[test]
    fn creates_echoing_a_hashed_engine_owned_rename_are_silent() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("old.rs"), b"fn renamed() {}").unwrap();
        let (mut processor, workspace, recording, coordinator) = echo_processor(root);
        let id = engine_rename(root, &coordinator, &workspace, true);

        for _ in 0..2 {
            processor
                .process_event(WatchEvent::Delete(root.join("old.rs")))
                .unwrap();
            processor
                .process_event(WatchEvent::Create(root.join("new.rs")))
                .unwrap();
        }
        assert!(recording.changed.lock().unwrap().is_empty());
        assert_eq!(
            workspace
                .read()
                .unwrap()
                .get_by_path(&RelativePath::new("new.rs")),
            Some(id)
        );
    }

    /// A hashless record cannot prove an echo unchanged, so the echo of a
    /// hashless engine rename reindexes the destination in place: one extra
    /// notification, same `FileId`, hash filled in.
    #[test]
    fn creates_echoing_a_hashless_engine_owned_rename_fill_in_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        std::fs::write(root.join("old.rs"), b"fn renamed() {}").unwrap();
        let (mut processor, workspace, recording, coordinator) = echo_processor(root);
        let id = engine_rename(root, &coordinator, &workspace, false);

        for _ in 0..2 {
            processor
                .process_event(WatchEvent::Delete(root.join("old.rs")))
                .unwrap();
            processor
                .process_event(WatchEvent::Create(root.join("new.rs")))
                .unwrap();
        }
        let path = RelativePath::new("new.rs");
        let ws = workspace.read().unwrap();
        assert_eq!(ws.get_by_path(&path), Some(id));
        assert_eq!(
            ws.get(id).unwrap().content_hash,
            Some(scan::content_hash_of(b"fn renamed() {}"))
        );
        assert_eq!(recording.changed.lock().unwrap().as_slice(), &[(id, path)]);
    }

    /// Size and whole-second mtime cannot prove an echo: after a hashless
    /// engine rename, an equal-length atomic save within the same second must
    /// still be reindexed.
    #[test]
    fn save_after_a_hashless_engine_rename_in_the_same_second_is_reindexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let destination = root.join("new.rs");
        std::fs::write(root.join("old.rs"), b"fn before() {}").unwrap();
        let (mut processor, workspace, recording, coordinator) = echo_processor(root);
        let id = workspace
            .write()
            .unwrap()
            .insert(RelativePath::new("old.rs"), FileMetadata::default())
            .unwrap();
        let mut guard = coordinator
            .register_engine_owned(&[file_move("old.rs", "new.rs")])
            .unwrap();
        std::fs::rename(root.join("old.rs"), &destination).unwrap();
        // The save lands before the echo; the committed record matches the
        // saved file on size and whole-second mtime, and has no hash.
        std::fs::write(root.join(".new.rs.swp"), b"fn after() {}\n").unwrap();
        std::fs::rename(root.join(".new.rs.swp"), &destination).unwrap();
        let committed = {
            let mut ws = workspace.write().unwrap();
            ws.remap_paths(&[file_move("old.rs", "new.rs")]).unwrap();
            ws.update(id, read_metadata(&destination)).unwrap();
            ws.get(id).unwrap().clone()
        };
        guard.commit(&[committed]);
        drop(guard);

        processor
            .process_event(WatchEvent::Create(destination))
            .unwrap();

        let path = RelativePath::new("new.rs");
        let ws = workspace.read().unwrap();
        assert_eq!(
            ws.get(id).unwrap().content_hash,
            Some(scan::content_hash_of(b"fn after() {}\n"))
        );
        assert_eq!(recording.changed.lock().unwrap().as_slice(), &[(id, path)]);
    }

    /// A retained echo only describes the engine's rename while the workspace
    /// still tracks that file there: after the destination left the workspace
    /// and came back, its create must track and persist it again.
    #[test]
    fn destination_moved_out_and_back_after_an_engine_rename_is_tracked_again() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("workspace");
        let outside = dir.path().join("outside.rs");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("old.rs"), b"fn renamed() {}").unwrap();
        let (mut processor, workspace, _, coordinator) = echo_processor(&root);
        engine_rename(&root, &coordinator, &workspace, true);
        let destination = root.join("new.rs");

        std::fs::rename(&destination, &outside).unwrap();
        processor
            .process_event(WatchEvent::Delete(destination.clone()))
            .unwrap();
        let path = RelativePath::new("new.rs");
        assert!(workspace.read().unwrap().get_by_path(&path).is_none());
        std::fs::rename(&outside, &destination).unwrap();
        processor
            .process_event(WatchEvent::Create(destination))
            .unwrap();

        let id = workspace
            .read()
            .unwrap()
            .get_by_path(&path)
            .expect("the returning destination is tracked again");
        assert_eq!(processor.storage.get(id).unwrap().path, path);
    }

    /// Echo verification must not read a FIFO at the destination: opening it
    /// would block the watcher until a writer appears.
    #[cfg(unix)]
    #[test]
    fn fifo_at_an_engine_rename_destination_does_not_block_the_watcher() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::write(root.join("old.rs"), b"fn renamed() {}").unwrap();
        let (mut processor, workspace, _, coordinator) = echo_processor(&root);
        engine_rename(&root, &coordinator, &workspace, true);
        let destination = root.join("new.rs");
        std::fs::remove_file(&destination).unwrap();
        let status = std::process::Command::new("mkfifo")
            .arg(&destination)
            .status()
            .unwrap();
        assert!(status.success());

        let (done, finished) = mpsc::channel();
        std::thread::spawn(move || {
            let result = processor.process_event(WatchEvent::Create(destination));
            let _ = done.send(result.is_ok());
        });
        assert_eq!(
            finished.recv_timeout(Duration::from_secs(5)),
            Ok(true),
            "the watcher must not block on a FIFO"
        );
    }

    /// Without a publication gate, a native write can commit newer content
    /// after the create read the file but before it takes the workspace lock.
    /// The older disk snapshot must not overwrite that newer record.
    #[test]
    fn create_does_not_overwrite_a_record_committed_after_its_read() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("service.rs");
        std::fs::write(&file_path, b"fn original() {}").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let (mut processor, workspace, _) = make_processor_with_extension_host(
            root.clone(),
            Box::new(ArcExtHost(Arc::clone(&recording))),
        );
        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();
        let path = RelativePath::new("service.rs");
        let id = workspace.read().unwrap().get_by_path(&path).unwrap();
        recording.changed.lock().unwrap().clear();

        // An atomic save the watcher reads...
        std::fs::write(root.join(".service.rs.swp"), b"fn saved() {}").unwrap();
        std::fs::rename(root.join(".service.rs.swp"), &file_path).unwrap();
        // ...then a native write commits newer content before the lock.
        let native_workspace = Arc::clone(&workspace);
        let native_path = file_path.clone();
        processor.before_commit = Some(Box::new(move || {
            let mut ws = native_workspace.write().unwrap();
            std::fs::write(&native_path, b"fn natively_written() {}").unwrap();
            ws.update(id, read_identity_metadata(&native_path).unwrap())
                .unwrap();
        }));
        processor
            .process_event(WatchEvent::Create(file_path))
            .unwrap();

        let newer = Some(scan::content_hash_of(b"fn natively_written() {}"));
        assert_eq!(
            workspace.read().unwrap().get(id).unwrap().content_hash,
            newer
        );
        assert_ne!(
            processor.storage.get(id).unwrap().content_hash,
            Some(scan::content_hash_of(b"fn saved() {}")),
            "the obsolete snapshot must not be persisted"
        );
    }

    /// A duplicate create of a tracked path whose content did not change is
    /// still a no-op: no metadata rewrite, no broadcast.
    #[test]
    fn create_of_a_tracked_path_with_unchanged_content_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("service.rs");
        std::fs::write(&file_path, b"fn unchanged() {}").unwrap();
        let recording = Arc::new(RecordingExtensionHost::default());
        let (mut processor, _, _) =
            make_processor_with_extension_host(root, Box::new(ArcExtHost(Arc::clone(&recording))));
        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();
        processor
            .process_event(WatchEvent::Create(file_path))
            .unwrap();

        assert_eq!(recording.changed.lock().unwrap().len(), 1);
    }

    /// OP1: on_file_changed is broadcast after Create and Modify.
    #[test]
    fn extension_host_notified_after_create_and_modify() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("service.rs");
        std::fs::write(&file_path, b"v1").unwrap();

        let recording = Arc::new(RecordingExtensionHost::default());
        let boxed_host: Box<dyn ExtensionHostPort + Send + Sync> =
            Box::new(ArcExtHost(Arc::clone(&recording)));

        let (mut processor, _, _) = make_processor_with_extension_host(root, boxed_host);

        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();

        std::fs::write(&file_path, b"v2").unwrap();
        processor
            .process_event(WatchEvent::Modify(file_path))
            .unwrap();

        let calls = recording.changed.lock().unwrap();
        assert_eq!(
            calls.len(),
            2,
            "on_file_changed must be called twice; got {}",
            calls.len()
        );
    }

    /// OP1: on_file_deleted is broadcast after Delete.
    #[test]
    fn extension_host_deleted_after_delete() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let file_path = root.join("soon_deleted.rs");
        std::fs::write(&file_path, b"x").unwrap();

        let recording = Arc::new(RecordingExtensionHost::default());
        let boxed_host: Box<dyn ExtensionHostPort + Send + Sync> =
            Box::new(ArcExtHost(Arc::clone(&recording)));

        let (mut processor, _, _) = make_processor_with_extension_host(root, boxed_host);

        // Create then delete — we want the delete notification.
        processor
            .process_event(WatchEvent::Create(file_path.clone()))
            .unwrap();
        std::fs::remove_file(&file_path).unwrap();
        processor
            .process_event(WatchEvent::Delete(file_path))
            .unwrap();

        let changed = recording.changed.lock().unwrap();
        let deleted = recording.deleted.lock().unwrap();
        assert_eq!(
            changed.len(),
            1,
            "on_file_changed must only be called for Create; got {} call(s)",
            changed.len()
        );
        assert_eq!(
            deleted.as_slice(),
            &[RelativePath::new("soon_deleted.rs")],
            "on_file_deleted must be called for Delete"
        );
    }

    /// AC3: Rename must appear atomic to concurrent readers — the file must be
    /// visible under exactly one name at all observable times.
    ///
    /// We verify this by running many rename events and checking the workspace
    /// never contains zero files or two files between the delete and create legs.
    /// A concurrent reader polls the workspace count in a tight loop throughout.
    #[test]
    fn rename_is_atomic_to_concurrent_readers() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::thread;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let a = root.join("alpha_atomic.rs");
        let b = root.join("beta_atomic.rs");
        std::fs::write(&a, b"x").unwrap();

        let workspace = Arc::new(RwLock::new(ProjectWorkspace::new()));
        let index = Arc::new(RwLock::new(InvertedIndex::new()));
        let storage = Box::new(InMemoryStorage::new());
        let mut processor = EventProcessor::new(
            root.clone(),
            Arc::clone(&workspace),
            Arc::clone(&index),
            storage,
            Box::new(NoOpExtensionHost),
        );

        // Pre-insert alpha so the rename has a file to delete.
        processor
            .process_event(WatchEvent::Create(a.clone()))
            .unwrap();

        let saw_gap = Arc::new(AtomicBool::new(false));
        let saw_gap_clone = Arc::clone(&saw_gap);
        let ws_for_reader = Arc::clone(&workspace);
        let done = Arc::new(AtomicBool::new(false));
        let done_clone = Arc::clone(&done);

        // Reader thread: continuously checks that the workspace always contains
        // exactly one file (never 0, never 2).
        let reader = thread::spawn(move || {
            while !done_clone.load(Ordering::Relaxed) {
                let count = ws_for_reader.read().unwrap().snapshot().files.len();
                if count != 1 {
                    saw_gap_clone.store(true, Ordering::Relaxed);
                }
            }
        });

        // Deliver the notification after the actual OS rename.
        std::fs::rename(&a, &b).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: a.clone(),
                to: b.clone(),
            })
            .unwrap();

        done.store(true, Ordering::Relaxed);
        reader.join().unwrap();

        assert!(
            !saw_gap.load(Ordering::Relaxed),
            "reader observed a gap (0 or 2 files) during rename — atomicity violated"
        );
    }

    // ── TDD step 7/8: concurrent read+write no-deadlock ───────────────────────

    // ── TDD: handle_rename tmp artifact guard (UN2/AC5) ──────────────────────

    /// AC5: Rename from a real file to a .tmp_write path must NOT insert the
    /// tmp artifact into the VFS. The source file must be treated as deleted.
    #[test]
    fn rename_to_tmp_write_path_treats_source_as_delete() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let real_file = root.join("foo.rs");
        std::fs::write(&real_file, b"x").unwrap();

        let (mut processor, ws, _idx) = make_processor(root.clone());

        // Insert the real file first.
        processor
            .process_event(WatchEvent::Create(real_file.clone()))
            .unwrap();
        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            1,
            "setup: one real file in VFS"
        );

        // Simulate an external agent renaming foo.rs → foo.rs.tmp_write.
        std::fs::rename(&real_file, root.join("foo.rs.tmp_write")).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: real_file,
                to: root.join("foo.rs.tmp_write"),
            })
            .unwrap();

        let ws_guard = ws.read().unwrap();
        // The tmp artifact must NOT be in the VFS.
        let tmp_rel = RelativePath::new("foo.rs.tmp_write");
        assert!(
            ws_guard.get_by_path(&tmp_rel).is_none(),
            ".tmp_write must never be inserted into the VFS on Rename"
        );
        // The original file was removed (rename = move away).
        assert_eq!(
            ws_guard.snapshot().files.len(),
            0,
            "source file must be removed when renamed to a tmp artifact path"
        );
    }

    /// AC5: Rename whose destination is a .~tmp path is also silently suppressed.
    #[test]
    fn rename_to_tilde_tmp_path_is_suppressed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let real_file = root.join("bar.rs");
        std::fs::write(&real_file, b"x").unwrap();

        let (mut processor, ws, _idx) = make_processor(root.clone());
        processor
            .process_event(WatchEvent::Create(real_file.clone()))
            .unwrap();

        std::fs::rename(&real_file, root.join("bar.rs.~tmp")).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: real_file,
                to: root.join("bar.rs.~tmp"),
            })
            .unwrap();

        let ws_guard = ws.read().unwrap();
        let tmp_rel = RelativePath::new("bar.rs.~tmp");
        assert!(
            ws_guard.get_by_path(&tmp_rel).is_none(),
            ".~tmp must never be inserted into the VFS on Rename"
        );
    }

    /// Rename whose destination matches an ignore rule must delete the source and
    /// never insert the destination (rename-into-secret regression net).
    #[test]
    fn rename_into_ignored_path_deletes_source_and_is_not_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "*.key\n");

        let src = root.join("foo.rs");
        std::fs::write(&src, b"x").unwrap();

        let (mut processor, ws, _idx) = make_processor(root.clone());
        processor
            .process_event(WatchEvent::Create(src.clone()))
            .unwrap();
        assert_eq!(ws.read().unwrap().snapshot().files.len(), 1);

        let dst = root.join("src").join("deploy.key");
        std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
        std::fs::rename(&src, &dst).unwrap();
        processor
            .process_event(WatchEvent::Rename { from: src, to: dst })
            .unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            "rename onto an ignored path must delete the source and not index the destination"
        );
    }

    /// Renaming the root `.towerignore` *away* must rebuild the matcher so its
    /// rules stop applying to subsequent events (source-side rebuild).
    #[test]
    fn rename_towerignore_away_rebuilds_matcher() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "*.key\n");

        let (mut processor, ws, _idx) = make_processor(root.clone());

        // While .towerignore exists, a *.key is excluded.
        let key = root.join("a.key");
        std::fs::write(&key, b"k").unwrap();
        processor.process_event(WatchEvent::Create(key)).unwrap();
        assert_eq!(ws.read().unwrap().snapshot().files.len(), 0);

        // Rename .towerignore away (rules move off-tree). The fs change precedes
        // the event, mirroring the real watcher's ordering.
        let ti = root.join(".towerignore");
        let backup = root.join("backup.txt");
        std::fs::rename(&ti, &backup).unwrap();
        processor
            .process_event(WatchEvent::Rename {
                from: ti,
                to: backup,
            })
            .unwrap();

        // Now a *.key must be indexed — the matcher was rebuilt to empty.
        let key2 = root.join("b.key");
        std::fs::write(&key2, b"k").unwrap();
        processor.process_event(WatchEvent::Create(key2)).unwrap();

        // backup.txt (the rename destination) + b.key.
        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            2,
            "after .towerignore is renamed away, its rules must no longer apply"
        );
    }

    // ── .towerignore / hidden-file filtering (security hole closure) ──────────

    /// Helper: write a `.towerignore` at `root` with the given content.
    fn write_towerignore(root: &Path, content: &str) {
        std::fs::write(root.join(".towerignore"), content).unwrap();
    }

    /// A file under a directory matched by `.towerignore` (via a parent match)
    /// must NOT be indexed by the watcher.
    #[test]
    fn create_secret_under_ignored_dir_is_not_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "secrets/\n");

        let secret = root.join("secrets").join("api.key");
        std::fs::create_dir_all(secret.parent().unwrap()).unwrap();
        std::fs::write(&secret, b"TOPSECRET").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);
        processor.process_event(WatchEvent::Create(secret)).unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            "secret under an ignored directory must never be indexed"
        );
    }

    /// An un-anchored glob like `*.key` must match at ANY depth — proving a
    /// root-only matcher closes the secret hole without nested .towerignore.
    #[test]
    fn create_key_file_at_depth_is_not_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "*.key\n");

        let nested = root.join("src").join("deploy.key");
        std::fs::create_dir_all(nested.parent().unwrap()).unwrap();
        std::fs::write(&nested, b"KEYDATA").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);
        processor.process_event(WatchEvent::Create(nested)).unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            "un-anchored *.key must match at depth and never be indexed"
        );
    }

    /// Hidden files/dirs (any component starting with '.') must never be indexed,
    /// matching the scan's `hidden(true)` — covers `.env` and `.git/config`.
    #[test]
    fn create_hidden_paths_are_not_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();

        let dotenv = root.join(".env");
        std::fs::write(&dotenv, b"SECRET=1").unwrap();
        let gitcfg = root.join(".git").join("config");
        std::fs::create_dir_all(gitcfg.parent().unwrap()).unwrap();
        std::fs::write(&gitcfg, b"[core]").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);
        processor.process_event(WatchEvent::Create(dotenv)).unwrap();
        processor.process_event(WatchEvent::Create(gitcfg)).unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            "hidden paths (.env, .git/config) must never be indexed"
        );
    }

    /// Control: a normal, non-ignored, non-hidden file IS indexed.
    #[test]
    fn create_normal_file_is_indexed_with_filters_active() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "secrets/\n*.key\n");

        let main = root.join("src").join("main.rs");
        std::fs::create_dir_all(main.parent().unwrap()).unwrap();
        std::fs::write(&main, b"fn main(){}").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);
        processor.process_event(WatchEvent::Create(main)).unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            1,
            "a normal file must still be indexed when filters are active"
        );
    }

    /// Negation: `!logs/keep.log` re-includes a file otherwise excluded by
    /// `logs/*`. The kept file is indexed; the debug log is not.
    #[test]
    fn negation_reincludes_whitelisted_file() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "logs/*\n!logs/keep.log\n");

        let logs = root.join("logs");
        std::fs::create_dir_all(&logs).unwrap();
        let keep = logs.join("keep.log");
        let debug = logs.join("debug.log");
        std::fs::write(&keep, b"keep").unwrap();
        std::fs::write(&debug, b"debug").unwrap();

        let (mut processor, ws, _idx) = make_processor(root);
        processor.process_event(WatchEvent::Create(keep)).unwrap();
        processor.process_event(WatchEvent::Create(debug)).unwrap();

        let ws_guard = ws.read().unwrap();
        let snapshot = ws_guard.snapshot();
        let paths: Vec<&str> = snapshot.files.iter().map(|f| f.path.as_str()).collect();
        assert!(
            paths.contains(&"logs/keep.log"),
            "whitelisted logs/keep.log must be indexed; got {paths:?}"
        );
        assert!(
            !paths.contains(&"logs/debug.log"),
            "logs/debug.log must remain ignored; got {paths:?}"
        );
    }

    /// Modify-becomes-ignored: a tracked file that, after a `.towerignore` edit,
    /// now matches an ignore rule must be REMOVED on the next Modify event.
    #[test]
    fn modify_becomes_ignored_removes_file() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        // No matching rule initially.
        write_towerignore(&root, "# empty\n");

        let file = root.join("a.rs");
        std::fs::write(&file, b"v1").unwrap();

        let (mut processor, ws, _idx) = make_processor(root.clone());
        processor
            .process_event(WatchEvent::Create(file.clone()))
            .unwrap();
        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            1,
            "setup: a.rs indexed"
        );

        // Edit .towerignore so a.rs is now ignored, then rebuild via the
        // .towerignore event, then Modify a.rs.
        write_towerignore(&root, "a.rs\n");
        processor
            .process_event(WatchEvent::Modify(root.join(".towerignore")))
            .unwrap();
        std::fs::write(&file, b"v2").unwrap();
        processor.process_event(WatchEvent::Modify(file)).unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            "a.rs now matching ignore must be removed on Modify"
        );
    }

    #[test]
    fn untracked_excluded_events_do_not_acquire_the_publication_gate() {
        let root = tempfile::tempdir().unwrap();
        write_towerignore(root.path(), "target/\n");
        let (processor, workspace, _) = make_processor(root.path().to_path_buf());
        let publisher = Arc::new(crate::adapters::daemon::CommittedEventPublisher::new(1));
        let mut processor = processor.with_publication(Some(Arc::clone(&publisher)));
        let file = root.path().join("target/output");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "generated").unwrap();
        processor.process_event(WatchEvent::Modify(file)).unwrap();
        assert_eq!(publisher.metrics().acquisitions, 0);
        let source = root.path().join("main.rs");
        std::fs::write(&source, "fn main() {}").unwrap();
        processor
            .process_event(WatchEvent::Create(source.clone()))
            .unwrap();
        write_towerignore(root.path(), "main.rs\n");
        processor.process_event(WatchEvent::Modify(source)).unwrap();
        assert!(workspace.read().unwrap().snapshot().files.is_empty());
        assert_eq!(publisher.metrics().acquisitions, 2);
    }

    /// Matcher rebuild: after a Modify on the root `.towerignore` adds `build/`,
    /// a subsequent Create under `build/` is NOT indexed.
    #[test]
    fn towerignore_event_rebuilds_matcher() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "# empty\n");

        let (mut processor, ws, _idx) = make_processor(root.clone());

        // Rewrite .towerignore to add build/ and fire the rebuild event.
        write_towerignore(&root, "build/\n");
        processor
            .process_event(WatchEvent::Modify(root.join(".towerignore")))
            .unwrap();

        let built = root.join("build").join("x.rs");
        std::fs::create_dir_all(built.parent().unwrap()).unwrap();
        std::fs::write(&built, b"x").unwrap();
        processor.process_event(WatchEvent::Create(built)).unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            "after rebuild, files under newly-ignored build/ must not be indexed"
        );
    }

    /// The `.towerignore` file itself must never be indexed (it is hidden).
    #[test]
    fn towerignore_file_itself_is_not_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        write_towerignore(&root, "# empty\n");

        let (mut processor, ws, _idx) = make_processor(root.clone());
        processor
            .process_event(WatchEvent::Create(root.join(".towerignore")))
            .unwrap();

        assert_eq!(
            ws.read().unwrap().snapshot().files.len(),
            0,
            ".towerignore is hidden and must never be indexed"
        );
    }

    /// Concurrent reads do not deadlock with concurrent writes.
    ///
    /// 4 writer threads each send 25 Create events.
    /// 4 reader threads each call find_file 50 times.
    /// The test would hang under a deadlock (the test timeout would fire).
    #[test]
    fn concurrent_reads_and_writes_do_not_deadlock() {
        use std::thread;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let workspace = Arc::new(RwLock::new(ProjectWorkspace::new()));
        let index = Arc::new(RwLock::new(InvertedIndex::new()));

        // Pre-create directories to avoid metadata I/O from racing with readers.
        let files_per_thread = 25usize;
        let writer_threads = 4usize;

        for t in 0..writer_threads {
            for i in 0..files_per_thread {
                let path = root.join(format!("thread{t}_file{i}.rs"));
                std::fs::write(&path, b"x").unwrap();
            }
        }

        let ws_for_readers = Arc::clone(&workspace);
        let idx_for_readers = Arc::clone(&index);

        // Spawn reader threads first.
        let readers: Vec<thread::JoinHandle<()>> = (0..4)
            .map(|_| {
                let ws = Arc::clone(&ws_for_readers);
                let idx = Arc::clone(&idx_for_readers);
                thread::spawn(move || {
                    use crate::domain::index::FileSearch;
                    use crate::ports::inbound::SearchUseCase as _;
                    for _ in 0..50 {
                        let ws_g = ws.read().unwrap();
                        let idx_g = idx.read().unwrap();
                        let _ = FileSearch::new(&idx_g, &ws_g).find_file("file");
                    }
                })
            })
            .collect();

        // Spawn writer threads.
        let writers: Vec<thread::JoinHandle<()>> = (0..writer_threads)
            .map(|t| {
                let root_clone = root.clone();
                let ws = Arc::clone(&workspace);
                let idx = Arc::clone(&index);
                thread::spawn(move || {
                    let storage = Box::new(InMemoryStorage::new());
                    let mut processor = EventProcessor::new(
                        root_clone.clone(),
                        ws,
                        idx,
                        storage,
                        Box::new(NoOpExtensionHost),
                    );
                    for i in 0..files_per_thread {
                        let path = root_clone.join(format!("thread{t}_file{i}.rs"));
                        processor
                            .process_event(WatchEvent::Create(path))
                            .unwrap_or(()); // ignore storage failures in test
                    }
                })
            })
            .collect();

        for handle in writers {
            handle.join().expect("writer thread panicked");
        }
        for handle in readers {
            handle.join().expect("reader thread panicked");
        }
        // If we reach here without a hang, no deadlock occurred.
    }
}
