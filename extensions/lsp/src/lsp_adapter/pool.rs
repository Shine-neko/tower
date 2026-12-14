//! `SessionPool` — one resident LSP session per configured language and discovered
//! project root, lazy-spawned and crash-restartable (spec 14d).
//!
//! # Lifecycle
//!
//! - **Lazy spawn**: the first request for a language/project-root pair calls
//!   `spawner.spawn()`. Subsequent requests reuse the `Arc<dyn PooledSession>`.
//! - **Crash restart**: on every request, the pool checks `session.is_dead()`.
//!   If true, the entry is removed and a fresh session is spawned (UN1).
//! - **Idle shutdown**: when `LspConfig.idle_timeout` is set, `get_or_spawn`
//!   checks `last_used` on the entry. Idle-expired sessions are evicted and
//!   re-spawned on the next request. No background thread (YAGNI).
//!
//! # Lock ordering
//!
//! ```text
//! sessions  Mutex<HashMap>  (tier-0) — acquired and dropped BEFORE any
//!   PooledSession method  (tier-1+). Never held while doing I/O (spawn/write/wait).
//! lang_index and ext_index are immutable after construction; no lock needed.
//! ```
//!
//! # Watcher starvation prevention
//!
//! `DocumentSyncPort::serves()` reads only the immutable `ext_index` — O(1), no
//! lock. The pool lock is never held while doing session I/O.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::lsp_adapter::{DiagnosticsSender, LspSessionError, RawWorkspaceEdit, SharedState};
use core_engine::adapters::config::lsp::{
    LspCommandError, LspConfig, LspServerConfig, resolve_lsp_command,
};
use core_engine::domain::RelativePath;
use core_engine::domain::code_intel::{Diagnostic, Position};
use core_engine::ports::{
    CodeIntelError, CodeIntelligencePort, DocumentSyncPort, NavigationPort, PrepareRenameResult,
    RenameNavigationError,
};
use extension_protocol::messages::{
    PathRenameError, PathRenamePlanningRequest, SafeDeleteSemanticOutcome,
    SafeDeleteSemanticRequest,
};
use extension_protocol::{TypeHierarchyQuery, TypeHierarchyResult};

// ── PooledSession trait ───────────────────────────────────────────────────────

/// A managed LSP session held by the pool.
///
/// Supertraits `CodeIntelligencePort + NavigationPort + DocumentSyncPort` let
/// `SessionPool` delegate all port calls to the underlying session via a single
/// `Arc<dyn PooledSession>`. The three lifecycle/read methods below are the pool's
/// own interface: `is_dead` for crash detection, `shared_state` for push wiring
/// (Task 6), and `diagnostics_for` for `resources/read` pull (AC6).
///
/// Object-safe: confirmed — 14c already uses `Arc<dyn CodeIntelligencePort>` in
/// `main.rs`, so adding three non-generic methods keeps the vtable valid.
pub trait PooledSession:
    CodeIntelligencePort + NavigationPort + DocumentSyncPort + Send + Sync
{
    fn watched_file_changed(
        &self,
        path: &std::path::Path,
        project_root: &std::path::Path,
        kind: lsp_types::FileChangeType,
    );

    /// True if the reader thread has set EOF (server died or exited).
    /// The pool checks this on every request to detect crashes.
    fn is_dead(&self) -> bool;

    /// Clone the shared diagnostic state `Arc` for push-wiring (Task 6).
    /// Called once at pool construction time; not on the hot path.
    #[allow(dead_code)]
    fn shared_state(&self) -> SharedState;

    /// Return the last published diagnostics for `uri` from `SharedState::by_uri`,
    /// without re-running `check`. Returns `[]` when the URI has never published.
    /// Called by `SessionPool::diagnostics_for` to serve `resources/read` (AC6 pull).
    #[allow(dead_code)]
    fn diagnostics_for(&self, uri: &str) -> Vec<Diagnostic>;

    #[allow(dead_code)]
    fn type_hierarchy_lsp(
        &self,
        query: &TypeHierarchyQuery,
        text: &str,
    ) -> Result<TypeHierarchyResult, LspSessionError>;

    #[allow(dead_code)]
    fn plan_path_rename(
        &self,
        request: &PathRenamePlanningRequest,
    ) -> Result<RawWorkspaceEdit, PathRenameError>;

    #[allow(dead_code)]
    fn plan_safe_delete(
        &self,
        _request: &SafeDeleteSemanticRequest,
        _read_content: &mut dyn FnMut(&str) -> Result<String, LspSessionError>,
    ) -> Result<SafeDeleteSemanticOutcome, LspSessionError> {
        Ok(SafeDeleteSemanticOutcome::CapabilityUnavailable)
    }

    fn check_lsp(
        &self,
        path: &RelativePath,
        text: &str,
    ) -> Result<Vec<Diagnostic>, LspSessionError> {
        self.check(path, text)
            .map_err(code_intel_to_lsp_session_error)
    }

    fn definition_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, LspSessionError> {
        self.definition(path, text, position)
            .map_err(code_intel_to_lsp_session_error)
    }

    fn references_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, LspSessionError> {
        self.references(path, text, position)
            .map_err(code_intel_to_lsp_session_error)
    }

    fn implementations_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, LspSessionError> {
        self.implementations(path, text, position)
            .map_err(code_intel_to_lsp_session_error)
    }

    fn hover_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Option<core_engine::domain::code_intel::Hover>, LspSessionError> {
        self.hover(path, text, position)
            .map_err(code_intel_to_lsp_session_error)
    }

    fn prepare_rename_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<PrepareRenameResult, LspSessionError> {
        self.prepare_rename(path, text, position)
            .map_err(rename_to_lsp_session_error)
    }

    fn rename_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
        new_name: &str,
    ) -> Result<RawWorkspaceEdit, LspSessionError> {
        self.rename(path, text, position, new_name)
            .map_err(rename_to_lsp_session_error)
    }

    #[allow(dead_code)]
    fn rename(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
        new_name: &str,
    ) -> Result<RawWorkspaceEdit, RenameNavigationError>;

    /// Test/`testing`-only: force this session into the "dead" state.
    ///
    /// `LspClientAdapter` kills its real OS process so the reader thread observes
    /// stdout EOF and sets `dead_flag` through the production detection path — the
    /// same sequence an external crash triggers. `FakeSession` flips its in-memory
    /// flag. No default body: every session decides how it dies.
    #[allow(dead_code)]
    #[cfg(any(test, feature = "testing"))]
    fn kill_for_test(&self);
}

// ── SessionSpawner trait ──────────────────────────────────────────────────────

/// Factory that the pool calls to create a new session. Production uses
/// `RealSpawner`; tests inject `FakeSpawner` via `SessionPool::with_spawner`.
pub trait SessionSpawner: Send + Sync {
    /// Spawn (or construct) a session for the given language config, rooted at
    /// `root`, optionally wired to `push_tx` for push delivery.
    fn spawn(
        &self,
        cfg: &LspServerConfig,
        language_id: &str,
        root: PathBuf,
        workspace_root: &std::path::Path,
        push_tx: Option<DiagnosticsSender>,
        operation_timeout: Option<Duration>,
    ) -> Result<Arc<dyn PooledSession>, LspSessionError>;
}

// ── RealSpawner ───────────────────────────────────────────────────────────────

/// Production spawner: calls `LspClientAdapter::spawn` and boxes it as
/// `Arc<dyn PooledSession>`.
pub struct RealSpawner;

impl SessionSpawner for RealSpawner {
    fn spawn(
        &self,
        cfg: &LspServerConfig,
        language_id: &str,
        root: PathBuf,
        workspace_root: &std::path::Path,
        push_tx: Option<DiagnosticsSender>,
        operation_timeout: Option<Duration>,
    ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
        use crate::lsp_adapter::LspClientAdapter;

        let resolved = resolve_lsp_command(
            &cfg.command,
            workspace_root,
            std::env::var_os("PATH").as_deref(),
        )
        .map_err(lsp_command_to_session_error)?;
        let adapter = LspClientAdapter::spawn_resolved(
            &resolved.executable,
            &cfg.args,
            cfg.extensions.clone(),
            language_id.to_owned(),
            super::SessionRoots {
                project: &root,
                workspace: workspace_root,
            },
            push_tx,
            operation_timeout,
        )?;
        Ok(Arc::new(adapter))
    }
}

// (DiagnosticsReader / NoOpDiagnosticsReader now live in
//  core_engine::adapters::mcp::diagnostics — the hand-rolled `transport` module
//  was removed in the rmcp migration.)

// ── PoolEntry ─────────────────────────────────────────────────────────────────

struct PoolEntry {
    session: Arc<dyn PooledSession>,
    last_used: Instant,
    active_operations: Arc<AtomicUsize>,
}

impl PoolEntry {
    fn lease(&self) -> PooledSessionLease {
        self.active_operations.fetch_add(1, Ordering::Relaxed);
        PooledSessionLease {
            session: Arc::clone(&self.session),
            active_operations: Arc::clone(&self.active_operations),
        }
    }
}

struct PooledSessionLease {
    session: Arc<dyn PooledSession>,
    active_operations: Arc<AtomicUsize>,
}

impl std::ops::Deref for PooledSessionLease {
    type Target = dyn PooledSession;

    fn deref(&self) -> &Self::Target {
        self.session.as_ref()
    }
}

impl Drop for PooledSessionLease {
    fn drop(&mut self) {
        self.active_operations.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SessionKey {
    language: String,
    root: PathBuf,
}

// ── SessionPool ───────────────────────────────────────────────────────────────

/// Manages one resident LSP session per configured language and project root.
///
/// Constructed with `new` (production) or `with_spawner` (test seam).
pub struct SessionPool {
    /// Language and discovered project root → live session entry.
    sessions: Mutex<HashMap<SessionKey, PoolEntry>>,
    spawner: Arc<dyn SessionSpawner>,
    /// language name → `LspServerConfig` (immutable after construction).
    lang_index: HashMap<String, LspServerConfig>,
    /// file extension → language name (immutable after construction; O(1) lookup).
    ext_index: HashMap<String, String>,
    workspace_root: PathBuf,
    idle_timeout: Option<Duration>,
    push_tx: Option<DiagnosticsSender>,
    operation_timeout: Option<Duration>,
}

impl SessionPool {
    /// One manifest can interest multiple language sessions, including sessions
    /// that do not serve the manifest's extension. Never spawn a server for a watch.
    pub(crate) fn watched_file_changed(&self, rel_path: &str, kind: lsp_types::FileChangeType) {
        let (sessions, evicted) = {
            let mut resident = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let evicted = self.sweep_inactive_entries(&mut resident, Instant::now());
            let sessions: Vec<_> = resident
                .iter()
                .map(|(key, entry)| (key.root.clone(), entry.lease()))
                .collect();
            drop(resident);
            (sessions, evicted)
        };
        drop(evicted);
        if sessions.is_empty() {
            return;
        }
        let path = self.workspace_root.join(rel_path);
        for (root, session) in sessions {
            session.watched_file_changed(&path, &root, kind);
        }
    }

    #[must_use]
    pub(crate) fn operation_timeout(&self) -> Option<Duration> {
        self.operation_timeout
    }

    pub fn plan_safe_delete(
        &self,
        request: &SafeDeleteSemanticRequest,
        read_content: &mut dyn FnMut(&str) -> Result<String, LspSessionError>,
    ) -> Result<SafeDeleteSemanticOutcome, LspSessionError> {
        let path = RelativePath::new(request.declaration.path.clone());
        self.session_for_lsp(&path)?
            .plan_safe_delete(request, read_content)
    }

    pub fn plan_path_rename(
        &self,
        request: &PathRenamePlanningRequest,
    ) -> Result<RawWorkspaceEdit, PathRenameError> {
        let Some(route) = request
            .moves
            .iter()
            .find(|path_move| path_move.kind == extension_protocol::messages::PathMoveKind::File)
            .or_else(|| request.moves.first())
        else {
            return Err(PathRenameError {
                code: extension_protocol::messages::PathRenameErrorCode::SemanticBackend,
                path: None,
                message: "Semantic planning failed".to_owned(),
            });
        };
        let path = RelativePath::new(route.source.clone());
        self.session_for_lsp(&path)
            .map_err(path_rename_pool_error)?
            .plan_path_rename(request)
    }

    /// Production constructor: uses `RealSpawner` and no push channel.
    #[allow(dead_code)]
    #[must_use]
    pub fn new(
        config: LspConfig,
        workspace_root: PathBuf,
        operation_timeout: Option<Duration>,
    ) -> Self {
        Self::with_spawner(
            config,
            workspace_root,
            Arc::new(RealSpawner),
            None,
            operation_timeout,
        )
    }

    /// Test seam constructor: inject `spawner` and optionally a `push_tx`.
    #[must_use]
    pub fn with_spawner(
        config: LspConfig,
        workspace_root: PathBuf,
        spawner: Arc<dyn SessionSpawner>,
        push_tx: Option<DiagnosticsSender>,
        operation_timeout: Option<Duration>,
    ) -> Self {
        let mut lang_index = HashMap::new();
        let mut ext_index = HashMap::new();
        for (lang, cfg) in &config.servers {
            for ext in &cfg.extensions {
                ext_index.insert(ext.clone(), lang.clone());
            }
            lang_index.insert(lang.clone(), cfg.clone());
        }
        Self {
            sessions: Mutex::new(HashMap::new()),
            spawner,
            lang_index,
            ext_index,
            workspace_root,
            idle_timeout: config.idle_timeout,
            push_tx,
            operation_timeout,
        }
    }

    /// Resolve the language name for a relative path from its extension.
    /// O(1), no lock — reads the immutable `ext_index`.
    fn lang_for_path(&self, path: &RelativePath) -> Option<&str> {
        let ext = path.as_str().rsplit_once('.')?.1;
        self.ext_index.get(ext).map(String::as_str)
    }

    fn session_key_for_path(&self, language: &str, path: &RelativePath) -> SessionKey {
        let absolute_path = self.workspace_root.join(path.as_str());
        let file_dir = absolute_path.parent().unwrap_or(&self.workspace_root);
        let root =
            super::discovery::discover_workspace_root(file_dir, &self.workspace_root, language);
        SessionKey {
            language: language.to_owned(),
            root,
        }
    }

    fn existing_session_for_path(&self, path: &RelativePath) -> Option<PooledSessionLease> {
        let key = self
            .lang_for_path(path)
            .map(|language| self.session_key_for_path(language, path));
        let (lease, evicted) = {
            let now = Instant::now();
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let evicted = self.sweep_inactive_entries(&mut sessions, now);
            let lease = key.and_then(|key| {
                sessions.get_mut(&key).map(|entry| {
                    entry.last_used = now;
                    entry.lease()
                })
            });
            (lease, evicted)
        };
        drop(evicted);
        lease
    }

    fn sweep_inactive_entries(
        &self,
        sessions: &mut HashMap<SessionKey, PoolEntry>,
        now: Instant,
    ) -> Vec<PoolEntry> {
        let inactive: Vec<_> = sessions
            .iter()
            .filter_map(|(key, entry)| {
                let dead = entry.session.is_dead();
                let idle = self.idle_timeout.is_some_and(|timeout| {
                    now.saturating_duration_since(entry.last_used) > timeout
                        && entry.active_operations.load(Ordering::Acquire) == 0
                });
                (dead || idle).then(|| key.clone())
            })
            .collect();
        inactive
            .into_iter()
            .filter_map(|key| sessions.remove(&key))
            .collect()
    }

    /// Get the live session for `lang`, spawning one if absent, dead, or idle.
    ///
    /// Lock discipline: the pool lock is acquired to look up or remove the entry,
    /// then DROPPED before calling `spawner.spawn()` (which may block on I/O),
    /// then re-acquired to insert the new session. A concurrent "loser" that also
    /// spawned will have its Arc dropped here → `Drop::drop` kills the child.
    fn get_or_spawn(
        &self,
        lang: &str,
        path: &RelativePath,
    ) -> Result<PooledSessionLease, LspSessionError> {
        let key = self.session_key_for_path(lang, path);
        let root = key.root.clone();

        // Phase 1: sweep and look up under lock.
        let (existing, evicted) = {
            let now = Instant::now();
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let evicted = self.sweep_inactive_entries(&mut sessions, now);
            let existing = sessions.get_mut(&key).map(|entry| {
                entry.last_used = now;
                entry.lease()
            });
            (existing, evicted)
        };
        // Dropping the last session owner can wait for the OS process to exit.
        drop(evicted);
        if let Some(existing) = existing {
            return Ok(existing);
        }
        // Phase 2: spawn outside the lock (may block on process I/O).
        let cfg = self
            .lang_index
            .get(lang)
            .ok_or(LspSessionError::Unconfigured)?;
        let session = self.spawner.spawn(
            cfg,
            lang,
            root,
            &self.workspace_root,
            self.push_tx.clone(),
            self.operation_timeout,
        )?;

        // Phase 3: re-acquire to insert; discard concurrent loser.
        let (lease, loser, evicted) = {
            let now = Instant::now();
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let evicted = self.sweep_inactive_entries(&mut sessions, now);
            let (lease, loser) = match sessions.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    entry.get_mut().last_used = now;
                    (entry.get().lease(), Some(session))
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let entry = entry.insert(PoolEntry {
                        session,
                        last_used: now,
                        active_operations: Arc::new(AtomicUsize::new(0)),
                    });
                    (entry.lease(), None)
                }
            };
            (lease, loser, evicted)
        };
        drop(evicted);
        drop(loser);
        Ok(lease)
    }

    /// Return the last published diagnostics for the given LSP URI.
    /// Routes the URI's extension to the (already-spawned) session via
    /// `session.diagnostics_for(uri)`. Returns `[]` when no live session or URI.
    #[allow(dead_code)]
    pub fn diagnostics_for_uri(&self, uri: &str) -> Vec<Diagnostic> {
        // Extract extension from URI path (e.g. "file:///w/src/main.rs" → "rs").
        let ext = uri.rsplit_once('.').map(|(_, e)| e).unwrap_or("");
        let lang = match self.ext_index.get(ext) {
            Some(l) => l.as_str(),
            None => return vec![],
        };
        let (sessions, evicted) = {
            let mut resident = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let evicted = self.sweep_inactive_entries(&mut resident, Instant::now());
            let sessions = resident
                .iter()
                .filter(|(key, _)| key.language == lang)
                .map(|(_, entry)| entry.lease())
                .collect::<Vec<_>>();
            (sessions, evicted)
        };
        drop(evicted);
        sessions
            .into_iter()
            .find_map(|session| {
                let diagnostics = session.diagnostics_for(uri);
                (!diagnostics.is_empty()).then_some(diagnostics)
            })
            .unwrap_or_default()
    }

    pub fn diagnostics_for_path(&self, path: &RelativePath) -> Vec<Diagnostic> {
        let uri = super::path_to_uri(&self.workspace_root.join(path.as_str()));
        self.diagnostics_for_uri(&uri)
    }

    /// Whether the pool is configured to handle files with this path's extension.
    /// O(1), no lock — reads the immutable `ext_index`.
    #[must_use]
    pub fn serves(&self, path: &RelativePath) -> bool {
        self.lang_for_path(path).is_some()
    }

    #[must_use]
    pub fn binding_for(&self, path: &RelativePath) -> Option<(&str, &str)> {
        let language = self.lang_for_path(path)?;
        let command = self.lang_index.get(language)?.command.as_str();
        Some((language, command))
    }

    /// Return the static resource URI list: one `lsp://<lang>/diagnostics` entry
    /// per configured language. Called at startup by `main.rs` and passed to
    /// `serve_with_push` as the `resource_uris` list for `resources/list`.
    /// No pool lock — reads the immutable `lang_index`.
    #[allow(dead_code)]
    #[must_use]
    pub fn resource_uris(&self) -> Vec<String> {
        self.lang_index
            .keys()
            .map(|lang| format!("lsp://{lang}/diagnostics"))
            .collect()
    }

    /// Test-only: backdate `last_used` for `lang` by `by` so idle eviction fires
    /// on the next request without requiring a real `sleep`.
    #[cfg(test)]
    pub fn backdate_last_used_for_test(&self, lang: &str, by: Duration) {
        let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((_, entry)) = sessions.iter_mut().find(|(key, _)| key.language == lang) {
            entry.last_used -= by;
        }
    }

    /// Test-only: simulate a crash for the session serving `lang` by calling
    /// `kill_for_test()` on it. The pool's next `get_or_spawn` for that language
    /// will detect `is_dead() == true` and re-spawn a fresh session (AC4).
    ///
    /// Returns `true` when the session was found and signalled; `false` when no
    /// live session exists for `lang` (e.g. first request has not happened yet).
    #[allow(dead_code)]
    #[cfg(any(test, feature = "testing"))]
    pub fn kill_session_for_test(&self, lang: &str) -> bool {
        // Clone the Arc and drop the pool lock before `kill_for_test`: the real
        // session's `kill_for_test` locks `inner`, so we must not hold the pool
        // (tier-0) lock across it (lock-ordering discipline).
        let session = {
            let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            sessions
                .iter()
                .find(|(key, _)| key.language == lang)
                .map(|(_, entry)| Arc::clone(&entry.session))
        };
        match session {
            Some(session) => {
                session.kill_for_test();
                true
            }
            None => false,
        }
    }

    /// Test/`testing`-only: whether the session for `lang` is currently detected
    /// dead. The AC4 e2e polls this after a real process kill to confirm the
    /// reader-thread EOF → `dead_flag` detection chain fired, before asserting
    /// the pool re-spawns. `None` when no session exists for `lang`.
    #[allow(dead_code)]
    #[cfg(any(test, feature = "testing"))]
    pub fn session_is_dead_for_test(&self, lang: &str) -> Option<bool> {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        sessions
            .iter()
            .find(|(key, _)| key.language == lang)
            .map(|(_, entry)| entry.session.is_dead())
    }
}

fn path_rename_pool_error(error: LspSessionError) -> PathRenameError {
    let code = match error {
        LspSessionError::Unconfigured | LspSessionError::CapabilityUnavailable => {
            extension_protocol::messages::PathRenameErrorCode::SemanticUnsupported
        }
        _ => extension_protocol::messages::PathRenameErrorCode::SemanticBackend,
    };
    PathRenameError {
        code,
        path: None,
        message:
            if code == extension_protocol::messages::PathRenameErrorCode::SemanticUnsupported {
                "Semantic rename is unavailable"
            } else {
                "Semantic planning failed"
            }
            .to_owned(),
    }
}

// ── Port impls on SessionPool ─────────────────────────────────────────────────
//
// Each port impl routes by extension → language → get_or_spawn → session method.
// The pool lock is never held while doing session I/O.

impl CodeIntelligencePort for SessionPool {
    fn check(&self, path: &RelativePath, text: &str) -> Result<Vec<Diagnostic>, CodeIntelError> {
        self.check_lsp(path, text)
            .map_err(lsp_session_to_code_intel_error)
    }
}

impl NavigationPort for SessionPool {
    fn definition(
        &self,
        path: &RelativePath,
        text: &str,
        position: core_engine::domain::code_intel::Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, CodeIntelError> {
        self.definition_lsp(path, text, position)
            .map_err(lsp_session_to_code_intel_error)
    }

    fn implementations(
        &self,
        path: &RelativePath,
        text: &str,
        position: core_engine::domain::code_intel::Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, CodeIntelError> {
        self.implementations_lsp(path, text, position)
            .map_err(lsp_session_to_code_intel_error)
    }

    fn references(
        &self,
        path: &RelativePath,
        text: &str,
        position: core_engine::domain::code_intel::Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, CodeIntelError> {
        self.references_lsp(path, text, position)
            .map_err(lsp_session_to_code_intel_error)
    }

    fn hover(
        &self,
        path: &RelativePath,
        text: &str,
        position: core_engine::domain::code_intel::Position,
    ) -> Result<Option<core_engine::domain::code_intel::Hover>, CodeIntelError> {
        self.hover_lsp(path, text, position)
            .map_err(lsp_session_to_code_intel_error)
    }

    fn document_symbols(
        &self,
        path: &RelativePath,
        text: &str,
    ) -> Result<Vec<core_engine::domain::code_intel::Symbol>, CodeIntelError> {
        let lang = self
            .lang_for_path(path)
            .ok_or(CodeIntelError::Unsupported)?
            .to_owned();
        let session = self
            .get_or_spawn(&lang, path)
            .map_err(lsp_session_to_code_intel_error)?;
        session.document_symbols(path, text)
    }

    fn prepare_rename(
        &self,
        path: &RelativePath,
        text: &str,
        position: core_engine::domain::code_intel::Position,
    ) -> Result<PrepareRenameResult, RenameNavigationError> {
        self.prepare_rename_lsp(path, text, position)
            .map_err(lsp_session_to_rename_error)
    }
}

impl SessionPool {
    #[allow(dead_code)]
    pub fn type_hierarchy_lsp(
        &self,
        query: &TypeHierarchyQuery,
        text: &str,
    ) -> Result<TypeHierarchyResult, LspSessionError> {
        let path = RelativePath::new(query.path.clone());
        self.session_for_lsp(&path)?.type_hierarchy_lsp(query, text)
    }

    pub fn check_lsp(
        &self,
        path: &RelativePath,
        text: &str,
    ) -> Result<Vec<Diagnostic>, LspSessionError> {
        self.session_for_lsp(path)?.check_lsp(path, text)
    }

    pub fn definition_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, LspSessionError> {
        self.session_for_lsp(path)?
            .definition_lsp(path, text, position)
    }

    pub fn references_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, LspSessionError> {
        self.session_for_lsp(path)?
            .references_lsp(path, text, position)
    }

    pub fn implementations_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<core_engine::domain::code_intel::Location>, LspSessionError> {
        self.session_for_lsp(path)?
            .implementations_lsp(path, text, position)
    }

    pub fn hover_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Option<core_engine::domain::code_intel::Hover>, LspSessionError> {
        self.session_for_lsp(path)?.hover_lsp(path, text, position)
    }

    pub fn prepare_rename_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<PrepareRenameResult, LspSessionError> {
        self.session_for_lsp(path)?
            .prepare_rename_lsp(path, text, position)
    }

    pub fn rename_lsp(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
        new_name: &str,
    ) -> Result<RawWorkspaceEdit, LspSessionError> {
        self.session_for_lsp(path)?
            .rename_lsp(path, text, position, new_name)
    }

    fn session_for_lsp(&self, path: &RelativePath) -> Result<PooledSessionLease, LspSessionError> {
        let lang = self
            .lang_for_path(path)
            .ok_or(LspSessionError::Unconfigured)?
            .to_owned();
        self.get_or_spawn(&lang, path)
    }

    #[allow(dead_code)]
    pub fn rename(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
        new_name: &str,
    ) -> Result<RawWorkspaceEdit, RenameNavigationError> {
        self.rename_lsp(path, text, position, new_name)
            .map_err(lsp_session_to_rename_error)
    }
}

fn lsp_session_to_rename_error(error: LspSessionError) -> RenameNavigationError {
    match error {
        LspSessionError::Unconfigured | LspSessionError::CapabilityUnavailable => {
            RenameNavigationError::UnsupportedLanguage
        }
        LspSessionError::NotRenameable => RenameNavigationError::NotRenameable,
        error @ (LspSessionError::WorkspaceExternal | LspSessionError::Backend(_)) => {
            RenameNavigationError::Backend(error.to_string())
        }
    }
}

fn lsp_session_to_code_intel_error(error: LspSessionError) -> CodeIntelError {
    match error {
        LspSessionError::Unconfigured | LspSessionError::CapabilityUnavailable => {
            CodeIntelError::Unsupported
        }
        error => CodeIntelError::Backend(error.to_string()),
    }
}

fn code_intel_to_lsp_session_error(error: CodeIntelError) -> LspSessionError {
    match error {
        CodeIntelError::Unsupported => LspSessionError::CapabilityUnavailable,
        CodeIntelError::Backend(_) => {
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerError)
        }
    }
}

fn rename_to_lsp_session_error(error: RenameNavigationError) -> LspSessionError {
    match error {
        RenameNavigationError::UnsupportedLanguage => LspSessionError::CapabilityUnavailable,
        RenameNavigationError::NotRenameable => LspSessionError::NotRenameable,
        RenameNavigationError::Backend(_) => {
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerError)
        }
    }
}

fn lsp_command_to_session_error(error: LspCommandError) -> LspSessionError {
    use extension_protocol::LspOutcomeCode;

    let code = match error {
        LspCommandError::InvalidCommand => LspOutcomeCode::InvalidCommand,
        LspCommandError::ServerMissing => LspOutcomeCode::ServerMissing,
        LspCommandError::ServerNotExecutable => LspOutcomeCode::ServerNotExecutable,
        LspCommandError::ServerLaunchFailed => LspOutcomeCode::ServerLaunchFailed,
    };
    LspSessionError::Backend(code)
}

impl DocumentSyncPort for SessionPool {
    /// O(1), no lock — reads the immutable `ext_index`.
    fn serves(&self, path: &RelativePath) -> bool {
        self.lang_for_path(path).is_some()
    }

    fn document_opened(&self, path: &RelativePath, text: &str) {
        let Some(lang) = self.lang_for_path(path).map(str::to_owned) else {
            return;
        };
        if let Ok(session) = self.get_or_spawn(&lang, path) {
            session.document_opened(path, text);
        }
    }

    fn document_changed(&self, path: &RelativePath, text: &str) {
        let Some(lang) = self.lang_for_path(path).map(str::to_owned) else {
            return;
        };
        if let Ok(session) = self.get_or_spawn(&lang, path) {
            session.document_changed(path, text);
        }
    }

    fn document_closed(&self, path: &RelativePath) {
        if let Some(session) = self.existing_session_for_path(path) {
            session.document_closed(path);
        }
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::lsp_adapter::LspClientAdapter;
    use crate::lsp_adapter::decode::{WorkspaceEditDecodeError, decode_workspace_edit};
    use core_engine::adapters::config::lsp::{LspConfig, LspServerConfig};
    use core_engine::domain::RelativePath;
    use core_engine::ports::CodeIntelError;
    use extension_protocol::messages::{
        PathMove, PathMoveKind, PathRenameErrorCode, PathRenameSemanticPolicy,
    };
    use lsp_types::WorkspaceEdit;
    use std::collections::{BTreeMap, VecDeque};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex, mpsc};
    use std::time::Duration;

    const TEST_DIAGNOSTICS_DEADLINE: Duration = Duration::from_secs(2);

    fn path_rename_request() -> PathRenamePlanningRequest {
        PathRenamePlanningRequest {
            moves: vec![
                PathMove {
                    source: "src/old".to_owned(),
                    destination: "src/new".to_owned(),
                    kind: PathMoveKind::Directory,
                },
                PathMove {
                    source: "src/old/child.rs".to_owned(),
                    destination: "src/new/child.rs".to_owned(),
                    kind: PathMoveKind::File,
                },
            ],
            semantic_policy: PathRenameSemanticPolicy::Required,
        }
    }

    fn path_rename_adapter(
        workspace: &tempfile::TempDir,
        mode: &str,
    ) -> (LspClientAdapter, PathBuf) {
        let requests = workspace.path().join("requests.jsonrpc");
        let binary = fixture_lsp_server::binary_path();
        (
            LspClientAdapter::spawn(
                binary.to_str().expect("fixture path is UTF-8"),
                &[mode.to_owned(), requests.display().to_string()],
                vec!["rs".to_owned()],
                "rust".to_owned(),
                workspace.path().to_path_buf(),
                None,
                Some(TEST_DIAGNOSTICS_DEADLINE),
            )
            .expect("scripted language server must initialize"),
            requests,
        )
    }

    #[test]
    fn path_rename_supported_planning_returns_raw_edit_for_complete_move_set() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let (adapter, requests_path) = path_rename_adapter(&workspace, "path_rename_supported");

        let edit = adapter
            .plan_path_rename(&path_rename_request())
            .expect("willRenameFiles must return the raw workspace edit");

        assert_eq!(edit, WorkspaceEdit::default());
        let requests = (0..100)
            .find_map(|_| {
                let captured = std::fs::read_to_string(&requests_path).unwrap_or_default();
                if captured.contains("workspace/willRenameFiles") {
                    Some(captured)
                } else {
                    std::thread::sleep(Duration::from_millis(10));
                    None
                }
            })
            .expect("server must receive the path-rename request");
        let messages = requests
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect::<Vec<_>>();
        let initialize = messages
            .iter()
            .find(|message| message["method"] == "initialize")
            .expect("initialize request captured");
        assert_eq!(
            initialize["params"]["capabilities"]["workspace"]["fileOperations"]["willRename"],
            true
        );
        let request = messages
            .iter()
            .find(|message| message["method"] == "workspace/willRenameFiles")
            .expect("rename request captured");
        let root = workspace.path().display();
        assert_eq!(
            *request,
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "workspace/willRenameFiles",
                "params": {
                    "files": [
                        {
                            "oldUri": format!("file://{root}/src/old"),
                            "newUri": format!("file://{root}/src/new")
                        },
                        {
                            "oldUri": format!("file://{root}/src/old/child.rs"),
                            "newUri": format!("file://{root}/src/new/child.rs")
                        }
                    ]
                }
            }),
            "planning must send exactly the normalized complete move set in order"
        );
    }

    #[test]
    fn path_rename_absent_capability_is_semantic_unsupported() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let (adapter, _) = path_rename_adapter(&workspace, "path_rename_unsupported");

        let error = adapter
            .plan_path_rename(&path_rename_request())
            .expect_err("missing willRename capability must be unsupported");

        assert_eq!(error.code, PathRenameErrorCode::SemanticUnsupported);
        assert_eq!(error.message, "Semantic rename is unavailable");
    }

    #[test]
    fn path_rename_malformed_edit_is_sanitized_semantic_backend() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let sentinel = "PRIVATE_BACKEND_DETAIL";
        let (adapter, _) = path_rename_adapter(&workspace, "path_rename_malformed");

        let error = adapter
            .plan_path_rename(&path_rename_request())
            .expect_err("malformed workspace edit must fail planning");

        assert_eq!(error.code, PathRenameErrorCode::SemanticBackend);
        assert!(!error.message.contains(sentinel));
    }

    #[test]
    fn path_rename_resource_operation_rejects_the_complete_plan() {
        let raw: RawWorkspaceEdit = serde_json::from_value(serde_json::json!({
            "documentChanges": [{
                "kind": "rename",
                "oldUri": "file:///workspace/src/old.rs",
                "newUri": "file:///workspace/src/new.rs"
            }]
        }))
        .expect("valid resource-operation workspace edit");

        let error = decode_workspace_edit(raw, std::path::Path::new("/workspace"), |_| {
            panic!("resource operations must reject before resolving file contents")
        })
        .expect_err("resource operations are unsupported");

        assert!(matches!(
            error,
            WorkspaceEditDecodeError::UnsupportedWorkspaceEdit { .. }
        ));
    }

    #[test]
    fn path_rename_null_result_is_an_empty_workspace_edit() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let (adapter, _) = path_rename_adapter(&workspace, "path_rename_null");
        assert_eq!(
            adapter.plan_path_rename(&path_rename_request()).unwrap(),
            WorkspaceEdit::default()
        );
    }

    #[test]
    fn path_rename_rejects_inconsistent_root_descendant_move_sets() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let (adapter, _) = path_rename_adapter(&workspace, "path_rename_supported");
        for moves in [
            vec![
                PathMove {
                    source: "src/old.rs".into(),
                    destination: "src/new.rs".into(),
                    kind: PathMoveKind::File,
                },
                PathMove {
                    source: "src/old/child.rs".into(),
                    destination: "src/new/child.rs".into(),
                    kind: PathMoveKind::File,
                },
            ],
            vec![
                PathMove {
                    source: "src/old".into(),
                    destination: "src/new".into(),
                    kind: PathMoveKind::Directory,
                },
                PathMove {
                    source: "unrelated.rs".into(),
                    destination: "z.rs".into(),
                    kind: PathMoveKind::File,
                },
            ],
            vec![
                PathMove {
                    source: "src/old".into(),
                    destination: "src/new".into(),
                    kind: PathMoveKind::Directory,
                },
                PathMove {
                    source: "src/old/child.rs".into(),
                    destination: "src/wrong/child.rs".into(),
                    kind: PathMoveKind::File,
                },
            ],
            vec![
                PathMove {
                    source: "src/old".into(),
                    destination: "src/new".into(),
                    kind: PathMoveKind::Directory,
                },
                PathMove {
                    source: "src/old/nested".into(),
                    destination: "src/new/nested".into(),
                    kind: PathMoveKind::Directory,
                },
            ],
        ] {
            let error = adapter
                .plan_path_rename(&PathRenamePlanningRequest {
                    moves,
                    semantic_policy: PathRenameSemanticPolicy::Required,
                })
                .expect_err("inconsistent move set must be rejected");
            assert_eq!(error.code, PathRenameErrorCode::SemanticBackend);
        }
    }

    #[test]
    fn path_rename_routes_through_the_resident_session_pool() {
        let spawner = FakeSpawner::new();
        spawner.register("rust", FakeSession::new());
        let pool = pool_with_spawner(rust_config(), spawner.clone());

        let error = pool.plan_path_rename(&path_rename_request()).unwrap_err();

        assert_eq!(error.code, PathRenameErrorCode::SemanticUnsupported);
        assert_eq!(spawner.spawn_count("rust"), 1);
    }

    #[test]
    fn path_rename_reader_crash_is_sanitized_semantic_backend() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let (adapter, _) = path_rename_adapter(&workspace, "path_rename_crash");

        let error = adapter
            .plan_path_rename(&path_rename_request())
            .expect_err("reader exit must fail planning without terminating the host");

        assert_eq!(error.code, PathRenameErrorCode::SemanticBackend);
        assert_eq!(error.message, "Semantic planning failed");
    }

    #[test]
    fn path_rename_timeout_is_sanitized_semantic_backend() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let (adapter, _) = path_rename_adapter(&workspace, "path_rename_timeout");

        let error = adapter
            .plan_path_rename(&path_rename_request())
            .expect_err("request timeout must fail planning without terminating the host");

        assert_eq!(error.code, PathRenameErrorCode::SemanticBackend);
        assert_eq!(error.message, "Semantic planning failed");
    }

    #[test]
    fn path_rename_decoder_contains_targets_hashes_exact_bytes_and_preserves_order() {
        let raw: RawWorkspaceEdit = serde_json::from_value(serde_json::json!({
            "documentChanges": [
                {
                    "textDocument": {"uri": "file:///workspace/src/b.rs", "version": null},
                    "edits": [{"range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 1}}, "newText": "B"}]
                },
                {
                    "textDocument": {"uri": "file:///workspace/src/a.rs", "version": null},
                    "edits": [{"range": {"start": {"line": 0, "character": 1}, "end": {"line": 0, "character": 2}}, "newText": "A"}]
                }
            ]
        }))
        .expect("valid text-only workspace edit");
        let mut resolved = Vec::new();

        let spans = decode_workspace_edit(raw, std::path::Path::new("/workspace"), |path| {
            resolved.push(path.to_owned());
            Ok(match path {
                "src/b.rs" => "bravo",
                "src/a.rs" => "alpha",
                _ => panic!("decoder exposed a non-workspace-relative path: {path}"),
            }
            .to_owned())
        })
        .expect("contained text edits must decode");

        assert_eq!(resolved, ["src/b.rs", "src/a.rs"]);
        assert_eq!(
            spans
                .iter()
                .map(|span| span.path.as_str())
                .collect::<Vec<_>>(),
            ["src/b.rs", "src/a.rs"]
        );
        assert_eq!(
            spans[0].base_hash.as_deref(),
            Some(core_engine::domain::mutation::compute_content_version(b"bravo").as_str())
        );
        assert_eq!(
            spans[1].base_hash.as_deref(),
            Some(core_engine::domain::mutation::compute_content_version(b"alpha").as_str())
        );

        let external: RawWorkspaceEdit = serde_json::from_value(serde_json::json!({
            "changes": {
                "file:///outside/private.rs": [{
                    "range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 0}},
                    "newText": "PRIVATE_REPLACEMENT"
                }]
            }
        }))
        .expect("valid external workspace edit");
        let external_error =
            decode_workspace_edit(external, std::path::Path::new("/workspace"), |_| {
                panic!("external targets must reject before content resolution")
            })
            .expect_err("external edit targets must be rejected");
        assert!(matches!(
            external_error,
            WorkspaceEditDecodeError::InvalidPath { .. }
        ));
    }

    // ── FakeSession ───────────────────────────────────────────────────────────

    pub(crate) struct FakeSession {
        dead: AtomicBool,
        check_calls: AtomicUsize,
        watched_file_block: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
        diagnostics_block: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
        type_hierarchy_calls: AtomicUsize,
        type_hierarchy_block: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
        implementation_calls: AtomicUsize,
        prepare_rename_calls: AtomicUsize,
        rename_calls: AtomicUsize,
        canned_diags: Vec<Diagnostic>,
        canned_implementations: Mutex<Vec<core_engine::domain::code_intel::Location>>,
        canned_prepare_rename: Mutex<Result<PrepareRenameResult, RenameNavigationError>>,
        canned_rename: Mutex<Result<RawWorkspaceEdit, RenameNavigationError>>,
        opened_documents: Mutex<std::collections::HashSet<String>>,
        document_events: Mutex<Vec<(String, String)>>,
        document_texts: Mutex<Vec<(String, String, String)>>,
        watched_events: Mutex<Vec<(PathBuf, PathBuf, lsp_types::FileChangeType)>>,
        drop_probe: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<bool>)>>,
    }

    impl FakeSession {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                dead: AtomicBool::new(false),
                check_calls: AtomicUsize::new(0),
                watched_file_block: Mutex::new(None),
                diagnostics_block: Mutex::new(None),
                type_hierarchy_calls: AtomicUsize::new(0),
                type_hierarchy_block: Mutex::new(None),
                implementation_calls: AtomicUsize::new(0),
                prepare_rename_calls: AtomicUsize::new(0),
                rename_calls: AtomicUsize::new(0),
                canned_diags: vec![],
                canned_implementations: Mutex::new(vec![
                    core_engine::domain::code_intel::Location {
                        path: RelativePath::new("src/impl.rs"),
                        range: core_engine::domain::code_intel::Range {
                            start: Position {
                                line: 3,
                                character: 1,
                            },
                            end: Position {
                                line: 3,
                                character: 5,
                            },
                        },
                    },
                ]),
                canned_prepare_rename: Mutex::new(Ok(PrepareRenameResult {
                    range: Some(core_engine::domain::code_intel::Range {
                        start: Position {
                            line: 0,
                            character: 4,
                        },
                        end: Position {
                            line: 0,
                            character: 8,
                        },
                    }),
                    placeholder: Some("name".to_owned()),
                })),
                canned_rename: Mutex::new(Ok(RawWorkspaceEdit {
                    changes: Some(std::collections::HashMap::new()),
                    document_changes: None,
                    change_annotations: None,
                })),
                opened_documents: Mutex::new(std::collections::HashSet::new()),
                document_events: Mutex::new(Vec::new()),
                document_texts: Mutex::new(Vec::new()),
                watched_events: Mutex::new(Vec::new()),
                drop_probe: Mutex::new(None),
            })
        }

        fn set_dead(&self) {
            self.dead.store(true, Ordering::Relaxed);
        }

        pub(crate) fn calls(&self) -> usize {
            self.check_calls.load(Ordering::Relaxed)
        }

        pub(crate) fn document_events(&self) -> Vec<(String, String)> {
            self.document_events.lock().unwrap().clone()
        }

        pub(crate) fn document_texts(&self) -> Vec<(String, String, String)> {
            self.document_texts.lock().unwrap().clone()
        }

        pub(crate) fn watched_events(&self) -> Vec<(PathBuf, PathBuf, lsp_types::FileChangeType)> {
            self.watched_events.lock().unwrap().clone()
        }

        fn block_next_watched_file_change(
            &self,
            entered: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
        ) {
            *self.watched_file_block.lock().unwrap() = Some((entered, release));
        }

        fn block_next_diagnostics_read(
            &self,
            entered: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
        ) {
            *self.diagnostics_block.lock().unwrap() = Some((entered, release));
        }

        fn type_hierarchy_calls(&self) -> usize {
            self.type_hierarchy_calls.load(Ordering::Relaxed)
        }

        fn block_next_type_hierarchy_call(
            &self,
            entered: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
        ) {
            *self.type_hierarchy_block.lock().unwrap() = Some((entered, release));
        }

        fn implementation_calls(&self) -> usize {
            self.implementation_calls.load(Ordering::Relaxed)
        }

        fn prepare_rename_calls(&self) -> usize {
            self.prepare_rename_calls.load(Ordering::Relaxed)
        }

        fn rename_calls(&self) -> usize {
            self.rename_calls.load(Ordering::Relaxed)
        }

        fn probe_drop_with(&self, started: mpsc::Sender<()>, result: mpsc::Receiver<bool>) {
            *self.drop_probe.lock().unwrap() = Some((started, result));
        }
    }

    impl Drop for FakeSession {
        fn drop(&mut self) {
            let Some((started, result)) = self.drop_probe.get_mut().unwrap().take() else {
                return;
            };
            let _ = started.send(());
            assert!(
                result.recv_timeout(Duration::from_secs(1)).unwrap_or(false),
                "evicted sessions must be dropped after releasing the pool mutex"
            );
        }
    }

    impl PooledSession for FakeSession {
        fn watched_file_changed(
            &self,
            path: &std::path::Path,
            project_root: &std::path::Path,
            kind: lsp_types::FileChangeType,
        ) {
            if let Some((entered, release)) = self.watched_file_block.lock().unwrap().take() {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            self.watched_events.lock().unwrap().push((
                path.to_path_buf(),
                project_root.to_path_buf(),
                kind,
            ));
        }
        fn plan_safe_delete(
            &self,
            request: &SafeDeleteSemanticRequest,
            read_content: &mut dyn FnMut(&str) -> Result<String, LspSessionError>,
        ) -> Result<SafeDeleteSemanticOutcome, LspSessionError> {
            let _ = read_content(&request.declaration.path)?;
            Ok(SafeDeleteSemanticOutcome::CapabilityUnavailable)
        }

        fn plan_path_rename(
            &self,
            _request: &PathRenamePlanningRequest,
        ) -> Result<RawWorkspaceEdit, PathRenameError> {
            Err(PathRenameError {
                code: PathRenameErrorCode::SemanticUnsupported,
                path: None,
                message: "Semantic rename is unavailable".to_owned(),
            })
        }

        fn is_dead(&self) -> bool {
            self.dead.load(Ordering::Relaxed)
        }

        fn shared_state(&self) -> SharedState {
            Arc::new((
                Mutex::new(crate::lsp_adapter::SessionStateInner::default()),
                std::sync::Condvar::new(),
            ))
        }

        fn diagnostics_for(&self, _uri: &str) -> Vec<Diagnostic> {
            if let Some((entered, release)) = self.diagnostics_block.lock().unwrap().take() {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            self.canned_diags.clone()
        }

        fn type_hierarchy_lsp(
            &self,
            _: &TypeHierarchyQuery,
            _: &str,
        ) -> Result<TypeHierarchyResult, LspSessionError> {
            self.type_hierarchy_calls.fetch_add(1, Ordering::Relaxed);
            if let Some((entered, release)) = self.type_hierarchy_block.lock().unwrap().take() {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            Ok(TypeHierarchyResult {
                supported: true,
                supertypes: Vec::new(),
                subtypes: Vec::new(),
                outcome: None,
            })
        }

        fn rename(
            &self,
            _: &RelativePath,
            _: &str,
            _: Position,
            _: &str,
        ) -> Result<RawWorkspaceEdit, RenameNavigationError> {
            self.rename_calls.fetch_add(1, Ordering::Relaxed);
            self.canned_rename.lock().unwrap().clone()
        }

        fn kill_for_test(&self) {
            self.set_dead();
        }
    }

    impl CodeIntelligencePort for FakeSession {
        fn check(
            &self,
            _path: &RelativePath,
            _text: &str,
        ) -> Result<Vec<Diagnostic>, CodeIntelError> {
            self.check_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.canned_diags.clone())
        }
    }

    impl NavigationPort for FakeSession {
        fn definition(
            &self,
            _: &RelativePath,
            _: &str,
            _: core_engine::domain::code_intel::Position,
        ) -> Result<Vec<core_engine::domain::code_intel::Location>, CodeIntelError> {
            Err(CodeIntelError::Unsupported)
        }

        fn implementations(
            &self,
            _: &RelativePath,
            _: &str,
            _: core_engine::domain::code_intel::Position,
        ) -> Result<Vec<core_engine::domain::code_intel::Location>, CodeIntelError> {
            self.implementation_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.canned_implementations.lock().unwrap().clone())
        }

        fn references(
            &self,
            _: &RelativePath,
            _: &str,
            _: core_engine::domain::code_intel::Position,
        ) -> Result<Vec<core_engine::domain::code_intel::Location>, CodeIntelError> {
            Err(CodeIntelError::Unsupported)
        }

        fn hover(
            &self,
            _: &RelativePath,
            _: &str,
            _: core_engine::domain::code_intel::Position,
        ) -> Result<Option<core_engine::domain::code_intel::Hover>, CodeIntelError> {
            Err(CodeIntelError::Unsupported)
        }

        fn document_symbols(
            &self,
            _: &RelativePath,
            _: &str,
        ) -> Result<Vec<core_engine::domain::code_intel::Symbol>, CodeIntelError> {
            Err(CodeIntelError::Unsupported)
        }

        fn prepare_rename(
            &self,
            _: &RelativePath,
            _: &str,
            _: core_engine::domain::code_intel::Position,
        ) -> Result<PrepareRenameResult, RenameNavigationError> {
            self.prepare_rename_calls.fetch_add(1, Ordering::Relaxed);
            self.canned_prepare_rename.lock().unwrap().clone()
        }
    }

    impl DocumentSyncPort for FakeSession {
        fn serves(&self, _: &RelativePath) -> bool {
            true
        }

        fn document_opened(&self, path: &RelativePath, text: &str) {
            self.opened_documents
                .lock()
                .unwrap()
                .insert(path.as_str().to_owned());
            self.document_events
                .lock()
                .unwrap()
                .push(("opened".to_owned(), path.as_str().to_owned()));
            self.document_texts.lock().unwrap().push((
                "opened".to_owned(),
                path.as_str().to_owned(),
                text.to_owned(),
            ));
        }

        fn document_changed(&self, path: &RelativePath, text: &str) {
            self.opened_documents
                .lock()
                .unwrap()
                .insert(path.as_str().to_owned());
            self.document_events
                .lock()
                .unwrap()
                .push(("changed".to_owned(), path.as_str().to_owned()));
            self.document_texts.lock().unwrap().push((
                "changed".to_owned(),
                path.as_str().to_owned(),
                text.to_owned(),
            ));
        }

        fn document_closed(&self, path: &RelativePath) {
            if self.opened_documents.lock().unwrap().remove(path.as_str()) {
                self.document_events
                    .lock()
                    .unwrap()
                    .push(("closed".to_owned(), path.as_str().to_owned()));
            }
        }
    }

    // ── FakeSpawner ───────────────────────────────────────────────────────────

    type SessionQueue = (VecDeque<Arc<FakeSession>>, usize);

    pub(crate) struct FakeSpawner {
        /// language → (sessions returned in registration order, spawn_count)
        per_lang: Mutex<HashMap<String, SessionQueue>>,
        failures: Mutex<HashMap<String, VecDeque<LspSessionError>>>,
        spawn_barrier: Mutex<Option<Arc<Barrier>>>,
        total_spawn_attempts: AtomicUsize,
    }

    impl FakeSpawner {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                per_lang: Mutex::new(HashMap::new()),
                failures: Mutex::new(HashMap::new()),
                spawn_barrier: Mutex::new(None),
                total_spawn_attempts: AtomicUsize::new(0),
            })
        }

        pub(crate) fn register(&self, lang: &str, session: Arc<FakeSession>) {
            self.per_lang
                .lock()
                .unwrap()
                .insert(lang.to_owned(), (VecDeque::from([session]), 0));
        }

        pub(crate) fn enqueue(&self, lang: &str, session: Arc<FakeSession>) {
            self.per_lang
                .lock()
                .unwrap()
                .get_mut(lang)
                .expect("language must be registered before enqueueing a session")
                .0
                .push_back(session);
        }

        pub(crate) fn spawn_count(&self, lang: &str) -> usize {
            self.per_lang
                .lock()
                .unwrap()
                .get(lang)
                .map(|(_, c)| *c)
                .unwrap_or(0)
        }

        pub(crate) fn total_spawn_attempts(&self) -> usize {
            self.total_spawn_attempts.load(Ordering::Relaxed)
        }

        pub(crate) fn fail_next(&self, lang: &str, error: LspSessionError) {
            self.failures
                .lock()
                .unwrap()
                .entry(lang.to_owned())
                .or_default()
                .push_back(error);
        }

        fn synchronize_next_spawns(&self, participants: usize) {
            *self.spawn_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(participants)));
        }
    }

    impl SessionSpawner for FakeSpawner {
        fn spawn(
            &self,
            _cfg: &LspServerConfig,
            language_id: &str,
            _root: PathBuf,
            _workspace_root: &std::path::Path,
            _push_tx: Option<DiagnosticsSender>,
            _operation_timeout: Option<Duration>,
        ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
            self.total_spawn_attempts.fetch_add(1, Ordering::Relaxed);
            let session = match self.per_lang.lock().unwrap().get_mut(language_id) {
                Some((sessions, count)) => {
                    let session = sessions
                        .get(*count)
                        .or_else(|| sessions.back())
                        .expect("registered language must have a fake session");
                    *count += 1;
                    Arc::clone(session)
                }
                None => {
                    return Err(LspSessionError::Backend(
                        extension_protocol::LspOutcomeCode::ServerError,
                    ));
                }
            };
            let failure = self
                .failures
                .lock()
                .unwrap()
                .get_mut(language_id)
                .and_then(VecDeque::pop_front);
            let barrier = self.spawn_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait();
            }
            failure.map_or_else(|| Ok(session as Arc<dyn PooledSession>), Err)
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    pub(crate) fn rust_config() -> LspConfig {
        let mut servers = BTreeMap::new();
        servers.insert(
            "rust".to_owned(),
            LspServerConfig {
                command: "rust-analyzer".to_owned(),
                extensions: vec!["rs".to_owned()],
                args: vec![],
            },
        );
        LspConfig {
            servers,
            idle_timeout: None,
        }
    }

    fn multi_lang_config() -> LspConfig {
        let mut servers = BTreeMap::new();
        servers.insert(
            "rust".to_owned(),
            LspServerConfig {
                command: "rust-analyzer".to_owned(),
                extensions: vec!["rs".to_owned()],
                args: vec![],
            },
        );
        servers.insert(
            "go".to_owned(),
            LspServerConfig {
                command: "gopls".to_owned(),
                extensions: vec!["go".to_owned()],
                args: vec![],
            },
        );
        LspConfig {
            servers,
            idle_timeout: None,
        }
    }

    pub(crate) fn pool_with_spawner(
        config: LspConfig,
        spawner: Arc<dyn SessionSpawner>,
    ) -> SessionPool {
        SessionPool::with_spawner(
            config,
            PathBuf::from("/workspace"),
            spawner,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        )
    }

    pub(crate) fn member_workspace() -> tempfile::TempDir {
        let workspace = tempfile::tempdir().unwrap();
        std::fs::write(
            workspace.path().join("Cargo.toml"),
            "[workspace]\nmembers = [\"crates/alpha\", \"crates/beta\"]\n",
        )
        .unwrap();
        for member in ["alpha", "beta"] {
            let root = workspace.path().join("crates").join(member);
            std::fs::create_dir_all(root.join("src")).unwrap();
            std::fs::write(
                root.join("Cargo.toml"),
                format!("[package]\nname = \"{member}\"\nversion = \"0.1.0\"\n"),
            )
            .unwrap();
        }
        let standalone = workspace.path().join("tools/standalone");
        std::fs::create_dir_all(standalone.join("src")).unwrap();
        std::fs::write(
            standalone.join("Cargo.toml"),
            "[package]\nname = \"standalone\"\nversion = \"0.1.0\"\n",
        )
        .unwrap();
        workspace
    }

    #[test]
    fn session_key_uses_language_and_verified_project_root() {
        let workspace = member_workspace();
        let pool = SessionPool::with_spawner(
            rust_config(),
            workspace.path().to_path_buf(),
            FakeSpawner::new(),
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );

        let alpha =
            pool.session_key_for_path("rust", &RelativePath::new("crates/alpha/src/lib.rs"));
        let beta = pool.session_key_for_path("rust", &RelativePath::new("crates/beta/src/lib.rs"));
        let go = pool.session_key_for_path("go", &RelativePath::new("crates/alpha/src/lib.go"));
        let standalone =
            pool.session_key_for_path("rust", &RelativePath::new("tools/standalone/src/lib.rs"));

        assert_eq!(alpha, beta);
        assert_eq!(alpha.language, "rust");
        assert_eq!(alpha.root, workspace.path());
        assert_ne!(alpha, go);
        assert_eq!(go.root, workspace.path());
        assert_ne!(alpha, standalone);
        assert_eq!(standalone.root, workspace.path().join("tools/standalone"));
    }

    #[test]
    fn existing_session_lookup_never_spawns_or_rekeys() {
        let workspace = member_workspace();
        let spawner = FakeSpawner::new();
        let mut config = rust_config();
        config.idle_timeout = Some(Duration::from_secs(30));
        let pool = SessionPool::with_spawner(
            config,
            workspace.path().to_path_buf(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let member = RelativePath::new("crates/alpha/src/lib.rs");
        let member_key = pool.session_key_for_path("rust", &member);
        let live = FakeSession::new();
        pool.sessions.lock().unwrap().insert(
            member_key.clone(),
            PoolEntry {
                session: Arc::clone(&live) as Arc<dyn PooledSession>,
                last_used: Instant::now(),
                active_operations: Arc::new(AtomicUsize::new(0)),
            },
        );

        assert!(pool.existing_session_for_path(&member).is_some());
        assert!(
            pool.existing_session_for_path(&RelativePath::new("README.md"))
                .is_none()
        );
        assert!(
            pool.existing_session_for_path(&RelativePath::new("tools/standalone/src/lib.rs"))
                .is_none()
        );

        live.set_dead();
        assert!(pool.existing_session_for_path(&member).is_none());
        assert!(!pool.sessions.lock().unwrap().contains_key(&member_key));

        let expired = FakeSession::new();
        pool.sessions.lock().unwrap().insert(
            member_key.clone(),
            PoolEntry {
                session: expired,
                last_used: Instant::now() - Duration::from_secs(60),
                active_operations: Arc::new(AtomicUsize::new(0)),
            },
        );
        assert!(pool.existing_session_for_path(&member).is_none());
        assert!(!pool.sessions.lock().unwrap().contains_key(&member_key));
        assert_eq!(spawner.total_spawn_attempts(), 0);
    }

    #[test]
    fn queries_propagate_spawn_failures_while_document_updates_remain_best_effort() {
        use extension_protocol::LspOutcomeCode;

        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        spawner.fail_next(
            "rust",
            LspSessionError::Backend(LspOutcomeCode::ServerMissing),
        );
        spawner.fail_next(
            "rust",
            LspSessionError::Backend(LspOutcomeCode::ServerLaunchFailed),
        );
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );
        let configured = RelativePath::new("src/main.rs");
        let unconfigured = RelativePath::new("src/main.js");

        assert!(matches!(
            pool.session_for_lsp(&unconfigured),
            Err(LspSessionError::Unconfigured)
        ));
        assert_eq!(spawner.total_spawn_attempts(), 0);
        assert!(matches!(
            pool.session_for_lsp(&configured),
            Err(LspSessionError::Backend(LspOutcomeCode::ServerMissing))
        ));
        pool.document_opened(&configured, "fn main() {}");
        pool.document_changed(&unconfigured, "ignored");

        assert_eq!(spawner.total_spawn_attempts(), 2);
        assert!(pool.sessions.lock().unwrap().is_empty());
        assert!(session.document_events().is_empty());
    }

    #[test]
    fn opened_document_closes_only_in_its_resident_session() {
        let workspace = member_workspace();
        let spawner = FakeSpawner::new();
        let member_session = FakeSession::new();
        let standalone_session = FakeSession::new();
        spawner.register("rust", Arc::clone(&member_session));
        spawner.enqueue("rust", Arc::clone(&standalone_session));
        let pool = SessionPool::with_spawner(
            rust_config(),
            workspace.path().to_path_buf(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let opened = RelativePath::new("crates/alpha/src/lib.rs");

        pool.document_opened(&opened, "pub fn alpha() {}");
        pool.document_closed(&RelativePath::new("tools/standalone/src/lib.rs"));
        pool.document_closed(&opened);

        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(
            member_session.document_events(),
            vec![
                ("opened".to_owned(), opened.as_str().to_owned()),
                ("closed".to_owned(), opened.as_str().to_owned()),
            ]
        );
        assert!(standalone_session.document_events().is_empty());
    }

    #[test]
    fn missing_or_untracked_document_close_is_a_no_op() {
        let workspace = member_workspace();
        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        let pool = SessionPool::with_spawner(
            rust_config(),
            workspace.path().to_path_buf(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );

        pool.document_closed(&RelativePath::new("crates/alpha/src/unopened.rs"));
        pool.document_opened(
            &RelativePath::new("crates/alpha/src/opened.rs"),
            "pub fn opened() {}",
        );
        pool.document_closed(&RelativePath::new("crates/beta/src/untracked.rs"));
        pool.document_closed(&RelativePath::new("tools/standalone/src/untracked.rs"));

        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(
            session.document_events(),
            vec![("opened".to_owned(), "crates/alpha/src/opened.rs".to_owned())]
        );
    }

    #[test]
    fn operation_timeout_reaches_spawned_sessions() {
        struct CapturingSpawner {
            timeouts: Mutex<Vec<Option<Duration>>>,
            session: Arc<FakeSession>,
        }

        impl SessionSpawner for CapturingSpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                _: PathBuf,
                _: &std::path::Path,
                _: Option<DiagnosticsSender>,
                operation_timeout: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                self.timeouts.lock().unwrap().push(operation_timeout);
                Ok(Arc::clone(&self.session) as Arc<dyn PooledSession>)
            }
        }

        let expected = Duration::from_millis(137);
        let spawner = Arc::new(CapturingSpawner {
            timeouts: Mutex::new(Vec::new()),
            session: FakeSession::new(),
        });
        let pool = SessionPool::with_spawner(
            rust_config(),
            PathBuf::from("/workspace"),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(expected),
        );
        let path = RelativePath::new("src/main.rs");

        pool.check_lsp(&path, "").unwrap();
        pool.check_lsp(&path, "").unwrap();

        assert_eq!(*spawner.timeouts.lock().unwrap(), vec![Some(expected)]);
        assert_eq!(spawner.session.calls(), 2);
    }

    #[test]
    fn session_pool_new_retains_the_operation_timeout() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let mut config = rust_config();
        let server = config.servers.get_mut("rust").unwrap();
        server.command = fixture_lsp_server::binary_path()
            .to_string_lossy()
            .into_owned();
        server.args = vec!["diagnostics_timeout".to_owned()];
        let budget = Duration::from_millis(40);
        let pool = SessionPool::new(config, workspace.path().to_path_buf(), Some(budget));

        let started = Instant::now();
        let error = pool
            .check_lsp(&RelativePath::new("src/main.rs"), "fn main() {}")
            .expect_err("a server that never settles must exhaust the supplied budget");

        assert_eq!(
            error,
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerTimeout)
        );
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    fn f008_lifecycle_config() -> LspConfig {
        let mut servers = BTreeMap::new();
        for (language, command, extensions) in [
            ("go", "gopls", vec!["go"]),
            ("php", "intelephense", vec!["php", "shared"]),
            ("python", "pyright-langserver", vec!["py"]),
            ("rust", "rust-analyzer", vec!["rs"]),
            (
                "typescript",
                "typescript-language-server",
                vec!["ts", "shared"],
            ),
        ] {
            servers.insert(
                language.to_owned(),
                LspServerConfig {
                    command: command.to_owned(),
                    extensions: extensions.into_iter().map(str::to_owned).collect(),
                    args: vec![],
                },
            );
        }
        LspConfig {
            servers,
            idle_timeout: None,
        }
    }

    #[test]
    fn f008_lifecycle_routes_five_languages_and_uses_lexicographically_last_duplicate_mapping() {
        let spawner = FakeSpawner::new();
        let sessions: HashMap<_, _> = ["rust", "go", "php", "typescript", "python"]
            .into_iter()
            .map(|language| (language, FakeSession::new()))
            .collect();
        for (language, session) in &sessions {
            spawner.register(language, Arc::clone(session));
        }
        let pool = pool_with_spawner(
            f008_lifecycle_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        for (path, expected_language) in [
            ("src/main.rs", "rust"),
            ("main.go", "go"),
            ("index.php", "php"),
            ("index.ts", "typescript"),
            ("app.py", "python"),
            ("duplicate.shared", "typescript"),
        ] {
            let calls_before = sessions[expected_language].calls();
            pool.check_lsp(&RelativePath::new(path), "")
                .expect("configured language must route to its fake session");
            assert_eq!(sessions[expected_language].calls(), calls_before + 1);
        }

        for language in ["rust", "go", "php", "typescript", "python"] {
            assert_eq!(spawner.spawn_count(language), 1, "{language} spawn count");
        }
        assert_eq!(sessions["php"].calls(), 1);
        assert_eq!(sessions["typescript"].calls(), 2);
    }

    #[test]
    fn f008_lifecycle_recovers_after_a_missing_command_without_caching_the_failure() {
        use extension_protocol::LspOutcomeCode;

        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        spawner.fail_next(
            "rust",
            LspSessionError::Backend(LspOutcomeCode::ServerMissing),
        );
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );
        let path = RelativePath::new("src/main.rs");

        assert_eq!(
            pool.check_lsp(&path, "").unwrap_err(),
            LspSessionError::Backend(LspOutcomeCode::ServerMissing)
        );
        pool.check_lsp(&path, "")
            .expect("a restored command must be retried successfully");

        assert_eq!(spawner.spawn_count("rust"), 2);
        assert_eq!(session.calls(), 1);
    }

    #[test]
    fn f008_lifecycle_restarts_a_dead_session_without_disturbing_a_healthy_language() {
        let spawner = FakeSpawner::new();
        let dead_rust = FakeSession::new();
        let replacement_rust = FakeSession::new();
        let go = FakeSession::new();
        spawner.register("rust", Arc::clone(&dead_rust));
        spawner.enqueue("rust", Arc::clone(&replacement_rust));
        spawner.register("go", Arc::clone(&go));
        let pool = pool_with_spawner(
            multi_lang_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        pool.check_lsp(&RelativePath::new("src/main.rs"), "")
            .unwrap();
        pool.check_lsp(&RelativePath::new("main.go"), "").unwrap();
        dead_rust.set_dead();
        pool.check_lsp(&RelativePath::new("src/main.rs"), "")
            .expect("dead Rust session must be restarted");
        pool.check_lsp(&RelativePath::new("src/main.rs"), "")
            .expect("healthy replacement session must be reused");
        pool.check_lsp(&RelativePath::new("main.go"), "")
            .expect("healthy Go session must remain usable");

        assert_eq!(spawner.spawn_count("rust"), 2);
        assert_eq!(spawner.spawn_count("go"), 1);
        assert_eq!(dead_rust.calls(), 1);
        assert_eq!(replacement_rust.calls(), 2);
        assert_eq!(go.calls(), 2);
    }

    #[test]
    fn f008_lifecycle_classifies_concurrent_equivalent_failures_identically() {
        use extension_protocol::LspOutcomeCode;

        let spawner = FakeSpawner::new();
        spawner.register("rust", FakeSession::new());
        for _ in 0..2 {
            spawner.fail_next(
                "rust",
                LspSessionError::Backend(LspOutcomeCode::ServerTransportError),
            );
        }
        spawner.synchronize_next_spawns(2);
        let pool = Arc::new(pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        ));

        let requests: Vec<_> = (0..2)
            .map(|_| {
                let pool = Arc::clone(&pool);
                std::thread::spawn(move || pool.check_lsp(&RelativePath::new("src/main.rs"), ""))
            })
            .collect();
        let results: Vec<_> = requests
            .into_iter()
            .map(|request| request.join().expect("request thread must not panic"))
            .collect();

        assert_eq!(
            results,
            vec![
                Err(LspSessionError::Backend(
                    LspOutcomeCode::ServerTransportError
                )),
                Err(LspSessionError::Backend(
                    LspOutcomeCode::ServerTransportError
                )),
            ]
        );
        assert_eq!(spawner.spawn_count("rust"), 2);
    }

    #[test]
    fn nested_server_receives_project_root_and_workspace_relative_document_uri() {
        let workspace = tempfile::tempdir().unwrap();
        let project = workspace.path().join("product");
        std::fs::create_dir_all(project.join("src")).unwrap();
        std::fs::write(project.join("Cargo.toml"), "").unwrap();
        let source = project.join("src/lib.rs");
        std::fs::write(&source, "pub struct Stage;").unwrap();
        let log = workspace.path().join("requests.jsonl");
        let mut config = rust_config();
        let server = config.servers.get_mut("rust").unwrap();
        server.command = fixture_lsp_server::binary_path().display().to_string();
        server.args = vec!["dispatch_supported".into(), log.display().to_string()];
        let pool = SessionPool::new(
            config,
            workspace.path().to_owned(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );

        let locations = pool
            .definition_lsp(
                &RelativePath::new("product/src/lib.rs"),
                "pub struct Stage;",
                Position {
                    line: 0,
                    character: 11,
                },
            )
            .unwrap();
        assert_eq!(locations.len(), 1);
        assert_eq!(locations[0].path.as_str(), "product/src/lib.rs");
        let messages: Vec<serde_json::Value> = std::fs::read_to_string(log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let params =
            |method: &str| &messages.iter().find(|msg| msg["method"] == method).unwrap()["params"];
        assert_eq!(
            params("initialize")["rootUri"],
            super::super::path_to_uri(&project)
        );
        assert_eq!(
            params("textDocument/definition")["textDocument"]["uri"],
            super::super::path_to_uri(&source)
        );
    }

    #[test]
    fn nested_navigation_filters_returned_locations_using_their_own_ignore_rules() {
        let workspace = tempfile::tempdir().unwrap();
        let project = workspace.path().join("product");
        std::fs::create_dir_all(project.join("src")).unwrap();
        std::fs::write(project.join("Cargo.toml"), "").unwrap();
        let path = RelativePath::new("product/src/main.rs");
        let source = "fn main() {}";
        std::fs::write(workspace.path().join(path.as_str()), source).unwrap();
        std::fs::write(project.join("src/answer.rs"), "").unwrap();
        let mut config = rust_config();
        let server = config.servers.get_mut("rust").unwrap();
        server.command = fixture_lsp_server::binary_path().display().to_string();
        server.args = vec![
            "dispatch_supported".into(),
            workspace
                .path()
                .join("requests.jsonl")
                .display()
                .to_string(),
        ];
        let pool = SessionPool::new(
            config,
            workspace.path().to_owned(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let position = Position {
            line: 0,
            character: 3,
        };
        let definitions = || pool.definition_lsp(&path, source, position);
        assert_eq!(
            definitions().unwrap()[0].path.as_str(),
            "product/src/answer.rs"
        );
        let nested_ignore = project.join(".towerignore");
        std::fs::write(&nested_ignore, "/src/answer.rs\n").unwrap();
        assert!(definitions().unwrap().is_empty());
        assert!(
            pool.references_lsp(&path, source, position)
                .unwrap()
                .is_empty()
        );
        std::fs::write(workspace.path().join(".towerignore"), "answer.rs\n").unwrap();
        std::fs::write(&nested_ignore, "!/src/answer.rs\n").unwrap();
        assert_eq!(
            definitions().unwrap()[0].path.as_str(),
            "product/src/answer.rs"
        );
        std::fs::write(&nested_ignore, [0xff]).unwrap();
        let policy_failure =
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::WorkspacePolicyError);
        assert_eq!(definitions(), Err(policy_failure.clone()));
        assert_eq!(
            pool.references_lsp(&path, source, position),
            Err(policy_failure)
        );
        std::fs::remove_file(nested_ignore).unwrap();
        assert!(definitions().unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn f008_spawn_real_spawner_resolves_from_workspace_and_preserves_ordered_args() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().expect("temporary workspace");
        let project_root = workspace.path().join("crates/app");
        std::fs::create_dir_all(project_root.join("src")).expect("create project source directory");
        std::fs::write(project_root.join("Cargo.toml"), "").expect("write project manifest");

        symlink("/bin/sh", workspace.path().join("server with spaces")).expect("link test server");
        let mut config = rust_config();
        let server = config.servers.get_mut("rust").unwrap();
        server.command = "./server with spaces".to_owned();
        // sh -c binds the fixture path to $0 and the arguments under test to "$@".
        // The relative output path also records which working directory the pool chose.
        server.args = vec![
            "-c".to_owned(),
            r#"printf '%s\n' "$@" > received-args && exec "$0" dispatch_unavailable"#.to_owned(),
            fixture_lsp_server::binary_path()
                .to_str()
                .unwrap()
                .to_owned(),
            "first argument".to_owned(),
            "--second=value".to_owned(),
        ];
        let pool = SessionPool::new(
            config,
            workspace.path().to_path_buf(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );

        pool.get_or_spawn("rust", &RelativePath::new("crates/app/src/main.rs"))
            .expect("resolved language server should spawn");

        assert_eq!(
            std::fs::read_to_string(project_root.join("received-args")).unwrap(),
            "first argument\n--second=value\n"
        );
    }

    #[cfg(unix)]
    #[test]
    fn f008_spawn_maps_resolution_and_actual_launch_failures_to_outcome_codes() {
        use extension_protocol::LspOutcomeCode;
        use std::os::unix::fs::PermissionsExt;

        let workspace = tempfile::tempdir().expect("temporary workspace");
        let invalid_format = workspace.path().join("invalid-format");
        std::fs::write(&invalid_format, "not an executable format").unwrap();
        let mut permissions = std::fs::metadata(&invalid_format).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&invalid_format, permissions).unwrap();

        let mut config = rust_config();
        config.servers.get_mut("rust").unwrap().command = " ".to_owned();
        let error = SessionPool::new(
            config,
            workspace.path().to_path_buf(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        )
        .check_lsp(&RelativePath::new("src/main.rs"), "")
        .unwrap_err();
        assert_eq!(
            error,
            LspSessionError::Backend(LspOutcomeCode::InvalidCommand)
        );

        let mut config = rust_config();
        config.servers.get_mut("rust").unwrap().command = "missing-server".to_owned();
        let error = SessionPool::new(
            config,
            workspace.path().to_path_buf(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        )
        .check_lsp(&RelativePath::new("src/main.rs"), "")
        .unwrap_err();
        assert_eq!(
            error,
            LspSessionError::Backend(LspOutcomeCode::ServerMissing)
        );

        let mut config = rust_config();
        config.servers.get_mut("rust").unwrap().command = "./invalid-format".to_owned();
        let error = SessionPool::new(
            config,
            workspace.path().to_path_buf(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        )
        .check_lsp(&RelativePath::new("src/main.rs"), "")
        .unwrap_err();
        assert_eq!(
            error,
            LspSessionError::Backend(LspOutcomeCode::ServerNotExecutable)
        );

        let launch_config = LspServerConfig {
            command: "/bin/true".to_owned(),
            extensions: vec!["rs".to_owned()],
            args: vec![],
        };
        let error = match RealSpawner.spawn(
            &launch_config,
            "rust",
            workspace.path().join("missing-working-directory"),
            workspace.path(),
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        ) {
            Ok(_) => panic!("a missing working directory must fail process launch"),
            Err(error) => error,
        };
        assert_eq!(
            error,
            LspSessionError::Backend(LspOutcomeCode::ServerLaunchFailed)
        );
    }

    #[test]
    fn f008_spawn_releases_pool_lock_before_blocking_spawn_io() {
        struct BlockingSpawner {
            started: mpsc::Sender<()>,
            release: Mutex<mpsc::Receiver<()>>,
            session: Arc<FakeSession>,
        }

        impl SessionSpawner for BlockingSpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                _: PathBuf,
                _: &std::path::Path,
                _: Option<DiagnosticsSender>,
                _: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                self.started.send(()).expect("report that spawn started");
                self.release
                    .lock()
                    .unwrap()
                    .recv()
                    .expect("allow blocked spawn to finish");
                Ok(Arc::clone(&self.session) as Arc<dyn PooledSession>)
            }
        }

        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let spawner = Arc::new(BlockingSpawner {
            started: started_tx,
            release: Mutex::new(release_rx),
            session: FakeSession::new(),
        });
        let pool = Arc::new(SessionPool::with_spawner(
            rust_config(),
            PathBuf::from("/workspace"),
            spawner,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        ));
        let spawned_pool = Arc::clone(&pool);
        let spawned_request = std::thread::spawn(move || {
            spawned_pool.check_lsp(&RelativePath::new("src/main.rs"), "")
        });

        // Always release and join the worker before asserting the milestone. If
        // an earlier RED stub panics before spawn, this makes the module command
        // fail deterministically instead of leaving a waiter blocked forever.
        let spawn_started = started_rx.recv_timeout(Duration::from_secs(1));
        let lock_was_released = pool.sessions.try_lock().is_ok();
        let _ = release_tx.send(());

        let request_result = spawned_request.join();
        spawn_started.expect("spawn must enter its blocking I/O phase");

        assert!(
            lock_was_released,
            "the session-pool lock must be released before spawn I/O blocks"
        );
        request_result
            .expect("spawn request thread must not panic")
            .expect("released spawn must service the request");
    }

    #[test]
    fn f008_spawn_reuses_successful_session_and_does_not_cache_spawn_failure() {
        struct RetrySpawner {
            attempts: AtomicUsize,
            session: Arc<FakeSession>,
        }

        impl SessionSpawner for RetrySpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                _: PathBuf,
                _: &std::path::Path,
                _: Option<DiagnosticsSender>,
                _: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(LspSessionError::Backend(
                        extension_protocol::LspOutcomeCode::ServerLaunchFailed,
                    ));
                }
                Ok(Arc::clone(&self.session) as Arc<dyn PooledSession>)
            }
        }

        let spawner = Arc::new(RetrySpawner {
            attempts: AtomicUsize::new(0),
            session: FakeSession::new(),
        });
        let pool = SessionPool::with_spawner(
            rust_config(),
            PathBuf::from("/workspace"),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let path = RelativePath::new("src/main.rs");

        assert_eq!(
            pool.check_lsp(&path, "").unwrap_err(),
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerLaunchFailed)
        );
        pool.check_lsp(&path, "").expect("failed spawn is retried");
        pool.check_lsp(&path, "").expect("live session is reused");

        assert_eq!(spawner.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(spawner.session.calls(), 2);
    }

    #[test]
    fn concurrent_member_requests_reuse_one_workspace_session() {
        struct RacingSpawner {
            barrier: Barrier,
            next: AtomicUsize,
            sessions: [Arc<FakeSession>; 2],
        }

        impl SessionSpawner for RacingSpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                _: PathBuf,
                _: &std::path::Path,
                _: Option<DiagnosticsSender>,
                _: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                let index = self.next.fetch_add(1, Ordering::SeqCst);
                self.barrier.wait();
                Ok(Arc::clone(&self.sessions[index]) as Arc<dyn PooledSession>)
            }
        }

        let first = FakeSession::new();
        let second = FakeSession::new();
        let spawner = Arc::new(RacingSpawner {
            barrier: Barrier::new(2),
            next: AtomicUsize::new(0),
            sessions: [Arc::clone(&first), Arc::clone(&second)],
        });
        let workspace = member_workspace();
        let pool = Arc::new(SessionPool::with_spawner(
            rust_config(),
            workspace.path().to_path_buf(),
            spawner,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        ));

        let requests: Vec<_> = ["crates/alpha/src/lib.rs", "crates/beta/src/lib.rs"]
            .into_iter()
            .map(|path| {
                let pool = Arc::clone(&pool);
                std::thread::spawn(move || pool.check_lsp(&RelativePath::new(path), ""))
            })
            .collect();
        for request in requests {
            request
                .join()
                .expect("concurrent request must not panic")
                .expect("concurrent request must use the pooled session");
        }

        let call_counts = [first.calls(), second.calls()];
        assert!(
            call_counts == [2, 0] || call_counts == [0, 2],
            "both requests must be serviced by the cached winner: {call_counts:?}"
        );
    }

    #[test]
    fn malformed_initialize_capability_survives_real_lazy_spawn() {
        let initialize = r#"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"capabilities\":{\"definitionProvider\":\"yes\"}}}"#;
        let script = format!(
            "initialize='{initialize}'; printf 'Content-Length: %s\\r\\n\\r\\n%s' \"${{#initialize}}\" \"$initialize\"; sleep 60"
        );
        let mut servers = BTreeMap::new();
        servers.insert(
            "rust".to_owned(),
            LspServerConfig {
                command: "/bin/sh".to_owned(),
                extensions: vec!["rs".to_owned()],
                args: vec!["-c".to_owned(), script],
            },
        );
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let pool = SessionPool::new(
            LspConfig {
                servers,
                idle_timeout: None,
            },
            workspace.path().to_path_buf(),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );

        let error = pool
            .definition_lsp(
                &RelativePath::new("src/main.rs"),
                "fn main() {}",
                Position {
                    line: 0,
                    character: 0,
                },
            )
            .expect_err("malformed initialize capability must reject lazy spawn");

        assert_eq!(
            error,
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerMalformedResponse)
        );
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    // AC5: empty config, no server configured.
    #[test]
    fn empty_config_returns_unsupported() {
        let pool = SessionPool::new(
            LspConfig::default(),
            PathBuf::from("/workspace"),
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let rel = RelativePath::new("src/main.rs");
        assert!(!pool.serves(&rel));
        let err = pool.check(&rel, "fn main() {}").unwrap_err();
        assert!(matches!(err, CodeIntelError::Unsupported));
    }

    // AC5: extension not in config.
    #[test]
    fn unconfigured_extension_returns_unsupported() {
        let spawner = FakeSpawner::new();
        let pool = pool_with_spawner(rust_config(), spawner);
        let rel = RelativePath::new("README.txt");
        assert!(!pool.serves(&rel));
        let err = pool.check(&rel, "hello").unwrap_err();
        assert!(matches!(err, CodeIntelError::Unsupported));
    }

    // serves() reads ext_index with zero lock — O(1).
    #[test]
    fn serves_reflects_configured_extensions() {
        let spawner = FakeSpawner::new();
        let pool = pool_with_spawner(rust_config(), spawner);
        assert!(pool.serves(&RelativePath::new("lib.rs")));
        assert!(!pool.serves(&RelativePath::new("lib.go")));
    }

    // Lazy-spawn-once: two check() calls on the same language spawn exactly once.
    #[test]
    fn lazy_spawn_once_on_first_request_only() {
        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        let rel = RelativePath::new("src/main.rs");
        pool.check(&rel, "fn main() {}").unwrap();
        pool.check(&rel, "fn main() {}").unwrap();

        assert_eq!(
            spawner.spawn_count("rust"),
            1,
            "must spawn only once for two requests"
        );
        assert_eq!(session.calls(), 2, "session.check() must be called twice");
    }

    #[test]
    fn nested_projects_spawn_distinct_sessions_at_discovered_roots() {
        struct RootRecordingSpawner {
            session: Arc<FakeSession>,
            roots: Mutex<Vec<(PathBuf, PathBuf)>>,
        }

        impl SessionSpawner for RootRecordingSpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                root: PathBuf,
                workspace_root: &std::path::Path,
                _: Option<DiagnosticsSender>,
                _: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                self.roots
                    .lock()
                    .unwrap()
                    .push((root, workspace_root.to_path_buf()));
                Ok(Arc::clone(&self.session) as Arc<dyn PooledSession>)
            }
        }

        let workspace = tempfile::tempdir().unwrap();
        for project in ["crates/alpha", "crates/beta"] {
            std::fs::create_dir_all(workspace.path().join(project).join("src")).unwrap();
            std::fs::write(workspace.path().join(project).join("Cargo.toml"), "").unwrap();
        }
        let spawner = Arc::new(RootRecordingSpawner {
            session: FakeSession::new(),
            roots: Mutex::new(Vec::new()),
        });
        let pool = SessionPool::with_spawner(
            rust_config(),
            workspace.path().to_path_buf(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );

        pool.check(&RelativePath::new("crates/alpha/src/lib.rs"), "")
            .unwrap();
        pool.check(&RelativePath::new("crates/beta/src/lib.rs"), "")
            .unwrap();

        assert_eq!(
            *spawner.roots.lock().unwrap(),
            vec![
                (
                    workspace.path().join("crates/alpha"),
                    workspace.path().to_path_buf(),
                ),
                (
                    workspace.path().join("crates/beta"),
                    workspace.path().to_path_buf(),
                ),
            ]
        );
    }

    // Crash restart: flip dead_flag, next request re-spawns (spawn count = 2).
    #[test]
    fn crash_restart_respawns_on_next_request() {
        use std::collections::VecDeque;

        struct QueueSpawner {
            queue: Mutex<HashMap<String, VecDeque<Arc<FakeSession>>>>,
            counts: Mutex<HashMap<String, usize>>,
        }

        impl QueueSpawner {
            fn new() -> Arc<Self> {
                Arc::new(Self {
                    queue: Mutex::new(HashMap::new()),
                    counts: Mutex::new(HashMap::new()),
                })
            }

            fn push(&self, lang: &str, s: Arc<FakeSession>) {
                self.queue
                    .lock()
                    .unwrap()
                    .entry(lang.to_owned())
                    .or_default()
                    .push_back(s);
            }

            fn spawn_count(&self, lang: &str) -> usize {
                *self.counts.lock().unwrap().get(lang).unwrap_or(&0)
            }
        }

        impl SessionSpawner for QueueSpawner {
            fn spawn(
                &self,
                _cfg: &LspServerConfig,
                lang: &str,
                _root: PathBuf,
                _workspace_root: &std::path::Path,
                _push_tx: Option<DiagnosticsSender>,
                _operation_timeout: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                *self
                    .counts
                    .lock()
                    .unwrap()
                    .entry(lang.to_owned())
                    .or_insert(0) += 1;
                self.queue
                    .lock()
                    .unwrap()
                    .get_mut(lang)
                    .and_then(VecDeque::pop_front)
                    .map(|session| session as Arc<dyn PooledSession>)
                    .ok_or(LspSessionError::Backend(
                        extension_protocol::LspOutcomeCode::ServerError,
                    ))
            }
        }

        let first = FakeSession::new();
        let second = FakeSession::new();
        let spawner = QueueSpawner::new();
        spawner.push("rust", Arc::clone(&first));
        spawner.push("rust", Arc::clone(&second));

        let pool = SessionPool::with_spawner(
            rust_config(),
            PathBuf::from("/workspace"),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let rel = RelativePath::new("src/main.rs");

        pool.check(&rel, "").unwrap();
        assert_eq!(spawner.spawn_count("rust"), 1);

        first.set_dead();

        pool.check(&rel, "").unwrap();
        assert_eq!(spawner.spawn_count("rust"), 2, "must re-spawn after crash");
        assert_eq!(
            second.calls(),
            1,
            "second session must handle the post-crash request"
        );
    }

    // Idle eviction: session idle longer than timeout is evicted and re-spawned.
    #[test]
    fn idle_eviction_respawns_after_timeout() {
        use std::collections::VecDeque;

        struct QueueSpawner {
            queue: Mutex<VecDeque<Arc<FakeSession>>>,
            count: AtomicUsize,
        }

        impl QueueSpawner {
            fn new(sessions: Vec<Arc<FakeSession>>) -> Arc<Self> {
                Arc::new(Self {
                    queue: Mutex::new(sessions.into_iter().collect()),
                    count: AtomicUsize::new(0),
                })
            }
        }

        impl SessionSpawner for QueueSpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                _: PathBuf,
                _: &std::path::Path,
                _: Option<DiagnosticsSender>,
                _: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                self.count.fetch_add(1, Ordering::Relaxed);
                self.queue
                    .lock()
                    .unwrap()
                    .pop_front()
                    .map(|session| session as Arc<dyn PooledSession>)
                    .ok_or(LspSessionError::Backend(
                        extension_protocol::LspOutcomeCode::ServerError,
                    ))
            }
        }

        let first = FakeSession::new();
        let second = FakeSession::new();
        let spawner = QueueSpawner::new(vec![Arc::clone(&first), Arc::clone(&second)]);
        let spawner_arc = Arc::clone(&spawner) as Arc<dyn SessionSpawner>;

        let mut config = rust_config();
        config.idle_timeout = Some(Duration::from_millis(1));

        let pool = SessionPool::with_spawner(
            config,
            PathBuf::from("/workspace"),
            spawner_arc,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let rel = RelativePath::new("lib.rs");

        pool.check(&rel, "").unwrap();
        assert_eq!(spawner.count.load(Ordering::Relaxed), 1);

        // Backdate so the entry appears idle.
        pool.backdate_last_used_for_test("rust", Duration::from_millis(10));

        pool.check(&rel, "").unwrap();
        assert_eq!(
            spawner.count.load(Ordering::Relaxed),
            2,
            "must re-spawn after idle timeout"
        );
        assert_eq!(
            second.calls(),
            1,
            "second session must handle the post-eviction request"
        );
    }

    #[test]
    fn concurrent_request_reuses_an_expired_but_active_session() {
        let first = FakeSession::new();
        let second = FakeSession::new();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        first.block_next_type_hierarchy_call(entered_tx, release_rx);

        let spawner = FakeSpawner::new();
        spawner.register("rust", Arc::clone(&first));
        spawner.enqueue("rust", Arc::clone(&second));
        let mut config = rust_config();
        config.idle_timeout = Some(Duration::from_millis(1));
        let pool = Arc::new(pool_with_spawner(
            config,
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        ));

        let in_flight_pool = Arc::clone(&pool);
        let in_flight = std::thread::spawn(move || {
            in_flight_pool.type_hierarchy_lsp(
                &TypeHierarchyQuery {
                    path: "src/main.rs".to_owned(),
                    line: 0,
                    character: 0,
                    direction: extension_protocol::TypeHierarchyDirection::Both,
                },
                "",
            )
        });
        entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("first request must enter the session");
        pool.backdate_last_used_for_test("rust", Duration::from_millis(10));

        pool.check_lsp(&RelativePath::new("src/main.rs"), "")
            .expect("a concurrent request must reuse the active session");

        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(first.calls(), 1);
        assert_eq!(second.calls(), 0);
        release_tx.send(()).unwrap();
        in_flight.join().unwrap().unwrap();
    }

    #[test]
    fn pool_activity_reaps_all_expired_sessions() {
        let sweep_spawner = FakeSpawner::new();
        sweep_spawner.register("rust", FakeSession::new());
        sweep_spawner.register("go", FakeSession::new());
        sweep_spawner.enqueue("go", FakeSession::new());
        let mut sweep_config = multi_lang_config();
        sweep_config.idle_timeout = Some(Duration::from_secs(30));
        let sweep_pool = pool_with_spawner(sweep_config, sweep_spawner.clone());
        let active_rust = sweep_pool
            .get_or_spawn("rust", &RelativePath::new("src/lib.rs"))
            .unwrap();
        sweep_pool
            .check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        sweep_pool.backdate_last_used_for_test("rust", Duration::from_secs(60));
        sweep_pool.backdate_last_used_for_test("go", Duration::from_secs(60));

        sweep_pool
            .check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        assert_eq!(sweep_spawner.spawn_count("go"), 2);
        assert!(
            sweep_pool
                .sessions
                .lock()
                .unwrap()
                .keys()
                .any(|key| key.language == "rust"),
            "an expired entry with an active lease must survive activity for another key"
        );

        drop(active_rust);
        sweep_pool.backdate_last_used_for_test("rust", Duration::from_secs(60));
        sweep_pool
            .check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        assert!(
            !sweep_pool
                .sessions
                .lock()
                .unwrap()
                .keys()
                .any(|key| key.language == "rust"),
            "activity for one key must reap an untouched expired entry"
        );
    }

    fn rust_go_pool_without_idle_expiry() -> (SessionPool, Arc<FakeSession>) {
        let rust = FakeSession::new();
        let spawner = FakeSpawner::new();
        spawner.register("rust", Arc::clone(&rust));
        spawner.register("go", FakeSession::new());
        (pool_with_spawner(multi_lang_config(), spawner), rust)
    }

    #[test]
    fn activity_reaps_dead_sessions_without_idle_expiry() {
        let (pool, rust) = rust_go_pool_without_idle_expiry();
        pool.check_lsp(&RelativePath::new("src/lib.rs"), "")
            .unwrap();
        pool.check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        rust.set_dead();

        pool.check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        assert!(
            !pool
                .sessions
                .lock()
                .unwrap()
                .keys()
                .any(|key| key.language == "rust"),
            "dead entries must be reaped even when idle expiry is disabled"
        );
    }

    #[test]
    fn activity_detaches_dead_sessions_with_outstanding_leases() {
        let (pool, rust) = rust_go_pool_without_idle_expiry();
        let dead_lease = pool
            .get_or_spawn("rust", &RelativePath::new("src/lib.rs"))
            .expect("the resident session must be leased before it dies");
        pool.check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        rust.set_dead();
        pool.check_lsp(&RelativePath::new("cmd/main.go"), "")
            .unwrap();
        assert!(
            !pool
                .sessions
                .lock()
                .unwrap()
                .keys()
                .any(|key| key.language == "rust"),
            "a dead entry must detach even with an outstanding lease"
        );
        drop(dead_lease);
    }

    #[test]
    fn existing_lookup_refreshes_last_used_only_on_acquisition() {
        let existing_path = RelativePath::new("src/existing.rs");
        let existing_key = SessionKey {
            language: "rust".to_owned(),
            root: PathBuf::from("/workspace"),
        };
        let existing_session = FakeSession::new();
        let existing_pool =
            pool_with_spawner(rust_config(), FakeSpawner::new() as Arc<dyn SessionSpawner>);
        existing_pool.sessions.lock().unwrap().insert(
            existing_key.clone(),
            PoolEntry {
                session: Arc::clone(&existing_session) as Arc<dyn PooledSession>,
                last_used: Instant::now() - Duration::from_secs(1),
                active_operations: Arc::new(AtomicUsize::new(0)),
            },
        );
        let before = existing_pool.sessions.lock().unwrap()[&existing_key].last_used;
        let lease = existing_pool
            .existing_session_for_path(&existing_path)
            .expect("a live resident session must be leased without spawning");
        let acquired = existing_pool.sessions.lock().unwrap()[&existing_key].last_used;
        assert!(
            acquired > before,
            "existing-only lookup must refresh last_used"
        );
        assert_eq!(
            existing_pool.sessions.lock().unwrap()[&existing_key]
                .active_operations
                .load(Ordering::Acquire),
            1,
            "existing-only lookup must increment the selected lease count"
        );
        drop(lease);
        let entry = &existing_pool.sessions.lock().unwrap()[&existing_key];
        assert_eq!(entry.active_operations.load(Ordering::Acquire), 0);
        assert_eq!(
            entry.last_used, acquired,
            "lease drop must not refresh last_used"
        );
    }

    #[test]
    fn watch_broadcast_drops_expired_sessions_outside_the_pool_lock() {
        // The Drop handshake makes a lock-held drop fail promptly.
        let watch_pool = pool_with_spawner(
            LspConfig {
                servers: rust_config().servers,
                idle_timeout: Some(Duration::from_millis(1)),
            },
            FakeSpawner::new() as Arc<dyn SessionSpawner>,
        );
        let dropped = FakeSession::new();
        let (drop_started_tx, drop_started_rx) = mpsc::channel();
        let (drop_result_tx, drop_result_rx) = mpsc::channel();
        dropped.probe_drop_with(drop_started_tx, drop_result_rx);
        watch_pool.sessions.lock().unwrap().insert(
            SessionKey {
                language: "rust".to_owned(),
                root: PathBuf::from("/untouched"),
            },
            PoolEntry {
                session: Arc::clone(&dropped) as Arc<dyn PooledSession>,
                last_used: Instant::now() - Duration::from_secs(1),
                active_operations: Arc::new(AtomicUsize::new(0)),
            },
        );
        drop(dropped);
        std::thread::scope(|scope| {
            let pool_ref = &watch_pool;
            scope.spawn(move || {
                let released = drop_started_rx
                    .recv_timeout(Duration::from_secs(1))
                    .map(|_| pool_ref.sessions.try_lock().is_ok())
                    .unwrap_or(false);
                drop_result_tx
                    .send(released)
                    .expect("evicted session must await its drop probe");
            });
            watch_pool.watched_file_changed("Cargo.toml", lsp_types::FileChangeType::CHANGED);
        });
        assert!(watch_pool.sessions.lock().unwrap().is_empty());
    }

    #[test]
    fn fan_out_and_diagnostics_hold_leases_through_session_access() {
        let watched = FakeSession::new();
        let watched_replacement = FakeSession::new();
        let watched_spawner = FakeSpawner::new();
        watched_spawner.register("rust", Arc::clone(&watched));
        watched_spawner.enqueue("rust", Arc::clone(&watched_replacement));
        let mut watched_config = rust_config();
        watched_config.idle_timeout = Some(Duration::from_secs(10));
        let watched_pool = Arc::new(pool_with_spawner(
            watched_config,
            Arc::clone(&watched_spawner) as Arc<dyn SessionSpawner>,
        ));
        watched_pool
            .check_lsp(&RelativePath::new("src/main.rs"), "")
            .unwrap();

        let (watched_entered_tx, watched_entered_rx) = mpsc::channel();
        let (watched_release_tx, watched_release_rx) = mpsc::channel();
        watched.block_next_watched_file_change(watched_entered_tx, watched_release_rx);
        let dispatch_pool = Arc::clone(&watched_pool);
        let dispatch = std::thread::spawn(move || {
            dispatch_pool.watched_file_changed("src/main.rs", lsp_types::FileChangeType::CHANGED);
        });
        watched_entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("watch dispatch must enter the resident session");
        watched_pool.backdate_last_used_for_test("rust", Duration::from_secs(20));
        watched_pool
            .check_lsp(&RelativePath::new("src/main.rs"), "")
            .expect("pool activity must retain a session handling watch fan-out");
        let watched_spawn_count = watched_spawner.spawn_count("rust");
        let watched_replacement_calls = watched_replacement.calls();
        watched_release_tx.send(()).unwrap();
        dispatch.join().unwrap();

        assert_eq!(watched_spawn_count, 1);
        assert_eq!(watched_replacement_calls, 0);

        let diagnostics = FakeSession::new();
        let diagnostics_replacement = FakeSession::new();
        let diagnostics_spawner = FakeSpawner::new();
        diagnostics_spawner.register("rust", Arc::clone(&diagnostics));
        diagnostics_spawner.enqueue("rust", Arc::clone(&diagnostics_replacement));
        let mut diagnostics_config = rust_config();
        diagnostics_config.idle_timeout = Some(Duration::from_secs(10));
        let diagnostics_pool = Arc::new(pool_with_spawner(
            diagnostics_config,
            Arc::clone(&diagnostics_spawner) as Arc<dyn SessionSpawner>,
        ));
        diagnostics_pool
            .check_lsp(&RelativePath::new("src/main.rs"), "")
            .unwrap();

        let (diagnostics_entered_tx, diagnostics_entered_rx) = mpsc::channel();
        let (diagnostics_release_tx, diagnostics_release_rx) = mpsc::channel();
        diagnostics.block_next_diagnostics_read(diagnostics_entered_tx, diagnostics_release_rx);
        let read_pool = Arc::clone(&diagnostics_pool);
        let read = std::thread::spawn(move || {
            read_pool.diagnostics_for_uri("file:///workspace/src/main.rs")
        });
        diagnostics_entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("diagnostics read must enter the resident session");
        diagnostics_pool.backdate_last_used_for_test("rust", Duration::from_secs(20));
        diagnostics_pool
            .check_lsp(&RelativePath::new("src/main.rs"), "")
            .expect("pool activity must retain a session serving diagnostics");
        let diagnostics_spawn_count = diagnostics_spawner.spawn_count("rust");
        let diagnostics_replacement_calls = diagnostics_replacement.calls();
        diagnostics_release_tx.send(()).unwrap();
        read.join().unwrap();

        assert_eq!(diagnostics_spawn_count, 1);
        assert_eq!(diagnostics_replacement_calls, 0);
    }

    // Multi-language routing.
    #[test]
    fn multi_language_routes_by_extension() {
        let spawner = FakeSpawner::new();
        let rust_session = FakeSession::new();
        let go_session = FakeSession::new();
        spawner.register("rust", Arc::clone(&rust_session));
        spawner.register("go", Arc::clone(&go_session));

        let pool = pool_with_spawner(
            multi_lang_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        pool.check(&RelativePath::new("main.rs"), "").unwrap();
        pool.check(&RelativePath::new("main.go"), "").unwrap();

        assert_eq!(spawner.spawn_count("rust"), 1, "rust spawned once");
        assert_eq!(spawner.spawn_count("go"), 1, "go spawned once");
        assert_eq!(rust_session.calls(), 1, "rust session handled .rs check");
        assert_eq!(go_session.calls(), 1, "go session handled .go check");
    }

    // Unsupported: no spawn occurs for an unconfigured extension.
    #[test]
    fn unsupported_extension_never_calls_spawner() {
        let spawner = FakeSpawner::new();
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        let err = pool.check(&RelativePath::new("index.js"), "").unwrap_err();
        assert!(matches!(err, CodeIntelError::Unsupported));
        assert_eq!(
            spawner.spawn_count("rust"),
            0,
            "spawner must NOT be called for unconfigured ext"
        );
    }

    #[test]
    fn type_hierarchy_routes_first_request_and_reuses_the_language_session() {
        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );
        let query = TypeHierarchyQuery {
            path: "src/main.rs".to_owned(),
            line: 2,
            character: 7,
            direction: extension_protocol::TypeHierarchyDirection::Both,
        };

        let first = pool.type_hierarchy_lsp(&query, "struct Child;").unwrap();
        let second = pool.type_hierarchy_lsp(&query, "struct Child;").unwrap();

        assert!(first.supported);
        assert_eq!(second, first);
        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(session.type_hierarchy_calls(), 2);
    }

    #[test]
    fn type_hierarchy_unconfigured_pool_returns_unconfigured_without_spawning() {
        let spawner = FakeSpawner::new();
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );
        let query = TypeHierarchyQuery {
            path: "src/main.js".to_owned(),
            line: 0,
            character: 0,
            direction: extension_protocol::TypeHierarchyDirection::Supertypes,
        };

        assert_eq!(
            pool.type_hierarchy_lsp(&query, "class Child {}")
                .unwrap_err(),
            LspSessionError::Unconfigured
        );
        assert_eq!(spawner.total_spawn_attempts(), 0);
    }

    #[test]
    fn type_hierarchy_releases_pool_lock_during_session_io() {
        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        session.block_next_type_hierarchy_call(entered_tx, release_rx);
        spawner.register("rust", Arc::clone(&session));
        let pool = Arc::new(pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        ));
        let query = TypeHierarchyQuery {
            path: "src/main.rs".to_owned(),
            line: 2,
            character: 7,
            direction: extension_protocol::TypeHierarchyDirection::Both,
        };

        let worker_pool = Arc::clone(&pool);
        let worker =
            std::thread::spawn(move || worker_pool.type_hierarchy_lsp(&query, "struct Child;"));
        entered_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("hierarchy request must enter session I/O");
        assert!(
            pool.sessions.try_lock().is_ok(),
            "the pool mutex must be released while session I/O is in progress"
        );
        release_tx.send(()).unwrap();
        assert!(worker.join().unwrap().unwrap().supported);
    }

    #[test]
    fn type_hierarchy_unconfigured_facade_returns_unconfigured_without_spawning() {
        let spawner = FakeSpawner::new();
        let query = TypeHierarchyQuery {
            path: "src/main.js".to_owned(),
            line: 0,
            character: 0,
            direction: extension_protocol::TypeHierarchyDirection::Supertypes,
        };
        let facade = crate::session::LspSessionPool::with_session_pool_for_test(
            pool_with_spawner(
                LspConfig::default(),
                Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            ),
            PathBuf::from("/workspace"),
        );
        assert_eq!(
            facade.type_hierarchy(&query, "class Child {}").unwrap_err(),
            LspSessionError::Unconfigured
        );
        assert_eq!(spawner.total_spawn_attempts(), 0);
    }

    #[test]
    fn typed_session_seam_returns_successful_values() {
        let session = FakeSession::new();
        let path = RelativePath::new("src/main.rs");
        let position = Position {
            line: 0,
            character: 4,
        };

        assert_eq!(session.check_lsp(&path, "fn main() {}").unwrap(), vec![]);
        assert_eq!(
            session
                .implementations_lsp(&path, "trait Example {}", position)
                .unwrap()[0]
                .path
                .as_str(),
            "src/impl.rs"
        );
        assert_eq!(
            session
                .prepare_rename_lsp(&path, "let name = 1;", position)
                .unwrap()
                .placeholder
                .as_deref(),
            Some("name")
        );
        assert!(
            session
                .rename_lsp(&path, "let name = 1;", position, "new_name")
                .unwrap()
                .changes
                .is_some()
        );
    }

    #[test]
    fn typed_session_seam_returns_unconfigured_language() {
        let spawner = FakeSpawner::new();
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        let error = pool
            .check_lsp(&RelativePath::new("index.js"), "")
            .unwrap_err();

        assert_eq!(error, LspSessionError::Unconfigured);
        assert_eq!(spawner.spawn_count("rust"), 0);
    }

    #[test]
    fn typed_session_seam_returns_not_renameable() {
        let session = FakeSession::new();
        *session.canned_prepare_rename.lock().unwrap() = Err(RenameNavigationError::NotRenameable);

        let error = session
            .prepare_rename_lsp(
                &RelativePath::new("src/main.rs"),
                "let value = 1;",
                Position {
                    line: 0,
                    character: 4,
                },
            )
            .unwrap_err();

        assert_eq!(error, LspSessionError::NotRenameable);
    }

    #[test]
    fn typed_session_seam_defaults_backend_failures_to_server_error() {
        let session = FakeSession::new();
        *session.canned_prepare_rename.lock().unwrap() = Err(RenameNavigationError::Backend(
            "private backend detail".to_owned(),
        ));

        let error = session
            .prepare_rename_lsp(
                &RelativePath::new("src/main.rs"),
                "let value = 1;",
                Position {
                    line: 0,
                    character: 4,
                },
            )
            .unwrap_err();

        assert_eq!(
            error,
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerError)
        );
        assert_eq!(error.to_string(), "language server request failed");
    }

    #[test]
    fn session_pool_routes_implementation_prepare_rename_and_rename_through_get_or_spawn() {
        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );
        let rel = RelativePath::new("src/main.rs");
        let pos = Position {
            line: 0,
            character: 5,
        };

        let implementations = pool.implementations(&rel, "trait Example {}", pos).unwrap();
        let prepared = pool.prepare_rename(&rel, "let name = 1;", pos).unwrap();
        let edit = pool.rename(&rel, "let name = 1;", pos, "new_name").unwrap();

        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(session.implementation_calls(), 1);
        assert_eq!(session.prepare_rename_calls(), 1);
        assert_eq!(session.rename_calls(), 1);
        assert_eq!(implementations[0].path.as_str(), "src/impl.rs");
        assert_eq!(prepared.placeholder.as_deref(), Some("name"));
        assert!(edit.changes.is_some());
    }

    #[test]
    fn session_pool_restarts_dead_session_for_implementation_prepare_rename_and_rename() {
        use std::collections::VecDeque;

        struct QueueSpawner {
            queue: Mutex<VecDeque<Arc<FakeSession>>>,
            count: AtomicUsize,
        }

        impl QueueSpawner {
            fn new(sessions: Vec<Arc<FakeSession>>) -> Arc<Self> {
                Arc::new(Self {
                    queue: Mutex::new(sessions.into_iter().collect()),
                    count: AtomicUsize::new(0),
                })
            }
        }

        impl SessionSpawner for QueueSpawner {
            fn spawn(
                &self,
                _: &LspServerConfig,
                _: &str,
                _: PathBuf,
                _: &std::path::Path,
                _: Option<DiagnosticsSender>,
                _: Option<Duration>,
            ) -> Result<Arc<dyn PooledSession>, LspSessionError> {
                self.count.fetch_add(1, Ordering::Relaxed);
                self.queue
                    .lock()
                    .unwrap()
                    .pop_front()
                    .map(|session| session as Arc<dyn PooledSession>)
                    .ok_or(LspSessionError::Backend(
                        extension_protocol::LspOutcomeCode::ServerError,
                    ))
            }
        }

        let first = FakeSession::new();
        let second = FakeSession::new();
        let third = FakeSession::new();
        let fourth = FakeSession::new();
        let spawner = QueueSpawner::new(vec![
            Arc::clone(&first),
            Arc::clone(&second),
            Arc::clone(&third),
            Arc::clone(&fourth),
        ]);
        let pool = SessionPool::with_spawner(
            rust_config(),
            PathBuf::from("/workspace"),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(TEST_DIAGNOSTICS_DEADLINE),
        );
        let rel = RelativePath::new("src/main.rs");
        let pos = Position {
            line: 0,
            character: 0,
        };

        pool.implementations(&rel, "", pos).unwrap();
        first.set_dead();
        pool.implementations(&rel, "", pos).unwrap();

        second.set_dead();
        pool.prepare_rename(&rel, "let name = 1;", pos).unwrap();

        third.set_dead();
        pool.rename(&rel, "let name = 1;", pos, "new_name").unwrap();

        assert_eq!(spawner.count.load(Ordering::Relaxed), 4);
        assert_eq!(second.implementation_calls(), 1);
        assert_eq!(third.prepare_rename_calls(), 1);
        assert_eq!(fourth.rename_calls(), 1);
    }

    #[test]
    fn session_pool_returns_unsupported_language_for_rename_on_unconfigured_extension() {
        let spawner = FakeSpawner::new();
        let pool = pool_with_spawner(
            rust_config(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
        );

        let err = pool
            .rename(
                &RelativePath::new("index.js"),
                "",
                Position {
                    line: 0,
                    character: 0,
                },
                "renamed",
            )
            .unwrap_err();

        assert_eq!(err, RenameNavigationError::UnsupportedLanguage);
        assert_eq!(spawner.spawn_count("rust"), 0);
    }
}
