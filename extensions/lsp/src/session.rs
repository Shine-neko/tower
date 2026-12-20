//! `LspSessionPool` — thin wrapper around `core_engine::adapters::lsp::SessionPool`
//! that adds document-sync helpers needed by the sidecar extension (spec 27 EV1).

#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::mpsc::Sender;
use std::time::Duration;

use crate::local::{
    Diagnostic, DocumentSyncPort, Hover, Location, LspConfig, Position, RelativePath,
};
use crate::lsp_adapter::decode::{WorkspaceEditDecodeError, decode_workspace_edit};
use crate::lsp_adapter::{DiagnosticsEvent, LspSessionError, RawWorkspaceEdit, SessionPool};
use extension_protocol::messages::{
    PathRenameError, PathRenamePlanningRequest, SafeDeleteSemanticOutcome,
    SafeDeleteSemanticRequest,
};
use extension_protocol::{TypeHierarchyQuery, TypeHierarchyResult, WorkspaceEditSpan};

/// The sidecar extension's LSP session manager.
///
/// Wraps `SessionPool` and exposes document-sync helpers driven by the
/// extension's workspace event subscriptions.
pub struct LspSessionPool {
    inner: SessionPool,
    // The host publishes both creations and edits as FileChanged. Its initial
    // FileIndexed snapshot seeds membership without opening documents or starting servers.
    indexed_paths: HashSet<String>,
    workspace_root: PathBuf,
}

impl LspSessionPool {
    #[must_use]
    pub(crate) fn operation_timeout(&self) -> Option<Duration> {
        self.inner.operation_timeout()
    }

    pub(crate) fn diagnostics_for_path(&self, path: &RelativePath) -> Vec<Diagnostic> {
        self.inner.diagnostics_for_path(path)
    }

    /// Build the pool from the parsed `[lsp.*]` config.
    ///
    /// Pass `push_tx` to enable the push path (spec 27 O1): diagnostics events
    /// from the language server will be sent on this channel.
    #[must_use]
    pub fn new(
        config: LspConfig,
        workspace_root: PathBuf,
        push_tx: Option<Sender<DiagnosticsEvent>>,
        operation_timeout: Option<Duration>,
    ) -> Self {
        use std::sync::Arc;
        let spawner = Arc::new(crate::lsp_adapter::pool::RealSpawner);
        let pool = SessionPool::with_spawner(
            config,
            workspace_root.clone(),
            spawner,
            push_tx,
            operation_timeout,
        );
        Self {
            inner: pool,
            indexed_paths: HashSet::new(),
            workspace_root,
        }
    }

    /// Construct a façade around a scripted pool for its contract tests.
    #[cfg(test)]
    pub(crate) fn with_session_pool_for_test(inner: SessionPool, workspace_root: PathBuf) -> Self {
        Self {
            inner,
            indexed_paths: HashSet::new(),
            workspace_root,
        }
    }

    /// Check diagnostics for the file at `path` (workspace-relative).
    ///
    /// Reads the file content from `text` (already resolved by the caller).
    pub fn check(
        &self,
        path: &RelativePath,
        text: &str,
    ) -> Result<Vec<Diagnostic>, LspSessionError> {
        self.inner.check_lsp(path, text)
    }

    #[allow(dead_code)]
    pub fn type_hierarchy(
        &self,
        query: &TypeHierarchyQuery,
        text: &str,
    ) -> Result<TypeHierarchyResult, LspSessionError> {
        self.inner.type_hierarchy_lsp(query, text)
    }

    /// Go to definition at `position` in `path`.
    pub fn definition(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<Location>, LspSessionError> {
        self.inner.definition_lsp(path, text, position)
    }

    /// Find references at `position` in `path`.
    pub fn references(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<Location>, LspSessionError> {
        self.inner.references_lsp(path, text, position)
    }

    pub fn implementations(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Vec<Location>, LspSessionError> {
        self.inner.implementations_lsp(path, text, position)
    }

    /// Hover information at `position` in `path`.
    pub fn hover(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
    ) -> Result<Option<Hover>, LspSessionError> {
        self.inner.hover_lsp(path, text, position)
    }

    pub fn rename(
        &self,
        path: &RelativePath,
        text: &str,
        position: Position,
        new_name: &str,
    ) -> Result<RawWorkspaceEdit, LspSessionError> {
        self.inner.rename_lsp(path, text, position, new_name)
    }

    #[allow(dead_code)]
    pub fn plan_path_rename(
        &self,
        request: &PathRenamePlanningRequest,
    ) -> Result<RawWorkspaceEdit, PathRenameError> {
        self.inner.plan_path_rename(request)
    }

    pub fn plan_safe_delete(
        &self,
        request: &SafeDeleteSemanticRequest,
        read_content: &mut dyn FnMut(&str) -> Result<String, LspSessionError>,
    ) -> Result<SafeDeleteSemanticOutcome, LspSessionError> {
        self.inner.plan_safe_delete(request, read_content)
    }

    /// Whether this pool is configured to handle the given path.
    pub fn serves(&self, path: &RelativePath) -> bool {
        self.inner.serves(path)
    }

    pub fn binding_for(&self, path: &RelativePath) -> Option<(&str, &str)> {
        self.inner.binding_for(path)
    }

    #[allow(dead_code)]
    pub fn decode_rename_workspace_edit<F>(
        &self,
        raw: RawWorkspaceEdit,
        resolver: F,
    ) -> Result<Vec<WorkspaceEditSpan>, WorkspaceEditDecodeError>
    where
        F: FnMut(&str) -> Result<String, WorkspaceEditDecodeError>,
    {
        decode_workspace_edit(raw, &self.workspace_root, resolver)
    }

    pub fn on_file_indexed(&mut self, rel_path: &str) {
        if self.indexed_paths.insert(rel_path.to_owned()) {
            self.inner
                .watched_file_changed(rel_path, lsp_types::FileChangeType::CREATED);
        }
    }

    #[allow(dead_code)]
    pub fn on_file_changed(&mut self, rel_path: &str, workspace_root: &std::path::Path) {
        let abs = workspace_root.join(rel_path);
        // Legacy change notifications also cover the source of a rename.
        if matches!(abs.try_exists(), Ok(false)) {
            self.on_file_deleted(rel_path);
            return;
        }
        let kind = if self.indexed_paths.insert(rel_path.to_owned()) {
            lsp_types::FileChangeType::CREATED
        } else {
            lsp_types::FileChangeType::CHANGED
        };
        self.inner.watched_file_changed(rel_path, kind);
        let path = RelativePath::new(rel_path);
        if !self.inner.serves(&path) {
            return;
        }
        match std::fs::read_to_string(&abs) {
            Ok(text) => self.inner.document_changed(&path, &text),
            Err(e) => {
                eprintln!("[tower/lsp-ext] on_file_changed read error for {rel_path}: {e}")
            }
        }
    }

    #[allow(dead_code)]
    pub fn on_file_changed_with_text(&mut self, rel_path: &str, text: &str) {
        let kind = if self.indexed_paths.insert(rel_path.to_owned()) {
            lsp_types::FileChangeType::CREATED
        } else {
            lsp_types::FileChangeType::CHANGED
        };
        self.inner.watched_file_changed(rel_path, kind);
        let path = RelativePath::new(rel_path);
        if self.inner.serves(&path) {
            self.inner.document_changed(&path, text);
        }
    }

    pub fn on_file_deleted(&mut self, rel_path: &str) {
        if self.indexed_paths.remove(rel_path) {
            self.inner
                .watched_file_changed(rel_path, lsp_types::FileChangeType::DELETED);
        }
        let path = RelativePath::new(rel_path);
        if self.inner.serves(&path) {
            self.inner.document_closed(&path);
        }
    }

    /// Shutdown all resident language server sessions gracefully.
    pub fn shutdown_all(&mut self) {
        self.inner.shutdown_all();
    }
}

#[cfg(test)]
#[allow(clippy::mutable_key_type)]
#[allow(dead_code)]
pub(crate) mod tests {
    use super::*;
    use crate::lsp_adapter::pool::SessionSpawner;
    use crate::lsp_adapter::pool::tests::{
        FakeSession, FakeSpawner, member_workspace, rust_config,
    };
    use std::sync::Arc;

    #[test]
    fn session_pool_preserves_an_absent_operation_timeout() {
        let pool = LspSessionPool::new(
            LspConfig::default(),
            PathBuf::from("/workspace"),
            None,
            None,
        );

        assert_eq!(pool.operation_timeout(), None);
    }
    use crate::local::compute_content_version;
    use std::collections::HashMap;
    use std::str::FromStr;

    use lsp_types::{Position as LspPosition, Range as LspRange, TextEdit, Uri, WorkspaceEdit};

    fn uri(value: &str) -> Uri {
        Uri::from_str(value).unwrap()
    }

    fn text_edit(l0: u32, c0: u32, l1: u32, c1: u32, replacement: &str) -> TextEdit {
        TextEdit::new(
            LspRange {
                start: LspPosition {
                    line: l0,
                    character: c0,
                },
                end: LspPosition {
                    line: l1,
                    character: c1,
                },
            },
            replacement.to_owned(),
        )
    }

    #[test]
    fn lsp_session_pool_new_uses_the_configured_diagnostics_deadline() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let mut config = LspConfig::default();
        config.servers.insert(
            "rust".to_owned(),
            crate::local::LspServerConfig {
                command: fixture_lsp_server::binary_path()
                    .to_string_lossy()
                    .into_owned(),
                extensions: vec!["rs".to_owned()],
                args: vec!["diagnostics_timeout".to_owned()],
            },
        );
        let pool = LspSessionPool::new(
            config,
            workspace.path().to_path_buf(),
            None,
            Some(Duration::from_millis(40)),
        );

        let started = std::time::Instant::now();
        let error = pool
            .check(&RelativePath::new("src/main.rs"), "fn main() {}")
            .expect_err("a server that never settles must exhaust the configured budget");

        assert_eq!(
            error,
            LspSessionError::Backend(extension_protocol::LspOutcomeCode::ServerTimeout)
        );
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn session_exposes_decoded_rename_edit_data_without_performing_hostcall() {
        let workspace = tempfile::tempdir().unwrap();
        let pool = LspSessionPool::new(
            LspConfig::default(),
            workspace.path().to_path_buf(),
            None,
            Some(Duration::from_secs(2)),
        );
        let uri_path = workspace.path().join("src/main.rs");
        let mut changes = HashMap::new();
        changes.insert(
            uri(&format!("file://{}", uri_path.display())),
            vec![text_edit(0, 4, 0, 12, "new_name")],
        );

        let spans = pool
            .decode_rename_workspace_edit(WorkspaceEdit::new(changes), |path| {
                assert_eq!(path, "src/main.rs");
                Ok("let old_name = 1;\n".to_owned())
            })
            .unwrap();

        assert_eq!(
            spans,
            vec![WorkspaceEditSpan {
                path: "src/main.rs".to_owned(),
                start_byte: 4,
                end_byte: 12,
                replacement: "new_name".to_owned(),
                base_hash: Some(compute_content_version(b"let old_name = 1;\n")),
            }]
        );
    }

    fn member_pool(root: &std::path::Path) -> (LspSessionPool, Arc<FakeSpawner>, Arc<FakeSession>) {
        let spawner = FakeSpawner::new();
        let session = FakeSession::new();
        spawner.register("rust", Arc::clone(&session));
        let inner = SessionPool::with_spawner(
            rust_config(),
            root.to_path_buf(),
            Arc::clone(&spawner) as Arc<dyn SessionSpawner>,
            None,
            Some(Duration::from_secs(2)),
        );
        let pool = LspSessionPool::with_session_pool_for_test(inner, root.to_path_buf());
        (pool, spawner, session)
    }

    #[test]
    fn queries_and_document_updates_share_session_selection() {
        let workspace = member_workspace();
        let changed_path = "crates/beta/src/lib.rs";
        let created_text = "pub fn created() {}\n";
        let changed_text = "pub fn changed() {}\n";
        std::fs::write(workspace.path().join(changed_path), created_text).unwrap();
        let (mut pool, spawner, session) = member_pool(workspace.path());

        pool.check(
            &RelativePath::new("crates/alpha/src/lib.rs"),
            "pub fn alpha() {}",
        )
        .unwrap();
        pool.on_file_changed(changed_path, workspace.path());
        std::fs::write(workspace.path().join(changed_path), changed_text).unwrap();
        pool.on_file_changed(changed_path, workspace.path());

        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(session.calls(), 1);
        assert_eq!(
            session.document_events(),
            vec![
                ("changed".to_owned(), changed_path.to_owned()),
                ("changed".to_owned(), changed_path.to_owned()),
            ]
        );
        assert_eq!(
            session.document_texts(),
            vec![
                (
                    "changed".to_owned(),
                    changed_path.to_owned(),
                    created_text.to_owned()
                ),
                (
                    "changed".to_owned(),
                    changed_path.to_owned(),
                    changed_text.to_owned()
                ),
            ],
            "each changed notification must receive the exact UTF-8 file content"
        );
        assert_eq!(
            session
                .watched_events()
                .iter()
                .map(|(_, root, kind)| (root.clone(), *kind))
                .collect::<Vec<_>>(),
            vec![
                (
                    workspace.path().to_path_buf(),
                    lsp_types::FileChangeType::CREATED
                ),
                (
                    workspace.path().to_path_buf(),
                    lsp_types::FileChangeType::CHANGED
                ),
            ],
            "the first change creates membership and later changes preserve it"
        );
    }

    #[test]
    fn initial_indexing_does_not_start_a_server() {
        let workspace = member_workspace();
        let (mut pool, spawner, session) = member_pool(workspace.path());

        pool.on_file_indexed("crates/alpha/src/lib.rs");
        assert_eq!(spawner.total_spawn_attempts(), 0);

        pool.check(
            &RelativePath::new("crates/alpha/src/lib.rs"),
            "pub fn alpha() {}",
        )
        .unwrap();
        pool.on_file_indexed("crates/beta/src/lib.rs");

        assert_eq!(spawner.spawn_count("rust"), 1);
        assert_eq!(session.watched_events().len(), 1);
        assert_eq!(
            session.watched_events()[0].2,
            lsp_types::FileChangeType::CREATED
        );
    }

    #[test]
    fn deleting_an_unopened_document_does_not_start_a_server() {
        let workspace = member_workspace();
        let (mut pool, spawner, session) = member_pool(workspace.path());

        pool.on_file_indexed("crates/alpha/src/lib.rs");
        pool.on_file_deleted("crates/alpha/src/lib.rs");
        pool.on_file_deleted("crates/beta/src/lib.rs");

        assert_eq!(spawner.total_spawn_attempts(), 0);
        assert!(
            session.watched_events().is_empty(),
            "unopened-file deletion must not create a resident observer"
        );

        pool.check(
            &RelativePath::new("crates/alpha/src/lib.rs"),
            "pub fn alpha() {}",
        )
        .unwrap();
        pool.on_file_indexed("crates/alpha/src/lib.rs");
        pool.on_file_deleted("crates/alpha/src/lib.rs");
        pool.on_file_deleted("crates/beta/src/lib.rs");
        assert_eq!(
            session
                .watched_events()
                .iter()
                .filter(|(_, _, kind)| *kind == lsp_types::FileChangeType::DELETED)
                .count(),
            1,
            "only an indexed path must produce one DELETED notification"
        );
    }

    pub(crate) fn shutdown_closes_diagnostics_channel_before_joining_forwarder() {
        let (diagnostics_tx, diagnostics_rx) = std::sync::mpsc::channel();
        let (joined_tx, joined_rx) = std::sync::mpsc::channel();
        let forwarder = std::thread::spawn(move || {
            while diagnostics_rx.recv().is_ok() {}
            joined_tx.send(()).unwrap();
        });
        let mut pool = LspSessionPool::new(
            LspConfig::default(),
            PathBuf::from("/workspace"),
            Some(diagnostics_tx),
            None,
        );

        pool.shutdown_all();
        let shutdown_joined = joined_rx.recv_timeout(Duration::from_millis(250));

        drop(pool);
        forwarder.join().unwrap();
        assert_eq!(
            shutdown_joined,
            Ok(()),
            "shutdown must drop the pool's final diagnostics sender before joining the forwarder"
        );
    }
}
