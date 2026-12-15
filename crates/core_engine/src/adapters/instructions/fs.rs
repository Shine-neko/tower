use std::error::Error;
use std::fmt;
use std::fs::{File, Metadata, OpenOptions, Permissions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use rustix::fs::{CWD, Mode, OFlags, RenameFlags};
use thiserror::Error;

use super::document::{
    DocumentUpdate, NewlineStyle, render_guidance_block, update_instruction_document,
};
use super::{InstructionDocumentError, InstructionTarget, SyncAction};
use crate::adapters::mcp::ToolDesc;
use crate::domain::mutation::compute_content_version;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncResult {
    pub path: PathBuf,
    pub action: SyncAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsafeTargetKind {
    Symlink,
    NonRegular,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamespaceTransition {
    Claim,
    Publish,
    Restore,
    Cleanup,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimValidationReason {
    Unreadable,
    IdentityChanged,
    ContentChanged,
    PermissionsChanged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupFailure {
    RemoveOwned,
    SyncParent,
}

#[derive(Error)]
pub enum InstructionSyncError {
    #[error("unsafe target {path:?}: {kind}")]
    UnsafeTarget {
        path: PathBuf,
        kind: UnsafeTargetKind,
    },
    #[error("read failed: {path:?}")]
    Read { path: PathBuf, source: io::Error },
    #[error("invalid UTF-8: {path:?}")]
    InvalidUtf8 { path: PathBuf },
    #[error("document update failed: {path:?}")]
    Document {
        path: PathBuf,
        source: InstructionDocumentError,
    },
    #[error("write failed: {path:?}")]
    Write { path: PathBuf, source: io::Error },
    #[error("file sync failed: {path:?}")]
    FileSync { path: PathBuf, source: io::Error },
    #[error("claim failed: {path:?}")]
    Claim { path: PathBuf, source: io::Error },
    #[error("claim validation failed: {path:?}: {reason}")]
    ValidateClaim {
        path: PathBuf,
        reason: ClaimValidationReason,
    },
    #[error("publish failed: {path:?}")]
    Publish { path: PathBuf, source: io::Error },
    #[error("restore failed: {path:?}")]
    Restore { path: PathBuf, source: io::Error },
    #[error("directory sync failed during {transition}: {path:?}")]
    DirectorySync {
        path: PathBuf,
        transition: NamespaceTransition,
        source: io::Error,
    },
    #[error("cleanup failed: {path:?}")]
    Cleanup { path: PathBuf, source: io::Error },
    #[error("{primary} (cleanup: {cleanup})")]
    WithCleanupFailure {
        #[source]
        primary: Box<InstructionSyncError>,
        cleanup: CleanupFailure,
    },
}

impl fmt::Display for UnsafeTargetKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Symlink => "symlink",
            Self::NonRegular => "non-regular",
        })
    }
}

impl fmt::Display for NamespaceTransition {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Claim => "claim",
            Self::Publish => "publish",
            Self::Restore => "restore",
            Self::Cleanup => "cleanup",
        })
    }
}

impl fmt::Display for ClaimValidationReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Unreadable => "unreadable",
            Self::IdentityChanged => "identity changed",
            Self::ContentChanged => "content changed",
            Self::PermissionsChanged => "permissions changed",
        })
    }
}

impl fmt::Display for CleanupFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::RemoveOwned => "remove failed",
            Self::SyncParent => "parent sync failed",
        })
    }
}

impl fmt::Display for InstructionDocumentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::MissingMarker { .. } => "missing marker",
            Self::ReversedMarkers => "reversed markers",
            Self::NestedMarkers => "nested markers",
            Self::RepeatedMarker { .. } => "repeated marker",
        })
    }
}

impl Error for InstructionDocumentError {}

impl fmt::Debug for InstructionSyncError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("InstructionSyncError(")?;
        fmt::Display::fmt(self, formatter)?;
        formatter.write_str(")")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

impl FileIdentity {
    fn from_metadata(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

#[derive(Debug)]
struct TargetSnapshot {
    target: InstructionTarget,
    contents: Option<String>,
    content_version: Option<String>,
    permissions: Option<Permissions>,
    identity: Option<FileIdentity>,
}

struct PreparedSiblingGuard<'a> {
    path: PathBuf,
    armed: bool,
    fs: &'a dyn InstructionFs,
}

enum RemovalRetry {
    OnDrop,
    Immediate,
}

impl<'a> PreparedSiblingGuard<'a> {
    fn new(path: PathBuf, fs: &'a impl InstructionFs) -> Self {
        Self {
            path,
            armed: true,
            fs,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn remove_owned(&mut self) -> io::Result<()> {
        self.fs.remove_owned(&self.path)?;
        self.disarm();
        Ok(())
    }
    fn cleanup_after_error(
        &mut self,
        primary: InstructionSyncError,
        retry: RemovalRetry,
    ) -> InstructionSyncError {
        let parent = parent_directory(&self.path).to_owned();
        if self.remove_owned().is_err() {
            if matches!(retry, RemovalRetry::Immediate) && self.remove_owned().is_ok() {
                let _ = self.fs.sync_parent(&parent, NamespaceTransition::Cleanup);
            }
            return with_cleanup_failure(primary, CleanupFailure::RemoveOwned);
        }
        if self
            .fs
            .sync_parent(&parent, NamespaceTransition::Cleanup)
            .is_err()
        {
            return with_cleanup_failure(primary, CleanupFailure::SyncParent);
        }
        primary
    }
}

impl fmt::Debug for PreparedSiblingGuard<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedSiblingGuard")
            .field("path", &self.path)
            .field("armed", &self.armed)
            .finish()
    }
}

impl Drop for PreparedSiblingGuard<'_> {
    fn drop(&mut self) {
        if self.armed && self.remove_owned().is_ok() {
            let _ = self
                .fs
                .sync_parent(parent_directory(&self.path), NamespaceTransition::Cleanup);
        }
    }
}

#[derive(Debug)]
struct PreparedInstructionUpdate<'a> {
    sibling_path: PathBuf,
    action: SyncAction,
    guard: PreparedSiblingGuard<'a>,
}

/// Synchronize the selected instruction document without overwriting a concurrent writer.
pub fn synchronize_instruction_file(
    target: InstructionTarget,
    tools: &[ToolDesc],
) -> Result<SyncResult, InstructionSyncError> {
    #[cfg(feature = "startup-test-hooks")]
    let fs = HookInstructionFs::new();
    #[cfg(not(feature = "startup-test-hooks"))]
    let fs = RealInstructionFs;

    synchronize_instruction_file_with(&fs, target, tools)
}

fn synchronize_instruction_file_with(
    fs: &impl InstructionFs,
    target: InstructionTarget,
    tools: &[ToolDesc],
) -> Result<SyncResult, InstructionSyncError> {
    let snapshot = read_target_snapshot(fs, target)?;
    let newline = snapshot
        .contents
        .as_deref()
        .map_or(NewlineStyle::Lf, newline_style);
    let block = render_guidance_block(tools, newline);
    let update = update_instruction_document(snapshot.contents.as_deref(), &block, newline)
        .map_err(|source| InstructionSyncError::Document {
            path: snapshot.target.path.clone(),
            source,
        })?;
    let action = update.action;
    let Some(prepared) = prepare_instruction_update(fs, &snapshot, update)? else {
        return Ok(SyncResult {
            path: snapshot.target.path,
            action,
        });
    };

    publish_instruction_update(fs, snapshot, prepared)
}

fn newline_style(contents: &str) -> NewlineStyle {
    let bytes = contents.as_bytes();
    match bytes.iter().position(|byte| *byte == b'\n') {
        Some(index) if index > 0 && bytes[index - 1] == b'\r' => NewlineStyle::CrLf,
        _ => NewlineStyle::Lf,
    }
}

trait InstructionFs {
    fn open_no_follow(&self, path: &Path) -> io::Result<File>;
    fn metadata(&self, file: &File) -> io::Result<Metadata>;
    fn create_sibling(&self, target: &Path) -> io::Result<(PathBuf, File)>;
    fn write_all(&self, file: &mut File, bytes: &[u8]) -> io::Result<()>;
    fn set_permissions(&self, file: &File, mode: Permissions) -> io::Result<()>;
    fn sync_file(&self, file: &File) -> io::Result<()>;
    fn rename_noreplace(&self, from: &Path, to: &Path, step: NamespaceTransition)
    -> io::Result<()>;
    fn remove_owned(&self, sibling: &Path) -> io::Result<()>;
    fn sync_parent(&self, parent: &Path, step: NamespaceTransition) -> io::Result<()>;
}

struct RealInstructionFs;

impl InstructionFs for RealInstructionFs {
    fn open_no_follow(&self, path: &Path) -> io::Result<File> {
        rustix::fs::open(
            path,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(io::Error::from)
    }

    fn metadata(&self, file: &File) -> io::Result<Metadata> {
        file.metadata()
    }

    fn create_sibling(&self, target: &Path) -> io::Result<(PathBuf, File)> {
        static NEXT_SIBLING_ID: AtomicU64 = AtomicU64::new(0);

        let parent = parent_directory(target);
        let file_name = target.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "instruction target has no file name",
            )
        })?;

        for _ in 0..128 {
            let unique = NEXT_SIBLING_ID.fetch_add(1, Ordering::Relaxed);
            let sibling_name = format!(
                ".{}.tower-instruction.{}.{unique}.tmp",
                file_name.to_string_lossy(),
                std::process::id()
            );
            let sibling_path = parent.join(sibling_name);
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&sibling_path)
            {
                Ok(file) => return Ok((sibling_path, file)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }

        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not allocate a unique instruction sibling",
        ))
    }

    fn write_all(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        file.write_all(bytes)
    }

    fn set_permissions(&self, file: &File, mode: Permissions) -> io::Result<()> {
        file.set_permissions(mode)
    }

    fn sync_file(&self, file: &File) -> io::Result<()> {
        file.sync_all()
    }

    fn rename_noreplace(
        &self,
        from: &Path,
        to: &Path,
        _step: NamespaceTransition,
    ) -> io::Result<()> {
        rustix::fs::renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE)
            .map_err(io::Error::from)
    }

    fn remove_owned(&self, sibling: &Path) -> io::Result<()> {
        std::fs::remove_file(sibling)
    }

    fn sync_parent(&self, parent: &Path, _step: NamespaceTransition) -> io::Result<()> {
        let directory = rustix::fs::open(
            parent,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(File::from)
        .map_err(io::Error::from)?;
        directory.sync_all()
    }
}

#[cfg(feature = "startup-test-hooks")]
struct HookInstructionFs {
    inner: RealInstructionFs,
    failure_consumed: std::cell::Cell<bool>,
}

#[cfg(feature = "startup-test-hooks")]
impl HookInstructionFs {
    fn new() -> Self {
        Self {
            inner: RealInstructionFs,
            failure_consumed: std::cell::Cell::new(false),
        }
    }

    fn fail_once(&self, operation: &str) -> io::Result<()> {
        if !self.failure_consumed.get()
            && std::env::var("TOWER_TEST_INSTRUCTION_SYNC_FAIL_OPERATION").as_deref()
                == Ok(operation)
        {
            self.failure_consumed.set(true);
            return Err(io::Error::other(
                "injected instruction synchronization failure",
            ));
        }
        Ok(())
    }
}

#[cfg(feature = "startup-test-hooks")]
impl InstructionFs for HookInstructionFs {
    fn open_no_follow(&self, path: &Path) -> io::Result<File> {
        self.inner.open_no_follow(path)
    }

    fn metadata(&self, file: &File) -> io::Result<Metadata> {
        self.inner.metadata(file)
    }

    fn create_sibling(&self, target: &Path) -> io::Result<(PathBuf, File)> {
        self.inner.create_sibling(target)
    }

    fn write_all(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
        self.fail_once("write")?;
        self.inner.write_all(file, bytes)
    }

    fn set_permissions(&self, file: &File, mode: Permissions) -> io::Result<()> {
        self.inner.set_permissions(file, mode)
    }

    fn sync_file(&self, file: &File) -> io::Result<()> {
        self.fail_once("file_sync")?;
        self.inner.sync_file(file)
    }

    fn rename_noreplace(
        &self,
        from: &Path,
        to: &Path,
        step: NamespaceTransition,
    ) -> io::Result<()> {
        let operation = match step {
            NamespaceTransition::Claim => "claim",
            NamespaceTransition::Publish => "publish",
            NamespaceTransition::Restore => "restore",
            NamespaceTransition::Cleanup => "cleanup",
        };
        self.fail_once(operation)?;
        self.inner.rename_noreplace(from, to, step)
    }

    fn remove_owned(&self, sibling: &Path) -> io::Result<()> {
        self.fail_once("cleanup")?;
        self.inner.remove_owned(sibling)
    }

    fn sync_parent(&self, parent: &Path, step: NamespaceTransition) -> io::Result<()> {
        self.fail_once("directory_sync")?;
        self.inner.sync_parent(parent, step)
    }
}

fn read_target_snapshot(
    fs: &impl InstructionFs,
    target: InstructionTarget,
) -> Result<TargetSnapshot, InstructionSyncError> {
    if !target.existed {
        return Ok(TargetSnapshot {
            target,
            contents: None,
            content_version: None,
            permissions: None,
            identity: None,
        });
    }

    let path = target.path.clone();
    let mut file = match fs.open_no_follow(&path) {
        Ok(file) => file,
        Err(source) => {
            if let Ok(metadata) = std::fs::symlink_metadata(&path) {
                let file_type = metadata.file_type();
                if file_type.is_symlink() {
                    return Err(InstructionSyncError::UnsafeTarget {
                        path,
                        kind: UnsafeTargetKind::Symlink,
                    });
                } else if !file_type.is_file() {
                    return Err(InstructionSyncError::UnsafeTarget {
                        path,
                        kind: UnsafeTargetKind::NonRegular,
                    });
                }
            }
            return Err(InstructionSyncError::Read { path, source });
        }
    };

    let before = fs
        .metadata(&file)
        .map_err(|source| InstructionSyncError::Read {
            path: path.clone(),
            source,
        })?;
    if !before.file_type().is_file() {
        return Err(InstructionSyncError::UnsafeTarget {
            path,
            kind: UnsafeTargetKind::NonRegular,
        });
    }

    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|source| InstructionSyncError::Read {
            path: path.clone(),
            source,
        })?;

    let after = fs
        .metadata(&file)
        .map_err(|source| InstructionSyncError::Read {
            path: path.clone(),
            source,
        })?;
    if !snapshot_metadata_is_stable(&before, &after) {
        return Err(InstructionSyncError::Read {
            path,
            source: io::Error::other("instruction target changed while being read"),
        });
    }

    let contents = String::from_utf8(bytes)
        .map_err(|_| InstructionSyncError::InvalidUtf8 { path: path.clone() })?;
    let content_version = compute_content_version(contents.as_bytes());

    Ok(TargetSnapshot {
        target,
        contents: Some(contents),
        content_version: Some(content_version),
        permissions: Some(before.permissions()),
        identity: Some(FileIdentity::from_metadata(&before)),
    })
}

fn prepare_instruction_update<'a>(
    fs: &'a impl InstructionFs,
    snapshot: &TargetSnapshot,
    update: DocumentUpdate,
) -> Result<Option<PreparedInstructionUpdate<'a>>, InstructionSyncError> {
    let path = &snapshot.target.path;
    let unchanged = snapshot
        .contents
        .as_ref()
        .is_some_and(|contents| contents.as_bytes() == update.bytes);
    if unchanged {
        return Ok(None);
    }

    let valid_action = match snapshot.contents {
        Some(_) => update.action == SyncAction::Updated,
        None => update.action == SyncAction::Created,
    };
    if !valid_action {
        return Err(InstructionSyncError::Write {
            path: path.clone(),
            source: io::Error::new(
                io::ErrorKind::InvalidInput,
                "document action does not match instruction target state",
            ),
        });
    }

    let (sibling_path, mut file) =
        fs.create_sibling(path)
            .map_err(|source| InstructionSyncError::Write {
                path: path.clone(),
                source,
            })?;
    let mut guard = PreparedSiblingGuard::new(sibling_path.clone(), fs);

    let preparation = (|| {
        fs.write_all(&mut file, &update.bytes)
            .map_err(|source| InstructionSyncError::Write {
                path: path.clone(),
                source,
            })?;

        if let Some(permissions) = snapshot.permissions.clone() {
            fs.set_permissions(&file, permissions).map_err(|source| {
                InstructionSyncError::Write {
                    path: path.clone(),
                    source,
                }
            })?;
        }

        fs.sync_file(&file)
            .map_err(|source| InstructionSyncError::FileSync {
                path: path.clone(),
                source,
            })
    })();

    if let Err(primary) = preparation {
        drop(file);
        return Err(guard.cleanup_after_error(primary, RemovalRetry::OnDrop));
    }

    drop(file);
    Ok(Some(PreparedInstructionUpdate {
        sibling_path,
        action: update.action,
        guard,
    }))
}

fn publish_instruction_update<'a>(
    fs: &'a impl InstructionFs,
    snapshot: TargetSnapshot,
    mut prepared: PreparedInstructionUpdate<'a>,
) -> Result<SyncResult, InstructionSyncError> {
    if let Err(source) = pause_for_test_hook("TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLAIM") {
        return Err(prepared.guard.cleanup_after_error(
            pending_operation_error(&snapshot, source),
            RemovalRetry::Immediate,
        ));
    }
    if snapshot.contents.is_none() {
        publish_absent_target(fs, snapshot.target.path, prepared)
    } else {
        publish_existing_target(fs, snapshot, prepared)
    }
}

fn publish_absent_target(
    fs: &impl InstructionFs,
    path: PathBuf,
    mut prepared: PreparedInstructionUpdate<'_>,
) -> Result<SyncResult, InstructionSyncError> {
    if let Err(source) =
        fs.rename_noreplace(&prepared.sibling_path, &path, NamespaceTransition::Publish)
    {
        let primary = InstructionSyncError::Publish { path, source };
        return Err(prepared
            .guard
            .cleanup_after_error(primary, RemovalRetry::Immediate));
    }
    prepared.guard.disarm();
    fs.sync_parent(parent_directory(&path), NamespaceTransition::Publish)
        .map_err(|source| InstructionSyncError::DirectorySync {
            path: path.clone(),
            transition: NamespaceTransition::Publish,
            source,
        })?;
    Ok(SyncResult {
        path,
        action: prepared.action,
    })
}

fn publish_existing_target(
    fs: &impl InstructionFs,
    snapshot: TargetSnapshot,
    mut prepared: PreparedInstructionUpdate<'_>,
) -> Result<SyncResult, InstructionSyncError> {
    let path = snapshot.target.path.clone();
    let parent = parent_directory(&path);
    let claim_path = unique_owned_path(&path, "claim");
    if let Err(source) = fs.rename_noreplace(&path, &claim_path, NamespaceTransition::Claim) {
        let primary = InstructionSyncError::Claim { path, source };
        return Err(prepared
            .guard
            .cleanup_after_error(primary, RemovalRetry::Immediate));
    }
    let mut claim_guard = PreparedSiblingGuard::new(claim_path.clone(), fs);

    if let Err(primary) = sync_and_validate_claim(fs, &snapshot, &claim_path) {
        return Err(recover_claim_and_prepared(
            fs,
            &path,
            &claim_path,
            &mut claim_guard,
            &mut prepared,
            primary,
        ));
    }
    if let Err(source) =
        fs.rename_noreplace(&prepared.sibling_path, &path, NamespaceTransition::Publish)
    {
        if source.kind() == io::ErrorKind::AlreadyExists {
            return Err(cleanup_occupied_publish(
                path,
                source,
                &mut prepared.guard,
                &mut claim_guard,
            ));
        }
        let primary = InstructionSyncError::Publish {
            path: path.clone(),
            source,
        };
        return Err(recover_claim_and_prepared(
            fs,
            &path,
            &claim_path,
            &mut claim_guard,
            &mut prepared,
            primary,
        ));
    }
    prepared.guard.disarm();
    if let Err(source) = fs.sync_parent(parent, NamespaceTransition::Publish) {
        claim_guard.disarm();
        return Err(InstructionSyncError::DirectorySync {
            path,
            transition: NamespaceTransition::Publish,
            source,
        });
    }

    if let Err(source) = claim_guard.remove_owned() {
        let primary = InstructionSyncError::Cleanup {
            path: path.clone(),
            source,
        };
        if claim_guard.remove_owned().is_ok() {
            let _ = fs.sync_parent(parent, NamespaceTransition::Cleanup);
        }
        return Err(primary);
    }
    fs.sync_parent(parent, NamespaceTransition::Cleanup)
        .map_err(|source| InstructionSyncError::DirectorySync {
            path: path.clone(),
            transition: NamespaceTransition::Cleanup,
            source,
        })?;

    Ok(SyncResult {
        path,
        action: prepared.action,
    })
}

fn sync_and_validate_claim(
    fs: &impl InstructionFs,
    snapshot: &TargetSnapshot,
    claim_path: &Path,
) -> Result<(), InstructionSyncError> {
    let path = &snapshot.target.path;
    fs.sync_parent(parent_directory(path), NamespaceTransition::Claim)
        .map_err(|source| InstructionSyncError::DirectorySync {
            path: path.clone(),
            transition: NamespaceTransition::Claim,
            source,
        })?;
    validate_claim(fs, snapshot, claim_path).map_err(|reason| {
        InstructionSyncError::ValidateClaim {
            path: path.clone(),
            reason,
        }
    })?;
    pause_for_test_hook("TOWER_TEST_INSTRUCTION_SYNC_PAUSE_AFTER_CLAIM").map_err(|source| {
        InstructionSyncError::Publish {
            path: path.clone(),
            source,
        }
    })
}

fn validate_claim(
    fs: &impl InstructionFs,
    snapshot: &TargetSnapshot,
    claim_path: &Path,
) -> Result<(), ClaimValidationReason> {
    if fail_validate_test_hook() {
        return Err(ClaimValidationReason::Unreadable);
    }
    let claimed = read_target_snapshot(
        fs,
        InstructionTarget {
            path: claim_path.to_path_buf(),
            existed: true,
        },
    )
    .map_err(|_| ClaimValidationReason::Unreadable)?;

    if claimed.identity != snapshot.identity {
        return Err(ClaimValidationReason::IdentityChanged);
    }
    if claimed.content_version != snapshot.content_version {
        return Err(ClaimValidationReason::ContentChanged);
    }
    if claimed.permissions.as_ref().map(permissions_mode)
        != snapshot.permissions.as_ref().map(permissions_mode)
    {
        return Err(ClaimValidationReason::PermissionsChanged);
    }
    Ok(())
}

fn permissions_mode(permissions: &Permissions) -> u32 {
    std::os::unix::fs::PermissionsExt::mode(permissions)
}

fn cleanup_occupied_publish(
    path: PathBuf,
    source: io::Error,
    prepared: &mut PreparedSiblingGuard<'_>,
    claim: &mut PreparedSiblingGuard<'_>,
) -> InstructionSyncError {
    let source = pause_for_test_hook("TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLEANUP")
        .err()
        .unwrap_or(source);
    let primary = InstructionSyncError::Publish { path, source };
    let primary = prepared.cleanup_after_error(primary, RemovalRetry::Immediate);
    claim.cleanup_after_error(primary, RemovalRetry::Immediate)
}

fn recover_claim_and_prepared(
    fs: &impl InstructionFs,
    target: &Path,
    claim_path: &Path,
    claim_guard: &mut PreparedSiblingGuard<'_>,
    prepared: &mut PreparedInstructionUpdate<'_>,
    primary: InstructionSyncError,
) -> InstructionSyncError {
    // A failed restore leaves the original in the claim for manual recovery.
    claim_guard.disarm();
    let error = match fs.rename_noreplace(claim_path, target, NamespaceTransition::Restore) {
        Err(source) => InstructionSyncError::Restore {
            path: target.to_owned(),
            source,
        },
        Ok(()) => match fs.sync_parent(parent_directory(target), NamespaceTransition::Restore) {
            Err(source) => InstructionSyncError::DirectorySync {
                path: target.to_owned(),
                transition: NamespaceTransition::Restore,
                source,
            },
            Ok(()) => primary,
        },
    };
    prepared
        .guard
        .cleanup_after_error(error, RemovalRetry::Immediate)
}

fn pending_operation_error(snapshot: &TargetSnapshot, source: io::Error) -> InstructionSyncError {
    let path = snapshot.target.path.clone();
    if snapshot.contents.is_some() {
        InstructionSyncError::Claim { path, source }
    } else {
        InstructionSyncError::Publish { path, source }
    }
}

fn unique_owned_path(target: &Path, label: &str) -> PathBuf {
    static NEXT_OWNED_ID: AtomicU64 = AtomicU64::new(0);
    let unique = NEXT_OWNED_ID.fetch_add(1, Ordering::Relaxed);
    let name = target
        .file_name()
        .map_or_else(|| "instructions".into(), |name| name.to_string_lossy());
    parent_directory(target).join(format!(
        ".{name}.tower-instruction.{}.{unique}.{label}",
        std::process::id()
    ))
}

#[cfg(feature = "startup-test-hooks")]
fn pause_for_test_hook(variable: &str) -> io::Result<()> {
    use std::time::{Duration, Instant};

    let Ok(directory) = std::env::var(variable) else {
        return Ok(());
    };
    let directory = PathBuf::from(directory);
    let ready = directory.join("ready");
    let resume = directory.join("resume");
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(ready)?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::symlink_metadata(&resume).is_err() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    if std::fs::symlink_metadata(resume).is_err() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "instruction synchronization test hook timed out",
        ));
    }
    Ok(())
}

#[cfg(not(feature = "startup-test-hooks"))]
fn pause_for_test_hook(_variable: &str) -> io::Result<()> {
    Ok(())
}

#[cfg(feature = "startup-test-hooks")]
fn fail_validate_test_hook() -> bool {
    std::env::var("TOWER_TEST_INSTRUCTION_SYNC_FAIL_OPERATION").as_deref() == Ok("validate")
}

#[cfg(not(feature = "startup-test-hooks"))]
fn fail_validate_test_hook() -> bool {
    false
}

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn snapshot_metadata_is_stable(before: &Metadata, after: &Metadata) -> bool {
    FileIdentity::from_metadata(before) == FileIdentity::from_metadata(after)
        && before.len() == after.len()
        && before.mode() == after.mode()
        && before.mtime() == after.mtime()
        && before.mtime_nsec() == after.mtime_nsec()
        && before.ctime() == after.ctime()
        && before.ctime_nsec() == after.ctime_nsec()
}

fn with_cleanup_failure(
    primary: InstructionSyncError,
    cleanup: CleanupFailure,
) -> InstructionSyncError {
    if matches!(primary, InstructionSyncError::WithCleanupFailure { .. }) {
        primary
    } else {
        InstructionSyncError::WithCleanupFailure {
            primary: Box::new(primary),
            cleanup,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::fs;
    use std::io;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::UnixListener;

    use tempfile::TempDir;

    use super::*;
    use crate::domain::mutation::compute_content_version;

    const CONTENT_SENTINEL: &str = "PRIVATE_INSTRUCTION_CONTENT_SENTINEL";
    const GENERATED_SENTINEL: &str = "PRIVATE_GENERATED_ROW_SENTINEL";
    const HOOK_SENTINEL: &str = "PRIVATE_FAULT_HOOK_SENTINEL";

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        CreateSibling,
        Write,
        SetPermissions,
        SyncFile,
        Claim,
        Publish,
        PublishPermissionDenied,
        Restore,
        RemoveOwned,
        SyncParent,
        SyncParentAt(NamespaceTransition),
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ClaimMutation {
        Unreadable,
        IdentityChanged,
        ContentAndPermissionsChanged,
        PermissionsChanged,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum RecordedOperation {
        OpenNoFollow,
        Metadata,
        CreateSibling,
        WriteAll,
        SetPermissions,
        SyncFile,
        Rename(NamespaceTransition),
        RemoveOwned,
        SyncParent(NamespaceTransition),
    }

    struct RecordingFs {
        inner: RealInstructionFs,
        trace: RefCell<Vec<&'static str>>,
        operations: RefCell<Vec<RecordedOperation>>,
        opened_paths: RefCell<Vec<PathBuf>>,
        created_siblings: RefCell<Vec<PathBuf>>,
        faults: Vec<Fault>,
        consumed_faults: RefCell<Vec<Fault>>,
        claim_mutation: Option<ClaimMutation>,
        claim_mutation_applied: Cell<bool>,
        claimed_path: RefCell<Option<PathBuf>>,
        validation_open_must_fail: Cell<bool>,
        publish_occupant: Option<Vec<u8>>,
        publish_occupant_created: Cell<bool>,
        cleanup_replacement: RefCell<Option<(PathBuf, Vec<u8>)>>,
        cleanup_replacement_created: Cell<bool>,
    }

    impl RecordingFs {
        fn real() -> Self {
            Self {
                inner: RealInstructionFs,
                trace: RefCell::new(Vec::new()),
                operations: RefCell::new(Vec::new()),
                opened_paths: RefCell::new(Vec::new()),
                created_siblings: RefCell::new(Vec::new()),
                faults: Vec::new(),
                consumed_faults: RefCell::new(Vec::new()),
                claim_mutation: None,
                claim_mutation_applied: Cell::new(false),
                claimed_path: RefCell::new(None),
                validation_open_must_fail: Cell::new(false),
                publish_occupant: None,
                publish_occupant_created: Cell::new(false),
                cleanup_replacement: RefCell::new(None),
                cleanup_replacement_created: Cell::new(false),
            }
        }

        fn failing(faults: &[Fault]) -> Self {
            Self {
                faults: faults.to_vec(),
                ..Self::real()
            }
        }

        fn with_claim_mutation(mut self, mutation: ClaimMutation) -> Self {
            self.claim_mutation = Some(mutation);
            self
        }

        fn with_publish_occupant(mut self, contents: &[u8]) -> Self {
            self.publish_occupant = Some(contents.to_vec());
            self
        }

        fn set_cleanup_replacement(&self, target: PathBuf, contents: &[u8]) {
            self.cleanup_replacement
                .replace(Some((target, contents.to_vec())));
        }

        fn record(&self, operation: &'static str) {
            self.trace.borrow_mut().push(operation);
        }

        fn record_typed(&self, operation: RecordedOperation) {
            self.operations.borrow_mut().push(operation);
        }

        fn fails(&self, fault: Fault) -> bool {
            let configured = self
                .faults
                .iter()
                .filter(|configured| **configured == fault)
                .count();
            let consumed = self
                .consumed_faults
                .borrow()
                .iter()
                .filter(|consumed| **consumed == fault)
                .count();
            if consumed < configured {
                self.consumed_faults.borrow_mut().push(fault);
                true
            } else {
                false
            }
        }
    }

    impl InstructionFs for RecordingFs {
        fn open_no_follow(&self, path: &Path) -> io::Result<File> {
            self.record("open_no_follow");
            self.record_typed(RecordedOperation::OpenNoFollow);
            self.opened_paths.borrow_mut().push(path.to_path_buf());
            if self.validation_open_must_fail.replace(false)
                && self.claimed_path.borrow().as_deref() == Some(path)
            {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            self.inner.open_no_follow(path)
        }

        fn metadata(&self, file: &File) -> io::Result<Metadata> {
            self.record("metadata");
            self.record_typed(RecordedOperation::Metadata);
            self.inner.metadata(file)
        }

        fn create_sibling(&self, target: &Path) -> io::Result<(PathBuf, File)> {
            self.record("create_sibling");
            self.record_typed(RecordedOperation::CreateSibling);
            if self.fails(Fault::CreateSibling) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            let (path, file) = self.inner.create_sibling(target)?;
            self.created_siblings.borrow_mut().push(path.clone());
            Ok((path, file))
        }

        fn write_all(&self, file: &mut File, bytes: &[u8]) -> io::Result<()> {
            self.record("write_all");
            self.record_typed(RecordedOperation::WriteAll);
            if self.fails(Fault::Write) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            self.inner.write_all(file, bytes)
        }

        fn set_permissions(&self, file: &File, mode: Permissions) -> io::Result<()> {
            self.record("set_permissions");
            self.record_typed(RecordedOperation::SetPermissions);
            if self.fails(Fault::SetPermissions) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            self.inner.set_permissions(file, mode)
        }

        fn sync_file(&self, file: &File) -> io::Result<()> {
            self.record("sync_file");
            self.record_typed(RecordedOperation::SyncFile);
            if self.fails(Fault::SyncFile) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            self.inner.sync_file(file)
        }

        fn rename_noreplace(
            &self,
            from: &Path,
            to: &Path,
            step: NamespaceTransition,
        ) -> io::Result<()> {
            let (operation, fault) = match step {
                NamespaceTransition::Claim => ("rename_claim", Fault::Claim),
                NamespaceTransition::Publish => ("rename_publish", Fault::Publish),
                NamespaceTransition::Restore => ("rename_restore", Fault::Restore),
                NamespaceTransition::Cleanup => ("rename_cleanup", Fault::RemoveOwned),
            };
            self.record(operation);
            self.record_typed(RecordedOperation::Rename(step));
            if step == NamespaceTransition::Publish
                && !self.publish_occupant_created.replace(true)
                && let Some(contents) = &self.publish_occupant
            {
                fs::write(to, contents)?;
            }
            if self.fails(fault) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            if step == NamespaceTransition::Publish && self.fails(Fault::PublishPermissionDenied) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    HOOK_SENTINEL,
                ));
            }
            self.inner.rename_noreplace(from, to, step)?;
            if step == NamespaceTransition::Claim {
                self.claimed_path.replace(Some(to.to_path_buf()));
            }
            Ok(())
        }

        fn remove_owned(&self, sibling: &Path) -> io::Result<()> {
            self.record("remove_owned");
            self.record_typed(RecordedOperation::RemoveOwned);
            if !self.cleanup_replacement_created.replace(true)
                && let Some((target, contents)) = &*self.cleanup_replacement.borrow()
            {
                let replacement = target.with_extension("actor-replacement");
                fs::write(&replacement, contents)?;
                fs::rename(replacement, target)?;
            }
            if self.fails(Fault::RemoveOwned) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            self.inner.remove_owned(sibling)
        }

        fn sync_parent(&self, parent: &Path, step: NamespaceTransition) -> io::Result<()> {
            self.record("sync_parent");
            self.record_typed(RecordedOperation::SyncParent(step));
            if self.fails(Fault::SyncParent) || self.fails(Fault::SyncParentAt(step)) {
                return Err(io::Error::other(HOOK_SENTINEL));
            }
            self.inner.sync_parent(parent, step)?;
            if step == NamespaceTransition::Claim
                && !self.claim_mutation_applied.replace(true)
                && let Some(mutation) = self.claim_mutation
            {
                let claim = self
                    .claimed_path
                    .borrow()
                    .clone()
                    .expect("claim path recorded before parent sync");
                match mutation {
                    ClaimMutation::Unreadable => self.validation_open_must_fail.set(true),
                    ClaimMutation::IdentityChanged => {
                        // Keep the original inode alive so the replacement cannot reuse it.
                        let _original = File::open(&claim)?;
                        fs::remove_file(&claim)?;
                        fs::write(&claim, "identity replacement\n")?;
                    }
                    ClaimMutation::ContentAndPermissionsChanged => {
                        fs::write(&claim, "content changed\n")?;
                        fs::set_permissions(&claim, Permissions::from_mode(0o600))?;
                    }
                    ClaimMutation::PermissionsChanged => {
                        fs::set_permissions(&claim, Permissions::from_mode(0o600))?;
                    }
                }
            }
            Ok(())
        }
    }

    fn target(path: PathBuf) -> InstructionTarget {
        InstructionTarget {
            path,
            existed: true,
        }
    }

    fn directory_entries(directory: &Path) -> Vec<PathBuf> {
        let mut entries = fs::read_dir(directory)
            .expect("read fixture directory")
            .map(|entry| entry.expect("read fixture entry").path())
            .collect::<Vec<_>>();
        entries.sort();
        entries
    }

    fn assert_redacted(error: &InstructionSyncError) {
        let display = error.to_string();
        let debug = format!("{error:?}");
        for secret in [CONTENT_SENTINEL, GENERATED_SENTINEL, HOOK_SENTINEL] {
            assert!(!display.contains(secret), "display output leaked {secret}");
            assert!(!debug.contains(secret), "debug output leaked {secret}");
        }
    }

    fn assert_io_source(error: &InstructionSyncError) {
        let source = error.source().expect("I/O error must retain its source");
        assert_eq!(source.to_string(), HOOK_SENTINEL);
    }

    fn assert_error_display_contract(path: &Path) {
        for (reason, label) in [
            (ClaimValidationReason::Unreadable, "unreadable"),
            (ClaimValidationReason::IdentityChanged, "identity changed"),
            (ClaimValidationReason::ContentChanged, "content changed"),
            (
                ClaimValidationReason::PermissionsChanged,
                "permissions changed",
            ),
        ] {
            let error = InstructionSyncError::ValidateClaim {
                path: path.to_path_buf(),
                reason,
            };
            assert_eq!(
                error.to_string(),
                format!("claim validation failed: {path:?}: {label}")
            );
            assert_eq!(
                format!("{error:?}"),
                format!("InstructionSyncError(claim validation failed: {path:?}: {label})")
            );
            assert!(error.source().is_none());
            assert_redacted(&error);
        }

        let primary = InstructionSyncError::Write {
            path: path.to_path_buf(),
            source: io::Error::other(HOOK_SENTINEL),
        };
        let wrapped = InstructionSyncError::WithCleanupFailure {
            primary: Box::new(primary),
            cleanup: CleanupFailure::RemoveOwned,
        };
        assert_eq!(
            wrapped.to_string(),
            format!("write failed: {path:?} (cleanup: remove failed)")
        );
        assert!(matches!(
            wrapped.source(),
            Some(source) if source.to_string() == format!("write failed: {path:?}")
        ));
        assert!(matches!(
            wrapped.source().and_then(Error::source),
            Some(source) if source.to_string() == HOOK_SENTINEL
        ));
        assert_eq!(
            format!("{wrapped:?}"),
            format!("InstructionSyncError(write failed: {path:?} (cleanup: remove failed))")
        );
        assert_redacted(&wrapped);

        let wrapped = InstructionSyncError::WithCleanupFailure {
            primary: Box::new(InstructionSyncError::FileSync {
                path: path.to_path_buf(),
                source: io::Error::other(HOOK_SENTINEL),
            }),
            cleanup: CleanupFailure::SyncParent,
        };
        assert_eq!(
            wrapped.to_string(),
            format!("file sync failed: {path:?} (cleanup: parent sync failed)")
        );
        assert!(matches!(
            &wrapped,
            InstructionSyncError::WithCleanupFailure { primary, .. }
                if matches!(primary.as_ref(), InstructionSyncError::FileSync { .. })
        ));
        assert_eq!(
            format!("{wrapped:?}"),
            format!(
                "InstructionSyncError(file sync failed: {path:?} (cleanup: parent sync failed))"
            )
        );
        assert_redacted(&wrapped);
    }

    #[test]
    fn instruction_publication_rejects_unsafe_targets_without_mutation() {
        let fixture = TempDir::new().expect("create instruction fixture");
        let fallback = fixture.path().join("AGENTS.md");
        fs::write(&fallback, "fallback must remain unread").expect("write fallback fixture");

        let symlink_destination = fixture.path().join("symlink-destination.md");
        fs::write(&symlink_destination, CONTENT_SENTINEL).expect("write symlink destination");
        let symlink_path = fixture.path().join("CLAUDE.md");
        symlink(&symlink_destination, &symlink_path).expect("create instruction symlink");

        let before = directory_entries(fixture.path());
        let fs_adapter = RecordingFs::real();
        let error = read_target_snapshot(&fs_adapter, target(symlink_path.clone()))
            .expect_err("symlink must be rejected");
        assert!(matches!(
            error,
            InstructionSyncError::UnsafeTarget {
                ref path,
                kind: UnsafeTargetKind::Symlink,
            } if path == &symlink_path
        ));
        assert_eq!(
            &*fs_adapter.opened_paths.borrow(),
            std::slice::from_ref(&symlink_path)
        );
        assert_eq!(&*fs_adapter.trace.borrow(), &["open_no_follow"]);
        assert!(fs_adapter.created_siblings.borrow().is_empty());
        assert_eq!(
            fs::read_to_string(&symlink_destination).unwrap(),
            CONTENT_SENTINEL
        );
        assert_eq!(directory_entries(fixture.path()), before);
        assert_redacted(&error);

        let non_regular_path = fixture.path().join("selected-directory");
        fs::create_dir(&non_regular_path).expect("create non-regular fixture");
        let before = directory_entries(fixture.path());
        let fs_adapter = RecordingFs::real();
        let error = read_target_snapshot(&fs_adapter, target(non_regular_path.clone()))
            .expect_err("directory must be rejected");
        assert!(matches!(
            error,
            InstructionSyncError::UnsafeTarget {
                ref path,
                kind: UnsafeTargetKind::NonRegular,
            } if path == &non_regular_path
        ));
        assert_eq!(
            &*fs_adapter.opened_paths.borrow(),
            std::slice::from_ref(&non_regular_path)
        );
        assert_eq!(&*fs_adapter.trace.borrow(), &["open_no_follow", "metadata"]);
        assert!(fs_adapter.created_siblings.borrow().is_empty());
        assert!(non_regular_path.is_dir());
        assert_eq!(directory_entries(fixture.path()), before);
        assert_redacted(&error);

        let socket_path = fixture.path().join("selected-socket");
        let socket = UnixListener::bind(&socket_path).expect("create non-regular socket fixture");
        let before = directory_entries(fixture.path());
        let fs_adapter = RecordingFs::real();
        let error = read_target_snapshot(&fs_adapter, target(socket_path.clone()))
            .expect_err("socket must be rejected");
        assert!(matches!(
            error,
            InstructionSyncError::UnsafeTarget {
                ref path,
                kind: UnsafeTargetKind::NonRegular,
            } if path == &socket_path
        ));
        assert_eq!(
            &*fs_adapter.opened_paths.borrow(),
            std::slice::from_ref(&socket_path)
        );
        assert_eq!(&*fs_adapter.trace.borrow(), &["open_no_follow"]);
        assert!(fs_adapter.created_siblings.borrow().is_empty());
        assert_eq!(directory_entries(fixture.path()), before);
        assert_redacted(&error);
        drop(socket);

        let unreadable_path = fixture.path().join("unreadable.md");
        fs::write(&unreadable_path, CONTENT_SENTINEL).expect("write unreadable fixture");
        fs::set_permissions(&unreadable_path, Permissions::from_mode(0o000))
            .expect("make fixture unreadable");
        let before = directory_entries(fixture.path());
        let fs_adapter = RecordingFs::real();
        let result = read_target_snapshot(&fs_adapter, target(unreadable_path.clone()));
        fs::set_permissions(&unreadable_path, Permissions::from_mode(0o600))
            .expect("restore fixture permissions");
        let error = result.expect_err("unreadable target must be rejected");
        assert!(matches!(
            error,
            InstructionSyncError::Read { ref path, .. } if path == &unreadable_path
        ));
        assert_eq!(
            &*fs_adapter.opened_paths.borrow(),
            std::slice::from_ref(&unreadable_path)
        );
        assert!(fs_adapter.created_siblings.borrow().is_empty());
        assert_eq!(
            fs::read_to_string(&unreadable_path).unwrap(),
            CONTENT_SENTINEL
        );
        assert_eq!(directory_entries(fixture.path()), before);
        assert_redacted(&error);

        let invalid_utf8_path = fixture.path().join("invalid-utf8.md");
        let invalid_bytes = [CONTENT_SENTINEL.as_bytes(), &[0xff]].concat();
        fs::write(&invalid_utf8_path, &invalid_bytes).expect("write invalid UTF-8 fixture");
        let before = directory_entries(fixture.path());
        let fs_adapter = RecordingFs::real();
        let error = read_target_snapshot(&fs_adapter, target(invalid_utf8_path.clone()))
            .expect_err("invalid UTF-8 target must be rejected");
        assert!(matches!(
            error,
            InstructionSyncError::InvalidUtf8 { ref path } if path == &invalid_utf8_path
        ));
        assert_eq!(
            &*fs_adapter.opened_paths.borrow(),
            std::slice::from_ref(&invalid_utf8_path)
        );
        assert_eq!(
            &*fs_adapter.trace.borrow(),
            &["open_no_follow", "metadata", "metadata"]
        );
        assert!(fs_adapter.created_siblings.borrow().is_empty());
        assert_eq!(fs::read(&invalid_utf8_path).unwrap(), invalid_bytes);
        assert_eq!(directory_entries(fixture.path()), before);
        assert_redacted(&error);
    }

    #[test]
    fn instruction_publication_preserves_permissions_and_skips_identical_writes() {
        let fixture = TempDir::new().expect("create instruction fixture");
        let path = fixture.path().join("AGENTS.md");
        fs::write(&path, "existing instructions\n").expect("write instruction fixture");
        fs::set_permissions(&path, Permissions::from_mode(0o640))
            .expect("set instruction permissions");
        assert_error_display_contract(&path);

        let snapshot = read_target_snapshot(&RealInstructionFs, target(path.clone()))
            .expect("snapshot existing instructions");
        assert_eq!(snapshot.target.path, path);
        assert_eq!(
            snapshot.contents.as_deref(),
            Some("existing instructions\n")
        );
        assert_eq!(
            snapshot.content_version.as_deref(),
            Some(compute_content_version(b"existing instructions\n").as_str())
        );
        assert_eq!(snapshot.permissions.as_ref().unwrap().mode() & 0o777, 0o640);
        assert!(snapshot.identity.is_some());

        let fs_adapter = RecordingFs::real();
        let prepared = prepare_instruction_update(
            &fs_adapter,
            &snapshot,
            DocumentUpdate {
                bytes: GENERATED_SENTINEL.as_bytes().to_vec(),
                action: SyncAction::Updated,
            },
        )
        .expect("prepare instruction update")
        .expect("updated content must create a sibling");
        assert_eq!(prepared.action, SyncAction::Updated);
        assert_eq!(prepared.sibling_path.parent(), path.parent());
        assert_ne!(prepared.sibling_path, path);
        assert_eq!(
            fs::read(&prepared.sibling_path).unwrap(),
            GENERATED_SENTINEL.as_bytes()
        );
        assert_eq!(
            fs::metadata(&prepared.sibling_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o640
        );
        assert_eq!(
            &*fs_adapter.trace.borrow(),
            &[
                "create_sibling",
                "write_all",
                "set_permissions",
                "sync_file"
            ]
        );
        assert!(!format!("{prepared:?}").contains(GENERATED_SENTINEL));
        let sibling_path = prepared.sibling_path.clone();
        drop(prepared);
        assert!(
            !sibling_path.exists(),
            "RAII guard must remove its owned sibling"
        );

        let fs_adapter = RecordingFs::real();
        let unchanged = prepare_instruction_update(
            &fs_adapter,
            &snapshot,
            DocumentUpdate {
                bytes: snapshot.contents.as_deref().unwrap().as_bytes().to_vec(),
                action: SyncAction::Unchanged,
            },
        )
        .expect("identical instructions are a no-op");
        assert!(unchanged.is_none());
        assert!(fs_adapter.trace.borrow().is_empty());
        assert!(fs_adapter.opened_paths.borrow().is_empty());
        assert!(fs_adapter.created_siblings.borrow().is_empty());
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "existing instructions\n"
        );

        let absent_path = fixture.path().join("CLAUDE.md");
        let fs_adapter = RecordingFs::real();
        let absent_snapshot = read_target_snapshot(
            &fs_adapter,
            InstructionTarget {
                path: absent_path.clone(),
                existed: false,
            },
        )
        .expect("snapshot absent instruction target");
        assert!(absent_snapshot.contents.is_none());
        assert!(absent_snapshot.content_version.is_none());
        assert!(absent_snapshot.permissions.is_none());
        assert!(absent_snapshot.identity.is_none());
        assert!(fs_adapter.trace.borrow().is_empty());

        let absent_update = DocumentUpdate {
            bytes: GENERATED_SENTINEL.as_bytes().to_vec(),
            action: SyncAction::Updated,
        };
        let error = prepare_instruction_update(&fs_adapter, &absent_snapshot, absent_update)
            .expect_err("absent target cannot prepare an update");
        assert!(matches!(
            error,
            InstructionSyncError::Write { ref path, .. } if path == &absent_path
        ));

        let created = prepare_instruction_update(
            &fs_adapter,
            &absent_snapshot,
            DocumentUpdate {
                bytes: GENERATED_SENTINEL.as_bytes().to_vec(),
                action: SyncAction::Created,
            },
        )
        .expect("prepare absent instruction target")
        .expect("created content must create a sibling");
        assert_eq!(created.action, SyncAction::Created);
        assert_eq!(created.sibling_path.parent(), absent_path.parent());
        drop(created);
        assert!(!absent_path.exists());

        enum ExpectedPreparationError {
            Write,
            FileSync,
            Cleanup(CleanupFailure),
        }

        for (faults, expected_trace, expected_error, retains_io_source) in [
            (
                vec![Fault::CreateSibling],
                vec!["create_sibling"],
                ExpectedPreparationError::Write,
                false,
            ),
            (
                vec![Fault::Write],
                vec!["create_sibling", "write_all", "remove_owned", "sync_parent"],
                ExpectedPreparationError::Write,
                true,
            ),
            (
                vec![Fault::SetPermissions],
                vec![
                    "create_sibling",
                    "write_all",
                    "set_permissions",
                    "remove_owned",
                    "sync_parent",
                ],
                ExpectedPreparationError::Write,
                true,
            ),
            (
                vec![Fault::SyncFile],
                vec![
                    "create_sibling",
                    "write_all",
                    "set_permissions",
                    "sync_file",
                    "remove_owned",
                    "sync_parent",
                ],
                ExpectedPreparationError::FileSync,
                true,
            ),
            (
                vec![Fault::Write, Fault::RemoveOwned],
                vec![
                    "create_sibling",
                    "write_all",
                    "remove_owned",
                    "remove_owned",
                    "sync_parent",
                ],
                ExpectedPreparationError::Cleanup(CleanupFailure::RemoveOwned),
                false,
            ),
            (
                vec![Fault::Write, Fault::SyncParent],
                vec!["create_sibling", "write_all", "remove_owned", "sync_parent"],
                ExpectedPreparationError::Cleanup(CleanupFailure::SyncParent),
                false,
            ),
        ] {
            let fs_adapter = RecordingFs::failing(&faults);
            let error = prepare_instruction_update(
                &fs_adapter,
                &snapshot,
                DocumentUpdate {
                    bytes: GENERATED_SENTINEL.as_bytes().to_vec(),
                    action: SyncAction::Updated,
                },
            )
            .expect_err("injected preparation fault must fail");
            match expected_error {
                ExpectedPreparationError::Write => assert!(matches!(
                    error,
                    InstructionSyncError::Write { ref path, .. } if path == &snapshot.target.path
                )),
                ExpectedPreparationError::FileSync => assert!(matches!(
                    error,
                    InstructionSyncError::FileSync { ref path, .. } if path == &snapshot.target.path
                )),
                ExpectedPreparationError::Cleanup(cleanup) => assert!(matches!(
                    error,
                    InstructionSyncError::WithCleanupFailure {
                        ref primary,
                        cleanup: actual_cleanup,
                    } if actual_cleanup == cleanup
                        && matches!(primary.as_ref(), InstructionSyncError::Write { path, .. } if path == &snapshot.target.path)
                )),
            }
            assert_eq!(&*fs_adapter.trace.borrow(), &expected_trace);
            assert!(
                fs_adapter
                    .created_siblings
                    .borrow()
                    .iter()
                    .all(|sibling| !sibling.exists())
            );
            if retains_io_source {
                assert_io_source(&error);
            }
            assert_redacted(&error);
        }
    }

    fn tool(name: &str) -> ToolDesc {
        ToolDesc {
            name: name.to_owned(),
            description: "bounded public description".to_owned(),
            input_schema: serde_json::json!({"type": "object"}),
        }
    }

    fn owned_instruction_siblings(directory: &Path) -> Vec<PathBuf> {
        directory_entries(directory)
            .into_iter()
            .filter(|path| {
                path.file_name()
                    .is_some_and(|name| name.to_string_lossy().contains(".tower-instruction."))
            })
            .collect()
    }

    fn prepared_publication<'a>(
        adapter: &'a impl InstructionFs,
        initial: &str,
    ) -> (
        TempDir,
        PathBuf,
        TargetSnapshot,
        PreparedInstructionUpdate<'a>,
    ) {
        let fixture = TempDir::new().expect("create publication fixture");
        let path = fixture.path().join("AGENTS.md");
        fs::write(&path, initial).expect("write publication fixture");
        fs::set_permissions(&path, Permissions::from_mode(0o640))
            .expect("set publication fixture permissions");
        let snapshot = read_target_snapshot(&RealInstructionFs, target(path.clone()))
            .expect("snapshot publication fixture");
        let prepared = prepare_instruction_update(
            adapter,
            &snapshot,
            DocumentUpdate {
                bytes: b"generated\n".to_vec(),
                action: SyncAction::Updated,
            },
        )
        .expect("prepare publication")
        .expect("changed bytes require a prepared sibling");
        (fixture, path, snapshot, prepared)
    }

    #[test]
    fn instruction_publication_claims_snapshot_and_never_overwrites_concurrent_content() {
        let adapter = RecordingFs::real();
        let (fixture, path, snapshot, prepared) = prepared_publication(&adapter, "original\n");
        fs::write(&path, "edited before claim\n").unwrap();

        let error = publish_instruction_update(&adapter, snapshot, prepared)
            .expect_err("edit before claim must invalidate the snapshot");
        assert!(matches!(
            error,
            InstructionSyncError::ValidateClaim {
                path: ref error_path,
                reason: ClaimValidationReason::ContentChanged,
            } if error_path == &path
        ));
        assert_eq!(fs::read_to_string(&path).unwrap(), "edited before claim\n");
        assert!(owned_instruction_siblings(fixture.path()).is_empty());

        let adapter = RecordingFs::real().with_publish_occupant(b"replacement after claim\n");
        let (fixture, path, snapshot, prepared) = prepared_publication(&adapter, "original\n");
        let error = publish_instruction_update(&adapter, snapshot, prepared)
            .expect_err("replacement after claim must win publication");
        assert!(
            matches!(error, InstructionSyncError::Publish { path: ref error_path, .. } if error_path == &path)
        );
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "replacement after claim\n"
        );
        assert!(owned_instruction_siblings(fixture.path()).is_empty());

        let fixture = TempDir::new().expect("create absent publication fixture");
        let absent = fixture.path().join("CLAUDE.md");
        let adapter = RecordingFs::real();
        let snapshot = read_target_snapshot(
            &adapter,
            InstructionTarget {
                path: absent.clone(),
                existed: false,
            },
        )
        .unwrap();
        let prepared = prepare_instruction_update(
            &adapter,
            &snapshot,
            DocumentUpdate {
                bytes: b"generated\n".to_vec(),
                action: SyncAction::Created,
            },
        )
        .unwrap()
        .unwrap();
        fs::write(&absent, "late occupant\n").unwrap();
        let error = publish_instruction_update(&adapter, snapshot, prepared)
            .expect_err("late occupant must win");
        assert!(matches!(error, InstructionSyncError::Publish { ref path, .. } if path == &absent));
        assert_eq!(fs::read_to_string(&absent).unwrap(), "late occupant\n");
        assert!(adapter.operations.borrow().ends_with(&[
            RecordedOperation::Rename(NamespaceTransition::Publish),
            RecordedOperation::RemoveOwned,
            RecordedOperation::SyncParent(NamespaceTransition::Cleanup),
        ]));
        assert!(owned_instruction_siblings(fixture.path()).is_empty());

        let adapter = RecordingFs::real().with_publish_occupant(b"first replacement\n");
        let (fixture, path, snapshot, prepared) = prepared_publication(&adapter, "original\n");
        adapter.set_cleanup_replacement(path.clone(), b"second replacement\n");
        let error = publish_instruction_update(&adapter, snapshot, prepared)
            .expect_err("second replacement before cleanup must survive");
        assert!(
            matches!(error, InstructionSyncError::Publish { path: ref error_path, .. } if error_path == &path)
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "second replacement\n");
        assert!(owned_instruction_siblings(fixture.path()).is_empty());

        let adapter = RecordingFs::failing(&[Fault::PublishPermissionDenied])
            .with_publish_occupant(b"indeterminate concurrent occupant\n");
        let (fixture, path, snapshot, prepared) =
            prepared_publication(&adapter, "recoverable original\n");
        let error = publish_instruction_update(&adapter, snapshot, prepared)
            .expect_err("an uncertain publish failure must retain the displaced original");
        assert!(matches!(
            error,
            InstructionSyncError::Restore {
                path: ref error_path,
                ..
            } if error_path == &path
        ));
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            "indeterminate concurrent occupant\n"
        );
        let recoverable = owned_instruction_siblings(fixture.path());
        assert_eq!(recoverable.len(), 1);
        assert_eq!(
            fs::read_to_string(&recoverable[0]).unwrap(),
            "recoverable original\n"
        );
        assert_ne!(fs::read(&path).unwrap(), b"generated\n");
        assert_redacted(&error);
    }

    #[test]
    fn instruction_publication_failures_preserve_recoverable_content_and_remove_owned_siblings() {
        assert_prepublication_failures();
        assert_claim_validation_failures();
        assert_restore_failure_preserves_claim();
        assert_restore_sync_failure();
        assert_publish_sync_failure_preserves_claim();
        assert_cleanup_failures();
        assert_combined_failures();
        assert_repeated_removal_failure();
    }

    fn failed_publication(adapter: &RecordingFs) -> (TempDir, PathBuf, InstructionSyncError) {
        let (fixture, path, snapshot, prepared) = prepared_publication(adapter, "recoverable\n");
        let error = publish_instruction_update(adapter, snapshot, prepared).unwrap_err();
        assert_redacted(&error);
        (fixture, path, error)
    }

    fn assert_recoverable_claim(directory: &Path) {
        let recoverable = owned_instruction_siblings(directory);
        assert_eq!(recoverable.len(), 1);
        assert!(recoverable[0].to_string_lossy().ends_with(".claim"));
        assert_eq!(
            fs::read_to_string(&recoverable[0]).unwrap(),
            "recoverable\n"
        );
    }

    fn assert_prepublication_failures() {
        enum ExpectedFailure {
            Claim,
            Publish,
            DirectorySync(NamespaceTransition),
        }

        for (faults, expected) in [
            (vec![Fault::Claim], ExpectedFailure::Claim),
            (vec![Fault::Publish], ExpectedFailure::Publish),
            (
                vec![Fault::SyncParentAt(NamespaceTransition::Claim)],
                ExpectedFailure::DirectorySync(NamespaceTransition::Claim),
            ),
        ] {
            let adapter = RecordingFs::failing(&faults);
            let (fixture, path, error) = failed_publication(&adapter);
            match expected {
                ExpectedFailure::Claim => assert!(matches!(
                    error,
                    InstructionSyncError::Claim {
                        path: ref error_path,
                        ref source,
                    } if error_path == &path && source.to_string() == HOOK_SENTINEL
                )),
                ExpectedFailure::Publish => assert!(matches!(
                    error,
                    InstructionSyncError::Publish {
                        path: ref error_path,
                        ref source,
                    } if error_path == &path && source.to_string() == HOOK_SENTINEL
                )),
                ExpectedFailure::DirectorySync(transition) => assert!(matches!(
                    error,
                    InstructionSyncError::DirectorySync {
                        path: ref error_path,
                        transition: actual,
                        ref source,
                    } if error_path == &path
                        && actual == transition
                        && source.to_string() == HOOK_SENTINEL
                )),
            }
            assert_eq!(fs::read_to_string(&path).unwrap(), "recoverable\n");
            assert!(owned_instruction_siblings(fixture.path()).is_empty());
        }
    }

    fn assert_claim_validation_failures() {
        for (mutation, expected, recovered, recovered_mode) in [
            (
                ClaimMutation::Unreadable,
                ClaimValidationReason::Unreadable,
                "recoverable\n",
                Some(0o640),
            ),
            (
                ClaimMutation::IdentityChanged,
                ClaimValidationReason::IdentityChanged,
                "identity replacement\n",
                None,
            ),
            (
                ClaimMutation::ContentAndPermissionsChanged,
                ClaimValidationReason::ContentChanged,
                "content changed\n",
                Some(0o600),
            ),
            (
                ClaimMutation::PermissionsChanged,
                ClaimValidationReason::PermissionsChanged,
                "recoverable\n",
                Some(0o600),
            ),
        ] {
            let adapter = RecordingFs::real().with_claim_mutation(mutation);
            let (fixture, path, error) = failed_publication(&adapter);
            assert!(
                matches!(
                    error,
                    InstructionSyncError::ValidateClaim {
                        path: ref error_path,
                        reason,
                    } if error_path == &path && reason == expected
                ),
                "{mutation:?}: expected {expected:?} for {path:?}, got {error:?}"
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), recovered);
            if let Some(recovered_mode) = recovered_mode {
                assert_eq!(
                    fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                    recovered_mode
                );
            }
            assert_ne!(fs::read(&path).unwrap(), b"generated\n");
            assert!(owned_instruction_siblings(fixture.path()).is_empty());
        }
    }

    fn assert_restore_failure_preserves_claim() {
        let adapter = RecordingFs::failing(&[Fault::Publish, Fault::Restore]);
        let (fixture, path, error) = failed_publication(&adapter);
        assert!(matches!(
            error,
            InstructionSyncError::Restore {
                path: ref error_path,
                ref source,
            } if error_path == &path && source.to_string() == HOOK_SENTINEL
        ));
        assert!(!path.exists());
        assert_recoverable_claim(fixture.path());
    }

    fn assert_restore_sync_failure() {
        let adapter = RecordingFs::failing(&[
            Fault::Publish,
            Fault::SyncParentAt(NamespaceTransition::Restore),
        ]);
        let (fixture, path, error) = failed_publication(&adapter);
        assert!(matches!(
            error,
            InstructionSyncError::DirectorySync {
                path: ref error_path,
                transition: NamespaceTransition::Restore,
                ref source,
            } if error_path == &path && source.to_string() == HOOK_SENTINEL
        ));
        assert_eq!(fs::read_to_string(&path).unwrap(), "recoverable\n");
        assert!(owned_instruction_siblings(fixture.path()).is_empty());
    }

    fn assert_publish_sync_failure_preserves_claim() {
        let adapter = RecordingFs::failing(&[Fault::SyncParentAt(NamespaceTransition::Publish)]);
        let (fixture, path, error) = failed_publication(&adapter);
        assert!(matches!(
            error,
            InstructionSyncError::DirectorySync {
                path: ref error_path,
                transition: NamespaceTransition::Publish,
                ref source,
            } if error_path == &path && source.to_string() == HOOK_SENTINEL
        ));
        assert_eq!(fs::read_to_string(&path).unwrap(), "generated\n");
        assert_recoverable_claim(fixture.path());
    }

    fn assert_cleanup_failures() {
        for fault in [
            Fault::RemoveOwned,
            Fault::SyncParentAt(NamespaceTransition::Cleanup),
        ] {
            let remove_fails = fault == Fault::RemoveOwned;
            let adapter = RecordingFs::failing(&[fault]);
            let (fixture, path, error) = failed_publication(&adapter);
            if remove_fails {
                assert!(matches!(
                    error,
                    InstructionSyncError::Cleanup {
                        path: ref error_path,
                        ref source,
                    } if error_path == &path && source.to_string() == HOOK_SENTINEL
                ));
            } else {
                assert!(matches!(
                    error,
                    InstructionSyncError::DirectorySync {
                        path: ref error_path,
                        transition: NamespaceTransition::Cleanup,
                        ref source,
                    } if error_path == &path
                        && source.to_string() == HOOK_SENTINEL
                ));
            }
            assert_eq!(fs::read_to_string(&path).unwrap(), "generated\n");
            assert!(owned_instruction_siblings(fixture.path()).is_empty());
            if remove_fails {
                assert!(adapter.operations.borrow().ends_with(&[
                    RecordedOperation::RemoveOwned,
                    RecordedOperation::RemoveOwned,
                    RecordedOperation::SyncParent(NamespaceTransition::Cleanup),
                ]));
            }
        }
    }

    fn assert_combined_failures() {
        for (faults, cleanup, suffix) in [
            (
                vec![
                    Fault::Publish,
                    Fault::RemoveOwned,
                    Fault::SyncParentAt(NamespaceTransition::Cleanup),
                ],
                CleanupFailure::RemoveOwned,
                "remove failed",
            ),
            (
                vec![
                    Fault::Publish,
                    Fault::SyncParentAt(NamespaceTransition::Cleanup),
                ],
                CleanupFailure::SyncParent,
                "parent sync failed",
            ),
        ] {
            let adapter = RecordingFs::failing(&faults);
            let (fixture, path, error) = failed_publication(&adapter);
            match &error {
                InstructionSyncError::WithCleanupFailure {
                    primary,
                    cleanup: actual_cleanup,
                } => {
                    assert_eq!(*actual_cleanup, cleanup);
                    assert!(matches!(
                        primary.as_ref(),
                        InstructionSyncError::Publish {
                            path: error_path,
                            source,
                        } if error_path == &path && source.to_string() == HOOK_SENTINEL
                    ));
                }
                other => panic!("expected publish with cleanup failure, got {other:?}"),
            }
            assert_eq!(
                error.to_string(),
                format!("publish failed: {path:?} (cleanup: {suffix})")
            );
            let operations = adapter.operations.borrow();
            let removal = operations
                .iter()
                .position(|operation| *operation == RecordedOperation::RemoveOwned)
                .unwrap();
            if cleanup == CleanupFailure::RemoveOwned {
                assert!(operations.ends_with(&[
                    RecordedOperation::RemoveOwned,
                    RecordedOperation::RemoveOwned,
                    RecordedOperation::SyncParent(NamespaceTransition::Cleanup),
                ]));
            } else {
                assert_eq!(
                    operations.get(removal + 1),
                    Some(&RecordedOperation::SyncParent(NamespaceTransition::Cleanup))
                );
            }
            drop(operations);
            assert_eq!(fs::read_to_string(&path).unwrap(), "recoverable\n");
            assert!(owned_instruction_siblings(fixture.path()).is_empty());
        }
    }

    fn assert_repeated_removal_failure() {
        let adapter =
            RecordingFs::failing(&[Fault::Publish, Fault::RemoveOwned, Fault::RemoveOwned]);
        let (fixture, path, error) = failed_publication(&adapter);
        assert!(matches!(
            error,
            InstructionSyncError::WithCleanupFailure {
                cleanup: CleanupFailure::RemoveOwned,
                ..
            }
        ));
        assert_eq!(fs::read_to_string(&path).unwrap(), "recoverable\n");
        assert!(owned_instruction_siblings(fixture.path()).is_empty());
        assert!(adapter.operations.borrow().ends_with(&[
            RecordedOperation::RemoveOwned,
            RecordedOperation::RemoveOwned,
            RecordedOperation::RemoveOwned,
            RecordedOperation::SyncParent(NamespaceTransition::Cleanup),
        ]));
    }

    #[test]
    fn instruction_publication_syncs_parent_after_each_namespace_transition() {
        fn namespace_trace(adapter: &RecordingFs) -> Vec<RecordedOperation> {
            adapter
                .operations
                .borrow()
                .iter()
                .copied()
                .filter(|operation| {
                    matches!(
                        operation,
                        RecordedOperation::Rename(_)
                            | RecordedOperation::RemoveOwned
                            | RecordedOperation::SyncParent(_)
                    )
                })
                .collect()
        }

        let fixture = TempDir::new().unwrap();
        let absent = fixture.path().join("AGENTS.md");
        let adapter = RecordingFs::real();
        let result = synchronize_instruction_file_with(
            &adapter,
            InstructionTarget {
                path: absent.clone(),
                existed: false,
            },
            &[tool("tower_read_file")],
        )
        .unwrap();
        assert_eq!(result.action, SyncAction::Created);
        assert_eq!(result.path, absent);
        assert_eq!(
            namespace_trace(&adapter),
            [
                RecordedOperation::Rename(NamespaceTransition::Publish),
                RecordedOperation::SyncParent(NamespaceTransition::Publish),
            ]
        );

        let adapter = RecordingFs::real();
        let result = synchronize_instruction_file_with(
            &adapter,
            target(absent.clone()),
            &[tool("tower_search_text")],
        )
        .unwrap();
        assert_eq!(result.action, SyncAction::Updated);
        assert_eq!(result.path, absent);
        assert_eq!(
            namespace_trace(&adapter),
            [
                RecordedOperation::Rename(NamespaceTransition::Claim),
                RecordedOperation::SyncParent(NamespaceTransition::Claim),
                RecordedOperation::Rename(NamespaceTransition::Publish),
                RecordedOperation::SyncParent(NamespaceTransition::Publish),
                RecordedOperation::RemoveOwned,
                RecordedOperation::SyncParent(NamespaceTransition::Cleanup),
            ]
        );
        assert!(owned_instruction_siblings(fixture.path()).is_empty());

        let adapter = RecordingFs::real().with_claim_mutation(ClaimMutation::PermissionsChanged);
        let (fixture, path, snapshot, prepared) = prepared_publication(&adapter, "recoverable\n");
        let error = publish_instruction_update(&adapter, snapshot, prepared).unwrap_err();
        assert!(matches!(
            error,
            InstructionSyncError::ValidateClaim {
                path: ref error_path,
                reason: ClaimValidationReason::PermissionsChanged,
            } if error_path == &path
        ));
        assert_eq!(
            namespace_trace(&adapter),
            [
                RecordedOperation::Rename(NamespaceTransition::Claim),
                RecordedOperation::SyncParent(NamespaceTransition::Claim),
                RecordedOperation::Rename(NamespaceTransition::Restore),
                RecordedOperation::SyncParent(NamespaceTransition::Restore),
                RecordedOperation::RemoveOwned,
                RecordedOperation::SyncParent(NamespaceTransition::Cleanup),
            ]
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "recoverable\n");
        assert!(owned_instruction_siblings(fixture.path()).is_empty());
    }

    #[test]
    fn instruction_synchronization_derives_newline_style_and_maps_document_errors() {
        let tools = [tool("tower_read_file")];
        for (name, initial, style) in [
            ("lf.md", "handwritten\n", NewlineStyle::Lf),
            ("crlf.md", "handwritten\r\n", NewlineStyle::CrLf),
            ("none.md", "handwritten", NewlineStyle::Lf),
        ] {
            let fixture = TempDir::new().unwrap();
            let path = fixture.path().join(name);
            fs::write(&path, initial).unwrap();
            fs::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
            let block = render_guidance_block(&tools, style);
            let expected = update_instruction_document(Some(initial), &block, style)
                .unwrap()
                .bytes;

            let result = synchronize_instruction_file(target(path.clone()), &tools).unwrap();
            assert_eq!(result.action, SyncAction::Updated);
            assert_eq!(result.path, path);
            assert_eq!(fs::read(&path).unwrap(), expected);
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o640
            );
            if style == NewlineStyle::CrLf {
                assert!(
                    !fs::read_to_string(&path)
                        .unwrap()
                        .replace("\r\n", "")
                        .contains('\n')
                );
            }
            assert!(owned_instruction_siblings(fixture.path()).is_empty());
        }

        let fixture = TempDir::new().unwrap();
        let path = fixture.path().join("AGENTS.md");
        let malformed = format!("{CONTENT_SENTINEL}\n<!-- tower:mcp:start -->\n");
        fs::write(&path, &malformed).unwrap();
        fs::set_permissions(&path, Permissions::from_mode(0o640)).unwrap();
        let error = synchronize_instruction_file(target(path.clone()), &tools)
            .expect_err("malformed marker must fail");
        assert!(matches!(
            error,
            InstructionSyncError::Document {
                path: ref error_path,
                source: InstructionDocumentError::MissingMarker {
                    missing: crate::adapters::instructions::MarkerKind::End,
                },
            } if error_path == &path
        ));
        assert_eq!(fs::read(&path).unwrap(), malformed.as_bytes());
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o640
        );
        assert!(owned_instruction_siblings(fixture.path()).is_empty());
        assert_redacted(&error);
    }
}
