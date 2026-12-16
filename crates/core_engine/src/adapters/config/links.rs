use std::fs;
use std::io;
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordLinkOutcome {
    Unchanged,
    Committed,
    CommittedWithDurabilityWarning {
        operation: DurabilityOperation,
        error_kind: io::ErrorKind,
    },
}

#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DurabilityOperation {
    SyncParentDirectory,
}

#[derive(Debug, thiserror::Error)]
pub enum RecordLinkError {
    #[error("workspace is not a directory: {path}")]
    WorkspaceNotDirectory { path: PathBuf },
    #[error("tower directory is missing: {path}")]
    TowerDirectoryMissing { path: PathBuf },
    #[error("tower directory is a symlink: {path}")]
    TowerDirectorySymlink { path: PathBuf },
    #[error("config file is a symlink: {path}")]
    ConfigSymlink { path: PathBuf },
    #[error("failed to canonicalize package root {path}: {source}")]
    PackageCanonicalize {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("package root is not a directory: {path}")]
    PackageNotDirectory { path: PathBuf },
    #[error("package path is not valid UTF-8: {path}")]
    PackagePathNotUtf8 { path: PathBuf },
    #[error("failed to lock workspace: {source}")]
    Lock {
        #[source]
        source: io::Error,
    },
    #[error("failed to read config {path}: {source}")]
    ConfigRead {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("failed to parse config {path}: {source}")]
    ConfigParse {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error("failed to serialize config: {source}")]
    ConfigSerialize {
        #[source]
        source: toml_edit::TomlError,
    },
    #[error("failed to create staging file: {source}")]
    StageCreate {
        #[source]
        source: io::Error,
    },
    #[error("failed to write staging file: {source}")]
    StageWrite {
        #[source]
        source: io::Error,
        cleanup: Option<io::Error>,
    },
    #[error("failed to sync staging file: {source}")]
    StageSync {
        #[source]
        source: io::Error,
    },
    #[error("failed to rename staging file: {source}")]
    CommitRename {
        #[source]
        source: io::Error,
    },
}

/// Filesystem boundary for the atomic link writer.
///
/// The writer deliberately owns validation and error mapping; this trait only
/// exposes the fallible OS operations so the contract matrix can inject a
/// deterministic failure at each commit boundary.
#[allow(dead_code)]
trait LinkWriterOps {
    fn lock_directory(&self, workspace_root: &Path) -> io::Result<fs::File>;
    fn read_config(&self, directory: &fs::File) -> Result<Option<ConfigFile>, ConfigAccessError>;
    fn serialize(&self, document: &toml_edit::DocumentMut)
    -> Result<Vec<u8>, toml_edit::TomlError>;
    fn create_stage(&self, directory: &fs::File, name: &Path) -> io::Result<fs::File>;
    fn write_stage(&self, stage: &mut fs::File, bytes: &[u8]) -> io::Result<()>;
    fn flush_stage(&self, stage: &mut fs::File) -> io::Result<()>;
    fn sync_stage(&self, stage: &fs::File) -> io::Result<()>;
    fn rename_stage(
        &self,
        directory: &fs::File,
        stage: &Path,
        expected: Option<FileIdentity>,
    ) -> Result<(), CommitError>;
    fn sync_parent_directory(&self, directory: &fs::File) -> io::Result<()>;
    fn cleanup_stage(&self, directory: &fs::File, stage: &Path) -> io::Result<()>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

struct ConfigFile {
    bytes: Vec<u8>,
    permissions: fs::Permissions,
    identity: FileIdentity,
}

enum ConfigAccessError {
    Symlink,
    Io(io::Error),
}

enum CommitError {
    Symlink,
    Io(io::Error),
}

struct RealLinkWriterOps;

impl LinkWriterOps for RealLinkWriterOps {
    fn lock_directory(&self, workspace_root: &Path) -> io::Result<fs::File> {
        use rustix::fs::{Mode, OFlags, open, openat};

        let workspace = open(
            workspace_root,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        let directory = openat(
            &workspace,
            ".tower",
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map(fs::File::from)
        .map_err(io::Error::from)?;
        rustix::fs::flock(&directory, rustix::fs::FlockOperation::LockExclusive)
            .map_err(io::Error::from)?;
        Ok(directory)
    }

    fn read_config(&self, directory: &fs::File) -> Result<Option<ConfigFile>, ConfigAccessError> {
        use rustix::fs::{Mode, OFlags, openat};

        let file = match openat(
            directory,
            "config.toml",
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(file) => file,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(rustix::io::Errno::LOOP) => return Err(ConfigAccessError::Symlink),
            Err(source) => return Err(ConfigAccessError::Io(io::Error::from(source))),
        };
        let mut file = fs::File::from(file);
        let metadata = file.metadata().map_err(ConfigAccessError::Io)?;
        let identity = FileIdentity {
            device: metadata.dev(),
            inode: metadata.ino(),
        };
        let permissions = metadata.permissions();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(ConfigAccessError::Io)?;
        Ok(Some(ConfigFile {
            bytes,
            permissions,
            identity,
        }))
    }

    fn serialize(
        &self,
        document: &toml_edit::DocumentMut,
    ) -> Result<Vec<u8>, toml_edit::TomlError> {
        Ok(document.to_string().into_bytes())
    }

    fn create_stage(&self, directory: &fs::File, name: &Path) -> io::Result<fs::File> {
        rustix::fs::openat(
            directory,
            name,
            rustix::fs::OFlags::WRONLY
                | rustix::fs::OFlags::CREATE
                | rustix::fs::OFlags::EXCL
                | rustix::fs::OFlags::NOFOLLOW
                | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .map(fs::File::from)
        .map_err(io::Error::from)
    }

    fn write_stage(&self, stage: &mut fs::File, bytes: &[u8]) -> io::Result<()> {
        stage.write_all(bytes)
    }

    fn flush_stage(&self, stage: &mut fs::File) -> io::Result<()> {
        stage.flush()
    }

    fn sync_stage(&self, stage: &fs::File) -> io::Result<()> {
        stage.sync_all()
    }

    fn rename_stage(
        &self,
        directory: &fs::File,
        stage: &Path,
        expected: Option<FileIdentity>,
    ) -> Result<(), CommitError> {
        use rustix::fs::{Mode, OFlags, openat};

        let current = match openat(
            directory,
            "config.toml",
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(file) => Some(fs::File::from(file)),
            Err(rustix::io::Errno::NOENT) => None,
            Err(rustix::io::Errno::LOOP) => return Err(CommitError::Symlink),
            Err(source) => return Err(CommitError::Io(io::Error::from(source))),
        };
        let current_identity = current
            .as_ref()
            .map(|file| {
                file.metadata().map(|metadata| FileIdentity {
                    device: metadata.dev(),
                    inode: metadata.ino(),
                })
            })
            .transpose()
            .map_err(CommitError::Io)?;
        if current_identity != expected {
            return Err(CommitError::Io(io::Error::other(
                "config changed while the link was being recorded",
            )));
        }
        rustix::fs::renameat(directory, stage, directory, "config.toml")
            .map_err(io::Error::from)
            .map_err(CommitError::Io)
    }

    fn sync_parent_directory(&self, directory: &fs::File) -> io::Result<()> {
        directory.sync_all()
    }

    fn cleanup_stage(&self, directory: &fs::File, stage: &Path) -> io::Result<()> {
        rustix::fs::unlinkat(directory, stage, rustix::fs::AtFlags::empty())
            .map_err(io::Error::from)
    }
}

#[allow(dead_code)]
pub(crate) fn record_link(
    workspace_root: &Path,
    package_root: &Path,
) -> Result<RecordLinkOutcome, RecordLinkError> {
    record_link_with_ops(workspace_root, package_root, &RealLinkWriterOps)
}

pub(crate) enum RecordLinkTransactionError<E> {
    Validation(E),
    Persist(RecordLinkError),
}

impl<E> From<RecordLinkError> for RecordLinkTransactionError<E> {
    fn from(error: RecordLinkError) -> Self {
        Self::Persist(error)
    }
}

pub(crate) fn record_link_validated<E>(
    workspace_root: &Path,
    package_root: &Path,
    validate: impl FnOnce(&super::TowerConfig) -> Result<(), E>,
) -> Result<RecordLinkOutcome, RecordLinkTransactionError<E>> {
    record_link_validated_with_ops(workspace_root, package_root, &RealLinkWriterOps, validate)
}

#[allow(dead_code)]
fn record_link_with_ops<O: LinkWriterOps>(
    workspace_root: &Path,
    package_root: &Path,
    ops: &O,
) -> Result<RecordLinkOutcome, RecordLinkError> {
    match record_link_validated_with_ops(workspace_root, package_root, ops, |_| {
        Ok::<(), std::convert::Infallible>(())
    }) {
        Ok(outcome) => Ok(outcome),
        Err(RecordLinkTransactionError::Persist(error)) => Err(error),
        Err(RecordLinkTransactionError::Validation(error)) => match error {},
    }
}

fn record_link_validated_with_ops<O: LinkWriterOps, E>(
    workspace_root: &Path,
    package_root: &Path,
    ops: &O,
    validate: impl FnOnce(&super::TowerConfig) -> Result<(), E>,
) -> Result<RecordLinkOutcome, RecordLinkTransactionError<E>> {
    validate_workspace(workspace_root)?;
    let tower_dir = workspace_root.join(".tower");
    validate_tower_directory(&tower_dir)?;
    let config_path = tower_dir.join("config.toml");
    reject_config_symlink(&config_path)?;

    let package_root =
        fs::canonicalize(package_root).map_err(|source| RecordLinkError::PackageCanonicalize {
            path: package_root.to_path_buf(),
            source,
        })?;
    if !package_root.is_dir() {
        return Err(RecordLinkError::PackageNotDirectory { path: package_root }.into());
    }
    let package_path =
        package_root
            .to_str()
            .ok_or_else(|| RecordLinkError::PackagePathNotUtf8 {
                path: package_root.clone(),
            })?;

    // The lock file descriptor remains alive through parent-directory sync, so
    // concurrent writers always reread the result of the preceding commit.
    let lock = ops
        .lock_directory(workspace_root)
        .map_err(|source| RecordLinkError::Lock { source })?;

    let locked_config = read_locked_config(ops, &lock, &config_path)?;
    let parsed = parse_locked_config(&locked_config.bytes, &config_path)?;
    if parsed
        .extensions
        .linked
        .iter()
        // Discovery rejects noncanonical spellings that Path equality normalizes.
        .any(|path| path.as_os_str() == package_root.as_os_str())
    {
        return Ok(RecordLinkOutcome::Unchanged);
    }
    validate(&parsed).map_err(RecordLinkTransactionError::Validation)?;
    let proposed = build_and_validate_proposed_config(ops, &locked_config.bytes, package_path)?;
    commit_config(
        ops,
        &lock,
        &config_path,
        proposed,
        locked_config.permissions,
        locked_config.identity,
    )
    .map_err(Into::into)
}

struct LockedConfig {
    bytes: Vec<u8>,
    permissions: Option<fs::Permissions>,
    identity: Option<FileIdentity>,
}

fn read_locked_config<O: LinkWriterOps>(
    ops: &O,
    lock: &fs::File,
    config_path: &Path,
) -> Result<LockedConfig, RecordLinkError> {
    match ops.read_config(lock) {
        Ok(Some(config)) => Ok(LockedConfig {
            bytes: config.bytes,
            permissions: Some(config.permissions),
            identity: Some(config.identity),
        }),
        Ok(None) => Ok(LockedConfig {
            bytes: Vec::new(),
            permissions: None,
            identity: None,
        }),
        Err(ConfigAccessError::Symlink) => Err(RecordLinkError::ConfigSymlink {
            path: config_path.to_path_buf(),
        }),
        Err(ConfigAccessError::Io(source)) => Err(RecordLinkError::ConfigRead {
            path: config_path.to_path_buf(),
            source,
        }),
    }
}

fn parse_locked_config(
    original: &[u8],
    config_path: &Path,
) -> Result<super::TowerConfig, RecordLinkError> {
    if original.is_empty() {
        return Ok(super::TowerConfig::default());
    }
    let original_text = std::str::from_utf8(original).map_err(|_| {
        config_parse_error(
            config_path,
            "workspace configuration must contain valid UTF-8",
        )
    })?;
    toml::from_str(original_text).map_err(|source| RecordLinkError::ConfigParse {
        path: config_path.to_path_buf(),
        source,
    })
}

fn build_and_validate_proposed_config<O: LinkWriterOps>(
    ops: &O,
    original: &[u8],
    package_path: &str,
) -> Result<Vec<u8>, RecordLinkError> {
    let mut document = if original.is_empty() {
        toml_edit::DocumentMut::new()
    } else {
        std::str::from_utf8(original)
            .map_err(|_| config_serialize_error("workspace configuration is not valid UTF-8"))?
            .parse::<toml_edit::DocumentMut>()
            .map_err(|source| RecordLinkError::ConfigSerialize { source })?
    };
    let extensions = document
        .entry("extensions")
        .or_insert(toml_edit::Item::Table(toml_edit::Table::new()));
    let linked = if let Some(table) = extensions.as_table_mut() {
        table
            .entry("linked")
            .or_insert(toml_edit::Item::Value(toml_edit::Value::Array(
                toml_edit::Array::new(),
            )))
            .as_array_mut()
    } else if let Some(table) = extensions.as_inline_table_mut() {
        table
            .entry("linked")
            .or_insert(toml_edit::Value::Array(toml_edit::Array::new()))
            .as_array_mut()
    } else {
        None
    }
    .ok_or_else(|| config_serialize_error("extensions.linked is not an array"))?;
    linked.push(package_path);

    let proposed = ops
        .serialize(&document)
        .map_err(|source| RecordLinkError::ConfigSerialize { source })?;
    let proposed_text = std::str::from_utf8(&proposed).map_err(|_| {
        config_serialize_error("serialized workspace configuration is not valid UTF-8")
    })?;
    proposed_text
        .parse::<toml_edit::DocumentMut>()
        .map_err(|source| RecordLinkError::ConfigSerialize { source })?;
    toml::from_str::<super::TowerConfig>(proposed_text).map_err(|_| {
        config_serialize_error("serialized workspace configuration violates the config schema")
    })?;
    Ok(proposed)
}

fn commit_config<O: LinkWriterOps>(
    ops: &O,
    lock: &fs::File,
    config_path: &Path,
    proposed: Vec<u8>,
    permissions: Option<fs::Permissions>,
    expected_identity: Option<FileIdentity>,
) -> Result<RecordLinkOutcome, RecordLinkError> {
    let (stage, stage_path) = create_unique_stage(ops, lock)?;
    let mut stage_guard = StageGuard::new(ops, lock, stage_path, stage);
    if let Some(permissions) = permissions
        && let Err(source) = stage_guard.file().set_permissions(permissions)
    {
        let cleanup = stage_guard.cleanup();
        return Err(RecordLinkError::StageWrite { source, cleanup });
    }
    if let Err(source) = ops.write_stage(stage_guard.file_mut(), &proposed) {
        let cleanup = stage_guard.cleanup();
        return Err(RecordLinkError::StageWrite { source, cleanup });
    }
    if let Err(source) = ops.flush_stage(stage_guard.file_mut()) {
        return Err(RecordLinkError::StageSync { source });
    }
    if let Err(source) = ops.sync_stage(stage_guard.file()) {
        return Err(RecordLinkError::StageSync { source });
    }
    stage_guard.close();
    match ops.rename_stage(lock, stage_guard.path(), expected_identity) {
        Ok(()) => {}
        Err(CommitError::Symlink) => {
            return Err(RecordLinkError::ConfigSymlink {
                path: config_path.to_path_buf(),
            });
        }
        Err(CommitError::Io(source)) => {
            return Err(RecordLinkError::CommitRename { source });
        }
    }
    stage_guard.commit();

    match ops.sync_parent_directory(lock) {
        Ok(()) => Ok(RecordLinkOutcome::Committed),
        Err(source) => Ok(RecordLinkOutcome::CommittedWithDurabilityWarning {
            operation: DurabilityOperation::SyncParentDirectory,
            error_kind: source.kind(),
        }),
    }
}

fn validate_workspace(workspace_root: &Path) -> Result<(), RecordLinkError> {
    let valid = fs::symlink_metadata(workspace_root)
        .is_ok_and(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink());
    if valid {
        Ok(())
    } else {
        Err(RecordLinkError::WorkspaceNotDirectory {
            path: workspace_root.to_path_buf(),
        })
    }
}

fn validate_tower_directory(tower_dir: &Path) -> Result<(), RecordLinkError> {
    match fs::symlink_metadata(tower_dir) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            Err(RecordLinkError::TowerDirectorySymlink {
                path: tower_dir.to_path_buf(),
            })
        }
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) | Err(_) => Err(RecordLinkError::TowerDirectoryMissing {
            path: tower_dir.to_path_buf(),
        }),
    }
}

fn reject_config_symlink(config_path: &Path) -> Result<(), RecordLinkError> {
    match fs::symlink_metadata(config_path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(RecordLinkError::ConfigSymlink {
            path: config_path.to_path_buf(),
        }),
        Ok(_) | Err(_) => Ok(()),
    }
}

fn config_parse_error(path: &Path, message: &str) -> RecordLinkError {
    let invalid = format!("linked = [\"{message}\"\n");
    let source = toml::from_str::<super::TowerConfig>(&invalid)
        .expect_err("the diagnostic fixture must remain invalid TOML");
    RecordLinkError::ConfigParse {
        path: path.to_path_buf(),
        source,
    }
}

fn config_serialize_error(message: &str) -> RecordLinkError {
    let invalid = format!("linked = [\"{message}\"\n");
    let source = invalid
        .parse::<toml_edit::DocumentMut>()
        .expect_err("the diagnostic fixture must remain invalid TOML");
    RecordLinkError::ConfigSerialize { source }
}

fn create_unique_stage<O: LinkWriterOps>(
    ops: &O,
    directory: &fs::File,
) -> Result<(fs::File, PathBuf), RecordLinkError> {
    static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(0);

    for _ in 0..128 {
        let id = NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed);
        let stage_path = PathBuf::from(format!(
            "config.toml.{}.{}.tmp_write",
            std::process::id(),
            id
        ));
        match ops.create_stage(directory, &stage_path) {
            Ok(stage) => return Ok((stage, stage_path)),
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(source) => return Err(RecordLinkError::StageCreate { source }),
        }
    }

    Err(RecordLinkError::StageCreate {
        source: io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not allocate a unique staging file",
        ),
    })
}

struct StageGuard<'a, O: LinkWriterOps> {
    ops: &'a O,
    directory: &'a fs::File,
    path: PathBuf,
    file: Option<fs::File>,
    armed: bool,
}

impl<'a, O: LinkWriterOps> StageGuard<'a, O> {
    fn new(ops: &'a O, directory: &'a fs::File, path: PathBuf, file: fs::File) -> Self {
        Self {
            ops,
            directory,
            path,
            file: Some(file),
            armed: true,
        }
    }

    fn file(&self) -> &fs::File {
        self.file
            .as_ref()
            .expect("an owned stage remains open before publication")
    }

    fn file_mut(&mut self) -> &mut fs::File {
        self.file
            .as_mut()
            .expect("an owned stage remains open before publication")
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn close(&mut self) {
        self.file.take();
    }

    fn cleanup(&mut self) -> Option<io::Error> {
        self.close();
        match self.ops.cleanup_stage(self.directory, &self.path) {
            Ok(()) => {
                self.armed = false;
                None
            }
            Err(source) => Some(source),
        }
    }

    fn commit(&mut self) {
        self.armed = false;
    }
}

impl<O: LinkWriterOps> Drop for StageGuard<'_, O> {
    fn drop(&mut self) {
        if self.armed {
            self.close();
            let _ = self.ops.cleanup_stage(self.directory, &self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use tempfile::tempdir;

    #[cfg(unix)]
    use std::os::unix::ffi::OsStringExt;
    #[cfg(unix)]
    use std::os::unix::fs::{PermissionsExt, symlink};

    fn stage_paths(tower_dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(tower_dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.contains(".tmp_write"))
            })
            .collect()
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum InjectedFailure {
        Lock,
        ConfigRead,
        ConfigSerialize,
        StageCreate,
        StageWrite,
        StageFlush,
        StageSync,
        CommitRename,
        SyncParentDirectory,
        Cleanup,
        TowerSymlinkSwap,
        ConfigSymlinkSwap,
    }

    /// Delegates every real filesystem operation except the one selected by a
    /// matrix row. This keeps the writer's validation and error mapping in the
    /// production path while making every commit boundary deterministic.
    struct DelegatingLinkWriterOps {
        failure: Option<InjectedFailure>,
        cleanup_failure: bool,
        swap_workspace: Option<PathBuf>,
    }

    impl DelegatingLinkWriterOps {
        fn clean() -> Self {
            Self {
                failure: None,
                cleanup_failure: false,
                swap_workspace: None,
            }
        }

        fn failing(failure: InjectedFailure) -> Self {
            Self {
                failure: Some(failure),
                cleanup_failure: false,
                swap_workspace: None,
            }
        }

        fn failing_write_cleanup() -> Self {
            Self {
                failure: Some(InjectedFailure::StageWrite),
                cleanup_failure: true,
                swap_workspace: None,
            }
        }

        fn swapping(workspace: &Path, failure: InjectedFailure) -> Self {
            Self {
                failure: Some(failure),
                cleanup_failure: false,
                swap_workspace: Some(workspace.to_path_buf()),
            }
        }

        fn fail(&self, operation: InjectedFailure) -> io::Result<()> {
            if self.failure == Some(operation) {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            } else {
                Ok(())
            }
        }
    }

    impl LinkWriterOps for DelegatingLinkWriterOps {
        fn lock_directory(&self, workspace_root: &Path) -> io::Result<fs::File> {
            self.fail(InjectedFailure::Lock)?;
            if self.failure == Some(InjectedFailure::TowerSymlinkSwap) {
                let workspace = self.swap_workspace.as_ref().unwrap();
                let tower_dir = workspace.join(".tower");
                fs::rename(tower_dir, workspace.join(".tower-real"))?;
                symlink(workspace.join(".tower-external"), workspace.join(".tower"))?;
            }
            RealLinkWriterOps.lock_directory(workspace_root)
        }

        fn read_config(
            &self,
            directory: &fs::File,
        ) -> Result<Option<ConfigFile>, ConfigAccessError> {
            self.fail(InjectedFailure::ConfigRead)
                .map_err(ConfigAccessError::Io)?;
            if self.failure == Some(InjectedFailure::ConfigSymlinkSwap) {
                let workspace = self.swap_workspace.as_ref().unwrap();
                let path = workspace.join(".tower/config.toml");
                fs::rename(&path, path.with_extension("toml.real"))
                    .map_err(ConfigAccessError::Io)?;
                symlink(workspace.join("external.toml"), path).map_err(ConfigAccessError::Io)?;
            }
            RealLinkWriterOps.read_config(directory)
        }

        fn serialize(
            &self,
            document: &toml_edit::DocumentMut,
        ) -> Result<Vec<u8>, toml_edit::TomlError> {
            if self.failure == Some(InjectedFailure::ConfigSerialize) {
                return Ok(b"[extensions]\nlinked = 1\n".to_vec());
            }
            RealLinkWriterOps.serialize(document)
        }

        fn create_stage(&self, directory: &fs::File, path: &Path) -> io::Result<fs::File> {
            self.fail(InjectedFailure::StageCreate)?;
            RealLinkWriterOps.create_stage(directory, path)
        }

        fn write_stage(&self, stage: &mut fs::File, bytes: &[u8]) -> io::Result<()> {
            self.fail(InjectedFailure::StageWrite)?;
            RealLinkWriterOps.write_stage(stage, bytes)
        }

        fn flush_stage(&self, stage: &mut fs::File) -> io::Result<()> {
            self.fail(InjectedFailure::StageFlush)?;
            RealLinkWriterOps.flush_stage(stage)
        }

        fn sync_stage(&self, stage: &fs::File) -> io::Result<()> {
            self.fail(InjectedFailure::StageSync)?;
            RealLinkWriterOps.sync_stage(stage)
        }

        fn rename_stage(
            &self,
            directory: &fs::File,
            stage: &Path,
            expected: Option<FileIdentity>,
        ) -> Result<(), CommitError> {
            self.fail(InjectedFailure::CommitRename)
                .map_err(CommitError::Io)?;
            RealLinkWriterOps.rename_stage(directory, stage, expected)
        }

        fn sync_parent_directory(&self, directory: &fs::File) -> io::Result<()> {
            self.fail(InjectedFailure::SyncParentDirectory)?;
            RealLinkWriterOps.sync_parent_directory(directory)
        }

        fn cleanup_stage(&self, directory: &fs::File, stage: &Path) -> io::Result<()> {
            if self.cleanup_failure {
                return Err(io::Error::from(io::ErrorKind::Other));
            }
            self.fail(InjectedFailure::Cleanup)?;
            RealLinkWriterOps.cleanup_stage(directory, stage)
        }
    }

    fn assert_preserved(config_path: &Path, original: &[u8], tower_dir: &Path) {
        assert_eq!(fs::read(config_path).unwrap(), original);
        assert!(
            stage_paths(tower_dir).is_empty(),
            "only owned stages may remain"
        );
    }

    #[test]
    fn noncanonical_spelling_does_not_suppress_the_canonical_link() {
        let fixture = tempdir().unwrap();
        let root = fixture.path().canonicalize().unwrap();
        let package = root.join("package");
        fs::create_dir(&package).unwrap();
        fs::create_dir(root.join(".tower")).unwrap();
        let dotted = root.join("./package");
        let config = root.join(".tower/config.toml");
        fs::write(&config, format!("[extensions]\nlinked = [{dotted:?}]\n")).unwrap();

        assert_eq!(
            record_link(&root, &package).unwrap(),
            RecordLinkOutcome::Committed
        );
        let parsed = crate::adapters::config::load_with_user(&root, None).unwrap();
        let links = parsed.extensions.linked;
        assert_eq!(links.len(), 2);
        assert_eq!(links[0].as_os_str(), dotted.as_os_str());
        assert_eq!(links[1].as_os_str(), package.as_os_str());
        assert_eq!(
            record_link(&root, &package).unwrap(),
            RecordLinkOutcome::Unchanged
        );
    }

    #[cfg(unix)]
    #[test]
    fn workspace_links_preserve_unrelated_config_and_survive_write_failures() {
        let fixture = tempdir().unwrap();
        let package_a = fixture.path().join("package-a");
        let package_b = fixture.path().join("package-b");
        fs::create_dir_all(&package_a).unwrap();
        fs::create_dir_all(&package_b).unwrap();

        let workspace_file = fixture.path().join("not-a-workspace");
        fs::write(&workspace_file, b"file").unwrap();
        assert!(matches!(
            record_link(&workspace_file, &package_a),
            Err(RecordLinkError::WorkspaceNotDirectory { path }) if path == workspace_file
        ));

        let missing_tower = fixture.path().join("missing-tower");
        fs::create_dir(&missing_tower).unwrap();
        assert!(matches!(
            record_link(&missing_tower, &package_a),
            Err(RecordLinkError::TowerDirectoryMissing { path })
                if path == missing_tower.join(".tower")
        ));

        let invalid_tower = fixture.path().join("invalid-tower");
        fs::create_dir(&invalid_tower).unwrap();
        fs::write(invalid_tower.join(".tower"), b"not a directory").unwrap();
        assert!(matches!(
            record_link(&invalid_tower, &package_a),
            Err(RecordLinkError::TowerDirectoryMissing { path })
                if path == invalid_tower.join(".tower")
        ));

        let symlinked_tower = fixture.path().join("symlinked-tower");
        let real_tower = fixture.path().join("real-tower");
        fs::create_dir(&symlinked_tower).unwrap();
        fs::create_dir(&real_tower).unwrap();
        symlink(&real_tower, symlinked_tower.join(".tower")).unwrap();
        assert!(matches!(
            record_link(&symlinked_tower, &package_a),
            Err(RecordLinkError::TowerDirectorySymlink { path })
                if path == symlinked_tower.join(".tower")
        ));

        let symlinked_config = fixture.path().join("symlinked-config");
        fs::create_dir_all(symlinked_config.join(".tower")).unwrap();
        let external_config = fixture.path().join("external.toml");
        fs::write(&external_config, b"[extensions]\n").unwrap();
        symlink(
            &external_config,
            symlinked_config.join(".tower/config.toml"),
        )
        .unwrap();
        assert!(matches!(
            record_link(&symlinked_config, &package_a),
            Err(RecordLinkError::ConfigSymlink { path })
                if path == symlinked_config.join(".tower/config.toml")
        ));
        assert_eq!(fs::read(&external_config).unwrap(), b"[extensions]\n");

        let tower_swap = fixture.path().join("tower-swap");
        fs::create_dir_all(tower_swap.join(".tower")).unwrap();
        fs::create_dir(tower_swap.join(".tower-external")).unwrap();
        let external_tower_config = tower_swap.join(".tower-external/config.toml");
        let external_tower_bytes = b"[daemon]\nidle_timeout_secs = 41\n";
        fs::write(&external_tower_config, external_tower_bytes).unwrap();
        assert!(matches!(
            record_link_with_ops(
                &tower_swap,
                &package_a,
                &DelegatingLinkWriterOps::swapping(&tower_swap, InjectedFailure::TowerSymlinkSwap,),
            ),
            Err(RecordLinkError::Lock { .. })
        ));
        assert_eq!(
            fs::read(&external_tower_config).unwrap(),
            external_tower_bytes
        );
        assert!(stage_paths(&tower_swap.join(".tower-external")).is_empty());

        let config_swap = fixture.path().join("config-swap");
        fs::create_dir_all(config_swap.join(".tower")).unwrap();
        let config_swap_path = config_swap.join(".tower/config.toml");
        fs::write(&config_swap_path, b"[extensions]\n").unwrap();
        let swapped_external = config_swap.join("external.toml");
        let swapped_external_bytes = b"[daemon]\nidle_timeout_secs = 43\n";
        fs::write(&swapped_external, swapped_external_bytes).unwrap();
        assert!(matches!(
            record_link_with_ops(
                &config_swap,
                &package_a,
                &DelegatingLinkWriterOps::swapping(
                    &config_swap,
                    InjectedFailure::ConfigSymlinkSwap,
                ),
            ),
            Err(RecordLinkError::ConfigSymlink { path }) if path == config_swap_path
        ));
        assert_eq!(fs::read(&swapped_external).unwrap(), swapped_external_bytes);
        assert!(stage_paths(&config_swap.join(".tower")).is_empty());

        let workspace = fixture.path().join("workspace");
        let tower_dir = workspace.join(".tower");
        fs::create_dir_all(&tower_dir).unwrap();
        let missing_package = fixture.path().join("missing-package");
        assert!(matches!(
            record_link(&workspace, &missing_package),
            Err(RecordLinkError::PackageCanonicalize { path, .. }) if path == missing_package
        ));

        let package_file = fixture.path().join("package-file");
        fs::write(&package_file, b"file").unwrap();
        assert!(matches!(
            record_link(&workspace, &package_file),
            Err(RecordLinkError::PackageNotDirectory { path }) if path == package_file
        ));

        let non_utf8_package = fixture
            .path()
            .join(std::ffi::OsString::from_vec(vec![b'p', b'k', b'g', 0xff]));
        fs::create_dir(&non_utf8_package).unwrap();
        assert!(matches!(
            record_link(&workspace, &non_utf8_package),
            Err(RecordLinkError::PackagePathNotUtf8 { .. })
        ));
        assert!(stage_paths(&tower_dir).is_empty());
        assert!(!tower_dir.join("config.toml").exists());

        let empty_workspace = fixture.path().join("empty-workspace");
        fs::create_dir_all(empty_workspace.join(".tower")).unwrap();
        assert_eq!(
            record_link(&empty_workspace, &package_a).unwrap(),
            RecordLinkOutcome::Committed
        );
        assert_eq!(
            crate::adapters::config::load_with_user(&empty_workspace, None)
                .unwrap()
                .extensions
                .linked,
            [fs::canonicalize(&package_a).unwrap()]
        );
        assert!(stage_paths(&empty_workspace.join(".tower")).is_empty());

        let invalid = b"[extensions\nunchanged = true\n";
        let config_path = tower_dir.join("config.toml");
        fs::write(&config_path, invalid).unwrap();
        assert!(matches!(
            record_link(&workspace, &package_a),
            Err(RecordLinkError::ConfigParse { path, .. }) if path == config_path
        ));
        assert_eq!(fs::read(&config_path).unwrap(), invalid);
        assert!(stage_paths(&tower_dir).is_empty());

        let inline = b"extensions = { linked = [] }\n";
        fs::write(&config_path, inline).unwrap();
        assert_eq!(
            record_link(&workspace, &package_a).unwrap(),
            RecordLinkOutcome::Committed
        );
        assert_eq!(
            crate::adapters::config::load_with_user(&workspace, None)
                .unwrap()
                .extensions
                .linked,
            [fs::canonicalize(&package_a).unwrap()]
        );
        assert!(stage_paths(&tower_dir).is_empty());

        let original = b"# keep this comment\n[daemon]\nidle_timeout_secs = 17\n";
        fs::write(&config_path, original).unwrap();
        fs::set_permissions(&config_path, fs::Permissions::from_mode(0o640)).unwrap();
        assert_eq!(
            record_link(&workspace, &package_a).unwrap(),
            RecordLinkOutcome::Committed
        );
        let first_commit = fs::read(&config_path).unwrap();
        assert_ne!(first_commit, original);
        assert!(
            String::from_utf8_lossy(&first_commit).contains("# keep this comment"),
            "unrelated comments must survive the edit"
        );
        assert_eq!(
            fs::metadata(&config_path).unwrap().permissions().mode() & 0o777,
            0o640
        );
        assert!(stage_paths(&tower_dir).is_empty());

        assert_eq!(
            record_link(&workspace, &package_a).unwrap(),
            RecordLinkOutcome::Unchanged
        );
        assert_eq!(fs::read(&config_path).unwrap(), first_commit);
        assert_eq!(
            record_link(&workspace, &package_b).unwrap(),
            RecordLinkOutcome::Committed
        );
        assert_eq!(
            record_link(&workspace, &package_a).unwrap(),
            RecordLinkOutcome::Unchanged
        );
        let parsed = crate::adapters::config::load_with_user(&workspace, None).unwrap();
        assert_eq!(
            parsed.extensions.linked,
            [
                fs::canonicalize(&package_a).unwrap(),
                fs::canonicalize(&package_b).unwrap()
            ]
        );

        let concurrent_packages: Vec<_> = (0..4)
            .map(|index| {
                let path = fixture.path().join(format!("concurrent-{index}"));
                fs::create_dir(&path).unwrap();
                path
            })
            .collect();
        let gate = Arc::new(Barrier::new(concurrent_packages.len()));
        let handles: Vec<_> = concurrent_packages
            .iter()
            .cloned()
            .map(|package| {
                let workspace = workspace.clone();
                let gate = Arc::clone(&gate);
                thread::spawn(move || {
                    gate.wait();
                    record_link(&workspace, &package)
                })
            })
            .collect();
        for handle in handles {
            assert_eq!(
                handle.join().unwrap().unwrap(),
                RecordLinkOutcome::Committed
            );
        }
        let parsed = crate::adapters::config::load_with_user(&workspace, None).unwrap();
        for package in &concurrent_packages {
            assert!(
                parsed
                    .extensions
                    .linked
                    .contains(&fs::canonicalize(package).unwrap())
            );
        }
        assert_eq!(
            parsed.extensions.linked.len(),
            2 + concurrent_packages.len()
        );
        assert!(stage_paths(&tower_dir).is_empty());

        // Every operation below is a real filesystem call except the named
        // injected boundary.
        let failure_matrix = [
            (InjectedFailure::Lock, "lock"),
            (InjectedFailure::ConfigRead, "config read"),
            (InjectedFailure::ConfigSerialize, "serialize"),
            (InjectedFailure::StageCreate, "stage create"),
            (InjectedFailure::StageWrite, "stage write"),
            (InjectedFailure::StageFlush, "stage flush"),
            (InjectedFailure::StageSync, "stage sync"),
            (InjectedFailure::CommitRename, "rename"),
        ];
        let committed_bytes = fs::read(&config_path).unwrap();
        let failure_package = fixture.path().join("failure-package");
        fs::create_dir(&failure_package).unwrap();
        for (failure, name) in failure_matrix {
            fs::write(&config_path, &committed_bytes).unwrap();
            let result = record_link_with_ops(
                &workspace,
                &failure_package,
                &DelegatingLinkWriterOps::failing(failure),
            );
            match (failure, result) {
                (InjectedFailure::Lock, Err(RecordLinkError::Lock { source }))
                | (InjectedFailure::ConfigRead, Err(RecordLinkError::ConfigRead { source, .. }))
                | (InjectedFailure::StageCreate, Err(RecordLinkError::StageCreate { source }))
                | (InjectedFailure::StageFlush, Err(RecordLinkError::StageSync { source }))
                | (InjectedFailure::StageSync, Err(RecordLinkError::StageSync { source }))
                | (InjectedFailure::CommitRename, Err(RecordLinkError::CommitRename { source })) => {
                    assert_eq!(source.kind(), io::ErrorKind::PermissionDenied, "{name}");
                }
                (
                    InjectedFailure::ConfigSerialize,
                    Err(RecordLinkError::ConfigSerialize { .. }),
                ) => {}
                (
                    InjectedFailure::StageWrite,
                    Err(RecordLinkError::StageWrite {
                        source,
                        cleanup: None,
                    }),
                ) => assert_eq!(source.kind(), io::ErrorKind::PermissionDenied, "{name}"),
                (_, outcome) => panic!("{name}: unexpected writer result {outcome:?}"),
            }
            assert_preserved(&config_path, &committed_bytes, &tower_dir);
        }

        // A failed cleanup must not hide the primary StageWrite error. Its
        // secondary context proves the owned orphan is intentionally retained.
        let write_cleanup = record_link_with_ops(
            &workspace,
            &failure_package,
            &DelegatingLinkWriterOps::failing_write_cleanup(),
        );
        assert!(matches!(
            write_cleanup,
            Err(RecordLinkError::StageWrite {
                source,
                cleanup: Some(cleanup),
            }) if source.kind() == io::ErrorKind::PermissionDenied
                && cleanup.kind() == io::ErrorKind::Other
        ));
        assert_eq!(fs::read(&config_path).unwrap(), committed_bytes);
        assert_eq!(
            stage_paths(&tower_dir).len(),
            1,
            "the failed cleanup retains only its owned stage"
        );
        for stage in stage_paths(&tower_dir) {
            fs::remove_file(stage).unwrap();
        }

        // Rename is the commit boundary: after it succeeds a parent-sync
        // failure is observable as a committed durability warning, with the
        // complete replacement bytes and no shadow artifact.
        let warning_package = fixture.path().join("warning-package");
        fs::create_dir(&warning_package).unwrap();
        let warning = record_link_with_ops(
            &workspace,
            &warning_package,
            &DelegatingLinkWriterOps::failing(InjectedFailure::SyncParentDirectory),
        );
        assert!(matches!(
            warning,
            Ok(RecordLinkOutcome::CommittedWithDurabilityWarning {
                operation: DurabilityOperation::SyncParentDirectory,
                error_kind: io::ErrorKind::PermissionDenied,
            })
        ));
        let warning_bytes = fs::read(&config_path).unwrap();
        assert_ne!(
            warning_bytes, committed_bytes,
            "rename committed before the durability warning"
        );
        assert!(stage_paths(&tower_dir).is_empty());

        let clean = record_link_with_ops(
            &workspace,
            &warning_package,
            &DelegatingLinkWriterOps::clean(),
        );
        assert_eq!(clean.unwrap(), RecordLinkOutcome::Unchanged);
    }
}
