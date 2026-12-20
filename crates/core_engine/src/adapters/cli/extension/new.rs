use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use super::templates::render_templates;

pub struct ScaffoldRequest {
    pub name: String,
    pub destination: PathBuf,
}

pub struct ScaffoldOutcome {
    pub destination: PathBuf,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ScaffoldError {
    InvalidName,
    DestinationExists,
    DestinationNotEmpty,
    DestinationIo,
    StageCreate,
    TemplateWrite,
    FileSync,
    DirectorySync,
    Publish,
    Cleanup,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DestinationState {
    Missing,
    EmptyDirectory(DirectoryIdentity),
    ExistingFile,
    NonEmptyDirectory,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct DirectoryIdentity {
    device: u64,
    inode: u64,
}

impl DirectoryIdentity {
    fn from_metadata(metadata: &fs::Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

trait ScaffoldFs {
    fn inspect_destination(&mut self, destination: &Path) -> io::Result<DestinationState>;
    fn create_stage(&mut self, stage: &Path) -> io::Result<()>;
    fn create_directory(&mut self, directory: &Path) -> io::Result<()>;
    fn write_template(&mut self, path: &Path, content: &[u8]) -> io::Result<()>;
    fn sync_file(&mut self, path: &Path) -> io::Result<()>;
    fn sync_directory(&mut self, directory: &Path) -> io::Result<()>;
    fn before_publish(&mut self, stage: &Path, destination: &Path) -> io::Result<()>;
    fn publish(
        &mut self,
        stage: &Path,
        destination: &Path,
        initial_state: DestinationState,
    ) -> io::Result<()>;
    fn cleanup_stage(&mut self, stage: &Path) -> io::Result<()>;
}

#[derive(Default)]
struct RealScaffoldFs {
    // Pin the original directory so its identity cannot be reused during publication.
    owned_stage: Option<File>,
}

#[cfg(test)]
thread_local! {
    static TEST_SCAFFOLD_FS: std::cell::RefCell<Option<Box<dyn ScaffoldFs>>> =
        std::cell::RefCell::new(None);
}

impl ScaffoldFs for RealScaffoldFs {
    fn inspect_destination(&mut self, destination: &Path) -> io::Result<DestinationState> {
        inspect_destination(destination)
    }

    fn create_stage(&mut self, stage: &Path) -> io::Result<()> {
        use rustix::fs::{Mode, OFlags};
        fs::create_dir(stage)?;
        self.owned_stage = Some(
            rustix::fs::open(
                stage,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW,
                Mode::empty(),
            )?
            .into(),
        );
        Ok(())
    }

    fn create_directory(&mut self, directory: &Path) -> io::Result<()> {
        fs::create_dir(directory)
    }

    fn write_template(&mut self, path: &Path, content: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        file.write_all(content)
    }

    fn sync_file(&mut self, path: &Path) -> io::Result<()> {
        File::open(path)?.sync_all()
    }

    fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
        File::open(directory)?.sync_all()
    }

    fn before_publish(&mut self, _stage: &Path, _destination: &Path) -> io::Result<()> {
        Ok(())
    }

    fn publish(
        &mut self,
        stage: &Path,
        destination: &Path,
        initial_state: DestinationState,
    ) -> io::Result<()> {
        match initial_state {
            DestinationState::Missing => crate::adapters::fs::rename_noreplace(stage, destination),
            DestinationState::EmptyDirectory(identity) => {
                publish_over_empty_directory(stage, destination, identity)
            }
            DestinationState::ExistingFile | DestinationState::NonEmptyDirectory => {
                Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "destination is not replaceable",
                ))
            }
        }
    }

    fn cleanup_stage(&mut self, stage: &Path) -> io::Result<()> {
        // After a failed exchange rollback the stage path may name the user's directory.
        let owned = self
            .owned_stage
            .take()
            .ok_or_else(|| io::Error::other("missing stage handle"))?;
        let current = match fs::symlink_metadata(stage) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        if !current.is_dir()
            || DirectoryIdentity::from_metadata(&current)
                != DirectoryIdentity::from_metadata(&owned.metadata()?)
        {
            return Err(io::Error::other("stage ownership changed"));
        }
        match fs::remove_dir_all(stage) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

pub fn scaffold_extension(request: &ScaffoldRequest) -> Result<ScaffoldOutcome, ScaffoldError> {
    #[cfg(test)]
    if let Some(result) = TEST_SCAFFOLD_FS.with(|slot| {
        slot.borrow_mut()
            .as_deref_mut()
            .map(|fs| scaffold_extension_with_fs(request, fs))
    }) {
        return result;
    }

    let mut fs = RealScaffoldFs::default();
    scaffold_extension_with_fs(request, &mut fs)
}

#[cfg(test)]
fn with_test_scaffold_fs<R>(fs: Box<dyn ScaffoldFs>, operation: impl FnOnce() -> R) -> R {
    struct ResetTestScaffoldFs;

    impl Drop for ResetTestScaffoldFs {
        fn drop(&mut self) {
            TEST_SCAFFOLD_FS.with(|slot| {
                slot.borrow_mut().take();
            });
        }
    }

    TEST_SCAFFOLD_FS.with(|slot| {
        assert!(
            slot.borrow_mut().replace(fs).is_none(),
            "test scaffold filesystem override is already installed"
        );
    });
    let _reset = ResetTestScaffoldFs;
    operation()
}

fn scaffold_extension_with_fs(
    request: &ScaffoldRequest,
    fs: &mut dyn ScaffoldFs,
) -> Result<ScaffoldOutcome, ScaffoldError> {
    let package_identity = normalize_name(&request.name).ok_or(ScaffoldError::InvalidName)?;
    let initial_state = fs
        .inspect_destination(&request.destination)
        .map_err(|_| ScaffoldError::DestinationIo)?;
    match initial_state {
        DestinationState::ExistingFile => return Err(ScaffoldError::DestinationExists),
        DestinationState::NonEmptyDirectory => return Err(ScaffoldError::DestinationNotEmpty),
        DestinationState::Missing | DestinationState::EmptyDirectory(_) => {}
    }

    let stage = stage_path(&request.destination).ok_or(ScaffoldError::StageCreate)?;
    fs.create_stage(&stage)
        .map_err(|_| ScaffoldError::StageCreate)?;

    if let Err(error) = stage_and_publish(request, &package_identity, &stage, initial_state, fs) {
        return match fs.cleanup_stage(&stage) {
            Ok(()) => Err(error),
            Err(_) => Err(ScaffoldError::Cleanup),
        };
    }

    Ok(ScaffoldOutcome {
        destination: request.destination.clone(),
    })
}

fn stage_and_publish(
    request: &ScaffoldRequest,
    package_identity: &str,
    stage: &Path,
    initial_state: DestinationState,
    fs: &mut dyn ScaffoldFs,
) -> Result<(), ScaffoldError> {
    let source_directory = stage.join("src");
    let test_directory = stage.join("tests");
    fs.create_directory(&source_directory)
        .and_then(|()| fs.create_directory(&test_directory))
        .map_err(|_| ScaffoldError::TemplateWrite)?;

    for template in render_templates(package_identity) {
        let path = stage.join(template.path);
        fs.write_template(&path, template.content.as_bytes())
            .map_err(|_| ScaffoldError::TemplateWrite)?;
        fs.sync_file(&path).map_err(|_| ScaffoldError::FileSync)?;
    }

    for directory in [&source_directory, &test_directory, stage] {
        fs.sync_directory(directory)
            .map_err(|_| ScaffoldError::DirectorySync)?;
    }

    fs.before_publish(stage, &request.destination)
        .map_err(|_| ScaffoldError::Publish)?;
    fs.publish(stage, &request.destination, initial_state)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                ScaffoldError::DestinationExists
            } else {
                ScaffoldError::Publish
            }
        })
}

fn inspect_destination(destination: &Path) -> io::Result<DestinationState> {
    let metadata = match fs::symlink_metadata(destination) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(DestinationState::Missing);
        }
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Ok(DestinationState::ExistingFile);
    }
    if fs::read_dir(destination)?.next().transpose()?.is_some() {
        return Ok(DestinationState::NonEmptyDirectory);
    }
    Ok(DestinationState::EmptyDirectory(
        DirectoryIdentity::from_metadata(&metadata),
    ))
}

fn normalize_name(name: &str) -> Option<String> {
    let bytes = name.as_bytes();
    let first = *bytes.first()?;
    if !(first.is_ascii_alphabetic() || first == b'_')
        || !bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return None;
    }

    let normalized = name.to_ascii_lowercase().replace('-', "_");
    if normalized == "_" || is_reserved_name(&normalized) {
        None
    } else {
        Some(normalized)
    }
}

fn is_reserved_name(name: &str) -> bool {
    matches!(
        name,
        "as" | "async"
            | "await"
            | "break"
            | "const"
            | "continue"
            | "crate"
            | "dyn"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "fn"
            | "for"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "type"
            | "union"
            | "unsafe"
            | "use"
            | "where"
            | "while"
            | "abstract"
            | "become"
            | "box"
            | "do"
            | "final"
            | "gen"
            | "macro"
            | "override"
            | "priv"
            | "try"
            | "typeof"
            | "unsized"
            | "virtual"
            | "yield"
            | "build"
            | "deps"
            | "examples"
            | "incremental"
    )
}

fn stage_path(destination: &Path) -> Option<PathBuf> {
    static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(0);

    let parent = destination.parent()?;
    let leaf = destination.file_name()?.to_string_lossy();
    let unique = NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed);
    Some(parent.join(format!(
        ".{leaf}.tower-extension.{}.{unique}.tmp",
        std::process::id()
    )))
}

fn verify_empty_directory(destination: &Path, expected: DirectoryIdentity) -> io::Result<()> {
    match inspect_destination(destination)? {
        DestinationState::EmptyDirectory(actual) if actual == expected => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "destination changed before publication",
        )),
    }
}

fn publish_over_empty_directory(
    stage: &Path,
    destination: &Path,
    identity: DirectoryIdentity,
) -> io::Result<()> {
    publish_by_exchange(stage, destination, identity, || {
        exchange_directories(stage, destination)
    })
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn exchange_directories(_stage: &Path, _destination: &Path) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn exchange_directories(stage: &Path, destination: &Path) -> io::Result<()> {
    use rustix::fs::{CWD, RenameFlags};

    rustix::fs::renameat_with(CWD, stage, CWD, destination, RenameFlags::EXCHANGE)
        .map_err(io::Error::from)
}

fn publish_by_exchange(
    stage: &Path,
    destination: &Path,
    identity: DirectoryIdentity,
    mut exchange: impl FnMut() -> io::Result<()>,
) -> io::Result<()> {
    verify_empty_directory(destination, identity)?;
    exchange()?;
    if let Err(error) = verify_empty_directory(stage, identity).and_then(|()| fs::remove_dir(stage))
    {
        exchange()?;
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::fs;
    use std::io::{self, ErrorKind};
    use std::path::{Path, PathBuf};
    use std::rc::Rc;

    use tempfile::TempDir;

    use super::*;

    const CARGO_TOML: &str = r#"[package]
name = "my_tool"
version = "0.1.0"
edition = "2024"
rust-version = "{rust_version}"
publish = false

[[bin]]
name = "my_tool"
path = "src/main.rs"

[dependencies]
extension_sdk = { git = "https://github.com/awf-project/tower.git", rev = "987e24f24bd0d238a97acfbfc90f8a08c9133579", version = "=0.1.0" }
serde_json = "1"

[workspace]
"#;

    const EXTENSION_TOML: &str = r#"protocol_version = 1
name = "my_tool"
version = "0.1.0"
command = ["target/debug/my_tool"]
activation = "eager"

[[tools]]
name = "hello"
description = "Return a greeting from the starter extension."
schema_json = '{"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}'
"#;

    const LIB_RS: &str = r#"use extension_sdk::{HostContext, Plugin, PluginError, ProtocolError, Value};
use serde_json::json;

#[derive(Default)]
pub struct StarterPlugin;

impl Plugin for StarterPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["hello"]
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if name != "hello" || params.get("name").and_then(Value::as_str) != Some("Tower") {
            return Err(PluginError::Protocol {
                error: ProtocolError {
                    code: -32_602,
                    message: "Invalid params".to_owned(),
                    data: None,
                },
            });
        }

        Ok(json!({"message":"Hello, Tower!"}))
    }
}
"#;

    const MAIN_RS: &str = r#"use my_tool::StarterPlugin;

fn main() {
    if extension_sdk::run(StarterPlugin::default()).is_err() {
        eprintln!("extension failed");
        std::process::exit(1);
    }
}
"#;

    const STARTER_TOOL_RS: &str = r#"use extension_sdk::InMemoryTestHost;
use my_tool::StarterPlugin;
use serde_json::json;

#[test]
fn hello_returns_the_starter_greeting() {
    let mut host = InMemoryTestHost::new(StarterPlugin::default(), [], [])
        .expect("starter manifest is valid");
    let result = host
        .invoke_tool("hello", json!({"name":"Tower"}))
        .expect("hello tool succeeds");

    assert_eq!(result, json!({"message":"Hello, Tower!"}));
}
"#;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Fault {
        None,
        DestinationIo,
        StageCreate,
        TemplateWrite,
        FileSync,
        DirectorySync,
        Publish,
        RaceFile,
        RaceEmptyDirectory,
        Cleanup,
    }

    struct TestScaffoldFs {
        fault: Fault,
        stage: Option<PathBuf>,
        writes: BTreeMap<PathBuf, Vec<u8>>,
        file_syncs: Vec<PathBuf>,
        directory_syncs: Vec<PathBuf>,
        publications: usize,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum RealPublishHook {
        RaceFile,
        RaceEmptyDirectory,
        PopulateEmptyDirectory,
        ReplaceEmptyDirectory,
        RaceDuringExchange { fail_rollback: bool },
    }

    struct HookedRealScaffoldFs {
        inner: RealScaffoldFs,
        hook: RealPublishHook,
    }

    impl ScaffoldFs for HookedRealScaffoldFs {
        fn inspect_destination(&mut self, destination: &Path) -> io::Result<DestinationState> {
            self.inner.inspect_destination(destination)
        }

        fn create_stage(&mut self, stage: &Path) -> io::Result<()> {
            self.inner.create_stage(stage)
        }

        fn create_directory(&mut self, directory: &Path) -> io::Result<()> {
            self.inner.create_directory(directory)
        }

        fn write_template(&mut self, path: &Path, content: &[u8]) -> io::Result<()> {
            self.inner.write_template(path, content)
        }

        fn sync_file(&mut self, path: &Path) -> io::Result<()> {
            self.inner.sync_file(path)
        }

        fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
            self.inner.sync_directory(directory)
        }

        fn before_publish(&mut self, _stage: &Path, destination: &Path) -> io::Result<()> {
            match self.hook {
                RealPublishHook::RaceDuringExchange { .. } => Ok(()),
                RealPublishHook::RaceFile => fs::write(destination, b"real racing bytes"),
                RealPublishHook::RaceEmptyDirectory => fs::create_dir(destination),
                RealPublishHook::PopulateEmptyDirectory => {
                    fs::write(destination.join("racing-entry"), b"populated")
                }
                RealPublishHook::ReplaceEmptyDirectory => {
                    fs::rename(destination, destination.with_extension("original"))?;
                    fs::create_dir(destination)
                }
            }
        }

        fn publish(
            &mut self,
            stage: &Path,
            destination: &Path,
            initial_state: DestinationState,
        ) -> io::Result<()> {
            if let RealPublishHook::RaceDuringExchange { fail_rollback } = self.hook {
                let DestinationState::EmptyDirectory(identity) = initial_state else {
                    panic!("expected an empty directory")
                };
                let mut exchanged = false;
                return publish_by_exchange(stage, destination, identity, || {
                    if !exchanged {
                        fs::write(destination.join("racing-entry"), b"keep")?;
                        exchanged = true;
                    } else if fail_rollback {
                        return Err(ErrorKind::PermissionDenied.into());
                    }
                    exchange_directories(stage, destination)
                });
            }
            self.inner.publish(stage, destination, initial_state)
        }

        fn cleanup_stage(&mut self, stage: &Path) -> io::Result<()> {
            self.inner.cleanup_stage(stage)
        }
    }

    impl TestScaffoldFs {
        fn new(fault: Fault) -> Self {
            Self {
                fault,
                stage: None,
                writes: BTreeMap::new(),
                file_syncs: Vec::new(),
                directory_syncs: Vec::new(),
                publications: 0,
            }
        }

        fn relative_to_stage(&self, path: &Path) -> PathBuf {
            path.strip_prefix(self.stage.as_ref().expect("stage created"))
                .expect("operation remains inside stage")
                .to_path_buf()
        }
    }

    impl ScaffoldFs for TestScaffoldFs {
        fn inspect_destination(&mut self, destination: &Path) -> io::Result<DestinationState> {
            if self.fault == Fault::DestinationIo {
                return Err(io::Error::new(ErrorKind::PermissionDenied, "injected"));
            }
            match fs::symlink_metadata(destination) {
                Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                    Ok(DestinationState::ExistingFile)
                }
                Ok(_) => {
                    let mut entries = fs::read_dir(destination)?;
                    if entries.next().transpose()?.is_some() {
                        Ok(DestinationState::NonEmptyDirectory)
                    } else {
                        Ok(DestinationState::EmptyDirectory(
                            DirectoryIdentity::from_metadata(&fs::symlink_metadata(destination)?),
                        ))
                    }
                }
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(DestinationState::Missing),
                Err(error) => Err(error),
            }
        }

        fn create_stage(&mut self, stage: &Path) -> io::Result<()> {
            self.stage = Some(stage.to_path_buf());
            if self.fault == Fault::StageCreate {
                return Err(io::Error::new(ErrorKind::PermissionDenied, "injected"));
            }
            fs::create_dir(stage)
        }

        fn create_directory(&mut self, directory: &Path) -> io::Result<()> {
            fs::create_dir(directory)
        }

        fn write_template(&mut self, path: &Path, content: &[u8]) -> io::Result<()> {
            if matches!(self.fault, Fault::TemplateWrite | Fault::Cleanup) {
                return Err(io::Error::new(ErrorKind::WriteZero, "injected"));
            }
            self.writes
                .insert(self.relative_to_stage(path), content.to_vec());
            fs::write(path, content)
        }

        fn sync_file(&mut self, path: &Path) -> io::Result<()> {
            if self.fault == Fault::FileSync {
                return Err(io::Error::other("injected"));
            }
            self.file_syncs.push(self.relative_to_stage(path));
            fs::File::open(path)?.sync_all()
        }

        fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
            let relative = self.relative_to_stage(directory);
            if self.fault == Fault::DirectorySync && relative.as_os_str().is_empty() {
                return Err(io::Error::other("injected"));
            }
            self.directory_syncs.push(relative);
            fs::File::open(directory)?.sync_all()
        }

        fn before_publish(&mut self, _stage: &Path, destination: &Path) -> io::Result<()> {
            match self.fault {
                Fault::RaceFile => fs::write(destination, b"racing bytes"),
                Fault::RaceEmptyDirectory => fs::create_dir(destination),
                _ => Ok(()),
            }
        }

        fn publish(
            &mut self,
            stage: &Path,
            destination: &Path,
            _initial_state: DestinationState,
        ) -> io::Result<()> {
            self.publications += 1;
            if self.fault == Fault::Publish {
                return Err(io::Error::other("injected"));
            }
            if destination.exists() {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    "destination raced",
                ));
            }
            fs::rename(stage, destination)
        }

        fn cleanup_stage(&mut self, stage: &Path) -> io::Result<()> {
            if self.fault == Fault::Cleanup {
                return Err(io::Error::new(ErrorKind::PermissionDenied, "injected"));
            }
            match fs::remove_dir_all(stage) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error),
            }
        }
    }

    impl<T: ScaffoldFs> ScaffoldFs for Rc<RefCell<T>> {
        fn inspect_destination(&mut self, destination: &Path) -> io::Result<DestinationState> {
            self.as_ref().borrow_mut().inspect_destination(destination)
        }

        fn create_stage(&mut self, stage: &Path) -> io::Result<()> {
            self.as_ref().borrow_mut().create_stage(stage)
        }

        fn create_directory(&mut self, directory: &Path) -> io::Result<()> {
            self.as_ref().borrow_mut().create_directory(directory)
        }

        fn write_template(&mut self, path: &Path, content: &[u8]) -> io::Result<()> {
            self.as_ref().borrow_mut().write_template(path, content)
        }

        fn sync_file(&mut self, path: &Path) -> io::Result<()> {
            self.as_ref().borrow_mut().sync_file(path)
        }

        fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
            self.as_ref().borrow_mut().sync_directory(directory)
        }

        fn before_publish(&mut self, stage: &Path, destination: &Path) -> io::Result<()> {
            self.as_ref()
                .borrow_mut()
                .before_publish(stage, destination)
        }

        fn publish(
            &mut self,
            stage: &Path,
            destination: &Path,
            initial_state: DestinationState,
        ) -> io::Result<()> {
            self.as_ref()
                .borrow_mut()
                .publish(stage, destination, initial_state)
        }

        fn cleanup_stage(&mut self, stage: &Path) -> io::Result<()> {
            self.as_ref().borrow_mut().cleanup_stage(stage)
        }
    }

    fn request(root: &TempDir, name: &str, leaf: &str) -> ScaffoldRequest {
        ScaffoldRequest {
            name: name.to_owned(),
            destination: root.path().join(leaf),
        }
    }

    fn assert_no_stage(fs: &TestScaffoldFs) {
        if let Some(stage) = &fs.stage {
            assert!(!stage.exists(), "owned stage must be removed: {stage:?}");
        }
    }

    fn assert_no_real_stage(root: &Path, destination_leaf: &str) {
        let prefix = format!(".{destination_leaf}.tower-extension.");
        assert!(
            fs::read_dir(root)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .all(|name| !name.to_string_lossy().starts_with(&prefix)),
            "owned real stage must be removed"
        );
    }

    fn error_of(result: Result<ScaffoldOutcome, ScaffoldError>) -> ScaffoldError {
        match result {
            Ok(_) => panic!("scaffolding unexpectedly succeeded"),
            Err(error) => error,
        }
    }

    #[test]
    fn exchange_preserves_concurrent_destination_content_even_when_rollback_fails() {
        for fail_rollback in [false, true] {
            let root = TempDir::new().unwrap();
            let request = request(&root, "starter", "destination");
            fs::create_dir(&request.destination).unwrap();
            let mut fs = HookedRealScaffoldFs {
                inner: RealScaffoldFs::default(),
                hook: RealPublishHook::RaceDuringExchange { fail_rollback },
            };
            let error = error_of(scaffold_extension_with_fs(&request, &mut fs));
            if fail_rollback {
                let displaced = fs::read_dir(root.path())
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .find(|path| path != &request.destination)
                    .expect("displaced destination must survive cleanup");
                assert_eq!(fs::read(displaced.join("racing-entry")).unwrap(), b"keep");
                assert!(request.destination.join("extension.toml").is_file());
                assert_eq!(error, ScaffoldError::Cleanup);
            } else {
                assert_eq!(
                    fs::read(request.destination.join("racing-entry")).unwrap(),
                    b"keep"
                );
                assert_no_real_stage(root.path(), "destination");
                assert_eq!(error, ScaffoldError::DestinationExists);
            }
        }
    }

    #[test]
    fn new_stages_and_publishes_a_complete_project() {
        let root = TempDir::new().expect("temp tree");
        let request = request(&root, "My-Tool", "starter");
        let mut fs = TestScaffoldFs::new(Fault::None);

        let outcome = scaffold_extension_with_fs(&request, &mut fs).expect("scaffold succeeds");

        assert_eq!(outcome.destination, request.destination);
        let expected = BTreeMap::from([
            (
                PathBuf::from("Cargo.toml"),
                CARGO_TOML
                    .replace("{rust_version}", env!("CARGO_PKG_RUST_VERSION"))
                    .into_bytes(),
            ),
            (
                PathBuf::from("extension.toml"),
                EXTENSION_TOML.as_bytes().to_vec(),
            ),
            (PathBuf::from("src/lib.rs"), LIB_RS.as_bytes().to_vec()),
            (PathBuf::from("src/main.rs"), MAIN_RS.as_bytes().to_vec()),
            (
                PathBuf::from("tests/starter_tool.rs"),
                STARTER_TOOL_RS.as_bytes().to_vec(),
            ),
        ]);
        assert_eq!(fs.writes, expected);
        let mut file_syncs = fs.file_syncs.clone();
        file_syncs.sort();
        assert_eq!(file_syncs, expected.keys().cloned().collect::<Vec<_>>());
        assert_eq!(fs.directory_syncs.last(), Some(&PathBuf::new()));
        let mut nested_syncs = fs.directory_syncs[..fs.directory_syncs.len() - 1].to_vec();
        nested_syncs.sort();
        assert_eq!(nested_syncs, [PathBuf::from("src"), PathBuf::from("tests")]);
        assert_eq!(fs.publications, 1);
        assert_eq!(
            fs.stage.as_ref().and_then(|stage| stage.parent()),
            request.destination.parent()
        );
        assert_eq!(
            walk_files(&request.destination),
            expected.keys().cloned().collect::<Vec<_>>()
        );
        for (path, bytes) in expected {
            assert_eq!(fs::read(request.destination.join(path)).unwrap(), bytes);
        }
        assert_no_stage(&fs);

        let missing = ScaffoldRequest {
            name: "My-Tool".to_owned(),
            destination: root.path().join("missing-destination"),
        };
        let published = scaffold_extension(&missing).expect("missing destination works");
        assert!(published.destination.join("extension.toml").is_file());

        let public_destination = root.path().join("empty-destination");
        fs::create_dir(&public_destination).unwrap();
        let public_request = ScaffoldRequest {
            name: "My-Tool".to_owned(),
            destination: public_destination.clone(),
        };
        let public_outcome = scaffold_extension(&public_request).expect("empty destination works");
        assert_eq!(public_outcome.destination, public_destination);
        assert_eq!(
            walk_files(&public_outcome.destination),
            [
                PathBuf::from("Cargo.toml"),
                PathBuf::from("extension.toml"),
                PathBuf::from("src/lib.rs"),
                PathBuf::from("src/main.rs"),
                PathBuf::from("tests/starter_tool.rs"),
            ]
        );
    }

    #[test]
    fn new_rejects_invalid_project_names() {
        let root = TempDir::new().expect("temp tree");
        let sentinel = root.path().join("sentinel");
        fs::write(&sentinel, b"unchanged").unwrap();

        for (index, name) in [
            "",
            "1tool",
            "my tool",
            "my/tool",
            "my.tool",
            "caf\u{e9}",
            "_",
            "gen",
            "union",
            "build",
        ]
        .into_iter()
        .enumerate()
        {
            let request = request(&root, name, &format!("destination-{index}"));
            let error = error_of(scaffold_extension(&request));

            assert_eq!(error, ScaffoldError::InvalidName, "name {name:?}");
            assert!(!request.destination.exists());
            assert_no_real_stage(root.path(), &format!("destination-{index}"));
            assert_eq!(fs::read(&sentinel).unwrap(), b"unchanged");
        }
        assert_eq!(walk_files(root.path()), [PathBuf::from("sentinel")]);
    }

    #[test]
    fn new_rejects_a_non_empty_destination_without_modifying_it() {
        let root = TempDir::new().expect("temp tree");
        let file_request = request(&root, "starter", "existing-file");
        fs::write(&file_request.destination, b"file bytes").unwrap();

        assert_eq!(
            error_of(scaffold_extension(&file_request)),
            ScaffoldError::DestinationExists
        );
        assert_eq!(fs::read(&file_request.destination).unwrap(), b"file bytes");
        assert_no_real_stage(root.path(), "existing-file");

        let directory_request = request(&root, "starter", "existing-directory");
        fs::create_dir(&directory_request.destination).unwrap();
        fs::write(
            directory_request.destination.join("owned"),
            b"directory bytes",
        )
        .unwrap();

        assert_eq!(
            error_of(scaffold_extension(&directory_request)),
            ScaffoldError::DestinationNotEmpty
        );
        assert_eq!(
            fs::read(directory_request.destination.join("owned")).unwrap(),
            b"directory bytes"
        );
        assert_no_real_stage(root.path(), "existing-directory");

        let symlink_request = request(&root, "starter", "existing-symlink");
        std::os::unix::fs::symlink(&directory_request.destination, &symlink_request.destination)
            .unwrap();

        assert_eq!(
            error_of(scaffold_extension(&symlink_request)),
            ScaffoldError::DestinationExists
        );
        assert!(
            fs::symlink_metadata(&symlink_request.destination)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_no_real_stage(root.path(), "existing-symlink");
    }

    #[test]
    fn new_publication_failure_preserves_the_destination() {
        let cases = [
            (Fault::DestinationIo, ScaffoldError::DestinationIo),
            (Fault::StageCreate, ScaffoldError::StageCreate),
            (Fault::TemplateWrite, ScaffoldError::TemplateWrite),
            (Fault::FileSync, ScaffoldError::FileSync),
            (Fault::DirectorySync, ScaffoldError::DirectorySync),
            (Fault::Publish, ScaffoldError::Publish),
            (Fault::RaceFile, ScaffoldError::DestinationExists),
            (Fault::RaceEmptyDirectory, ScaffoldError::DestinationExists),
            (Fault::Cleanup, ScaffoldError::Cleanup),
        ];

        for (fault, expected_error) in cases {
            let root = TempDir::new().expect("temp tree");
            let request = request(&root, "starter", "destination");
            let fs = Rc::new(RefCell::new(TestScaffoldFs::new(fault)));

            let error = with_test_scaffold_fs(Box::new(Rc::clone(&fs)), || {
                error_of(scaffold_extension(&request))
            });
            let fs = fs.borrow();

            assert_eq!(error, expected_error, "fault {fault:?}");
            match fault {
                Fault::RaceFile => {
                    assert_eq!(fs::read(&request.destination).unwrap(), b"racing bytes")
                }
                Fault::RaceEmptyDirectory => {
                    assert!(request.destination.is_dir());
                    assert!(fs::read_dir(&request.destination).unwrap().next().is_none());
                }
                _ => assert!(!request.destination.exists(), "fault {fault:?}"),
            }
            if fault == Fault::Cleanup {
                assert!(fs.stage.as_ref().is_some_and(|stage| stage.exists()));
            } else {
                assert_no_stage(&fs);
            }
            let expected_publications = usize::from(matches!(
                fault,
                Fault::Publish | Fault::RaceFile | Fault::RaceEmptyDirectory
            ));
            assert_eq!(fs.publications, expected_publications, "fault {fault:?}");
        }

        for hook in [
            RealPublishHook::RaceFile,
            RealPublishHook::RaceEmptyDirectory,
        ] {
            let root = TempDir::new().expect("temp tree");
            let request = request(&root, "starter", "destination");
            let fs = HookedRealScaffoldFs {
                inner: RealScaffoldFs::default(),
                hook,
            };

            assert_eq!(
                with_test_scaffold_fs(Box::new(fs), || { error_of(scaffold_extension(&request)) }),
                ScaffoldError::DestinationExists,
                "real hook {hook:?}"
            );
            if hook == RealPublishHook::RaceFile {
                assert_eq!(
                    fs::read(&request.destination).unwrap(),
                    b"real racing bytes"
                );
            } else {
                assert_eq!(hook, RealPublishHook::RaceEmptyDirectory);
                assert!(request.destination.is_dir());
                assert!(fs::read_dir(&request.destination).unwrap().next().is_none());
            }
            assert_no_real_stage(root.path(), "destination");
        }

        for hook in [
            RealPublishHook::PopulateEmptyDirectory,
            RealPublishHook::ReplaceEmptyDirectory,
        ] {
            let root = TempDir::new().expect("temp tree");
            let request = request(&root, "starter", "destination");
            fs::create_dir(&request.destination).unwrap();
            let fs = HookedRealScaffoldFs {
                inner: RealScaffoldFs::default(),
                hook,
            };

            assert_eq!(
                with_test_scaffold_fs(Box::new(fs), || { error_of(scaffold_extension(&request)) }),
                ScaffoldError::DestinationExists,
                "real hook {hook:?}"
            );
            if hook == RealPublishHook::PopulateEmptyDirectory {
                assert_eq!(
                    fs::read(request.destination.join("racing-entry")).unwrap(),
                    b"populated"
                );
            } else {
                assert_eq!(hook, RealPublishHook::ReplaceEmptyDirectory);
                assert!(request.destination.is_dir());
                assert!(request.destination.with_extension("original").is_dir());
            }
            assert_no_real_stage(root.path(), "destination");
        }
    }

    fn walk_files(root: &Path) -> Vec<PathBuf> {
        fn visit(root: &Path, directory: &Path, files: &mut Vec<PathBuf>) {
            let mut entries = fs::read_dir(directory)
                .unwrap()
                .map(|entry| entry.unwrap())
                .collect::<Vec<_>>();
            entries.sort_by_key(|entry| entry.file_name());
            for entry in entries {
                if entry.file_type().unwrap().is_dir() {
                    visit(root, &entry.path(), files);
                } else {
                    files.push(entry.path().strip_prefix(root).unwrap().to_path_buf());
                }
            }
        }

        let mut files = Vec::new();
        visit(root, root, &mut files);
        files
    }
}
