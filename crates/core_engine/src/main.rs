//! `tower` binary — MCP stdio server (spec 10b, closes Milestone 3).
//!
//! # Startup sequence
//!
//! 1. Resolve workspace root: `--workspace-dir <path>` flag or `$TOWER_WORKSPACE`
//!    env var, falling back to the current working directory.
//! 2. Open the sled database from `<root>/.tower/db`.
//!    `SledStorageAdapter::open` reconstructs the [`ProjectWorkspace`] and
//!    [`InvertedIndex`] from persisted state (spec 04a/04b).
//! 3. Run the initial workspace scan if one has never completed
//!    (`StoragePort::is_scan_complete`).
//! 4. Wrap all state in an `Arc<RwLock<EngineState>>` for deadlock-free sharing
//!    with any future background watcher thread (spec 06 lock discipline).
//! 5. Discover and load sidecar extensions (spec 25/28): resolve the ordered
//!    extension dirs (`--extensions-dir` / `$TOWER_EXTENSIONS_DIR` override or
//!    XDG global then workspace-local, local wins on name collision), spawn each
//!    extension binary via `SidecarHostAdapter`, register survivors. A missing or
//!    empty scope yields no extensions; a single bad extension is skipped with a
//!    stderr warning and never aborts startup.
//! 6. Serve the native `tower_*` tools PLUS any extension tools (namespaced
//!    `tower_<ext>_<tool>`) over real `stdin` / `stdout` via an
//!    `ExtensionMergedRegistry`.
//!
//! # Wiring decision: `Arc<RwLock<EngineState>>`
//!
//! The spec requires that tool handlers and the filesystem watcher (spec 06)
//! share workspace/index/storage/fs without copying. `Arc` provides shared
//! ownership; `RwLock` allows concurrent readers (e.g. simultaneous
//! `tower_find_file` and `tower_search_text`) with exclusive mutation for writers
//! (create/delete/global_replace). Short critical sections only — no blocking
//! I/O is performed while holding the lock.
//!
//! # Error handling
//!
//! Startup failures print a human-readable message to stderr and exit with
//! code 1. The serve loop only returns on unrecoverable I/O (broken pipe);
//! malformed frames and tool errors are returned as JSON-RPC error responses
//! and the loop continues.

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use clap::Parser;
use core_engine::adapters::cli::{
    Cli, Command, resolve_extensions_dir_arg, resolve_workspace_root,
};
use core_engine::adapters::config;
use core_engine::adapters::extension::discovery::{
    Shadow, decide_shadowing, global_extensions_dir, resolve_extension_dirs,
};
use core_engine::adapters::fs::scan::{init_towerignore, warn_if_towerignore_absent};
use core_engine::adapters::instructions::catalog::{
    OfflineCatalogEligibility, build_offline_catalog, eligible_bundle_tools,
};
use core_engine::adapters::instructions::fs::{
    InstructionSyncError, SyncResult, synchronize_instruction_file,
};
use core_engine::adapters::instructions::{SyncAction, select_instruction_target};
use core_engine::adapters::mcp::native_tools::NativeToolRegistry;
use extension_protocol::ExtensionManifest;
use extension_protocol::manifest::Activation;

fn main() {
    let cli = Cli::parse();
    let result = match cli.command.unwrap_or(Command::Mcp) {
        Command::Init { sync_instructions } => run_init(&cli.global_opts, sync_instructions),
        Command::Mcp => core_engine::adapters::daemon::client::run_mcp_client(&cli.global_opts),
        Command::Daemon { detach } => {
            let workspace_root = resolve_workspace_root(&cli.global_opts);
            let cfg_result = config::load(&workspace_root).map_err(|e| e.to_string());
            match cfg_result {
                Err(e) => Err(e),
                Ok(cfg) => {
                    warn_if_towerignore_absent(&workspace_root);
                    core_engine::adapters::daemon::server::run_daemon(&cli.global_opts, cfg, detach)
                }
            }
        }
        Command::Status => {
            use core_engine::adapters::daemon::wire::{ControlRequest, ControlResponse};
            match core_engine::adapters::daemon::client::send_control(
                &cli.global_opts,
                ControlRequest::Status,
            ) {
                Ok(ControlResponse::Status(s)) => {
                    println!(
                        "tower daemon: up {}s, {} client(s), {} file(s) indexed, {} extension tool(s)",
                        s.uptime_secs,
                        s.mcp_clients,
                        s.indexed_files,
                        s.extensions.len()
                    );
                    Ok(())
                }
                Ok(_) => Err("unexpected control response".to_string()),
                Err(e) => Err(e),
            }
        }
        Command::Shutdown => {
            use core_engine::adapters::daemon::wire::ControlRequest;
            match core_engine::adapters::daemon::client::send_control(
                &cli.global_opts,
                ControlRequest::Shutdown,
            ) {
                Ok(_) => {
                    println!("tower daemon: shutdown requested");
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
    };
    if let Err(e) = result {
        eprintln!("tower: {e}");
        std::process::exit(1);
    }
}

enum InitMode {
    ScaffoldAndSync,
    SyncInstructionsOnly,
}

struct InitOutcome {
    created_paths: Vec<PathBuf>,
    sync: SyncResult,
}

enum InitOperationError {
    AlreadyExists { path: PathBuf },
    Failed { path: PathBuf, cause: String },
}

enum InitError {
    IgnoreRefused { path: PathBuf },
    IgnoreWrite { path: PathBuf, cause: String },
    ConfigWrite { path: PathBuf, cause: String },
    InstructionSync(InstructionSyncError),
}

impl std::fmt::Display for InitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IgnoreRefused { path } => {
                write!(formatter, "refusing to overwrite {}", path.display())
            }
            Self::IgnoreWrite { path, cause } | Self::ConfigWrite { path, cause } => {
                write!(formatter, "failed to write {}: {cause}", path.display())
            }
            Self::InstructionSync(error) => write!(
                formatter,
                "instruction synchronization failed: {error}; recover with `tower init --sync-instructions`",
            ),
        }
    }
}

trait InitOperations {
    fn create_ignore(&mut self, root: &Path) -> Result<PathBuf, InitOperationError>;

    fn create_config(&mut self, root: &Path) -> Result<PathBuf, InitOperationError>;

    fn sync_instructions(&mut self, root: &Path) -> Result<SyncResult, InstructionSyncError>;
}

fn run_init_with_operations(
    root: &Path,
    mode: InitMode,
    operations: &mut impl InitOperations,
) -> Result<InitOutcome, InitError> {
    let mut created_paths = Vec::new();

    if matches!(mode, InitMode::ScaffoldAndSync) {
        match operations.create_ignore(root) {
            Ok(path) => created_paths.push(path),
            Err(InitOperationError::AlreadyExists { path }) => {
                return Err(InitError::IgnoreRefused { path });
            }
            Err(InitOperationError::Failed { path, cause }) => {
                return Err(InitError::IgnoreWrite { path, cause });
            }
        }

        match operations.create_config(root) {
            Ok(path) => created_paths.push(path),
            Err(InitOperationError::AlreadyExists { .. }) => {}
            Err(InitOperationError::Failed { path, cause }) => {
                return Err(InitError::ConfigWrite { path, cause });
            }
        }
    }

    let sync = operations
        .sync_instructions(root)
        .map_err(InitError::InstructionSync)?;
    Ok(InitOutcome {
        created_paths,
        sync,
    })
}

struct ProductionInitOperations {
    extensions_dir_arg: Option<String>,
    completed_paths: Vec<PathBuf>,
}

impl InitOperations for ProductionInitOperations {
    fn create_ignore(&mut self, root: &Path) -> Result<PathBuf, InitOperationError> {
        let path = init_towerignore(root)
            .map_err(|error| init_operation_error(root.join(".towerignore"), error))?;
        self.completed_paths.push(path.clone());
        Ok(path)
    }

    fn create_config(&mut self, root: &Path) -> Result<PathBuf, InitOperationError> {
        let path = root.join(".tower/config.toml");
        match config::init_config(root) {
            Ok(path) => {
                self.completed_paths.push(path.clone());
                Ok(path)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.exists() => {
                println!("note: {error}");
                Err(InitOperationError::AlreadyExists { path })
            }
            Err(error) => Err(InitOperationError::Failed {
                path,
                cause: error.to_string(),
            }),
        }
    }

    fn sync_instructions(&mut self, root: &Path) -> Result<SyncResult, InstructionSyncError> {
        let agents_path = root.join("AGENTS.md");
        let agents_exists = instruction_entry_exists(&agents_path)?;
        let claude_exists = if agents_exists {
            false
        } else {
            instruction_entry_exists(&root.join("CLAUDE.md"))?
        };
        let target = select_instruction_target(root, agents_exists, claude_exists);
        let eligibility = instruction_catalog_eligibility(root, self.extensions_dir_arg.as_deref());
        let tools = build_offline_catalog(&NativeToolRegistry::descriptors(), &eligibility);
        synchronize_instruction_file(target, &tools)
    }
}

fn instruction_entry_exists(path: &Path) -> Result<bool, InstructionSyncError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(InstructionSyncError::Read {
            path: path.to_path_buf(),
            source,
        }),
    }
}

fn init_operation_error(path: PathBuf, error: std::io::Error) -> InitOperationError {
    if error.kind() == std::io::ErrorKind::AlreadyExists {
        InitOperationError::AlreadyExists { path }
    } else {
        InitOperationError::Failed {
            path,
            cause: error.to_string(),
        }
    }
}

struct DiscoveredInstructionBundle {
    scope: usize,
    directory: PathBuf,
    manifest: ExtensionManifest,
    manifest_toml: String,
}

fn instruction_catalog_eligibility(
    root: &Path,
    extensions_dir_arg: Option<&str>,
) -> OfflineCatalogEligibility {
    let debug_fallback = adjacent_debug_extension_binary();
    instruction_catalog_eligibility_with_debug_fallback(
        root,
        extensions_dir_arg,
        debug_fallback.as_deref(),
    )
}

fn instruction_catalog_eligibility_with_debug_fallback(
    root: &Path,
    extensions_dir_arg: Option<&str>,
    debug_fallback: Option<&Path>,
) -> OfflineCatalogEligibility {
    let Ok(tower_config) = config::load(root) else {
        return empty_instruction_catalog_eligibility();
    };
    let extension_dirs = resolve_extension_dirs(
        extensions_dir_arg,
        env::var("TOWER_EXTENSIONS_DIR").ok().as_deref(),
        global_extensions_dir(),
        root,
    );
    build_instruction_catalog_eligibility(&tower_config, &extension_dirs, debug_fallback)
}

fn build_instruction_catalog_eligibility(
    tower_config: &config::TowerConfig,
    extension_dirs: &[PathBuf],
    debug_fallback: Option<&Path>,
) -> OfflineCatalogEligibility {
    let mut eligibility = OfflineCatalogEligibility {
        disabled_extensions: tower_config.extensions.disabled.iter().cloned().collect(),
        available_bundles: HashSet::new(),
        statically_available_tools: HashSet::new(),
    };
    let debug_enabled = !tower_config.debug.is_empty();
    let rr_enabled = tower_config
        .debug
        .record
        .as_ref()
        .is_some_and(|record| record.backend == "rr");

    let mut discovered = Vec::new();
    for (scope, directory) in extension_dirs.iter().enumerate() {
        discovered.extend(
            read_instruction_bundle_manifests(directory)
                .into_iter()
                .map(
                    |(directory, manifest, manifest_toml)| DiscoveredInstructionBundle {
                        scope,
                        directory,
                        manifest,
                        manifest_toml,
                    },
                ),
        );
    }

    let debug_declared = discovered
        .iter()
        .any(|bundle| bundle.manifest.name == "debug");
    let mut declarations_per_scope = HashMap::<(usize, String), usize>::new();
    for bundle in &discovered {
        *declarations_per_scope
            .entry((bundle.scope, bundle.manifest.name.clone()))
            .or_default() += 1;
    }
    let shadow_input = discovered
        .iter()
        .map(|bundle| (bundle.scope, bundle.manifest.name.clone()))
        .collect::<Vec<_>>();

    for (bundle, shadow) in discovered.into_iter().zip(decide_shadowing(&shadow_input)) {
        let name = bundle.manifest.name.as_str();
        let ambiguous = declarations_per_scope
            .get(&(bundle.scope, bundle.manifest.name.clone()))
            .is_some_and(|count| *count > 1);
        if shadow != Shadow::Keep
            || ambiguous
            || eligibility.disabled_extensions.contains(name)
            || (name == "debug" && !debug_enabled)
        {
            continue;
        }

        add_eligible_instruction_bundle(
            &mut eligibility,
            name,
            Some(&bundle.manifest_toml),
            &bundle.directory.join(format!("{name}_extension")),
            debug_enabled,
            rr_enabled,
        );
    }

    if debug_enabled
        && !debug_declared
        && !eligibility.disabled_extensions.contains("debug")
        && let Some(binary) = debug_fallback
    {
        add_eligible_instruction_bundle(&mut eligibility, "debug", None, binary, true, rr_enabled);
    }

    eligibility
}

fn empty_instruction_catalog_eligibility() -> OfflineCatalogEligibility {
    OfflineCatalogEligibility {
        disabled_extensions: HashSet::new(),
        available_bundles: HashSet::new(),
        statically_available_tools: HashSet::new(),
    }
}

fn read_instruction_bundle_manifests(
    directory: &Path,
) -> Vec<(PathBuf, ExtensionManifest, String)> {
    let Ok(entries) = fs::read_dir(directory) else {
        return Vec::new();
    };
    let mut bundle_directories = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect::<Vec<_>>();
    bundle_directories.sort();

    bundle_directories
        .into_iter()
        .filter_map(|bundle_directory| {
            let manifest_toml = fs::read_to_string(bundle_directory.join("extension.toml")).ok()?;
            let manifest = toml::from_str::<ExtensionManifest>(&manifest_toml).ok()?;
            if manifest.validate().is_err()
                || (manifest.activation == Activation::Lazy
                    && !manifest.events.subscribe.is_empty())
            {
                return None;
            }
            Some((bundle_directory, manifest, manifest_toml))
        })
        .collect()
}

fn add_eligible_instruction_bundle(
    eligibility: &mut OfflineCatalogEligibility,
    name: &str,
    installed_toml: Option<&str>,
    executable: &Path,
    debug_enabled: bool,
    rr_enabled: bool,
) {
    if !is_regular_executable(executable) {
        return;
    }
    let Some(tools) = eligible_bundle_tools(name, installed_toml, debug_enabled, rr_enabled) else {
        return;
    };

    eligibility.available_bundles.insert(name.to_owned());
    eligibility
        .statically_available_tools
        .extend(tools.into_iter().map(|tool| (name.to_owned(), tool)));
}

fn is_regular_executable(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| {
        metadata.file_type().is_file() && metadata.permissions().mode() & 0o111 != 0
    })
}

fn adjacent_debug_extension_binary() -> Option<PathBuf> {
    let executable = env::current_exe().ok()?;
    #[cfg(feature = "testing")]
    let executable = env::var_os("CARGO_BIN_EXE_tower")
        .map(PathBuf::from)
        .unwrap_or(executable);
    let executable_directory = executable.parent()?;
    let binary_directory = if executable_directory
        .file_name()
        .is_some_and(|name| name == "deps")
    {
        executable_directory.parent()?
    } else {
        executable_directory
    };
    Some(binary_directory.join(format!("debug_extension{}", env::consts::EXE_SUFFIX)))
}

/// Handle `tower init`: scaffold a default `.towerignore` and `.tower/config.toml`
/// at the workspace root.
///
/// tower's file walker is authoritative and independent of git: it consults only
/// `.towerignore` (never `.gitignore`). `tower init` writes a sensible default.
/// It refuses to overwrite an existing `.towerignore` (returns an error; the
/// caller exits non-zero) so user edits are never clobbered. The `config.toml`
/// seed (default formatter tools) is best-effort: a pre-existing config is left
/// untouched rather than failing the command.
fn run_init(
    opts: &core_engine::adapters::cli::GlobalOpts,
    sync_instructions: bool,
) -> Result<(), String> {
    let root = resolve_workspace_root(opts);
    let mode = if sync_instructions {
        InitMode::SyncInstructionsOnly
    } else {
        InitMode::ScaffoldAndSync
    };
    let mut operations = ProductionInitOperations {
        extensions_dir_arg: resolve_extensions_dir_arg(opts),
        completed_paths: Vec::new(),
    };
    match run_init_with_operations(&root, mode, &mut operations) {
        Ok(outcome) => {
            for path in outcome.created_paths {
                println!("created {}", path.display());
            }
            println!("{}", format_sync_result(&outcome.sync));
            Ok(())
        }
        Err(error) => {
            for path in operations.completed_paths {
                println!("created {}", path.display());
            }
            Err(error.to_string())
        }
    }
}

fn format_sync_result(result: &SyncResult) -> String {
    let action = match result.action {
        SyncAction::Created => "created",
        SyncAction::Updated => "updated",
        SyncAction::Unchanged => "unchanged",
    };
    format!("{}: {action}", result.path.display())
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::os::unix::fs::{PermissionsExt, symlink};

    use core_engine::adapters::instructions::SyncAction;
    use core_engine::adapters::instructions::fs::{
        InstructionSyncError, SyncResult, UnsafeTargetKind,
    };

    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Operation {
        CreateIgnore,
        CreateConfig,
        SyncInstructions,
    }

    struct FakeInitOperations {
        expected_root: PathBuf,
        trace: Vec<Operation>,
        ignore: Option<Result<PathBuf, InitOperationError>>,
        config: Option<Result<PathBuf, InitOperationError>>,
        sync: Option<Result<SyncResult, InstructionSyncError>>,
    }

    impl FakeInitOperations {
        fn successful(root: &Path, action: SyncAction) -> Self {
            Self {
                expected_root: root.to_path_buf(),
                trace: Vec::new(),
                ignore: Some(Ok(root.join(".towerignore"))),
                config: Some(Ok(root.join(".tower/config.toml"))),
                sync: Some(Ok(SyncResult {
                    path: root.join("AGENTS.md"),
                    action,
                })),
            }
        }

        fn assert_root(&self, root: &Path) {
            assert_eq!(root, self.expected_root);
        }
    }

    fn write_config(root: &Path, contents: &str) {
        let tower_dir = root.join(".tower");
        fs::create_dir_all(&tower_dir).expect("create config directory");
        fs::write(tower_dir.join("config.toml"), contents).expect("write test config");
    }

    fn embedded_manifest(name: &str) -> String {
        fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../extensions")
                .join(name)
                .join("extension.toml"),
        )
        .expect("read embedded extension manifest fixture")
    }

    fn write_bundle(
        scope: &Path,
        directory_name: &str,
        manifest: &str,
        executable_name: Option<&str>,
    ) -> PathBuf {
        let directory = scope.join(directory_name);
        fs::create_dir_all(&directory).expect("create extension bundle");
        fs::write(directory.join("extension.toml"), manifest).expect("write extension manifest");
        if let Some(executable_name) = executable_name {
            let executable = directory.join(executable_name);
            fs::write(&executable, b"test executable").expect("write extension executable");
            fs::set_permissions(&executable, fs::Permissions::from_mode(0o755))
                .expect("mark extension executable");
        }
        directory
    }

    fn executable(path: &Path) {
        fs::write(path, b"test executable").expect("write fallback executable");
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))
            .expect("mark fallback executable");
    }

    fn tool_is_available(
        eligibility: &OfflineCatalogEligibility,
        bundle: &str,
        tool: &str,
    ) -> bool {
        eligibility
            .statically_available_tools
            .contains(&(bundle.to_owned(), tool.to_owned()))
    }

    impl InitOperations for FakeInitOperations {
        fn create_ignore(&mut self, root: &Path) -> Result<PathBuf, InitOperationError> {
            self.assert_root(root);
            self.trace.push(Operation::CreateIgnore);
            self.ignore.take().expect("one ignore operation")
        }

        fn create_config(&mut self, root: &Path) -> Result<PathBuf, InitOperationError> {
            self.assert_root(root);
            self.trace.push(Operation::CreateConfig);
            self.config.take().expect("one config operation")
        }

        fn sync_instructions(&mut self, root: &Path) -> Result<SyncResult, InstructionSyncError> {
            self.assert_root(root);
            self.trace.push(Operation::SyncInstructions);
            self.sync.take().expect("one synchronization operation")
        }
    }

    fn init_succeeds(result: Result<InitOutcome, InitError>) -> InitOutcome {
        match result {
            Ok(outcome) => outcome,
            Err(_) => panic!("expected init to succeed"),
        }
    }

    fn init_fails(result: Result<InitOutcome, InitError>) -> InitError {
        match result {
            Ok(_) => panic!("expected init to fail"),
            Err(error) => error,
        }
    }

    #[test]
    fn init_orchestration_sequences_operations_and_reports_each_action() {
        let root = Path::new("/workspace");

        for action in [
            SyncAction::Created,
            SyncAction::Updated,
            SyncAction::Unchanged,
        ] {
            let action_label = match action {
                SyncAction::Created => "created",
                SyncAction::Updated => "updated",
                SyncAction::Unchanged => "unchanged",
            };
            let mut scaffold = FakeInitOperations::successful(root, action);
            let outcome = init_succeeds(run_init_with_operations(
                root,
                InitMode::ScaffoldAndSync,
                &mut scaffold,
            ));
            assert_eq!(
                scaffold.trace,
                [
                    Operation::CreateIgnore,
                    Operation::CreateConfig,
                    Operation::SyncInstructions,
                ]
            );
            assert_eq!(
                outcome.created_paths,
                [root.join(".towerignore"), root.join(".tower/config.toml")]
            );
            assert_eq!(
                outcome.sync,
                SyncResult {
                    path: root.join("AGENTS.md"),
                    action,
                }
            );
            assert_eq!(
                format_sync_result(&outcome.sync),
                format!("{}: {action_label}", root.join("AGENTS.md").display())
            );

            let mut sync_only = FakeInitOperations::successful(root, action);
            let outcome = init_succeeds(run_init_with_operations(
                root,
                InitMode::SyncInstructionsOnly,
                &mut sync_only,
            ));
            assert_eq!(sync_only.trace, [Operation::SyncInstructions]);
            assert!(outcome.created_paths.is_empty());
            assert_eq!(
                outcome.sync,
                SyncResult {
                    path: root.join("AGENTS.md"),
                    action,
                }
            );
        }

        let mut existing_config = FakeInitOperations::successful(root, SyncAction::Updated);
        existing_config.config = Some(Err(InitOperationError::AlreadyExists {
            path: root.join(".tower/config.toml"),
        }));
        let outcome = init_succeeds(run_init_with_operations(
            root,
            InitMode::ScaffoldAndSync,
            &mut existing_config,
        ));
        assert_eq!(
            existing_config.trace,
            [
                Operation::CreateIgnore,
                Operation::CreateConfig,
                Operation::SyncInstructions,
            ]
        );
        assert_eq!(outcome.created_paths, [root.join(".towerignore")]);
        assert_eq!(outcome.sync.action, SyncAction::Updated);
    }

    #[test]
    fn init_orchestration_preserves_completed_steps_and_reports_recovery() {
        let root = Path::new("/workspace");
        let ignore_path = root.join(".towerignore");
        let config_path = root.join(".tower/config.toml");
        let selected_path = root.join("AGENTS.md");

        let mut refused = FakeInitOperations::successful(root, SyncAction::Created);
        refused.ignore = Some(Err(InitOperationError::AlreadyExists {
            path: ignore_path.clone(),
        }));
        let error = init_fails(run_init_with_operations(
            root,
            InitMode::ScaffoldAndSync,
            &mut refused,
        ));
        assert!(matches!(
            error,
            InitError::IgnoreRefused { path } if path == ignore_path
        ));
        assert_eq!(refused.trace, [Operation::CreateIgnore]);

        let mut ignore_failure = FakeInitOperations::successful(root, SyncAction::Created);
        ignore_failure.ignore = Some(Err(InitOperationError::Failed {
            path: ignore_path.clone(),
            cause: "permission denied".to_owned(),
        }));
        let error = init_fails(run_init_with_operations(
            root,
            InitMode::ScaffoldAndSync,
            &mut ignore_failure,
        ));
        assert!(matches!(
            error,
            InitError::IgnoreWrite { path, cause }
                if path == ignore_path && cause == "permission denied"
        ));
        assert_eq!(ignore_failure.trace, [Operation::CreateIgnore]);

        let mut config_failure = FakeInitOperations::successful(root, SyncAction::Created);
        config_failure.config = Some(Err(InitOperationError::Failed {
            path: config_path.clone(),
            cause: "disk full".to_owned(),
        }));
        let error = init_fails(run_init_with_operations(
            root,
            InitMode::ScaffoldAndSync,
            &mut config_failure,
        ));
        assert!(matches!(
            error,
            InitError::ConfigWrite { path, cause }
                if path == config_path && cause == "disk full"
        ));
        assert_eq!(
            config_failure.trace,
            [Operation::CreateIgnore, Operation::CreateConfig]
        );

        let mut sync_failure = FakeInitOperations::successful(root, SyncAction::Created);
        sync_failure.sync = Some(Err(InstructionSyncError::Write {
            path: selected_path.clone(),
            source: io::Error::other("private target contents and hook environment sentinel"),
        }));
        let error = init_fails(run_init_with_operations(
            root,
            InitMode::ScaffoldAndSync,
            &mut sync_failure,
        ));
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("instruction synchronization failed"));
        assert!(diagnostic.contains(selected_path.to_string_lossy().as_ref()));
        assert!(diagnostic.contains("write failed"));
        assert!(diagnostic.contains("`tower init --sync-instructions`"));
        assert!(!diagnostic.contains("private target contents"));
        assert!(!diagnostic.contains("hook environment sentinel"));
        let InitError::InstructionSync(source) = error else {
            panic!("expected typed instruction synchronization failure");
        };
        assert!(matches!(
            source,
            InstructionSyncError::Write { ref path, .. } if path == &selected_path
        ));
        let bounded_cause = source.to_string();
        assert!(bounded_cause.contains("write failed"));
        assert!(bounded_cause.contains(selected_path.to_string_lossy().as_ref()));
        assert!(!bounded_cause.contains("private target contents"));
        assert!(!bounded_cause.contains("hook environment sentinel"));
        assert_eq!(
            sync_failure.trace,
            [
                Operation::CreateIgnore,
                Operation::CreateConfig,
                Operation::SyncInstructions,
            ]
        );
    }

    #[test]
    fn production_instruction_sync_preserves_agents_precedence_for_dangling_symlink() {
        let root = tempfile::tempdir().expect("temporary instruction workspace");
        let agents_path = root.path().join("AGENTS.md");
        let claude_path = root.path().join("CLAUDE.md");
        symlink("missing-instruction-target", &agents_path)
            .expect("create dangling AGENTS.md symlink");
        fs::write(&claude_path, "claude instructions\n").expect("write CLAUDE.md sentinel");
        let mut operations = ProductionInitOperations {
            extensions_dir_arg: None,
            completed_paths: Vec::new(),
        };

        let result = operations.sync_instructions(root.path());

        assert!(matches!(
            result,
            Err(InstructionSyncError::UnsafeTarget { path, kind: UnsafeTargetKind::Symlink })
                if path == agents_path
        ));
        assert_eq!(
            fs::read_to_string(&claude_path).expect("read unchanged CLAUDE.md"),
            "claude instructions\n"
        );
    }

    #[test]
    fn production_instruction_catalog_applies_config_discovery_and_executable_gates() {
        let invalid_config_root = tempfile::tempdir().expect("temporary invalid-config workspace");
        write_config(invalid_config_root.path(), "invalid = [");
        let extension_scope = tempfile::tempdir().expect("temporary extension scope");
        write_bundle(
            extension_scope.path(),
            "lint",
            &embedded_manifest("lint"),
            Some("lint_extension"),
        );
        let eligibility = instruction_catalog_eligibility_with_debug_fallback(
            invalid_config_root.path(),
            extension_scope.path().to_str(),
            None,
        );
        assert!(eligibility.disabled_extensions.is_empty());
        assert!(eligibility.available_bundles.is_empty());
        assert!(eligibility.statically_available_tools.is_empty());

        let root = tempfile::tempdir().expect("temporary configured workspace");
        write_config(
            root.path(),
            "[extensions]\ndisabled = [\"lint\", \" AST \"]\n",
        );
        let disabled = instruction_catalog_eligibility_with_debug_fallback(
            root.path(),
            extension_scope.path().to_str(),
            None,
        );
        assert_eq!(
            disabled.disabled_extensions,
            HashSet::from(["lint".to_owned(), " AST ".to_owned()])
        );
        assert!(!disabled.available_bundles.contains("lint"));

        write_config(root.path(), "");
        let unavailable_scope = tempfile::tempdir().expect("temporary unavailable scope");
        write_bundle(
            unavailable_scope.path(),
            "lint",
            &embedded_manifest("lint"),
            None,
        );
        let unavailable = instruction_catalog_eligibility_with_debug_fallback(
            root.path(),
            unavailable_scope.path().to_str(),
            None,
        );
        assert!(!unavailable.available_bundles.contains("lint"));

        let invalid_scope = tempfile::tempdir().expect("temporary invalid bundle scope");
        write_bundle(
            invalid_scope.path(),
            "lint",
            &format!(
                "{}\n# installed manifest mismatch\n",
                embedded_manifest("lint")
            ),
            Some("lint_extension"),
        );
        write_bundle(
            invalid_scope.path(),
            "fmt",
            &embedded_manifest("fmt"),
            Some("fmt_extension"),
        );
        fs::remove_file(invalid_scope.path().join("fmt/fmt_extension"))
            .expect("remove regular executable");
        fs::create_dir(invalid_scope.path().join("fmt/fmt_extension"))
            .expect("replace executable with directory");
        let invalid = instruction_catalog_eligibility_with_debug_fallback(
            root.path(),
            invalid_scope.path().to_str(),
            None,
        );
        assert!(invalid.available_bundles.is_empty());

        let ambiguous_scope = tempfile::tempdir().expect("temporary ambiguous scope");
        write_bundle(
            ambiguous_scope.path(),
            "lint",
            &embedded_manifest("lint"),
            Some("lint_extension"),
        );
        write_bundle(
            ambiguous_scope.path(),
            "duplicate",
            &embedded_manifest("lint"),
            Some("lint_extension"),
        );
        let config = config::load(root.path()).expect("load empty test config");
        let ambiguous = build_instruction_catalog_eligibility(
            &config,
            &[ambiguous_scope.path().to_path_buf()],
            None,
        );
        assert!(!ambiguous.available_bundles.contains("lint"));

        let winner_scope = tempfile::tempdir().expect("temporary winner scope");
        write_bundle(
            winner_scope.path(),
            "lint",
            &format!(
                "{}\n# installed manifest mismatch\n",
                embedded_manifest("lint")
            ),
            Some("lint_extension"),
        );
        let shadowed_scope = tempfile::tempdir().expect("temporary shadowed scope");
        write_bundle(
            shadowed_scope.path(),
            "lint",
            &embedded_manifest("lint"),
            Some("lint_extension"),
        );
        let shadowed = build_instruction_catalog_eligibility(
            &config,
            &[
                shadowed_scope.path().to_path_buf(),
                winner_scope.path().to_path_buf(),
            ],
            None,
        );
        assert!(!shadowed.available_bundles.contains("lint"));

        let eligible = build_instruction_catalog_eligibility(
            &config,
            &[shadowed_scope.path().to_path_buf()],
            None,
        );
        assert!(eligible.available_bundles.contains("lint"));
        assert!(tool_is_available(&eligible, "lint", "check"));
        assert!(tool_is_available(&eligible, "lint", "fix"));

        let renamed_directory_scope =
            tempfile::tempdir().expect("temporary renamed-directory scope");
        write_bundle(
            renamed_directory_scope.path(),
            "custom-lint",
            &embedded_manifest("lint"),
            Some("lint_extension"),
        );
        let renamed_directory = build_instruction_catalog_eligibility(
            &config,
            &[renamed_directory_scope.path().to_path_buf()],
            None,
        );
        assert!(renamed_directory.available_bundles.contains("lint"));
        assert!(tool_is_available(&renamed_directory, "lint", "check"));
        assert!(tool_is_available(&renamed_directory, "lint", "fix"));
    }

    #[test]
    fn production_instruction_catalog_gates_debug_fallback_and_rr_declarations() {
        const RR_TOOLS: [&str; 9] = [
            "record",
            "replay",
            "reverse_continue",
            "step_back",
            "watchpoint",
            "traces",
            "delete_trace",
            "find_origin",
            "record_and_find_origin",
        ];

        let root = tempfile::tempdir().expect("temporary debug workspace");
        let fallback_dir = tempfile::tempdir().expect("temporary debug fallback directory");
        let fallback = fallback_dir.path().join("debug_extension");
        executable(&fallback);

        write_config(root.path(), "");
        let disabled = instruction_catalog_eligibility_with_debug_fallback(
            root.path(),
            Some(fallback_dir.path().to_str().expect("UTF-8 temporary path")),
            Some(&fallback),
        );
        assert!(!disabled.available_bundles.contains("debug"));

        write_config(
            root.path(),
            "[debug.rust]\nextensions = [\"rs\"]\ncommand = \"lldb-dap\"\nadapter_type = \"lldb\"\nidle_ttl_secs = 30\n",
        );
        let live_only = instruction_catalog_eligibility_with_debug_fallback(
            root.path(),
            Some(fallback_dir.path().to_str().expect("UTF-8 temporary path")),
            Some(&fallback),
        );
        assert!(live_only.available_bundles.contains("debug"));
        assert!(tool_is_available(&live_only, "debug", "launch"));
        for tool in RR_TOOLS {
            assert!(!tool_is_available(&live_only, "debug", tool));
        }

        let declared_scope = tempfile::tempdir().expect("temporary declared debug scope");
        write_bundle(
            declared_scope.path(),
            "debug",
            &format!(
                "{}\n# installed manifest mismatch\n",
                embedded_manifest("debug")
            ),
            Some("debug_extension"),
        );
        let declared_but_ineligible = build_instruction_catalog_eligibility(
            &config::load(root.path()).expect("load debug config"),
            &[declared_scope.path().to_path_buf()],
            Some(&fallback),
        );
        assert!(!declared_but_ineligible.available_bundles.contains("debug"));

        write_config(root.path(), "[debug.record]\nbackend = \"rr\"\n");
        let rr = instruction_catalog_eligibility_with_debug_fallback(
            root.path(),
            Some(fallback_dir.path().to_str().expect("UTF-8 temporary path")),
            Some(&fallback),
        );
        assert!(rr.available_bundles.contains("debug"));
        for tool in RR_TOOLS {
            assert!(tool_is_available(&rr, "debug", tool), "missing {tool}");
        }
    }
}
