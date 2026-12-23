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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use clap::Parser;
use core_engine::adapters::cli::extension::{
    CheckArgs, CheckError, CheckOutcome, ExtensionCommand, LinkArgs, LinkDisposition, LinkError,
    LinkOutcome, NewArgs, ScaffoldError, ScaffoldOutcome, check_extension, link_extension,
    new_request, scaffold_extension,
};
use core_engine::adapters::cli::{
    Cli, Command, resolve_extensions_dir_arg, resolve_workspace_root, validate_watch_extension_args,
};
use core_engine::adapters::config;
use core_engine::adapters::extension::ExternalPackageError;
use core_engine::adapters::extension::discovery::{
    Shadow, decide_shadowing, global_extensions_dir, resolve_extension_dirs,
};
use core_engine::adapters::extension_watch::{
    ExtensionWatchAdapter, ForegroundWatchStatusSink, SessionClock, StagedInstallationAdapter,
    SupervisedBuildAdapter, WatchInputAdapter, WorkspaceDaemonAdapter, run_watch_extension,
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
use core_engine::domain::CancellationSignal;
use extension_protocol::ExtensionManifest;
use extension_protocol::manifest::Activation;

fn main() {
    let cli = Cli::parse();
    let result = match cli.command.unwrap_or(Command::Mcp) {
        Command::Extension(args) => run_extension_command(
            args.command,
            &cli.global_opts,
            &ProductionExtensionOperations,
        )
        .map(|outcome| {
            if !outcome.stdout.is_empty() {
                print!("{}", outcome.stdout);
            }
            if !outcome.stderr.is_empty() {
                eprint!("{}", outcome.stderr);
            }
            if outcome.exit_code != 0 {
                std::process::exit(outcome.exit_code);
            }
        }),
        Command::Init { sync_instructions } => run_init(&cli.global_opts, sync_instructions),
        Command::Mcp => core_engine::adapters::daemon::client::run_mcp_client(&cli.global_opts),
        Command::Daemon { detach } => {
            let workspace_root = resolve_workspace_root(&cli.global_opts);
            let cfg_result = config::load(&workspace_root).map_err(|error| match error {
                config::ConfigError::Io { .. }
                | config::ConfigError::Parse { .. }
                | config::ConfigError::Merge { .. } => {
                    "invalid Tower configuration; inspect configuration files and retry".to_owned()
                }
                error => error.to_string(),
            });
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

#[derive(Default)]
struct WatchCancellation {
    cancelled: AtomicBool,
}

impl CancellationSignal for WatchCancellation {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

fn run_watch_extension_command(
    global_opts: &core_engine::adapters::cli::GlobalOpts,
    args: core_engine::adapters::cli::WatchExtensionArgs,
) -> Result<(), String> {
    let command = validate_watch_extension_args(global_opts, args)
        .map_err(|_| "invalid extension watch input; inspect paths and arguments".to_owned())?;
    let policy = config::load(&command.workspace_root)
        .map_err(|_| {
            "invalid Tower configuration; inspect configuration files and retry".to_owned()
        })?
        .extension_watch;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|_| "could not start the extension watch runtime".to_owned())?;
    let runtime_handle = runtime.handle().clone();
    let cancellation = Arc::new(WatchCancellation::default());
    let signal = Arc::clone(&cancellation);
    runtime.spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal.cancelled.store(true, Ordering::Release);
        }
    });
    let extensions_dir = global_opts.extensions_dir.clone();
    runtime
        .block_on(async move {
            tokio::task::spawn_blocking(move || {
                let clock = SessionClock::new();
                let watcher = WatchInputAdapter::new(&command);
                let builder = SupervisedBuildAdapter::new(&command);
                let installation = StagedInstallationAdapter::new(command.workspace_root.clone());
                let daemon = WorkspaceDaemonAdapter::new(
                    runtime_handle,
                    command.workspace_root.clone(),
                    extensions_dir,
                    clock.clone(),
                );
                let mut adapter =
                    ExtensionWatchAdapter::new(watcher, builder, installation, daemon, clock);
                let mut status = ForegroundWatchStatusSink::new(std::io::stderr());
                run_watch_extension(
                    &mut adapter,
                    command,
                    policy,
                    cancellation.as_ref(),
                    &mut status,
                )
                .map(|_| ())
                .map_err(|_| ())
            })
            .await
        })
        .map_err(|_| "extension watch worker terminated unexpectedly".to_owned())?
        .map_err(|_| "extension watch terminated with a component failure".to_owned())
}

trait ExtensionOperations {
    fn scaffold(&self, args: &NewArgs) -> Result<ScaffoldOutcome, ScaffoldError>;
    fn check(&self, args: &CheckArgs) -> Result<CheckOutcome, CheckError>;
    fn link(&self, args: &LinkArgs) -> Result<LinkOutcome, LinkError>;
}

struct ExtensionProcessOutcome {
    exit_code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

fn run_extension_command(
    command: ExtensionCommand,
    global_opts: &core_engine::adapters::cli::GlobalOpts,
    operations: &dyn ExtensionOperations,
) -> Result<ExtensionProcessOutcome, String> {
    Ok(match command {
        ExtensionCommand::New(args) => run_extension_new(&args, operations),
        ExtensionCommand::Check(args) => run_extension_check(&args, operations),
        ExtensionCommand::Link(args) => run_extension_link(&args, operations),
        ExtensionCommand::Watch(args) => {
            run_watch_extension_command(global_opts, args)?;
            ExtensionProcessOutcome {
                exit_code: 0,
                stdout: "",
                stderr: "",
            }
        }
    })
}

fn run_extension_new(
    args: &NewArgs,
    operations: &dyn ExtensionOperations,
) -> ExtensionProcessOutcome {
    match operations.scaffold(args) {
        Ok(_) => ExtensionProcessOutcome {
            exit_code: 0,
            stdout: "tower: extension project created\n\nRun these commands in the new project directory:\n  cargo build\n  tower extension check .\n",
            stderr: "",
        },
        Err(ScaffoldError::InvalidName) => ExtensionProcessOutcome {
            exit_code: 1,
            stdout: "",
            stderr: "tower: extension new failed [E_EXT_NEW_NAME]: use a non-empty Rust package name containing only ASCII letters, digits, '_' or '-'\n",
        },
        Err(ScaffoldError::DestinationExists | ScaffoldError::DestinationNotEmpty) => {
            ExtensionProcessOutcome {
                exit_code: 1,
                stdout: "",
                stderr: "tower: extension new failed [E_EXT_NEW_DESTINATION]: choose a new or empty destination\n",
            }
        }
        Err(
            ScaffoldError::DestinationIo
            | ScaffoldError::StageCreate
            | ScaffoldError::TemplateWrite
            | ScaffoldError::FileSync
            | ScaffoldError::DirectorySync
            | ScaffoldError::Publish
            | ScaffoldError::Cleanup,
        ) => ExtensionProcessOutcome {
            exit_code: 1,
            stdout: "",
            stderr: "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
        },
    }
}

fn run_extension_check(
    args: &CheckArgs,
    operations: &dyn ExtensionOperations,
) -> ExtensionProcessOutcome {
    match operations.check(args) {
        Ok(_) => ExtensionProcessOutcome {
            exit_code: 0,
            stdout: "tower: extension package is valid\n",
            stderr: "",
        },
        Err(CheckError::Package(error)) => ExtensionProcessOutcome {
            exit_code: 1,
            stdout: "",
            stderr: package_error_diagnostic(&error),
        },
    }
}

fn run_extension_link(
    args: &LinkArgs,
    operations: &dyn ExtensionOperations,
) -> ExtensionProcessOutcome {
    match operations.link(args) {
        Ok(LinkOutcome {
            disposition: LinkDisposition::Unchanged | LinkDisposition::Committed,
        }) => ExtensionProcessOutcome {
            exit_code: 0,
            stdout: "tower: extension linked; restart the workspace daemon to apply changes\n",
            stderr: "",
        },
        Ok(LinkOutcome {
            disposition: LinkDisposition::CommittedWithDurabilityWarning,
        }) => ExtensionProcessOutcome {
            exit_code: 0,
            stdout: "tower: extension linked; restart the workspace daemon to apply changes\n",
            stderr: "tower: warning — extension link committed but parent-directory durability could not be confirmed\n",
        },
        Err(LinkError::Package(error)) => ExtensionProcessOutcome {
            exit_code: 1,
            stdout: "",
            stderr: package_error_diagnostic(&error),
        },
        Err(LinkError::Workspace) => ExtensionProcessOutcome {
            exit_code: 1,
            stdout: "",
            stderr: "tower: extension link failed [E_EXT_LINK_WORKSPACE]: select a Tower workspace with a real .tower directory and valid workspace config\n",
        },
        Err(LinkError::IdentityConflict { .. } | LinkError::ToolConflict { .. }) => {
            ExtensionProcessOutcome {
                exit_code: 1,
                stdout: "",
                stderr: "tower: extension link failed [E_EXT_LINK_CONFLICT]: choose unique extension and tool names\n",
            }
        }
        Err(LinkError::Persist(_)) => ExtensionProcessOutcome {
            exit_code: 1,
            stdout: "",
            stderr: "tower: extension link failed [E_EXT_LINK_WRITE]: workspace configuration was not changed; fix permissions and retry\n",
        },
    }
}

struct ProductionExtensionOperations;

impl ExtensionOperations for ProductionExtensionOperations {
    fn scaffold(&self, args: &NewArgs) -> Result<ScaffoldOutcome, ScaffoldError> {
        scaffold_extension(&new_request(args.clone()))
    }

    fn check(&self, args: &CheckArgs) -> Result<CheckOutcome, CheckError> {
        check_extension(args)
    }

    fn link(&self, args: &LinkArgs) -> Result<LinkOutcome, LinkError> {
        link_extension(args)
    }
}

fn package_error_diagnostic(error: &ExternalPackageError) -> &'static str {
    match error {
        ExternalPackageError::PackageRoot => {
            "tower: extension package failed [E_EXT_PACKAGE_ROOT]: select a readable extension package directory\n"
        }
        ExternalPackageError::ManifestRead => {
            "tower: extension package failed [E_EXT_PACKAGE_MANIFEST_READ]: create a readable extension.toml at the package root\n"
        }
        ExternalPackageError::ManifestParse => {
            "tower: extension package failed [E_EXT_PACKAGE_MANIFEST]: fix extension.toml syntax and required fields\n"
        }
        ExternalPackageError::ProtocolVersionMissing
        | ExternalPackageError::ProtocolVersionWrongType
        | ExternalPackageError::ProtocolVersionUnsupported { .. } => {
            "tower: extension package failed [E_EXT_PACKAGE_PROTOCOL]: set integer protocol_version = 1\n"
        }
        ExternalPackageError::Declaration
        | ExternalPackageError::Version
        | ExternalPackageError::Identity
        | ExternalPackageError::Capability
        | ExternalPackageError::Grant => {
            "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n"
        }
        ExternalPackageError::CommandMissing
        | ExternalPackageError::ExecutableAbsolute
        | ExternalPackageError::ExecutableTraversal
        | ExternalPackageError::ExecutableEscapesPackage => {
            "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE_PATH]: set command[0] to a contained package-relative executable path\n"
        }
        ExternalPackageError::ExecutableMetadata => {
            "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: cannot access the executable specified by command[0] in extension.toml. For a project created with `tower extension new`, run `cargo build` in the project directory and retry.\n"
        }
        ExternalPackageError::ExecutableNotFile => {
            "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: command[0] in extension.toml must point to a regular file.\n"
        }
        ExternalPackageError::ExecutableNotExecutable => {
            "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: the file specified by command[0] in extension.toml lacks execute permission.\n"
        }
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
    AlreadyExists,
    Failed { path: PathBuf, cause: String },
}

enum InitError {
    IgnoreWrite { path: PathBuf, cause: String },
    ConfigWrite { path: PathBuf, cause: String },
    InstructionSync(InstructionSyncError),
}

impl std::fmt::Display for InitError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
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
            Err(InitOperationError::AlreadyExists) => {}
            Err(InitOperationError::Failed { path, cause }) => {
                return Err(InitError::IgnoreWrite { path, cause });
            }
        }

        match operations.create_config(root) {
            Ok(path) => created_paths.push(path),
            Err(InitOperationError::AlreadyExists) => {}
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
        let path = root.join(".towerignore");
        match init_towerignore(root) {
            Ok(path) => {
                self.completed_paths.push(path.clone());
                Ok(path)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && path.is_file() => {
                println!("note: {error}");
                Err(InitOperationError::AlreadyExists)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                Err(InitOperationError::Failed {
                    cause: format!("{} exists but is not a regular file", path.display()),
                    path,
                })
            }
            Err(error) => Err(InitOperationError::Failed {
                path,
                cause: error.to_string(),
            }),
        }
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
                Err(InitOperationError::AlreadyExists)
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
/// Neither an existing `.towerignore` nor an existing `config.toml` (default
/// formatter tools) is ever overwritten: each is left untouched with a note, and
/// the command still creates whichever file is missing and synchronizes the
/// agent instructions.
/// A `.towerignore` that exists but is not a regular file (a directory, for
/// instance) is never read as ignore rules, so it stops the command instead.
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
    use std::cell::RefCell;
    use std::collections::VecDeque;
    use std::io;
    use std::os::unix::fs::{PermissionsExt, symlink};

    use core_engine::adapters::config::links::RecordLinkError;
    use core_engine::adapters::extension::package::ExternalPackageError;
    use core_engine::adapters::instructions::SyncAction;
    use core_engine::adapters::instructions::fs::{
        InstructionSyncError, SyncResult, UnsafeTargetKind,
    };

    use super::*;

    #[derive(Debug, PartialEq, Eq)]
    enum ExtensionCall {
        Scaffold(NewArgs),
        Check(CheckArgs),
        Link(LinkArgs),
    }

    struct FakeExtensionOperations {
        calls: RefCell<Vec<ExtensionCall>>,
        scaffold_results: RefCell<VecDeque<Result<ScaffoldOutcome, ScaffoldError>>>,
        check_results: RefCell<VecDeque<Result<CheckOutcome, CheckError>>>,
        link_results: RefCell<VecDeque<Result<LinkOutcome, LinkError>>>,
    }

    impl FakeExtensionOperations {
        fn new(
            scaffold_results: Vec<Result<ScaffoldOutcome, ScaffoldError>>,
            check_results: Vec<Result<CheckOutcome, CheckError>>,
            link_results: Vec<Result<LinkOutcome, LinkError>>,
        ) -> Self {
            Self {
                calls: RefCell::new(Vec::new()),
                scaffold_results: RefCell::new(scaffold_results.into()),
                check_results: RefCell::new(check_results.into()),
                link_results: RefCell::new(link_results.into()),
            }
        }
    }

    impl ExtensionOperations for FakeExtensionOperations {
        fn scaffold(&self, args: &NewArgs) -> Result<ScaffoldOutcome, ScaffoldError> {
            self.calls
                .borrow_mut()
                .push(ExtensionCall::Scaffold(args.clone()));
            self.scaffold_results
                .borrow_mut()
                .pop_front()
                .expect("one scaffold result")
        }

        fn check(&self, args: &CheckArgs) -> Result<CheckOutcome, CheckError> {
            self.calls
                .borrow_mut()
                .push(ExtensionCall::Check(args.clone()));
            self.check_results
                .borrow_mut()
                .pop_front()
                .expect("one check result")
        }

        fn link(&self, args: &LinkArgs) -> Result<LinkOutcome, LinkError> {
            self.calls
                .borrow_mut()
                .push(ExtensionCall::Link(args.clone()));
            self.link_results
                .borrow_mut()
                .pop_front()
                .expect("one link result")
        }
    }

    fn assert_extension_outcome(
        outcome: ExtensionProcessOutcome,
        exit_code: i32,
        stdout: &'static str,
        stderr: &'static str,
    ) {
        assert_eq!(outcome.exit_code, exit_code);
        assert_eq!(outcome.stdout, stdout);
        assert_eq!(outcome.stderr, stderr);
    }

    fn run_test_extension_command(
        command: ExtensionCommand,
        operations: &FakeExtensionOperations,
    ) -> ExtensionProcessOutcome {
        let opts = core_engine::adapters::cli::GlobalOpts {
            workspace_dir: None,
            extensions_dir: None,
        };
        run_extension_command(command, &opts, operations).unwrap()
    }

    fn assert_extension_failure(
        command: ExtensionCommand,
        operations: &FakeExtensionOperations,
        expected_stderr: &'static str,
        sentinels: &[&str],
    ) {
        let outcome = run_test_extension_command(command, operations);
        assert_extension_outcome(outcome, 1, "", expected_stderr);
        for sentinel in sentinels {
            assert!(!expected_stderr.contains(sentinel));
        }
    }

    fn package_diagnostics() -> Vec<(ExternalPackageError, &'static str)> {
        use ExternalPackageError::*;

        vec![
            (
                PackageRoot,
                "tower: extension package failed [E_EXT_PACKAGE_ROOT]: select a readable extension package directory\n",
            ),
            (
                ManifestRead,
                "tower: extension package failed [E_EXT_PACKAGE_MANIFEST_READ]: create a readable extension.toml at the package root\n",
            ),
            (
                ManifestParse,
                "tower: extension package failed [E_EXT_PACKAGE_MANIFEST]: fix extension.toml syntax and required fields\n",
            ),
            (
                ProtocolVersionMissing,
                "tower: extension package failed [E_EXT_PACKAGE_PROTOCOL]: set integer protocol_version = 1\n",
            ),
            (
                ProtocolVersionWrongType,
                "tower: extension package failed [E_EXT_PACKAGE_PROTOCOL]: set integer protocol_version = 1\n",
            ),
            (
                ProtocolVersionUnsupported {
                    found: 142,
                    supported: 1,
                },
                "tower: extension package failed [E_EXT_PACKAGE_PROTOCOL]: set integer protocol_version = 1\n",
            ),
            (
                Declaration,
                "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n",
            ),
            (
                Version,
                "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n",
            ),
            (
                Identity,
                "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n",
            ),
            (
                Capability,
                "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n",
            ),
            (
                Grant,
                "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n",
            ),
            (
                CommandMissing,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE_PATH]: set command[0] to a contained package-relative executable path\n",
            ),
            (
                ExecutableAbsolute,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE_PATH]: set command[0] to a contained package-relative executable path\n",
            ),
            (
                ExecutableTraversal,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE_PATH]: set command[0] to a contained package-relative executable path\n",
            ),
            (
                ExecutableEscapesPackage,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE_PATH]: set command[0] to a contained package-relative executable path\n",
            ),
            (
                ExecutableMetadata,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: cannot access the executable specified by command[0] in extension.toml. For a project created with `tower extension new`, run `cargo build` in the project directory and retry.\n",
            ),
            (
                ExecutableNotFile,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: command[0] in extension.toml must point to a regular file.\n",
            ),
            (
                ExecutableNotExecutable,
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: the file specified by command[0] in extension.toml lacks execute permission.\n",
            ),
        ]
    }

    #[test]
    fn extension_command_dispatches_each_handler() {
        use core_engine::adapters::cli::extension::LinkDisposition;

        let new_args = NewArgs {
            name: "weather-sidecar".to_owned(),
            destination: PathBuf::from("external/weather-sidecar"),
        };
        let check_args = CheckArgs {
            package: PathBuf::from("packages/check-only"),
        };
        let unchanged_args = LinkArgs {
            package: PathBuf::from("packages/link-unchanged"),
            workspace: PathBuf::from("workspaces/unchanged"),
        };
        let committed_args = LinkArgs {
            package: PathBuf::from("packages/link-committed"),
            workspace: PathBuf::from("workspaces/committed"),
        };
        let warning_args = LinkArgs {
            package: PathBuf::from("packages/link-warning"),
            workspace: PathBuf::from("workspaces/warning"),
        };
        let operations = FakeExtensionOperations::new(
            vec![Ok(ScaffoldOutcome {
                destination: new_args.destination.clone(),
            })],
            vec![Ok(CheckOutcome {
                package_name: "check-only".to_owned(),
                package_version: "1.2.3".parse().expect("valid version"),
            })],
            vec![
                Ok(LinkOutcome {
                    disposition: LinkDisposition::Unchanged,
                }),
                Ok(LinkOutcome {
                    disposition: LinkDisposition::Committed,
                }),
                Ok(LinkOutcome {
                    disposition: LinkDisposition::CommittedWithDurabilityWarning,
                }),
            ],
        );

        assert_extension_outcome(
            run_test_extension_command(ExtensionCommand::New(new_args.clone()), &operations),
            0,
            "tower: extension project created\n\nRun these commands in the new project directory:\n  cargo build\n  tower extension check .\n",
            "",
        );
        assert_extension_outcome(
            run_test_extension_command(ExtensionCommand::Check(check_args.clone()), &operations),
            0,
            "tower: extension package is valid\n",
            "",
        );
        for args in [&unchanged_args, &committed_args] {
            assert_extension_outcome(
                run_test_extension_command(ExtensionCommand::Link(args.clone()), &operations),
                0,
                "tower: extension linked; restart the workspace daemon to apply changes\n",
                "",
            );
        }
        assert_extension_outcome(
            run_test_extension_command(ExtensionCommand::Link(warning_args.clone()), &operations),
            0,
            "tower: extension linked; restart the workspace daemon to apply changes\n",
            "tower: warning — extension link committed but parent-directory durability could not be confirmed\n",
        );
        assert_eq!(
            *operations.calls.borrow(),
            vec![
                ExtensionCall::Scaffold(new_args),
                ExtensionCall::Check(check_args),
                ExtensionCall::Link(unchanged_args),
                ExtensionCall::Link(committed_args),
                ExtensionCall::Link(warning_args),
            ]
        );
    }

    #[test]
    fn extension_command_maps_handler_failures_to_stable_redacted_diagnostics() {
        const PRIVATE_NAME: &str = "PRIVATE_EXTENSION_NAME_SENTINEL";
        const PRIVATE_DESTINATION: &str = "PRIVATE_EXTENSION_DESTINATION_SENTINEL";
        const PRIVATE_PACKAGE: &str = "PRIVATE_EXTENSION_PACKAGE_SENTINEL";
        const PRIVATE_WORKSPACE: &str = "PRIVATE_EXTENSION_WORKSPACE_SENTINEL";
        const PRIVATE_SOURCE: &str = "PRIVATE_EXTENSION_SOURCE_SENTINEL";

        let new_diagnostics = [
            (
                ScaffoldError::InvalidName,
                "tower: extension new failed [E_EXT_NEW_NAME]: use a non-empty Rust package name containing only ASCII letters, digits, '_' or '-'\n",
            ),
            (
                ScaffoldError::DestinationExists,
                "tower: extension new failed [E_EXT_NEW_DESTINATION]: choose a new or empty destination\n",
            ),
            (
                ScaffoldError::DestinationNotEmpty,
                "tower: extension new failed [E_EXT_NEW_DESTINATION]: choose a new or empty destination\n",
            ),
            (
                ScaffoldError::DestinationIo,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
            (
                ScaffoldError::StageCreate,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
            (
                ScaffoldError::TemplateWrite,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
            (
                ScaffoldError::FileSync,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
            (
                ScaffoldError::DirectorySync,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
            (
                ScaffoldError::Publish,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
            (
                ScaffoldError::Cleanup,
                "tower: extension new failed [E_EXT_NEW_WRITE]: could not publish the extension project\n",
            ),
        ];
        for (error, diagnostic) in new_diagnostics {
            let operations = FakeExtensionOperations::new(vec![Err(error)], vec![], vec![]);
            assert_extension_failure(
                ExtensionCommand::New(NewArgs {
                    name: PRIVATE_NAME.to_owned(),
                    destination: PathBuf::from(PRIVATE_DESTINATION),
                }),
                &operations,
                diagnostic,
                &[PRIVATE_NAME, PRIVATE_DESTINATION],
            );
        }

        for (error, diagnostic) in package_diagnostics() {
            let operations =
                FakeExtensionOperations::new(vec![], vec![Err(CheckError::Package(error))], vec![]);
            assert_extension_failure(
                ExtensionCommand::Check(CheckArgs {
                    package: PathBuf::from(PRIVATE_PACKAGE),
                }),
                &operations,
                diagnostic,
                &[PRIVATE_PACKAGE],
            );
        }
        for (error, diagnostic) in package_diagnostics() {
            let operations =
                FakeExtensionOperations::new(vec![], vec![], vec![Err(LinkError::Package(error))]);
            assert_extension_failure(
                ExtensionCommand::Link(LinkArgs {
                    package: PathBuf::from(PRIVATE_PACKAGE),
                    workspace: PathBuf::from(PRIVATE_WORKSPACE),
                }),
                &operations,
                diagnostic,
                &[PRIVATE_PACKAGE, PRIVATE_WORKSPACE],
            );
        }

        let link_failures = [
            (
                LinkError::Workspace,
                "tower: extension link failed [E_EXT_LINK_WORKSPACE]: select a Tower workspace with a real .tower directory and valid workspace config\n",
            ),
            (
                LinkError::IdentityConflict {
                    name: PRIVATE_NAME.to_owned(),
                },
                "tower: extension link failed [E_EXT_LINK_CONFLICT]: choose unique extension and tool names\n",
            ),
            (
                LinkError::ToolConflict {
                    name: PRIVATE_NAME.to_owned(),
                },
                "tower: extension link failed [E_EXT_LINK_CONFLICT]: choose unique extension and tool names\n",
            ),
            (
                LinkError::Persist(RecordLinkError::StageWrite {
                    source: io::Error::other(PRIVATE_SOURCE),
                    cleanup: None,
                }),
                "tower: extension link failed [E_EXT_LINK_WRITE]: workspace configuration was not changed; fix permissions and retry\n",
            ),
        ];
        for (error, diagnostic) in link_failures {
            let operations = FakeExtensionOperations::new(vec![], vec![], vec![Err(error)]);
            assert_extension_failure(
                ExtensionCommand::Link(LinkArgs {
                    package: PathBuf::from(PRIVATE_PACKAGE),
                    workspace: PathBuf::from(PRIVATE_WORKSPACE),
                }),
                &operations,
                diagnostic,
                &[
                    PRIVATE_NAME,
                    PRIVATE_PACKAGE,
                    PRIVATE_WORKSPACE,
                    PRIVATE_SOURCE,
                ],
            );
        }
    }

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
        existing_config.config = Some(Err(InitOperationError::AlreadyExists));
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

        let mut existing_ignore = FakeInitOperations::successful(root, SyncAction::Updated);
        existing_ignore.ignore = Some(Err(InitOperationError::AlreadyExists));
        let outcome = init_succeeds(run_init_with_operations(
            root,
            InitMode::ScaffoldAndSync,
            &mut existing_ignore,
        ));
        assert_eq!(
            existing_ignore.trace,
            [
                Operation::CreateIgnore,
                Operation::CreateConfig,
                Operation::SyncInstructions,
            ]
        );
        assert_eq!(outcome.created_paths, [root.join(".tower/config.toml")]);
        assert_eq!(outcome.sync.action, SyncAction::Updated);
    }

    #[test]
    fn init_orchestration_preserves_completed_steps_and_reports_recovery() {
        let root = Path::new("/workspace");
        let ignore_path = root.join(".towerignore");
        let config_path = root.join(".tower/config.toml");
        let selected_path = root.join("AGENTS.md");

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
