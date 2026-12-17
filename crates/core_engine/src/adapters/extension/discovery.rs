//! Extension discovery, manifest loading, and activation — spec 25.
//!
//! # Responsibility
//!
//! This module turns a filesystem search path into a live [`ExtensionRegistry`]
//! ready to route tool calls and deliver events. It:
//!
//! 1. **Discovers** extension directories across one or more scopes
//!    (global XDG → local `<ws>/.tower/extensions/`), with `--extensions-dir` /
//!    `$TOWER_EXTENSIONS_DIR` as an override that replaces the search path.
//!
//! 2. **Reads** each `extension.toml` manifest statically — without launching the
//!    process — and skips malformed manifests with a warning (UN2 / AC5).
//!
//! 3. **Validates** that no `lazy` extension subscribes to events (UN1 / AC3):
//!    events require an already-running process; the host does not buffer history.
//!
//! 4. **Shadows** global extensions with local ones of the same name (AC1).
//!
//! 5. **Disables** extensions listed in `[extensions] disabled` (U3 / AC4).
//!
//! 6. **Activates** extensions per their `activation` field:
//!    - `eager` → [`SidecarHostAdapter::spawn`] is called immediately so the
//!      extension is running before the first file event flows (EV1 / AC2).
//!    - `lazy` → an [`ExtensionSupervisor`] is created; the child is only spawned
//!      on the first `call_tool` invocation (EV1 / AC2).
//!
//! Graceful shutdown (EV2 / AC6) is handled by [`ExtensionRegistry::drop`], which
//! sends a `shutdown` request to every registered instance. The `SidecarHostAdapter`
//! (spec 23/25) now escalates: `shutdown` request → SIGTERM → SIGKILL.
//!
//! # Hexagonal boundary
//!
//! This module lives in `adapters/extension/`. It imports `std::fs`, `std::path`,
//! and the port / adapter types. It must never be imported by `domain/`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use extension_protocol::{
    Activation, Capability, ExtensionFault, ExtensionManifest, ManifestValidationError,
};
use serde_json::Value;

use super::host_deps::HostDeps;
use super::package::{
    ExternalPackageError, ManifestDeclarationError, load_external_package,
    validate_manifest_declaration,
};
use super::supervisor::ExtensionSupervisor;
use crate::adapters::mcp::tool_catalog::public_extension_tool_name;
use crate::domain::extension_host::{
    CancellationSignal, ExtensionApplicationError, ExtensionCallError, ExtensionInstance,
    ExtensionRegistry,
};
use crate::ports::AgentMemoryNamespace;

// ── Default directory constants ───────────────────────────────────────────────

/// Default extensions sub-directory relative to the workspace root.
pub const DEFAULT_EXTENSIONS_SUBDIR: &str = ".tower/extensions";

/// XDG data sub-path for the global extensions scope (appended to
/// `$XDG_DATA_HOME` or `~/.local/share`).
pub const XDG_EXTENSIONS_SUBDIR: &str = "tower/extensions";

pub type ExtensionInitConfigMap = BTreeMap<String, Value>;

/// Retains a discovered eager extension's public contract when its initialize
/// handshake fails. The readiness gate then returns the typed host-boundary
/// failure instead of degrading the declared capability into "tool not found".
struct FailedEagerExtension {
    manifest: ExtensionManifest,
    fault: ExtensionFault,
}

impl ExtensionInstance for FailedEagerExtension {
    fn manifest(&self) -> &ExtensionManifest {
        &self.manifest
    }

    fn call_tool(
        &mut self,
        _: &str,
        _: Value,
        _: &dyn CancellationSignal,
    ) -> Result<Value, ExtensionCallError> {
        Err(self.fault.clone().into())
    }

    fn deliver_event(&mut self, _: extension_protocol::Event) -> Result<(), ExtensionFault> {
        Err(self.fault.clone())
    }

    fn startup_fault(&self) -> Option<&ExtensionFault> {
        Some(&self.fault)
    }

    fn shutdown(&mut self) {}
}

#[derive(Clone, Copy)]
pub(crate) struct ExtensionRequestTimeouts {
    default: Option<Duration>,
    lint: Option<Duration>,
}

impl ExtensionRequestTimeouts {
    pub(crate) fn with_lint<D, L>(default: D, lint: L) -> Self
    where
        D: Into<Option<Duration>>,
        L: Into<Option<Duration>>,
    {
        Self {
            default: default.into(),
            lint: lint.into(),
        }
    }

    fn default_only<T: Into<Option<Duration>>>(default: T) -> Self {
        Self {
            default: default.into(),
            lint: None,
        }
    }

    pub(crate) fn for_extension(self, name: &str) -> Option<Duration> {
        if name == "lint" {
            self.lint.or(self.default)
        } else {
            self.default
        }
    }
}

/// Apply the host's debug capability gate to static and runtime declarations.
/// Installed extensions follow the same opt-in contract as the bundled sidecar.
pub(super) fn filter_debug_tools(manifest: &mut ExtensionManifest, rr_enabled: bool) {
    const RR_TOOLS: &[&str] = &[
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
    if manifest.name == "debug" && !rr_enabled {
        manifest
            .tools
            .retain(|tool| !RR_TOOLS.contains(&tool.name.as_str()));
    }
}

// ── Error / warning types ─────────────────────────────────────────────────────

/// Why a single extension manifest could not be loaded.
///
/// Load errors are non-fatal: the engine logs a warning and continues (UN2 / AC5).
#[derive(Debug)]
pub enum ManifestLoadError {
    /// `extension.toml` could not be read (I/O error).
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    /// `extension.toml` is not valid TOML or violates the manifest schema.
    Parse {
        path: PathBuf,
        source: toml::de::Error,
    },
    InvalidDeclaration {
        path: PathBuf,
        source: ManifestValidationError,
    },
    /// The manifest is valid but violates the activation rule:
    /// a `lazy` extension cannot subscribe to events (AC3 / UN1).
    LazyWithEvents {
        /// Extension name from the manifest.
        name: String,
        /// The event subscriptions that triggered the error.
        events: Vec<String>,
    },
}

impl std::fmt::Display for ManifestLoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io { path, source } => {
                write!(f, "cannot read {}: {source}", path.display())
            }
            Self::Parse { path, source } => {
                write!(f, "invalid manifest {}: {source}", path.display())
            }
            Self::InvalidDeclaration { path, source } => {
                write!(f, "invalid declaration {}: {source}", path.display())
            }
            Self::LazyWithEvents { name, events } => write!(
                f,
                "extension '{name}' declares activation=lazy but subscribes to events {:?}; \
                 events require eager activation (the host does not buffer/replay history)",
                events
            ),
        }
    }
}

impl std::error::Error for ManifestLoadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidDeclaration { source, .. } => Some(source),
            _ => None,
        }
    }
}

// ── Directory resolution ──────────────────────────────────────────────────────

/// Return the XDG global extensions directory, or `None` when no base directory
/// can be determined (e.g. a headless environment with no `HOME`).
///
/// Linux: `$XDG_DATA_HOME/tower/extensions`, else
/// `~/.local/share/tower/extensions`.
#[must_use]
pub fn global_extensions_dir() -> Option<std::path::PathBuf> {
    directories::ProjectDirs::from("", "", "tower").map(|dirs| dirs.data_dir().join("extensions"))
}

/// Resolve the ordered list of extension directories to scan — **global first,
/// local last** — so a project-local extension shadows a global one of the same
/// name.
///
/// Precedence (highest to lowest):
/// 1. `cli_arg` (`--extensions-dir`) non-empty → `[cli_arg]`. Explicit override
///    **replaces** the entire search path (single directory). Stop.
/// 2. `env_var` (`$TOWER_EXTENSIONS_DIR`) non-empty → `[env_var]`. Same replace
///    semantics. Stop.
/// 3. Multi-scope default `[global?, local]`:
///    - `global_dir` (`Some`) — XDG data dir appended with [`XDG_EXTENSIONS_SUBDIR`],
///      scanned **first** (lower precedence).
///    - local — `<workspace_root>/.tower/extensions/`, scanned **last** (wins on
///      a name collision).
///
/// Empty `cli_arg` / `env_var` strings are treated as absent (a blank environment
/// variable does not silently redirect discovery).
///
/// This function is **pure** (no filesystem or environment access) so the
/// resolution rules are unit-testable in isolation.
///
/// # Examples
///
/// ```rust
/// use std::path::{Path, PathBuf};
/// use core_engine::adapters::extension::discovery::resolve_extension_dirs;
///
/// // Explicit override takes priority.
/// let dirs = resolve_extension_dirs(Some("/custom"), None, None, Path::new("/ws"));
/// assert_eq!(dirs, vec![PathBuf::from("/custom")]);
///
/// // Default: global (XDG) then local.
/// let dirs = resolve_extension_dirs(
///     None,
///     None,
///     Some(PathBuf::from("/xdg/tower/extensions")),
///     Path::new("/ws"),
/// );
/// assert_eq!(dirs[0], PathBuf::from("/xdg/tower/extensions"));
/// assert_eq!(dirs[1], Path::new("/ws/.tower/extensions"));
/// ```
#[must_use]
pub fn resolve_extension_dirs(
    cli_arg: Option<&str>,
    env_var: Option<&str>,
    global_dir: Option<PathBuf>,
    workspace_root: &Path,
) -> Vec<PathBuf> {
    if let Some(path) = cli_arg.filter(|s| !s.is_empty()) {
        return vec![PathBuf::from(path)];
    }
    if let Some(path) = env_var.filter(|s| !s.is_empty()) {
        return vec![PathBuf::from(path)];
    }
    let local = workspace_root.join(DEFAULT_EXTENSIONS_SUBDIR);
    match global_dir {
        Some(global) => vec![global, local],
        None => vec![local],
    }
}

// ── Manifest reading ──────────────────────────────────────────────────────────

/// Read all `<dir>/extensions/<name>/extension.toml` manifests from a single
/// directory scope.
///
/// Each direct sub-directory of `dir` that contains an `extension.toml` is
/// treated as one extension. The executable is **not launched**; only the
/// manifest is parsed (U1).
///
/// Malformed manifests are collected into `errors` and skipped (UN2 / AC5); the
/// caller logs the errors as warnings and continues.
///
/// Extensions with `activation = lazy` that also declare event subscriptions
/// are rejected into `errors` (UN1 / AC3).
///
/// # Missing directory
///
/// If `dir` does not exist or cannot be read, the function returns an empty
/// `Vec` without adding any errors (graceful degradation — a missing scope is
/// not an error, matching the plugin loader pattern).
pub fn read_manifests_from_dir(
    dir: &Path,
    errors: &mut Vec<(PathBuf, ManifestLoadError)>,
) -> Vec<(PathBuf, ExtensionManifest)> {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => {
            eprintln!(
                "tower: warning — cannot read extensions dir {}: {e}",
                dir.display()
            );
            return Vec::new();
        }
    };

    let mut results = Vec::new();

    let mut subdirs: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    subdirs.sort();

    for ext_dir in subdirs {
        let manifest_path = ext_dir.join("extension.toml");

        let contents = match std::fs::read_to_string(&manifest_path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Sub-directory without extension.toml — not an extension, skip quietly.
                continue;
            }
            Err(source) => {
                errors.push((
                    ext_dir.clone(),
                    ManifestLoadError::Io {
                        path: manifest_path,
                        source,
                    },
                ));
                continue;
            }
        };

        let manifest: ExtensionManifest = match toml::from_str(&contents) {
            Ok(m) => m,
            Err(source) => {
                errors.push((
                    ext_dir.clone(),
                    ManifestLoadError::Parse {
                        path: manifest_path,
                        source,
                    },
                ));
                continue;
            }
        };

        match validate_manifest_declaration(&manifest) {
            Ok(()) => {}
            Err(ManifestDeclarationError::InvalidManifest(source)) => {
                errors.push((
                    ext_dir.clone(),
                    ManifestLoadError::InvalidDeclaration {
                        path: manifest_path,
                        source,
                    },
                ));
                continue;
            }
            Err(ManifestDeclarationError::LazyWithEvents) => {
                errors.push((
                    ext_dir.clone(),
                    ManifestLoadError::LazyWithEvents {
                        name: manifest.name.clone(),
                        events: manifest.events.subscribe.clone(),
                    },
                ));
                continue;
            }
        }

        results.push((ext_dir, manifest));
    }

    results
}

// ── Shadowing ─────────────────────────────────────────────────────────────────

/// Per-extension shadowing decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Shadow {
    /// Register this extension.
    Keep,
    /// Shadowed by a higher-precedence (later-scope) extension of the same name.
    Overridden,
    /// A same-name extension was already kept from the **same** scope.
    DuplicateInScope,
}

/// Decide which discovered extensions to register when scanning multiple scopes.
///
/// `entries` are `(scope_index, name)` in scan order (global scopes first, local
/// last). The **winner** for a name is the entry with the highest `scope_index`;
/// on a tie (same scope) the **first** occurrence wins. Returns a `Vec<Shadow>`
/// parallel to `entries`.
///
/// # Examples
///
/// ```rust
/// use core_engine::adapters::extension::discovery::{Shadow, decide_shadowing};
///
/// // Local (scope 1) shadows global (scope 0) with the same name.
/// let entries = vec![(0usize, "ast".to_owned()), (1, "ast".to_owned())];
/// let decisions = decide_shadowing(&entries);
/// assert_eq!(decisions, vec![Shadow::Overridden, Shadow::Keep]);
/// ```
#[must_use]
pub fn decide_shadowing(entries: &[(usize, String)]) -> Vec<Shadow> {
    use std::collections::HashMap;

    // name → input index of the current winner.
    let mut winner: HashMap<&str, usize> = HashMap::new();
    for (i, (scope_idx, name)) in entries.iter().enumerate() {
        match winner.get(name.as_str()) {
            None => {
                winner.insert(name, i);
            }
            Some(&w) if *scope_idx > entries[w].0 => {
                winner.insert(name, i);
            }
            Some(_) => {}
        }
    }

    entries
        .iter()
        .enumerate()
        .map(|(i, (scope_idx, name))| {
            let w = winner[name.as_str()];
            if i == w {
                Shadow::Keep
            } else if *scope_idx == entries[w].0 {
                Shadow::DuplicateInScope
            } else {
                Shadow::Overridden
            }
        })
        .collect()
}

// ── Full pipeline ─────────────────────────────────────────────────────────────

/// Discover all extensions across `dirs`, validate manifests, apply the disable
/// list, resolve shadowing, and register survivors into a fresh
/// [`ExtensionRegistry`].
///
/// # Activation policy (EV1 / AC2)
///
/// - `activation = eager` → the extension is spawned immediately via
///   [`super::sidecar::SidecarHostAdapter::spawn`].
/// - `activation = lazy` → an [`ExtensionSupervisor`] is created; the child
///   process is spawned on the first tool invocation (supervisor handles this
///   transparently).
///
/// # Graceful degradation
///
/// - Missing scope dir → skipped silently.
/// - Malformed `extension.toml` → skipped with a stderr warning (AC5).
/// - `lazy + events` manifest → skipped with a stderr warning (AC3).
/// - Disabled extension → skipped with a stderr info line (AC4).
/// - Failed `eager` spawn → skipped with a stderr warning; startup continues.
/// - Duplicate / shadowed name → logged and skipped (AC1).
///
/// The returned registry may be empty if no valid extensions are found.
pub fn load_extensions_into_registry<T: Into<Option<Duration>>>(
    dirs: &[PathBuf],
    deps: HostDeps,
    request_timeout: T,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
) -> ExtensionRegistry {
    let mut registry = ExtensionRegistry::new();
    load_extensions_into_existing_registry(
        &mut registry,
        dirs,
        deps,
        request_timeout,
        disabled,
        init_configs,
    );
    registry
}

/// Discover and register extensions into an existing registry.
///
/// This is used by daemon startup so the shared registry can be injected into
/// `EngineState` before eager extensions are spawned and initialize-time
/// HostCalls can mutate files.
pub fn load_extensions_into_existing_registry<T: Into<Option<Duration>>>(
    registry: &mut ExtensionRegistry,
    dirs: &[PathBuf],
    deps: HostDeps,
    request_timeout: T,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
) {
    load_extensions_with_register(
        dirs,
        deps,
        request_timeout,
        disabled,
        init_configs,
        |instance, name, ext_dir| {
            if let Err(e) = registry.register(instance) {
                eprintln!(
                    "tower: warning — skipping extension '{name}' from {}: {e}",
                    ext_dir.display()
                );
            }
        },
    );
}

/// Discover and register extensions into a shared registry.
///
/// Unlike [`load_extensions_into_existing_registry`], this function never holds
/// the registry write lock while spawning eager extensions. That lets
/// initialize-time HostCalls broadcast through the same shared registry.
pub fn load_extensions_into_shared_registry<T: Into<Option<Duration>>>(
    registry: &std::sync::Arc<std::sync::RwLock<ExtensionRegistry>>,
    dirs: &[PathBuf],
    deps: HostDeps,
    request_timeout: T,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
) {
    load_extensions_with_register(
        dirs,
        deps,
        request_timeout,
        disabled,
        init_configs,
        |instance, name, ext_dir| {
            let mut guard = registry
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            if let Err(e) = guard.register(instance) {
                eprintln!(
                    "tower: warning — skipping extension '{name}' from {}: {e}",
                    ext_dir.display()
                );
            }
        },
    );
}

pub(crate) fn load_extensions_with_register<T: Into<Option<Duration>>>(
    dirs: &[PathBuf],
    deps: HostDeps,
    request_timeout: T,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
    register_instance: impl FnMut(Box<dyn ExtensionInstance>, &str, &Path),
) {
    load_extensions_with_register_cancellable(
        dirs,
        &[],
        deps,
        request_timeout,
        disabled,
        init_configs,
        None,
        register_instance,
    );
}

#[allow(clippy::too_many_arguments)] // Required public composition signature includes linked roots.
pub(crate) fn load_extensions_with_register_cancellable<T: Into<Option<Duration>>>(
    dirs: &[PathBuf],
    linked_roots: &[PathBuf],
    deps: HostDeps,
    request_timeout: T,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    register_instance: impl FnMut(Box<dyn ExtensionInstance>, &str, &Path),
) {
    load_extensions_with_register_cancellable_inner(
        dirs,
        linked_roots,
        deps,
        ExtensionRequestTimeouts::default_only(request_timeout),
        disabled,
        init_configs,
        cancelled,
        register_instance,
    );
}

#[allow(dead_code, clippy::too_many_arguments)] // Required public composition signature includes linked roots.
pub(crate) fn load_extensions_with_register_cancellable_with_timeouts(
    dirs: &[PathBuf],
    linked_roots: &[PathBuf],
    deps: HostDeps,
    request_timeouts: ExtensionRequestTimeouts,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    register_instance: impl FnMut(Box<dyn ExtensionInstance>, &str, &Path),
) {
    load_extensions_with_register_cancellable_inner(
        dirs,
        linked_roots,
        deps,
        request_timeouts,
        disabled,
        init_configs,
        cancelled,
        register_instance,
    );
}

#[allow(clippy::too_many_arguments)]
fn load_extensions_with_register_cancellable_inner(
    dirs: &[PathBuf],
    linked_roots: &[PathBuf],
    deps: HostDeps,
    request_timeouts: ExtensionRequestTimeouts,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    register_instance: impl FnMut(Box<dyn ExtensionInstance>, &str, &Path),
) {
    let Some(installed) = scan_installed_extensions(dirs, cancelled) else {
        return;
    };
    let (mut admitted, mut reserved_identities, mut reserved_tools) =
        admit_installed_extensions(installed, disabled, init_configs);
    if !admit_linked_extensions(
        linked_roots,
        disabled,
        init_configs,
        cancelled,
        &mut admitted,
        &mut reserved_identities,
        &mut reserved_tools,
    ) {
        return;
    }
    activate_extensions(
        admitted,
        &deps,
        &request_timeouts,
        init_configs,
        cancelled,
        register_instance,
    );
}

fn scan_installed_extensions(
    dirs: &[PathBuf],
    cancelled: Option<&std::sync::atomic::AtomicBool>,
) -> Option<Vec<(usize, PathBuf, ExtensionManifest)>> {
    let mut entries = Vec::new();
    let mut load_errors = Vec::new();
    for (scope_idx, dir) in dirs.iter().enumerate() {
        if is_cancelled(cancelled) {
            return None;
        }
        entries.extend(
            read_manifests_from_dir(dir, &mut load_errors)
                .into_iter()
                .map(|(ext_dir, manifest)| (scope_idx, ext_dir, manifest)),
        );
    }
    for (_, error) in load_errors {
        eprintln!("tower: warning — skipping extension: {error}");
    }
    Some(entries)
}

fn admit_installed_extensions(
    entries: Vec<(usize, PathBuf, ExtensionManifest)>,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
) -> (
    Vec<(PathBuf, ExtensionManifest)>,
    HashSet<String>,
    HashSet<String>,
) {
    let shadow_input = entries
        .iter()
        .map(|(scope, _, manifest)| (*scope, manifest.name.clone()))
        .collect::<Vec<_>>();
    let decisions = decide_shadowing(&shadow_input);
    let mut admitted = Vec::new();
    let mut reserved_identities = HashSet::new();
    let mut reserved_tools = HashSet::new();

    for ((scope, ext_dir, manifest), decision) in entries.into_iter().zip(decisions) {
        match decision {
            Shadow::Keep => {
                reserve_extension_contract(
                    &manifest,
                    &mut reserved_identities,
                    &mut reserved_tools,
                );
                if !extension_is_filtered(&manifest, disabled, init_configs) {
                    admitted.push((ext_dir, manifest));
                }
            }
            Shadow::Overridden => eprintln!(
                "tower: info — extension '{}' (scope {scope}) overridden by a \
                 higher-precedence (local) scope",
                manifest.name
            ),
            Shadow::DuplicateInScope => eprintln!(
                "tower: warning — skipping extension '{}': duplicate name in the same scope",
                manifest.name
            ),
        }
    }
    (admitted, reserved_identities, reserved_tools)
}

fn admit_linked_extensions(
    linked_roots: &[PathBuf],
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    admitted: &mut Vec<(PathBuf, ExtensionManifest)>,
    reserved_identities: &mut HashSet<String>,
    reserved_tools: &mut HashSet<String>,
) -> bool {
    for (index, root) in linked_roots.iter().enumerate() {
        if is_cancelled(cancelled) {
            return false;
        }
        let package = match load_linked_package(root) {
            Ok(package) => package,
            Err(code) => {
                warn_linked_entry(index, code);
                continue;
            }
        };
        if is_cancelled(cancelled) {
            return false;
        }

        let mut manifest = package.manifest;
        if reserved_identities.contains(&manifest.name) {
            warn_linked_entry(index, LinkedWarningCode::IdentityConflict);
            continue;
        }
        let exposed_tools = manifest
            .tools
            .iter()
            .map(|tool| public_extension_tool_name(&manifest.name, &tool.name))
            .collect::<Vec<_>>();
        if exposed_tools
            .iter()
            .any(|tool| reserved_tools.contains(tool))
        {
            warn_linked_entry(index, LinkedWarningCode::ToolConflict);
            continue;
        }

        reserved_identities.insert(manifest.name.clone());
        reserved_tools.extend(exposed_tools);
        if !extension_is_filtered(&manifest, disabled, init_configs) {
            manifest.command[0] = package.executable.canonical_path.to_string_lossy().into();
            admitted.push((package.canonical_root, manifest));
        }
    }
    true
}

fn activate_extensions(
    admitted: Vec<(PathBuf, ExtensionManifest)>,
    deps: &HostDeps,
    request_timeouts: &ExtensionRequestTimeouts,
    init_configs: &ExtensionInitConfigMap,
    cancelled: Option<&std::sync::atomic::AtomicBool>,
    mut register_instance: impl FnMut(Box<dyn ExtensionInstance>, &str, &Path),
) {
    for (ext_dir, manifest) in admitted {
        if is_cancelled(cancelled) {
            return;
        }
        let name = manifest.name.clone();
        let init_config = init_configs.get(&name).cloned();
        let instance_timeout = request_timeouts.for_extension(&name);
        let manifest = resolve_command_paths(manifest, &ext_dir);
        let instance_deps = match prepare_manifest_deps(deps, &manifest) {
            Ok(instance_deps) => instance_deps,
            Err(denial) => {
                eprintln!(
                    "tower: warning: extension '{name}' not loaded from {}: {}",
                    ext_dir.display(),
                    denial.detail()
                );
                register_instance(
                    Box::new(StorageDeniedExtension { manifest, denial }),
                    &name,
                    &ext_dir,
                );
                continue;
            }
        };
        let mut instance: Box<dyn ExtensionInstance> = match manifest.activation {
            Activation::Eager => match super::sidecar::SidecarHostAdapter::spawn(
                manifest.clone(),
                instance_deps,
                instance_timeout,
                init_config.clone(),
            ) {
                Ok(instance) => instance,
                Err(fault) => {
                    eprintln!(
                        "tower: warning — failed to spawn eager extension '{name}' from {}: {fault}",
                        ext_dir.display()
                    );
                    Box::new(FailedEagerExtension { manifest, fault })
                }
            },
            Activation::Lazy => Box::new(ExtensionSupervisor::new(
                manifest,
                instance_deps,
                instance_timeout,
                init_config,
            )),
        };

        if is_cancelled(cancelled) {
            instance.shutdown();
            return;
        }
        register_instance(instance, &name, &ext_dir);
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

#[derive(Clone, Copy)]
pub(crate) enum LinkedWarningCode {
    StalePath,
    UnsafePath,
    InvalidPackage,
    IdentityConflict,
    ToolConflict,
}

impl LinkedWarningCode {
    fn as_str(self) -> &'static str {
        match self {
            Self::StalePath => "stale-path",
            Self::UnsafePath => "unsafe-path",
            Self::InvalidPackage => "invalid-package",
            Self::IdentityConflict => "identity-conflict",
            Self::ToolConflict => "tool-conflict",
        }
    }
}

fn warn_linked_entry(index: usize, code: LinkedWarningCode) {
    eprintln!(
        "tower: warning — skipping linked extension entry {index} [{}]",
        code.as_str()
    );
}

fn is_cancelled(cancelled: Option<&std::sync::atomic::AtomicBool>) -> bool {
    cancelled.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
}

fn extension_is_filtered(
    manifest: &ExtensionManifest,
    disabled: &[String],
    init_configs: &ExtensionInitConfigMap,
) -> bool {
    if disabled.iter().any(|name| name == &manifest.name) {
        eprintln!(
            "tower: info — extension '{}' disabled by [extensions] disabled",
            manifest.name
        );
        return true;
    }
    manifest.name == "debug" && !init_configs.contains_key("debug")
}

fn reserve_extension_contract(
    manifest: &ExtensionManifest,
    identities: &mut HashSet<String>,
    tools: &mut HashSet<String>,
) {
    identities.insert(manifest.name.clone());
    tools.extend(
        manifest
            .tools
            .iter()
            .map(|tool| public_extension_tool_name(&manifest.name, &tool.name)),
    );
}

/// Existing config entries must already be canonical, both during link conflict
/// checks and at startup. A new CLI argument may still be a package alias.
pub(crate) fn load_linked_package(
    root: &Path,
) -> Result<super::package::ExternalPackage, LinkedWarningCode> {
    let canonical_root = validate_linked_root(root)?;
    match load_external_package(root) {
        Ok(package) => {
            let current_root = validate_linked_root(root)?;
            if package.canonical_root != canonical_root || package.canonical_root != current_root {
                return Err(LinkedWarningCode::UnsafePath);
            }
            Ok(package)
        }
        Err(error) => Err(classify_linked_package_error(root, error)),
    }
}

fn validate_linked_root(root: &Path) -> Result<PathBuf, LinkedWarningCode> {
    if !root.is_absolute() || has_explicit_dot_or_parent(root) {
        return Err(LinkedWarningCode::UnsafePath);
    }

    match std::fs::symlink_metadata(root) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(LinkedWarningCode::StalePath);
        }
        Err(_) => return Err(LinkedWarningCode::UnsafePath),
    }

    let canonical = match root.canonicalize() {
        Ok(path) => path,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(LinkedWarningCode::StalePath);
        }
        Err(_) => return Err(LinkedWarningCode::UnsafePath),
    };
    if canonical.as_os_str() != root.as_os_str() {
        return Err(LinkedWarningCode::UnsafePath);
    }
    if !canonical.is_dir() {
        return Err(LinkedWarningCode::StalePath);
    }
    Ok(canonical)
}

fn has_explicit_dot_or_parent(path: &Path) -> bool {
    path.as_os_str()
        .as_encoded_bytes()
        .split(|byte| matches!(byte, b'/' | b'\\'))
        .any(|component| component == b"." || component == b"..")
}

fn classify_linked_package_error(root: &Path, error: ExternalPackageError) -> LinkedWarningCode {
    if let Err(code) = validate_linked_root(root) {
        return code;
    }

    match error {
        ExternalPackageError::PackageRoot => LinkedWarningCode::InvalidPackage,
        ExternalPackageError::ManifestRead => match root.join("extension.toml").canonicalize() {
            Ok(manifest) if !manifest.starts_with(root) => LinkedWarningCode::UnsafePath,
            _ => LinkedWarningCode::InvalidPackage,
        },
        ExternalPackageError::ExecutableAbsolute
        | ExternalPackageError::ExecutableTraversal
        | ExternalPackageError::ExecutableEscapesPackage => LinkedWarningCode::UnsafePath,
        _ => LinkedWarningCode::InvalidPackage,
    }
}

/// Resolve relative command paths against the extension directory.
///
/// If `manifest.command[0]` does not start with `/` and is not empty, it is
/// treated as a path relative to `ext_dir` (e.g. `./my-ext` → `<ext_dir>/my-ext`).
/// Absolute paths and bare executable names (no directory separator) are left
/// unchanged so that executables on `$PATH` still resolve correctly.
fn resolve_command_paths(mut manifest: ExtensionManifest, ext_dir: &Path) -> ExtensionManifest {
    if let Some(cmd) = manifest.command.first_mut() {
        let p = Path::new(cmd.as_str());
        // Any RELATIVE command — including a bare binary name like `ast_extension`
        // or a nested `bin/my-ext` — is resolved relative to the extension
        // directory, because an extension ships its sidecar binary alongside its
        // `extension.toml` (this matches the manifest's documented contract).
        // An absolute command is used verbatim. A bare name is NOT a PATH lookup:
        // the extension's executable lives in its own directory, not on $PATH.
        if p.is_relative() {
            // Strip `CurDir` (`.`) components before joining so that `./my-ext`
            // resolved against `/dir` gives `/dir/my-ext` rather than
            // `/dir/./my-ext`.
            use std::path::Component;
            let normalized: PathBuf = p
                .components()
                .filter(|c| !matches!(c, Component::CurDir))
                .collect();
            let resolved = ext_dir.join(normalized);
            *cmd = resolved.to_string_lossy().into_owned();
        }
    }
    manifest
}

/// Why the host withholds agent memory storage from a manifest that needs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageDenial {
    /// The `agent_memory` manifest does not declare `agent_memory_storage`.
    NotDeclared,
    /// Another extension declares `agent_memory_storage`.
    NotPermitted,
    /// The canonical workspace identity the namespace derives from is unavailable.
    WorkspaceIdentityUnavailable,
}

impl StorageDenial {
    /// JSON-RPC application error code for a tool call on a denied extension.
    const ERROR_CODE: i32 = -32_008;

    fn reason(self) -> &'static str {
        match self {
            Self::NotDeclared => "not_declared",
            Self::NotPermitted => "not_permitted",
            Self::WorkspaceIdentityUnavailable => "workspace_identity_unavailable",
        }
    }

    fn detail(self) -> &'static str {
        match self {
            Self::NotDeclared => {
                "its manifest does not declare the agent_memory_storage capability"
            }
            Self::NotPermitted => {
                "only the 'agent_memory' extension may use the agent_memory_storage capability"
            }
            Self::WorkspaceIdentityUnavailable => {
                "the workspace root could not be resolved to derive its agent memory namespace"
            }
        }
    }
}

/// Stands in for an extension the host refused to spawn because it would run
/// without the agent memory storage it needs. Every tool call answers with the
/// typed reason instead of a protocol fault that would end in quarantine.
struct StorageDeniedExtension {
    manifest: ExtensionManifest,
    denial: StorageDenial,
}

impl StorageDeniedExtension {
    fn application_error(&self) -> ExtensionApplicationError {
        ExtensionApplicationError {
            code: StorageDenial::ERROR_CODE,
            message: format!(
                "extension '{}' not loaded: {}",
                self.manifest.name,
                self.denial.detail()
            ),
            data: Some(serde_json::json!({
                "extension": self.manifest.name,
                "capability": "agent_memory_storage",
                "reason": self.denial.reason(),
            })),
        }
    }
}

impl ExtensionInstance for StorageDeniedExtension {
    fn manifest(&self) -> &ExtensionManifest {
        &self.manifest
    }

    fn call_tool(
        &mut self,
        _: &str,
        _: Value,
        _: &dyn CancellationSignal,
    ) -> Result<Value, ExtensionCallError> {
        Err(ExtensionCallError::Application(self.application_error()))
    }

    fn deliver_event(&mut self, _: extension_protocol::Event) -> Result<(), ExtensionFault> {
        Ok(())
    }

    fn shutdown(&mut self) {}
}

/// Bind storage to the manifest selected by normal scope precedence. Only the host
/// supplies the project and extension identifiers used to derive the namespace.
///
/// Returns the reason when the manifest needs storage the host will not grant, so
/// the caller reports it instead of spawning a sidecar that cannot initialize.
fn prepare_manifest_deps(
    deps: &HostDeps,
    manifest: &ExtensionManifest,
) -> Result<HostDeps, StorageDenial> {
    let memory = Capability::AgentMemoryStorage;
    let declared = super::sidecar::declares_capability(manifest, &memory);
    let permitted = super::sidecar::capability_allowed_for_manifest(manifest, &memory);
    if declared && !permitted {
        return Err(StorageDenial::NotPermitted);
    }
    let mut instance = deps.clone();
    instance.agent_memory_namespace = None;
    if deps.agent_memory_storage.is_none() || !permitted {
        instance.agent_memory_storage = None;
        return Ok(instance);
    }
    if !declared {
        return Err(StorageDenial::NotDeclared);
    }
    instance.agent_memory_namespace = deps
        .fs
        .workspace_root()
        .and_then(|root| root.canonicalize().ok())
        .and_then(|workspace| {
            AgentMemoryNamespace::from_trusted_identity(
                workspace.as_os_str().as_encoded_bytes(),
                manifest.name.as_bytes(),
            )
            .ok()
        });
    if instance.agent_memory_namespace.is_none() {
        return Err(StorageDenial::WorkspaceIdentityUnavailable);
    }
    Ok(instance)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant};

    use extension_protocol::manifest::{CapabilitiesSection, EventsSection};
    use extension_protocol::{Activation, ExtensionManifest, ManifestValidationError};
    use tempfile::TempDir;

    use super::{
        ExtensionInitConfigMap, ManifestLoadError, Shadow, decide_shadowing,
        read_manifests_from_dir, resolve_extension_dirs,
    };

    // ── Helpers ───────────────────────────────────────────────────────────────

    fn write_manifest(dir: &Path, name: &str, toml: &str) {
        let ext_dir = dir.join(name);
        std::fs::create_dir_all(&ext_dir).unwrap();
        std::fs::write(ext_dir.join("extension.toml"), toml).unwrap();
    }

    fn minimal_manifest_toml(name: &str, activation: &str) -> String {
        format!(
            r#"name = "{name}"
version = "0.1.0"
command = ["./{name}"]
activation = "{activation}"
"#
        )
    }

    fn manifest_with_events(name: &str, activation: &str) -> String {
        format!(
            r#"name = "{name}"
version = "0.1.0"
command = ["./{name}"]
activation = "{activation}"

[events]
subscribe = ["event/fileChanged"]
"#
        )
    }

    // ── RED-1 → GREEN-1: resolve_extension_dirs ───────────────────────────────

    /// CLI arg overrides everything (single dir, replaces search path).
    #[test]
    fn cli_arg_replaces_search_path() {
        let dirs = resolve_extension_dirs(
            Some("/cli/extensions"),
            Some("/env/extensions"),
            Some(PathBuf::from("/xdg/tower/extensions")),
            Path::new("/ws"),
        );
        assert_eq!(dirs, vec![PathBuf::from("/cli/extensions")]);
    }

    /// Env var used when no CLI arg.
    #[test]
    fn env_var_replaces_search_path_when_no_cli_arg() {
        let dirs = resolve_extension_dirs(
            None,
            Some("/env/extensions"),
            Some(PathBuf::from("/xdg/tower/extensions")),
            Path::new("/ws"),
        );
        assert_eq!(dirs, vec![PathBuf::from("/env/extensions")]);
    }

    /// Default: global XDG first, local last.
    #[test]
    fn default_global_first_then_local() {
        let dirs = resolve_extension_dirs(
            None,
            None,
            Some(PathBuf::from("/xdg/tower/extensions")),
            Path::new("/ws"),
        );
        assert_eq!(
            dirs,
            vec![
                PathBuf::from("/xdg/tower/extensions"),
                PathBuf::from("/ws/.tower/extensions"),
            ]
        );
    }

    /// Local-only when global unavailable.
    #[test]
    fn local_only_when_global_unavailable() {
        let dirs = resolve_extension_dirs(None, None, None, Path::new("/ws"));
        assert_eq!(dirs, vec![PathBuf::from("/ws/.tower/extensions")]);
    }

    /// Empty strings treated as absent.
    #[test]
    fn empty_strings_treated_as_absent() {
        let dirs = resolve_extension_dirs(
            Some(""),
            Some(""),
            Some(PathBuf::from("/xdg/tower/extensions")),
            Path::new("/ws"),
        );
        assert_eq!(
            dirs,
            vec![
                PathBuf::from("/xdg/tower/extensions"),
                PathBuf::from("/ws/.tower/extensions"),
            ]
        );
    }

    // ── RED-2 → GREEN-2: read_manifests_from_dir — happy path ────────────────

    /// Single valid manifest in a scope is returned.
    #[test]
    fn reads_single_valid_manifest() {
        let tmp = TempDir::new().unwrap();
        write_manifest(tmp.path(), "ast", &minimal_manifest_toml("ast", "eager"));

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert!(errors.is_empty(), "no errors expected: {errors:?}");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.name, "ast");
    }

    /// Multiple valid manifests are all returned, sorted by directory name.
    #[test]
    fn reads_multiple_valid_manifests_sorted() {
        let tmp = TempDir::new().unwrap();
        write_manifest(
            tmp.path(),
            "zz_ext",
            &minimal_manifest_toml("zz_ext", "lazy"),
        );
        write_manifest(
            tmp.path(),
            "aa_ext",
            &minimal_manifest_toml("aa_ext", "eager"),
        );

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert!(errors.is_empty());
        assert_eq!(found.len(), 2);
        // Sorted alphabetically by directory name.
        assert_eq!(found[0].1.name, "aa_ext");
        assert_eq!(found[1].1.name, "zz_ext");
    }

    /// Missing scope directory returns empty without errors (graceful degradation).
    #[test]
    fn missing_scope_dir_returns_empty_no_error() {
        let mut errors = Vec::new();
        let found = read_manifests_from_dir(Path::new("/nonexistent/dir"), &mut errors);
        assert!(found.is_empty());
        assert!(errors.is_empty(), "missing dir must not produce errors");
    }

    // ── RED-3 → GREEN-3: static manifest read — no spawn ─────────────────────

    /// Manifest is read without touching the executable — the command binary
    /// doesn't need to exist for discovery to succeed.
    #[test]
    fn manifest_read_does_not_require_executable_to_exist() {
        let tmp = TempDir::new().unwrap();
        // Command points to a nonexistent binary.
        let toml = r#"
name = "ghost"
version = "0.1.0"
command = ["/nonexistent/ghost-binary"]
activation = "lazy"
"#;
        write_manifest(tmp.path(), "ghost", toml);

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert!(errors.is_empty());
        assert_eq!(
            found.len(),
            1,
            "manifest must load even if binary is absent"
        );
        assert_eq!(found[0].1.name, "ghost");
    }

    // ── RED-4 → GREEN-4: malformed manifest skipped with warning (AC5 / UN2) ─

    /// Malformed TOML is collected into errors and skipped.
    #[test]
    fn malformed_manifest_is_skipped_with_error() {
        let tmp = TempDir::new().unwrap();
        let ext_dir = tmp.path().join("bad");
        std::fs::create_dir_all(&ext_dir).unwrap();
        std::fs::write(ext_dir.join("extension.toml"), "this = = not toml").unwrap();

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert_eq!(found.len(), 0, "malformed manifest must be skipped");
        assert_eq!(errors.len(), 1);
        assert!(
            matches!(errors[0].1, ManifestLoadError::Parse { .. }),
            "must be a Parse error: {:?}",
            errors[0].1
        );
    }

    /// A good extension alongside a malformed one — the good one still loads.
    #[test]
    fn good_extension_loads_despite_malformed_sibling() {
        let tmp = TempDir::new().unwrap();
        write_manifest(tmp.path(), "good", &minimal_manifest_toml("good", "eager"));
        let bad_dir = tmp.path().join("bad");
        std::fs::create_dir_all(&bad_dir).unwrap();
        std::fs::write(bad_dir.join("extension.toml"), "broken = = =").unwrap();

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert_eq!(found.len(), 1, "good extension must still load");
        assert_eq!(found[0].1.name, "good");
        assert_eq!(errors.len(), 1, "exactly one error for the bad manifest");
    }

    // ── RED-5 → GREEN-5: lazy + events rejected (AC3 / UN1) ──────────────────

    /// A `lazy` extension that also subscribes to events is rejected with
    /// `LazyWithEvents` (AC3).
    #[test]
    fn lazy_extension_with_events_is_rejected() {
        let tmp = TempDir::new().unwrap();
        write_manifest(
            tmp.path(),
            "bad_lazy",
            &manifest_with_events("bad_lazy", "lazy"),
        );

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert_eq!(found.len(), 0, "lazy+events must be rejected");
        assert_eq!(errors.len(), 1);
        assert!(
            matches!(&errors[0].1, ManifestLoadError::LazyWithEvents { name, .. } if name == "bad_lazy"),
            "must be LazyWithEvents: {:?}",
            errors[0].1
        );
    }

    /// An `eager` extension that subscribes to events is accepted (EV1).
    #[test]
    fn eager_extension_with_events_is_accepted() {
        let tmp = TempDir::new().unwrap();
        write_manifest(
            tmp.path(),
            "watcher",
            &manifest_with_events("watcher", "eager"),
        );

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert!(errors.is_empty(), "eager+events must not error: {errors:?}");
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.name, "watcher");
    }

    /// A `lazy` extension with NO events is accepted (default case).
    #[test]
    fn lazy_extension_without_events_is_accepted() {
        let tmp = TempDir::new().unwrap();
        write_manifest(
            tmp.path(),
            "tool_only",
            &minimal_manifest_toml("tool_only", "lazy"),
        );

        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert!(errors.is_empty());
        assert_eq!(found.len(), 1);
    }

    // ── RED-6 → GREEN-6: decide_shadowing (AC1) ───────────────────────────────

    /// Distinct names → all `Keep`.
    #[test]
    fn distinct_names_all_kept() {
        let entries = vec![(0usize, "ast".to_owned()), (0, "lsp".to_owned())];
        let d = decide_shadowing(&entries);
        assert_eq!(d, vec![Shadow::Keep, Shadow::Keep]);
    }

    /// Local (scope 1) shadows global (scope 0) with the same name (AC1).
    #[test]
    fn local_shadows_global_same_name() {
        let entries = vec![(0usize, "ast".to_owned()), (1, "ast".to_owned())];
        let d = decide_shadowing(&entries);
        assert_eq!(d, vec![Shadow::Overridden, Shadow::Keep]);
    }

    /// Duplicate in the same scope: first wins.
    #[test]
    fn duplicate_in_same_scope_first_wins() {
        let entries = vec![(0usize, "dup".to_owned()), (0, "dup".to_owned())];
        let d = decide_shadowing(&entries);
        assert_eq!(d, vec![Shadow::Keep, Shadow::DuplicateInScope]);
    }

    /// Mixed scopes and duplicates (mirrors the plugin runtime test).
    #[test]
    fn mixed_scopes_and_duplicates() {
        let entries = vec![
            (0usize, "a".to_owned()),
            (0, "b".to_owned()),
            (0, "a".to_owned()), // dup in scope 0
            (1, "a".to_owned()), // local override
            (1, "c".to_owned()),
        ];
        let d = decide_shadowing(&entries);
        assert_eq!(
            d,
            vec![
                Shadow::Overridden, // scope-0 "a" beaten by scope-1 "a"
                Shadow::Keep,       // scope-0 "b" unique
                Shadow::Overridden, // 2nd scope-0 "a" also beaten
                Shadow::Keep,       // scope-1 "a" wins
                Shadow::Keep,       // scope-1 "c" unique
            ]
        );
    }

    // ── RED-7 → GREEN-7: load_extensions_into_registry (integration) ─────────
    // These tests use only fake/in-memory instances, never real spawning.

    use std::sync::{Arc, Mutex};

    use super::super::host_deps::{HostDeps, UnsupportedApplyEditsHost};
    use crate::adapters::formatter::NoOpFormatQueue;
    use crate::adapters::{InMemoryAgentMemoryStorage, InMemoryAstIndex, InMemoryFs, RealFs};
    use crate::ports::AgentMemoryStorageBounds;

    fn make_host_deps() -> HostDeps {
        HostDeps {
            fs: Arc::new(Mutex::new(InMemoryFs::new())),
            ast_index: Arc::new(InMemoryAstIndex::new()),
            format_queue: Arc::new(NoOpFormatQueue),
            apply_edits: Arc::new(UnsupportedApplyEditsHost),
            push_tx: None,
            agent_memory_storage: None,
            agent_memory_namespace: None,
        }
    }

    #[test]
    fn privileged_dependencies_are_attached_only_to_an_admitted_instance() {
        let workspace = tempfile::tempdir().expect("temporary workspace");
        let bounds = AgentMemoryStorageBounds::try_new(32, 128, 16, 8, 8, 1024, 4)
            .expect("valid storage bounds");
        let mut deps = make_host_deps();
        deps.fs = Arc::new(Mutex::new(RealFs::new(workspace.path())));
        deps.agent_memory_storage = Some(Arc::new(InMemoryAgentMemoryStorage::new(bounds)));
        assert!(deps.agent_memory_namespace.is_none());
        let mut manifest: ExtensionManifest = toml::from_str(include_str!(
            "../../../../../extensions/agent_memory/extension.toml"
        ))
        .unwrap();
        let admitted = super::prepare_manifest_deps(&deps, &manifest).expect("storage granted");
        assert!(admitted.agent_memory_storage.is_some());
        assert!(admitted.agent_memory_namespace.is_some());

        manifest.name = "another_extension".to_owned();
        assert_eq!(
            super::prepare_manifest_deps(&deps, &manifest).err(),
            Some(super::StorageDenial::NotPermitted)
        );
        manifest.capabilities.required.clear();
        let unrelated = super::prepare_manifest_deps(&deps, &manifest).expect("no storage asked");
        assert!(unrelated.agent_memory_storage.is_none());
        assert!(unrelated.agent_memory_namespace.is_none());

        manifest.name = "agent_memory".to_owned();
        assert_eq!(
            super::prepare_manifest_deps(&deps, &manifest).err(),
            Some(super::StorageDenial::NotDeclared)
        );
    }

    // ── Withheld agent memory storage is reported, not spawned ───────────────

    const CAPTURE_STORAGE_DENIAL_ROOT: &str = "TOWER_TEST_STORAGE_DENIAL_CAPTURE_ROOT";
    const CAPTURE_STORAGE_DENIAL_WORKSPACE: &str = "TOWER_TEST_STORAGE_DENIAL_CAPTURE_WORKSPACE";

    fn storage_manifest(name: &str, declares_storage: bool) -> String {
        let capabilities = if declares_storage {
            "[capabilities]\nrequired = [\"agent_memory_storage\"]\n"
        } else {
            ""
        };
        minimal_manifest_toml(name, "lazy")
            + capabilities
            + &tool_declaration("memory_get", "Get memory records", "{}")
    }

    fn storage_host_deps(workspace: &Path) -> HostDeps {
        let bounds = AgentMemoryStorageBounds::try_new(32, 128, 16, 8, 8, 1024, 4)
            .expect("valid storage bounds");
        let mut deps = make_host_deps();
        deps.fs = Arc::new(Mutex::new(RealFs::new(workspace)));
        deps.agent_memory_storage = Some(Arc::new(InMemoryAgentMemoryStorage::new(bounds)));
        deps
    }

    fn load_storage_fixture(
        root: &Path,
        workspace: &Path,
    ) -> crate::domain::extension_host::ExtensionRegistry {
        super::load_extensions_into_registry(
            &[root.to_path_buf()],
            storage_host_deps(workspace),
            Duration::from_secs(5),
            &[],
            &ExtensionInitConfigMap::new(),
        )
    }

    fn invoke_memory_get(
        registry: &crate::domain::extension_host::ExtensionRegistry,
    ) -> crate::domain::extension_host::InvokeError {
        registry
            .invoke(
                "memory_get",
                serde_json::json!({}),
                &crate::domain::NeverCancelled,
            )
            .expect_err("the fixture command does not exist")
    }

    fn assert_storage_denied(
        registry: &crate::domain::extension_host::ExtensionRegistry,
        extension: &str,
        reason: &str,
        detail: &str,
    ) {
        match invoke_memory_get(registry) {
            crate::domain::extension_host::InvokeError::Application(error) => {
                assert_eq!(error.code, -32_008);
                assert_eq!(
                    error.message,
                    format!("extension '{extension}' not loaded: {detail}")
                );
                assert_eq!(
                    error.data,
                    Some(serde_json::json!({
                        "extension": extension,
                        "capability": "agent_memory_storage",
                        "reason": reason,
                    }))
                );
            }
            other => panic!("expected an explicit storage denial, got {other:?}"),
        }
    }

    #[test]
    fn agent_memory_without_its_storage_declaration_reports_the_denial() {
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write_manifest(
            root.path(),
            "agent_memory",
            &storage_manifest("agent_memory", false),
        );

        let registry = load_storage_fixture(root.path(), workspace.path());

        assert_storage_denied(
            &registry,
            "agent_memory",
            "not_declared",
            "its manifest does not declare the agent_memory_storage capability",
        );
        // The denial is a configuration answer, not a fault: it never quarantines.
        for _ in 0..5 {
            invoke_memory_get(&registry);
        }
        assert_storage_denied(
            &registry,
            "agent_memory",
            "not_declared",
            "its manifest does not declare the agent_memory_storage capability",
        );
    }

    #[test]
    fn another_extension_declaring_agent_memory_storage_reports_the_denial() {
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write_manifest(root.path(), "notes", &storage_manifest("notes", true));

        let registry = load_storage_fixture(root.path(), workspace.path());

        assert_storage_denied(
            &registry,
            "notes",
            "not_permitted",
            "only the 'agent_memory' extension may use the agent_memory_storage capability",
        );
    }

    #[test]
    fn agent_memory_without_a_workspace_identity_reports_the_denial() {
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let missing = workspace.path().join("removed-workspace");
        write_manifest(
            root.path(),
            "agent_memory",
            &storage_manifest("agent_memory", true),
        );

        let registry = load_storage_fixture(root.path(), &missing);

        assert_storage_denied(
            &registry,
            "agent_memory",
            "workspace_identity_unavailable",
            "the workspace root could not be resolved to derive its agent memory namespace",
        );
    }

    #[test]
    fn agent_memory_granted_storage_is_spawned_normally() {
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write_manifest(
            root.path(),
            "agent_memory",
            &storage_manifest("agent_memory", true),
        );

        let registry = load_storage_fixture(root.path(), workspace.path());

        // The fixture command does not exist, so a spawn was attempted: the
        // failure is a host fault, not the storage denial.
        assert!(matches!(
            invoke_memory_get(&registry),
            crate::domain::extension_host::InvokeError::Fault(_)
        ));
    }

    #[test]
    fn withheld_agent_memory_storage_is_logged_once_on_stderr() {
        if let (Some(root), Some(workspace)) = (
            std::env::var_os(CAPTURE_STORAGE_DENIAL_ROOT),
            std::env::var_os(CAPTURE_STORAGE_DENIAL_WORKSPACE),
        ) {
            let registry = load_storage_fixture(Path::new(&root), Path::new(&workspace));
            invoke_memory_get(&registry);
            invoke_memory_get(&registry);
            return;
        }
        let root = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        write_manifest(
            root.path(),
            "agent_memory",
            &storage_manifest("agent_memory", false),
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("adapters::extension::discovery::tests::withheld_agent_memory_storage_is_logged_once_on_stderr")
            .arg("--exact")
            .arg("--nocapture")
            .env(CAPTURE_STORAGE_DENIAL_ROOT, root.path())
            .env(CAPTURE_STORAGE_DENIAL_WORKSPACE, workspace.path())
            .output()
            .expect("stderr-capture child test must run");
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "child failed:\n{stderr}");
        let warning = format!(
            "tower: warning: extension 'agent_memory' not loaded from {}: its manifest does not \
             declare the agent_memory_storage capability",
            root.path().join("agent_memory").display()
        );
        assert_eq!(
            stderr.lines().filter(|line| *line == warning).count(),
            1,
            "{stderr}"
        );
    }

    use super::super::timeout_test_support::{assert_timeout_after, timeout_manifest};

    #[test]
    fn discovery_preserves_absent_and_explicit_extension_request_budgets() {
        let absent = super::ExtensionRequestTimeouts::with_lint(None, None);
        assert_eq!(absent.for_extension("ast"), None);
        assert_eq!(absent.for_extension("lint"), None);

        let host = Duration::from_secs(17);
        let lint = Duration::from_secs(23);
        let configured = super::ExtensionRequestTimeouts::with_lint(Some(host), Some(lint));
        assert_eq!(configured.for_extension("ast"), Some(host));
        assert_eq!(configured.for_extension("lint"), Some(lint));

        let inherited_lint = super::ExtensionRequestTimeouts::default_only(Some(host));
        assert_eq!(inherited_lint.for_extension("lint"), Some(host));
    }

    #[test]
    fn lint_deadline_override_reaches_eager_and_lazy_instances() {
        let deadline = Duration::from_millis(300);
        for activation in ["eager", "lazy"] {
            let extensions = TempDir::new().unwrap();
            write_manifest(
                extensions.path(),
                "lint",
                &timeout_manifest("lint", activation),
            );
            let mut instances = Vec::new();
            let started = Instant::now();
            super::load_extensions_with_register_cancellable_with_timeouts(
                &[extensions.path().to_path_buf()],
                &[],
                make_host_deps(),
                super::ExtensionRequestTimeouts::with_lint(Duration::from_millis(80), deadline),
                &[],
                &ExtensionInitConfigMap::new(),
                None,
                |instance, _, _| instances.push(instance),
            );

            if activation == "eager" {
                assert_eq!(
                    instances.len(),
                    1,
                    "failed eager spawn must retain its public failure contract"
                );
                assert!(started.elapsed() >= Duration::from_millis(240));
            } else {
                assert_eq!(instances.len(), 1);
                assert_timeout_after(&mut instances[0], Duration::from_millis(240));
            }
        }
    }

    #[test]
    fn lint_deadline_override_survives_lazy_restart() {
        let extensions = TempDir::new().unwrap();
        write_manifest(extensions.path(), "lint", &timeout_manifest("lint", "lazy"));
        let mut instances = Vec::new();
        super::load_extensions_with_register_cancellable_with_timeouts(
            &[extensions.path().to_path_buf()],
            &[],
            make_host_deps(),
            super::ExtensionRequestTimeouts::with_lint(
                Duration::from_millis(80),
                Duration::from_millis(300),
            ),
            &[],
            &ExtensionInitConfigMap::new(),
            None,
            |instance, _, _| instances.push(instance),
        );

        assert_timeout_after(&mut instances[0], Duration::from_millis(240));
        std::thread::sleep(Duration::from_millis(120));
        assert_timeout_after(&mut instances[0], Duration::from_millis(240));
    }

    #[test]
    fn lint_deadline_override_skips_disabled_lint_candidate() {
        let extensions = TempDir::new().unwrap();
        write_manifest(extensions.path(), "lint", &timeout_manifest("lint", "lazy"));
        write_manifest(
            extensions.path(),
            "other",
            &timeout_manifest("other", "lazy"),
        );
        let mut registered = Vec::new();

        super::load_extensions_with_register_cancellable_with_timeouts(
            &[extensions.path().to_path_buf()],
            &[],
            make_host_deps(),
            super::ExtensionRequestTimeouts::with_lint(
                Duration::from_millis(80),
                Duration::from_millis(300),
            ),
            &["lint".to_owned()],
            &ExtensionInitConfigMap::new(),
            None,
            |_, name, _| registered.push(name.to_owned()),
        );

        assert_eq!(registered, vec!["other"]);
    }

    #[test]
    fn lint_deadline_override_applies_only_to_post_shadowing_winner() {
        let global_extensions = TempDir::new().unwrap();
        let local_extensions = TempDir::new().unwrap();
        write_manifest(
            global_extensions.path(),
            "lint",
            &timeout_manifest("lint", "eager"),
        );
        write_manifest(
            local_extensions.path(),
            "lint",
            &timeout_manifest("lint", "lazy"),
        );
        let mut instances = Vec::new();

        super::load_extensions_with_register_cancellable_with_timeouts(
            &[
                global_extensions.path().to_path_buf(),
                local_extensions.path().to_path_buf(),
            ],
            &[],
            make_host_deps(),
            super::ExtensionRequestTimeouts::with_lint(
                Duration::from_millis(80),
                Duration::from_millis(300),
            ),
            &[],
            &ExtensionInitConfigMap::new(),
            None,
            |instance, name, _| instances.push((name.to_owned(), instance)),
        );

        assert_eq!(
            instances.len(),
            1,
            "only the local lint candidate may register"
        );
        assert_eq!(instances[0].0, "lint");
        assert_timeout_after(&mut instances[0].1, Duration::from_millis(240));
    }

    #[test]
    fn lint_deadline_override_honors_cancellation_before_discovery_and_registration() {
        let extensions = TempDir::new().unwrap();
        write_manifest(
            extensions.path(),
            "lint",
            &timeout_manifest("lint", "eager"),
        );
        let cancelled = std::sync::atomic::AtomicBool::new(true);
        let mut registered = Vec::new();

        super::load_extensions_with_register_cancellable_with_timeouts(
            &[extensions.path().to_path_buf()],
            &[],
            make_host_deps(),
            super::ExtensionRequestTimeouts::with_lint(
                Duration::from_millis(80),
                Duration::from_millis(300),
            ),
            &[],
            &ExtensionInitConfigMap::new(),
            Some(&cancelled),
            |_, name, _| registered.push(name.to_owned()),
        );

        assert!(
            registered.is_empty(),
            "cancelled discovery must not register extensions"
        );
    }

    /// AC4: disabled extension is not registered.
    #[test]
    fn disabled_extension_is_not_registered() {
        // Use manifests that declare tools so we can verify presence/absence via
        // declared_tools() — lazy extensions are wrapped in a supervisor (not
        // spawned), so this is safe in a pure unit test.
        let tmp = TempDir::new().unwrap();
        let toml_ast = r#"
name = "ast"
version = "0.1.0"
command = ["/nonexistent/ast-bin"]
activation = "lazy"

[[tools]]
name = "outline"
description = "Outline"
schema_json = "{}"
"#;
        let toml_lsp = r#"
name = "lsp"
version = "0.1.0"
command = ["/nonexistent/lsp-bin"]
activation = "lazy"

[[tools]]
name = "diagnostics"
description = "Diagnostics"
schema_json = "{}"
"#;
        write_manifest(tmp.path(), "ast", toml_ast);
        write_manifest(tmp.path(), "lsp", toml_lsp);

        let dirs = vec![tmp.path().to_owned()];
        let registry = super::load_extensions_into_registry(
            &dirs,
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &["ast".to_owned()], // disable "ast"
            &ExtensionInitConfigMap::new(),
        );

        let tools = registry.declared_tools();
        assert_eq!(tools.len(), 1, "only lsp should be registered");
        assert_eq!(tools[0].1.name, "diagnostics", "lsp's tool must be present");

        // Verify ast is not present.
        for (_, tool) in &tools {
            assert_ne!(tool.name, "outline", "ast must be disabled");
        }
    }

    /// AC1 (shadowing): local extension shadows global one of the same name.
    #[test]
    fn local_extension_shadows_global_same_name() {
        // global scope (scope 0): "ast" with tool "outline_v1"
        // local scope (scope 1): "ast" with tool "outline_v2"
        // Result: only "outline_v2" (local) is registered.
        let global_tmp = TempDir::new().unwrap();
        let local_tmp = TempDir::new().unwrap();

        let global_ast = r#"
name = "ast"
version = "0.1.0"
command = ["/nonexistent/ast-global"]
activation = "lazy"

[[tools]]
name = "outline_v1"
description = "Global outline"
schema_json = "{}"
"#;
        let local_ast = r#"
name = "ast"
version = "0.1.0"
command = ["/nonexistent/ast-local"]
activation = "lazy"

[[tools]]
name = "outline_v2"
description = "Local outline"
schema_json = "{}"
"#;
        write_manifest(global_tmp.path(), "ast", global_ast);
        write_manifest(local_tmp.path(), "ast", local_ast);

        let dirs = vec![global_tmp.path().to_owned(), local_tmp.path().to_owned()];
        let registry = super::load_extensions_into_registry(
            &dirs,
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &[],
            &ExtensionInitConfigMap::new(),
        );

        let tools = registry.declared_tools();
        assert_eq!(tools.len(), 1, "only local ast should be registered");
        assert_eq!(
            tools[0].1.name, "outline_v2",
            "local (higher-scope) extension must win"
        );
    }

    /// AC5 (malformed manifest skipped): good extensions still load despite malformed neighbor.
    #[test]
    fn malformed_manifest_skipped_others_load() {
        let tmp = TempDir::new().unwrap();
        // Good extension.
        let good_toml = r#"
name = "good"
version = "0.1.0"
command = ["/nonexistent/good"]
activation = "lazy"

[[tools]]
name = "do_thing"
description = "Does a thing"
schema_json = "{}"
"#;
        write_manifest(tmp.path(), "good", good_toml);
        // Malformed extension.
        let bad_dir = tmp.path().join("bad");
        std::fs::create_dir_all(&bad_dir).unwrap();
        std::fs::write(bad_dir.join("extension.toml"), "broken = = =").unwrap();

        let dirs = vec![tmp.path().to_owned()];
        let registry = super::load_extensions_into_registry(
            &dirs,
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &[],
            &ExtensionInitConfigMap::new(),
        );

        let tools = registry.declared_tools();
        assert_eq!(
            tools.len(),
            1,
            "good extension must load despite malformed sibling"
        );
        assert_eq!(tools[0].1.name, "do_thing");
    }

    const CAPTURE_WARNINGS_ROOT: &str = "TOWER_TEST_INVALID_DECLARATION_CAPTURE_WARNINGS_ROOT";

    fn tool_declaration(name: &str, description: &str, schema: &str) -> String {
        format!(
            "[[tools]]\nname = {name:?}\ndescription = {description:?}\nschema_json = {schema:?}\n"
        )
    }

    fn install_declaration_fixtures(root: &Path) -> Vec<(&'static str, ManifestValidationError)> {
        let duplicate = tool_declaration("duplicate_tool", "Duplicate", "{}");
        let cases = [
            (
                "a-empty-name",
                tool_declaration("", "Empty name", "{}"),
                ManifestValidationError::EmptyToolName,
            ),
            (
                "b-empty-description",
                tool_declaration("empty_description", "", "{}"),
                ManifestValidationError::EmptyToolDescription {
                    name: "empty_description".into(),
                },
            ),
            (
                "c-malformed-schema",
                tool_declaration(
                    "malformed_schema",
                    "Malformed schema",
                    "PRIVATE_SCHEMA_SENTINEL",
                ),
                ManifestValidationError::InvalidInputSchema {
                    name: "malformed_schema".into(),
                },
            ),
            (
                "d-non-object-schema",
                tool_declaration("non_object_schema", "Non-object schema", "[]"),
                ManifestValidationError::InvalidInputSchema {
                    name: "non_object_schema".into(),
                },
            ),
            (
                "e-duplicate-name",
                duplicate.repeat(2),
                ManifestValidationError::DuplicateToolName {
                    name: "duplicate_tool".into(),
                },
            ),
        ];
        let valid = minimal_manifest_toml("valid", "lazy")
            + &tool_declaration("valid_tool", "Valid tool", "{}");
        write_manifest(root, "z-valid", &valid);
        cases
            .into_iter()
            .map(|(dir, declarations, error)| {
                write_manifest(
                    root,
                    dir,
                    &(minimal_manifest_toml(dir, "lazy") + &declarations),
                );
                (dir, error)
            })
            .collect()
    }

    fn assert_declaration_error(
        error: &ManifestLoadError,
        manifest: &Path,
        expected: &ManifestValidationError,
    ) {
        let ManifestLoadError::InvalidDeclaration { path, source } = error else {
            panic!(
                "expected InvalidDeclaration for {}, got {error:?}",
                manifest.display()
            );
        };
        assert_eq!(path, manifest);
        assert_eq!(source, expected);
        assert_eq!(
            error.to_string(),
            format!("invalid declaration {}: {expected}", manifest.display())
        );
        let chained_source = std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<ManifestValidationError>());
        assert_eq!(chained_source, Some(expected));
    }

    fn capture_registration_warnings(root: &Path) -> String {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg(
                "adapters::extension::discovery::tests::invalid_tool_declarations_are_not_registered",
            )
            .arg("--exact")
            .arg("--nocapture")
            .env(CAPTURE_WARNINGS_ROOT, root)
            .output()
            .expect("warning-capture child test must run");
        assert!(
            output.status.success(),
            "warning-capture child failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        String::from_utf8(output.stderr).unwrap()
    }

    #[test]
    fn invalid_tool_declarations_are_not_registered() {
        if let Some(root) = std::env::var_os(CAPTURE_WARNINGS_ROOT) {
            let registry = super::load_extensions_into_registry(
                &[PathBuf::from(root)],
                make_host_deps(),
                std::time::Duration::from_secs(1),
                &[],
                &ExtensionInitConfigMap::new(),
            );
            let tools = registry.declared_tools();
            assert_eq!(tools.len(), 1);
            assert_eq!(tools[0].0.as_str(), "valid");
            assert_eq!(tools[0].1.name, "valid_tool");
            return;
        }

        let tmp = TempDir::new().unwrap();
        let cases = install_declaration_fixtures(tmp.path());
        let mut errors = Vec::new();
        let found = read_manifests_from_dir(tmp.path(), &mut errors);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.name, "valid");
        assert_eq!(errors.len(), cases.len());

        let mut expected_warnings = String::new();
        for ((dir, expected), (extension_dir, error)) in cases.iter().zip(&errors) {
            assert_eq!(extension_dir, &tmp.path().join(dir));
            let manifest = extension_dir.join("extension.toml");
            assert_declaration_error(error, &manifest, expected);
            expected_warnings.push_str(&format!(
                "tower: warning — skipping extension: invalid declaration {}: {expected}\n",
                manifest.display()
            ));
        }
        let captured_warnings = capture_registration_warnings(tmp.path());
        assert_eq!(captured_warnings, expected_warnings);
        assert!(!captured_warnings.contains("PRIVATE_SCHEMA_SENTINEL"));
        assert!(!captured_warnings.contains("schema_json"));
        assert!(!captured_warnings.contains("expected value"));
    }

    /// AC3: lazy+events extension is rejected (never registered).
    #[test]
    fn lazy_with_events_is_rejected_and_not_registered() {
        let tmp = TempDir::new().unwrap();
        let bad_toml = r#"
name = "bad_lazy"
version = "0.1.0"
command = ["/nonexistent/bad"]
activation = "lazy"

[[tools]]
name = "a_tool"
description = "A tool"
schema_json = "{}"

[events]
subscribe = ["event/fileChanged"]
"#;
        write_manifest(tmp.path(), "bad_lazy", bad_toml);

        let dirs = vec![tmp.path().to_owned()];
        let registry = super::load_extensions_into_registry(
            &dirs,
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &[],
            &ExtensionInitConfigMap::new(),
        );

        let tools = registry.declared_tools();
        assert!(
            tools.is_empty(),
            "lazy+events extension must not be registered: {tools:?}"
        );
    }

    /// Missing scope directory is silently skipped — registry is empty but no panic.
    #[test]
    fn missing_scope_dir_yields_empty_registry() {
        let dirs = vec![PathBuf::from("/nonexistent/extensions/dir")];
        let registry = super::load_extensions_into_registry(
            &dirs,
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &[],
            &ExtensionInitConfigMap::new(),
        );
        assert!(
            registry.declared_tools().is_empty(),
            "missing scope must yield empty registry"
        );
    }

    fn write_shell_script(path: &Path, body: &str) {
        std::fs::write(path, body).unwrap();
    }

    fn eager_manifest_toml(name: &str, script: &Path) -> String {
        format!(
            r#"name = "{name}"
version = "0.1.0"
command = ["/bin/sh", "{}"]
activation = "eager"

[[tools]]
name = "declared_before_spawn"
description = "Declared before spawn"
schema_json = "{{}}"
"#,
            script.display()
        )
    }

    #[test]
    fn discovery_tests_prove_debug_is_filtered_before_spawn_when_parsed_debug_config_is_empty() {
        let tmp = TempDir::new().unwrap();
        let script = tmp.path().join("debug-spawn-marker.sh");
        let marker = tmp.path().join("debug-was-spawned");
        write_shell_script(
            &script,
            &format!(
                "touch '{}'\nprintf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":0,\"result\":{{\"type\":\"Initialized\",\"data\":{{\"tools\":[],\"events\":[],\"capabilities\":[]}}}}}}'\n",
                marker.display()
            ),
        );
        write_manifest(tmp.path(), "debug", &eager_manifest_toml("debug", &script));

        let registry = super::load_extensions_into_registry(
            &[tmp.path().to_owned()],
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &[],
            &ExtensionInitConfigMap::new(),
        );

        assert!(
            !marker.exists(),
            "debug must be filtered before spawn when parsed debug config is empty"
        );
        assert!(
            registry.declared_tools().is_empty(),
            "debug tools must not be declared when parsed debug config is empty"
        );
    }

    #[test]
    fn extension_supervisor_new_and_sidecar_host_adapter_spawn_receive_per_extension_initialize_config_only_for_debug_extension()
     {
        let tmp = TempDir::new().unwrap();
        let debug_script = tmp.path().join("debug-requires-config.sh");
        write_shell_script(
            &debug_script,
            r#"read -r line
case "$line" in
  *'"extension_config"'*'"lldb-dap"'*) ;;
  *) printf '%s\n' '{"jsonrpc":"2.0","id":0,"error":{"code":-32602,"message":"debug initialize config missing"}}'; exit 0 ;;
esac
printf '%s\n' '{"jsonrpc":"2.0","id":0,"result":{"type":"Initialized","data":{"tools":[{"name":"debug_config_seen","description":"debug config seen","schema_json":"{}"}],"events":[],"capabilities":[]}}}'
"#,
        );
        let other_script = tmp.path().join("other-rejects-config.sh");
        write_shell_script(
            &other_script,
            r#"read -r line
case "$line" in
  *'"extension_config"'*) printf '%s\n' '{"jsonrpc":"2.0","id":0,"error":{"code":-32602,"message":"non-debug extension received config"}}'; exit 0 ;;
esac
printf '%s\n' '{"jsonrpc":"2.0","id":0,"result":{"type":"Initialized","data":{"tools":[{"name":"other_no_config","description":"other no config","schema_json":"{}"}],"events":[],"capabilities":[]}}}'
"#,
        );
        write_manifest(
            tmp.path(),
            "debug",
            &eager_manifest_toml("debug", &debug_script),
        );
        write_manifest(
            tmp.path(),
            "lsp",
            &eager_manifest_toml("lsp", &other_script),
        );
        let mut init_configs = ExtensionInitConfigMap::new();
        init_configs.insert(
            "debug".to_owned(),
            serde_json::json!({"languages": {"rust": {"command": "lldb-dap"}}}),
        );

        let registry = super::load_extensions_into_registry(
            &[tmp.path().to_owned()],
            make_host_deps(),
            std::time::Duration::from_secs(1),
            &[],
            &init_configs,
        );

        let tool_names = registry
            .declared_tools()
            .into_iter()
            .map(|(_, tool)| tool.name)
            .collect::<Vec<_>>();
        assert!(
            tool_names.iter().any(|name| name == "debug_config_seen"),
            "debug extension must receive its initialize config; got {tool_names:?}"
        );
        assert!(
            tool_names.iter().any(|name| name == "other_no_config"),
            "non-debug extensions must receive None for initialize config; got {tool_names:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn lsp_initialization_payload_is_forwarded_only_to_the_lsp_extension() {
        for activation in ["eager", "lazy"] {
            let tmp = TempDir::new().unwrap();
            let lsp_capture = tmp.path().join(format!("lsp-{activation}.json"));
            let other_capture = tmp.path().join(format!("other-{activation}.json"));
            for (name, capture) in [("lsp", &lsp_capture), ("other", &other_capture)] {
                let script = tmp.path().join(format!("{name}-{activation}.sh"));
                write_shell_script(
                    &script,
                    &format!(
                        "read -r line\nprintf '%s' \"$line\" > '{}'\nprintf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":0,\"result\":{{\"type\":\"Initialized\",\"data\":{{\"tools\":[{{\"name\":\"{name}_{activation}_probe\",\"description\":\"probe\",\"schema_json\":\"{{}}\"}}],\"events\":[],\"capabilities\":[]}}}}}}'\nwhile read -r request; do\n  case \"$request\" in\n    *'\"method\":\"invokeTool\"'*) printf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"type\":\"ToolResult\",\"data\":{{\"ok\":true}}}}}}' ;;\n    *'\"method\":\"shutdown\"'*) printf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"type\":\"ShutdownAck\"}}}}'; exit 0 ;;\n  esac\ndone\n",
                        capture.display()
                    ),
                );
                write_manifest(
                    tmp.path(),
                    name,
                    &format!(
                        "name = \"{name}\"\nversion = \"0.1.0\"\ncommand = [\"/bin/sh\", \"{}\"]\nactivation = \"{activation}\"\n\n[[tools]]\nname = \"{name}_{activation}_probe\"\ndescription = \"probe\"\nschema_json = \"{{}}\"\n",
                        script.display()
                    ),
                );
            }
            let expected = serde_json::json!({
                "servers": {"rust": {"command": "rust-analyzer", "extensions": ["rs"], "args": []}},
                "idle_timeout_secs": 45,
                "diagnostics_timeout_secs": 4,
            });
            let init_configs = ExtensionInitConfigMap::from([("lsp".to_owned(), expected.clone())]);
            let registry = super::load_extensions_into_registry(
                &[tmp.path().to_owned()],
                make_host_deps(),
                Duration::from_secs(5),
                &[],
                &init_configs,
            );
            if activation == "lazy" {
                registry
                    .invoke(
                        "lsp_lazy_probe",
                        serde_json::json!({}),
                        &crate::domain::NeverCancelled,
                    )
                    .expect("lazy LSP extension starts");
                registry
                    .invoke(
                        "other_lazy_probe",
                        serde_json::json!({}),
                        &crate::domain::NeverCancelled,
                    )
                    .expect("lazy unrelated extension starts");
            }

            let lsp_initialize: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(&lsp_capture).expect("LSP initialize captured"),
            )
            .unwrap();
            let other_initialize: serde_json::Value = serde_json::from_str(
                &std::fs::read_to_string(&other_capture).expect("other initialize captured"),
            )
            .unwrap();
            assert_eq!(lsp_initialize["params"]["extension_config"], expected);
            assert!(
                other_initialize["params"].get("extension_config").is_none(),
                "unrelated extension received LSP config: {other_initialize}"
            );
        }
    }

    #[cfg(unix)]
    const LINKED_WARNING_CAPTURE_ROOT: &str = "TOWER_TEST_LINKED_WARNING_CAPTURE_ROOT";
    #[cfg(unix)]
    const LINKED_CANCELLATION_CAPTURE_ROOT: &str = "TOWER_TEST_LINKED_CANCELLATION_CAPTURE_ROOT";

    #[cfg(unix)]
    fn linked_manifest(name: &str, tool: &str, activation: &str, command: &str) -> String {
        format!(
            "protocol_version = 1\nname = {name:?}\nversion = \"0.1.0\"\ncommand = [{command:?}]\nactivation = {activation:?}\n\n[[tools]]\nname = {tool:?}\ndescription = \"linked fixture tool\"\nschema_json = \"{{}}\"\n"
        )
    }

    #[cfg(unix)]
    fn write_linked_package(root: &Path, name: &str, tool: &str, activation: &str, script: &str) {
        use std::os::unix::fs::PermissionsExt;

        std::fs::create_dir_all(root).unwrap();
        std::fs::write(
            root.join("extension.toml"),
            linked_manifest(name, tool, activation, "sidecar"),
        )
        .unwrap();
        let executable = root.join("sidecar");
        std::fs::write(&executable, script).unwrap();
        let mut permissions = std::fs::metadata(&executable).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(executable, permissions).unwrap();
    }

    #[cfg(unix)]
    fn installed_manifest(name: &str, tool: &str) -> String {
        minimal_manifest_toml(name, "lazy")
            + &tool_declaration(tool, "installed fixture tool", "{}")
    }

    #[cfg(unix)]
    fn load_linked_for_test(
        dirs: &[PathBuf],
        linked_roots: &[PathBuf],
        disabled: &[String],
        cancelled: Option<&std::sync::atomic::AtomicBool>,
    ) -> Vec<(
        String,
        PathBuf,
        Box<dyn crate::domain::extension_host::ExtensionInstance>,
    )> {
        let mut registered = Vec::new();
        super::load_extensions_with_register_cancellable(
            dirs,
            linked_roots,
            make_host_deps(),
            Duration::from_secs(2),
            disabled,
            &ExtensionInitConfigMap::new(),
            cancelled,
            |instance, name, root| {
                registered.push((name.to_owned(), root.to_path_buf(), instance));
            },
        );
        registered
    }

    #[cfg(unix)]
    #[test]
    fn valid_linked_package_is_loaded_without_changing_installed_discovery() {
        let fixture = TempDir::new().unwrap();
        let installed = fixture.path().join("installed");
        write_manifest(
            &installed,
            "installed",
            &installed_manifest("installed", "installed_tool"),
        );

        let links = fixture.path().join("links");
        let first = links.join("first");
        let second = links.join("second");
        let unlisted_sibling = links.join("unlisted-sibling");
        for (root, name, tool) in [
            (&first, "first", "first_tool"),
            (&second, "second", "second_tool"),
            (&unlisted_sibling, "unlisted", "unlisted_tool"),
        ] {
            write_linked_package(root, name, tool, "lazy", "#!/bin/sh\nexit 0\n");
        }

        let registered = load_linked_for_test(
            std::slice::from_ref(&installed),
            &[second.clone(), first.clone()],
            &[],
            None,
        );
        let observed = registered
            .iter()
            .map(|(name, root, _)| (name.as_str(), root.as_path()))
            .collect::<Vec<_>>();

        assert_eq!(
            observed,
            vec![
                ("installed", installed.join("installed").as_path()),
                ("second", second.canonicalize().unwrap().as_path()),
                ("first", first.canonicalize().unwrap().as_path()),
            ]
        );
        assert!(
            registered.iter().all(|(name, _, _)| name != "unlisted"),
            "linked discovery must not scan siblings of configured package roots"
        );
    }

    #[cfg(unix)]
    fn invalid_link_roots(base: &Path) -> Vec<PathBuf> {
        let mut explicit_dot = base.as_os_str().to_os_string();
        explicit_dot.push("/./valid-contained");
        vec![
            PathBuf::from("PRIVATE_RELATIVE_LINK_SENTINEL"),
            PathBuf::from(explicit_dot),
            base.join("PRIVATE_MISSING_ROOT_SENTINEL"),
            base.join("dangling-root-link"),
            base.join("root-alias"),
            base.join("not-a-directory"),
            base.join("missing-manifest"),
            base.join("missing-executable"),
            base.join("dangling-executable"),
            base.join("manifest-escape"),
            base.join("absolute-executable"),
            base.join("traversing-executable"),
            base.join("escaping-executable"),
            base.join("valid-contained"),
            base.join("malformed-manifest"),
            base.join("identity-conflict"),
            base.join("tool-conflict"),
            base.join("valid-sibling"),
            base.join("earlier-link-conflict"),
        ]
    }

    #[cfg(unix)]
    fn install_invalid_link_fixtures(base: &Path) -> PathBuf {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let installed = base.join("installed");
        write_manifest(
            &installed,
            "installed",
            &installed_manifest("installed", "installed_tool"),
        );
        write_manifest(&installed, "ast", &installed_manifest("ast", "get_outline"));

        let contained = base.join("valid-contained");
        std::fs::create_dir_all(&contained).unwrap();
        std::fs::write(
            contained.join("extension.toml"),
            linked_manifest("contained", "contained_tool", "lazy", "sidecar"),
        )
        .unwrap();
        let real_executable = contained.join("real-sidecar");
        std::fs::write(&real_executable, "#!/bin/sh\nexit 0\n").unwrap();
        let mut permissions = std::fs::metadata(&real_executable).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&real_executable, permissions).unwrap();
        symlink("real-sidecar", contained.join("sidecar")).unwrap();

        symlink(
            base.join("PRIVATE_DANGLING_TARGET"),
            base.join("dangling-root-link"),
        )
        .unwrap();
        symlink(&contained, base.join("root-alias")).unwrap();
        std::fs::write(base.join("not-a-directory"), "not a directory").unwrap();
        std::fs::create_dir(base.join("missing-manifest")).unwrap();

        let missing_executable = base.join("missing-executable");
        std::fs::create_dir(&missing_executable).unwrap();
        std::fs::write(
            missing_executable.join("extension.toml"),
            linked_manifest("missing_executable", "missing_tool", "lazy", "sidecar"),
        )
        .unwrap();

        let dangling_executable = base.join("dangling-executable");
        std::fs::create_dir(&dangling_executable).unwrap();
        std::fs::write(
            dangling_executable.join("extension.toml"),
            linked_manifest("dangling_executable", "dangling_tool", "lazy", "sidecar"),
        )
        .unwrap();
        symlink(
            base.join("PRIVATE_DANGLING_EXECUTABLE_TARGET"),
            dangling_executable.join("sidecar"),
        )
        .unwrap();

        let manifest_escape = base.join("manifest-escape");
        std::fs::create_dir(&manifest_escape).unwrap();
        let escaped_manifest = base.join("PRIVATE_ESCAPED_MANIFEST.toml");
        std::fs::write(
            &escaped_manifest,
            linked_manifest("escaped_manifest", "escaped_tool", "lazy", "sidecar"),
        )
        .unwrap();
        symlink(&escaped_manifest, manifest_escape.join("extension.toml")).unwrap();

        for (directory, name, command) in [
            ("absolute-executable", "absolute", "/bin/sh"),
            ("traversing-executable", "traversing", "../outside-sidecar"),
        ] {
            let root = base.join(directory);
            std::fs::create_dir(&root).unwrap();
            std::fs::write(
                root.join("extension.toml"),
                linked_manifest(name, "unsafe_tool", "lazy", command),
            )
            .unwrap();
        }

        let outside = base.join("PRIVATE_OUTSIDE_EXECUTABLE_SENTINEL");
        std::fs::write(&outside, "#!/bin/sh\nexit 0\n").unwrap();
        let mut permissions = std::fs::metadata(&outside).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&outside, permissions).unwrap();
        let escaping = base.join("escaping-executable");
        std::fs::create_dir(&escaping).unwrap();
        std::fs::write(
            escaping.join("extension.toml"),
            linked_manifest("escaping", "escaping_tool", "lazy", "sidecar"),
        )
        .unwrap();
        symlink(&outside, escaping.join("sidecar")).unwrap();

        let malformed = base.join("malformed-manifest");
        std::fs::create_dir(&malformed).unwrap();
        std::fs::write(
            malformed.join("extension.toml"),
            "PRIVATE_MANIFEST_SENTINEL = = =",
        )
        .unwrap();

        write_linked_package(
            &base.join("identity-conflict"),
            "installed",
            "other_tool",
            "lazy",
            "#!/bin/sh\nexit 0\n",
        );
        write_linked_package(
            &base.join("tool-conflict"),
            "ast_get",
            "outline",
            "lazy",
            "#!/bin/sh\nexit 0\n",
        );
        write_linked_package(
            &base.join("valid-sibling"),
            "survivor",
            "survivor_tool",
            "lazy",
            "#!/bin/sh\nexit 0\n",
        );
        write_linked_package(
            &base.join("earlier-link-conflict"),
            "survivor",
            "later_tool",
            "lazy",
            "#!/bin/sh\nexit 0\n",
        );
        installed
    }

    #[cfg(unix)]
    #[test]
    fn invalid_linked_package_is_isolated_without_changing_installed_discovery() {
        if let Some(base) = std::env::var_os(LINKED_WARNING_CAPTURE_ROOT) {
            let base = PathBuf::from(base);
            let installed = base.join("installed");
            let registered = load_linked_for_test(
                std::slice::from_ref(&installed),
                &invalid_link_roots(&base),
                &[],
                None,
            );
            let names = registered
                .iter()
                .map(|(name, _, _)| name.as_str())
                .collect::<Vec<_>>();
            assert!(names.contains(&"installed"));
            assert!(names.contains(&"ast"));
            assert!(names.contains(&"contained"));
            assert!(names.contains(&"survivor"));
            return;
        }

        let fixture = TempDir::new().unwrap();
        let installed = install_invalid_link_fixtures(fixture.path());
        let roots = invalid_link_roots(fixture.path());
        let canonical_contained = fixture
            .path()
            .join("valid-contained")
            .canonicalize()
            .unwrap();
        assert_eq!(
            roots[1].components().collect::<Vec<_>>(),
            canonical_contained.components().collect::<Vec<_>>()
        );
        assert_ne!(roots[1].as_os_str(), canonical_contained.as_os_str());
        assert_ne!(
            roots[4].as_os_str(),
            roots[4].canonicalize().unwrap().as_os_str()
        );

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg(
                "adapters::extension::discovery::tests::invalid_linked_package_is_isolated_without_changing_installed_discovery",
            )
            .arg("--exact")
            .arg("--nocapture")
            .env(LINKED_WARNING_CAPTURE_ROOT, fixture.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "linked-warning child failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );

        let expected = [
            (0, "unsafe-path"),
            (1, "unsafe-path"),
            (2, "stale-path"),
            (3, "stale-path"),
            (4, "unsafe-path"),
            (5, "stale-path"),
            (6, "invalid-package"),
            (7, "invalid-package"),
            (8, "invalid-package"),
            (9, "unsafe-path"),
            (10, "unsafe-path"),
            (11, "unsafe-path"),
            (12, "unsafe-path"),
            (14, "invalid-package"),
            (15, "identity-conflict"),
            (16, "tool-conflict"),
            (18, "identity-conflict"),
        ]
        .into_iter()
        .map(|(index, code)| {
            format!("tower: warning — skipping linked extension entry {index} [{code}]\n")
        })
        .collect::<String>();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(stderr, expected);
        for secret in [
            "PRIVATE_RELATIVE_LINK_SENTINEL",
            "PRIVATE_MISSING_ROOT_SENTINEL",
            "PRIVATE_DANGLING_TARGET",
            "PRIVATE_DANGLING_EXECUTABLE_TARGET",
            "PRIVATE_ESCAPED_MANIFEST",
            "PRIVATE_OUTSIDE_EXECUTABLE_SENTINEL",
            "PRIVATE_MANIFEST_SENTINEL",
            installed.to_str().unwrap(),
        ] {
            assert!(
                !stderr.contains(secret),
                "warning leaked {secret:?}: {stderr}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn installed_winners_and_explicit_overrides_take_priority_over_links() {
        let fixture = TempDir::new().unwrap();
        let installed = fixture.path().join("installed");
        write_manifest(
            &installed,
            "ast",
            &installed_manifest("ast", "installed_outline"),
        );
        let conflicting_link = fixture.path().join("linked-ast");
        write_linked_package(
            &conflicting_link,
            "ast",
            "linked_outline",
            "lazy",
            "#!/bin/sh\nexit 0\n",
        );
        let independent_link = fixture.path().join("linked-independent");
        write_linked_package(
            &independent_link,
            "linked",
            "linked_tool",
            "lazy",
            "#!/bin/sh\nexit 0\n",
        );

        let installed_first = load_linked_for_test(
            std::slice::from_ref(&installed),
            &[conflicting_link, independent_link.clone()],
            &[],
            None,
        );
        let tools = installed_first
            .iter()
            .flat_map(|(_, _, instance)| {
                instance
                    .manifest()
                    .tools
                    .iter()
                    .map(|tool| tool.name.as_str())
            })
            .collect::<Vec<_>>();
        assert!(tools.contains(&"installed_outline"));
        assert!(tools.contains(&"linked_tool"));
        assert!(!tools.contains(&"linked_outline"));

        let workspace = fixture.path().join("workspace");
        std::fs::create_dir(&workspace).unwrap();
        let cli = fixture.path().join("cli-override");
        let env = fixture.path().join("env-override");
        write_manifest(&cli, "cli", &installed_manifest("cli", "cli_tool"));
        write_manifest(&env, "env", &installed_manifest("env", "env_tool"));

        for (cli_arg, env_var, dirs, expected) in [
            (
                Some(cli.to_str().unwrap()),
                Some(env.to_str().unwrap()),
                resolve_extension_dirs(
                    Some(cli.to_str().unwrap()),
                    Some(env.to_str().unwrap()),
                    Some(installed.clone()),
                    &workspace,
                ),
                "cli",
            ),
            (
                None,
                Some(env.to_str().unwrap()),
                resolve_extension_dirs(
                    None,
                    Some(env.to_str().unwrap()),
                    Some(installed),
                    &workspace,
                ),
                "env",
            ),
        ] {
            let selected_links =
                crate::adapters::daemon::engine::linked_roots_for_extension_discovery(
                    cli_arg,
                    env_var,
                    std::slice::from_ref(&independent_link),
                );
            assert!(
                selected_links.is_empty(),
                "explicit override must suppress configured links"
            );
            let registered = load_linked_for_test(&dirs, selected_links, &[], None);
            assert_eq!(
                registered
                    .iter()
                    .map(|(name, _, _)| name.as_str())
                    .collect::<Vec<_>>(),
                vec![expected],
                "explicit directory overrides must replace defaults and linked roots"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn linked_packages_obey_disabled_names_and_cancellation_before_registration() {
        if let Some(base) = std::env::var_os(LINKED_CANCELLATION_CAPTURE_ROOT) {
            let base = PathBuf::from(base);
            let disabled = load_linked_for_test(
                &[],
                &[base.join("reserved-first"), base.join("reserved-second")],
                &["reserved".to_owned()],
                None,
            );
            assert!(disabled.is_empty());

            let cancelled = std::sync::atomic::AtomicBool::new(true);
            let registered = load_linked_for_test(
                &[],
                &[base.join("PRIVATE_CANCELLED_LOADER_SENTINEL")],
                &[],
                Some(&cancelled),
            );
            assert!(registered.is_empty());

            let cancelled = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let cancellation_signal = std::sync::Arc::clone(&cancelled);
            let initialization_started = base.join("initialization-started");
            let initialization_release = base.join("initialization-release");
            let cancellation_thread = std::thread::spawn(move || {
                while !initialization_started.exists() {
                    std::thread::yield_now();
                }
                cancellation_signal.store(true, std::sync::atomic::Ordering::Release);
                std::fs::write(initialization_release, []).unwrap();
            });
            let registered = load_linked_for_test(
                &[],
                &[base.join("cancel-during-initialize")],
                &[],
                Some(cancelled.as_ref()),
            );
            cancellation_thread.join().unwrap();
            assert!(
                registered.is_empty(),
                "an eager linked extension must not register after cancellation during initialize"
            );
            assert!(
                base.join("cancelled-instance-shutdown").exists(),
                "the initialized sidecar must be shut down when cancellation wins"
            );
            return;
        }

        let fixture = TempDir::new().unwrap();
        for directory in ["reserved-first", "reserved-second"] {
            write_linked_package(
                &fixture.path().join(directory),
                "reserved",
                directory,
                "lazy",
                "#!/bin/sh\nexit 0\n",
            );
        }
        let cancellation_script = format!(
            r#"#!/bin/sh
touch '{}'
while ! test -f '{}'; do sleep 0.01; done
read -r initialize
printf '%s\n' '{{"jsonrpc":"2.0","id":0,"result":{{"type":"Initialized","data":{{"tools":[{{"name":"cancel_probe","description":"probe","schema_json":"{{}}"}}],"events":[],"capabilities":[]}}}}}}'
read -r shutdown
touch '{}'
"#,
            fixture.path().join("initialization-started").display(),
            fixture.path().join("initialization-release").display(),
            fixture.path().join("cancelled-instance-shutdown").display(),
        );
        write_linked_package(
            &fixture.path().join("cancel-during-initialize"),
            "cancel_during_initialize",
            "cancel_probe",
            "eager",
            &cancellation_script,
        );
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg(
                "adapters::extension::discovery::tests::linked_packages_obey_disabled_names_and_cancellation_before_registration",
            )
            .arg("--exact")
            .arg("--nocapture")
            .env(LINKED_CANCELLATION_CAPTURE_ROOT, fixture.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "disabled/cancellation child failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(
            stderr,
            "tower: info — extension 'reserved' disabled by [extensions] disabled\n\
             tower: warning — skipping linked extension entry 1 [identity-conflict]\n"
        );
        assert!(!stderr.contains("PRIVATE_CANCELLED_LOADER_SENTINEL"));
    }

    #[cfg(unix)]
    #[test]
    fn linked_packages_use_existing_eager_and_lazy_supervision_paths() {
        let fixture = TempDir::new().unwrap();
        let eager_trace = fixture.path().join("eager-trace");
        let lazy_trace = fixture.path().join("lazy-trace");
        let restart_count = fixture.path().join("restart-count");

        let eager_script = format!(
            r#"#!/bin/sh
printf '%s\n' spawned >> '{}'
read -r initialize
printf '%s\n' initialized >> '{}'
printf '%s\n' '{{"jsonrpc":"2.0","id":0,"result":{{"type":"Initialized","data":{{"tools":[{{"name":"eager_probe","description":"probe","schema_json":"{{}}"}}],"events":[],"capabilities":[]}}}}}}'
while read -r request; do
  case "$request" in
    *'"method":"invokeTool"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"type":"ToolResult","data":{{"kind":"eager"}}}}}}' ;;
    *'"method":"shutdown"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"type":"ShutdownAck"}}}}'; exit 0 ;;
  esac
done
"#,
            eager_trace.display(),
            eager_trace.display()
        );
        let lazy_script = format!(
            r#"#!/bin/sh
printf '%s\n' spawned >> '{}'
read -r initialize
printf '%s\n' initialized >> '{}'
printf '%s\n' '{{"jsonrpc":"2.0","id":0,"result":{{"type":"Initialized","data":{{"tools":[{{"name":"lazy_probe","description":"probe","schema_json":"{{}}"}}],"events":[],"capabilities":[]}}}}}}'
while read -r request; do
  case "$request" in
    *'"method":"invokeTool"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"type":"ToolResult","data":{{"kind":"lazy"}}}}}}' ;;
    *'"method":"shutdown"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"type":"ShutdownAck"}}}}'; exit 0 ;;
  esac
done
"#,
            lazy_trace.display(),
            lazy_trace.display()
        );
        let restart_script = format!(
            r#"#!/bin/sh
count=0
if test -f '{}'; then count=$(cat '{}'); fi
count=$((count + 1))
printf '%s' "$count" > '{}'
read -r initialize
printf '%s\n' '{{"jsonrpc":"2.0","id":0,"result":{{"type":"Initialized","data":{{"tools":[{{"name":"restart_probe","description":"probe","schema_json":"{{}}"}}],"events":[],"capabilities":[]}}}}}}'
while read -r request; do
  case "$request" in
    *'"method":"invokeTool"'*)
      if test "$count" -eq 1; then exit 1; fi
      printf '%s\n' '{{"jsonrpc":"2.0","id":1,"result":{{"type":"ToolResult","data":{{"generation":2}}}}}}'
      ;;
    *'"method":"shutdown"'*) printf '%s\n' '{{"jsonrpc":"2.0","id":2,"result":{{"type":"ShutdownAck"}}}}'; exit 0 ;;
  esac
done
"#,
            restart_count.display(),
            restart_count.display(),
            restart_count.display()
        );

        let eager = fixture.path().join("eager");
        let lazy = fixture.path().join("lazy");
        let restart = fixture.path().join("restart");
        write_linked_package(&eager, "eager", "eager_probe", "eager", &eager_script);
        write_linked_package(&lazy, "lazy", "lazy_probe", "lazy", &lazy_script);
        write_linked_package(
            &restart,
            "restart",
            "restart_probe",
            "lazy",
            &restart_script,
        );

        let mut registry = crate::domain::extension_host::ExtensionRegistry::new();
        super::load_extensions_with_register_cancellable(
            &[],
            &[eager, lazy, restart],
            make_host_deps(),
            Duration::from_secs(2),
            &[],
            &ExtensionInitConfigMap::new(),
            None,
            |instance, _, _| registry.register(instance).unwrap(),
        );

        assert_eq!(
            std::fs::read_to_string(&eager_trace).unwrap(),
            "spawned\ninitialized\n"
        );
        assert!(
            !lazy_trace.exists(),
            "lazy package spawned during discovery"
        );
        assert!(
            !restart_count.exists(),
            "lazy supervisor spawned during discovery"
        );
        let declared = registry
            .declared_tools()
            .into_iter()
            .map(|(_, tool)| tool.name)
            .collect::<Vec<_>>();
        assert_eq!(declared, vec!["eager_probe", "lazy_probe", "restart_probe"]);
        assert_eq!(
            registry
                .invoke(
                    "eager_probe",
                    serde_json::json!({}),
                    &crate::domain::NeverCancelled,
                )
                .unwrap(),
            serde_json::json!({"kind": "eager"})
        );
        assert_eq!(
            registry
                .invoke(
                    "lazy_probe",
                    serde_json::json!({}),
                    &crate::domain::NeverCancelled,
                )
                .unwrap(),
            serde_json::json!({"kind": "lazy"})
        );
        assert_eq!(
            std::fs::read_to_string(&lazy_trace).unwrap(),
            "spawned\ninitialized\n"
        );

        assert!(
            registry
                .invoke(
                    "restart_probe",
                    serde_json::json!({}),
                    &crate::domain::NeverCancelled,
                )
                .is_err()
        );
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(
            registry
                .invoke(
                    "restart_probe",
                    serde_json::json!({}),
                    &crate::domain::NeverCancelled,
                )
                .unwrap(),
            serde_json::json!({"generation": 2})
        );
        assert_eq!(std::fs::read_to_string(restart_count).unwrap(), "2");
    }

    // ── resolve_command_paths helper ──────────────────────────────────────────

    #[test]
    fn relative_command_with_dir_component_is_resolved() {
        use super::resolve_command_paths;
        let manifest = ExtensionManifest {
            name: "test".to_owned(),
            version: "0.1.0".to_owned(),
            command: vec!["./test-bin".to_owned()],
            activation: Activation::Lazy,
            tools: vec![],
            events: EventsSection::default(),
            capabilities: CapabilitiesSection::default(),
        };
        let ext_dir = Path::new("/ws/.tower/extensions/test");
        let resolved = resolve_command_paths(manifest, ext_dir);
        assert_eq!(
            resolved.command[0], "/ws/.tower/extensions/test/test-bin",
            "relative command must be resolved against ext_dir"
        );
    }

    #[test]
    fn absolute_command_is_unchanged() {
        use super::resolve_command_paths;
        let manifest = ExtensionManifest {
            name: "test".to_owned(),
            version: "0.1.0".to_owned(),
            command: vec!["/usr/bin/my-ext".to_owned()],
            activation: Activation::Lazy,
            tools: vec![],
            events: EventsSection::default(),
            capabilities: CapabilitiesSection::default(),
        };
        let ext_dir = Path::new("/ws/.tower/extensions/test");
        let resolved = resolve_command_paths(manifest, ext_dir);
        assert_eq!(resolved.command[0], "/usr/bin/my-ext");
    }

    /// A bare binary name (no separator) is the extension's own sidecar binary
    /// shipped alongside its manifest, so it MUST resolve relative to the
    /// extension directory — not be left as a $PATH lookup. Regression: shipped
    /// `extension.toml` files use bare names (e.g. `ast_extension`) and failed to
    /// spawn ("No such file or directory") when bare names were not resolved.
    #[test]
    fn bare_executable_name_is_resolved_to_ext_dir() {
        use super::resolve_command_paths;
        let manifest = ExtensionManifest {
            name: "test".to_owned(),
            version: "0.1.0".to_owned(),
            command: vec!["ast_extension".to_owned()],
            activation: Activation::Eager,
            tools: vec![],
            events: EventsSection::default(),
            capabilities: CapabilitiesSection::default(),
        };
        let ext_dir = Path::new("/ws/.tower/extensions/ast");
        let resolved = resolve_command_paths(manifest, ext_dir);
        assert_eq!(
            resolved.command[0], "/ws/.tower/extensions/ast/ast_extension",
            "a bare sidecar binary name must resolve relative to the extension dir"
        );
    }

    /// Guard against the class of bug where a shipped `extension.toml` is not
    /// itself discovery-valid (the e2e suites build manifests in code and bypass
    /// the real files). Asserts each reference manifest parses and — per spec 25
    /// AC3 — declares `eager` activation whenever it subscribes to events.
    #[test]
    fn shipped_reference_manifests_are_discovery_valid() {
        let ws = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("workspace root");
        let exts_dir = ws.join("extensions");
        for name in ["ast", "fmt", "hello", "lsp"] {
            let path = exts_dir.join(name).join("extension.toml");
            let contents = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
            let manifest: ExtensionManifest = toml::from_str(&contents)
                .unwrap_or_else(|e| panic!("parse {}: {e}", path.display()));
            assert!(!manifest.command.is_empty(), "{name}: empty command");
            if !manifest.events.subscribe.is_empty() {
                assert!(
                    matches!(manifest.activation, Activation::Eager),
                    "{name}: subscribes to events {:?} but activation is {:?} — \
                     event subscribers must be eager (spec 25 AC3)",
                    manifest.events.subscribe,
                    manifest.activation
                );
            }
        }
    }
}
