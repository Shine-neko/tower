//! `ExtensionMergedRegistry` — unified tool surface for native + sidecar extension tools
//! (spec 28).
//!
//! # Wireframe
//!
//! ```text
//!  ExtensionMergedRegistry
//!    native:    NativeToolRegistry              (spec 10b)
//!    extension: Arc<RwLock<ExtensionRegistry>>  (declared_tools(), spec 22)
//!
//!  list()  → native.list() ++ manifest-declared extension tools
//!  call(name, args):
//!    native name?    → native.call(name, args, cancellation)
//!    extension name? → extension_registry.invoke(bare_tool_name, args, cancellation)
//!                          InvokeError → ToolError (fault mapping)
//! ```
//!
//! # Namespace (EV1 / U2)
//!
//! Extension tools normally use `"tower_<extension_name>_<tool_name>"`. The
//! semantic-context extension retains manifest ownership while exposing its
//! established `tower_semantic_*` public names. The `tower_` prefix reserves the
//! host namespace; no extension may be named `"tower"`.
//!
//! # Fault mapping
//!
//! [`InvokeError`] from `ExtensionRegistry::invoke` is mapped to `ToolError`:
//!
//! | `InvokeError` variant | `ToolError` variant      | JSON-RPC code |
//! |-----------------------|--------------------------|---------------|
//! | `ToolNotFound`        | `NotFound`               | -32001        |
//! | `Fault(_)`            | `ExecutionFailed`        | -32603        |
//!
//! # Safety
//!
//! No unsafe code. `#[forbid(unsafe_code)]` is active on this module.

#![forbid(unsafe_code)]

use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde_json::Value as JsonValue;

use crate::adapters::daemon::engine::EarlyDaemonContext;
use crate::adapters::daemon::{
    CapabilityDependency, CapabilityReadiness, DaemonLifecycle, ExtensionDependencyPolicy,
    ReadinessController, ReadinessSnapshot, ReadinessWaitError, StartupPhase,
};
use crate::adapters::mcp::native_tools::{EngineState, NativeToolRegistry};
use crate::adapters::mcp::registry::{DispatchReadiness, ToolRegistry};
use crate::adapters::mcp::tool_catalog::{
    ExtensionToolCandidate, PublicToolProjection, owns_shortened_public_name,
    project_public_tool_projection, project_public_tools, public_extension_tool_name,
};
use crate::adapters::mcp::types::{
    CapabilityInitializationFailed, CapabilityStopping, CapabilityUnavailable,
    InitializationPending, capability_initialization_failed_error, capability_stopping_error,
    capability_unavailable_error, initialization_pending_error,
};
use crate::adapters::mcp::types::{ToolDesc, ToolError};
use crate::adapters::watcher::RenameCoordinator;
use crate::domain::extension_host::{ExtensionRegistry, InvokeError};

const CATCH_UP_FENCE_TOOL: &str = "_tower_catch_up_fence";

// ── ExtensionMergedRegistry ───────────────────────────────────────────────────

/// A [`ToolRegistry`] that unifies native `tower_*` tools (spec 10b) with tools
/// declared by loaded sidecar extensions (spec 22/23), namespaced as
/// `"tower_<extension_name>_<tool_name>"`.
///
/// # Replacement policy
///
/// This registry replaces the WASM-backed `MergedRegistry` in `main.rs` as of
/// spec 28. The old `MergedRegistry` continues to exist (deleted in spec 29)
/// but is no longer wired into the serving path.
///
/// # No-extensions path (UN1)
///
/// When no extensions are registered, `list()` returns only the native tools
/// and `call()` returns `ToolError::NotFound` for any non-native tool name.
///
/// # Examples
///
/// ```rust,ignore
/// use std::sync::{Arc, RwLock};
/// use core_engine::adapters::mcp::extension_merged_registry::ExtensionMergedRegistry;
/// use core_engine::domain::extension_host::ExtensionRegistry;
///
/// let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
/// let merged = ExtensionMergedRegistry::new(engine_state, ext_registry);
/// let tools = merged.list();
/// // tools contains native tower_* tools plus any extension tools.
/// ```
pub struct ExtensionMergedRegistry {
    native: NativeToolRegistry,
    extension_host: Arc<RwLock<ExtensionRegistry>>,
    readiness: Option<ReadinessGate>,
}

#[derive(Clone)]
struct ReadinessGate {
    controller: Arc<ReadinessController>,
    dependency_policy: Arc<ExtensionDependencyPolicy>,
    preparation_timeout: Option<Duration>,
}

pub struct ReadinessAwareRegistry {
    context: Arc<EarlyDaemonContext>,
}

impl ReadinessAwareRegistry {
    pub fn new(context: Arc<EarlyDaemonContext>) -> Self {
        Self { context }
    }
}

impl ReadinessAwareRegistry {
    /// Where an unlisted public name stands across the whole daemon startup:
    /// workspace preparation, extension discovery, then capability catch-up.
    fn call_readiness(context: &EarlyDaemonContext, name: &str) -> CallReadiness {
        let readiness = context.readiness();
        let snapshot = readiness.snapshot();
        let Some(prepared) = context.prepared_if_available() else {
            // No extension is loaded before the workspace is prepared: the call
            // shares the daemon's preparation deadline and terminal states.
            let workspace = CapabilityDependency::Workspace;
            if snapshot.lifecycle == DaemonLifecycle::Stopping {
                return CallReadiness::Fail(map_workspace_wait_error(
                    ReadinessWaitError::Stopping {
                        dependency: workspace,
                    },
                ));
            }
            return match snapshot.workspace {
                CapabilityReadiness::Preparing { phase } => {
                    CallReadiness::pending(workspace, phase, name, None)
                        .until(context.preparation_deadline())
                }
                CapabilityReadiness::Failed { failure_class }
                | CapabilityReadiness::Degraded { failure_class } => {
                    CallReadiness::Fail(map_workspace_wait_error(ReadinessWaitError::Failed {
                        dependency: workspace,
                        failure_class,
                    }))
                }
                CapabilityReadiness::Stopping => {
                    CallReadiness::Fail(map_workspace_wait_error(ReadinessWaitError::Stopping {
                        dependency: workspace,
                    }))
                }
                CapabilityReadiness::Ready | CapabilityReadiness::Unavailable => {
                    CallReadiness::Dispatch
                }
            };
        };
        if snapshot.lifecycle == DaemonLifecycle::Stopping {
            return CallReadiness::Dispatch;
        }
        let gate = ReadinessGate {
            controller: readiness,
            dependency_policy: context.dependency_policy(),
            preparation_timeout: None,
        };
        match ExtensionMergedRegistry::declared_call_readiness(
            &prepared.extension_registry(),
            &gate,
            &snapshot,
            name,
        ) {
            // Discovery may still load the extension declaring this name.
            CallReadiness::Undeclared => match snapshot.lifecycle {
                DaemonLifecycle::Starting { phase }
                    if phase < StartupPhase::CapabilitiesCatchingUp =>
                {
                    CallReadiness::pending(CapabilityDependency::Workspace, phase, name, None)
                }
                _ => CallReadiness::Dispatch,
            },
            other => other,
        }
    }
}

fn remaining_preparation_budget(budget: Option<Duration>, elapsed: Duration) -> Option<Duration> {
    budget.map(|timeout| timeout.saturating_sub(elapsed))
}

impl ToolRegistry for ReadinessAwareRegistry {
    fn tool_list_changes(&self) -> Vec<tokio::sync::watch::Receiver<()>> {
        vec![self.context.readiness().subscribe_changes()]
    }

    fn dispatch_readiness(&self, name: &str) -> Option<DispatchReadiness> {
        if !may_name_extension_tool(name)
            || NativeToolRegistry::descriptions()
                .iter()
                .any(|tool| tool.name == name)
        {
            return None;
        }
        let changes = self.context.readiness().subscribe_changes();
        let context = Arc::clone(&self.context);
        let name = name.to_owned();
        let evaluate = move || Self::call_readiness(&context, &name);
        if !evaluate().must_wait() {
            return None;
        }
        Some(Box::pin(wait_for_call_readiness(
            changes,
            self.context.preparation_timeout(),
            evaluate,
        )))
    }

    fn list(&self) -> Vec<ToolDesc> {
        let Some(prepared) = self.context.prepared_if_available() else {
            return project_public_tools(NativeToolRegistry::descriptions(), Vec::new());
        };
        ExtensionMergedRegistry::with_readiness(
            prepared.state(),
            prepared.extension_registry(),
            prepared.rename_coordinator(),
            self.context.readiness(),
            self.context.dependency_policy(),
            self.context.preparation_timeout(),
        )
        .list()
    }

    fn call(
        &mut self,
        name: &str,
        args: JsonValue,
        cancellation: &dyn crate::domain::CancellationSignal,
    ) -> Result<JsonValue, ToolError> {
        let started = std::time::Instant::now();
        let budget = self.context.preparation_timeout();
        if NativeToolRegistry::descriptions()
            .iter()
            .any(|tool| tool.name == name)
        {
            super::native_tools::validate_native_call(name, &args)?;
        } else if name.ends_with(CATCH_UP_FENCE_TOOL) {
            return Err(ToolError::NotFound(name.to_owned()));
        }
        let native = NativeToolRegistry::descriptions()
            .iter()
            .any(|tool| tool.name == name);
        // Only initialized public declarations establish a callable extension tool.
        // Unknown names must not consume a capability-preparation deadline.
        if !native && !self.list().iter().any(|tool| tool.name == name) {
            // Exhaustive declarations may be hidden while their family prepares.
            let known = self
                .context
                .prepared_if_available()
                .is_some_and(|prepared| {
                    prepared
                        .extension_registry()
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .declared_tools()
                        .iter()
                        .any(|(id, tool)| {
                            tool.name != CATCH_UP_FENCE_TOOL
                                && public_extension_tool_name(id.as_str(), &tool.name) == name
                        })
                });
            if !known {
                return Err(ToolError::NotFound(name.to_owned()));
            }
        }
        let composite = name == "tower_safe_delete_symbol"
            || (name == "tower_rename_path"
                && args.get("semantic_policy").and_then(JsonValue::as_str) != Some("none"));
        let prepared = if composite {
            // Resolve absent optional planners only after discovery has settled.
            self.context.wait_extension_inventory(budget)
        } else {
            self.context.wait_prepared(budget)
        }
        .map_err(map_workspace_wait_error)?;
        ExtensionMergedRegistry::with_readiness(
            prepared.state(),
            prepared.extension_registry(),
            prepared.rename_coordinator(),
            self.context.readiness(),
            self.context.dependency_policy(),
            remaining_preparation_budget(budget, started.elapsed()),
        )
        .call(name, args, cancellation)
    }
}

fn map_workspace_wait_error(error: ReadinessWaitError) -> ToolError {
    match error {
        ReadinessWaitError::Timeout { dependency, phase } => {
            initialization_pending_error(InitializationPending {
                dependency,
                phase,
                wait_expired: true,
                tool: None,
                extension: None,
            })
        }
        ReadinessWaitError::Failed {
            dependency,
            failure_class,
        } => capability_initialization_failed_error(CapabilityInitializationFailed {
            dependency,
            failure_class,
        }),
        ReadinessWaitError::Stopping { dependency } => {
            capability_stopping_error(CapabilityStopping { dependency })
        }
        ReadinessWaitError::Unavailable { dependency } => {
            capability_unavailable_error(CapabilityUnavailable { dependency })
        }
    }
}

fn map_extension_wait_error(error: ReadinessWaitError, tool: &str, extension: &str) -> ToolError {
    match error {
        ReadinessWaitError::Timeout { dependency, phase } => {
            initialization_pending_error(InitializationPending {
                dependency,
                phase,
                wait_expired: true,
                tool: Some(tool.to_owned()),
                extension: Some(extension.to_owned()),
            })
        }
        other => map_workspace_wait_error(other),
    }
}

/// Every extension tool is published under the reserved `tower_` namespace.
fn may_name_extension_tool(name: &str) -> bool {
    name.starts_with("tower_") && !name.ends_with(CATCH_UP_FENCE_TOOL)
}

/// Where an unlisted public tool name stands before dispatch.
enum CallReadiness {
    /// Dispatch now: `call` gives the answer, including readiness failures.
    Dispatch,
    /// No loaded extension declares the name.
    Undeclared,
    /// The tool is, or may still be, declared but is not ready yet. The wait
    /// must also end by the optional instant (the daemon's own deadline).
    Pending(InitializationPending, Option<std::time::Instant>),
    /// The call cannot succeed: answer with this readiness error.
    Fail(ToolError),
}

impl CallReadiness {
    fn pending(
        dependency: CapabilityDependency,
        phase: StartupPhase,
        tool: &str,
        extension: Option<&str>,
    ) -> Self {
        Self::Pending(
            InitializationPending {
                dependency,
                phase,
                wait_expired: false,
                tool: Some(tool.to_owned()),
                extension: extension.map(str::to_owned),
            },
            None,
        )
    }

    fn until(self, deadline: Option<std::time::Instant>) -> Self {
        match self {
            Self::Pending(pending, _) => Self::Pending(pending, deadline),
            other => other,
        }
    }

    /// Whether dispatch must go through the readiness future first.
    fn must_wait(&self) -> bool {
        matches!(self, Self::Pending(..) | Self::Fail(_))
    }
}

/// Wait asynchronously until `evaluate` no longer reports a pending tool, waking
/// on readiness changes. On expiry, answer with the explicit readiness error.
async fn wait_for_call_readiness(
    mut changes: tokio::sync::watch::Receiver<()>,
    budget: Option<Duration>,
    mut evaluate: impl FnMut() -> CallReadiness + Send,
) -> Result<(), ToolError> {
    let call_deadline = budget.map(|budget| tokio::time::Instant::now() + budget);
    loop {
        changes.borrow_and_update();
        let until = match evaluate() {
            CallReadiness::Pending(_, until) => until.map(tokio::time::Instant::from_std),
            CallReadiness::Fail(error) => return Err(error),
            CallReadiness::Dispatch | CallReadiness::Undeclared => return Ok(()),
        };
        let deadline = match (call_deadline, until) {
            (Some(call), Some(until)) => Some(call.min(until)),
            (call, until) => call.or(until),
        };
        let changed = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, changes.changed()).await,
            None => Ok(changes.changed().await),
        };
        match changed {
            Ok(Ok(())) => {}
            // Without a controller there is nothing left to wait for.
            Ok(Err(_)) => return Ok(()),
            Err(_) => {
                return match evaluate() {
                    CallReadiness::Pending(pending, _) => {
                        Err(initialization_pending_error(InitializationPending {
                            wait_expired: true,
                            ..pending
                        }))
                    }
                    CallReadiness::Fail(error) => Err(error),
                    CallReadiness::Dispatch | CallReadiness::Undeclared => Ok(()),
                };
            }
        }
    }
}

impl ExtensionMergedRegistry {
    /// Classify `name` against the loaded extensions' declarations.
    fn declared_call_readiness(
        extension_host: &RwLock<ExtensionRegistry>,
        gate: &ReadinessGate,
        snapshot: &ReadinessSnapshot,
        name: &str,
    ) -> CallReadiness {
        let mut owners: Vec<_> = extension_host
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .declared_tools()
            .into_iter()
            .filter(|(ext_id, tool)| {
                tool.name != CATCH_UP_FENCE_TOOL
                    && public_extension_tool_name(ext_id.as_str(), &tool.name) == name
            })
            .collect();
        // Same owner selection and admission dependencies as `call`.
        owners
            .sort_by_key(|(ext_id, tool)| !owns_shortened_public_name(ext_id.as_str(), &tool.name));
        let selected = owners
            .iter()
            .position(|(ext_id, tool)| {
                Self::extension_is_visible(gate, snapshot, ext_id, &tool.name)
            })
            .unwrap_or(0);
        let Some((ext_id, tool)) = owners.get(selected) else {
            return CallReadiness::Undeclared;
        };
        if snapshot.lifecycle == DaemonLifecycle::Stopping
            || gate
                .dependency_policy
                .is_readiness_control(ext_id, &tool.name)
        {
            return CallReadiness::Dispatch;
        }
        let Some(dependency) = gate.dependency_policy.dependency_for(ext_id) else {
            return CallReadiness::Dispatch;
        };
        // `admit_dispatch` gates on the whole family, not on this member alone.
        let family = match dependency {
            CapabilityDependency::Workspace => &snapshot.workspace,
            CapabilityDependency::Ast => &snapshot.ast,
            CapabilityDependency::Lsp => &snapshot.lsp,
            CapabilityDependency::SemanticContext => &snapshot.semantic_context,
        };
        match family {
            CapabilityReadiness::Preparing { phase } => {
                CallReadiness::pending(dependency, *phase, name, Some(ext_id.as_str()))
            }
            // Ready, or a terminal state that dispatch reports.
            _ => CallReadiness::Dispatch,
        }
    }

    /// Construct from a shared engine state and extension registry.
    ///
    /// Both are reference-counted so they can be shared with the filesystem watcher
    /// or other subsystems.
    pub fn new(
        engine_state: Arc<RwLock<EngineState>>,
        extension_host: Arc<RwLock<ExtensionRegistry>>,
    ) -> Self {
        Self::with_rename_coordinator(
            engine_state,
            extension_host,
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
        )
    }

    /// Construct with the daemon-scoped coordinator shared by the watcher.
    pub fn with_rename_coordinator(
        engine_state: Arc<RwLock<EngineState>>,
        extension_host: Arc<RwLock<ExtensionRegistry>>,
        rename_coordinator: Arc<RenameCoordinator>,
    ) -> Self {
        Self {
            native: NativeToolRegistry::with_rename_coordinator(engine_state, rename_coordinator),
            extension_host,
            readiness: None,
        }
    }

    pub fn with_readiness(
        engine_state: Arc<RwLock<EngineState>>,
        extension_host: Arc<RwLock<ExtensionRegistry>>,
        rename_coordinator: Arc<RenameCoordinator>,
        readiness: Arc<ReadinessController>,
        dependency_policy: Arc<ExtensionDependencyPolicy>,
        preparation_timeout: Option<Duration>,
    ) -> Self {
        Self {
            native: NativeToolRegistry::with_rename_coordinator(engine_state, rename_coordinator),
            extension_host,
            readiness: Some(ReadinessGate {
                controller: readiness,
                dependency_policy,
                preparation_timeout,
            }),
        }
    }

    fn extension_is_visible(
        gate: &ReadinessGate,
        snapshot: &ReadinessSnapshot,
        extension_id: &crate::domain::extension_host::ExtensionId,
        tool_name: &str,
    ) -> bool {
        let Some(extension) = snapshot
            .extensions
            .iter()
            .find(|candidate| &candidate.extension_id == extension_id)
        else {
            // Registration suffices for extensions with no catch-up dependency.
            // A bound extension can briefly lack a snapshot during discovery.
            return gate
                .dependency_policy
                .dependency_for(extension_id)
                .is_none();
        };
        gate.dependency_policy
            .is_readiness_control(extension_id, tool_name)
            || extension.readiness == CapabilityReadiness::Ready
    }

    fn native_dependencies(
        name: &str,
        args: &JsonValue,
        snapshot: &ReadinessSnapshot,
    ) -> Vec<CapabilityDependency> {
        let mut dependencies = vec![CapabilityDependency::Workspace];
        if name == "tower_safe_delete_symbol" && snapshot.ast != CapabilityReadiness::Unavailable {
            dependencies.push(CapabilityDependency::Ast);
        }
        let uses_lsp = name == "tower_safe_delete_symbol"
            || (name == "tower_rename_path"
                && args.get("semantic_policy").and_then(JsonValue::as_str) != Some("none"));
        if uses_lsp && snapshot.lsp != CapabilityReadiness::Unavailable {
            dependencies.push(CapabilityDependency::Lsp);
        }
        dependencies
    }

    fn public_tool_projection(&self) -> PublicToolProjection {
        let readiness_snapshot = self
            .readiness
            .as_ref()
            .map(|gate| gate.controller.snapshot());
        let host_guard = self
            .extension_host
            .read()
            .unwrap_or_else(|poison| poison.into_inner());
        let providers = host_guard.registered_extension_ids();
        let extensions = host_guard
            .declared_tools()
            .into_iter()
            .map(|(extension_id, declaration)| {
                let eligible = match (&self.readiness, &readiness_snapshot) {
                    (Some(gate), Some(snapshot)) => {
                        Self::extension_is_visible(gate, snapshot, &extension_id, &declaration.name)
                    }
                    _ => true,
                };
                ExtensionToolCandidate {
                    extension_id,
                    declaration,
                    eligible,
                }
            })
            .collect();

        project_public_tool_projection(self.native.list(), extensions, providers)
    }

    pub(crate) fn published_by_extension(
        &self,
    ) -> std::collections::BTreeMap<String, std::collections::BTreeSet<String>> {
        self.public_tool_projection().published_by_extension
    }
}

impl ToolRegistry for ExtensionMergedRegistry {
    fn tool_list_changes(&self) -> Vec<tokio::sync::watch::Receiver<()>> {
        self.readiness
            .as_ref()
            .map(|gate| gate.controller.subscribe_changes())
            .into_iter()
            .collect()
    }

    fn dispatch_readiness(&self, name: &str) -> Option<DispatchReadiness> {
        let gate = self.readiness.clone()?;
        if !may_name_extension_tool(name) || self.native.list().iter().any(|tool| tool.name == name)
        {
            return None;
        }
        let changes = gate.controller.subscribe_changes();
        let budget = gate.preparation_timeout;
        let extension_host = Arc::clone(&self.extension_host);
        let name = name.to_owned();
        let evaluate = move || {
            let snapshot = gate.controller.snapshot();
            match Self::declared_call_readiness(&extension_host, &gate, &snapshot, &name) {
                CallReadiness::Undeclared => CallReadiness::Dispatch,
                other => other,
            }
        };
        if !evaluate().must_wait() {
            return None;
        }
        Some(Box::pin(wait_for_call_readiness(changes, budget, evaluate)))
    }

    /// Return all tools: native `tower_*` tools plus namespaced extension tools.
    ///
    /// Called once per `tools/list` request; no caching. Adding or removing
    /// extensions is reflected immediately in the next `list()` call.
    fn list(&self) -> Vec<ToolDesc> {
        self.public_tool_projection().tools
    }

    /// Dispatch a tool call.
    ///
    /// Native tool names (`tower_*`) are forwarded to the `NativeToolRegistry`
    /// first (fast path / defence-in-depth — native always wins).
    ///
    /// Extension tool names have the form `"tower_<ext_name>_<tool_name>"`. After
    /// the native fast-path, we iterate `declared_tools()` and match by
    /// reconstructing the composed name — the same underscore-safe approach used
    /// by `MergedRegistry` for WASM plugins (no splitting on `_`).
    ///
    /// # Errors
    ///
    /// - [`ToolError::NotFound`] — name matches neither a native nor an extension tool.
    /// - [`ToolError::ExecutionFailed`] — the extension tool returned a fault (timeout,
    ///   crash, quarantine, protocol error). The engine and MCP link remain alive.
    /// - Any `ToolError` variant from the native registry on native calls.
    fn call(
        &mut self,
        name: &str,
        args: JsonValue,
        cancellation: &dyn crate::domain::CancellationSignal,
    ) -> Result<JsonValue, ToolError> {
        if self.native.list().iter().any(|tool| tool.name == name) {
            super::native_tools::validate_native_call(name, &args)?;
            let _permit = self
                .readiness
                .as_ref()
                .map(|gate| {
                    gate.controller.admit_dispatch(
                        &Self::native_dependencies(name, &args, &gate.controller.snapshot()),
                        gate.preparation_timeout,
                    )
                })
                .transpose()
                .map_err(map_workspace_wait_error)?;
            return self.native.call(name, args, cancellation);
        }

        let mut declarations = self
            .extension_host
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .declared_tools();
        declarations
            .sort_by_key(|(ext_id, tool)| !owns_shortened_public_name(ext_id.as_str(), &tool.name));
        let readiness_snapshot = self
            .readiness
            .as_ref()
            .map(|gate| gate.controller.snapshot());
        let visible_match = declarations.iter().position(|(ext_id, tool_decl)| {
            tool_decl.name != CATCH_UP_FENCE_TOOL
                && public_extension_tool_name(ext_id.as_str(), &tool_decl.name) == name
                && match (&self.readiness, &readiness_snapshot) {
                    (Some(gate), Some(snapshot)) => {
                        Self::extension_is_visible(gate, snapshot, ext_id, &tool_decl.name)
                    }
                    _ => true,
                }
        });
        let selected = visible_match.or_else(|| {
            declarations.iter().position(|(ext_id, tool_decl)| {
                tool_decl.name != CATCH_UP_FENCE_TOOL
                    && public_extension_tool_name(ext_id.as_str(), &tool_decl.name) == name
            })
        });
        if let Some(selected) = selected
            && let Some((ext_id, tool_decl)) = declarations.into_iter().nth(selected)
        {
            let public_name = name;
            let _permit = if let Some(gate) = &self.readiness {
                let dependencies = if gate
                    .dependency_policy
                    .is_readiness_control(&ext_id, &tool_decl.name)
                {
                    Vec::new()
                } else {
                    gate.dependency_policy
                        .dependency_for(&ext_id)
                        .into_iter()
                        .collect()
                };
                Some(
                    gate.controller
                        .admit_dispatch(&dependencies, gate.preparation_timeout)
                        .map_err(|error| {
                            map_extension_wait_error(error, public_name, ext_id.as_str())
                        })?,
                )
            } else {
                None
            };
            let extension_name = ext_id.as_str().to_owned();
            let tool_name = tool_decl.name.clone();
            return self
                .extension_host
                .read()
                .unwrap_or_else(|poison| poison.into_inner())
                .invoke_extension(&ext_id, &tool_decl.name, args, cancellation)
                .map_err(|error| {
                    invoke_error_to_tool_error_for_extension(&extension_name, &tool_name, error)
                });
        }
        Err(ToolError::NotFound(name.to_owned()))
    }
}

// ── Error mapping ─────────────────────────────────────────────────────────────

/// Map an [`InvokeError`] to a [`ToolError`].
///
/// | `InvokeError` variant  | `ToolError` variant   | JSON-RPC code |
/// |------------------------|-----------------------|---------------|
/// | `ToolNotFound`         | `NotFound`            | -32001        |
/// | `Fault(_)`             | `ExecutionFailed`     | -32603        |
fn invoke_error_to_tool_error(err: InvokeError) -> ToolError {
    match err {
        InvokeError::ToolNotFound(name) => ToolError::NotFound(name),
        InvokeError::Application(error) => ToolError::Application {
            code: error.code,
            message: error.message,
            data: error.data,
        },
        InvokeError::Cancelled => ToolError::Cancelled,
        InvokeError::Fault(fault) => {
            let class = match fault {
                extension_protocol::ExtensionFault::Timeout { .. } => "Timeout",
                extension_protocol::ExtensionFault::Crashed { .. } => "Crashed",
                extension_protocol::ExtensionFault::ProtocolError { .. } => "ProtocolError",
                extension_protocol::ExtensionFault::Quarantined => "Quarantined",
            };
            ToolError::ExecutionFailed(format!("extension fault: {class}"))
        }
    }
}

fn invoke_error_to_tool_error_for_extension(
    extension: &str,
    tool: &str,
    err: InvokeError,
) -> ToolError {
    if extension == "semantic_context"
        && let InvokeError::Application(error) = &err
        && error.code == -32602
    {
        return ToolError::InvalidArgs(error.message.clone());
    }
    if extension == "fmt"
        && tool == "format"
        && let InvokeError::Application(error) = &err
        && error.code == -32602
        && matches!(
            error.message.as_str(),
            "dependency locator is not a workspace path" | "invalid dependency locator"
        )
    {
        return ToolError::InvalidArgs(error.message.clone());
    }
    invoke_error_to_tool_error(err)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn mcp_notifies_when_semantic_tools_become_ready() {
        use crate::adapters::mcp::{
            diagnostics::NoOpDiagnosticsReader, lsp_tools::SubscriptionRegistry,
            rmcp_server::TowerMcpHandler,
        };
        use rmcp::{ClientHandler, ServiceExt};

        struct Client(tokio::sync::mpsc::UnboundedSender<()>);
        impl ClientHandler for Client {
            async fn on_tool_list_changed(
                &self,
                _: rmcp::service::NotificationContext<rmcp::RoleClient>,
            ) {
                let _ = self.0.send(());
            }
        }

        for ready_before_initialize in [false, true] {
            let (registry, readiness, _) = readiness_registry(
                "semantic_context",
                vec![make_tool("semantic_search")],
                CapabilityDependency::SemanticContext,
                &[],
                None,
            );
            let handler = TowerMcpHandler::new(
                crate::adapters::mcp::chain_registry::ChainRegistry::new(vec![Box::new(registry)]),
                Arc::new(NoOpDiagnosticsReader),
                Arc::new(Mutex::new(SubscriptionRegistry::new())),
                vec![],
            );
            let extension = crate::domain::extension_host::ExtensionId::new("semantic_context");
            if ready_before_initialize {
                readiness
                    .transition_extension(&extension, CapabilityReadiness::Ready)
                    .unwrap();
            }
            let (server_io, client_io) = tokio::io::duplex(65_536);
            let server_task = tokio::spawn(async move {
                let server = handler.serve(server_io).await.unwrap();
                server.waiting().await.unwrap();
            });
            let (tx, mut notifications) = tokio::sync::mpsc::unbounded_channel();
            let client = Client(tx).serve(client_io).await.unwrap();
            assert_eq!(
                client
                    .peer_info()
                    .unwrap()
                    .capabilities
                    .tools
                    .as_ref()
                    .unwrap()
                    .list_changed,
                Some(true),
            );
            if !ready_before_initialize {
                let initial = client.list_tools(None).await.unwrap();
                assert!(
                    !initial
                        .tools
                        .iter()
                        .any(|tool| tool.name == "tower_semantic_search")
                );
                readiness
                    .transition_extension(&extension, CapabilityReadiness::Ready)
                    .unwrap();
            }
            tokio::time::timeout(Duration::from_secs(2), notifications.recv())
                .await
                .expect("client must learn the tool inventory changed")
                .unwrap();
            let tools = client.list_tools(None).await.unwrap();
            assert!(
                tools
                    .tools
                    .iter()
                    .any(|tool| tool.name == "tower_semantic_search")
            );
            // An unrelated lifecycle change must not repeat the notification.
            readiness
                .transition_capability(CapabilityDependency::Workspace, CapabilityReadiness::Ready)
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(50), notifications.recv())
                    .await
                    .is_err()
            );
            // A failure hides the tool again and must refresh the client too.
            readiness
                .transition_extension(
                    &extension,
                    CapabilityReadiness::Failed {
                        failure_class: StartupFailureClass::ExtensionProtocol,
                    },
                )
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), notifications.recv())
                .await
                .expect("tool removal must notify the client")
                .unwrap();
            assert!(
                !client
                    .list_tools(None)
                    .await
                    .unwrap()
                    .tools
                    .iter()
                    .any(|tool| tool.name == "tower_semantic_search")
            );
            client.cancel().await.unwrap();
            server_task.await.unwrap();
        }
    }

    /// Serve `registries` as separate MCP sessions over in-memory transports.
    async fn serve_sessions(
        registries: Vec<ExtensionMergedRegistry>,
    ) -> Vec<rmcp::service::RunningService<rmcp::RoleClient, ()>> {
        use crate::adapters::mcp::{
            diagnostics::NoOpDiagnosticsReader, lsp_tools::SubscriptionRegistry,
            rmcp_server::TowerMcpHandler,
        };
        use rmcp::ServiceExt;

        let mut clients = Vec::new();
        for registry in registries {
            let handler = TowerMcpHandler::new(
                registry,
                Arc::new(NoOpDiagnosticsReader),
                Arc::new(Mutex::new(SubscriptionRegistry::new())),
                vec![],
            );
            let (server_io, client_io) = tokio::io::duplex(65_536);
            tokio::spawn(async move {
                if let Ok(server) = handler.serve(server_io).await {
                    let _ = server.waiting().await;
                }
            });
            clients.push(().serve(client_io).await.unwrap());
        }
        clients
    }

    fn call_params(name: &str) -> rmcp::model::CallToolRequestParams {
        rmcp::model::CallToolRequestParams::new(name.to_owned())
    }

    fn semantic_registry<T: Into<Option<Duration>>>(
        timeout: T,
    ) -> (
        ExtensionMergedRegistry,
        Arc<ReadinessController>,
        Arc<AtomicUsize>,
    ) {
        readiness_registry(
            "semantic_context",
            vec![
                make_tool("semantic_reindex"),
                make_tool(CATCH_UP_FENCE_TOOL),
            ],
            CapabilityDependency::SemanticContext,
            &[],
            timeout,
        )
    }

    #[tokio::test]
    async fn mcp_call_to_catching_up_tool_waits_until_it_is_ready() {
        let (registry, readiness, calls) = semantic_registry(Duration::from_secs(10));
        let client = serve_sessions(vec![registry]).await.remove(0);
        let peer = client.peer().clone();
        let call =
            tokio::spawn(
                async move { peer.call_tool(call_params("tower_semantic_reindex")).await },
            );

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!call.is_finished(), "a catching-up tool must be awaited");
        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("semantic_context"),
                CapabilityReadiness::Ready,
            )
            .unwrap();

        let result = tokio::time::timeout(Duration::from_secs(2), call)
            .await
            .expect("readiness wakes the waiting call")
            .unwrap()
            .unwrap();
        assert_ne!(result.is_error, Some(true), "{result:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        client.cancel().await.unwrap();
    }

    #[tokio::test]
    async fn mcp_call_to_catching_up_tool_reports_readiness_on_expiry() {
        let (registry, _readiness, calls) = semantic_registry(Duration::from_millis(100));
        let client = serve_sessions(vec![registry]).await.remove(0);

        let result = client
            .call_tool(call_params("tower_semantic_reindex"))
            .await
            .unwrap();

        assert_eq!(result.is_error, Some(true));
        assert_eq!(
            result.structured_content,
            Some(json!({
                "dependency": "semantic_context",
                "phase": "ownership_acquired",
                "wait_expired": true,
                "tool": "tower_semantic_reindex",
                "extension": "semantic_context",
            }))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        client.cancel().await.unwrap();
    }

    #[tokio::test]
    async fn mcp_call_to_undeclared_or_failed_tool_answers_without_waiting() {
        let (registry, readiness, calls) = semantic_registry(None);
        let client = serve_sessions(vec![registry]).await.remove(0);

        // No loaded extension declares it: not found, even with no deadline.
        let unknown = tokio::time::timeout(
            Duration::from_secs(2),
            client.call_tool(call_params("tower_semantic_missing")),
        )
        .await
        .expect("an undeclared name never waits")
        .unwrap();
        assert_eq!(unknown.is_error, Some(true));
        assert!(format!("{:?}", unknown.content).contains("tool not found"));

        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("semantic_context"),
                CapabilityReadiness::Failed {
                    failure_class: StartupFailureClass::ExtensionProtocol,
                },
            )
            .unwrap();
        let failed = tokio::time::timeout(
            Duration::from_secs(2),
            client.call_tool(call_params("tower_semantic_reindex")),
        )
        .await
        .expect("a failed extension never waits")
        .unwrap();
        assert_eq!(failed.is_error, Some(true));
        assert_eq!(
            failed.structured_content,
            Some(json!({
                "dependency": "semantic_context",
                "failure_class": "extension_protocol",
            }))
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        client.cancel().await.unwrap();
    }

    /// Two extensions sharing the AST readiness family, plus an unbound `fmt`.
    fn shared_family_registry<T: Into<Option<Duration>>>(
        timeout: T,
    ) -> (ExtensionMergedRegistry, Arc<ReadinessController>) {
        let extension_host = empty_ext_registry();
        let readiness = Arc::new(ReadinessController::new(1));
        let mut dependencies = HashMap::new();
        {
            let mut host = extension_host.write().unwrap();
            for name in ["ast_a", "ast_b"] {
                host.register(Box::new(TestExtension::echo(
                    name,
                    vec![make_tool("outline")],
                )))
                .unwrap();
                let id = crate::domain::extension_host::ExtensionId::new(name);
                readiness
                    .register_extension(id.clone(), CapabilityDependency::Ast)
                    .unwrap();
                dependencies.insert(id, CapabilityDependency::Ast);
            }
            host.register(Box::new(TestExtension::echo(
                "fmt",
                vec![make_tool("format")],
            )))
            .unwrap();
        }
        let registry = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            extension_host,
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            Arc::clone(&readiness),
            Arc::new(ExtensionDependencyPolicy::new(dependencies, HashMap::new())),
            timeout.into(),
        );
        (registry, readiness)
    }

    #[tokio::test]
    async fn ready_member_of_preparing_family_waits_once_without_holding_the_session() {
        let deadline = Duration::from_millis(400);
        let (registry, readiness) = shared_family_registry(deadline);
        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("ast_a"),
                CapabilityReadiness::Ready,
            )
            .unwrap();
        let client = serve_sessions(vec![registry]).await.remove(0);
        let peer = client.peer().clone();
        let started = std::time::Instant::now();
        let pending =
            tokio::spawn(async move { peer.call_tool(call_params("tower_ast_a_outline")).await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        let other = tokio::time::timeout(
            Duration::from_millis(200),
            client.call_tool(call_params("tower_fmt_format")),
        )
        .await
        .expect("the family wait must not hold the session")
        .unwrap();
        assert_ne!(other.is_error, Some(true), "{other:?}");
        assert!(!pending.is_finished());

        let result = tokio::time::timeout(Duration::from_secs(5), pending)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < deadline * 2,
            "one deadline for the whole call, took {elapsed:?}"
        );
        assert_eq!(
            result.structured_content,
            Some(json!({
                "dependency": "ast",
                "phase": "ownership_acquired",
                "wait_expired": true,
                "tool": "tower_ast_a_outline",
                "extension": "ast_a",
            }))
        );
        client.cancel().await.unwrap();
    }

    #[tokio::test]
    async fn member_failing_the_family_ends_a_waiting_call() {
        let (registry, readiness) = shared_family_registry(None);
        let client = serve_sessions(vec![registry]).await.remove(0);
        let peer = client.peer().clone();
        let pending =
            tokio::spawn(async move { peer.call_tool(call_params("tower_ast_a_outline")).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!pending.is_finished());

        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("ast_b"),
                CapabilityReadiness::Failed {
                    failure_class: StartupFailureClass::ExtensionProtocol,
                },
            )
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .expect("a failed family ends the wait")
            .unwrap()
            .unwrap();
        assert_eq!(
            result.structured_content,
            Some(json!({"dependency": "ast", "failure_class": "extension_protocol"}))
        );
        client.cancel().await.unwrap();
    }

    #[tokio::test]
    async fn waiting_call_blocks_neither_its_session_nor_other_sessions() {
        let (registry, readiness, _) = semantic_registry(None);
        registry
            .extension_host
            .write()
            .unwrap()
            .register(Box::new(TestExtension::echo(
                "fmt",
                vec![make_tool("format")],
            )))
            .unwrap();
        let gate = registry.readiness.clone().unwrap();
        let other = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            Arc::clone(&registry.extension_host),
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            Arc::clone(&readiness),
            gate.dependency_policy,
            None,
        );
        let mut clients = serve_sessions(vec![registry, other]).await;
        let other = clients.pop().unwrap();
        let waiting = clients.pop().unwrap();
        let peer = waiting.peer().clone();
        let pending =
            tokio::spawn(
                async move { peer.call_tool(call_params("tower_semantic_reindex")).await },
            );
        tokio::time::sleep(Duration::from_millis(50)).await;

        for client in [&waiting, &other] {
            let ready = tokio::time::timeout(
                Duration::from_secs(2),
                client.call_tool(call_params("tower_fmt_format")),
            )
            .await
            .expect("a ready tool is served while another call waits")
            .unwrap();
            assert_ne!(ready.is_error, Some(true), "{ready:?}");
            tokio::time::timeout(Duration::from_secs(2), client.list_tools(None))
                .await
                .expect("tools/list is served while another call waits")
                .unwrap();
        }
        assert!(!pending.is_finished());

        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("semantic_context"),
                CapabilityReadiness::Ready,
            )
            .unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), pending)
            .await
            .expect("readiness releases the waiting call")
            .unwrap()
            .unwrap();
        assert_ne!(result.is_error, Some(true), "{result:?}");
        waiting.cancel().await.unwrap();
        other.cancel().await.unwrap();
    }

    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::sync::{Arc, Mutex, RwLock};
    use std::thread;
    use std::time::Duration;

    use extension_protocol::{ExtensionFault, ExtensionManifest, ToolDecl};
    use serde_json::{Value as JsonValue, json};

    use super::{
        CATCH_UP_FENCE_TOOL, ExtensionMergedRegistry, ToolError, invoke_error_to_tool_error,
    };
    use crate::adapters::daemon::{
        CapabilityDependency, CapabilityReadiness, DaemonLifecycle, ExtensionDependencyPolicy,
        ReadinessController, StartupFailureClass,
    };
    use crate::adapters::extension::host_deps::{FsAdapter, HostDeps, UnsupportedApplyEditsHost};
    use crate::adapters::extension::sidecar::SidecarHostAdapter;
    use crate::adapters::formatter::NoOpFormatQueue;
    use crate::adapters::mcp::native_tools::{
        EXPECTED_NATIVE_TOOL_NAMES, EngineState, NativeToolRegistry,
    };
    use crate::adapters::mcp::registry::ToolRegistry;
    use crate::adapters::{InMemoryAstIndex, InMemoryFs, InMemoryStorage};
    use crate::domain::extension_host::{
        ExtensionApplicationError, ExtensionCallError, ExtensionRegistry, InvokeError,
    };
    use crate::domain::index::InvertedIndex;
    use crate::domain::mutation::compute_content_version;
    use crate::domain::workspace::ProjectWorkspace;
    use crate::domain::{FileId, RelativePath};
    use crate::ports::ExtensionHostPort;

    // ── Fake ExtensionInstance helpers ────────────────────────────────────────

    fn make_manifest(name: &str, tools: Vec<ToolDecl>) -> ExtensionManifest {
        use extension_protocol::manifest::{CapabilitiesSection, EventsSection};
        ExtensionManifest {
            name: name.to_owned(),
            version: "0.1.0".to_owned(),
            command: vec!["./stub".to_owned()],
            activation: extension_protocol::Activation::Lazy,
            tools,
            events: EventsSection { subscribe: vec![] },
            capabilities: CapabilitiesSection::default(),
        }
    }

    fn make_tool(name: &str) -> ToolDecl {
        ToolDecl {
            name: name.to_owned(),
            description: format!("Tool {name}"),
            schema_json: "{}".to_owned(),
        }
    }

    fn expected_tool(
        public_name: &str,
        declaration: &ToolDecl,
    ) -> crate::adapters::mcp::types::ToolDesc {
        crate::adapters::mcp::types::ToolDesc {
            name: public_name.to_owned(),
            description: declaration.description.clone(),
            input_schema: serde_json::from_str(&declaration.schema_json)
                .unwrap_or_else(|_| json!({})),
        }
    }

    fn expected_public_list(
        extensions: impl IntoIterator<Item = crate::adapters::mcp::types::ToolDesc>,
    ) -> Vec<crate::adapters::mcp::types::ToolDesc> {
        let mut expected = crate::adapters::mcp::tests::expected_native_tool_descriptions();
        assert_eq!(
            expected
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            EXPECTED_NATIVE_TOOL_NAMES
        );
        expected.extend(extensions);
        expected.sort_by(|left, right| left.name.cmp(&right.name));
        expected
    }

    type TestDispatch = dyn FnMut(&str, JsonValue) -> Result<JsonValue, ExtensionCallError> + Send;
    struct TestExtension {
        manifest: ExtensionManifest,
        dispatch: Box<TestDispatch>,
    }
    impl TestExtension {
        fn new(
            name: &str,
            tools: Vec<ToolDecl>,
            dispatch: impl FnMut(&str, JsonValue) -> Result<JsonValue, ExtensionCallError>
            + Send
            + 'static,
        ) -> Self {
            Self {
                manifest: make_manifest(name, tools),
                dispatch: Box::new(dispatch),
            }
        }
        fn echo(name: &str, tools: Vec<ToolDecl>) -> Self {
            Self::new(name, tools, |_, params| Ok(params))
        }
        fn identity(name: &str, tools: Vec<ToolDecl>) -> Self {
            let identity = name.to_owned();
            Self::new(name, tools, move |_, _| Ok(json!(identity)))
        }
        fn counting(name: &str, tools: Vec<ToolDecl>, calls: Arc<AtomicUsize>) -> Self {
            Self::new(name, tools, move |tool, params| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"tool": tool, "params": params}))
            })
        }
        fn blocking(
            name: &str,
            tools: Vec<ToolDecl>,
            calls: Arc<AtomicUsize>,
            entered: mpsc::Sender<()>,
            release: mpsc::Receiver<()>,
        ) -> Self {
            Self::new(name, tools, move |tool, params| {
                calls.fetch_add(1, Ordering::SeqCst);
                entered.send(()).expect("test observes admitted dispatch");
                release
                    .recv_timeout(Duration::from_secs(2))
                    .expect("test releases admitted dispatch");
                Ok(json!({"tool": tool, "params": params}))
            })
        }
        fn fault(name: &str, tools: Vec<ToolDecl>) -> Self {
            Self::new(name, tools, |_, _| {
                Err(ExtensionFault::Crashed { code: Some(1) }.into())
            })
        }
    }
    impl crate::domain::extension_host::ExtensionInstance for TestExtension {
        fn manifest(&self) -> &ExtensionManifest {
            &self.manifest
        }
        fn call_tool(
            &mut self,
            name: &str,
            params: JsonValue,
            _: &dyn crate::domain::CancellationSignal,
        ) -> Result<JsonValue, ExtensionCallError> {
            (self.dispatch)(name, params)
        }
        fn deliver_event(&mut self, _: extension_protocol::Event) -> Result<(), ExtensionFault> {
            Ok(())
        }
        fn shutdown(&mut self) {}
    }

    #[derive(Default)]
    struct SafeDeletePlanningHost {
        calls: Mutex<Vec<String>>,
    }

    impl ExtensionHostPort for SafeDeletePlanningHost {
        fn on_file_indexed(&self, _id: FileId, _path: &RelativePath) {}

        fn on_file_changed(&self, _id: FileId, _path: &RelativePath) {}

        fn on_file_deleted(&self, _path: &RelativePath) {}

        fn declared_tools(&self) -> Vec<(crate::domain::extension_host::ExtensionId, ToolDecl)> {
            Vec::new()
        }

        fn invoke(
            &self,
            tool_name: &str,
            _params: JsonValue,
            _: &dyn crate::domain::CancellationSignal,
        ) -> Result<JsonValue, InvokeError> {
            Err(InvokeError::ToolNotFound(tool_name.to_owned()))
        }

        fn invoke_extension(
            &self,
            extension_id: &crate::domain::extension_host::ExtensionId,
            tool_name: &str,
            _params: JsonValue,
            _: &dyn crate::domain::CancellationSignal,
        ) -> Result<JsonValue, InvokeError> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("{}:{tool_name}", extension_id.as_str()));
            match (extension_id.as_str(), tool_name) {
                ("ast", "plan_safe_delete_declaration") => Ok(json!({
                    "status": "planned",
                    "plan": {
                        "path": "src/lib.rs",
                        "symbol_name": "target",
                        "kind": "function",
                        "position": {"line": 0, "character": 7},
                        "deletion_span": {"start_byte": 0, "end_byte": 19},
                        "base_hash": compute_content_version(b"pub fn target() {}\n")
                    }
                })),
                ("lsp", "plan_safe_delete") => Ok(json!({
                    "status": "capability_unavailable"
                })),
                _ => Err(InvokeError::ToolNotFound(tool_name.to_owned())),
            }
        }
    }

    // ── Setup helpers ─────────────────────────────────────────────────────────

    fn empty_engine_state() -> Arc<RwLock<EngineState>> {
        Arc::new(RwLock::new(EngineState::new(
            ProjectWorkspace::new(),
            InvertedIndex::new(),
            Box::new(InMemoryStorage::new()),
            Box::new(InMemoryFs::new()),
        )))
    }

    fn empty_ext_registry() -> Arc<RwLock<ExtensionRegistry>> {
        Arc::new(RwLock::new(ExtensionRegistry::new()))
    }

    struct CountingHostCallFs(Arc<AtomicUsize>);

    impl FsAdapter for CountingHostCallFs {
        fn read_file(&self, _path: &str) -> Result<Vec<u8>, String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err("unexpected HostCall filesystem access".to_owned())
        }

        fn list_files(&self) -> Vec<String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Vec::new()
        }
    }

    fn host_call_deps(calls: Arc<AtomicUsize>) -> HostDeps {
        HostDeps {
            fs: Arc::new(CountingHostCallFs(calls)),
            ast_index: Arc::new(InMemoryAstIndex::new()),
            format_queue: Arc::new(NoOpFormatQueue),
            apply_edits: Arc::new(UnsupportedApplyEditsHost),
            push_tx: None,
            agent_memory_storage: None,
            agent_memory_namespace: None,
        }
    }

    fn merged_with_echo_extension(ext_name: &str, tool_name: &str) -> ExtensionMergedRegistry {
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        ext_registry
            .write()
            .unwrap()
            .register(Box::new(TestExtension::echo(
                ext_name,
                vec![make_tool(tool_name)],
            )))
            .expect("register");
        ExtensionMergedRegistry::new(empty_engine_state(), ext_registry)
    }

    fn merged_with_application_error(
        ext_name: &str,
        tool_name: &str,
        code: i32,
        message: &str,
    ) -> ExtensionMergedRegistry {
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        let message = message.to_owned();
        ext_registry
            .write()
            .unwrap()
            .register(Box::new(TestExtension::new(
                ext_name,
                vec![make_tool(tool_name)],
                move |_, _| {
                    Err(ExtensionCallError::Application(ExtensionApplicationError {
                        code,
                        message: message.clone(),
                        data: Some(json!({"private": "must remain field-for-field"})),
                    }))
                },
            )))
            .expect("register application-error extension");
        ExtensionMergedRegistry::new(empty_engine_state(), ext_registry)
    }

    fn readiness_registry<T: Into<Option<Duration>>>(
        extension_name: &str,
        tools: Vec<ToolDecl>,
        dependency: CapabilityDependency,
        readiness_controls: &[&str],
        timeout: T,
    ) -> (
        ExtensionMergedRegistry,
        Arc<ReadinessController>,
        Arc<AtomicUsize>,
    ) {
        let extension_id = crate::domain::extension_host::ExtensionId::new(extension_name);
        let calls = Arc::new(AtomicUsize::new(0));
        let extension_host = empty_ext_registry();
        extension_host
            .write()
            .unwrap()
            .register(Box::new(TestExtension::counting(
                extension_name,
                tools,
                Arc::clone(&calls),
            )))
            .expect("register counting extension");
        let readiness = Arc::new(ReadinessController::new(1));
        readiness
            .register_extension(extension_id.clone(), dependency)
            .expect("register extension readiness");
        let policy = Arc::new(ExtensionDependencyPolicy::new(
            HashMap::from([(extension_id.clone(), dependency)]),
            HashMap::from([(
                extension_id,
                readiness_controls
                    .iter()
                    .map(|name| (*name).to_owned())
                    .collect::<HashSet<_>>(),
            )]),
        ));
        let registry = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            extension_host,
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            Arc::clone(&readiness),
            policy,
            timeout.into(),
        );
        (registry, readiness, calls)
    }

    fn assert_application_error(
        error: ToolError,
        expected_code: i32,
        expected_message: &str,
        expected_data: JsonValue,
    ) {
        match error {
            ToolError::Application {
                code,
                message,
                data,
            } => {
                assert_eq!(code, expected_code);
                assert_eq!(message, expected_message);
                assert_eq!(data, Some(expected_data));
            }
            other => panic!("expected application error, got {other:?}"),
        }
    }

    #[test]
    fn inventory_lists_registered_extensions_without_a_readiness_dependency() {
        let (registry, _, _) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            None,
        );
        let mut host = registry.extension_host.write().unwrap();
        for (extension, tool) in [("fmt", "format"), ("lint", "check"), ("debug", "sessions")] {
            host.register(Box::new(TestExtension::echo(
                extension,
                vec![make_tool(tool)],
            )))
            .expect("register extension");
        }
        drop(host);

        let names: HashSet<_> = registry.list().into_iter().map(|tool| tool.name).collect();
        for name in [
            "tower_fmt_format",
            "tower_lint_check",
            "tower_debug_sessions",
        ] {
            assert!(names.contains(name), "missing {name}");
        }
        assert!(!names.contains("tower_ast_outline"));
    }

    #[test]
    fn readiness_with_readiness_uses_supplied_controller_and_timeout() {
        let (mut registry, readiness, calls) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Some(Duration::ZERO),
        );

        let error = registry
            .call(
                "tower_ast_outline",
                json!({}),
                &crate::domain::NeverCancelled,
            )
            .expect_err("supplied preparing controller must gate the call");

        assert_application_error(
            error,
            -32_004,
            "capability initialization is still in progress",
            json!({
                "dependency":"ast",
                "phase":"ownership_acquired",
                "wait_expired":true,
                "tool":"tower_ast_outline",
                "extension":"ast"
            }),
        );
        assert_eq!(readiness.snapshot().generation, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn readiness_existing_registry_constructors_start_ready() {
        let mut registry = merged_with_echo_extension("ast", "outline");
        let args = json!({"path":"src/lib.rs"});

        assert_eq!(
            registry
                .call(
                    "tower_ast_outline",
                    args.clone(),
                    &crate::domain::NeverCancelled
                )
                .unwrap(),
            args
        );
    }

    #[test]
    fn readiness_list_uses_one_snapshot_and_keeps_native_tools_stable() {
        let (registry, _readiness, _calls) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Some(Duration::ZERO),
        );

        assert_eq!(registry.list(), expected_public_list([]));
    }

    #[test]
    fn readiness_list_exposes_initialized_non_exhaustive_tools_during_catch_up() {
        let (registry, _readiness, _calls) = readiness_registry(
            "slow",
            vec![make_tool("probe_catch_up"), make_tool(CATCH_UP_FENCE_TOOL)],
            CapabilityDependency::Ast,
            &["probe_catch_up"],
            Duration::ZERO,
        );

        let probe = make_tool("probe_catch_up");
        assert_eq!(
            registry.list(),
            expected_public_list([expected_tool("tower_slow_probe_catch_up", &probe)])
        );
    }

    #[test]
    fn readiness_list_hides_ast_and_lsp_tools_until_their_dependency_is_ready() {
        let (ast_registry, ast_readiness, _) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Duration::ZERO,
        );
        assert_eq!(ast_registry.list(), expected_public_list([]));
        ast_readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("ast"),
                CapabilityReadiness::Ready,
            )
            .unwrap();
        let outline = make_tool("outline");
        assert_eq!(
            ast_registry.list(),
            expected_public_list([expected_tool("tower_ast_outline", &outline)])
        );

        let (lsp_registry, _, _) = readiness_registry(
            "lsp",
            vec![make_tool("hover")],
            CapabilityDependency::Lsp,
            &[],
            Duration::ZERO,
        );
        assert_eq!(lsp_registry.list(), expected_public_list([]));
    }

    #[test]
    fn readiness_dispatch_uses_the_visible_collision_owner() {
        let extension_host = empty_ext_registry();
        {
            let mut extensions = extension_host.write().unwrap();
            extensions
                .register(Box::new(TestExtension::identity(
                    "semantic_context",
                    vec![make_tool("semantic_search")],
                )))
                .unwrap();
            extensions
                .register(Box::new(TestExtension::identity(
                    "semantic",
                    vec![make_tool("search")],
                )))
                .unwrap();
        }
        let hidden = crate::domain::extension_host::ExtensionId::new("semantic_context");
        let visible = crate::domain::extension_host::ExtensionId::new("semantic");
        let readiness = Arc::new(ReadinessController::new(1));
        readiness
            .register_extension(hidden.clone(), CapabilityDependency::SemanticContext)
            .unwrap();
        readiness
            .register_extension(visible.clone(), CapabilityDependency::Ast)
            .unwrap();
        readiness
            .transition_extension(&visible, CapabilityReadiness::Ready)
            .unwrap();
        let policy = Arc::new(ExtensionDependencyPolicy::new(
            HashMap::from([
                (hidden, CapabilityDependency::SemanticContext),
                (visible, CapabilityDependency::Ast),
            ]),
            HashMap::new(),
        ));
        let mut registry = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            extension_host,
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            readiness,
            policy,
            Some(Duration::ZERO),
        );

        let advertised = registry
            .list()
            .into_iter()
            .filter(|tool| tool.name == "tower_semantic_search")
            .collect::<Vec<_>>();
        assert_eq!(
            advertised,
            vec![expected_tool("tower_semantic_search", &make_tool("search"))]
        );
        assert_eq!(
            registry
                .call(
                    "tower_semantic_search",
                    JsonValue::Null,
                    &crate::domain::NeverCancelled,
                )
                .unwrap(),
            JsonValue::String("semantic".to_owned())
        );
    }

    #[test]
    fn readiness_call_dispatches_ready_dependency_exactly_once() {
        let (mut registry, readiness, calls) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Duration::ZERO,
        );
        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("ast"),
                CapabilityReadiness::Ready,
            )
            .unwrap();

        let result = registry
            .call(
                "tower_ast_outline",
                json!({"path":"a.rs"}),
                &crate::domain::NeverCancelled,
            )
            .unwrap();

        assert_eq!(result["tool"], "outline");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn readiness_dispatch_race_with_shutdown_rejects_unadmitted_calls() {
        let extension_id = crate::domain::extension_host::ExtensionId::new("ast");
        let calls = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let extension_host = empty_ext_registry();
        extension_host
            .write()
            .unwrap()
            .register(Box::new(TestExtension::blocking(
                "ast",
                vec![make_tool("outline")],
                Arc::clone(&calls),
                entered_tx,
                release_rx,
            )))
            .expect("register blocking extension");
        let readiness = Arc::new(ReadinessController::new(44));
        readiness
            .transition_capability(CapabilityDependency::Workspace, CapabilityReadiness::Ready)
            .unwrap();
        readiness
            .register_extension(extension_id.clone(), CapabilityDependency::Ast)
            .unwrap();
        readiness.close_discovery().unwrap();
        readiness
            .transition_extension(&extension_id, CapabilityReadiness::Ready)
            .unwrap();
        let policy = Arc::new(ExtensionDependencyPolicy::new(
            HashMap::from([(extension_id, CapabilityDependency::Ast)]),
            HashMap::new(),
        ));
        let first = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            Arc::clone(&extension_host),
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            Arc::clone(&readiness),
            Arc::clone(&policy),
            Some(Duration::from_secs(1)),
        );
        let mut second = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            extension_host,
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            Arc::clone(&readiness),
            policy,
            Some(Duration::from_secs(1)),
        );

        let admitted = thread::spawn(move || {
            let mut registry = first;
            registry.call(
                "tower_ast_outline",
                json!({"path": "src/lib.rs"}),
                &crate::domain::NeverCancelled,
            )
        });
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("one call enters extension dispatch before shutdown");
        readiness
            .transition_daemon(DaemonLifecycle::Stopping)
            .expect("shutdown transition succeeds after admission");
        assert_application_error(
            second
                .call(
                    "tower_ast_outline",
                    json!({"path": "src/lib.rs"}),
                    &crate::domain::NeverCancelled,
                )
                .expect_err("post-shutdown call is never dispatched"),
            -32_006,
            "daemon is stopping",
            json!({"dependency":"ast"}),
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "only admitted call dispatches"
        );
        assert!(
            !readiness.wait_for_dispatch_drain(Duration::ZERO),
            "admitted permit remains held through extension dispatch"
        );
        release_tx.send(()).unwrap();
        assert!(admitted.join().unwrap().is_ok());
        assert!(readiness.wait_for_dispatch_drain(Duration::from_secs(1)));

        let (mut stopped_first, stopped_readiness, stopped_calls) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Duration::ZERO,
        );
        stopped_readiness
            .transition_daemon(DaemonLifecycle::Stopping)
            .unwrap();
        assert_application_error(
            stopped_first
                .call(
                    "tower_ast_outline",
                    json!({"path": "src/lib.rs"}),
                    &crate::domain::NeverCancelled,
                )
                .expect_err("shutdown before admission is rejected without deadlock"),
            -32_006,
            "daemon is stopping",
            json!({"dependency":"ast"}),
        );
        assert_eq!(stopped_calls.load(Ordering::SeqCst), 0);
        assert!(stopped_readiness.wait_for_dispatch_drain(Duration::ZERO));
    }

    #[test]
    fn native_optional_dependencies_preserve_fallback_and_configured_failures() {
        let readiness = ReadinessController::new(1);
        readiness
            .transition_capability(CapabilityDependency::Workspace, CapabilityReadiness::Ready)
            .unwrap();
        readiness.close_discovery().unwrap();
        let mut snapshot = readiness.snapshot();
        for name in ["tower_safe_delete_symbol", "tower_rename_path"] {
            assert_eq!(
                ExtensionMergedRegistry::native_dependencies(
                    name,
                    &json!({"semantic_policy":"best_effort"}),
                    &snapshot
                ),
                vec![CapabilityDependency::Workspace]
            );
        }
        snapshot.lsp = CapabilityReadiness::Failed {
            failure_class: crate::adapters::daemon::StartupFailureClass::ExtensionCrash,
        };
        assert_eq!(
            ExtensionMergedRegistry::native_dependencies(
                "tower_rename_path",
                &json!({"semantic_policy":"none"}),
                &snapshot
            ),
            vec![CapabilityDependency::Workspace]
        );
        assert_eq!(
            ExtensionMergedRegistry::native_dependencies(
                "tower_rename_path",
                &json!({"semantic_policy":"best_effort"}),
                &snapshot
            ),
            vec![CapabilityDependency::Workspace, CapabilityDependency::Lsp]
        );
        assert_eq!(
            ExtensionMergedRegistry::native_dependencies(
                "tower_safe_delete_symbol",
                &json!({}),
                &snapshot
            ),
            vec![CapabilityDependency::Workspace, CapabilityDependency::Lsp]
        );
    }

    #[test]
    fn native_composites_retain_unconfigured_backend_outcomes() {
        let state = empty_engine_state();
        let mut native = NativeToolRegistry::new(Arc::clone(&state));
        native
            .call(
                "tower_create_file",
                json!({"path":"old.rs","content":"pub fn target() {}\n"}),
                &crate::domain::NeverCancelled,
            )
            .unwrap();
        let readiness = Arc::new(ReadinessController::new(1));
        readiness
            .transition_capability(CapabilityDependency::Workspace, CapabilityReadiness::Ready)
            .unwrap();
        readiness.close_discovery().unwrap();
        let mut registry = ExtensionMergedRegistry::with_readiness(
            state,
            empty_ext_registry(),
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            readiness,
            Arc::new(ExtensionDependencyPolicy::new(
                HashMap::new(),
                HashMap::new(),
            )),
            Some(Duration::ZERO),
        );
        let deletion = registry
            .call(
                "tower_safe_delete_symbol",
                json!({"path":"old.rs","symbol_name":"target","kind":"function","dry_run":true}),
                &crate::domain::NeverCancelled,
            )
            .unwrap();
        assert_eq!(deletion["status"], "blocked");
        assert_eq!(deletion["blocking_reason"], "capability_unavailable");
        let rename = registry.call(
            "tower_rename_path",
            json!({"source":"old.rs","destination":"new.rs","semantic_policy":"best_effort"}),
            &crate::domain::NeverCancelled,
        );
        assert!(rename.is_ok(), "{rename:?}");
    }

    #[test]
    fn native_rename_without_semantics_runs_while_lsp_prepares() {
        let (mut registry, readiness, calls) = readiness_registry(
            "lsp",
            vec![make_tool("hover")],
            CapabilityDependency::Lsp,
            &[],
            Some(Duration::ZERO),
        );
        readiness
            .transition_capability(CapabilityDependency::Workspace, CapabilityReadiness::Ready)
            .unwrap();
        registry
            .native
            .call(
                "tower_create_file",
                json!({"path":"old.rs","content":"pub fn f() {}"}),
                &crate::domain::NeverCancelled,
            )
            .unwrap();
        let result = registry.call(
            "tower_rename_path",
            json!({"source":"old.rs","destination":"new.rs","semantic_policy":"none"}),
            &crate::domain::NeverCancelled,
        );
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn readiness_native_nested_dependencies_share_one_admission_and_budget() {
        let state = empty_engine_state();
        let host = Arc::new(SafeDeletePlanningHost::default());
        state
            .write()
            .unwrap()
            .set_plugin_host(Arc::clone(&host) as Arc<dyn ExtensionHostPort + Send + Sync>);
        let mut native =
            crate::adapters::mcp::native_tools::NativeToolRegistry::new(Arc::clone(&state));
        native
            .call(
                "tower_create_file",
                json!({"path":"src/lib.rs","content":"pub fn target() {}\n"}),
                &crate::domain::NeverCancelled,
            )
            .expect("seed safe-delete source through the public native operation");

        let ast = crate::domain::extension_host::ExtensionId::new("ast");
        let lsp = crate::domain::extension_host::ExtensionId::new("lsp");
        let readiness = Arc::new(ReadinessController::new(45));
        readiness
            .transition_capability(CapabilityDependency::Workspace, CapabilityReadiness::Ready)
            .unwrap();
        readiness
            .register_extension(ast.clone(), CapabilityDependency::Ast)
            .unwrap();
        readiness
            .register_extension(lsp.clone(), CapabilityDependency::Lsp)
            .unwrap();
        readiness.close_discovery().unwrap();
        readiness
            .transition_extension(&ast, CapabilityReadiness::Ready)
            .unwrap();
        let mut registry = ExtensionMergedRegistry::with_readiness(
            state,
            empty_ext_registry(),
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            Arc::clone(&readiness),
            Arc::new(ExtensionDependencyPolicy::new(
                HashMap::from([
                    (ast, CapabilityDependency::Ast),
                    (lsp.clone(), CapabilityDependency::Lsp),
                ]),
                HashMap::new(),
            )),
            Some(Duration::ZERO),
        );
        let request = json!({
            "path":"src/lib.rs",
            "symbol_name":"target",
            "kind":"function",
            "dry_run":true
        });

        assert_application_error(
            registry
                .call(
                    "tower_safe_delete_symbol",
                    request.clone(),
                    &crate::domain::NeverCancelled,
                )
                .expect_err("configured LSP preparation gates the nested native operation"),
            -32_004,
            "capability initialization is still in progress",
            json!({"dependency":"lsp","phase":"ownership_acquired","wait_expired":true}),
        );
        assert!(
            host.calls.lock().unwrap().is_empty(),
            "no nested HostCall precedes admission"
        );

        readiness
            .transition_extension(&lsp, CapabilityReadiness::Ready)
            .unwrap();
        let result = registry
            .call(
                "tower_safe_delete_symbol",
                request,
                &crate::domain::NeverCancelled,
            )
            .expect("one admitted native dispatch reaches its AST and LSP dependencies");
        assert_eq!(result["status"], "blocked");
        assert_eq!(
            *host.calls.lock().unwrap(),
            vec![
                "ast:plan_safe_delete_declaration".to_owned(),
                "lsp:plan_safe_delete".to_owned(),
            ],
            "nested AST/LSP work shares the admitted native call"
        );
        assert!(readiness.wait_for_dispatch_drain(Duration::ZERO));
    }

    #[test]
    fn configured_preparation_budget_remains_finite_after_exhaustion() {
        assert_eq!(
            super::remaining_preparation_budget(
                Some(Duration::from_millis(1)),
                Duration::from_millis(2),
            ),
            Some(Duration::ZERO),
            "an exhausted configured budget must not become an unlimited wait",
        );
        assert_eq!(
            super::remaining_preparation_budget(None, Duration::from_secs(1)),
            None,
            "only an originally absent budget is unlimited",
        );
    }

    #[test]
    fn readiness_call_maps_timeout_without_dispatch() {
        let (mut registry, _, calls) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Some(Duration::ZERO),
        );
        let error = registry
            .call(
                "tower_ast_outline",
                json!({}),
                &crate::domain::NeverCancelled,
            )
            .unwrap_err();
        assert_application_error(
            error,
            -32_004,
            "capability initialization is still in progress",
            json!({
                "dependency":"ast",
                "phase":"ownership_acquired",
                "wait_expired":true,
                "tool":"tower_ast_outline",
                "extension":"ast"
            }),
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn semantic_context_tools_preserve_manifest_schemas_when_merged() {
        let manifest: ExtensionManifest = toml::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../extensions/semantic_context/extension.toml"
        )))
        .expect("parse shipped semantic manifest");
        let public_tools: Vec<_> = manifest
            .tools
            .iter()
            .filter(|tool| tool.name != CATCH_UP_FENCE_TOOL)
            .cloned()
            .collect();
        let extension_host = empty_ext_registry();
        extension_host
            .write()
            .unwrap()
            .register(Box::new(TestExtension::echo(
                "semantic_context",
                manifest.tools.clone(),
            )))
            .expect("register semantic manifest");
        let merged = ExtensionMergedRegistry::new(empty_engine_state(), extension_host);
        let expected_public_names = [
            "tower_semantic_context_for_task",
            "tower_semantic_reindex",
            "tower_semantic_related_files",
            "tower_semantic_search",
        ];
        let expected_semantic = expected_public_names
            .iter()
            .map(|public_name| {
                let local_name = public_name.trim_start_matches("tower_");
                let declared = public_tools
                    .iter()
                    .find(|tool| tool.name == local_name)
                    .unwrap();
                expected_tool(public_name, declared)
            })
            .collect::<Vec<_>>();

        assert_eq!(
            merged.list(),
            expected_public_list(expected_semantic.clone())
        );

        let host_call_dependencies = Arc::new(AtomicUsize::new(0));
        let deps = host_call_deps(Arc::clone(&host_call_dependencies));
        for public_name in expected_public_names {
            let response: JsonValue =
                serde_json::from_str(&SidecarHostAdapter::dispatch_capability_call(
                    public_name,
                    json!(17),
                    json!({}),
                    &deps,
                    &[],
                ))
                .expect("HostCall response is JSON-RPC");
            assert_eq!(response["error"]["code"], -32601);
            assert_eq!(
                response["error"]["message"],
                format!("unknown host capability method: {public_name}"),
                "public MCP tool must not be a HostCall capability"
            );
        }
        assert_eq!(
            host_call_dependencies.load(Ordering::SeqCst),
            0,
            "rejected public MCP tool names must not invoke HostCall dependencies"
        );

        assert_eq!(
            expected_semantic
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            expected_public_names
        );
    }

    #[test]
    fn semantic_context_tools_are_admitted_only_after_readiness() {
        let tools = vec![
            make_tool("semantic_reindex"),
            make_tool("semantic_search"),
            make_tool("semantic_related_files"),
            make_tool("semantic_context_for_task"),
        ];
        let (mut registry, readiness, calls) = readiness_registry(
            "semantic_context",
            tools,
            CapabilityDependency::SemanticContext,
            &[],
            Some(Duration::ZERO),
        );
        let name = "tower_semantic_search";

        assert!(!registry.list().iter().any(|tool| tool.name == name));
        assert_application_error(
            registry
                .call(
                    name,
                    json!({"query":"ownership","limit":3}),
                    &crate::domain::NeverCancelled,
                )
                .expect_err("preparing semantic tool is not admitted"),
            -32_004,
            "capability initialization is still in progress",
            json!({
                "dependency":"semantic_context",
                "phase":"ownership_acquired",
                "wait_expired":true,
                "tool":"tower_semantic_search",
                "extension":"semantic_context"
            }),
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("semantic_context"),
                CapabilityReadiness::Ready,
            )
            .expect("semantic catch-up completed");
        assert!(registry.list().iter().any(|tool| tool.name == name));
        assert_eq!(
            registry
                .call(
                    name,
                    json!({"query":"ownership","limit":3}),
                    &crate::domain::NeverCancelled
                )
                .expect("ready semantic tool is admitted"),
            json!({"tool":"semantic_search","params":{"query":"ownership","limit":3}})
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn readiness_call_maps_failure_without_dispatch() {
        let (mut registry, readiness, calls) = readiness_registry(
            "lsp",
            vec![make_tool("hover")],
            CapabilityDependency::Lsp,
            &[],
            Duration::ZERO,
        );
        readiness
            .transition_extension(
                &crate::domain::extension_host::ExtensionId::new("lsp"),
                CapabilityReadiness::Failed {
                    failure_class: StartupFailureClass::ExtensionCrash,
                },
            )
            .unwrap();
        let error = registry
            .call("tower_lsp_hover", json!({}), &crate::domain::NeverCancelled)
            .unwrap_err();
        assert_application_error(
            error,
            -32_005,
            "capability initialization failed",
            json!({"dependency":"lsp","failure_class":"extension_crash"}),
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn readiness_internal_fence_is_hidden_and_direct_public_calls_are_rejected() {
        let (mut registry, _, calls) = readiness_registry(
            "slow",
            vec![make_tool(CATCH_UP_FENCE_TOOL)],
            CapabilityDependency::Ast,
            &[],
            Duration::ZERO,
        );
        assert!(
            !registry
                .list()
                .iter()
                .any(|tool| tool.name.contains(CATCH_UP_FENCE_TOOL))
        );
        assert!(matches!(
            registry.call(
                "tower_slow__tower_catch_up_fence",
                json!({}),
                &crate::domain::NeverCancelled
            ),
            Err(ToolError::NotFound(_))
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn readiness_call_maps_unavailable_without_dispatch() {
        let extension_id = crate::domain::extension_host::ExtensionId::new("lsp");
        let calls = Arc::new(AtomicUsize::new(0));
        let extension_host = empty_ext_registry();
        extension_host
            .write()
            .unwrap()
            .register(Box::new(TestExtension::counting(
                "lsp",
                vec![make_tool("hover")],
                Arc::clone(&calls),
            )))
            .unwrap();
        let readiness = Arc::new(ReadinessController::new(1));
        readiness.close_discovery().unwrap();
        let policy = Arc::new(ExtensionDependencyPolicy::new(
            HashMap::from([(extension_id, CapabilityDependency::Lsp)]),
            HashMap::new(),
        ));
        let mut registry = ExtensionMergedRegistry::with_readiness(
            empty_engine_state(),
            extension_host,
            Arc::new(crate::adapters::watcher::RenameCoordinator::default()),
            readiness,
            policy,
            Some(Duration::ZERO),
        );
        let error = registry
            .call("tower_lsp_hover", json!({}), &crate::domain::NeverCancelled)
            .unwrap_err();
        assert_application_error(
            error,
            -32_007,
            "capability is not configured",
            json!({"dependency":"lsp"}),
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn readiness_call_maps_stopping_without_dispatch() {
        let (mut registry, readiness, calls) = readiness_registry(
            "ast",
            vec![make_tool("outline")],
            CapabilityDependency::Ast,
            &[],
            Duration::ZERO,
        );
        readiness
            .transition_daemon(DaemonLifecycle::Stopping)
            .unwrap();
        let error = registry
            .call(
                "tower_ast_outline",
                json!({}),
                &crate::domain::NeverCancelled,
            )
            .unwrap_err();
        assert_application_error(
            error,
            -32_006,
            "daemon is stopping",
            json!({"dependency":"ast"}),
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn f008_application_maps_some_data_field_for_field() {
        let data = json!({"outcome": "not_renameable", "detail": "reserved symbol"});

        let mapped =
            invoke_error_to_tool_error(InvokeError::Application(ExtensionApplicationError {
                code: -32_042,
                message: "symbol cannot be renamed".to_owned(),
                data: Some(data.clone()),
            }));

        match mapped {
            crate::adapters::mcp::types::ToolError::Application {
                code,
                message,
                data: actual_data,
            } => {
                assert_eq!(code, -32_042);
                assert_eq!(message, "symbol cannot be renamed");
                assert_eq!(actual_data, Some(data));
            }
            other => panic!("expected application error, got {other:?}"),
        }
    }

    #[test]
    fn f008_application_maps_none_data_without_synthesizing_a_value() {
        let mapped =
            invoke_error_to_tool_error(InvokeError::Application(ExtensionApplicationError {
                code: 7,
                message: "operation rejected".to_owned(),
                data: None,
            }));

        assert!(matches!(
            mapped,
            crate::adapters::mcp::types::ToolError::Application {
                code: 7,
                ref message,
                data: None,
            } if message == "operation rejected"
        ));
    }

    #[test]
    fn f008_application_keeps_genuine_fault_mapping_unchanged() {
        let mapped = invoke_error_to_tool_error(InvokeError::Fault(ExtensionFault::Timeout {
            detail: extension_protocol::TimeoutDetail {
                operation: "invokeTool".into(),
                layer: "host".into(),
                budget_ms: 250,
            },
        }));

        assert!(matches!(
            mapped,
            crate::adapters::mcp::types::ToolError::ExecutionFailed(ref message)
                if message.contains("Timeout")
        ));
    }

    #[test]
    fn format_dependency_rejection_maps_to_invalid_args() {
        for message in [
            "dependency locator is not a workspace path",
            "invalid dependency locator",
        ] {
            let mut registry = merged_with_application_error("fmt", "format", -32602, message);
            let error = registry
                .call(
                    "tower_fmt_format",
                    json!({"path":"dependency://library/src/main.rs"}),
                    &crate::domain::NeverCancelled,
                )
                .expect_err(
                    "formatter dependency rejection must remain a protocol invalid-params error",
                );
            assert!(matches!(
                error,
                ToolError::InvalidArgs(ref actual) if actual == message
            ));
        }
    }

    #[test]
    fn other_extension_application_errors_preserve_mapping() {
        let cases = [
            (
                "ast",
                "format",
                -32602,
                "dependency locator is not a workspace path",
            ),
            (
                "fmt",
                "other",
                -32602,
                "dependency locator is not a workspace path",
            ),
            (
                "fmt",
                "format",
                -32000,
                "dependency locator is not a workspace path",
            ),
            ("fmt", "format", -32602, "some other invalid argument"),
        ];

        for (extension, tool, code, expected_message) in cases {
            let mut registry =
                merged_with_application_error(extension, tool, code, expected_message);
            let public_name = format!("tower_{extension}_{tool}");
            let error = registry
                .call(&public_name, json!({}), &crate::domain::NeverCancelled)
                .expect_err("fixture returns an application error");
            assert!(matches!(
                error,
                ToolError::Application {
                    code: actual_code,
                    ref message,
                    data: Some(_),
                } if actual_code == code && message == expected_message
            ));
        }
    }

    #[test]
    fn semantic_context_invalid_params_remain_a_protocol_error() {
        let mut registry = merged_with_application_error(
            "semantic_context",
            "semantic_search",
            -32602,
            "Invalid params",
        );

        let error = registry
            .call(
                "tower_semantic_search",
                json!({"limit": 1}),
                &crate::domain::NeverCancelled,
            )
            .expect_err("semantic invalid params must be a protocol error");

        assert!(matches!(
            error,
            ToolError::InvalidArgs(ref message) if message == "Invalid params"
        ));
    }

    // ── EV1: extension tool appears in tools/list beside native tools ──────────

    /// EV1: An extension tool appears in `list()` with the `tower_<ext>_<tool>` name.
    #[test]
    fn extension_tool_appears_in_list_with_tower_prefix() {
        let reg = merged_with_echo_extension("ast", "outline");
        let outline = make_tool("outline");

        assert_eq!(
            reg.list(),
            expected_public_list([expected_tool("tower_ast_outline", &outline)])
        );
    }

    /// EV1: Extension tools appear alongside all native tools.
    #[test]
    fn extension_tools_coexist_with_native_tools_in_list() {
        let reg = merged_with_echo_extension("ast", "get_outline");
        let outline = make_tool("get_outline");

        assert_eq!(
            reg.list(),
            expected_public_list([expected_tool("tower_ast_get_outline", &outline)])
        );
    }

    /// Existing extension merged registry tests cover namespacing without
    /// hardcoded native tool count literals.
    #[test]
    fn extension_merged_registry_tests_cover_namespacing_without_hardcoded_native_tool_count_literals()
     {
        let source = include_str!("extension_merged_registry.rs");
        let hardcoded_ten_assert = concat!("assert_eq!(tools.len(), ", "10", ")");
        let hardcoded_eleven_assert = concat!("assert_eq!(tools.len(), ", "11", ")");
        let hardcoded_ten_native = concat!("10", " native");
        let hardcoded_eleven_native = concat!("11", " native");

        assert!(
            !source.contains(hardcoded_ten_assert)
                && !source.contains(hardcoded_eleven_assert)
                && !source.contains(hardcoded_ten_native)
                && !source.contains(hardcoded_eleven_native),
            "extension merged registry tests must use EXPECTED_NATIVE_TOOL_NAMES instead of hardcoded native counts"
        );
    }

    /// U2: `call()` routes to the extension and returns its result.
    #[test]
    fn call_routes_to_extension_and_returns_result() {
        let mut reg = merged_with_echo_extension("ast", "outline");
        let args = json!({"file": "src/main.rs"});
        let result = reg
            .call(
                "tower_ast_outline",
                args.clone(),
                &crate::domain::NeverCancelled,
            )
            .expect("call must succeed");
        // EchoExtension echoes params.
        assert_eq!(result, args);
    }

    /// U2: Two extensions each with a tool — each routes correctly.
    #[test]
    fn call_routes_to_correct_extension_among_multiple() {
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        {
            let mut reg = ext_registry.write().unwrap();
            reg.register(Box::new(TestExtension::echo(
                "ast",
                vec![make_tool("outline")],
            )))
            .expect("register ast");
            reg.register(Box::new(TestExtension::echo(
                "lsp",
                vec![make_tool("diagnostics")],
            )))
            .expect("register lsp");
        }
        let mut merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);

        let ast_args = json!({"file": "main.rs"});
        let result_a = merged
            .call(
                "tower_ast_outline",
                ast_args.clone(),
                &crate::domain::NeverCancelled,
            )
            .expect("tower_ast_outline");
        assert_eq!(result_a, ast_args, "ast/outline must echo args");

        let lsp_args = json!({"uri": "main.rs"});
        let result_b = merged
            .call(
                "tower_lsp_diagnostics",
                lsp_args.clone(),
                &crate::domain::NeverCancelled,
            )
            .expect("tower_lsp_diagnostics");
        assert_eq!(result_b, lsp_args, "lsp/diagnostics must echo args");
    }

    #[test]
    fn call_routes_duplicate_local_tool_name_to_namespaced_extension() {
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        {
            let mut reg = ext_registry.write().unwrap();
            reg.register(Box::new(TestExtension::identity(
                "fmt",
                vec![make_tool("check")],
            )))
            .expect("register fmt");
            reg.register(Box::new(TestExtension::identity(
                "lint",
                vec![make_tool("check")],
            )))
            .expect("register lint");
        }
        let mut merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);

        let result = merged
            .call(
                "tower_lint_check",
                JsonValue::Null,
                &crate::domain::NeverCancelled,
            )
            .expect("tower_lint_check");

        assert_eq!(result, JsonValue::String("lint".to_owned()));
    }

    #[test]
    fn agent_memory_public_names_route_and_reject_collisions() {
        let memory_tools = [
            "memory_remember",
            "memory_update",
            "memory_forget",
            "memory_search",
            "memory_timeline",
            "memory_get",
            "memory_context_for_task",
        ];
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        {
            let mut extensions = ext_registry.write().unwrap();
            extensions
                .register(Box::new(TestExtension::identity(
                    "memory",
                    vec![make_tool("search")],
                )))
                .expect("register colliding extension first");
            extensions
                .register(Box::new(TestExtension::new(
                    "agent_memory",
                    memory_tools.into_iter().map(make_tool).collect(),
                    |tool, params| {
                        Ok(json!({"extension":"agent_memory","tool":tool,"params":params}))
                    },
                )))
                .expect("register agent-memory extension");
            extensions
                .register(Box::new(TestExtension::identity(
                    "find",
                    vec![make_tool("file")],
                )))
                .expect("register native-name collision");
            extensions
                .register(Box::new(TestExtension::identity(
                    "unrelated",
                    vec![make_tool("memory_search")],
                )))
                .expect("register unrelated extension");
        }
        let mut merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);

        let mut expected_extensions = memory_tools
            .iter()
            .map(|local_name| expected_tool(&format!("tower_{local_name}"), &make_tool(local_name)))
            .collect::<Vec<_>>();
        expected_extensions.push(expected_tool(
            "tower_unrelated_memory_search",
            &make_tool("memory_search"),
        ));
        assert_eq!(merged.list(), expected_public_list(expected_extensions));

        let args = json!({"query":"ownership"});
        assert_eq!(
            merged
                .call(
                    "tower_memory_search",
                    args.clone(),
                    &crate::domain::NeverCancelled,
                )
                .expect("route public memory tool"),
            json!({"extension":"agent_memory","tool":"memory_search","params":args})
        );
        assert!(matches!(
            merged.call(
                "tower_find_file",
                JsonValue::Null,
                &crate::domain::NeverCancelled,
            ),
            Err(ToolError::InvalidArgs(_))
        ));
    }

    /// UN1: When no extensions are registered, only native tools are served.
    #[test]
    fn no_extensions_serves_native_tools_only() {
        let mut reg = ExtensionMergedRegistry::new(empty_engine_state(), empty_ext_registry());
        assert_eq!(reg.list(), expected_public_list([]));

        // Calling a non-existent extension tool returns NotFound.
        let err = reg
            .call(
                "tower_ast_outline",
                JsonValue::Null,
                &crate::domain::NeverCancelled,
            )
            .expect_err("unknown extension tool must be NotFound");
        assert!(
            matches!(err, crate::adapters::mcp::types::ToolError::NotFound(_)),
            "must be NotFound: {err:?}"
        );
    }

    /// Fault from extension is mapped to ExecutionFailed (not a panic).
    #[test]
    fn extension_fault_maps_to_execution_failed() {
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        ext_registry
            .write()
            .unwrap()
            .register(Box::new(TestExtension::fault(
                "bad",
                vec![make_tool("run")],
            )))
            .expect("register");
        let mut merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);

        let err = merged
            .call(
                "tower_bad_run",
                JsonValue::Null,
                &crate::domain::NeverCancelled,
            )
            .expect_err("faulting extension must error");
        assert!(
            matches!(
                err,
                crate::adapters::mcp::types::ToolError::ExecutionFailed(_)
            ),
            "fault must map to ExecutionFailed: {err:?}"
        );
    }

    /// Call for unknown tool returns NotFound.
    #[test]
    fn call_unknown_tool_returns_not_found() {
        let mut reg = ExtensionMergedRegistry::new(empty_engine_state(), empty_ext_registry());
        let err = reg
            .call(
                "tower_unknown_tool",
                JsonValue::Null,
                &crate::domain::NeverCancelled,
            )
            .expect_err("unknown tool must fail");
        assert!(
            matches!(err, crate::adapters::mcp::types::ToolError::NotFound(_)),
            "must be NotFound: {err:?}"
        );
    }

    /// Native tool is always preferred over an extension with a conflicting name
    /// (defence-in-depth).
    #[test]
    fn native_tool_wins_over_extension_with_same_name() {
        // Create an extension named "find" with a tool named "file" — this would
        // compose to "tower_find_file", the same as a native tool.
        // The native fast-path must win.
        // (In practice, the registry rejects "tower" prefix at registration, but
        // "find" is not "tower" — this tests the name collision path.)
        let ext_registry = Arc::new(RwLock::new(ExtensionRegistry::new()));
        ext_registry
            .write()
            .unwrap()
            .register(Box::new(TestExtension::identity(
                "find",
                vec![make_tool("file")],
            )))
            .unwrap();
        let merged = ExtensionMergedRegistry::new(empty_engine_state(), ext_registry);

        assert_eq!(merged.list(), expected_public_list([]));
    }
}
