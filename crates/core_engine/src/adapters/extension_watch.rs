use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{Receiver, Sender, TryRecvError, TrySendError, bounded};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::adapters::cli::ValidatedWatchExtensionArgs;
use crate::adapters::config::ExtensionWatchConfig;
use crate::adapters::daemon::client::{
    DaemonProcess as ClientDaemonProcess, WorkspaceDaemonClient, WorkspaceDaemonClientError,
};
use crate::adapters::daemon::{CapabilityReadiness, DaemonLifecycle};
use crate::adapters::extension::ManifestLoadError;
use crate::adapters::extension::package::{
    ManifestDeclarationError, validate_manifest_declaration,
};
use crate::adapters::fs::WorkspacePathExclusion;
use crate::adapters::mcp::tool_catalog::{ExtensionToolCandidate, project_public_tools};
use crate::adapters::process::{
    OutputStream, ProcessError, ProcessOutcome, ProcessRequest, TerminationStatus,
    run_supervised_process,
};
use crate::domain::CancellationSignal;
use crate::domain::extension_watch::{
    BuildId, ExtensionWatchReducer, GuardSnapshot, InputRevision, MonotonicMillis, RestartBudget,
    WatchEffect, WatchEvent, WatchExit, WatchPhase, WatchPolicy, WatchReason, WatchSeverity,
    WatchStatusEvent, WatchTransitionError,
};
use crate::domain::{ContentHash, ExtensionId, RelativePath};
use crate::ports::extension_watch::{
    BuildError, BuildHandle, BuildOutcome, BuildRequest, CandidateValidationError,
    ChangeSubscription, ChangeSubscriptionError, ChangeSubscriptionPort, ChangeSubscriptionRequest,
    DaemonControlError, DaemonEvidence, InputSnapshot, InstallationError, MonotonicClockPort,
    PromotionEvidence, RelevantChange, RestartExpectation, RestoreEvidence, RollbackCandidate,
    StageRequest, StagedExtension, StagedInstallationPort, SupervisedBuildPort,
    WorkspaceDaemonPort,
};
use crate::ports::{PathExclusionDecision, PathExclusionPort};
use extension_protocol::ExtensionManifest;

const FINAL_GUARD_MAX_AGE_MS: u64 = 500;

const QUEUE_CAPACITY: usize = 1_024;
const BARRIER_TIMEOUT: Duration = Duration::from_secs(5);
const BUILD_OUTPUT_LIMIT: usize = 64 * 1_024;
const BUILD_CLEANUP_BUDGET: Duration = Duration::from_secs(2);
const BUILD_WAIT_POLL_INTERVAL: Duration = Duration::from_millis(5);
const INSTALLATION_BUILD_ID_FILE: &str = ".tower-build-id";
static NEXT_BARRIER_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_STAGE_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone)]
pub struct SessionClock {
    started: Arc<Instant>,
}

impl SessionClock {
    pub fn new() -> Self {
        Self {
            started: Arc::new(Instant::now()),
        }
    }
}

impl Default for SessionClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClockPort for SessionClock {
    fn now(&self) -> MonotonicMillis {
        let elapsed = self.started.elapsed().as_millis();
        MonotonicMillis(u64::try_from(elapsed).unwrap_or(u64::MAX))
    }
}

struct WorkspaceDaemonProcessState {
    child: Option<ClientDaemonProcess>,
    predecessor_generation: Option<u64>,
}

pub struct WorkspaceDaemonAdapter {
    client: WorkspaceDaemonClient,
    runtime: tokio::runtime::Handle,
    clock: SessionClock,
    project: String,
    observed_generation: Mutex<Option<u64>>,
}

impl WorkspaceDaemonAdapter {
    pub fn new(
        runtime: tokio::runtime::Handle,
        workspace_root: PathBuf,
        extensions_dir: Option<PathBuf>,
        clock: SessionClock,
    ) -> Self {
        let project = workspace_root
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.trim().is_empty())
            .unwrap_or("workspace")
            .to_owned();
        Self {
            client: WorkspaceDaemonClient::new(workspace_root, extensions_dir),
            runtime,
            clock,
            project,
            observed_generation: Mutex::new(None),
        }
    }

    fn evidence(
        &self,
        status: &crate::adapters::daemon::wire::StatusSnapshot,
        tools: Option<BTreeSet<String>>,
    ) -> DaemonEvidence {
        DaemonEvidence {
            project: self.project.clone(),
            generation: status.generation,
            ready: matches!(status.lifecycle, DaemonLifecycle::Ready)
                && matches!(status.workspace, CapabilityReadiness::Ready),
            other_clients: status.mcp_clients,
            active_dispatches: status.active_dispatches,
            tools,
        }
    }

    fn map_error(
        &self,
        error: WorkspaceDaemonClientError,
        operation: crate::ports::extension_watch::DaemonOperation,
        shutdown: bool,
    ) -> DaemonControlError {
        use crate::ports::extension_watch::DaemonOperation;

        let project = match &error {
            WorkspaceDaemonClientError::Connect { project, .. }
            | WorkspaceDaemonClientError::Protocol { project, .. }
            | WorkspaceDaemonClientError::ProcessStart { project, .. }
            | WorkspaceDaemonClientError::Wait { project, .. }
            | WorkspaceDaemonClientError::Status { project, .. }
            | WorkspaceDaemonClientError::ToolMismatch { project, .. }
            | WorkspaceDaemonClientError::Cancelled { project, .. } => {
                project.id.as_str().to_owned()
            }
        };
        if let WorkspaceDaemonClientError::Cancelled { .. } = error {
            return DaemonControlError::Cancelled { project, operation };
        }
        if shutdown {
            return DaemonControlError::ShutdownFailed {
                project,
                operation: DaemonOperation::Shutdown,
            };
        }
        match error {
            WorkspaceDaemonClientError::Connect { .. } => {
                DaemonControlError::ConnectFailed { project, operation }
            }
            WorkspaceDaemonClientError::Protocol { .. } => {
                DaemonControlError::ProtocolFailed { project, operation }
            }
            WorkspaceDaemonClientError::ProcessStart { .. } => {
                DaemonControlError::SpawnFailed { project, operation }
            }
            WorkspaceDaemonClientError::Wait { .. } => {
                DaemonControlError::WaitFailed { project, operation }
            }
            WorkspaceDaemonClientError::Status { .. } => {
                DaemonControlError::StatusFailed { project, operation }
            }
            WorkspaceDaemonClientError::ToolMismatch {
                expected, actual, ..
            } => DaemonControlError::ToolMismatch {
                project,
                operation,
                expected,
                actual,
            },
            WorkspaceDaemonClientError::Cancelled { .. } => {
                DaemonControlError::Cancelled { project, operation }
            }
        }
    }
}

impl WorkspaceDaemonPort for WorkspaceDaemonAdapter {
    fn status(&self) -> Result<DaemonEvidence, DaemonControlError> {
        use crate::ports::extension_watch::DaemonOperation;

        let status = self
            .runtime
            .block_on(self.client.status())
            .map_err(|error| self.map_error(error, DaemonOperation::Status, false))?;
        *self
            .observed_generation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(status.generation);
        Ok(self.evidence(&status, None))
    }

    fn shutdown(&self) -> Result<(), DaemonControlError> {
        use crate::ports::extension_watch::DaemonOperation;

        self.runtime
            .block_on(self.client.shutdown())
            .map_err(|error| self.map_error(error, DaemonOperation::Shutdown, true))
    }

    fn shutdown_and_wait(
        &self,
        cancellation: &dyn CancellationSignal,
    ) -> Result<(), DaemonControlError> {
        use crate::ports::extension_watch::DaemonOperation;

        // The control reply precedes teardown. Spawning while the old daemon
        // still holds its lock would consume an attempt and trigger rollback.
        self.shutdown()?;
        self.runtime
            .block_on(self.client.wait_for_predecessor_release(cancellation))
            .map_err(|error| self.map_error(error, DaemonOperation::Shutdown, true))
    }

    fn spawn(&self) -> Result<crate::ports::extension_watch::DaemonProcess, DaemonControlError> {
        use crate::ports::extension_watch::DaemonOperation;

        let child = self
            .runtime
            .block_on(self.client.spawn())
            .map_err(|error| self.map_error(error, DaemonOperation::Spawn, false))?;
        let predecessor_generation = *self
            .observed_generation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Ok(
            crate::ports::extension_watch::DaemonProcess::new_for_adapter_with_state(
                WorkspaceDaemonProcessState {
                    child: Some(child),
                    predecessor_generation,
                },
                || {},
            ),
        )
    }

    fn wait_ready(
        &self,
        process: &mut crate::ports::extension_watch::DaemonProcess,
        expectation: &RestartExpectation,
        cancellation: &dyn CancellationSignal,
    ) -> Result<DaemonEvidence, DaemonControlError> {
        use crate::ports::extension_watch::DaemonOperation;

        let state = process
            .adapter_state_mut::<WorkspaceDaemonProcessState>()
            .ok_or_else(|| DaemonControlError::WaitFailed {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            })?;
        let predecessor_generation = state.predecessor_generation;
        // Own the child until verification succeeds. Every early return reaps it.
        let mut child = state
            .child
            .take()
            .ok_or_else(|| DaemonControlError::WaitFailed {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            })?;
        if cancellation.is_cancelled() {
            return Err(DaemonControlError::Cancelled {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            });
        }
        if expectation.project != self.project {
            return Err(DaemonControlError::StatusFailed {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            });
        }
        let remaining = expectation
            .deadline
            .map(|deadline| Duration::from_millis(deadline.0.saturating_sub(self.clock.now().0)));
        if remaining.is_some_and(|remaining| remaining.is_zero()) {
            return Err(DaemonControlError::WaitFailed {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            });
        }
        let operation = async {
            let first = self.client.wait_ready(&mut child, cancellation).await?;
            let (final_status, tools) = self
                .client
                .advertised_tools_snapshot(&expectation.extension, cancellation)
                .await?;
            Ok::<_, WorkspaceDaemonClientError>((first, tools, final_status))
        };
        let result = match remaining {
            Some(remaining) => self
                .runtime
                .block_on(async { tokio::time::timeout(remaining, operation).await })
                .map_err(|_| DaemonControlError::WaitFailed {
                    project: self.project.clone(),
                    operation: DaemonOperation::WaitReady,
                })?,
            None => self.runtime.block_on(operation),
        };
        let result =
            result.map_err(|error| self.map_error(error, DaemonOperation::WaitReady, false))?;
        let (first, tools, final_status) = result;
        if cancellation.is_cancelled() {
            return Err(DaemonControlError::Cancelled {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            });
        }
        if predecessor_generation == Some(first.generation)
            || !matches!(final_status.lifecycle, DaemonLifecycle::Ready)
            || !matches!(final_status.workspace, CapabilityReadiness::Ready)
            || first.generation != final_status.generation
            || !matches!(first.lifecycle, DaemonLifecycle::Ready)
            || !matches!(first.workspace, CapabilityReadiness::Ready)
        {
            return Err(DaemonControlError::StatusFailed {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
            });
        }
        if tools != expectation.tools {
            return Err(DaemonControlError::ToolMismatch {
                project: self.project.clone(),
                operation: DaemonOperation::WaitReady,
                expected: expectation.tools.clone(),
                actual: tools,
            });
        }
        *self
            .observed_generation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(final_status.generation);
        child.verified_handoff();
        process.disarm_cleanup();
        Ok(self.evidence(&final_status, Some(expectation.tools.clone())))
    }
}

pub struct ExtensionWatchAdapter<W, B, I, D, C> {
    watcher: W,
    builder: B,
    installation: I,
    daemon: D,
    clock: C,
}

impl<W, B, I, D, C> ExtensionWatchAdapter<W, B, I, D, C> {
    pub fn new(watcher: W, builder: B, installation: I, daemon: D, clock: C) -> Self {
        Self {
            watcher,
            builder,
            installation,
            daemon,
            clock,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchSessionSummary {
    pub extension: ExtensionId,
    pub final_phase: WatchPhase,
    pub latest_revision: InputRevision,
    pub verified_build: Option<BuildId>,
    pub restart_attempts: u32,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ExtensionWatchError {
    Transition(WatchTransitionError),
    Subscription(ChangeSubscriptionError),
    Build(BuildError),
    Installation(InstallationError),
    Daemon(DaemonControlError),
    Activation(ActivationError),
    Diagnostics(DiagnosticError),
    Cancellation(CancellationError),
}

#[allow(clippy::result_large_err)]
pub fn run_watch_extension<W, B, I, D, C>(
    adapter: &mut ExtensionWatchAdapter<W, B, I, D, C>,
    command: ValidatedWatchExtensionArgs,
    policy: ExtensionWatchConfig,
    cancellation: &dyn CancellationSignal,
    status: &mut dyn WatchStatusSink,
) -> Result<WatchSessionSummary, ExtensionWatchError>
where
    W: ChangeSubscriptionPort,
    B: SupervisedBuildPort,
    I: StagedInstallationPort,
    D: WorkspaceDaemonPort,
    C: MonotonicClockPort,
{
    let restart_limit = std::num::NonZeroU32::new(policy.restart_attempt_limit).ok_or(
        ExtensionWatchError::Transition(WatchTransitionError::InvalidPolicy {
            field: "restart_attempt_limit",
            value: u64::from(policy.restart_attempt_limit),
        }),
    )?;
    let mut reducer = ExtensionWatchReducer::new(WatchPolicy {
        grouping_interval_ms: policy.grouping_interval_ms,
        restart_attempt_limit: restart_limit,
        final_guard_max_age_ms: FINAL_GUARD_MAX_AGE_MS,
    })
    .map_err(ExtensionWatchError::Transition)?;
    let prepared = prepare_inputs(&command).ok_or_else(|| {
        ExtensionWatchError::Subscription(ChangeSubscriptionError::SubscribeFailed {
            extension: command.extension.clone(),
            path: None,
        })
    })?;
    let manifest =
        workspace_relative_path(&command.workspace_root, &command.manifest).ok_or_else(|| {
            ExtensionWatchError::Installation(InstallationError::StageFailed {
                build_id: BuildId {
                    revision: InputRevision(0),
                    digest: ContentHash::new([0; 32]),
                },
                path: RelativePath::new("extension.toml"),
            })
        })?;
    let labels = watch_session_labels(&command, &prepared, restart_limit);
    let effects = VecDeque::from(
        reducer
            .apply(WatchEvent::Started { labels })
            .map_err(ExtensionWatchError::Transition)?,
    );
    ForegroundSession {
        watcher: &adapter.watcher,
        builder: &adapter.builder,
        installation: &adapter.installation,
        daemon: &adapter.daemon,
        clock: &adapter.clock,
        status,
        cancellation,
        cancellation_coordinator: CancellationCoordinator::new(
            cancellation,
            &adapter.builder,
            &adapter.installation,
        ),
        extension: command.extension,
        manifest,
        artifact: prepared.artifact,
        roots: prepared.roots,
        argv: command.build_argv,
        policy,
        reducer,
        effects,
        subscription: None,
        build_handle: None,
        build_outcome: None,
        staged: None,
        candidate_tools: None,
        promotion: None,
        final_guard: None,
        daemon_project: None,
        restart_budget: RestartBudget::new(restart_limit),
        latest_revision: InputRevision(0),
        final_phase: WatchPhase::Starting,
        verified_build: None,
        restart_attempts: 0,
        cancellation_started: false,
        group_deadline: None,
    }
    .run()
}

struct ForegroundSession<'a> {
    watcher: &'a dyn ChangeSubscriptionPort,
    builder: &'a dyn SupervisedBuildPort,
    installation: &'a dyn StagedInstallationPort,
    daemon: &'a dyn WorkspaceDaemonPort,
    clock: &'a dyn MonotonicClockPort,
    status: &'a mut dyn WatchStatusSink,
    cancellation: &'a dyn CancellationSignal,
    cancellation_coordinator: CancellationCoordinator<'a>,
    extension: ExtensionId,
    manifest: RelativePath,
    artifact: RelativePath,
    roots: BTreeSet<RelativePath>,
    argv: Vec<String>,
    policy: ExtensionWatchConfig,
    reducer: ExtensionWatchReducer,
    effects: VecDeque<WatchEffect>,
    subscription: Option<ChangeSubscription>,
    build_handle: Option<BuildHandle>,
    build_outcome: Option<BuildOutcome>,
    staged: Option<StagedExtension>,
    candidate_tools: Option<BTreeSet<String>>,
    promotion: Option<PromotionEvidence>,
    final_guard: Option<GuardSnapshot>,
    daemon_project: Option<String>,
    restart_budget: RestartBudget,
    latest_revision: InputRevision,
    final_phase: WatchPhase,
    verified_build: Option<BuildId>,
    restart_attempts: u32,
    cancellation_started: bool,
    group_deadline: Option<MonotonicMillis>,
}

#[allow(clippy::result_large_err)]
impl ForegroundSession<'_> {
    fn apply(&mut self, event: WatchEvent) -> Result<(), ExtensionWatchError> {
        self.effects.extend(
            self.reducer
                .apply(event)
                .map_err(ExtensionWatchError::Transition)?,
        );
        Ok(())
    }

    fn drain(&mut self) -> Result<(), ExtensionWatchError> {
        drain_revisions(
            self.watcher,
            self.subscription.as_mut(),
            self.clock,
            &mut self.reducer,
            &mut self.effects,
            &mut self.latest_revision,
        )
    }

    fn cancel(&mut self) -> Result<(), ExtensionWatchError> {
        request_cancellation(&mut self.reducer, &mut self.effects)?;
        self.cancellation_started = true;
        Ok(())
    }

    fn run(mut self) -> Result<WatchSessionSummary, ExtensionWatchError> {
        loop {
            let Some(effect) = self.effects.pop_front() else {
                if self.cancellation.is_cancelled() && !self.cancellation_started {
                    self.cancel()?;
                    continue;
                }
                self.wait_for_input()?;
                continue;
            };

            if self.cancellation.is_cancelled()
                && !self.cancellation_started
                && !matches!(effect, WatchEffect::CancelOutstanding)
            {
                self.cancel()?;
                continue;
            }

            match effect {
                WatchEffect::Emit { event } => {
                    self.final_phase = event.phase;
                    self.restart_attempts = event.attempts;
                    emit_watch_status(self.status, &event)
                        .map_err(ExtensionWatchError::Diagnostics)?;
                }
                WatchEffect::Subscribe => {
                    self.subscription = Some(
                        self.watcher
                            .subscribe(ChangeSubscriptionRequest {
                                extension: self.extension.clone(),
                                roots: self.roots.clone(),
                            })
                            .map_err(ExtensionWatchError::Subscription)?,
                    );
                }
                WatchEffect::ScanInputs => {
                    let active = self.subscription.as_ref().ok_or_else(|| {
                        ExtensionWatchError::Transition(WatchTransitionError::InvalidTransition {
                            phase: self.final_phase,
                            event: WatchEvent::InputsReady {
                                at: self.clock.now(),
                            },
                        })
                    })?;
                    let snapshot = self
                        .watcher
                        .scan_inputs(active)
                        .map_err(ExtensionWatchError::Subscription)?;
                    self.latest_revision = self.latest_revision.max(snapshot.revision);
                }
                WatchEffect::DrainThroughBarrier => {
                    self.drain()?;
                    self.apply(WatchEvent::InputsReady {
                        at: self.clock.now(),
                    })?;
                }
                WatchEffect::ScheduleGroup { deadline } => {
                    self.group_deadline = Some(deadline);
                }
                WatchEffect::Build { revision } => {
                    self.build(revision)?;
                    continue;
                }
                WatchEffect::Stage { build_id } => {
                    self.stage(build_id)?;
                    continue;
                }
                WatchEffect::Discard { build_id } => {
                    if self
                        .staged
                        .as_ref()
                        .is_some_and(|candidate| candidate.build_id == build_id)
                    {
                        self.installation
                            .discard_uncommitted(self.staged.take().expect("matching stage exists"))
                            .map_err(ExtensionWatchError::Installation)?;
                    }
                }
                WatchEffect::CheckGuard | WatchEffect::CheckFinalGuard => {
                    self.check_guard(matches!(effect, WatchEffect::CheckFinalGuard))?;
                    continue;
                }
                WatchEffect::ActivationDeferred { build_id, .. } => {
                    if let Some(candidate) = self
                        .staged
                        .as_ref()
                        .filter(|candidate| candidate.build_id == build_id)
                    {
                        candidate.disarm_cleanup();
                    }
                }
                WatchEffect::Promote { build_id } => self.promote(build_id)?,
                WatchEffect::ActivateAndVerify { build_id } => {
                    self.activate(build_id)?;
                    continue;
                }
                WatchEffect::CancelOutstanding => self.finish_cancellation()?,
                WatchEffect::Stop => {
                    return Ok(WatchSessionSummary {
                        extension: self.extension,
                        final_phase: self.final_phase,
                        latest_revision: self.latest_revision,
                        verified_build: self.verified_build,
                        restart_attempts: self.restart_attempts,
                    });
                }
            }

            self.poll_change()?;
        }
    }

    fn wait_for_input(&mut self) -> Result<(), ExtensionWatchError> {
        let Some(active_subscription) = self.subscription.as_mut() else {
            return Err(ExtensionWatchError::Transition(
                WatchTransitionError::InvalidTransition {
                    phase: self.final_phase,
                    event: WatchEvent::InputsReady {
                        at: self.clock.now(),
                    },
                },
            ));
        };
        match self
            .watcher
            .next_relevant_change(active_subscription)
            .map_err(ExtensionWatchError::Subscription)?
        {
            Some(change) => {
                self.latest_revision = self.latest_revision.max(change.revision);
                self.apply(WatchEvent::Changed {
                    at: self.clock.now(),
                })?;
            }
            None => {
                if let Some(deadline) = self.group_deadline {
                    let now = self.clock.now();
                    if now >= deadline {
                        self.group_deadline = None;
                        self.apply(WatchEvent::GroupElapsed { at: now })?;
                        return Ok(());
                    }
                    let remaining_ms = deadline.0.saturating_sub(now.0);
                    thread::sleep(Duration::from_millis(remaining_ms.clamp(1, 10)));
                } else {
                    thread::yield_now();
                }
            }
        }
        Ok(())
    }

    fn poll_change(&mut self) -> Result<(), ExtensionWatchError> {
        if !self
            .effects
            .iter()
            .any(|effect| matches!(effect, WatchEffect::Stop))
            && let Some(active_subscription) = self.subscription.as_mut()
            && let Some(change) = self
                .watcher
                .next_relevant_change(active_subscription)
                .map_err(ExtensionWatchError::Subscription)?
        {
            self.latest_revision = self.latest_revision.max(change.revision);
            self.apply(WatchEvent::Changed {
                at: self.clock.now(),
            })?;
        }
        Ok(())
    }

    fn build(&mut self, revision: InputRevision) -> Result<(), ExtensionWatchError> {
        self.drain()?;
        let handle = match self.builder.start(
            BuildRequest {
                revision,
                extension: self.extension.clone(),
                artifact: self.artifact.clone(),
                argv: self.argv.clone(),
            },
            self.cancellation,
        ) {
            Ok(handle) => handle,
            Err(BuildError::Cancelled { .. }) if self.cancellation.is_cancelled() => {
                self.cancel()?;
                return Ok(());
            }
            Err(error) => return Err(ExtensionWatchError::Build(error)),
        };
        self.build_handle = Some(handle);
        if self.cancellation.is_cancelled() {
            self.cancel()?;
            return Ok(());
        }
        let outcome = match self.builder.wait(
            self.build_handle
                .as_mut()
                .expect("build handle was just stored"),
            self.cancellation,
        ) {
            Ok(outcome) => outcome,
            Err(BuildError::Cancelled { .. }) if self.cancellation.is_cancelled() => {
                self.cancel()?;
                return Ok(());
            }
            Err(error) if recoverable_build_failure(&error).is_some() => {
                let (revision, exit) = recoverable_build_failure(&error)
                    .expect("guard established a recoverable build failure");
                self.build_handle.take();
                self.apply(WatchEvent::BuildFailed { revision, exit })?;
                return Ok(());
            }
            Err(error) => return Err(ExtensionWatchError::Build(error)),
        };
        self.build_handle.take();
        self.drain()?;
        if outcome.build_id.revision != self.latest_revision {
            self.apply(WatchEvent::Superseded)?;
        } else {
            let build_id = outcome.build_id;
            self.build_outcome = Some(outcome);
            self.apply(WatchEvent::Built { build_id })?;
        }
        self.poll_change()
    }

    fn stage(&mut self, build_id: BuildId) -> Result<(), ExtensionWatchError> {
        self.drain()?;
        let outcome = self.build_outcome.take().ok_or({
            ExtensionWatchError::Transition(WatchTransitionError::InvalidTransition {
                phase: self.final_phase,
                event: WatchEvent::Validated { build_id },
            })
        })?;
        let stage_result = self.installation.stage(StageRequest {
            extension: self.extension.clone(),
            manifest: self.manifest.clone(),
            artifact: self.artifact.clone(),
            build: outcome,
        });
        self.drain()?;
        if build_id.revision != self.latest_revision {
            if let Ok(candidate) = stage_result {
                self.staged = Some(candidate);
            }
            self.apply(WatchEvent::Superseded)?;
            return Ok(());
        }
        match stage_result {
            Ok(candidate) => {
                self.candidate_tools = Some(candidate.tools.clone());
                self.staged = Some(candidate);
                self.apply(WatchEvent::Validated { build_id })?;
            }
            Err(InstallationError::Validation(_)) => {
                self.apply(WatchEvent::ValidationFailed { build_id })?;
            }
            Err(error) => {
                self.apply(WatchEvent::ValidationFailed { build_id })?;
                drain_terminal_effects(
                    &mut self.effects,
                    self.status,
                    &mut self.final_phase,
                    &mut self.restart_attempts,
                )?;
                return Err(ExtensionWatchError::Installation(error));
            }
        }
        self.poll_change()
    }

    fn check_guard(&mut self, final_check: bool) -> Result<(), ExtensionWatchError> {
        if final_check {
            self.drain()?;
        }
        let guard_result = {
            let observer = |_event| Ok(());
            let activation =
                DaemonActivationAdapter::new(self.daemon, self.installation, self.clock, &observer);
            activation.evaluate_guard_with_project(self.policy.dedicated_workspace)
        };
        self.drain()?;
        if self
            .staged
            .as_ref()
            .is_some_and(|candidate| candidate.build_id.revision != self.latest_revision)
        {
            self.apply(WatchEvent::Superseded)?;
            return Ok(());
        }
        let (snapshot, project) = guard_result.map_err(ExtensionWatchError::Daemon)?;
        self.daemon_project = Some(project);
        let now = snapshot.checked_at;
        if final_check {
            self.final_guard = Some(snapshot);
        }
        self.apply(WatchEvent::GuardChecked { snapshot, now })?;
        self.poll_change()
    }

    fn promote(&mut self, build_id: BuildId) -> Result<(), ExtensionWatchError> {
        self.drain()?;
        let candidate = self.staged.as_ref().ok_or({
            ExtensionWatchError::Transition(WatchTransitionError::InvalidTransition {
                phase: self.final_phase,
                event: WatchEvent::PromotionFailed { build_id },
            })
        })?;
        match self.installation.promote(candidate) {
            Ok(evidence) => {
                let rollback = evidence.rollback.as_ref().map(|value| value.build_id);
                self.promotion = Some(evidence);
                self.staged.take();
                self.apply(WatchEvent::Promoted {
                    active: build_id,
                    rollback,
                })?;
            }
            Err(error) => {
                self.apply(WatchEvent::PromotionFailed { build_id })?;
                drain_terminal_effects(
                    &mut self.effects,
                    self.status,
                    &mut self.final_phase,
                    &mut self.restart_attempts,
                )?;
                return Err(ExtensionWatchError::Installation(error));
            }
        }
        Ok(())
    }

    fn activate(&mut self, build_id: BuildId) -> Result<(), ExtensionWatchError> {
        let attempts = self.restart_budget.attempts();
        let invalid = |reason, attempts| {
            ExtensionWatchError::Transition(WatchTransitionError::InvalidTransition {
                phase: self.final_phase,
                event: WatchEvent::ActivationFailed {
                    reason,
                    attempts,
                    location: None,
                },
            })
        };
        let evidence = self
            .promotion
            .take()
            .filter(|evidence| evidence.staged == build_id && evidence.active == build_id)
            .ok_or_else(|| invalid(WatchReason::TerminalFailure, attempts))?;
        let expected_tools = self
            .candidate_tools
            .take()
            .ok_or_else(|| invalid(WatchReason::TerminalFailure, 0))?;
        let expectation = RestartExpectation {
            project: self
                .daemon_project
                .clone()
                .ok_or_else(|| invalid(WatchReason::TerminalFailure, attempts))?,
            extension: self.extension.clone(),
            tools: expected_tools,
            deadline: None,
        };
        let guard = self
            .final_guard
            .ok_or_else(|| invalid(WatchReason::GuardExpired, attempts))?;

        let (result, observer_error) = {
            let observer_failure = RefCell::new(None);
            let reducer_cell = RefCell::new(&mut self.reducer);
            let status_cell = RefCell::new(&mut *self.status);
            let observer = |event| {
                let emitted = reducer_cell.borrow_mut().apply(event)?;
                for effect in emitted {
                    match effect {
                        WatchEffect::Emit { event } => {
                            if emit_watch_status(&mut **status_cell.borrow_mut(), &event).is_err() {
                                observer_failure.replace(Some(DiagnosticError::WriteFailed));
                            }
                        }
                        _ => {
                            return Err(WatchTransitionError::InvalidTransition {
                                phase: self.final_phase,
                                event: WatchEvent::ActivationFailed {
                                    reason: WatchReason::TerminalFailure,
                                    attempts: 0,
                                    location: None,
                                },
                            });
                        }
                    }
                }
                Ok(())
            };
            let activation =
                DaemonActivationAdapter::new(self.daemon, self.installation, self.clock, &observer);
            let result = activation.activate_and_verify(
                evidence,
                expectation,
                guard,
                &mut self.restart_budget,
                self.cancellation,
            );
            (result, observer_failure.into_inner())
        };
        if let Some(error) = observer_error {
            return Err(ExtensionWatchError::Diagnostics(error));
        }
        match result {
            Ok(ActivationEvidence::Activated {
                build_id, attempts, ..
            }) => {
                self.verified_build = Some(build_id);
                self.restart_attempts = attempts;
                self.apply(WatchEvent::Activated { build_id, attempts })?;
            }
            Ok(ActivationEvidence::Recovered {
                failed,
                restored,
                attempts,
                ..
            }) => {
                self.verified_build = Some(restored);
                self.restart_attempts = attempts;
                self.apply(WatchEvent::Recovered {
                    failed,
                    restored,
                    attempts,
                })?;
            }
            Err(error) => {
                if self.cancellation.is_cancelled()
                    && matches!(
                        &error,
                        ActivationError::Shutdown(DaemonControlError::Cancelled { .. })
                            | ActivationError::Restart(DaemonControlError::Cancelled { .. })
                            | ActivationError::Verification(DaemonControlError::Cancelled { .. })
                    )
                {
                    self.cancel()?;
                    return Ok(());
                }
                let (reason, location) = activation_failure_status(&error);
                self.apply(WatchEvent::ActivationFailed {
                    reason,
                    attempts: self.restart_budget.attempts(),
                    location,
                })?;
                drain_terminal_effects(
                    &mut self.effects,
                    self.status,
                    &mut self.final_phase,
                    &mut self.restart_attempts,
                )?;
                return Err(ExtensionWatchError::Activation(error));
            }
        }
        self.poll_change()
    }

    fn finish_cancellation(&mut self) -> Result<(), ExtensionWatchError> {
        self.cancellation_coordinator
            .cancel_build_and_stage(self.build_handle.take(), self.staged.take())
            .map_err(ExtensionWatchError::Cancellation)?;
        let mut acknowledged = Vec::new();
        let evidence = self
            .cancellation_coordinator
            .acknowledge(&mut self.reducer, &mut acknowledged)
            .map_err(ExtensionWatchError::Cancellation)?;
        self.verified_build = evidence.preserved_verified_build.or(self.verified_build);
        append_effects(&mut self.effects, acknowledged);
        Ok(())
    }
}

fn recoverable_build_failure(error: &BuildError) -> Option<(InputRevision, WatchExit)> {
    match *error {
        BuildError::NonZeroExit { revision, code } => Some((revision, WatchExit::Exited { code })),
        BuildError::Signalled { revision } => Some((revision, WatchExit::Signalled)),
        BuildError::OtherFailure { revision } => Some((revision, WatchExit::OtherFailure)),
        _ => None,
    }
}

fn append_effects(queue: &mut VecDeque<WatchEffect>, effects: Vec<WatchEffect>) {
    queue.extend(effects);
}

#[allow(clippy::result_large_err)]
fn drain_revisions<W: ChangeSubscriptionPort + ?Sized, C: MonotonicClockPort + ?Sized>(
    watcher: &W,
    subscription: Option<&mut ChangeSubscription>,
    clock: &C,
    reducer: &mut ExtensionWatchReducer,
    effects: &mut VecDeque<WatchEffect>,
    latest_revision: &mut InputRevision,
) -> Result<(), ExtensionWatchError> {
    let active = subscription.ok_or_else(|| {
        ExtensionWatchError::Subscription(ChangeSubscriptionError::Closed {
            extension: ExtensionId::new("watch"),
            path: None,
        })
    })?;
    for change in watcher
        .drain_through_barrier(active)
        .map_err(ExtensionWatchError::Subscription)?
    {
        *latest_revision = (*latest_revision).max(change.revision);
        append_effects(
            effects,
            reducer
                .apply(WatchEvent::Changed { at: clock.now() })
                .map_err(ExtensionWatchError::Transition)?,
        );
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn request_cancellation(
    reducer: &mut ExtensionWatchReducer,
    effects: &mut VecDeque<WatchEffect>,
) -> Result<(), ExtensionWatchError> {
    let requested = reducer
        .apply(WatchEvent::CancelRequested)
        .map_err(|error| ExtensionWatchError::Cancellation(CancellationError::Transition(error)))?;
    effects.clear();
    append_effects(effects, requested);
    Ok(())
}

#[allow(clippy::result_large_err)]
fn drain_terminal_effects(
    effects: &mut VecDeque<WatchEffect>,
    status: &mut dyn WatchStatusSink,
    final_phase: &mut WatchPhase,
    restart_attempts: &mut u32,
) -> Result<(), ExtensionWatchError> {
    while let Some(effect) = effects.pop_front() {
        match effect {
            WatchEffect::Emit { event } => {
                *final_phase = event.phase;
                *restart_attempts = event.attempts;
                emit_watch_status(status, &event).map_err(ExtensionWatchError::Diagnostics)?;
            }
            WatchEffect::Stop => break,
            _ => {
                return Err(ExtensionWatchError::Transition(
                    WatchTransitionError::InvalidTransition {
                        phase: *final_phase,
                        event: WatchEvent::ActivationFailed {
                            reason: WatchReason::TerminalFailure,
                            attempts: *restart_attempts,
                            location: None,
                        },
                    },
                ));
            }
        }
    }
    Ok(())
}

fn activation_failure_status(error: &ActivationError) -> (WatchReason, Option<RelativePath>) {
    match error {
        ActivationError::GuardExpired { .. } => (WatchReason::GuardExpired, None),
        ActivationError::Shutdown(_) => (WatchReason::ShutdownFailed, None),
        ActivationError::Restart(_) => (WatchReason::RestartFailed, None),
        ActivationError::Verification(_) => (WatchReason::VerificationFailed, None),
        ActivationError::Recovery { location, .. } => {
            (WatchReason::RecoveryFailed, Some(location.clone()))
        }
        ActivationError::RetryLimitReached { .. } => (WatchReason::RetryLimitReached, None),
        ActivationError::Observer(_) => (WatchReason::TerminalFailure, None),
    }
}

fn workspace_relative_path(workspace: &Path, path: &Path) -> Option<RelativePath> {
    let relative = path.strip_prefix(workspace).ok()?;
    Some(RelativePath::new(
        relative.to_string_lossy().replace('\\', "/"),
    ))
}

fn watch_session_labels(
    command: &ValidatedWatchExtensionArgs,
    prepared: &PreparedInputs,
    limit: std::num::NonZeroU32,
) -> WatchStatusEvent {
    let workspace = command
        .workspace_root
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.trim().is_empty())
        .unwrap_or("workspace")
        .to_owned();
    let executable_basename = command
        .build_argv
        .first()
        .and_then(|value| Path::new(value).file_name())
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("build")
        .to_owned();
    WatchStatusEvent {
        workspace,
        extension: command.extension.clone(),
        daemon_target: "tower daemon".to_owned(),
        watched: prepared.roots.iter().cloned().collect(),
        ignored: Vec::new(),
        executable_basename,
        argument_labels: (0..command.build_argv.len())
            .map(|index| format!("arg[{index}]"))
            .collect(),
        phase: WatchPhase::Starting,
        severity: WatchSeverity::Info,
        reason: WatchReason::Started,
        revision: InputRevision(0),
        build_id: None,
        exit: None,
        other_clients: 0,
        active_dispatches: 0,
        attempts: 0,
        limit,
        recovery_location: None,
        reconnect_required: false,
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct SafeWatchStatus {
    workspace: String,
    extension: ExtensionId,
    daemon_target: String,
    watched: Vec<RelativePath>,
    ignored: Vec<RelativePath>,
    executable_basename: String,
    argument_labels: Vec<String>,
    phase: WatchPhase,
    severity: WatchSeverity,
    reason: WatchReason,
    revision: InputRevision,
    build_id: Option<BuildId>,
    exit: Option<WatchExit>,
    other_clients: usize,
    active_dispatches: usize,
    attempts: u32,
    limit: std::num::NonZeroU32,
    recovery_location: Option<RelativePath>,
    reconnect_required: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DiagnosticError {
    UnsupportedField { field: &'static str },
    WriteFailed,
}

pub trait WatchStatusSink {
    fn emit(&mut self, event: SafeWatchStatus) -> Result<(), DiagnosticError>;
}

pub struct ForegroundWatchStatusSink<W> {
    writer: W,
}

impl<W> ForegroundWatchStatusSink<W> {
    pub fn new(writer: W) -> Self {
        Self { writer }
    }
}

impl<W: Write> WatchStatusSink for ForegroundWatchStatusSink<W> {
    fn emit(&mut self, event: SafeWatchStatus) -> Result<(), DiagnosticError> {
        let guidance = watch_guidance(&event);
        let watched = event
            .watched
            .iter()
            .map(RelativePath::as_str)
            .collect::<Vec<_>>();
        let ignored = event
            .ignored
            .iter()
            .map(RelativePath::as_str)
            .collect::<Vec<_>>();
        let build_id = event.build_id.map(|build_id| WireBuildId {
            revision: build_id.revision.0,
            digest: lowercase_digest(build_id.digest.as_bytes()),
        });
        let exit = event.exit.map(WireWatchExit::from);
        let record = WireWatchStatus {
            workspace: &event.workspace,
            extension: event.extension.as_str(),
            daemon_target: &event.daemon_target,
            watched,
            ignored,
            executable_basename: &event.executable_basename,
            argument_labels: &event.argument_labels,
            phase: watch_phase_name(event.phase),
            severity: watch_severity_name(event.severity),
            reason: watch_reason_name(event.reason),
            revision: event.revision.0,
            build_id,
            exit,
            other_clients: event.other_clients,
            active_dispatches: event.active_dispatches,
            attempts: event.attempts,
            limit: event.limit.get(),
            recovery_location: event.recovery_location.as_ref().map(RelativePath::as_str),
            reconnect_required: event.reconnect_required,
            guidance,
        };

        let mut bytes = serde_json::to_vec(&record).map_err(|_| DiagnosticError::WriteFailed)?;
        bytes.push(b'\n');
        self.writer
            .write_all(&bytes)
            .map_err(|_| DiagnosticError::WriteFailed)
    }
}

pub(crate) fn format_watch_status(
    event: &WatchStatusEvent,
) -> Result<SafeWatchStatus, DiagnosticError> {
    validate_stable_label(&event.workspace, "workspace")?;
    validate_stable_label(event.extension.as_str(), "extension")?;
    validate_stable_label(&event.daemon_target, "daemon_target")?;
    validate_relative_paths(&event.watched, "watched")?;
    validate_relative_paths(&event.ignored, "ignored")?;
    if event.executable_basename.is_empty() || event.executable_basename.contains(['/', '\\']) {
        return Err(DiagnosticError::UnsupportedField {
            field: "executable_basename",
        });
    }
    if event
        .argument_labels
        .iter()
        .enumerate()
        .any(|(index, label)| label != &format!("arg[{index}]"))
    {
        return Err(DiagnosticError::UnsupportedField {
            field: "argument_labels",
        });
    }
    if event
        .recovery_location
        .as_ref()
        .is_some_and(|path| !is_workspace_relative(path))
    {
        return Err(DiagnosticError::UnsupportedField {
            field: "recovery_location",
        });
    }

    Ok(SafeWatchStatus {
        workspace: event.workspace.clone(),
        extension: event.extension.clone(),
        daemon_target: event.daemon_target.clone(),
        watched: event.watched.clone(),
        ignored: event.ignored.clone(),
        executable_basename: event.executable_basename.clone(),
        argument_labels: event.argument_labels.clone(),
        phase: event.phase,
        severity: event.severity,
        reason: event.reason,
        revision: event.revision,
        build_id: event.build_id,
        exit: event.exit,
        other_clients: event.other_clients,
        active_dispatches: event.active_dispatches,
        attempts: event.attempts,
        limit: event.limit,
        recovery_location: event.recovery_location.clone(),
        reconnect_required: event.reconnect_required,
    })
}

pub(crate) fn emit_watch_status(
    sink: &mut (impl WatchStatusSink + ?Sized),
    event: &WatchStatusEvent,
) -> Result<(), DiagnosticError> {
    sink.emit(format_watch_status(event)?)
}

#[derive(Serialize)]
struct WireWatchStatus<'a> {
    workspace: &'a str,
    extension: &'a str,
    daemon_target: &'a str,
    watched: Vec<&'a str>,
    ignored: Vec<&'a str>,
    executable_basename: &'a str,
    argument_labels: &'a [String],
    phase: &'static str,
    severity: &'static str,
    reason: &'static str,
    revision: u64,
    build_id: Option<WireBuildId>,
    exit: Option<WireWatchExit>,
    other_clients: usize,
    active_dispatches: usize,
    attempts: u32,
    limit: u32,
    recovery_location: Option<&'a str>,
    reconnect_required: bool,
    guidance: Option<String>,
}

#[derive(Serialize)]
struct WireBuildId {
    revision: u64,
    digest: String,
}

#[derive(Serialize)]
#[serde(untagged)]
enum WireWatchExit {
    Exited { exited: i32 },
    Label(&'static str),
}

impl From<WatchExit> for WireWatchExit {
    fn from(exit: WatchExit) -> Self {
        match exit {
            WatchExit::Exited { code } => Self::Exited { exited: code },
            WatchExit::Signalled => Self::Label("signalled"),
            WatchExit::OtherFailure => Self::Label("other_failure"),
        }
    }
}

fn validate_stable_label(value: &str, field: &'static str) -> Result<(), DiagnosticError> {
    if value.trim().is_empty() {
        return Err(DiagnosticError::UnsupportedField { field });
    }
    Ok(())
}

fn validate_relative_paths(
    paths: &[RelativePath],
    field: &'static str,
) -> Result<(), DiagnosticError> {
    if paths.iter().any(|path| !is_workspace_relative(path)) {
        return Err(DiagnosticError::UnsupportedField { field });
    }
    Ok(())
}

fn is_workspace_relative(path: &RelativePath) -> bool {
    let value = path.as_str();
    let bytes = value.as_bytes();
    if value.is_empty()
        || value.starts_with('/')
        || value.contains('\\')
        || bytes
            .get(1)
            .is_some_and(|byte| *byte == b':' && bytes[0].is_ascii_alphabetic())
    {
        return false;
    }
    value
        .split('/')
        .all(|component| !component.is_empty() && component != "." && component != "..")
}

fn lowercase_digest(digest: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(64);
    for byte in digest {
        encoded.push(HEX[usize::from(byte >> 4)] as char);
        encoded.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    encoded
}

fn watch_guidance(event: &SafeWatchStatus) -> Option<String> {
    if event.phase == WatchPhase::Deferred {
        return Some(format!(
            "Wait for clients and work to finish in {}. Stop {}, install the retained stage for {}, then restart {}.",
            event.workspace, event.daemon_target, event.extension, event.daemon_target
        ));
    }
    if event.reason == WatchReason::ReconnectRequired {
        return Some(format!(
            "Reconnect all MCP clients of {} in {}.",
            event.daemon_target, event.workspace
        ));
    }
    event.recovery_location.as_ref().map(|location| {
        format!(
            "Inspect {} before restarting {}.",
            location.as_str(),
            event.daemon_target
        )
    })
}

fn watch_phase_name(phase: WatchPhase) -> &'static str {
    match phase {
        WatchPhase::Starting => "starting",
        WatchPhase::Watching => "watching",
        WatchPhase::Grouping => "grouping",
        WatchPhase::Building => "building",
        WatchPhase::Validating => "validating",
        WatchPhase::CheckingGuard => "checking_guard",
        WatchPhase::CheckingFinalGuard => "checking_final_guard",
        WatchPhase::Deferred => "deferred",
        WatchPhase::Promoting => "promoting",
        WatchPhase::Activating => "activating",
        WatchPhase::Restarting => "restarting",
        WatchPhase::Verifying => "verifying",
        WatchPhase::RollingBack => "rolling_back",
        WatchPhase::Recovering => "recovering",
        WatchPhase::Cancelling => "cancelling",
        WatchPhase::Cancelled => "cancelled",
        WatchPhase::Failed => "failed",
    }
}

fn watch_severity_name(severity: WatchSeverity) -> &'static str {
    match severity {
        WatchSeverity::Info => "info",
        WatchSeverity::Warning => "warning",
        WatchSeverity::Error => "error",
    }
}

fn watch_reason_name(reason: WatchReason) -> &'static str {
    match reason {
        WatchReason::Started => "started",
        WatchReason::ChangeGrouped => "change_grouped",
        WatchReason::BuildQueued => "build_queued",
        WatchReason::BuildStarted => "build_started",
        WatchReason::BuildSucceeded => "build_succeeded",
        WatchReason::BuildFailed => "build_failed",
        WatchReason::StaleBuild => "stale_build",
        WatchReason::ValidationStarted => "validation_started",
        WatchReason::Validated => "validated",
        WatchReason::ValidationFailed => "validation_failed",
        WatchReason::GuardChecked => "guard_checked",
        WatchReason::NotDedicated => "not_dedicated",
        WatchReason::DaemonNotReady => "daemon_not_ready",
        WatchReason::OtherClients => "other_clients",
        WatchReason::ActiveDispatches => "active_dispatches",
        WatchReason::GuardExpired => "guard_expired",
        WatchReason::Promoted => "promoted",
        WatchReason::PromotionFailed => "promotion_failed",
        WatchReason::ShutdownFailed => "shutdown_failed",
        WatchReason::ReconnectRequired => "reconnect_required",
        WatchReason::RestartStarted => "restart_started",
        WatchReason::RestartFailed => "restart_failed",
        WatchReason::VerificationStarted => "verification_started",
        WatchReason::VerificationFailed => "verification_failed",
        WatchReason::Activated => "activated",
        WatchReason::RollbackStarted => "rollback_started",
        WatchReason::RecoveryStarted => "recovery_started",
        WatchReason::Recovered => "recovered",
        WatchReason::RecoveryFailed => "recovery_failed",
        WatchReason::RetryLimitReached => "retry_limit_reached",
        WatchReason::Cancelled => "cancelled",
        WatchReason::TerminalFailure => "terminal_failure",
    }
}

#[derive(Clone)]
struct RootSpec {
    relative: RelativePath,
    absolute: PathBuf,
    directory: bool,
}

struct PreparedInputs {
    workspace: PathBuf,
    roots: BTreeSet<RelativePath>,
    artifact: RelativePath,
    exclusions: Arc<WorkspacePathExclusion>,
}

enum QueueItem {
    Change(PathBuf),
    Barrier(PathBuf),
}

struct SubscriptionState {
    extension: ExtensionId,
    workspace: PathBuf,
    roots: Vec<RootSpec>,
    artifact: RelativePath,
    exclusions: Arc<WorkspacePathExclusion>,
    receiver: Receiver<QueueItem>,
    watcher: Mutex<Option<RecommendedWatcher>>,
    barrier_directory: PathBuf,
    barrier_paths: Arc<Mutex<BTreeSet<PathBuf>>>,
    revision: Mutex<u64>,
    overflowed: Arc<AtomicBool>,
    closed: Arc<AtomicBool>,
    #[cfg(test)]
    test_sender: Sender<QueueItem>,
    #[cfg(test)]
    force_scan_failure: AtomicBool,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StartupStage {
    Subscribed,
    BeforeScan,
    Scanned,
    BeforeDrain,
    Drained,
}

pub struct WatchInputAdapter {
    args: ValidatedWatchExtensionArgs,
    prepared: Option<PreparedInputs>,
    active: Arc<Mutex<Weak<SubscriptionState>>>,
    #[cfg(test)]
    startup_hook: Option<Arc<dyn Fn(StartupStage) + Send + Sync>>,
}

pub struct SupervisedBuildAdapter {
    args: ValidatedWatchExtensionArgs,
    process_runner: Arc<dyn BuildProcessRunner>,
    active: Arc<Mutex<Option<Arc<BuildExecution>>>>,
}

#[cfg(test)]
type StageCreatedHook = Arc<dyn Fn(&Path) + Send + Sync>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InstallationOperation {
    #[cfg(test)]
    VerifyLayout,
    #[cfg(test)]
    PromoteFlushFile,
    #[cfg(test)]
    PromoteFlushDirectory,
    #[cfg(test)]
    PromoteActiveToRollbackRename,
    PromoteSyncParentOfActive,
    PromoteSyncParentOfRollback,
    #[cfg(test)]
    PromoteStageToActiveRename,
    PromoteSyncParentOfStage,
    PromoteSyncParentOfNewActive,
    #[cfg(test)]
    RestoreActiveToFailedRename,
    RestoreSyncParentOfActive,
    RestoreSyncParentOfFailed,
    #[cfg(test)]
    RestoreRollbackToActiveRename,
    RestoreSyncParentOfRollback,
    RestoreSyncParentOfNewActive,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InstallationFault {
    CrossDevice,
    Io,
}

#[cfg(test)]
type InstallationHook = Arc<
    dyn Fn(InstallationOperation, &RelativePath) -> Result<(), InstallationFault> + Send + Sync,
>;

pub struct StagedInstallationAdapter {
    workspace_root: PathBuf,
    installation_lock: Mutex<()>,
    #[cfg(test)]
    stage_created_hook: Option<StageCreatedHook>,
    #[cfg(test)]
    installation_hook: Option<InstallationHook>,
}

pub(crate) struct DaemonActivationAdapter<'a> {
    daemon: &'a dyn WorkspaceDaemonPort,
    installation: &'a dyn StagedInstallationPort,
    clock: &'a dyn MonotonicClockPort,
    observer: &'a dyn Fn(WatchEvent) -> Result<(), WatchTransitionError>,
}

pub(crate) struct CancellationCoordinator<'a> {
    #[allow(
        dead_code,
        reason = "read by the test-only cancellation checkpoint contract"
    )]
    signal: &'a dyn CancellationSignal,
    builder: &'a dyn SupervisedBuildPort,
    installation: &'a dyn StagedInstallationPort,
    cleanup_evidence: Option<CancellationEvidence>,
    cleanup_completed: bool,
    cleanup_error: Option<CancellationError>,
    acknowledgement: Option<CancellationEvidence>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CancellationBoundary {
    Grouping,
    Scan,
    Build,
    Validation,
    InitialGuard,
    FinalGuard,
    Promotion,
    Shutdown,
    Restart,
    Verification,
    Rollback,
    Recovery,
    QueuedPass,
}

#[cfg(test)]
impl CancellationBoundary {
    const fn phase(self) -> WatchPhase {
        match self {
            Self::Grouping => WatchPhase::Grouping,
            Self::Scan => WatchPhase::Starting,
            Self::Build => WatchPhase::Building,
            Self::Validation => WatchPhase::Validating,
            Self::InitialGuard => WatchPhase::CheckingGuard,
            Self::FinalGuard => WatchPhase::CheckingFinalGuard,
            Self::Promotion => WatchPhase::Promoting,
            Self::Shutdown => WatchPhase::Activating,
            Self::Restart => WatchPhase::Restarting,
            Self::Verification => WatchPhase::Verifying,
            Self::Rollback => WatchPhase::RollingBack,
            Self::Recovery => WatchPhase::Recovering,
            Self::QueuedPass => WatchPhase::Watching,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CancellationError {
    BuildCleanup(BuildError),
    StageCleanup(InstallationError),
    Transition(WatchTransitionError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CancellationEvidence {
    pub(crate) acknowledged_phase: WatchPhase,
    pub(crate) reaped_build: bool,
    pub(crate) discarded_uncommitted_stage: bool,
    pub(crate) preserved_verified_build: Option<BuildId>,
    pub(crate) preserved_rollback: Option<BuildId>,
}

impl<'a> CancellationCoordinator<'a> {
    pub(crate) fn new(
        signal: &'a dyn CancellationSignal,
        builder: &'a dyn SupervisedBuildPort,
        installation: &'a dyn StagedInstallationPort,
    ) -> Self {
        Self {
            signal,
            builder,
            installation,
            cleanup_evidence: None,
            cleanup_completed: false,
            cleanup_error: None,
            acknowledgement: None,
        }
    }

    #[allow(clippy::result_large_err)] // Frozen C001 API requires the typed CancellationError value.
    #[cfg(test)]
    pub(crate) fn checkpoint(&self, _phase: WatchPhase) -> Result<(), CancellationError> {
        if self.signal.is_cancelled() {
            return Err(CancellationError::Transition(
                WatchTransitionError::Cancelled,
            ));
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)] // Frozen C001 API requires the typed CancellationError value.
    pub(crate) fn cancel_build_and_stage(
        &mut self,
        build: Option<BuildHandle>,
        stage: Option<StagedExtension>,
    ) -> Result<CancellationEvidence, CancellationError> {
        if let Some(error) = &self.cleanup_error {
            return Err(error.clone());
        }

        let mut evidence = self
            .cleanup_evidence
            .clone()
            .unwrap_or(CancellationEvidence {
                acknowledged_phase: WatchPhase::Cancelling,
                reaped_build: false,
                discarded_uncommitted_stage: false,
                preserved_verified_build: None,
                preserved_rollback: None,
            });

        let build_result = build.map(|handle| self.builder.cancel_and_reap(handle));
        if matches!(build_result, Some(Ok(()))) {
            evidence.reaped_build = true;
        }

        let stage_result = stage.map(|staged| self.installation.discard_uncommitted(staged));
        if matches!(stage_result, Some(Ok(()))) {
            evidence.discarded_uncommitted_stage = true;
        }

        self.cleanup_evidence = Some(evidence.clone());
        let error = match (build_result, stage_result) {
            (Some(Err(error)), _) => Some(CancellationError::BuildCleanup(error)),
            (_, Some(Err(error))) => Some(CancellationError::StageCleanup(error)),
            _ => None,
        };
        self.cleanup_completed = error.is_none();
        if let Some(error) = error {
            self.cleanup_error = Some(error.clone());
            return Err(error);
        }
        Ok(evidence)
    }

    #[allow(clippy::result_large_err)] // Frozen C001 API requires the typed CancellationError value.
    pub(crate) fn acknowledge(
        &mut self,
        reducer: &mut ExtensionWatchReducer,
        effects: &mut Vec<WatchEffect>,
    ) -> Result<CancellationEvidence, CancellationError> {
        if let Some(evidence) = &self.acknowledgement {
            return Ok(evidence.clone());
        }

        if !self.cleanup_completed {
            let transition = reducer
                .clone()
                .apply(WatchEvent::CancellationAcknowledged)
                .err()
                .unwrap_or(WatchTransitionError::InvalidTransition {
                    phase: WatchPhase::Cancelling,
                    event: WatchEvent::CancellationAcknowledged,
                });
            return Err(CancellationError::Transition(transition));
        }

        let preserved_verified_build = reducer.verified_build();
        let preserved_rollback = reducer.rollback_build();
        let emitted = reducer
            .apply(WatchEvent::CancellationAcknowledged)
            .map_err(CancellationError::Transition)?;
        effects.extend(emitted);

        let mut evidence = self
            .cleanup_evidence
            .clone()
            .expect("completed cleanup always records evidence");
        evidence.acknowledged_phase = WatchPhase::Cancelled;
        evidence.preserved_verified_build = preserved_verified_build;
        evidence.preserved_rollback = preserved_rollback;
        self.acknowledgement = Some(evidence.clone());
        Ok(evidence)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ActivationEvidence {
    Activated {
        build_id: BuildId,
        daemon: DaemonEvidence,
        attempts: u32,
    },
    Recovered {
        failed: BuildId,
        restored: BuildId,
        daemon: DaemonEvidence,
        attempts: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivationError {
    Observer(WatchTransitionError),
    GuardExpired {
        age_ms: u64,
        max_age_ms: u64,
    },
    Shutdown(DaemonControlError),
    Restart(DaemonControlError),
    Verification(DaemonControlError),
    Recovery {
        candidate: BuildId,
        rollback: BuildId,
        attempts: u32,
        location: RelativePath,
    },
    RetryLimitReached {
        attempts: u32,
        limit: std::num::NonZeroU32,
    },
}

enum LaunchFailure {
    Observer(Box<WatchTransitionError>),
    Restart(DaemonControlError),
    Verification(DaemonControlError),
    RetryLimitReached {
        attempts: u32,
        limit: std::num::NonZeroU32,
    },
}

impl<'a> DaemonActivationAdapter<'a> {
    pub(crate) fn new(
        daemon: &'a dyn WorkspaceDaemonPort,
        installation: &'a dyn StagedInstallationPort,
        clock: &'a dyn MonotonicClockPort,
        observer: &'a dyn Fn(WatchEvent) -> Result<(), WatchTransitionError>,
    ) -> Self {
        Self {
            daemon,
            installation,
            clock,
            observer,
        }
    }

    #[cfg(test)]
    pub(crate) fn evaluate_guard(
        &self,
        dedicated: bool,
    ) -> Result<GuardSnapshot, DaemonControlError> {
        self.evaluate_guard_with_project(dedicated)
            .map(|(snapshot, _)| snapshot)
    }

    fn evaluate_guard_with_project(
        &self,
        dedicated: bool,
    ) -> Result<(GuardSnapshot, String), DaemonControlError> {
        let daemon = self.daemon.status()?;
        Ok((
            GuardSnapshot {
                dedicated_workspace: dedicated,
                daemon_ready: daemon.ready,
                other_clients: daemon.other_clients,
                active_dispatches: daemon.active_dispatches,
                checked_at: self.clock.now(),
            },
            daemon.project,
        ))
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn activate_and_verify(
        &self,
        promotion: PromotionEvidence,
        expected: RestartExpectation,
        final_guard: GuardSnapshot,
        budget: &mut RestartBudget,
        cancellation: &dyn CancellationSignal,
    ) -> Result<ActivationEvidence, ActivationError> {
        let age_ms = self.clock.now().0.saturating_sub(final_guard.checked_at.0);
        if age_ms > FINAL_GUARD_MAX_AGE_MS {
            return Err(ActivationError::GuardExpired {
                age_ms,
                max_age_ms: FINAL_GUARD_MAX_AGE_MS,
            });
        }

        if cancellation.is_cancelled() {
            return Err(ActivationError::Shutdown(DaemonControlError::Cancelled {
                project: expected.project,
                operation: crate::ports::extension_watch::DaemonOperation::Shutdown,
            }));
        }
        self.daemon
            .shutdown_and_wait(cancellation)
            .map_err(ActivationError::Shutdown)?;
        (self.observer)(WatchEvent::ShutdownCompleted).map_err(ActivationError::Observer)?;

        let candidate_failure =
            match self.launch_and_verify(promotion.active, &expected, budget, cancellation) {
                Ok(daemon) => {
                    return Ok(ActivationEvidence::Activated {
                        build_id: promotion.active,
                        daemon,
                        attempts: budget.attempts(),
                    });
                }
                Err(LaunchFailure::Observer(error)) => {
                    return Err(ActivationError::Observer(*error));
                }
                Err(LaunchFailure::RetryLimitReached { attempts, limit }) => {
                    return Err(ActivationError::RetryLimitReached { attempts, limit });
                }
                Err(LaunchFailure::Restart(error)) if is_cancelled_daemon_error(&error) => {
                    return Err(ActivationError::Restart(error));
                }
                Err(LaunchFailure::Restart(error)) => ActivationError::Restart(error),
                Err(LaunchFailure::Verification(error)) if is_cancelled_daemon_error(&error) => {
                    return Err(ActivationError::Verification(error));
                }
                Err(LaunchFailure::Verification(error)) => ActivationError::Verification(error),
            };

        let Some(rollback) = promotion.rollback else {
            return Err(candidate_failure);
        };
        (self.observer)(WatchEvent::RestoreStarted {
            rollback: rollback.build_id,
        })
        .map_err(ActivationError::Observer)?;

        let restored =
            self.installation
                .restore(&rollback)
                .map_err(|_| ActivationError::Recovery {
                    candidate: promotion.active,
                    rollback: rollback.build_id,
                    attempts: budget.attempts(),
                    location: rollback.location.clone(),
                })?;
        if restored.restored != rollback.build_id {
            return Err(ActivationError::Recovery {
                candidate: promotion.active,
                rollback: rollback.build_id,
                attempts: budget.attempts(),
                location: rollback.location,
            });
        }

        let recovery_expected = RestartExpectation {
            project: expected.project,
            extension: expected.extension,
            tools: rollback.tools,
            deadline: expected.deadline,
        };
        match self.launch_and_verify(rollback.build_id, &recovery_expected, budget, cancellation) {
            Ok(daemon) => Ok(ActivationEvidence::Recovered {
                failed: promotion.active,
                restored: rollback.build_id,
                daemon,
                attempts: budget.attempts(),
            }),
            Err(LaunchFailure::Observer(error)) => Err(ActivationError::Observer(*error)),
            Err(LaunchFailure::RetryLimitReached { attempts, limit }) => {
                Err(ActivationError::RetryLimitReached { attempts, limit })
            }
            Err(LaunchFailure::Restart(error)) if is_cancelled_daemon_error(&error) => {
                Err(ActivationError::Restart(error))
            }
            Err(LaunchFailure::Verification(error)) if is_cancelled_daemon_error(&error) => {
                Err(ActivationError::Verification(error))
            }
            Err(LaunchFailure::Restart(_) | LaunchFailure::Verification(_)) => {
                Err(ActivationError::Recovery {
                    candidate: promotion.active,
                    rollback: rollback.build_id,
                    attempts: budget.attempts(),
                    location: rollback.location,
                })
            }
        }
    }

    fn launch_and_verify(
        &self,
        build_id: BuildId,
        expected: &RestartExpectation,
        budget: &mut RestartBudget,
        cancellation: &dyn CancellationSignal,
    ) -> Result<DaemonEvidence, LaunchFailure> {
        use crate::ports::extension_watch::DaemonOperation;

        if cancellation.is_cancelled() {
            return Err(LaunchFailure::Restart(DaemonControlError::Cancelled {
                project: expected.project.clone(),
                operation: DaemonOperation::Spawn,
            }));
        }
        let attempts = budget.charge().map_err(|error| match error {
            WatchTransitionError::RetryLimitReached { attempts, limit } => {
                LaunchFailure::RetryLimitReached { attempts, limit }
            }
            other => LaunchFailure::Observer(Box::new(other)),
        })?;
        (self.observer)(WatchEvent::LaunchStarted { build_id, attempts })
            .map_err(|error| LaunchFailure::Observer(Box::new(error)))?;
        let mut process = self.daemon.spawn().map_err(LaunchFailure::Restart)?;
        (self.observer)(WatchEvent::VerificationStarted { build_id })
            .map_err(|error| LaunchFailure::Observer(Box::new(error)))?;
        self.daemon
            .wait_ready(&mut process, expected, cancellation)
            .map_err(LaunchFailure::Verification)
    }
}

fn is_cancelled_daemon_error(error: &DaemonControlError) -> bool {
    matches!(error, DaemonControlError::Cancelled { .. })
}

struct OwnedStageDirectory {
    path: PathBuf,
    directory: fs::File,
    identity: StageIdentity,
    armed: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct StageIdentity {
    device: u64,
    inode: u64,
}

impl OwnedStageDirectory {
    fn new(path: PathBuf, directory: fs::File) -> std::io::Result<Self> {
        let metadata = directory.metadata()?;
        Ok(Self {
            path,
            directory,
            identity: StageIdentity {
                device: metadata.dev(),
                inode: metadata.ino(),
            },
            armed: true,
        })
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OwnedStageDirectory {
    fn drop(&mut self) {
        if self.armed {
            let _ = remove_owned_stage(&self.path, self.identity);
        }
    }
}

impl StagedInstallationAdapter {
    pub fn new(workspace_root: PathBuf) -> Self {
        Self {
            workspace_root,
            installation_lock: Mutex::new(()),
            #[cfg(test)]
            stage_created_hook: None,
            #[cfg(test)]
            installation_hook: None,
        }
    }

    #[cfg(test)]
    fn with_stage_created_hook(mut self, hook: impl Fn(&Path) + Send + Sync + 'static) -> Self {
        self.stage_created_hook = Some(Arc::new(hook));
        self
    }

    #[cfg(test)]
    fn with_installation_hook(
        mut self,
        hook: impl Fn(InstallationOperation, &RelativePath) -> Result<(), InstallationFault>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.installation_hook = Some(Arc::new(hook));
        self
    }

    pub(crate) fn stage(
        &self,
        request: StageRequest,
    ) -> Result<StagedExtension, InstallationError> {
        let build_id = request.build.build_id;
        let (source_manifest, source_artifact, permissions) = self.validate_sources(&request)?;
        let (stage, mut owned_stage) = self.create_stage_directory(&request)?;
        #[cfg(test)]
        if let Some(hook) = &self.stage_created_hook {
            hook(&owned_stage.path);
        }
        let manifest_bytes = fs::read(&source_manifest).map_err(|_| {
            InstallationError::Validation(CandidateValidationError::ManifestRead {
                build_id,
                path: request.manifest.clone(),
            })
        })?;
        let mut staged_manifest_file = create_stage_file(
            &owned_stage.directory,
            Path::new("extension.toml"),
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .map_err(|_| InstallationError::StageFailed {
            build_id,
            path: request.manifest.clone(),
        })?;
        staged_manifest_file
            .write_all(&manifest_bytes)
            .map_err(|_| InstallationError::StageFailed {
                build_id,
                path: request.manifest.clone(),
            })?;

        let artifact_name = Path::new(request.artifact.as_str())
            .file_name()
            .filter(|name| !name.is_empty())
            .ok_or_else(|| {
                InstallationError::Validation(CandidateValidationError::PathEscape {
                    build_id,
                    path: request.artifact.clone(),
                })
            })?;
        let mut source_artifact_file =
            fs::File::open(&source_artifact).map_err(|_| InstallationError::StageFailed {
                build_id,
                path: request.artifact.clone(),
            })?;
        let mut staged_artifact_file = create_stage_file(
            &owned_stage.directory,
            Path::new(artifact_name),
            rustix::fs::Mode::from_raw_mode(permissions.mode()),
        )
        .map_err(|_| InstallationError::StageFailed {
            build_id,
            path: request.artifact.clone(),
        })?;
        std::io::copy(&mut source_artifact_file, &mut staged_artifact_file).map_err(|_| {
            InstallationError::StageFailed {
                build_id,
                path: request.artifact.clone(),
            }
        })?;
        staged_artifact_file
            .set_permissions(permissions)
            .map_err(|_| InstallationError::StageFailed {
                build_id,
                path: request.artifact.clone(),
            })?;

        let manifest = Self::validate_staged_files(&request, &owned_stage, artifact_name)?;
        let tools = project_public_tools(
            Vec::new(),
            manifest
                .tools
                .iter()
                .cloned()
                .map(|declaration| ExtensionToolCandidate {
                    extension_id: request.extension.clone(),
                    declaration,
                    eligible: true,
                })
                .collect(),
        )
        .into_iter()
        .map(|tool| tool.name)
        .collect();
        ensure_owned_stage_path(&owned_stage).map_err(|_| InstallationError::StageFailed {
            build_id,
            path: request.artifact.clone(),
        })?;
        let cleanup_path = owned_stage.path.clone();
        let cleanup_identity = owned_stage.identity;
        let validation_path = cleanup_path.clone();
        owned_stage.disarm();
        Ok(StagedExtension::new_for_adapter(
            request,
            stage,
            manifest,
            tools,
            move || ensure_directory_identity(&validation_path, cleanup_identity).map_err(|_| ()),
            move || remove_owned_stage(&cleanup_path, cleanup_identity).map_err(|_| ()),
        ))
    }

    fn validate_sources(
        &self,
        request: &StageRequest,
    ) -> Result<(PathBuf, PathBuf, fs::Permissions), InstallationError> {
        let build_id = request.build.build_id;
        let workspace =
            self.workspace_root
                .canonicalize()
                .map_err(|_| InstallationError::StageFailed {
                    build_id,
                    path: request.artifact.clone(),
                })?;
        let source_manifest = resolve_source_path(
            &workspace,
            &request.manifest,
            build_id,
            CandidateSource::Manifest,
        )?;
        let source_artifact = resolve_source_path(
            &workspace,
            &request.artifact,
            build_id,
            CandidateSource::Artifact,
        )?;

        let artifact_metadata = fs::metadata(&source_artifact).map_err(|_| {
            InstallationError::Validation(CandidateValidationError::MissingExecutable {
                build_id,
                path: request.artifact.clone(),
            })
        })?;
        if !artifact_metadata.is_file() {
            return Err(InstallationError::Validation(
                CandidateValidationError::NotRegularFile {
                    build_id,
                    path: request.artifact.clone(),
                },
            ));
        }
        if !is_executable(&artifact_metadata) {
            return Err(InstallationError::Validation(
                CandidateValidationError::NotExecutable {
                    build_id,
                    path: request.artifact.clone(),
                },
            ));
        }

        Ok((
            source_manifest,
            source_artifact,
            artifact_metadata.permissions(),
        ))
    }

    fn validate_staged_files(
        request: &StageRequest,
        owned_stage: &OwnedStageDirectory,
        artifact_name: &std::ffi::OsStr,
    ) -> Result<ExtensionManifest, InstallationError> {
        let build_id = request.build.build_id;
        let staged_manifest = owned_stage.path.join("extension.toml");
        let manifest_file = open_stage_file(&owned_stage.directory, Path::new("extension.toml"))
            .map_err(|_| {
                InstallationError::Validation(CandidateValidationError::ManifestRead {
                    build_id,
                    path: request.manifest.clone(),
                })
            })?;
        let manifest = load_staged_manifest(manifest_file, &staged_manifest)
            .map_err(|error| map_manifest_error(error, build_id, request.manifest.clone()))?;
        if manifest.name != request.extension.as_str() {
            return Err(InstallationError::Validation(
                CandidateValidationError::IdentityMismatch {
                    build_id,
                    path: request.manifest.clone(),
                    expected: request.extension.clone(),
                    actual: ExtensionId::new(manifest.name),
                },
            ));
        }

        let command = manifest.command.first().ok_or_else(|| {
            InstallationError::Validation(CandidateValidationError::CommandMismatch {
                build_id,
                path: request.manifest.clone(),
            })
        })?;
        let command_path = Path::new(command);
        if command_path.is_absolute()
            || command_path.components().any(|component| {
                matches!(
                    component,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return Err(InstallationError::Validation(
                CandidateValidationError::PathEscape {
                    build_id,
                    path: request.manifest.clone(),
                },
            ));
        }
        let resolved_command =
            open_stage_file(&owned_stage.directory, command_path).map_err(|_| {
                InstallationError::Validation(CandidateValidationError::CommandMismatch {
                    build_id,
                    path: request.manifest.clone(),
                })
            })?;
        let mut canonical_artifact =
            open_stage_file(&owned_stage.directory, Path::new(artifact_name)).map_err(|_| {
                InstallationError::Validation(CandidateValidationError::MissingExecutable {
                    build_id,
                    path: request.artifact.clone(),
                })
            })?;
        let command_metadata = resolved_command.metadata().map_err(|_| {
            InstallationError::Validation(CandidateValidationError::CommandMismatch {
                build_id,
                path: request.manifest.clone(),
            })
        })?;
        let artifact_identity = canonical_artifact.metadata().map_err(|_| {
            InstallationError::Validation(CandidateValidationError::MissingExecutable {
                build_id,
                path: request.artifact.clone(),
            })
        })?;
        if command_metadata.dev() != artifact_identity.dev()
            || command_metadata.ino() != artifact_identity.ino()
        {
            return Err(InstallationError::Validation(
                CandidateValidationError::CommandMismatch {
                    build_id,
                    path: request.manifest.clone(),
                },
            ));
        }
        let staged_metadata = artifact_identity;
        if !staged_metadata.is_file() {
            return Err(InstallationError::Validation(
                CandidateValidationError::NotRegularFile {
                    build_id,
                    path: request.artifact.clone(),
                },
            ));
        }
        if !is_executable(&staged_metadata) {
            return Err(InstallationError::Validation(
                CandidateValidationError::NotExecutable {
                    build_id,
                    path: request.artifact.clone(),
                },
            ));
        }
        let digest = digest_reader(&mut canonical_artifact).map_err(|_| {
            InstallationError::Validation(CandidateValidationError::MissingExecutable {
                build_id,
                path: request.artifact.clone(),
            })
        })?;
        if digest != build_id.digest {
            return Err(InstallationError::Validation(
                CandidateValidationError::DigestMismatch {
                    build_id,
                    path: request.artifact.clone(),
                },
            ));
        }

        Ok(manifest)
    }

    pub(crate) fn discard_uncommitted(
        &self,
        staged: StagedExtension,
    ) -> Result<(), InstallationError> {
        let build_id = staged.build_id;
        let stage = staged.stage.clone();
        staged
            .cleanup_owned_stage()
            .map_err(|()| InstallationError::DiscardFailed {
                build_id,
                path: stage,
            })
    }

    pub(crate) fn promote(
        &self,
        staged: &StagedExtension,
    ) -> Result<PromotionEvidence, InstallationError> {
        let build_id = staged.build_id;
        let _guard =
            self.installation_lock
                .lock()
                .map_err(|_| InstallationError::PromoteFailed {
                    build_id,
                    path: staged.stage.clone(),
                })?;
        staged
            .validate_ownership()
            .map_err(|_| InstallationError::PromoteFailed {
                build_id,
                path: staged.stage.clone(),
            })?;
        staged.disarm_cleanup();

        let workspace =
            self.workspace_root
                .canonicalize()
                .map_err(|_| InstallationError::PromoteFailed {
                    build_id,
                    path: staged.stage.clone(),
                })?;
        let paths = InstallationPaths::for_extension(&staged.extension, &staged.stage);
        let rollback = self.prepare_promotion(&workspace, &paths, staged)?;

        if let Some(rollback_snapshot) = rollback.as_ref() {
            #[cfg(test)]
            self.installation_checkpoint(
                InstallationOperation::PromoteActiveToRollbackRename,
                &paths.rollback,
            )
            .map_err(|_| InstallationError::PromoteFailed {
                build_id,
                path: paths.rollback.clone(),
            })?;
            ensure_installation_identity(&workspace, &paths.active, rollback_snapshot.identity)
                .map_err(|_| InstallationError::PromoteFailed {
                    build_id,
                    path: paths.rollback.clone(),
                })?;
            fs::rename(
                workspace.join(paths.active.as_str()),
                workspace.join(paths.rollback.as_str()),
            )
            .map_err(|_| InstallationError::PromoteFailed {
                build_id,
                path: paths.rollback.clone(),
            })?;
            sync_promote_parent(
                self,
                InstallationOperation::PromoteSyncParentOfActive,
                &workspace.join(".tower/extensions"),
                build_id,
                &paths.rollback,
            )?;
            sync_promote_parent(
                self,
                InstallationOperation::PromoteSyncParentOfRollback,
                &workspace.join(paths.watch_root.as_str()),
                build_id,
                &paths.rollback,
            )?;
        }

        #[cfg(test)]
        self.installation_checkpoint(
            InstallationOperation::PromoteStageToActiveRename,
            &paths.active,
        )
        .map_err(|_| InstallationError::PromoteFailed {
            build_id,
            path: paths.active.clone(),
        })?;
        staged
            .validate_ownership()
            .map_err(|_| InstallationError::PromoteFailed {
                build_id,
                path: paths.active.clone(),
            })?;
        fs::rename(
            workspace.join(paths.stage.as_str()),
            workspace.join(paths.active.as_str()),
        )
        .map_err(|_| InstallationError::PromoteFailed {
            build_id,
            path: paths.active.clone(),
        })?;
        sync_promote_parent(
            self,
            InstallationOperation::PromoteSyncParentOfStage,
            &workspace.join(".tower/extension-watch/staging"),
            build_id,
            &paths.active,
        )?;
        sync_promote_parent(
            self,
            InstallationOperation::PromoteSyncParentOfNewActive,
            &workspace.join(".tower/extensions"),
            build_id,
            &paths.active,
        )?;

        Ok(PromotionEvidence {
            staged: build_id,
            stage: staged.stage.clone(),
            active: build_id,
            location: paths.active,
            rollback: rollback.map(|snapshot| RollbackCandidate {
                build_id: snapshot.build_id,
                location: paths.rollback,
                tools: snapshot.tools,
            }),
        })
    }

    fn prepare_promotion(
        &self,
        workspace: &Path,
        paths: &InstallationPaths,
        staged: &StagedExtension,
    ) -> Result<Option<InstallationSnapshot>, InstallationError> {
        let build_id = staged.build_id;
        let rollback = read_installation_snapshot(
            workspace,
            &paths.active,
            &staged.extension,
            build_id,
            SnapshotFailure::RollbackExpectation,
        )?;
        reject_occupied(workspace, &paths.rollback).map_err(|_| {
            InstallationError::PromoteFailed {
                build_id,
                path: paths.rollback.clone(),
            }
        })?;

        #[cfg(test)]
        self.installation_checkpoint(InstallationOperation::VerifyLayout, &staged.stage)
            .map_err(|fault| match fault {
                InstallationFault::CrossDevice => InstallationError::CrossDeviceLayout {
                    build_id,
                    path: staged.stage.clone(),
                },
                InstallationFault::Io => InstallationError::PromoteFailed {
                    build_id,
                    path: staged.stage.clone(),
                },
            })?;
        verify_same_filesystem(workspace, [&paths.stage, &paths.active, &paths.rollback]).map_err(
            |_| InstallationError::CrossDeviceLayout {
                build_id,
                path: staged.stage.clone(),
            },
        )?;

        create_installation_parents(workspace, &staged.extension).map_err(|_| {
            InstallationError::PromoteFailed {
                build_id,
                path: staged.stage.clone(),
            }
        })?;
        write_build_id(workspace, &paths.stage, build_id).map_err(|_| {
            InstallationError::PromoteFailed {
                build_id,
                path: staged.stage.clone(),
            }
        })?;

        #[cfg(test)]
        self.installation_checkpoint(InstallationOperation::PromoteFlushFile, &staged.executable)
            .map_err(|_| InstallationError::PromoteFailed {
                build_id,
                path: staged.executable.clone(),
            })?;
        sync_installation_files(workspace, &paths.stage).map_err(|_| {
            InstallationError::PromoteFailed {
                build_id,
                path: staged.executable.clone(),
            }
        })?;
        #[cfg(test)]
        self.installation_checkpoint(InstallationOperation::PromoteFlushDirectory, &staged.stage)
            .map_err(|_| InstallationError::PromoteFailed {
                build_id,
                path: staged.stage.clone(),
            })?;
        sync_directory(&workspace.join(paths.stage.as_str())).map_err(|_| {
            InstallationError::PromoteFailed {
                build_id,
                path: staged.stage.clone(),
            }
        })?;

        Ok(rollback)
    }

    pub(crate) fn restore(
        &self,
        rollback: &RollbackCandidate,
    ) -> Result<RestoreEvidence, InstallationError> {
        let build_id = rollback.build_id;
        let _guard =
            self.installation_lock
                .lock()
                .map_err(|_| InstallationError::RestoreFailed {
                    build_id,
                    path: rollback.location.clone(),
                })?;
        let workspace =
            self.workspace_root
                .canonicalize()
                .map_err(|_| InstallationError::RestoreFailed {
                    build_id,
                    path: rollback.location.clone(),
                })?;
        let extension = extension_from_rollback_path(&rollback.location).ok_or_else(|| {
            InstallationError::RestoreFailed {
                build_id,
                path: rollback.location.clone(),
            }
        })?;
        let paths = InstallationPaths::for_extension(&extension, &rollback.location);
        if paths.rollback != rollback.location {
            return Err(InstallationError::RestoreFailed {
                build_id,
                path: rollback.location.clone(),
            });
        }
        let (rollback_snapshot, retained) =
            self.prepare_restore(&workspace, &paths, &extension, rollback)?;
        #[cfg(test)]
        self.installation_checkpoint(
            InstallationOperation::RestoreActiveToFailedRename,
            &paths.failed,
        )
        .map_err(|_| InstallationError::RestoreFailed {
            build_id,
            path: paths.failed.clone(),
        })?;
        ensure_installation_identity(&workspace, &paths.active, retained.identity).map_err(
            |_| InstallationError::RestoreFailed {
                build_id,
                path: paths.failed.clone(),
            },
        )?;
        fs::rename(
            workspace.join(paths.active.as_str()),
            workspace.join(paths.failed.as_str()),
        )
        .map_err(|_| InstallationError::RestoreFailed {
            build_id,
            path: paths.failed.clone(),
        })?;
        sync_restore_parent(
            self,
            InstallationOperation::RestoreSyncParentOfActive,
            &workspace.join(".tower/extensions"),
            build_id,
            &paths.failed,
        )?;
        sync_restore_parent(
            self,
            InstallationOperation::RestoreSyncParentOfFailed,
            &workspace.join(paths.watch_root.as_str()),
            build_id,
            &paths.failed,
        )?;

        #[cfg(test)]
        self.installation_checkpoint(
            InstallationOperation::RestoreRollbackToActiveRename,
            &paths.active,
        )
        .map_err(|_| InstallationError::RestoreFailed {
            build_id,
            path: paths.active.clone(),
        })?;
        ensure_installation_identity(&workspace, &paths.rollback, rollback_snapshot.identity)
            .map_err(|_| InstallationError::RestoreFailed {
                build_id,
                path: paths.active.clone(),
            })?;
        fs::rename(
            workspace.join(paths.rollback.as_str()),
            workspace.join(paths.active.as_str()),
        )
        .map_err(|_| InstallationError::RestoreFailed {
            build_id,
            path: paths.active.clone(),
        })?;
        sync_restore_parent(
            self,
            InstallationOperation::RestoreSyncParentOfRollback,
            &workspace.join(paths.watch_root.as_str()),
            build_id,
            &paths.active,
        )?;
        sync_restore_parent(
            self,
            InstallationOperation::RestoreSyncParentOfNewActive,
            &workspace.join(".tower/extensions"),
            build_id,
            &paths.active,
        )?;

        Ok(RestoreEvidence {
            restored: rollback_snapshot.build_id,
            retained: retained.build_id,
        })
    }

    fn prepare_restore(
        &self,
        workspace: &Path,
        paths: &InstallationPaths,
        extension: &ExtensionId,
        rollback: &RollbackCandidate,
    ) -> Result<(InstallationSnapshot, InstallationSnapshot), InstallationError> {
        let build_id = rollback.build_id;
        let rollback_snapshot = read_installation_snapshot(
            workspace,
            &paths.rollback,
            extension,
            build_id,
            SnapshotFailure::Restore,
        )?
        .filter(|snapshot| {
            snapshot.build_id == rollback.build_id && snapshot.tools == rollback.tools
        })
        .ok_or_else(|| InstallationError::RestoreFailed {
            build_id,
            path: rollback.location.clone(),
        })?;
        let retained = read_installation_snapshot(
            workspace,
            &paths.active,
            extension,
            build_id,
            SnapshotFailure::Restore,
        )?
        .ok_or_else(|| InstallationError::RestoreFailed {
            build_id,
            path: paths.active.clone(),
        })?;
        reject_occupied(workspace, &paths.failed).map_err(|_| {
            InstallationError::RestoreFailed {
                build_id,
                path: paths.failed.clone(),
            }
        })?;

        #[cfg(test)]
        self.installation_checkpoint(InstallationOperation::VerifyLayout, &rollback.location)
            .map_err(|fault| match fault {
                InstallationFault::CrossDevice => InstallationError::CrossDeviceLayout {
                    build_id,
                    path: rollback.location.clone(),
                },
                InstallationFault::Io => InstallationError::RestoreFailed {
                    build_id,
                    path: rollback.location.clone(),
                },
            })?;
        verify_same_filesystem(workspace, [&paths.active, &paths.rollback, &paths.failed])
            .map_err(|_| InstallationError::CrossDeviceLayout {
                build_id,
                path: rollback.location.clone(),
            })?;

        Ok((rollback_snapshot, retained))
    }

    #[cfg(test)]
    fn installation_checkpoint(
        &self,
        operation: InstallationOperation,
        path: &RelativePath,
    ) -> Result<(), InstallationFault> {
        match &self.installation_hook {
            Some(hook) => hook(operation, path),
            None => Ok(()),
        }
    }

    fn create_stage_directory(
        &self,
        request: &StageRequest,
    ) -> Result<(RelativePath, OwnedStageDirectory), InstallationError> {
        let build_id = request.build.build_id;
        let workspace =
            self.workspace_root
                .canonicalize()
                .map_err(|_| InstallationError::StageFailed {
                    build_id,
                    path: request.artifact.clone(),
                })?;
        let mut stage_parent = workspace.clone();
        for component in [".tower", "extension-watch", "staging"] {
            stage_parent.push(component);
            match fs::symlink_metadata(&stage_parent) {
                Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                    return Err(InstallationError::StageFailed {
                        build_id,
                        path: request.artifact.clone(),
                    });
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    fs::create_dir(&stage_parent).map_err(|_| InstallationError::StageFailed {
                        build_id,
                        path: request.artifact.clone(),
                    })?;
                }
                Err(_) => {
                    return Err(InstallationError::StageFailed {
                        build_id,
                        path: request.artifact.clone(),
                    });
                }
            }
            let canonical =
                stage_parent
                    .canonicalize()
                    .map_err(|_| InstallationError::StageFailed {
                        build_id,
                        path: request.artifact.clone(),
                    })?;
            if !canonical.starts_with(&workspace) {
                return Err(InstallationError::StageFailed {
                    build_id,
                    path: request.artifact.clone(),
                });
            }
        }

        for _ in 0..1_024 {
            let id = NEXT_STAGE_ID.fetch_add(1, Ordering::Relaxed);
            let name = format!("{}-{id}", build_id.revision.0);
            let absolute = stage_parent.join(&name);
            match fs::create_dir(&absolute) {
                Ok(()) => {
                    let relative =
                        RelativePath::new(format!(".tower/extension-watch/staging/{name}"));
                    let directory = rustix::fs::open(
                        &absolute,
                        rustix::fs::OFlags::RDONLY
                            | rustix::fs::OFlags::DIRECTORY
                            | rustix::fs::OFlags::NOFOLLOW
                            | rustix::fs::OFlags::CLOEXEC,
                        rustix::fs::Mode::empty(),
                    )
                    .map(fs::File::from)
                    .map_err(|_| InstallationError::StageFailed {
                        build_id,
                        path: request.artifact.clone(),
                    })?;
                    let owned = OwnedStageDirectory::new(absolute, directory).map_err(|_| {
                        InstallationError::StageFailed {
                            build_id,
                            path: request.artifact.clone(),
                        }
                    })?;
                    return Ok((relative, owned));
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => {
                    return Err(InstallationError::StageFailed {
                        build_id,
                        path: request.artifact.clone(),
                    });
                }
            }
        }
        Err(InstallationError::StageFailed {
            build_id,
            path: request.artifact.clone(),
        })
    }
}

struct InstallationPaths {
    stage: RelativePath,
    active: RelativePath,
    watch_root: RelativePath,
    rollback: RelativePath,
    failed: RelativePath,
}

impl InstallationPaths {
    fn for_extension(extension: &ExtensionId, stage: &RelativePath) -> Self {
        let watch_root =
            RelativePath::new(format!(".tower/extension-watch/{}", extension.as_str()));
        Self {
            stage: stage.clone(),
            active: RelativePath::new(format!(".tower/extensions/{}", extension.as_str())),
            rollback: RelativePath::new(format!("{}/rollback", watch_root.as_str())),
            failed: RelativePath::new(format!("{}/failed", watch_root.as_str())),
            watch_root,
        }
    }
}

struct InstallationSnapshot {
    build_id: BuildId,
    tools: BTreeSet<String>,
    identity: StageIdentity,
}

#[derive(Clone, Copy)]
enum SnapshotFailure {
    RollbackExpectation,
    Restore,
}

fn read_installation_snapshot(
    workspace: &Path,
    location: &RelativePath,
    extension: &ExtensionId,
    operation_build: BuildId,
    failure: SnapshotFailure,
) -> Result<Option<InstallationSnapshot>, InstallationError> {
    let absolute = workspace.join(location.as_str());
    match fs::symlink_metadata(&absolute) {
        Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        _ => {
            return Err(snapshot_error(
                failure,
                operation_build,
                manifest_path(location),
            ));
        }
    }
    let directory = open_confined_directory(workspace, location)
        .map_err(|_| snapshot_error(failure, operation_build, manifest_path(location)))?;
    let metadata = directory
        .metadata()
        .map_err(|_| snapshot_error(failure, operation_build, manifest_path(location)))?;
    let identity = StageIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    };
    let manifest_location = manifest_path(location);
    let manifest_file = open_stage_file(&directory, Path::new("extension.toml"))
        .map_err(|_| snapshot_error(failure, operation_build, manifest_location.clone()))?;
    let manifest = load_staged_manifest(manifest_file, &absolute.join("extension.toml"))
        .map_err(|_| snapshot_error(failure, operation_build, manifest_location.clone()))?;
    if manifest.name != extension.as_str() {
        return Err(snapshot_error(failure, operation_build, manifest_location));
    }
    let build_id = read_build_id(&directory)
        .map_err(|_| snapshot_error(failure, operation_build, manifest_path(location)))?;
    let tools = project_public_tools(
        Vec::new(),
        manifest
            .tools
            .into_iter()
            .map(|declaration| ExtensionToolCandidate {
                extension_id: extension.clone(),
                declaration,
                eligible: true,
            })
            .collect(),
    )
    .into_iter()
    .map(|tool| tool.name)
    .collect();
    Ok(Some(InstallationSnapshot {
        build_id,
        tools,
        identity,
    }))
}

fn snapshot_error(
    failure: SnapshotFailure,
    build_id: BuildId,
    path: RelativePath,
) -> InstallationError {
    match failure {
        SnapshotFailure::RollbackExpectation => {
            InstallationError::RollbackExpectationUnavailable { build_id, path }
        }
        SnapshotFailure::Restore => InstallationError::RestoreFailed { build_id, path },
    }
}

fn manifest_path(location: &RelativePath) -> RelativePath {
    RelativePath::new(format!("{}/extension.toml", location.as_str()))
}

fn extension_from_rollback_path(path: &RelativePath) -> Option<ExtensionId> {
    let components = Path::new(path.as_str()).components().collect::<Vec<_>>();
    match components.as_slice() {
        [
            Component::Normal(tower),
            Component::Normal(extension_watch),
            Component::Normal(extension),
            Component::Normal(rollback),
        ] if *tower == ".tower"
            && *extension_watch == "extension-watch"
            && *rollback == "rollback" =>
        {
            extension.to_str().map(ExtensionId::new)
        }
        _ => None,
    }
}

fn open_confined_directory(workspace: &Path, path: &RelativePath) -> std::io::Result<fs::File> {
    let relative = Path::new(path.as_str());
    if relative.is_absolute()
        || relative.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(std::io::Error::other("installation path escapes workspace"));
    }
    let absolute = workspace.join(relative);
    let metadata = fs::symlink_metadata(&absolute)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(std::io::Error::other(
            "installation path is not a directory",
        ));
    }
    if !absolute.canonicalize()?.starts_with(workspace) {
        return Err(std::io::Error::other("installation path escapes workspace"));
    }
    rustix::fs::open(
        &absolute,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::DIRECTORY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(std::io::Error::from)
}

fn write_build_id(
    workspace: &Path,
    stage: &RelativePath,
    build_id: BuildId,
) -> std::io::Result<()> {
    let directory = open_confined_directory(workspace, stage)?;
    let mut encoded = [0_u8; 40];
    encoded[..8].copy_from_slice(&build_id.revision.0.to_le_bytes());
    encoded[8..].copy_from_slice(build_id.digest.as_bytes());
    match create_stage_file(
        &directory,
        Path::new(INSTALLATION_BUILD_ID_FILE),
        rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
    ) {
        Ok(mut file) => file.write_all(&encoded),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if read_build_id(&directory)? == build_id {
                Ok(())
            } else {
                Err(std::io::Error::other("staged build identity changed"))
            }
        }
        Err(error) => Err(error),
    }
}

fn read_build_id(directory: &fs::File) -> std::io::Result<BuildId> {
    let mut file = open_stage_file(directory, Path::new(INSTALLATION_BUILD_ID_FILE))?;
    let mut encoded = Vec::new();
    file.read_to_end(&mut encoded)?;
    let encoded: [u8; 40] = encoded
        .try_into()
        .map_err(|_| std::io::Error::other("invalid installation build identity"))?;
    let revision = u64::from_le_bytes(encoded[..8].try_into().expect("fixed revision width"));
    let digest = encoded[8..].try_into().expect("fixed content digest width");
    Ok(BuildId {
        revision: InputRevision(revision),
        digest: ContentHash::new(digest),
    })
}

fn reject_occupied(workspace: &Path, path: &RelativePath) -> std::io::Result<()> {
    match fs::symlink_metadata(workspace.join(path.as_str())) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "installation destination is occupied",
        )),
        Err(error) => Err(error),
    }
}

fn verify_same_filesystem<const N: usize>(
    workspace: &Path,
    paths: [&RelativePath; N],
) -> std::io::Result<()> {
    let workspace_device = fs::metadata(workspace)?.dev();
    for path in paths {
        let mut absolute = workspace.join(path.as_str());
        loop {
            match fs::symlink_metadata(&absolute) {
                Ok(metadata) => {
                    if metadata.file_type().is_symlink() || metadata.dev() != workspace_device {
                        return Err(std::io::Error::other(
                            "installation layout is not on one filesystem",
                        ));
                    }
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    if !absolute.pop() || !absolute.starts_with(workspace) {
                        return Err(std::io::Error::other(
                            "installation path has no contained ancestor",
                        ));
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

fn create_installation_parents(workspace: &Path, extension: &ExtensionId) -> std::io::Result<()> {
    create_contained_directories(workspace, &[".tower", "extensions"])?;
    create_contained_directories(
        workspace,
        &[".tower", "extension-watch", extension.as_str()],
    )
}

fn create_contained_directories(workspace: &Path, components: &[&str]) -> std::io::Result<()> {
    let mut path = workspace.to_path_buf();
    for component in components {
        path.push(component);
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
            Ok(_) => {
                return Err(std::io::Error::other(
                    "installation parent is not a directory",
                ));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => fs::create_dir(&path)?,
            Err(error) => return Err(error),
        }
        if !path.canonicalize()?.starts_with(workspace) {
            return Err(std::io::Error::other(
                "installation parent escapes workspace",
            ));
        }
    }
    Ok(())
}

fn sync_installation_files(workspace: &Path, location: &RelativePath) -> std::io::Result<()> {
    let directory = open_confined_directory(workspace, location)?;
    for entry in fs::read_dir(workspace.join(location.as_str()))? {
        let entry = entry?;
        let metadata = fs::symlink_metadata(entry.path())?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err(std::io::Error::other(
                "staged installation contains a non-file entry",
            ));
        }
        let file = open_stage_file(&directory, Path::new(&entry.file_name()))?;
        file.sync_all()?;
    }
    Ok(())
}

fn sync_directory(path: &Path) -> std::io::Result<()> {
    fs::File::open(path)?.sync_all()
}

fn sync_promote_parent(
    adapter: &StagedInstallationAdapter,
    operation: InstallationOperation,
    parent: &Path,
    build_id: BuildId,
    error_path: &RelativePath,
) -> Result<(), InstallationError> {
    #[cfg(test)]
    adapter
        .installation_checkpoint(operation, error_path)
        .map_err(|_| InstallationError::PromoteFailed {
            build_id,
            path: error_path.clone(),
        })?;
    #[cfg(not(test))]
    let _ = (adapter, operation);
    sync_directory(parent).map_err(|_| InstallationError::PromoteFailed {
        build_id,
        path: error_path.clone(),
    })
}

fn sync_restore_parent(
    adapter: &StagedInstallationAdapter,
    operation: InstallationOperation,
    parent: &Path,
    build_id: BuildId,
    error_path: &RelativePath,
) -> Result<(), InstallationError> {
    #[cfg(test)]
    adapter
        .installation_checkpoint(operation, error_path)
        .map_err(|_| InstallationError::RestoreFailed {
            build_id,
            path: error_path.clone(),
        })?;
    #[cfg(not(test))]
    let _ = (adapter, operation);
    sync_directory(parent).map_err(|_| InstallationError::RestoreFailed {
        build_id,
        path: error_path.clone(),
    })
}

impl StagedInstallationPort for StagedInstallationAdapter {
    fn stage(&self, request: StageRequest) -> Result<StagedExtension, InstallationError> {
        Self::stage(self, request)
    }

    fn promote(&self, staged: &StagedExtension) -> Result<PromotionEvidence, InstallationError> {
        Self::promote(self, staged)
    }

    fn restore(&self, rollback: &RollbackCandidate) -> Result<RestoreEvidence, InstallationError> {
        Self::restore(self, rollback)
    }

    fn discard_uncommitted(&self, staged: StagedExtension) -> Result<(), InstallationError> {
        Self::discard_uncommitted(self, staged)
    }
}

#[derive(Clone, Copy)]
enum CandidateSource {
    Manifest,
    Artifact,
}

fn resolve_source_path(
    workspace: &Path,
    relative: &RelativePath,
    build_id: BuildId,
    source: CandidateSource,
) -> Result<PathBuf, InstallationError> {
    let path = Path::new(relative.as_str());
    if path.is_absolute()
        || path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(InstallationError::Validation(
            CandidateValidationError::PathEscape {
                build_id,
                path: relative.clone(),
            },
        ));
    }
    let candidate = workspace.join(path);
    let canonical = match candidate.canonicalize() {
        Ok(canonical) => canonical,
        Err(_) => {
            let reason = match source {
                CandidateSource::Manifest => CandidateValidationError::ManifestRead {
                    build_id,
                    path: relative.clone(),
                },
                CandidateSource::Artifact => CandidateValidationError::MissingExecutable {
                    build_id,
                    path: relative.clone(),
                },
            };
            return Err(InstallationError::Validation(reason));
        }
    };
    if !canonical.starts_with(workspace) {
        return Err(InstallationError::Validation(
            CandidateValidationError::SymlinkEscape {
                build_id,
                path: relative.clone(),
            },
        ));
    }
    Ok(canonical)
}

fn create_stage_file(
    directory: &fs::File,
    path: &Path,
    mode: rustix::fs::Mode,
) -> std::io::Result<fs::File> {
    rustix::fs::openat(
        directory,
        path,
        rustix::fs::OFlags::WRONLY
            | rustix::fs::OFlags::CREATE
            | rustix::fs::OFlags::EXCL
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        mode,
    )
    .map(fs::File::from)
    .map_err(std::io::Error::from)
}

fn open_stage_file(directory: &fs::File, path: &Path) -> std::io::Result<fs::File> {
    rustix::fs::openat(
        directory,
        path,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map(fs::File::from)
    .map_err(std::io::Error::from)
}

fn ensure_owned_stage_path(stage: &OwnedStageDirectory) -> std::io::Result<()> {
    ensure_directory_identity(&stage.path, stage.identity)
}

fn ensure_installation_identity(
    workspace: &Path,
    path: &RelativePath,
    identity: StageIdentity,
) -> std::io::Result<()> {
    ensure_directory_identity(&workspace.join(path.as_str()), identity)
}

fn ensure_directory_identity(path: &Path, identity: StageIdentity) -> std::io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink()
        || !metadata.is_dir()
        || metadata.dev() != identity.device
        || metadata.ino() != identity.inode
    {
        return Err(std::io::Error::other(
            "owned stage pathname no longer identifies its directory",
        ));
    }
    Ok(())
}

fn remove_owned_stage(path: &Path, identity: StageIdentity) -> std::io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_symlink()
        || !metadata.is_dir()
        || metadata.dev() != identity.device
        || metadata.ino() != identity.inode
    {
        return Err(std::io::Error::other(
            "owned stage pathname no longer identifies its directory",
        ));
    }
    fs::remove_dir_all(path)
}

fn load_staged_manifest(
    mut file: fs::File,
    path: &Path,
) -> Result<ExtensionManifest, ManifestLoadError> {
    let mut contents = String::new();
    file.read_to_string(&mut contents)
        .map_err(|source| ManifestLoadError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    let manifest: ExtensionManifest =
        toml::from_str(&contents).map_err(|source| ManifestLoadError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
    match validate_manifest_declaration(&manifest) {
        Ok(()) => Ok(manifest),
        Err(ManifestDeclarationError::InvalidManifest(source)) => {
            Err(ManifestLoadError::InvalidDeclaration {
                path: path.to_path_buf(),
                source,
            })
        }
        Err(ManifestDeclarationError::LazyWithEvents) => Err(ManifestLoadError::LazyWithEvents {
            name: manifest.name,
            events: manifest.events.subscribe,
        }),
    }
}

fn map_manifest_error(
    error: ManifestLoadError,
    build_id: BuildId,
    path: RelativePath,
) -> InstallationError {
    let reason = match error {
        ManifestLoadError::Io { .. } => CandidateValidationError::ManifestRead { build_id, path },
        ManifestLoadError::Parse { .. } => {
            CandidateValidationError::ManifestParse { build_id, path }
        }
        ManifestLoadError::InvalidDeclaration { source, .. } => {
            CandidateValidationError::ManifestDeclaration {
                build_id,
                path,
                reason: source,
            }
        }
        ManifestLoadError::LazyWithEvents { .. } => {
            CandidateValidationError::LazyWithEvents { build_id, path }
        }
    };
    InstallationError::Validation(reason)
}

fn is_executable(metadata: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        let _ = metadata;
        true
    }
}

fn digest_reader(reader: &mut impl Read) -> std::io::Result<ContentHash> {
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1_024];
    loop {
        let read = reader.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(ContentHash::new(digest.finalize().into()))
}

struct BuildExecution {
    revision: InputRevision,
    artifact: RelativePath,
    cancellation: Arc<BuildCancellation>,
    result: Mutex<mpsc::Receiver<Result<ProcessOutcome, ProcessError>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

struct BuildHandleState {
    owner: Weak<Mutex<Option<Arc<BuildExecution>>>>,
    execution: Arc<BuildExecution>,
}

#[derive(Default)]
struct BuildCancellation(AtomicBool);

impl BuildCancellation {
    fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }
}

impl CancellationSignal for BuildCancellation {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

impl BuildExecution {
    fn wait(&self, cancellation: &dyn CancellationSignal) -> Result<ProcessOutcome, ProcessError> {
        let receiver = self
            .result
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let result = loop {
            if cancellation.is_cancelled() {
                self.cancellation.cancel();
            }
            match receiver.recv_timeout(BUILD_WAIT_POLL_INTERVAL) {
                Ok(result) => break result,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    break Err(ProcessError::CleanupFailed);
                }
            }
        };
        drop(receiver);
        self.join_worker()?;
        result
    }

    fn cancel_and_reap(&self) -> Result<(), ProcessError> {
        self.cancellation.cancel();
        match self.wait(self.cancellation.as_ref()) {
            Ok(_) | Err(ProcessError::Cancelled) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn join_worker(&self) -> Result<(), ProcessError> {
        let worker = self
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        match worker {
            Some(worker) => worker.join().map_err(|_| ProcessError::CleanupFailed),
            None => Ok(()),
        }
    }

    fn is_reaped(&self) -> bool {
        self.worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_none()
    }
}

trait BuildProcessRunner: Send + Sync {
    fn run(
        &self,
        request: ProcessRequest,
        cancellation: &dyn CancellationSignal,
    ) -> Result<ProcessOutcome, ProcessError>;
}

struct SystemBuildProcessRunner;

impl BuildProcessRunner for SystemBuildProcessRunner {
    fn run(
        &self,
        request: ProcessRequest,
        cancellation: &dyn CancellationSignal,
    ) -> Result<ProcessOutcome, ProcessError> {
        run_supervised_process(request, cancellation)
    }
}

impl SupervisedBuildAdapter {
    pub fn new(args: &ValidatedWatchExtensionArgs) -> Self {
        Self {
            args: args.clone(),
            process_runner: Arc::new(SystemBuildProcessRunner),
            active: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(test)]
    fn with_process_runner(
        args: &ValidatedWatchExtensionArgs,
        process_runner: Arc<dyn BuildProcessRunner>,
    ) -> Self {
        Self {
            args: args.clone(),
            process_runner,
            active: Arc::new(Mutex::new(None)),
        }
    }

    fn clear_active(&self, execution: &Arc<BuildExecution>) {
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, execution))
        {
            active.take();
        }
    }

    fn execution_for(&self, handle: &BuildHandle) -> Result<Arc<BuildExecution>, BuildError> {
        let Some(state) = handle.adapter_state::<BuildHandleState>() else {
            return Err(BuildError::CleanupFailed {
                revision: InputRevision::default(),
            });
        };
        let Some(owner) = state.owner.upgrade() else {
            return Err(BuildError::CleanupFailed {
                revision: state.execution.revision,
            });
        };
        if !Arc::ptr_eq(&owner, &self.active) {
            return Err(BuildError::CleanupFailed {
                revision: state.execution.revision,
            });
        }
        Ok(Arc::clone(&state.execution))
    }
}

impl SupervisedBuildPort for SupervisedBuildAdapter {
    fn start(
        &self,
        request: BuildRequest,
        cancellation: &dyn CancellationSignal,
    ) -> Result<BuildHandle, BuildError> {
        let revision = request.revision;
        if cancellation.is_cancelled() {
            return Err(BuildError::Cancelled { revision });
        }

        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if active.is_some() {
            return Err(BuildError::CleanupFailed { revision });
        }

        let process_request = ProcessRequest {
            argv: request.argv,
            cwd: self.args.workspace_root.clone(),
            deadline: None,
            stdin: None,
            stdout_limit: Some(BUILD_OUTPUT_LIMIT),
            stderr_limit: Some(BUILD_OUTPUT_LIMIT),
            cleanup_budget: BUILD_CLEANUP_BUDGET,
        };
        let local_cancellation = Arc::new(BuildCancellation::default());
        let worker_cancellation = Arc::clone(&local_cancellation);
        let process_runner = Arc::clone(&self.process_runner);
        let (result_sender, result_receiver) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("extension-build".to_owned())
            .spawn(move || {
                let result = process_runner.run(process_request, worker_cancellation.as_ref());
                let _ = result_sender.send(result);
            })
            .map_err(|_| BuildError::SpawnFailed { revision })?;
        let execution = Arc::new(BuildExecution {
            revision,
            artifact: request.artifact,
            cancellation: local_cancellation,
            result: Mutex::new(result_receiver),
            worker: Mutex::new(Some(worker)),
        });
        *active = Some(Arc::clone(&execution));
        drop(active);

        let active = Arc::downgrade(&self.active);
        let handle_state = BuildHandleState {
            owner: Arc::downgrade(&self.active),
            execution: Arc::clone(&execution),
        };
        Ok(BuildHandle::new_for_adapter_with_state(
            handle_state,
            move || {
                let _ = execution.cancel_and_reap();
                if let Some(active) = active.upgrade() {
                    let mut slot = active
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    if slot
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, &execution))
                    {
                        slot.take();
                    }
                }
            },
        ))
    }

    fn wait(
        &self,
        handle: &mut BuildHandle,
        cancellation: &dyn CancellationSignal,
    ) -> Result<BuildOutcome, BuildError> {
        let execution = self.execution_for(handle)?;
        let is_active = self
            .active
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(active, &execution));
        if !is_active || execution.is_reaped() {
            return Err(BuildError::CleanupFailed {
                revision: execution.revision,
            });
        }
        let result = execution.wait(cancellation);
        self.clear_active(&execution);
        if execution.is_reaped() {
            handle.disarm_cleanup();
        }
        map_build_result(
            result,
            execution.revision,
            execution.artifact.clone(),
            &self.args.workspace_root,
        )
    }

    fn cancel_and_reap(&self, handle: BuildHandle) -> Result<(), BuildError> {
        let execution = self.execution_for(&handle)?;
        let revision = execution.revision;
        let result = if execution.is_reaped() {
            Ok(())
        } else {
            execution
                .cancel_and_reap()
                .map_err(|error| map_process_error(error, revision))
        };
        self.clear_active(&execution);
        if result.is_ok() {
            handle.disarm_cleanup();
        }
        drop(handle);
        result
    }
}

fn map_build_result(
    result: Result<ProcessOutcome, ProcessError>,
    revision: InputRevision,
    artifact: RelativePath,
    workspace: &Path,
) -> Result<BuildOutcome, BuildError> {
    let outcome = result.map_err(|error| map_process_error(error, revision))?;
    if outcome.timed_out {
        return Err(BuildError::TimedOut { revision });
    }
    match outcome.status {
        TerminationStatus::Exited { code: 0 } => {}
        TerminationStatus::Exited { code } => {
            return Err(BuildError::NonZeroExit { revision, code });
        }
        TerminationStatus::Signalled => return Err(BuildError::Signalled { revision }),
        TerminationStatus::OtherFailure => return Err(BuildError::OtherFailure { revision }),
    }

    let bytes = std::fs::read(workspace.join(artifact.as_str())).map_err(|_| {
        BuildError::MissingArtifact {
            revision,
            artifact: artifact.clone(),
        }
    })?;
    let digest = ContentHash::new(Sha256::digest(bytes).into());
    Ok(BuildOutcome {
        build_id: BuildId { revision, digest },
        artifact,
        exit: WatchExit::Exited { code: 0 },
        stdout_bytes: outcome.stdout.bytes.len(),
        stderr_bytes: outcome.stderr.bytes.len(),
    })
}

fn map_process_error(error: ProcessError, revision: InputRevision) -> BuildError {
    match error {
        ProcessError::SpawnFailed => BuildError::SpawnFailed { revision },
        ProcessError::StdinWriteFailed => BuildError::InputWriteFailed { revision },
        ProcessError::PipeReadFailed {
            stream: OutputStream::Stdout,
        } => BuildError::OutputReadFailed {
            revision,
            stream: crate::ports::extension_watch::BuildOutputStream::Stdout,
        },
        ProcessError::PipeReadFailed {
            stream: OutputStream::Stderr,
        } => BuildError::OutputReadFailed {
            revision,
            stream: crate::ports::extension_watch::BuildOutputStream::Stderr,
        },
        ProcessError::WaitFailed => BuildError::WaitFailed { revision },
        ProcessError::CleanupFailed => BuildError::CleanupFailed { revision },
        ProcessError::Cancelled => BuildError::Cancelled { revision },
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct InitialInputState {
    pub subscription: ChangeSubscription,
    pub snapshot: InputSnapshot,
    pub drained_changes: Vec<RelevantChange>,
}

#[derive(Clone, Copy)]
enum ErrorKind {
    Subscribe,
    Scan,
    Drain,
    Closed,
}

impl WatchInputAdapter {
    pub fn new(args: &ValidatedWatchExtensionArgs) -> Self {
        Self {
            args: args.clone(),
            prepared: prepare_inputs(args),
            active: Arc::new(Mutex::new(Weak::new())),
            #[cfg(test)]
            startup_hook: None,
        }
    }

    #[cfg(test)]
    fn with_startup_hook(mut self, hook: impl Fn(StartupStage) + Send + Sync + 'static) -> Self {
        self.startup_hook = Some(Arc::new(hook));
        self
    }

    #[cfg(test)]
    pub(crate) fn subscribe_scan_and_drain(
        &self,
        args: &ValidatedWatchExtensionArgs,
    ) -> Result<InitialInputState, ChangeSubscriptionError> {
        if args != &self.args {
            return Err(self.error(ErrorKind::Subscribe, None));
        }
        let prepared = self
            .prepared
            .as_ref()
            .ok_or_else(|| self.error(ErrorKind::Subscribe, None))?;
        let mut subscription = self.subscribe(ChangeSubscriptionRequest {
            extension: args.extension.clone(),
            roots: prepared.roots.clone(),
        })?;
        self.stage(StartupStage::Subscribed);
        self.stage(StartupStage::BeforeScan);
        let snapshot = self.scan_inputs(&subscription)?;
        self.stage(StartupStage::Scanned);
        self.stage(StartupStage::BeforeDrain);
        let drained_changes = self.drain_through_barrier(&mut subscription)?;
        self.stage(StartupStage::Drained);
        Ok(InitialInputState {
            subscription,
            snapshot,
            drained_changes,
        })
    }

    #[cfg(test)]
    pub(crate) fn next_relevant_change(
        &self,
        subscription: &mut ChangeSubscription,
    ) -> Result<Option<RelevantChange>, ChangeSubscriptionError> {
        ChangeSubscriptionPort::next_relevant_change(self, subscription)
    }

    #[cfg(test)]
    fn stage(&self, stage: StartupStage) {
        if let Some(hook) = &self.startup_hook {
            hook(stage);
        }
    }

    fn state(&self, kind: ErrorKind) -> Result<Arc<SubscriptionState>, ChangeSubscriptionError> {
        self.active
            .lock()
            .ok()
            .and_then(|state| state.upgrade())
            .ok_or_else(|| self.error(kind, None))
    }

    fn error(&self, kind: ErrorKind, path: Option<RelativePath>) -> ChangeSubscriptionError {
        make_error(kind, self.args.extension.clone(), path)
    }
}

impl ChangeSubscriptionPort for WatchInputAdapter {
    fn subscribe(
        &self,
        request: ChangeSubscriptionRequest,
    ) -> Result<ChangeSubscription, ChangeSubscriptionError> {
        let prepared = self
            .prepared
            .as_ref()
            .ok_or_else(|| self.error(ErrorKind::Subscribe, None))?;
        let already_active = self
            .active
            .lock()
            .ok()
            .and_then(|state| state.upgrade())
            .is_some();
        if request.extension != self.args.extension
            || request.roots != prepared.roots
            || already_active
        {
            return Err(self.error(ErrorKind::Subscribe, None));
        }

        let roots = root_specs(&prepared.workspace, &request.roots);
        let registrations = registration_plan(&prepared.workspace, &roots);
        if registrations.is_empty() {
            return Err(self.error(ErrorKind::Subscribe, None));
        }
        let barrier_directory = prepared
            .workspace
            .join(".tower/watch-barriers")
            .join(format!(
                "{}-{}",
                std::process::id(),
                NEXT_BARRIER_ID.fetch_add(1, Ordering::Relaxed)
            ));
        std::fs::create_dir_all(&barrier_directory)
            .map_err(|_| self.error(ErrorKind::Subscribe, None))?;

        let (sender, receiver) = bounded(QUEUE_CAPACITY);
        let overflowed = Arc::new(AtomicBool::new(false));
        let closed = Arc::new(AtomicBool::new(false));
        let barrier_paths = Arc::new(Mutex::new(BTreeSet::new()));
        let callback_sender = sender.clone();
        let callback_overflowed = Arc::clone(&overflowed);
        let callback_closed = Arc::clone(&closed);
        let callback_barriers = Arc::clone(&barrier_paths);
        let mut watcher = notify::recommended_watcher(move |result: notify::Result<Event>| {
            let Ok(event) = result else {
                callback_closed.store(true, Ordering::Release);
                return;
            };
            enqueue_event(
                event,
                &callback_sender,
                &callback_barriers,
                &callback_overflowed,
                &callback_closed,
            );
        })
        .map_err(|_| self.error(ErrorKind::Subscribe, None))?;
        for (path, mode, context) in &registrations {
            if watcher.watch(path, *mode).is_err() {
                let _ = std::fs::remove_dir(&barrier_directory);
                return Err(self.error(ErrorKind::Subscribe, Some(context.clone())));
            }
        }
        if watcher
            .watch(&barrier_directory, RecursiveMode::NonRecursive)
            .is_err()
        {
            let _ = std::fs::remove_dir(&barrier_directory);
            return Err(self.error(ErrorKind::Subscribe, None));
        }

        let state = Arc::new(SubscriptionState {
            extension: request.extension,
            workspace: prepared.workspace.clone(),
            roots,
            artifact: prepared.artifact.clone(),
            exclusions: Arc::clone(&prepared.exclusions),
            receiver,
            watcher: Mutex::new(Some(watcher)),
            barrier_directory,
            barrier_paths,
            revision: Mutex::new(0),
            overflowed,
            closed,
            #[cfg(test)]
            test_sender: sender,
            #[cfg(test)]
            force_scan_failure: AtomicBool::new(false),
        });
        let mut active = self
            .active
            .lock()
            .map_err(|_| self.error(ErrorKind::Subscribe, None))?;
        *active = Arc::downgrade(&state);
        drop(active);
        let slot = Arc::clone(&self.active);
        Ok(ChangeSubscription::new_for_adapter(move || {
            state.closed.store(true, Ordering::Release);
            if let Ok(mut watcher) = state.watcher.lock() {
                watcher.take();
            }
            let _ = std::fs::remove_dir(&state.barrier_directory);
            if let Ok(mut active) = slot.lock() {
                *active = Weak::new();
            }
        }))
    }

    fn scan_inputs(
        &self,
        _subscription: &ChangeSubscription,
    ) -> Result<InputSnapshot, ChangeSubscriptionError> {
        let state = self.state(ErrorKind::Scan)?;
        #[cfg(test)]
        if state.force_scan_failure.load(Ordering::Acquire) {
            return Err(state.error(ErrorKind::Scan, None));
        }
        let mut files = BTreeSet::new();
        for root in &state.roots {
            if root.directory {
                for entry in WorkspacePathExclusion::walker(&root.absolute) {
                    let entry = entry
                        .map_err(|_| state.error(ErrorKind::Scan, Some(root.relative.clone())))?;
                    if entry
                        .file_type()
                        .is_some_and(|file_type| file_type.is_file())
                    {
                        files.insert(entry.into_path());
                    }
                }
            } else if root.absolute.is_file() {
                files.insert(root.absolute.clone());
            }
        }

        let mut contents = BTreeMap::new();
        for file in files {
            let Some(relative) = relative_path(&state.workspace, &file) else {
                return Err(state.error(ErrorKind::Scan, None));
            };
            if !state.relevant(&relative) || !state.allowed(&relative) {
                continue;
            }
            match std::fs::read(&file) {
                Ok(bytes) => {
                    contents.insert(relative, bytes);
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(state.error(ErrorKind::Scan, Some(relative))),
            }
        }
        let mut digest = Sha256::new();
        for (path, bytes) in contents {
            digest.update((path.as_str().len() as u64).to_le_bytes());
            digest.update(path.as_str().as_bytes());
            digest.update((bytes.len() as u64).to_le_bytes());
            digest.update(bytes);
        }
        let revision = state
            .revision
            .lock()
            .map(|value| InputRevision(*value))
            .map_err(|_| state.error(ErrorKind::Scan, None))?;
        Ok(InputSnapshot {
            revision,
            digest: ContentHash::new(digest.finalize().into()),
        })
    }

    fn next_relevant_change(
        &self,
        _subscription: &mut ChangeSubscription,
    ) -> Result<Option<RelevantChange>, ChangeSubscriptionError> {
        self.state(ErrorKind::Closed)?.poll()
    }

    fn drain_through_barrier(
        &self,
        _subscription: &mut ChangeSubscription,
    ) -> Result<Vec<RelevantChange>, ChangeSubscriptionError> {
        self.state(ErrorKind::Drain)?.drain()
    }
}

impl SubscriptionState {
    fn relevant(&self, path: &RelativePath) -> bool {
        let candidate = Path::new(path.as_str());
        self.roots.iter().any(|root| {
            let expected = Path::new(root.relative.as_str());
            (root.directory && candidate.starts_with(expected))
                || (!root.directory && candidate == expected)
        })
    }

    fn allowed(&self, path: &RelativePath) -> bool {
        if path.as_str().ends_with(".fmt.tmp") {
            return false;
        }
        if path == &self.artifact {
            return false;
        }
        matches!(
            self.exclusions.classify(path),
            Ok(PathExclusionDecision::Allowed)
        )
    }

    fn poll(&self) -> Result<Option<RelevantChange>, ChangeSubscriptionError> {
        self.reject_overflow()?;
        loop {
            match self.receiver.try_recv() {
                Ok(QueueItem::Change(path)) => {
                    if let Some(change) = self.to_change(path)? {
                        return Ok(Some(change));
                    }
                }
                Ok(QueueItem::Barrier(_)) => {}
                Err(TryRecvError::Empty) => {
                    return if self.closed.load(Ordering::Acquire) {
                        Err(self.error(ErrorKind::Closed, None))
                    } else {
                        Ok(None)
                    };
                }
                Err(TryRecvError::Disconnected) => {
                    return Err(self.error(ErrorKind::Closed, None));
                }
            }
            self.reject_overflow()?;
        }
    }

    fn drain(&self) -> Result<Vec<RelevantChange>, ChangeSubscriptionError> {
        self.reject_overflow()?;
        let id = NEXT_BARRIER_ID.fetch_add(1, Ordering::Relaxed);
        let marker = self.barrier_directory.join(format!("{id}.tmp_write"));
        self.barrier_paths
            .lock()
            .map_err(|_| self.error(ErrorKind::Drain, None))?
            .insert(marker.clone());

        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&marker)
        {
            Ok(mut file) => {
                if file.write_all(b"barrier").is_err() {
                    cleanup_markers(std::slice::from_ref(&marker), &self.barrier_paths);
                    return Err(self.error(ErrorKind::Drain, None));
                }
            }
            Err(_) => {
                cleanup_markers(std::slice::from_ref(&marker), &self.barrier_paths);
                return Err(self.error(ErrorKind::Drain, None));
            }
        }

        let mut changes = Vec::new();
        loop {
            self.reject_overflow()?;
            if self.closed.load(Ordering::Acquire) {
                cleanup_markers(std::slice::from_ref(&marker), &self.barrier_paths);
                return Err(self.error(ErrorKind::Drain, None));
            }
            match self.receiver.recv_timeout(BARRIER_TIMEOUT) {
                Ok(QueueItem::Barrier(path)) if path == marker => break,
                Ok(QueueItem::Barrier(_)) => {}
                Ok(QueueItem::Change(path)) => {
                    if let Some(change) = self.to_change(path)? {
                        changes.push(change);
                    }
                }
                Err(_) => {
                    cleanup_markers(std::slice::from_ref(&marker), &self.barrier_paths);
                    return Err(self.error(ErrorKind::Drain, None));
                }
            }
        }
        cleanup_markers(std::slice::from_ref(&marker), &self.barrier_paths);
        loop {
            self.reject_overflow()?;
            match self.receiver.try_recv() {
                Ok(QueueItem::Change(path)) => {
                    if let Some(change) = self.to_change(path)? {
                        changes.push(change);
                    }
                }
                Ok(QueueItem::Barrier(_)) => {}
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return Err(self.error(ErrorKind::Drain, None));
                }
            }
        }
        Ok(changes)
    }

    fn to_change(&self, path: PathBuf) -> Result<Option<RelevantChange>, ChangeSubscriptionError> {
        let Some(relative) = relative_path(&self.workspace, &path) else {
            return Ok(None);
        };
        if !self.relevant(&relative) || !self.allowed(&relative) {
            return Ok(None);
        }
        let mut revision = self
            .revision
            .lock()
            .map_err(|_| self.error(ErrorKind::Drain, None))?;
        *revision = revision
            .checked_add(1)
            .ok_or_else(|| self.error(ErrorKind::Drain, Some(relative.clone())))?;
        Ok(Some(RelevantChange {
            path: relative,
            revision: InputRevision(*revision),
        }))
    }

    fn reject_overflow(&self) -> Result<(), ChangeSubscriptionError> {
        if !self.overflowed.load(Ordering::Acquire) {
            return Ok(());
        }
        Err(self.error(ErrorKind::Drain, None))
    }

    fn error(&self, kind: ErrorKind, path: Option<RelativePath>) -> ChangeSubscriptionError {
        make_error(kind, self.extension.clone(), path)
    }
}

fn prepare_inputs(args: &ValidatedWatchExtensionArgs) -> Option<PreparedInputs> {
    let exclusions = Arc::new(WorkspacePathExclusion::new(args.workspace_root.clone()).ok()?);
    let mut paths = vec![
        args.source_root.clone(),
        args.manifest.clone(),
        args.workspace_root.join("Cargo.toml"),
        args.workspace_root.join("Cargo.lock"),
    ];
    paths.extend(args.watch_inputs.iter().cloned());
    let roots = paths
        .iter()
        .map(|path| relative_path(&args.workspace_root, path))
        .collect::<Option<BTreeSet<_>>>()?;
    let artifact = relative_path(&args.workspace_root, &args.artifact)?;
    Some(PreparedInputs {
        workspace: args.workspace_root.clone(),
        roots,
        artifact,
        exclusions,
    })
}

fn root_specs(workspace: &Path, roots: &BTreeSet<RelativePath>) -> Vec<RootSpec> {
    roots
        .iter()
        .map(|relative| {
            let absolute = workspace.join(relative.as_str());
            RootSpec {
                directory: absolute.is_dir(),
                absolute,
                relative: relative.clone(),
            }
        })
        .collect()
}

fn registration_plan(
    workspace: &Path,
    roots: &[RootSpec],
) -> Vec<(PathBuf, RecursiveMode, RelativePath)> {
    let mut result: Vec<(PathBuf, RecursiveMode, RelativePath)> = Vec::new();
    for root in roots {
        let (path, mode) = if root.directory {
            (root.absolute.clone(), RecursiveMode::Recursive)
        } else {
            let mut existing = root.absolute.as_path();
            while !existing.exists() {
                let Some(parent) = existing.parent() else {
                    break;
                };
                existing = parent;
            }
            let path = if existing.is_dir() {
                existing.to_path_buf()
            } else {
                existing.parent().unwrap_or(workspace).to_path_buf()
            };
            (path, RecursiveMode::NonRecursive)
        };
        if result.iter().any(|(registered, registered_mode, _)| {
            registered == &path
                || (*registered_mode == RecursiveMode::Recursive && path.starts_with(registered))
        }) {
            continue;
        }
        if mode == RecursiveMode::Recursive {
            result.retain(|(registered, _, _)| !registered.starts_with(&path));
        }
        result.push((path, mode, root.relative.clone()));
    }
    result.sort_by(|left, right| left.0.cmp(&right.0));
    result
}

fn enqueue_event(
    event: Event,
    sender: &Sender<QueueItem>,
    barrier_paths: &Mutex<BTreeSet<PathBuf>>,
    overflowed: &AtomicBool,
    closed: &AtomicBool,
) {
    if !matches!(
        event.kind,
        EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
    ) {
        return;
    }
    for path in event.paths {
        let barrier = barrier_paths
            .lock()
            .is_ok_and(|paths| paths.contains(&path));
        let item = if barrier {
            QueueItem::Barrier(path)
        } else {
            QueueItem::Change(path)
        };
        match sender.try_send(item) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => overflowed.store(true, Ordering::Release),
            Err(TrySendError::Disconnected(_)) => closed.store(true, Ordering::Release),
        }
    }
}

fn cleanup_markers(paths: &[PathBuf], barriers: &Mutex<BTreeSet<PathBuf>>) {
    for path in paths {
        let _ = std::fs::remove_file(path);
    }
    if let Ok(mut barriers) = barriers.lock() {
        for path in paths {
            barriers.remove(path);
        }
    }
}

fn relative_path(workspace: &Path, path: &Path) -> Option<RelativePath> {
    let relative = path.strip_prefix(workspace).ok()?;
    Some(RelativePath::new(
        relative.to_str()?.replace(std::path::MAIN_SEPARATOR, "/"),
    ))
}

fn make_error(
    kind: ErrorKind,
    extension: ExtensionId,
    path: Option<RelativePath>,
) -> ChangeSubscriptionError {
    match kind {
        ErrorKind::Subscribe => ChangeSubscriptionError::SubscribeFailed { extension, path },
        ErrorKind::Scan => ChangeSubscriptionError::ScanFailed { extension, path },
        ErrorKind::Drain => ChangeSubscriptionError::DrainFailed { extension, path },
        ErrorKind::Closed => ChangeSubscriptionError::Closed { extension, path },
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::fs;
    use std::io::{self, BufRead, BufReader, Read, Write};
    use std::num::NonZeroU32;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::{UnixListener, UnixStream as StdUnixStream};
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::rc::Rc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use tempfile::TempDir;

    use crate::adapters::cli::ValidatedWatchExtensionArgs;
    use crate::adapters::config::ExtensionWatchConfig;
    use crate::adapters::daemon::client::WorkspaceDaemonClientError;
    use crate::adapters::daemon::socket::socket_path;
    use crate::adapters::daemon::wire::{ControlRequest, ControlResponse, StatusSnapshot};
    use crate::adapters::daemon::{CapabilityReadiness, DaemonLifecycle};
    use crate::adapters::extension::package::validate_manifest_declaration;
    use crate::adapters::mcp::tool_catalog::{ExtensionToolCandidate, project_public_tools};
    use crate::adapters::process::test_support::{
        assert_recorded_process_is_dead, executable, wait_for_file,
    };
    use crate::adapters::process::{
        BoundedOutput, OutputStream, ProcessError, ProcessOutcome, ProcessRequest,
        TerminationStatus, process_fixture_lock,
    };
    use crate::domain::extension_watch::{
        ActivationDeferralReason, BuildId, ExtensionWatchReducer, GuardSnapshot, InputRevision,
        MonotonicMillis, RestartBudget, WatchEffect, WatchEvent, WatchExit, WatchPhase,
        WatchPolicy, WatchReason, WatchSeverity, WatchStatusEvent, WatchTransitionError,
    };
    use crate::domain::{CancellationSignal, NeverCancelled};
    use crate::domain::{ContentHash, ExtensionId, RelativePath};
    use crate::ports::extension_watch::{
        BuildError, BuildHandle, BuildOutcome, BuildOutputStream, BuildRequest,
        CandidateValidationError, ChangeSubscription, ChangeSubscriptionError,
        ChangeSubscriptionPort, ChangeSubscriptionRequest, DaemonControlError, DaemonEvidence,
        DaemonOperation, DaemonProcess, InputSnapshot, InstallationError, MonotonicClockPort,
        PromotionEvidence, RelevantChange, RestartExpectation, RestoreEvidence, RollbackCandidate,
        StageRequest, StagedExtension, StagedInstallationPort, SupervisedBuildPort,
        WorkspaceDaemonPort,
    };
    use extension_protocol::{ExtensionManifest, ManifestValidationError};

    use super::{
        ActivationError, ActivationEvidence, BuildProcessRunner, CancellationBoundary,
        CancellationCoordinator, CancellationError, DaemonActivationAdapter, DiagnosticError,
        ExtensionWatchAdapter, ExtensionWatchError, ForegroundWatchStatusSink, InstallationFault,
        InstallationOperation, QueueItem, SafeWatchStatus, SessionClock, StagedInstallationAdapter,
        StartupStage, SupervisedBuildAdapter, WatchInputAdapter, WatchStatusSink,
        WorkspaceDaemonAdapter, WorkspaceDaemonProcessState, emit_watch_status,
        format_watch_status, run_watch_extension,
    };

    struct FakeProcessRunner {
        results: Mutex<VecDeque<Result<ProcessOutcome, ProcessError>>>,
        requests: Mutex<Vec<ProcessRequest>>,
    }

    impl FakeProcessRunner {
        fn returning(result: Result<ProcessOutcome, ProcessError>) -> Arc<Self> {
            Self::returning_all([result])
        }

        fn returning_all(
            results: impl IntoIterator<Item = Result<ProcessOutcome, ProcessError>>,
        ) -> Arc<Self> {
            Arc::new(Self {
                results: Mutex::new(results.into_iter().collect()),
                requests: Mutex::new(Vec::new()),
            })
        }
    }

    impl BuildProcessRunner for FakeProcessRunner {
        fn run(
            &self,
            request: ProcessRequest,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<ProcessOutcome, ProcessError> {
            self.requests.lock().expect("request log").push(request);
            self.results
                .lock()
                .expect("fake process results")
                .pop_front()
                .expect("configured process result")
        }
    }

    struct ConfidentialDaemonProducer {
        client_payload: String,
        active_work_payload: String,
        called: Cell<bool>,
    }

    impl WorkspaceDaemonPort for ConfidentialDaemonProducer {
        fn status(&self) -> Result<DaemonEvidence, DaemonControlError> {
            self.called.set(true);
            let clients: serde_json::Value = serde_json::from_str(&self.client_payload)
                .expect("client producer payload is valid JSON");
            let active_work: serde_json::Value = serde_json::from_str(&self.active_work_payload)
                .expect("active-work producer payload is valid JSON");
            Ok(DaemonEvidence {
                project: "workspace".into(),
                generation: 1,
                ready: true,
                other_clients: clients["other_clients"].as_u64().expect("client count") as usize,
                active_dispatches: active_work["active_dispatches"]
                    .as_u64()
                    .expect("active dispatch count") as usize,
                tools: None,
            })
        }

        fn shutdown(&self) -> Result<(), DaemonControlError> {
            panic!("guard evidence must not shut down the daemon")
        }

        fn spawn(&self) -> Result<DaemonProcess, DaemonControlError> {
            panic!("guard evidence must not spawn the daemon")
        }

        fn wait_ready(
            &self,
            _process: &mut DaemonProcess,
            _expectation: &RestartExpectation,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<DaemonEvidence, DaemonControlError> {
            panic!("guard evidence must not wait for a daemon")
        }
    }

    #[derive(Default)]
    struct ToggleCancellation(AtomicBool);

    impl ToggleCancellation {
        fn cancel(&self) {
            self.0.store(true, Ordering::Release);
        }
    }

    impl CancellationSignal for ToggleCancellation {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::Acquire)
        }
    }

    struct Fixture {
        _temp: TempDir,
        args: ValidatedWatchExtensionArgs,
    }

    #[derive(Clone, Default)]
    struct RecordingWriter(Rc<RefCell<Vec<u8>>>);

    impl RecordingWriter {
        fn bytes(&self) -> Vec<u8> {
            self.0.borrow().clone()
        }
    }

    impl Write for RecordingWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.borrow_mut().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct SecretFailingWriter;

    impl Write for SecretFailingWriter {
        fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("writer-secret-must-not-leak"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Err(io::Error::other("flush-secret-must-not-leak"))
        }
    }

    fn assert_status_record(
        event: WatchStatusEvent,
        expected_status: SafeWatchStatus,
        expected_record: &str,
    ) {
        let formatted = match format_watch_status(&event) {
            Ok(status) => status,
            Err(_) => panic!("allowlisted status must format"),
        };
        assert!(formatted == expected_status);

        let writer = RecordingWriter::default();
        let recorded = writer.clone();
        let mut sink = ForegroundWatchStatusSink::new(writer);
        assert!(matches!(sink.emit(formatted), Ok(())));
        assert_eq!(recorded.bytes(), expected_record.as_bytes());
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn diagnostics_redact_secrets_sensitive_environment_and_request_payloads() {
        const SPLIT_ARGUMENT_SECRET: &str = "split-argument-secret-9f31";
        const EQUALS_ARGUMENT_SECRET: &str = "equals-argument-secret-a842";
        const ENVIRONMENT_SECRET: &str = "environment-secret-b753";
        const STDOUT_SECRET: &str = "stdout-secret-c664";
        const STDERR_SECRET: &str = "stderr-secret-d575";
        const CLIENT_PAYLOAD_SECRET: &str = "client-payload-secret-e486";
        const ACTIVE_WORK_SECRET: &str = "active-work-secret-f397";
        const CANONICAL_PATH_SECRET: &str = "canonical-path-secret-0188";

        let fixture = Fixture::new();
        let canonical_workspace = fixture.args.workspace_root.join(CANONICAL_PATH_SECRET);
        fs::create_dir(&canonical_workspace).expect("confidential canonical workspace");
        let canonical_workspace = canonical_workspace
            .canonicalize()
            .expect("canonical confidential workspace");
        let mut args = fixture.args.clone();
        args.workspace_root = canonical_workspace.clone();
        args.build_argv = vec![
            "/usr/bin/env".into(),
            format!("WATCH_TOKEN={ENVIRONMENT_SECRET}"),
            "/bin/sh".into(),
            "-c".into(),
            "printf '%s\\n' \"$WATCH_TOKEN\" \"$1\" \"$2\" \"$3\"; printf '%s\\n' \"$4\" >&2; exit 17".into(),
            "watch-build".into(),
            SPLIT_ARGUMENT_SECRET.into(),
            format!("--token={EQUALS_ARGUMENT_SECRET}"),
            STDOUT_SECRET.into(),
            STDERR_SECRET.into(),
        ];
        let builder = SupervisedBuildAdapter::new(&args);
        let request = BuildRequest {
            revision: InputRevision(8),
            extension: args.extension.clone(),
            artifact: RelativePath::new("target/debug/example"),
            argv: args.build_argv.clone(),
        };
        let mut handle = builder
            .start(request, &NeverCancelled)
            .expect("confidential build producer starts");
        let build_error = builder.wait(&mut handle, &NeverCancelled);
        assert!(matches!(
            build_error,
            Err(BuildError::NonZeroExit {
                revision: InputRevision(8),
                code: 17,
            })
        ));

        let client_payload =
            format!(r#"{{"request":"{CLIENT_PAYLOAD_SECRET}","other_clients":2}}"#);
        let active_work_payload =
            format!(r#"{{"active":"{ACTIVE_WORK_SECRET}","active_dispatches":3}}"#);
        let daemon = ConfidentialDaemonProducer {
            client_payload: client_payload.clone(),
            active_work_payload: active_work_payload.clone(),
            called: Cell::new(false),
        };
        let installation = FakeActivationInstallation::new();
        let clock = FakeActivationClock::new(41);
        let observer = |_event| Ok(());
        let activation = DaemonActivationAdapter::new(&daemon, &installation, &clock, &observer);
        let guard = activation
            .evaluate_guard(true)
            .expect("confidential daemon producer returns typed guard evidence");
        assert!(daemon.called.get());
        assert_eq!(guard.other_clients, 2);
        assert_eq!(guard.active_dispatches, 3);

        let limit = NonZeroU32::new(3).expect("nonzero limit");
        let startup = WatchStatusEvent {
            workspace: "workspace".into(),
            extension: ExtensionId::new("example"),
            daemon_target: "tower daemon".into(),
            watched: vec![RelativePath::new("extensions/example")],
            ignored: vec![RelativePath::new("target")],
            executable_basename: "env".into(),
            argument_labels: (0..args.build_argv.len())
                .map(|index| format!("arg[{index}]"))
                .collect(),
            phase: WatchPhase::Starting,
            severity: WatchSeverity::Info,
            reason: WatchReason::Started,
            revision: InputRevision(0),
            build_id: None,
            exit: None,
            other_clients: 0,
            active_dispatches: 0,
            attempts: 0,
            limit,
            recovery_location: None,
            reconnect_required: false,
        };
        let status = WatchStatusEvent {
            phase: WatchPhase::Watching,
            reason: WatchReason::BuildSucceeded,
            revision: InputRevision(7),
            ..startup.clone()
        };
        let log = WatchStatusEvent {
            phase: WatchPhase::Deferred,
            severity: WatchSeverity::Warning,
            reason: WatchReason::ActiveDispatches,
            active_dispatches: guard.active_dispatches,
            ..startup.clone()
        };
        let error = WatchStatusEvent {
            phase: WatchPhase::Failed,
            severity: WatchSeverity::Error,
            reason: WatchReason::BuildFailed,
            revision: InputRevision(8),
            exit: Some(WatchExit::Exited { code: 17 }),
            ..startup.clone()
        };
        let guidance = WatchStatusEvent {
            phase: WatchPhase::Deferred,
            severity: WatchSeverity::Warning,
            reason: WatchReason::OtherClients,
            other_clients: guard.other_clients,
            ..startup.clone()
        };
        let recovery = WatchStatusEvent {
            phase: WatchPhase::Recovering,
            severity: WatchSeverity::Warning,
            reason: WatchReason::RecoveryStarted,
            recovery_location: Some(RelativePath::new(".tower/extensions/example.rollback")),
            ..startup.clone()
        };
        let reconnect = WatchStatusEvent {
            phase: WatchPhase::Restarting,
            severity: WatchSeverity::Warning,
            reason: WatchReason::ReconnectRequired,
            reconnect_required: true,
            ..startup.clone()
        };

        let writer = RecordingWriter::default();
        let recorded = writer.clone();
        let mut diagnostics = ForegroundWatchStatusSink::new(writer);
        for event in [
            &startup, &status, &log, &error, &guidance, &recovery, &reconnect,
        ] {
            assert!(matches!(emit_watch_status(&mut diagnostics, event), Ok(())));
        }

        let output = String::from_utf8(recorded.bytes()).expect("UTF-8 diagnostics");
        assert_eq!(output.lines().count(), 7);
        assert!(output.contains("workspace"));
        assert!(output.contains("example"));
        assert!(output.contains("tower daemon"));
        assert!(output.contains("arg[0]"));
        for confidential in [
            SPLIT_ARGUMENT_SECRET,
            EQUALS_ARGUMENT_SECRET,
            ENVIRONMENT_SECRET,
            STDOUT_SECRET,
            STDERR_SECRET,
            CLIENT_PAYLOAD_SECRET,
            ACTIVE_WORK_SECRET,
            CANONICAL_PATH_SECRET,
            &client_payload,
            &active_work_payload,
        ] {
            assert!(
                !output.contains(confidential),
                "confidential input was serialized"
            );
        }
        assert!(!output.contains("--token"));
        assert!(!output.contains(canonical_workspace.to_string_lossy().as_ref()));

        for (invalid, field) in [
            (
                WatchStatusEvent {
                    workspace: String::new(),
                    ..startup.clone()
                },
                "workspace",
            ),
            (
                WatchStatusEvent {
                    watched: vec![RelativePath::new("../outside-workspace")],
                    ..startup.clone()
                },
                "watched",
            ),
            (
                WatchStatusEvent {
                    argument_labels: vec!["argument value".into()],
                    ..startup.clone()
                },
                "argument_labels",
            ),
            (
                WatchStatusEvent {
                    executable_basename: "bin/example".into(),
                    ..startup.clone()
                },
                "executable_basename",
            ),
            (
                WatchStatusEvent {
                    recovery_location: Some(RelativePath::new("/outside-workspace")),
                    ..startup
                },
                "recovery_location",
            ),
        ] {
            let untouched_writer = RecordingWriter::default();
            let untouched_recording = untouched_writer.clone();
            let mut untouched_diagnostics = ForegroundWatchStatusSink::new(untouched_writer);
            let rejected = emit_watch_status(&mut untouched_diagnostics, &invalid);
            assert!(
                matches!(rejected, Err(DiagnosticError::UnsupportedField { field: actual }) if actual == field),
                "invalid {field} must fail before emission"
            );
            assert!(
                untouched_recording.bytes().is_empty(),
                "invalid {field} must not write a diagnostic"
            );
        }
    }

    #[test]
    fn status_examples_are_generated_from_the_allowlisted_formatter() {
        let limit = NonZeroU32::new(3).expect("nonzero limit");

        assert_status_record(
            WatchStatusEvent {
                workspace: "atelier \"é\"\nprincipal".into(),
                extension: ExtensionId::new("éditeur"),
                daemon_target: "tower\\daemon".into(),
                watched: vec![RelativePath::new("src/é")],
                ignored: vec![RelativePath::new("target/cache")],
                executable_basename: "éditeur".into(),
                argument_labels: vec!["arg[0]".into(), "arg[1]".into()],
                phase: WatchPhase::Starting,
                severity: WatchSeverity::Info,
                reason: WatchReason::Started,
                revision: InputRevision(0),
                build_id: None,
                exit: None,
                other_clients: 0,
                active_dispatches: 0,
                attempts: 0,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            SafeWatchStatus {
                workspace: "atelier \"é\"\nprincipal".into(),
                extension: ExtensionId::new("éditeur"),
                daemon_target: "tower\\daemon".into(),
                watched: vec![RelativePath::new("src/é")],
                ignored: vec![RelativePath::new("target/cache")],
                executable_basename: "éditeur".into(),
                argument_labels: vec!["arg[0]".into(), "arg[1]".into()],
                phase: WatchPhase::Starting,
                severity: WatchSeverity::Info,
                reason: WatchReason::Started,
                revision: InputRevision(0),
                build_id: None,
                exit: None,
                other_clients: 0,
                active_dispatches: 0,
                attempts: 0,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            concat!(
                r#"{"workspace":"atelier \"é\"\nprincipal","extension":"éditeur","daemon_target":"tower\\daemon","watched":["src/é"],"ignored":["target/cache"],"executable_basename":"éditeur","argument_labels":["arg[0]","arg[1]"],"phase":"starting","severity":"info","reason":"started","revision":0,"build_id":null,"exit":null,"other_clients":0,"active_dispatches":0,"attempts":0,"limit":3,"recovery_location":null,"reconnect_required":false,"guidance":null}"#,
                "\n"
            ),
        );

        assert_status_record(
            WatchStatusEvent {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Deferred,
                severity: WatchSeverity::Warning,
                reason: WatchReason::OtherClients,
                revision: InputRevision(7),
                build_id: Some(BuildId {
                    revision: InputRevision(7),
                    digest: ContentHash::new([0xab; 32]),
                }),
                exit: None,
                other_clients: 2,
                active_dispatches: 0,
                attempts: 1,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            SafeWatchStatus {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Deferred,
                severity: WatchSeverity::Warning,
                reason: WatchReason::OtherClients,
                revision: InputRevision(7),
                build_id: Some(BuildId {
                    revision: InputRevision(7),
                    digest: ContentHash::new([0xab; 32]),
                }),
                exit: None,
                other_clients: 2,
                active_dispatches: 0,
                attempts: 1,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            concat!(
                r#"{"workspace":"workspace","extension":"example","daemon_target":"tower daemon","watched":["extensions/example"],"ignored":["target"],"executable_basename":"example","argument_labels":["arg[0]"],"phase":"deferred","severity":"warning","reason":"other_clients","revision":7,"build_id":{"revision":7,"digest":"abababababababababababababababababababababababababababababababab"},"exit":null,"other_clients":2,"active_dispatches":0,"attempts":1,"limit":3,"recovery_location":null,"reconnect_required":false,"guidance":"Wait for clients and work to finish in workspace. Stop tower daemon, install the retained stage for example, then restart tower daemon."}"#,
                "\n"
            ),
        );

        assert_status_record(
            WatchStatusEvent {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Failed,
                severity: WatchSeverity::Error,
                reason: WatchReason::BuildFailed,
                revision: InputRevision(8),
                build_id: None,
                exit: Some(WatchExit::Exited { code: 17 }),
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            SafeWatchStatus {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Failed,
                severity: WatchSeverity::Error,
                reason: WatchReason::BuildFailed,
                revision: InputRevision(8),
                build_id: None,
                exit: Some(WatchExit::Exited { code: 17 }),
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            concat!(
                r#"{"workspace":"workspace","extension":"example","daemon_target":"tower daemon","watched":["extensions/example"],"ignored":["target"],"executable_basename":"example","argument_labels":["arg[0]"],"phase":"failed","severity":"error","reason":"build_failed","revision":8,"build_id":null,"exit":{"exited":17},"other_clients":0,"active_dispatches":0,"attempts":2,"limit":3,"recovery_location":null,"reconnect_required":false,"guidance":null}"#,
                "\n"
            ),
        );

        assert_status_record(
            WatchStatusEvent {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Recovering,
                severity: WatchSeverity::Warning,
                reason: WatchReason::RecoveryStarted,
                revision: InputRevision(9),
                build_id: Some(BuildId {
                    revision: InputRevision(9),
                    digest: ContentHash::new([0xcd; 32]),
                }),
                exit: Some(WatchExit::Signalled),
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: Some(RelativePath::new(".tower/extensions/example.rollback")),
                reconnect_required: false,
            },
            SafeWatchStatus {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Recovering,
                severity: WatchSeverity::Warning,
                reason: WatchReason::RecoveryStarted,
                revision: InputRevision(9),
                build_id: Some(BuildId {
                    revision: InputRevision(9),
                    digest: ContentHash::new([0xcd; 32]),
                }),
                exit: Some(WatchExit::Signalled),
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: Some(RelativePath::new(".tower/extensions/example.rollback")),
                reconnect_required: false,
            },
            concat!(
                r#"{"workspace":"workspace","extension":"example","daemon_target":"tower daemon","watched":["extensions/example"],"ignored":["target"],"executable_basename":"example","argument_labels":["arg[0]"],"phase":"recovering","severity":"warning","reason":"recovery_started","revision":9,"build_id":{"revision":9,"digest":"cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"},"exit":"signalled","other_clients":0,"active_dispatches":0,"attempts":2,"limit":3,"recovery_location":".tower/extensions/example.rollback","reconnect_required":false,"guidance":"Inspect .tower/extensions/example.rollback before restarting tower daemon."}"#,
                "\n"
            ),
        );

        assert_status_record(
            WatchStatusEvent {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Restarting,
                severity: WatchSeverity::Warning,
                reason: WatchReason::ReconnectRequired,
                revision: InputRevision(10),
                build_id: Some(BuildId {
                    revision: InputRevision(10),
                    digest: ContentHash::new([0xef; 32]),
                }),
                exit: None,
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: None,
                reconnect_required: true,
            },
            SafeWatchStatus {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Restarting,
                severity: WatchSeverity::Warning,
                reason: WatchReason::ReconnectRequired,
                revision: InputRevision(10),
                build_id: Some(BuildId {
                    revision: InputRevision(10),
                    digest: ContentHash::new([0xef; 32]),
                }),
                exit: None,
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: None,
                reconnect_required: true,
            },
            concat!(
                r#"{"workspace":"workspace","extension":"example","daemon_target":"tower daemon","watched":["extensions/example"],"ignored":["target"],"executable_basename":"example","argument_labels":["arg[0]"],"phase":"restarting","severity":"warning","reason":"reconnect_required","revision":10,"build_id":{"revision":10,"digest":"efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef"},"exit":null,"other_clients":0,"active_dispatches":0,"attempts":2,"limit":3,"recovery_location":null,"reconnect_required":true,"guidance":"Reconnect all MCP clients of tower daemon in workspace."}"#,
                "\n"
            ),
        );

        assert_status_record(
            WatchStatusEvent {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Cancelled,
                severity: WatchSeverity::Info,
                reason: WatchReason::Cancelled,
                revision: InputRevision(10),
                build_id: None,
                exit: None,
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            SafeWatchStatus {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Cancelled,
                severity: WatchSeverity::Info,
                reason: WatchReason::Cancelled,
                revision: InputRevision(10),
                build_id: None,
                exit: None,
                other_clients: 0,
                active_dispatches: 0,
                attempts: 2,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            concat!(
                r#"{"workspace":"workspace","extension":"example","daemon_target":"tower daemon","watched":["extensions/example"],"ignored":["target"],"executable_basename":"example","argument_labels":["arg[0]"],"phase":"cancelled","severity":"info","reason":"cancelled","revision":10,"build_id":null,"exit":null,"other_clients":0,"active_dispatches":0,"attempts":2,"limit":3,"recovery_location":null,"reconnect_required":false,"guidance":null}"#,
                "\n"
            ),
        );

        assert_status_record(
            WatchStatusEvent {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Failed,
                severity: WatchSeverity::Error,
                reason: WatchReason::TerminalFailure,
                revision: InputRevision(11),
                build_id: None,
                exit: Some(WatchExit::OtherFailure),
                other_clients: 0,
                active_dispatches: 0,
                attempts: 3,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            SafeWatchStatus {
                workspace: "workspace".into(),
                extension: ExtensionId::new("example"),
                daemon_target: "tower daemon".into(),
                watched: vec![RelativePath::new("extensions/example")],
                ignored: vec![RelativePath::new("target")],
                executable_basename: "example".into(),
                argument_labels: vec!["arg[0]".into()],
                phase: WatchPhase::Failed,
                severity: WatchSeverity::Error,
                reason: WatchReason::TerminalFailure,
                revision: InputRevision(11),
                build_id: None,
                exit: Some(WatchExit::OtherFailure),
                other_clients: 0,
                active_dispatches: 0,
                attempts: 3,
                limit,
                recovery_location: None,
                reconnect_required: false,
            },
            concat!(
                r#"{"workspace":"workspace","extension":"example","daemon_target":"tower daemon","watched":["extensions/example"],"ignored":["target"],"executable_basename":"example","argument_labels":["arg[0]"],"phase":"failed","severity":"error","reason":"terminal_failure","revision":11,"build_id":null,"exit":"other_failure","other_clients":0,"active_dispatches":0,"attempts":3,"limit":3,"recovery_location":null,"reconnect_required":false,"guidance":null}"#,
                "\n"
            ),
        );

        let mut failing_sink = ForegroundWatchStatusSink::new(SecretFailingWriter);
        let write_failure = failing_sink.emit(SafeWatchStatus {
            workspace: "workspace".into(),
            extension: ExtensionId::new("example"),
            daemon_target: "tower daemon".into(),
            watched: vec![RelativePath::new("extensions/example")],
            ignored: vec![RelativePath::new("target")],
            executable_basename: "example".into(),
            argument_labels: vec!["arg[0]".into()],
            phase: WatchPhase::Starting,
            severity: WatchSeverity::Info,
            reason: WatchReason::Started,
            revision: InputRevision(0),
            build_id: None,
            exit: None,
            other_clients: 0,
            active_dispatches: 0,
            attempts: 0,
            limit,
            recovery_location: None,
            reconnect_required: false,
        });
        assert!(matches!(write_failure, Err(DiagnosticError::WriteFailed)));
    }

    impl Fixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("temporary workspace");
            let workspace = temp.path().canonicalize().expect("canonical workspace");
            let source = workspace.join("extensions/example");
            let shared = workspace.join("shared-inputs");
            fs::create_dir_all(source.join("src")).expect("extension source");
            fs::create_dir_all(&shared).expect("declared input");
            fs::create_dir_all(workspace.join("target/debug")).expect("artifact parent");
            fs::write(source.join("extension.toml"), "name = 'example'\n").expect("manifest");
            fs::write(source.join("src/lib.rs"), "pub fn value() -> u8 { 1 }\n").expect("source");
            fs::write(workspace.join("Cargo.toml"), "[workspace]\n").expect("workspace manifest");
            fs::write(workspace.join("Cargo.lock"), "version = 4\n").expect("workspace lock");
            Self {
                args: ValidatedWatchExtensionArgs {
                    extension: ExtensionId::new("example"),
                    workspace_root: workspace.clone(),
                    source_root: source.clone(),
                    manifest: source.join("extension.toml"),
                    artifact: workspace.join("target/debug/example"),
                    watch_inputs: vec![shared],
                    build_argv: vec!["cargo".into(), "build".into()],
                },
                _temp: temp,
            }
        }
    }

    fn mutate_create_modify_rename_delete(root: &Path, boundary: &str) {
        let created = root.join(format!("{boundary}-created.rs"));
        let renamed = root.join(format!("{boundary}-renamed.rs"));
        fs::write(&created, "one\n").expect("create boundary input");
        fs::write(&created, "two\n").expect("modify boundary input");
        fs::rename(&created, &renamed).expect("rename boundary input");
        fs::remove_file(&renamed).expect("delete boundary input");
    }

    fn started_reducer(extension: &ExtensionId) -> ExtensionWatchReducer {
        let limit = NonZeroU32::new(3).expect("nonzero limit");
        let mut reducer = ExtensionWatchReducer::new(WatchPolicy {
            grouping_interval_ms: 1,
            restart_attempt_limit: limit,
            final_guard_max_age_ms: 500,
        })
        .expect("watch policy");
        reducer
            .apply(WatchEvent::Started {
                labels: WatchStatusEvent {
                    workspace: "workspace".into(),
                    extension: extension.clone(),
                    daemon_target: "tower daemon".into(),
                    watched: vec![RelativePath::new("shared-inputs")],
                    ignored: Vec::new(),
                    executable_basename: "example".into(),
                    argument_labels: vec!["arg[0]".into()],
                    phase: WatchPhase::Starting,
                    severity: WatchSeverity::Info,
                    reason: WatchReason::Started,
                    revision: InputRevision(0),
                    build_id: None,
                    exit: None,
                    other_clients: 0,
                    active_dispatches: 0,
                    attempts: 0,
                    limit,
                    recovery_location: None,
                    reconnect_required: false,
                },
            })
            .expect("watch starts");
        reducer
    }

    fn drain_boundary(
        adapter: &WatchInputAdapter,
        subscription: &mut ChangeSubscription,
        root: &Path,
        boundary: &str,
    ) -> Vec<RelevantChange> {
        mutate_create_modify_rename_delete(root, boundary);
        let changes = adapter
            .drain_through_barrier(subscription)
            .expect("boundary drain");
        assert!(!changes.is_empty(), "{boundary} produced no native changes");
        assert!(
            changes
                .windows(2)
                .all(|pair| pair[0].revision < pair[1].revision)
        );
        changes
    }

    fn queue_changes(reducer: &mut ExtensionWatchReducer, changes: &[RelevantChange]) {
        let mut queued = 0;
        for change in changes {
            queued += reducer
                .apply(WatchEvent::Changed {
                    at: MonotonicMillis(change.revision.0),
                })
                .expect("boundary change")
                .iter()
                .filter(|effect| {
                    matches!(
                        effect,
                        WatchEffect::Emit { event }
                            if event.reason == WatchReason::BuildQueued
                    )
                })
                .count();
        }
        assert_eq!(queued, 1, "busy boundary must queue exactly one pass");
    }

    fn release_one_latest_pass(
        reducer: &mut ExtensionWatchReducer,
        changes: &[RelevantChange],
    ) -> InputRevision {
        let latest = changes.last().expect("latest boundary change").revision;
        let effects = reducer
            .apply(WatchEvent::Superseded)
            .expect("superseded pass");
        assert_eq!(
            effects
                .iter()
                .filter(|effect| matches!(effect, WatchEffect::Build { .. }))
                .count(),
            1
        );
        assert!(effects.contains(&WatchEffect::Build { revision: latest }));
        latest
    }

    fn build_id(revision: InputRevision, marker: u8) -> BuildId {
        BuildId {
            revision,
            digest: ContentHash::new([marker; 32]),
        }
    }

    fn clear_guard(at: u64) -> GuardSnapshot {
        GuardSnapshot {
            dedicated_workspace: true,
            daemon_ready: true,
            other_clients: 0,
            active_dispatches: 0,
            checked_at: MonotonicMillis(at),
        }
    }

    struct FakeActivationClock(Cell<MonotonicMillis>);

    impl FakeActivationClock {
        fn new(now: u64) -> Self {
            Self(Cell::new(MonotonicMillis(now)))
        }

        fn advance(&self, millis: u64) {
            self.0.set(MonotonicMillis(self.0.get().0 + millis));
        }
    }

    impl MonotonicClockPort for FakeActivationClock {
        fn now(&self) -> MonotonicMillis {
            self.0.get()
        }
    }

    struct FakeActivationDaemon {
        project: String,
        statuses: RefCell<VecDeque<Result<DaemonEvidence, DaemonControlError>>>,
        shutdowns: RefCell<VecDeque<Result<(), DaemonControlError>>>,
        spawns: RefCell<VecDeque<Result<(), DaemonControlError>>>,
        waits: RefCell<VecDeque<Result<DaemonEvidence, DaemonControlError>>>,
        calls: RefCell<Vec<&'static str>>,
        wait_expectations: RefCell<Vec<RestartExpectation>>,
        cleanup_calls: Rc<Cell<usize>>,
        trace: Option<Rc<RefCell<Vec<ActivationTrace>>>>,
    }

    #[allow(clippy::large_enum_variant)]
    #[derive(Clone, Debug, PartialEq, Eq)]
    enum ActivationTrace {
        Daemon(&'static str),
        InstallationRestore,
        Observer(WatchEvent),
    }

    impl FakeActivationDaemon {
        fn new(project: &str) -> Self {
            Self {
                project: project.to_owned(),
                statuses: RefCell::new(VecDeque::new()),
                shutdowns: RefCell::new(VecDeque::new()),
                spawns: RefCell::new(VecDeque::new()),
                waits: RefCell::new(VecDeque::new()),
                calls: RefCell::new(Vec::new()),
                wait_expectations: RefCell::new(Vec::new()),
                cleanup_calls: Rc::new(Cell::new(0)),
                trace: None,
            }
        }

        fn with_trace(mut self, trace: Rc<RefCell<Vec<ActivationTrace>>>) -> Self {
            self.trace = Some(trace);
            self
        }

        fn trace(&self, event: ActivationTrace) {
            if let Some(trace) = &self.trace {
                trace.borrow_mut().push(event);
            }
        }

        fn launch_count(&self) -> usize {
            self.calls
                .borrow()
                .iter()
                .filter(|call| **call == "spawn")
                .count()
        }

        fn shutdown_count(&self) -> usize {
            self.calls
                .borrow()
                .iter()
                .filter(|call| **call == "shutdown")
                .count()
        }

        fn wait_count(&self) -> usize {
            self.calls
                .borrow()
                .iter()
                .filter(|call| **call == "wait_ready")
                .count()
        }
    }

    impl WorkspaceDaemonPort for FakeActivationDaemon {
        fn status(&self) -> Result<DaemonEvidence, DaemonControlError> {
            self.calls.borrow_mut().push("status");
            self.trace(ActivationTrace::Daemon("status"));
            self.statuses
                .borrow_mut()
                .pop_front()
                .expect("configured status result")
        }

        fn shutdown(&self) -> Result<(), DaemonControlError> {
            self.calls.borrow_mut().push("shutdown");
            self.trace(ActivationTrace::Daemon("shutdown"));
            self.shutdowns
                .borrow_mut()
                .pop_front()
                .expect("configured shutdown result")
        }

        fn spawn(&self) -> Result<DaemonProcess, DaemonControlError> {
            self.calls.borrow_mut().push("spawn");
            self.trace(ActivationTrace::Daemon("spawn"));
            self.spawns
                .borrow_mut()
                .pop_front()
                .expect("configured spawn result")?;
            let cleanup_calls = Rc::clone(&self.cleanup_calls);
            Ok(DaemonProcess::new_for_adapter(move || {
                cleanup_calls.set(cleanup_calls.get() + 1);
            }))
        }

        fn wait_ready(
            &self,
            process: &mut DaemonProcess,
            expectation: &RestartExpectation,
            cancellation: &dyn CancellationSignal,
        ) -> Result<DaemonEvidence, DaemonControlError> {
            self.calls.borrow_mut().push("wait_ready");
            self.trace(ActivationTrace::Daemon("wait_ready"));
            self.wait_expectations
                .borrow_mut()
                .push(expectation.clone());
            if cancellation.is_cancelled() {
                return Err(DaemonControlError::Cancelled {
                    project: self.project.clone(),
                    operation: DaemonOperation::WaitReady,
                });
            }
            let result = self
                .waits
                .borrow_mut()
                .pop_front()
                .expect("configured wait result");
            if result.is_ok() {
                process.disarm_cleanup();
            }
            result
        }
    }

    struct FakeActivationInstallation {
        restores: RefCell<VecDeque<Result<RestoreEvidence, InstallationError>>>,
        restore_calls: RefCell<Vec<RollbackCandidate>>,
        trace: Option<Rc<RefCell<Vec<ActivationTrace>>>>,
    }

    impl FakeActivationInstallation {
        fn new() -> Self {
            Self {
                restores: RefCell::new(VecDeque::new()),
                restore_calls: RefCell::new(Vec::new()),
                trace: None,
            }
        }

        fn with_trace(mut self, trace: Rc<RefCell<Vec<ActivationTrace>>>) -> Self {
            self.trace = Some(trace);
            self
        }
    }

    impl StagedInstallationPort for FakeActivationInstallation {
        fn stage(&self, _request: StageRequest) -> Result<StagedExtension, InstallationError> {
            panic!("activation does not stage")
        }

        fn promote(
            &self,
            _staged: &StagedExtension,
        ) -> Result<PromotionEvidence, InstallationError> {
            panic!("activation does not promote")
        }

        fn restore(
            &self,
            rollback: &RollbackCandidate,
        ) -> Result<RestoreEvidence, InstallationError> {
            if let Some(trace) = &self.trace {
                trace
                    .borrow_mut()
                    .push(ActivationTrace::InstallationRestore);
            }
            self.restore_calls.borrow_mut().push(rollback.clone());
            self.restores
                .borrow_mut()
                .pop_front()
                .expect("configured restore result")
        }

        fn discard_uncommitted(&self, _staged: StagedExtension) -> Result<(), InstallationError> {
            panic!("activation does not discard")
        }
    }

    fn activation_tools(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    }

    fn activation_expectation(tools: BTreeSet<String>) -> RestartExpectation {
        RestartExpectation {
            project: "workspace-project".to_owned(),
            extension: ExtensionId::new("formatter"),
            tools,
            deadline: Some(MonotonicMillis(9_000)),
        }
    }

    fn activation_daemon(generation: u64, tools: BTreeSet<String>) -> DaemonEvidence {
        DaemonEvidence {
            project: "workspace-project".to_owned(),
            generation,
            ready: true,
            other_clients: 0,
            active_dispatches: 0,
            tools: Some(tools),
        }
    }

    fn activation_promotion(rollback_tools: Option<BTreeSet<String>>) -> PromotionEvidence {
        let candidate = build_id(InputRevision(7), 0x71);
        PromotionEvidence {
            staged: candidate,
            stage: RelativePath::new(".tower/stage/formatter-candidate"),
            active: candidate,
            location: RelativePath::new(".tower/extensions/formatter"),
            rollback: rollback_tools.map(|tools| RollbackCandidate {
                build_id: build_id(InputRevision(6), 0x61),
                location: RelativePath::new(".tower/extensions/formatter.rollback"),
                tools,
            }),
        }
    }

    fn reducer_at_initial_guard(marker: u8) -> (ExtensionWatchReducer, BuildId) {
        let extension = ExtensionId::new("formatter");
        let mut reducer = started_reducer(&extension);
        reducer
            .apply(WatchEvent::InputsReady {
                at: MonotonicMillis(10),
            })
            .expect("inputs ready");
        reducer
            .apply(WatchEvent::GroupElapsed {
                at: MonotonicMillis(11),
            })
            .expect("build starts");
        let candidate = build_id(InputRevision(0), marker);
        reducer
            .apply(WatchEvent::Built {
                build_id: candidate,
            })
            .expect("candidate built");
        reducer
            .apply(WatchEvent::Validated {
                build_id: candidate,
            })
            .expect("candidate validated");
        (reducer, candidate)
    }

    fn assert_deferred(
        effects: &[WatchEffect],
        candidate: BuildId,
        reason: ActivationDeferralReason,
    ) {
        assert!(effects.contains(&WatchEffect::ActivationDeferred {
            reasons: vec![reason],
            build_id: candidate,
        }));
        assert!(
            !effects
                .iter()
                .any(|effect| matches!(effect, WatchEffect::Promote { .. }))
        );
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn two_guards_defer_for_each_conflict_and_final_guard_is_fresh() {
        let conflicts = [
            (false, true, 0, 0, ActivationDeferralReason::NotDedicated),
            (true, false, 0, 0, ActivationDeferralReason::DaemonNotReady),
            (
                true,
                true,
                2,
                0,
                ActivationDeferralReason::OtherClients { count: 2 },
            ),
            (
                true,
                true,
                0,
                3,
                ActivationDeferralReason::ActiveDispatches { count: 3 },
            ),
        ];

        for (index, (dedicated, ready, other_clients, active_dispatches, reason)) in
            conflicts.into_iter().enumerate()
        {
            let daemon = FakeActivationDaemon::new("workspace-project");
            daemon.statuses.borrow_mut().push_back(Ok(DaemonEvidence {
                project: "workspace-project".to_owned(),
                generation: 40,
                ready,
                other_clients,
                active_dispatches,
                tools: None,
            }));
            let installation = FakeActivationInstallation::new();
            let clock = FakeActivationClock::new(100 + index as u64);
            let observer = |_event| Ok(());
            let adapter = DaemonActivationAdapter::new(&daemon, &installation, &clock, &observer);
            let snapshot = adapter.evaluate_guard(dedicated).expect("guard snapshot");
            assert_eq!(
                snapshot,
                GuardSnapshot {
                    dedicated_workspace: dedicated,
                    daemon_ready: ready,
                    other_clients,
                    active_dispatches,
                    checked_at: MonotonicMillis(100 + index as u64),
                }
            );
            let (mut reducer, candidate) = reducer_at_initial_guard(index as u8 + 1);
            let effects = reducer
                .apply(WatchEvent::GuardChecked {
                    snapshot,
                    now: clock.now(),
                })
                .expect("safety conflict defers");
            assert_deferred(&effects, candidate, reason);
            assert_eq!(daemon.shutdown_count(), 0);
            assert_eq!(daemon.launch_count(), 0);
        }

        let race_daemon = FakeActivationDaemon::new("workspace-project");
        race_daemon.statuses.borrow_mut().extend([
            Ok(activation_daemon(41, BTreeSet::new())),
            Ok(DaemonEvidence {
                project: "workspace-project".to_owned(),
                generation: 41,
                ready: true,
                other_clients: 1,
                active_dispatches: 0,
                tools: None,
            }),
        ]);
        let race_installation = FakeActivationInstallation::new();
        let race_clock = FakeActivationClock::new(200);
        let observer = |_event| Ok(());
        let race_adapter =
            DaemonActivationAdapter::new(&race_daemon, &race_installation, &race_clock, &observer);
        let (mut reducer, candidate) = reducer_at_initial_guard(9);
        let initial = race_adapter.evaluate_guard(true).expect("initial guard");
        reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: initial,
                now: race_clock.now(),
            })
            .expect("initial guard clears");
        let final_snapshot = race_adapter.evaluate_guard(true).expect("final guard");
        let effects = reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: final_snapshot,
                now: race_clock.now(),
            })
            .expect("second-check race defers");
        assert_deferred(
            &effects,
            candidate,
            ActivationDeferralReason::OtherClients { count: 1 },
        );
        assert_eq!(race_daemon.shutdown_count(), 0);
        assert_eq!(race_daemon.launch_count(), 0);

        let failed_guard_daemon = FakeActivationDaemon::new("workspace-project");
        let status_error = DaemonControlError::StatusFailed {
            project: "workspace-project".to_owned(),
            operation: DaemonOperation::Status,
        };
        failed_guard_daemon
            .statuses
            .borrow_mut()
            .push_back(Err(status_error.clone()));
        let failed_guard_installation = FakeActivationInstallation::new();
        let failed_guard_clock = FakeActivationClock::new(300);
        let failed_guard_observer = |_event| Ok(());
        let failed_guard_adapter = DaemonActivationAdapter::new(
            &failed_guard_daemon,
            &failed_guard_installation,
            &failed_guard_clock,
            &failed_guard_observer,
        );
        assert_eq!(failed_guard_adapter.evaluate_guard(true), Err(status_error));
        assert_eq!(failed_guard_daemon.calls.borrow().as_slice(), ["status"]);

        let candidate_tools = activation_tools(&["tower_fmt_format"]);
        let promotion = activation_promotion(None);
        let expected = activation_expectation(candidate_tools.clone());
        let expected_daemon = activation_daemon(42, candidate_tools);
        let fresh_trace = Rc::new(RefCell::new(Vec::new()));
        let fresh_daemon =
            FakeActivationDaemon::new("workspace-project").with_trace(Rc::clone(&fresh_trace));
        fresh_daemon.shutdowns.borrow_mut().push_back(Ok(()));
        fresh_daemon.spawns.borrow_mut().push_back(Ok(()));
        fresh_daemon
            .waits
            .borrow_mut()
            .push_back(Ok(expected_daemon.clone()));
        let fresh_installation =
            FakeActivationInstallation::new().with_trace(Rc::clone(&fresh_trace));
        let fresh_clock = FakeActivationClock::new(1_000);
        let fresh_observed = RefCell::new(Vec::new());
        let fresh_observer = |event: WatchEvent| {
            fresh_trace
                .borrow_mut()
                .push(ActivationTrace::Observer(event.clone()));
            fresh_observed.borrow_mut().push(event);
            Ok(())
        };
        let fresh_adapter = DaemonActivationAdapter::new(
            &fresh_daemon,
            &fresh_installation,
            &fresh_clock,
            &fresh_observer,
        );
        let final_guard = clear_guard(fresh_clock.now().0);
        fresh_clock.advance(500);
        let mut budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            fresh_adapter.activate_and_verify(
                promotion.clone(),
                expected.clone(),
                final_guard,
                &mut budget,
                &NeverCancelled,
            ),
            Ok(ActivationEvidence::Activated {
                build_id: promotion.active,
                daemon: expected_daemon,
                attempts: 1,
            })
        );
        assert_eq!(fresh_daemon.shutdown_count(), 1);
        assert_eq!(fresh_daemon.launch_count(), 1);
        assert_eq!(budget.attempts(), 1);
        assert_eq!(
            fresh_trace.borrow().as_slice(),
            [
                ActivationTrace::Daemon("shutdown"),
                ActivationTrace::Observer(WatchEvent::ShutdownCompleted),
                ActivationTrace::Observer(WatchEvent::LaunchStarted {
                    build_id: promotion.active,
                    attempts: 1,
                }),
                ActivationTrace::Daemon("spawn"),
                ActivationTrace::Observer(WatchEvent::VerificationStarted {
                    build_id: promotion.active,
                }),
                ActivationTrace::Daemon("wait_ready"),
            ]
        );

        let stale_daemon = FakeActivationDaemon::new("workspace-project");
        let stale_installation = FakeActivationInstallation::new();
        let stale_clock = FakeActivationClock::new(2_000);
        let stale_observer = |_event| Ok(());
        let stale_adapter = DaemonActivationAdapter::new(
            &stale_daemon,
            &stale_installation,
            &stale_clock,
            &stale_observer,
        );
        let stale_guard = clear_guard(stale_clock.now().0);
        stale_clock.advance(501);
        let mut stale_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            stale_adapter.activate_and_verify(
                promotion,
                expected,
                stale_guard,
                &mut stale_budget,
                &NeverCancelled,
            ),
            Err(ActivationError::GuardExpired {
                age_ms: 501,
                max_age_ms: 500,
            })
        );
        assert_eq!(stale_daemon.shutdown_count(), 0);
        assert_eq!(stale_daemon.launch_count(), 0);
        assert_eq!(stale_budget.attempts(), 0);
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn verification_compares_the_staged_manifest_tool_set() {
        let candidate_tools = activation_tools(&["tower_fmt_format", "tower_fmt_status"]);
        let expected = activation_expectation(candidate_tools.clone());
        let promotion = activation_promotion(None);
        let expected_candidate_daemon = DaemonEvidence {
            project: "workspace-project".to_owned(),
            generation: 77,
            ready: true,
            other_clients: 0,
            active_dispatches: 0,
            tools: Some(candidate_tools.clone()),
        };
        let trace = Rc::new(RefCell::new(Vec::new()));
        let daemon = FakeActivationDaemon::new("workspace-project").with_trace(Rc::clone(&trace));
        daemon.shutdowns.borrow_mut().push_back(Ok(()));
        daemon.spawns.borrow_mut().push_back(Ok(()));
        daemon
            .waits
            .borrow_mut()
            .push_back(Ok(expected_candidate_daemon.clone()));
        let installation = FakeActivationInstallation::new().with_trace(Rc::clone(&trace));
        let clock = FakeActivationClock::new(500);
        let observed = RefCell::new(Vec::new());
        let observer = |event: WatchEvent| {
            trace
                .borrow_mut()
                .push(ActivationTrace::Observer(event.clone()));
            observed.borrow_mut().push(event);
            Ok(())
        };
        let adapter = DaemonActivationAdapter::new(&daemon, &installation, &clock, &observer);
        let mut budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            adapter.activate_and_verify(
                promotion.clone(),
                expected.clone(),
                clear_guard(clock.now().0),
                &mut budget,
                &NeverCancelled,
            ),
            Ok(ActivationEvidence::Activated {
                build_id: promotion.active,
                daemon: expected_candidate_daemon,
                attempts: 1,
            })
        );
        assert_eq!(
            daemon.wait_expectations.borrow().as_slice(),
            std::slice::from_ref(&expected)
        );
        assert_eq!(budget.attempts(), 1);

        let actual_tools = activation_tools(&["tower_fmt_format", "tower_unexpected"]);
        let mismatch = DaemonControlError::ToolMismatch {
            project: expected.project.clone(),
            operation: DaemonOperation::WaitReady,
            expected: candidate_tools,
            actual: actual_tools,
        };
        let mismatch_daemon = FakeActivationDaemon::new("workspace-project");
        mismatch_daemon.shutdowns.borrow_mut().push_back(Ok(()));
        mismatch_daemon.spawns.borrow_mut().push_back(Ok(()));
        mismatch_daemon
            .waits
            .borrow_mut()
            .push_back(Err(mismatch.clone()));
        let mismatch_installation = FakeActivationInstallation::new();
        let mismatch_clock = FakeActivationClock::new(600);
        let mismatch_observer = |_event| Ok(());
        let mismatch_adapter = DaemonActivationAdapter::new(
            &mismatch_daemon,
            &mismatch_installation,
            &mismatch_clock,
            &mismatch_observer,
        );
        let mut mismatch_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            mismatch_adapter.activate_and_verify(
                promotion,
                expected,
                clear_guard(mismatch_clock.now().0),
                &mut mismatch_budget,
                &NeverCancelled,
            ),
            Err(ActivationError::Verification(mismatch))
        );
        assert_eq!(mismatch_daemon.cleanup_calls.get(), 1);
        assert_eq!(mismatch_budget.attempts(), 1);
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn restart_failure_restores_and_verifies_the_previous_installation() {
        let candidate_tools = activation_tools(&["tower_fmt_format", "tower_fmt_status"]);
        let previous_tools = activation_tools(&["tower_fmt_format_previous"]);
        let expected = activation_expectation(candidate_tools.clone());
        let promotion = activation_promotion(Some(previous_tools.clone()));
        let rollback = promotion.rollback.clone().expect("rollback candidate");
        let candidate_failure = DaemonControlError::WaitFailed {
            project: expected.project.clone(),
            operation: DaemonOperation::WaitReady,
        };
        let restored_daemon = activation_daemon(89, previous_tools.clone());
        let trace = Rc::new(RefCell::new(Vec::new()));
        let daemon = FakeActivationDaemon::new("workspace-project").with_trace(Rc::clone(&trace));
        daemon.shutdowns.borrow_mut().push_back(Ok(()));
        daemon.spawns.borrow_mut().extend([Ok(()), Ok(())]);
        daemon
            .waits
            .borrow_mut()
            .extend([Err(candidate_failure), Ok(restored_daemon.clone())]);
        let installation = FakeActivationInstallation::new().with_trace(Rc::clone(&trace));
        installation
            .restores
            .borrow_mut()
            .push_back(Ok(RestoreEvidence {
                restored: rollback.build_id,
                retained: promotion.active,
            }));
        let clock = FakeActivationClock::new(1_000);
        let observed = RefCell::new(Vec::new());
        let observer = |event: WatchEvent| {
            trace
                .borrow_mut()
                .push(ActivationTrace::Observer(event.clone()));
            observed.borrow_mut().push(event);
            Ok(())
        };
        let adapter = DaemonActivationAdapter::new(&daemon, &installation, &clock, &observer);
        let mut budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            adapter.activate_and_verify(
                promotion.clone(),
                expected.clone(),
                clear_guard(clock.now().0),
                &mut budget,
                &NeverCancelled,
            ),
            Ok(ActivationEvidence::Recovered {
                failed: promotion.active,
                restored: rollback.build_id,
                daemon: restored_daemon,
                attempts: 2,
            })
        );
        assert_eq!(daemon.launch_count(), 2);
        assert_eq!(budget.attempts(), 2);
        let wait_expectations = daemon.wait_expectations.borrow();
        assert_eq!(wait_expectations.len(), 2);
        assert_eq!(wait_expectations[0], expected);
        assert_eq!(wait_expectations[1].project, wait_expectations[0].project);
        assert_eq!(wait_expectations[1].deadline, wait_expectations[0].deadline);
        assert_eq!(
            wait_expectations[1].extension,
            wait_expectations[0].extension
        );
        assert_eq!(wait_expectations[0].tools, candidate_tools);
        assert_eq!(wait_expectations[1].tools, previous_tools);
        assert_eq!(daemon.cleanup_calls.get(), 1);
        assert_eq!(
            trace.borrow().as_slice(),
            [
                ActivationTrace::Daemon("shutdown"),
                ActivationTrace::Observer(WatchEvent::ShutdownCompleted),
                ActivationTrace::Observer(WatchEvent::LaunchStarted {
                    build_id: promotion.active,
                    attempts: 1,
                }),
                ActivationTrace::Daemon("spawn"),
                ActivationTrace::Observer(WatchEvent::VerificationStarted {
                    build_id: promotion.active,
                }),
                ActivationTrace::Daemon("wait_ready"),
                ActivationTrace::Observer(WatchEvent::RestoreStarted {
                    rollback: rollback.build_id,
                }),
                ActivationTrace::InstallationRestore,
                ActivationTrace::Observer(WatchEvent::LaunchStarted {
                    build_id: rollback.build_id,
                    attempts: 2,
                }),
                ActivationTrace::Daemon("spawn"),
                ActivationTrace::Observer(WatchEvent::VerificationStarted {
                    build_id: rollback.build_id,
                }),
                ActivationTrace::Daemon("wait_ready"),
            ]
        );
        drop(wait_expectations);

        let empty_promotion = activation_promotion(Some(BTreeSet::new()));
        let empty_rollback = empty_promotion.rollback.clone().unwrap();
        let empty_expected = activation_expectation(activation_tools(&["candidate_only"]));
        let empty_daemon = FakeActivationDaemon::new("workspace-project");
        empty_daemon.shutdowns.borrow_mut().push_back(Ok(()));
        empty_daemon.spawns.borrow_mut().extend([Ok(()), Ok(())]);
        empty_daemon.waits.borrow_mut().extend([
            Err(DaemonControlError::WaitFailed {
                project: empty_expected.project.clone(),
                operation: DaemonOperation::WaitReady,
            }),
            Ok(activation_daemon(90, BTreeSet::new())),
        ]);
        let empty_installation = FakeActivationInstallation::new();
        empty_installation
            .restores
            .borrow_mut()
            .push_back(Ok(RestoreEvidence {
                restored: empty_rollback.build_id,
                retained: empty_promotion.active,
            }));
        let empty_clock = FakeActivationClock::new(2_000);
        let empty_observer = |_event| Ok(());
        let empty_adapter = DaemonActivationAdapter::new(
            &empty_daemon,
            &empty_installation,
            &empty_clock,
            &empty_observer,
        );
        let mut empty_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert!(matches!(
            empty_adapter.activate_and_verify(
                empty_promotion,
                empty_expected,
                clear_guard(empty_clock.now().0),
                &mut empty_budget,
                &NeverCancelled,
            ),
            Ok(ActivationEvidence::Recovered { attempts: 2, .. })
        ));
        assert!(empty_daemon.wait_expectations.borrow()[1].tools.is_empty());

        let wrong_promotion = activation_promotion(Some(activation_tools(&["previous"])));
        let wrong_rollback = wrong_promotion.rollback.clone().unwrap();
        let wrong_expected = activation_expectation(activation_tools(&["candidate"]));
        let wrong_daemon = FakeActivationDaemon::new("workspace-project");
        wrong_daemon.shutdowns.borrow_mut().push_back(Ok(()));
        wrong_daemon.spawns.borrow_mut().push_back(Ok(()));
        wrong_daemon
            .waits
            .borrow_mut()
            .push_back(Err(DaemonControlError::WaitFailed {
                project: wrong_expected.project.clone(),
                operation: DaemonOperation::WaitReady,
            }));
        let wrong_installation = FakeActivationInstallation::new();
        wrong_installation
            .restores
            .borrow_mut()
            .push_back(Ok(RestoreEvidence {
                restored: build_id(InputRevision(5), 0x51),
                retained: wrong_promotion.active,
            }));
        let wrong_clock = FakeActivationClock::new(3_000);
        let wrong_observer = |_event| Ok(());
        let wrong_adapter = DaemonActivationAdapter::new(
            &wrong_daemon,
            &wrong_installation,
            &wrong_clock,
            &wrong_observer,
        );
        let mut wrong_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            wrong_adapter.activate_and_verify(
                wrong_promotion.clone(),
                wrong_expected,
                clear_guard(wrong_clock.now().0),
                &mut wrong_budget,
                &NeverCancelled,
            ),
            Err(ActivationError::Recovery {
                candidate: wrong_promotion.active,
                rollback: wrong_rollback.build_id,
                attempts: 1,
                location: wrong_rollback.location.clone(),
            })
        );
        assert_eq!(wrong_daemon.launch_count(), 1);
        assert_eq!(wrong_budget.attempts(), 1);

        let mismatch_promotion = activation_promotion(Some(activation_tools(&["previous_only"])));
        let mismatch_rollback = mismatch_promotion.rollback.clone().unwrap();
        let mismatch_expected = activation_expectation(activation_tools(&["candidate_only"]));
        let mismatch_daemon = FakeActivationDaemon::new("workspace-project");
        mismatch_daemon.shutdowns.borrow_mut().push_back(Ok(()));
        mismatch_daemon.spawns.borrow_mut().extend([Ok(()), Ok(())]);
        mismatch_daemon.waits.borrow_mut().extend([
            Err(DaemonControlError::WaitFailed {
                project: mismatch_expected.project.clone(),
                operation: DaemonOperation::WaitReady,
            }),
            Err(DaemonControlError::ToolMismatch {
                project: mismatch_expected.project.clone(),
                operation: DaemonOperation::WaitReady,
                expected: mismatch_rollback.tools.clone(),
                actual: activation_tools(&["candidate_only"]),
            }),
        ]);
        let mismatch_installation = FakeActivationInstallation::new();
        mismatch_installation
            .restores
            .borrow_mut()
            .push_back(Ok(RestoreEvidence {
                restored: mismatch_rollback.build_id,
                retained: mismatch_promotion.active,
            }));
        let mismatch_clock = FakeActivationClock::new(4_000);
        let mismatch_observer = |_event| Ok(());
        let mismatch_adapter = DaemonActivationAdapter::new(
            &mismatch_daemon,
            &mismatch_installation,
            &mismatch_clock,
            &mismatch_observer,
        );
        let mut mismatch_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            mismatch_adapter.activate_and_verify(
                mismatch_promotion.clone(),
                mismatch_expected,
                clear_guard(mismatch_clock.now().0),
                &mut mismatch_budget,
                &NeverCancelled,
            ),
            Err(ActivationError::Recovery {
                candidate: mismatch_promotion.active,
                rollback: mismatch_rollback.build_id,
                attempts: 2,
                location: mismatch_rollback.location.clone(),
            })
        );
        assert_eq!(
            mismatch_daemon.wait_expectations.borrow()[1].tools,
            mismatch_rollback.tools
        );
        assert_eq!(mismatch_daemon.launch_count(), 2);
        assert_eq!(mismatch_budget.attempts(), 2);

        let shutdown_promotion = activation_promotion(None);
        let shutdown_expected = activation_expectation(activation_tools(&["candidate"]));
        let shutdown_error = DaemonControlError::ShutdownFailed {
            project: shutdown_expected.project.clone(),
            operation: DaemonOperation::Shutdown,
        };
        let shutdown_daemon = FakeActivationDaemon::new("workspace-project");
        shutdown_daemon
            .shutdowns
            .borrow_mut()
            .push_back(Err(shutdown_error.clone()));
        let shutdown_installation = FakeActivationInstallation::new();
        let shutdown_clock = FakeActivationClock::new(5_000);
        let shutdown_observer = |_event| Ok(());
        let shutdown_adapter = DaemonActivationAdapter::new(
            &shutdown_daemon,
            &shutdown_installation,
            &shutdown_clock,
            &shutdown_observer,
        );
        let mut shutdown_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            shutdown_adapter.activate_and_verify(
                shutdown_promotion,
                shutdown_expected,
                clear_guard(shutdown_clock.now().0),
                &mut shutdown_budget,
                &NeverCancelled,
            ),
            Err(ActivationError::Shutdown(shutdown_error))
        );
        assert_eq!(shutdown_daemon.shutdown_count(), 1);
        assert_eq!(shutdown_daemon.launch_count(), 0);
        assert_eq!(shutdown_daemon.wait_count(), 0);
        assert_eq!(shutdown_budget.attempts(), 0);

        let spawn_promotion = activation_promotion(None);
        let spawn_expected = activation_expectation(activation_tools(&["candidate"]));
        let spawn_error = DaemonControlError::SpawnFailed {
            project: spawn_expected.project.clone(),
            operation: DaemonOperation::Spawn,
        };
        let spawn_daemon = FakeActivationDaemon::new("workspace-project");
        spawn_daemon.shutdowns.borrow_mut().push_back(Ok(()));
        spawn_daemon
            .spawns
            .borrow_mut()
            .push_back(Err(spawn_error.clone()));
        let spawn_installation = FakeActivationInstallation::new();
        let spawn_clock = FakeActivationClock::new(6_000);
        let spawn_observer = |_event| Ok(());
        let spawn_adapter = DaemonActivationAdapter::new(
            &spawn_daemon,
            &spawn_installation,
            &spawn_clock,
            &spawn_observer,
        );
        let mut spawn_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            spawn_adapter.activate_and_verify(
                spawn_promotion,
                spawn_expected,
                clear_guard(spawn_clock.now().0),
                &mut spawn_budget,
                &NeverCancelled,
            ),
            Err(ActivationError::Restart(spawn_error))
        );
        assert_eq!(spawn_daemon.launch_count(), 1);
        assert_eq!(spawn_daemon.wait_count(), 0);
        assert_eq!(spawn_budget.attempts(), 1);

        let cancelled_shutdown_promotion = activation_promotion(None);
        let cancelled_shutdown_expected = activation_expectation(activation_tools(&["candidate"]));
        let cancelled_shutdown_daemon = FakeActivationDaemon::new("workspace-project");
        let cancelled_shutdown_installation = FakeActivationInstallation::new();
        let cancelled_shutdown_clock = FakeActivationClock::new(6_100);
        let cancelled_shutdown_observer = |_event| Ok(());
        let cancelled_shutdown_adapter = DaemonActivationAdapter::new(
            &cancelled_shutdown_daemon,
            &cancelled_shutdown_installation,
            &cancelled_shutdown_clock,
            &cancelled_shutdown_observer,
        );
        let cancelled_shutdown = ToggleCancellation::default();
        cancelled_shutdown.cancel();
        let mut cancelled_shutdown_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            cancelled_shutdown_adapter.activate_and_verify(
                cancelled_shutdown_promotion,
                cancelled_shutdown_expected.clone(),
                clear_guard(cancelled_shutdown_clock.now().0),
                &mut cancelled_shutdown_budget,
                &cancelled_shutdown,
            ),
            Err(ActivationError::Shutdown(DaemonControlError::Cancelled {
                project: cancelled_shutdown_expected.project,
                operation: DaemonOperation::Shutdown,
            }))
        );
        assert!(cancelled_shutdown_daemon.calls.borrow().is_empty());
        assert_eq!(cancelled_shutdown_budget.attempts(), 0);

        let cancelled_spawn_promotion = activation_promotion(None);
        let cancelled_spawn_expected = activation_expectation(activation_tools(&["candidate"]));
        let cancelled_spawn_daemon = FakeActivationDaemon::new("workspace-project");
        cancelled_spawn_daemon
            .shutdowns
            .borrow_mut()
            .push_back(Ok(()));
        let cancelled_spawn_installation = FakeActivationInstallation::new();
        let cancelled_spawn_clock = FakeActivationClock::new(6_200);
        let cancelled_spawn = Arc::new(ToggleCancellation::default());
        let cancelled_spawn_on_shutdown = Arc::clone(&cancelled_spawn);
        let cancelled_spawn_observer = move |event| {
            if event == WatchEvent::ShutdownCompleted {
                cancelled_spawn_on_shutdown.cancel();
            }
            Ok(())
        };
        let cancelled_spawn_adapter = DaemonActivationAdapter::new(
            &cancelled_spawn_daemon,
            &cancelled_spawn_installation,
            &cancelled_spawn_clock,
            &cancelled_spawn_observer,
        );
        let mut cancelled_spawn_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            cancelled_spawn_adapter.activate_and_verify(
                cancelled_spawn_promotion,
                cancelled_spawn_expected.clone(),
                clear_guard(cancelled_spawn_clock.now().0),
                &mut cancelled_spawn_budget,
                cancelled_spawn.as_ref(),
            ),
            Err(ActivationError::Restart(DaemonControlError::Cancelled {
                project: cancelled_spawn_expected.project,
                operation: DaemonOperation::Spawn,
            }))
        );
        assert_eq!(
            cancelled_spawn_daemon.calls.borrow().as_slice(),
            ["shutdown"]
        );
        assert_eq!(cancelled_spawn_budget.attempts(), 0);

        let cancelled_recovery_promotion =
            activation_promotion(Some(activation_tools(&["previous"])));
        let cancelled_recovery_rollback = cancelled_recovery_promotion.rollback.clone().unwrap();
        let cancelled_recovery_expected = activation_expectation(activation_tools(&["candidate"]));
        let cancelled_recovery_daemon = FakeActivationDaemon::new("workspace-project");
        cancelled_recovery_daemon
            .shutdowns
            .borrow_mut()
            .push_back(Ok(()));
        cancelled_recovery_daemon
            .spawns
            .borrow_mut()
            .push_back(Ok(()));
        cancelled_recovery_daemon.waits.borrow_mut().push_back(Err(
            DaemonControlError::WaitFailed {
                project: cancelled_recovery_expected.project.clone(),
                operation: DaemonOperation::WaitReady,
            },
        ));
        let cancelled_recovery_installation = FakeActivationInstallation::new();
        cancelled_recovery_installation
            .restores
            .borrow_mut()
            .push_back(Ok(RestoreEvidence {
                restored: cancelled_recovery_rollback.build_id,
                retained: cancelled_recovery_promotion.active,
            }));
        let cancelled_recovery_clock = FakeActivationClock::new(6_300);
        let cancelled_recovery = Arc::new(ToggleCancellation::default());
        let cancelled_recovery_on_restore = Arc::clone(&cancelled_recovery);
        let cancelled_recovery_observer = move |event| {
            if event
                == (WatchEvent::RestoreStarted {
                    rollback: cancelled_recovery_rollback.build_id,
                })
            {
                cancelled_recovery_on_restore.cancel();
            }
            Ok(())
        };
        let cancelled_recovery_adapter = DaemonActivationAdapter::new(
            &cancelled_recovery_daemon,
            &cancelled_recovery_installation,
            &cancelled_recovery_clock,
            &cancelled_recovery_observer,
        );
        let mut cancelled_recovery_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
        assert_eq!(
            cancelled_recovery_adapter.activate_and_verify(
                cancelled_recovery_promotion,
                cancelled_recovery_expected.clone(),
                clear_guard(cancelled_recovery_clock.now().0),
                &mut cancelled_recovery_budget,
                cancelled_recovery.as_ref(),
            ),
            Err(ActivationError::Restart(DaemonControlError::Cancelled {
                project: cancelled_recovery_expected.project,
                operation: DaemonOperation::Spawn,
            }))
        );
        assert_eq!(
            cancelled_recovery_daemon.calls.borrow().as_slice(),
            ["shutdown", "spawn", "wait_ready"]
        );
        assert_eq!(cancelled_recovery_daemon.cleanup_calls.get(), 1);
        assert_eq!(cancelled_recovery_budget.attempts(), 1);

        for fail_verification in [false, true] {
            let failure_promotion = activation_promotion(Some(activation_tools(&["previous"])));
            let failure_rollback = failure_promotion.rollback.clone().unwrap();
            let failure_expected = activation_expectation(activation_tools(&["candidate"]));
            let failure_daemon = FakeActivationDaemon::new("workspace-project");
            failure_daemon.shutdowns.borrow_mut().push_back(Ok(()));
            failure_daemon.spawns.borrow_mut().push_back(Ok(()));
            if fail_verification {
                failure_daemon.spawns.borrow_mut().push_back(Ok(()));
            }
            failure_daemon
                .waits
                .borrow_mut()
                .push_back(Err(DaemonControlError::WaitFailed {
                    project: failure_expected.project.clone(),
                    operation: DaemonOperation::WaitReady,
                }));
            if fail_verification {
                failure_daemon
                    .waits
                    .borrow_mut()
                    .push_back(Err(DaemonControlError::WaitFailed {
                        project: failure_expected.project.clone(),
                        operation: DaemonOperation::WaitReady,
                    }));
            }
            let failure_installation = FakeActivationInstallation::new();
            if fail_verification {
                failure_installation
                    .restores
                    .borrow_mut()
                    .push_back(Ok(RestoreEvidence {
                        restored: failure_rollback.build_id,
                        retained: failure_promotion.active,
                    }));
            } else {
                failure_installation.restores.borrow_mut().push_back(Err(
                    InstallationError::RestoreFailed {
                        build_id: failure_rollback.build_id,
                        path: failure_rollback.location.clone(),
                    },
                ));
            }
            let failure_clock = FakeActivationClock::new(7_000);
            let failure_observer = |_event| Ok(());
            let failure_adapter = DaemonActivationAdapter::new(
                &failure_daemon,
                &failure_installation,
                &failure_clock,
                &failure_observer,
            );
            let mut failure_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
            let expected_attempts = if fail_verification { 2 } else { 1 };
            assert_eq!(
                failure_adapter.activate_and_verify(
                    failure_promotion.clone(),
                    failure_expected,
                    clear_guard(failure_clock.now().0),
                    &mut failure_budget,
                    &NeverCancelled,
                ),
                Err(ActivationError::Recovery {
                    candidate: failure_promotion.active,
                    rollback: failure_rollback.build_id,
                    attempts: expected_attempts,
                    location: failure_rollback.location.clone(),
                })
            );
            assert_eq!(failure_budget.attempts(), expected_attempts);
            assert_eq!(failure_daemon.launch_count(), expected_attempts as usize);
            assert_eq!(
                failure_daemon.wait_count(),
                if fail_verification { 2 } else { 1 }
            );
        }

        for reject_at in 0..6 {
            let rejected_promotion = activation_promotion(Some(activation_tools(&["previous"])));
            let rejected_rollback = rejected_promotion.rollback.clone().unwrap();
            let rejected_expected = activation_expectation(activation_tools(&["candidate"]));
            let rejected_daemon = FakeActivationDaemon::new("workspace-project");
            rejected_daemon.shutdowns.borrow_mut().push_back(Ok(()));
            rejected_daemon.spawns.borrow_mut().extend([Ok(()), Ok(())]);
            rejected_daemon
                .waits
                .borrow_mut()
                .push_back(Err(DaemonControlError::WaitFailed {
                    project: rejected_expected.project.clone(),
                    operation: DaemonOperation::WaitReady,
                }));
            let rejected_installation = FakeActivationInstallation::new();
            rejected_installation
                .restores
                .borrow_mut()
                .push_back(Ok(RestoreEvidence {
                    restored: rejected_rollback.build_id,
                    retained: rejected_promotion.active,
                }));
            let rejected_clock = FakeActivationClock::new(8_000);
            let notification_count = Cell::new(0usize);
            let rejected_events = RefCell::new(Vec::new());
            let rejected_observer = |event| {
                let current = notification_count.get();
                notification_count.set(current + 1);
                rejected_events.borrow_mut().push(event);
                if current == reject_at {
                    Err(WatchTransitionError::Cancelled)
                } else {
                    Ok(())
                }
            };
            let rejected_adapter = DaemonActivationAdapter::new(
                &rejected_daemon,
                &rejected_installation,
                &rejected_clock,
                &rejected_observer,
            );
            let mut rejected_budget = RestartBudget::new(NonZeroU32::new(3).unwrap());
            assert_eq!(
                rejected_adapter.activate_and_verify(
                    rejected_promotion.clone(),
                    rejected_expected,
                    clear_guard(rejected_clock.now().0),
                    &mut rejected_budget,
                    &NeverCancelled,
                ),
                Err(ActivationError::Observer(WatchTransitionError::Cancelled))
            );
            assert_eq!(notification_count.get(), reject_at + 1);
            let expected_notifications = [
                WatchEvent::ShutdownCompleted,
                WatchEvent::LaunchStarted {
                    build_id: rejected_promotion.active,
                    attempts: 1,
                },
                WatchEvent::VerificationStarted {
                    build_id: rejected_promotion.active,
                },
                WatchEvent::RestoreStarted {
                    rollback: rejected_rollback.build_id,
                },
                WatchEvent::LaunchStarted {
                    build_id: rejected_rollback.build_id,
                    attempts: 2,
                },
                WatchEvent::VerificationStarted {
                    build_id: rejected_rollback.build_id,
                },
            ];
            assert_eq!(
                rejected_events.borrow().as_slice(),
                &expected_notifications[..=reject_at]
            );
            assert_eq!(rejected_budget.attempts(), [0, 1, 1, 1, 2, 2][reject_at]);
            assert_eq!(
                rejected_daemon.launch_count(),
                [0, 0, 1, 1, 1, 2][reject_at]
            );
            assert_eq!(rejected_daemon.wait_count(), [0, 0, 0, 1, 1, 1][reject_at]);
            assert_eq!(
                rejected_daemon.cleanup_calls.get(),
                [0, 0, 1, 1, 1, 2][reject_at]
            );
            let restore_calls = rejected_installation.restore_calls.borrow();
            if reject_at < 4 {
                assert!(restore_calls.is_empty());
            } else {
                assert_eq!(
                    restore_calls.as_slice(),
                    std::slice::from_ref(&rejected_rollback)
                );
            }
        }
    }

    #[test]
    #[allow(clippy::result_large_err)]
    fn one_hundred_consecutive_restart_faults_each_stop_at_the_configured_attempt_limit() {
        let limit = NonZeroU32::new(1).unwrap();
        let mut rows = Vec::with_capacity(100);

        for run in 0..100 {
            let promotion = activation_promotion(Some(activation_tools(&["previous"])));
            let rollback = promotion.rollback.clone().unwrap();
            let expected = activation_expectation(activation_tools(&["candidate"]));
            let daemon = FakeActivationDaemon::new("workspace-project");
            daemon.shutdowns.borrow_mut().push_back(Ok(()));
            daemon.spawns.borrow_mut().push_back(Ok(()));
            daemon
                .waits
                .borrow_mut()
                .push_back(Err(DaemonControlError::WaitFailed {
                    project: expected.project.clone(),
                    operation: DaemonOperation::WaitReady,
                }));
            let installation = FakeActivationInstallation::new();
            installation
                .restores
                .borrow_mut()
                .push_back(Ok(RestoreEvidence {
                    restored: rollback.build_id,
                    retained: promotion.active,
                }));
            let clock = FakeActivationClock::new(10_000 + run);
            let observed = RefCell::new(Vec::new());
            let observer = |event| {
                observed.borrow_mut().push(event);
                Ok(())
            };
            let adapter = DaemonActivationAdapter::new(&daemon, &installation, &clock, &observer);
            let mut budget = RestartBudget::new(limit);
            let result = adapter.activate_and_verify(
                promotion.clone(),
                expected,
                clear_guard(clock.now().0),
                &mut budget,
                &NeverCancelled,
            );
            assert_eq!(
                result,
                Err(ActivationError::RetryLimitReached { attempts: 1, limit })
            );
            assert!(observed.borrow().contains(&WatchEvent::LaunchStarted {
                build_id: promotion.active,
                attempts: 1,
            }));
            assert!(observed.borrow().contains(&WatchEvent::RestoreStarted {
                rollback: rollback.build_id,
            }));
            let (mut reducer, candidate) = reducer_at_initial_guard(run as u8);
            let mut reducer_promotion = promotion.clone();
            reducer_promotion.staged = candidate;
            reducer_promotion.active = candidate;
            let initial_guard = clear_guard(clock.now().0);
            let initial_guard_effects = reducer
                .apply(WatchEvent::GuardChecked {
                    snapshot: initial_guard,
                    now: clock.now(),
                })
                .expect("initial guard enters final check");
            assert!(matches!(
                initial_guard_effects.as_slice(),
                [WatchEffect::Emit { .. }, WatchEffect::CheckFinalGuard]
            ));
            let final_guard_effects = reducer
                .apply(WatchEvent::GuardChecked {
                    snapshot: initial_guard,
                    now: clock.now(),
                })
                .expect("final guard promotes");
            assert!(matches!(
                final_guard_effects.as_slice(),
                [WatchEffect::Emit { .. }, WatchEffect::Promote { build_id }]
                    if *build_id == candidate
            ));
            reducer
                .apply(WatchEvent::Promoted {
                    active: candidate,
                    rollback: Some(rollback.build_id),
                })
                .expect("promotion enters activation");
            reducer
                .apply(WatchEvent::ShutdownCompleted)
                .expect("shutdown enters restart");
            reducer
                .apply(WatchEvent::LaunchStarted {
                    build_id: candidate,
                    attempts: 1,
                })
                .expect("candidate launch enters verification");
            reducer
                .apply(WatchEvent::VerificationStarted {
                    build_id: candidate,
                })
                .expect("candidate verification starts");
            reducer
                .apply(WatchEvent::RestoreStarted {
                    rollback: rollback.build_id,
                })
                .expect("candidate failure enters recovery");
            let terminal_effects = reducer
                .apply(WatchEvent::ActivationFailed {
                    reason: WatchReason::RetryLimitReached,
                    attempts: 1,
                    location: Some(reducer_promotion.rollback.unwrap().location),
                })
                .expect("retry exhaustion is terminal");
            assert_eq!(
                terminal_effects
                    .iter()
                    .filter(|effect| matches!(effect, WatchEffect::Emit { .. }))
                    .count(),
                1
            );
            assert_eq!(terminal_effects.last(), Some(&WatchEffect::Stop));
            rows.push((
                limit.get(),
                budget.attempts(),
                terminal_effects
                    .iter()
                    .filter(|effect| matches!(effect, WatchEffect::Emit { .. }))
                    .count(),
                daemon.launch_count(),
            ));
        }

        assert_eq!(rows.len(), 100);
        assert!(rows.iter().all(|row| *row == (1, 1, 1, 1)));
    }

    #[test]
    fn subscription_precedes_scan_and_barrier_drain_precedes_initial_revision() {
        let fixture = Fixture::new();
        let stages = Arc::new(Mutex::new(Vec::new()));
        let source = fixture.args.source_root.join("src/during_scan.rs");
        let observed = Arc::clone(&stages);
        let adapter = WatchInputAdapter::new(&fixture.args).with_startup_hook(move |stage| {
            observed.lock().expect("stage log").push(stage);
            if stage == StartupStage::BeforeScan {
                fs::write(&source, "pub const DURING_SCAN: bool = true;\n")
                    .expect("scan-boundary edit");
            }
        });
        let initial = adapter
            .subscribe_scan_and_drain(&fixture.args)
            .expect("initial state");
        assert_eq!(
            *stages.lock().expect("stage log"),
            vec![
                StartupStage::Subscribed,
                StartupStage::BeforeScan,
                StartupStage::Scanned,
                StartupStage::BeforeDrain,
                StartupStage::Drained,
            ]
        );
        assert_eq!(initial.snapshot.revision.0, 0);
        assert!(initial.drained_changes.iter().any(|change| {
            change.path.as_str() == "extensions/example/src/during_scan.rs"
                && change.revision > initial.snapshot.revision
        }));
        drop(initial.subscription);
        assert!(
            adapter
                .active
                .lock()
                .expect("active slot")
                .upgrade()
                .is_none()
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let read_only_fixture = Fixture::new();
            let read_only_root = read_only_fixture.args.watch_inputs[0].clone();
            let original_permissions = fs::metadata(&read_only_root)
                .expect("declared input metadata")
                .permissions();
            fs::set_permissions(&read_only_root, fs::Permissions::from_mode(0o555))
                .expect("make declared input read only");
            let read_only_adapter = WatchInputAdapter::new(&read_only_fixture.args);
            let read_only_result =
                read_only_adapter.subscribe_scan_and_drain(&read_only_fixture.args);
            fs::set_permissions(&read_only_root, original_permissions)
                .expect("restore declared input permissions");
            assert!(
                read_only_result.is_ok(),
                "read-only watched inputs must support barrier drain: {read_only_result:?}"
            );
        }
    }

    #[test]
    fn changes_during_scan_validation_and_guards_queue_one_latest_pass() {
        let fixture = Fixture::new();
        let scan_root = fixture.args.watch_inputs[0].clone();
        let adapter = WatchInputAdapter::new(&fixture.args).with_startup_hook(move |stage| {
            if stage == StartupStage::BeforeScan {
                mutate_create_modify_rename_delete(&scan_root, "scan");
            }
        });
        let initial = adapter
            .subscribe_scan_and_drain(&fixture.args)
            .expect("initial state");
        assert_eq!(initial.snapshot.revision, InputRevision(0));
        assert!(!initial.drained_changes.is_empty());
        let mut subscription = initial.subscription;
        let scan_changes = initial.drained_changes;
        let scan_latest = scan_changes.last().expect("latest scan change").revision;

        let mut reducer = started_reducer(&fixture.args.extension);
        for change in &scan_changes {
            assert!(
                reducer
                    .apply(WatchEvent::Changed {
                        at: MonotonicMillis(change.revision.0),
                    })
                    .expect("startup change")
                    .is_empty()
            );
        }
        reducer
            .apply(WatchEvent::InputsReady {
                at: MonotonicMillis(100),
            })
            .expect("inputs ready");
        let pass = reducer
            .apply(WatchEvent::GroupElapsed {
                at: MonotonicMillis(101),
            })
            .expect("latest pass");
        assert_eq!(
            pass.iter()
                .filter(|effect| matches!(effect, WatchEffect::Build { .. }))
                .count(),
            1
        );
        assert!(pass.contains(&WatchEffect::Build {
            revision: scan_latest
        }));

        let first = build_id(scan_latest, 1);
        reducer
            .apply(WatchEvent::Built { build_id: first })
            .expect("enter validation");
        let validation_changes = drain_boundary(
            &adapter,
            &mut subscription,
            &fixture.args.watch_inputs[0],
            "validation",
        );
        queue_changes(&mut reducer, &validation_changes);
        let validation_latest = release_one_latest_pass(&mut reducer, &validation_changes);

        let second = build_id(validation_latest, 2);
        reducer
            .apply(WatchEvent::Built { build_id: second })
            .expect("second build");
        reducer
            .apply(WatchEvent::Validated { build_id: second })
            .expect("enter initial guard");
        let guard_changes = drain_boundary(
            &adapter,
            &mut subscription,
            &fixture.args.watch_inputs[0],
            "guard",
        );
        queue_changes(&mut reducer, &guard_changes);
        let guard_latest = release_one_latest_pass(&mut reducer, &guard_changes);

        let third = build_id(guard_latest, 3);
        reducer
            .apply(WatchEvent::Built { build_id: third })
            .expect("third build");
        reducer
            .apply(WatchEvent::Validated { build_id: third })
            .expect("return to initial guard");
        reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: clear_guard(200),
                now: MonotonicMillis(200),
            })
            .expect("enter final guard");
        let final_guard_changes = drain_boundary(
            &adapter,
            &mut subscription,
            &fixture.args.watch_inputs[0],
            "final-guard",
        );
        queue_changes(&mut reducer, &final_guard_changes);
        release_one_latest_pass(&mut reducer, &final_guard_changes);
        assert_eq!(adapter.next_relevant_change(&mut subscription), Ok(None));

        let state = adapter
            .active
            .lock()
            .expect("active slot")
            .upgrade()
            .expect("state");
        state.force_scan_failure.store(true, Ordering::Release);
        assert_eq!(
            adapter.scan_inputs(&subscription),
            Err(ChangeSubscriptionError::ScanFailed {
                extension: fixture.args.extension.clone(),
                path: None,
            })
        );
        state.force_scan_failure.store(false, Ordering::Release);
        state
            .test_sender
            .try_send(QueueItem::Change(
                fixture.args.source_root.join("src/lib.rs"),
            ))
            .expect("queued production event");
        state.closed.store(true, Ordering::Release);
        assert!(matches!(
            adapter.next_relevant_change(&mut subscription),
            Ok(Some(change)) if change.path.as_str() == "extensions/example/src/lib.rs"
        ));
        assert_eq!(
            adapter.next_relevant_change(&mut subscription),
            Err(ChangeSubscriptionError::Closed {
                extension: fixture.args.extension.clone(),
                path: None,
            })
        );

        let overflow_fixture = Fixture::new();
        let overflow_adapter = WatchInputAdapter::new(&overflow_fixture.args);
        let prepared = overflow_adapter.prepared.as_ref().expect("overflow inputs");
        let mut overflow_subscription = overflow_adapter
            .subscribe(ChangeSubscriptionRequest {
                extension: overflow_fixture.args.extension.clone(),
                roots: prepared.roots.clone(),
            })
            .expect("overflow subscription");
        let overflow_state = overflow_adapter
            .active
            .lock()
            .expect("overflow active slot")
            .upgrade()
            .expect("overflow state");
        overflow_state.overflowed.store(true, Ordering::Release);
        let overflow_reducer = started_reducer(&overflow_fixture.args.extension);
        let pre_activation = overflow_reducer.state().clone();
        assert_eq!(
            overflow_adapter.next_relevant_change(&mut overflow_subscription),
            Err(ChangeSubscriptionError::DrainFailed {
                extension: overflow_fixture.args.extension.clone(),
                path: None,
            })
        );
        assert_eq!(overflow_reducer.state(), &pre_activation);
    }

    #[test]
    fn watch_filter_excludes_build_install_stage_temporary_and_tower_runtime_paths() {
        let mut fixture = Fixture::new();
        fixture.args.watch_inputs = vec![fixture.args.workspace_root.clone()];
        let adapter = WatchInputAdapter::new(&fixture.args);
        let initial = adapter
            .subscribe_scan_and_drain(&fixture.args)
            .expect("initial state");
        let mut subscription = initial.subscription;
        fs::write(&fixture.args.artifact, "binary").expect("build output");
        fs::write(
            fixture.args.source_root.join("src/generated.fmt.tmp"),
            "temporary",
        )
        .expect("formatter temporary");
        fs::write(
            fixture.args.source_root.join("src/generated.tmp_write"),
            "temporary",
        )
        .expect("atomic temporary");
        fs::create_dir_all(fixture.args.workspace_root.join(".tower/stage/example"))
            .expect("stage directory");
        fs::write(
            fixture
                .args
                .workspace_root
                .join(".tower/stage/example/binary"),
            "staged",
        )
        .expect("stage");
        fs::create_dir_all(
            fixture
                .args
                .workspace_root
                .join(".tower/extensions/example"),
        )
        .expect("install directory");
        fs::write(
            fixture
                .args
                .workspace_root
                .join(".tower/extensions/example/binary"),
            "installed",
        )
        .expect("install");
        let generated = adapter
            .drain_through_barrier(&mut subscription)
            .expect("generated drain");
        assert!(generated.is_empty(), "unexpected changes: {generated:?}");

        let mut wrong = fixture.args.clone();
        wrong.extension = ExtensionId::new("other");
        assert_eq!(
            adapter.subscribe_scan_and_drain(&wrong).unwrap_err(),
            ChangeSubscriptionError::SubscribeFailed {
                extension: fixture.args.extension.clone(),
                path: None,
            }
        );
        let state = adapter
            .active
            .lock()
            .expect("active slot")
            .upgrade()
            .expect("state");
        state
            .test_sender
            .try_send(QueueItem::Change(PathBuf::from(
                "/canonical/secret/raw-notify-error",
            )))
            .expect("test event");
        assert_eq!(adapter.next_relevant_change(&mut subscription), Ok(None));
        let safe = format!(
            "{:?}",
            ChangeSubscriptionError::DrainFailed {
                extension: fixture.args.extension.clone(),
                path: None,
            }
        );
        assert!(!safe.contains("canonical"));
        assert!(!safe.contains("notify"));
        assert!(!safe.contains(fixture.args.workspace_root.to_string_lossy().as_ref()));

        let mut root_artifact_fixture = Fixture::new();
        root_artifact_fixture.args.artifact = root_artifact_fixture
            .args
            .workspace_root
            .join("extension-bin");
        root_artifact_fixture.args.watch_inputs =
            vec![root_artifact_fixture.args.workspace_root.clone()];
        let root_artifact_adapter = WatchInputAdapter::new(&root_artifact_fixture.args);
        let root_initial = root_artifact_adapter
            .subscribe_scan_and_drain(&root_artifact_fixture.args)
            .expect("root artifact initial state");
        let mut root_subscription = root_initial.subscription;
        let source = root_artifact_fixture.args.source_root.join("src/lib.rs");
        fs::write(&source, "pub fn value() -> u8 { 2 }\n").expect("source edit");
        let source_changes = root_artifact_adapter
            .drain_through_barrier(&mut root_subscription)
            .expect("source edit drain");
        assert!(
            source_changes
                .iter()
                .any(|change| { change.path.as_str() == "extensions/example/src/lib.rs" })
        );
    }

    struct StageFixture {
        _temp: TempDir,
        workspace: PathBuf,
        extension: ExtensionId,
        manifest: RelativePath,
        artifact: RelativePath,
        launch_marker: PathBuf,
        active_marker: PathBuf,
        rollback_marker: PathBuf,
        daemon_marker: PathBuf,
    }

    impl StageFixture {
        fn new(name: &str) -> Self {
            let temp = tempfile::tempdir().expect("temporary stage workspace");
            let workspace = temp.path().join("workspace");
            fs::create_dir(&workspace).expect("workspace root");
            let manifest = RelativePath::new(format!("extensions/{name}/extension.toml"));
            let artifact = RelativePath::new(format!("target/debug/{name}_extension"));
            let launch_marker = workspace.join("sidecar-launched");
            let artifact_path = workspace.join(artifact.as_str());
            fs::create_dir_all(artifact_path.parent().expect("artifact parent"))
                .expect("artifact directory");
            executable(
                &artifact_path,
                &format!(
                    "#!/bin/sh\nprintf launched > '{}'\n",
                    launch_marker.display()
                ),
            );

            Self {
                active_marker: workspace.join(format!(".tower/extensions/{name}/active.bin")),
                rollback_marker: workspace.join(format!(
                    ".tower/extension-watch/{name}/rollback/extension.bin"
                )),
                daemon_marker: workspace.join(".tower/daemon.calls"),
                _temp: temp,
                workspace,
                extension: ExtensionId::new(name),
                manifest,
                artifact,
                launch_marker,
            }
        }

        fn artifact_path(&self) -> PathBuf {
            self.workspace.join(self.artifact.as_str())
        }

        fn manifest_path(&self) -> PathBuf {
            self.workspace.join(self.manifest.as_str())
        }

        fn write_manifest(
            &self,
            name: &str,
            command: &str,
            activation: &str,
            events: &[&str],
            tools: &[&str],
        ) {
            let mut manifest = format!(
                "name = \"{name}\"\nversion = \"0.1.0\"\ncommand = [\"{command}\"]\nactivation = \"{activation}\"\n"
            );
            if !events.is_empty() {
                manifest.push_str("\n[events]\nsubscribe = [");
                for (index, event) in events.iter().enumerate() {
                    if index > 0 {
                        manifest.push_str(", ");
                    }
                    manifest.push_str(&format!("\"{event}\""));
                }
                manifest.push_str("]\n");
            }
            for tool in tools {
                manifest.push_str(&format!(
                    "\n[[tools]]\nname = \"{tool}\"\ndescription = \"{tool} description\"\nschema_json = '{{}}'\n"
                ));
            }
            fs::create_dir_all(self.manifest_path().parent().expect("manifest parent"))
                .expect("manifest directory");
            fs::write(self.manifest_path(), manifest).expect("manifest fixture");
        }

        fn request(&self, revision: u64, digest: ContentHash) -> StageRequest {
            let build_id = BuildId {
                revision: InputRevision(revision),
                digest,
            };
            StageRequest {
                extension: self.extension.clone(),
                manifest: self.manifest.clone(),
                artifact: self.artifact.clone(),
                build: BuildOutcome {
                    build_id,
                    artifact: self.artifact.clone(),
                    exit: WatchExit::Exited { code: 0 },
                    stdout_bytes: 0,
                    stderr_bytes: 0,
                },
            }
        }

        fn request_with_actual_digest(&self, revision: u64) -> StageRequest {
            self.request(revision, file_digest(&self.artifact_path()))
        }

        fn install_state_markers(&self) -> Vec<(PathBuf, Vec<u8>)> {
            let markers = vec![
                (self.active_marker.clone(), b"active-before".to_vec()),
                (self.rollback_marker.clone(), b"rollback-before".to_vec()),
                (self.daemon_marker.clone(), b"no-daemon-calls".to_vec()),
            ];
            for (path, bytes) in &markers {
                fs::create_dir_all(path.parent().expect("state marker parent"))
                    .expect("state marker directory");
                fs::write(path, bytes).expect("state marker");
            }
            markers
        }

        fn assert_state_unchanged(&self, markers: &[(PathBuf, Vec<u8>)]) {
            for (path, expected) in markers {
                assert_eq!(fs::read(path).expect("state marker remains"), *expected);
            }
            assert!(!self.launch_marker.exists());
        }
    }

    fn file_digest(path: &Path) -> ContentHash {
        ContentHash::new(Sha256::digest(fs::read(path).expect("digest input")).into())
    }

    fn files_named(root: &Path, name: &str, found: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(root).expect("stage directory readable") {
            let path = entry.expect("stage entry").path();
            if path.is_dir() {
                files_named(&path, name, found);
            } else if path.file_name().and_then(|value| value.to_str()) == Some(name) {
                found.push(path);
            }
        }
    }

    fn stage_candidate(
        adapter: &StagedInstallationAdapter,
        fixture: &StageFixture,
        revision: u64,
        payload: &str,
        activation: &str,
        events: &[&str],
        tools: &[&str],
    ) -> StagedExtension {
        executable(&fixture.artifact_path(), payload);
        fixture.write_manifest(
            fixture.extension.as_str(),
            &format!("{}_extension", fixture.extension.as_str()),
            activation,
            events,
            tools,
        );
        adapter
            .stage(fixture.request_with_actual_digest(revision))
            .expect("candidate stages")
    }

    fn active_installation_path(fixture: &StageFixture) -> RelativePath {
        RelativePath::new(format!(".tower/extensions/{}", fixture.extension.as_str()))
    }

    fn rollback_installation_path(fixture: &StageFixture) -> RelativePath {
        RelativePath::new(format!(
            ".tower/extension-watch/{}/rollback",
            fixture.extension.as_str()
        ))
    }

    fn failed_installation_path(fixture: &StageFixture) -> RelativePath {
        RelativePath::new(format!(
            ".tower/extension-watch/{}/failed",
            fixture.extension.as_str()
        ))
    }

    fn assert_installation_slot(
        fixture: &StageFixture,
        slot: &RelativePath,
        expected: Option<&[u8]>,
    ) {
        let executable_name = format!("{}_extension", fixture.extension.as_str());
        let directory = fixture.workspace.join(slot.as_str());
        match expected {
            Some(bytes) => {
                assert!(directory.is_dir(), "{} is present", slot.as_str());
                assert_eq!(
                    fs::read(directory.join(executable_name)).expect("candidate bytes"),
                    bytes,
                    "{} retains its own candidate bytes",
                    slot.as_str()
                );
            }
            None => assert!(!directory.exists(), "{} is absent", slot.as_str()),
        }
    }

    fn assert_watch_candidates(fixture: &StageFixture, expected: &[&str]) {
        let root = fixture.workspace.join(format!(
            ".tower/extension-watch/{}",
            fixture.extension.as_str()
        ));
        let mut actual = if root.is_dir() {
            fs::read_dir(root)
                .expect("watch-root entries")
                .map(|entry| {
                    entry
                        .expect("watch-root entry")
                        .file_name()
                        .into_string()
                        .expect("UTF-8 candidate name")
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        actual.sort();
        let mut expected = expected
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(actual, expected, "no third recovery candidate survives");
    }

    #[derive(Clone, Copy)]
    enum RenameProgress {
        None,
        First,
        Second,
    }

    #[derive(Clone, Copy)]
    enum PromotionFailurePath {
        Executable,
        Stage,
        Rollback,
        Active,
    }

    #[derive(Clone, Copy)]
    enum RestoreFailurePath {
        Failed,
        Active,
    }

    fn expected_promotion_failure_path(
        fixture: &StageFixture,
        staged: &StagedExtension,
        path: PromotionFailurePath,
    ) -> RelativePath {
        match path {
            PromotionFailurePath::Executable => staged.executable.clone(),
            PromotionFailurePath::Stage => staged.stage.clone(),
            PromotionFailurePath::Rollback => rollback_installation_path(fixture),
            PromotionFailurePath::Active => active_installation_path(fixture),
        }
    }

    fn expected_restore_failure_path(
        fixture: &StageFixture,
        path: RestoreFailurePath,
    ) -> RelativePath {
        match path {
            RestoreFailurePath::Failed => failed_installation_path(fixture),
            RestoreFailurePath::Active => active_installation_path(fixture),
        }
    }

    fn write_installation_slot(fixture: &StageFixture, slot: &RelativePath, payload: &str) {
        let directory = fixture.workspace.join(slot.as_str());
        fs::create_dir_all(&directory).expect("create occupied candidate directory");
        executable(
            &directory.join(format!("{}_extension", fixture.extension.as_str())),
            payload,
        );
    }

    fn assert_stage_payload_at(
        fixture: &StageFixture,
        stage: &RelativePath,
        executable: &RelativePath,
        expected: &[u8],
    ) {
        let executable = Path::new(executable.as_str())
            .file_name()
            .expect("staged executable name");
        assert_eq!(
            fs::read(fixture.workspace.join(stage.as_str()).join(executable))
                .expect("staged candidate remains"),
            expected
        );
    }

    fn faulting_installation_adapter(
        workspace: PathBuf,
        target: InstallationOperation,
        fault: InstallationFault,
        failed_path: Arc<Mutex<Option<RelativePath>>>,
    ) -> StagedInstallationAdapter {
        StagedInstallationAdapter::new(workspace).with_installation_hook(move |operation, path| {
            if operation == target {
                let mut failed = failed_path.lock().expect("failed checkpoint path");
                if failed.is_none() {
                    *failed = Some(path.clone());
                    return Err(fault);
                }
            }
            Ok(())
        })
    }

    fn assert_validation_error(
        fixture: &StageFixture,
        revision: u64,
        expected: CandidateValidationError,
        digest: ContentHash,
    ) {
        let markers = fixture.install_state_markers();
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
        assert_eq!(
            adapter
                .stage(fixture.request(revision, digest))
                .expect_err("invalid candidate must not produce an owned stage"),
            InstallationError::Validation(expected)
        );
        fixture.assert_state_unchanged(&markers);
    }

    #[test]
    fn staged_candidate_must_match_identity_command_and_executable_contract() {
        struct Case {
            extension: &'static str,
            activation: &'static str,
            events: &'static [&'static str],
            tools: &'static [&'static str],
            expected_tools: &'static [&'static str],
        }

        let cases = [
            Case {
                extension: "ordinary",
                activation: "eager",
                events: &["event/fileChanged"],
                tools: &["probe", "_tower_catch_up_fence"],
                expected_tools: &["tower_ordinary_probe"],
            },
            Case {
                extension: "semantic_context",
                activation: "lazy",
                events: &[],
                tools: &["semantic_search"],
                expected_tools: &["tower_semantic_search"],
            },
            Case {
                extension: "agent_memory",
                activation: "lazy",
                events: &[],
                tools: &["memory_get"],
                expected_tools: &["tower_memory_get"],
            },
            Case {
                extension: "empty",
                activation: "lazy",
                events: &[],
                tools: &[],
                expected_tools: &[],
            },
        ];

        for (index, case) in cases.into_iter().enumerate() {
            let fixture = StageFixture::new(case.extension);
            let executable_name = format!("{}_extension", case.extension);
            fixture.write_manifest(
                case.extension,
                &executable_name,
                case.activation,
                case.events,
                case.tools,
            );
            let request = fixture.request_with_actual_digest(index as u64 + 1);
            let expected_build = request.build.build_id;
            let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());

            let staged = adapter
                .stage(request)
                .expect("valid candidate stages without starting its sidecar");
            assert_eq!(staged.build_id, expected_build);
            assert_eq!(staged.extension, fixture.extension);
            assert_eq!(staged.digest, expected_build.digest);
            assert_eq!(staged.manifest.name, case.extension);
            assert!(!Path::new(staged.stage.as_str()).is_absolute());
            assert!(
                !Path::new(staged.stage.as_str())
                    .components()
                    .any(|component| { matches!(component, std::path::Component::ParentDir) })
            );

            let expected_tools = case
                .expected_tools
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<BTreeSet<_>>();
            assert_eq!(staged.tools, expected_tools);

            let stage_root = fixture.workspace.join(staged.stage.as_str());
            let mut manifests = Vec::new();
            files_named(&stage_root, "extension.toml", &mut manifests);
            assert_eq!(manifests.len(), 1);
            let parsed: ExtensionManifest = toml::from_str(
                &fs::read_to_string(&manifests[0]).expect("staged manifest is UTF-8"),
            )
            .expect("staged manifest parses");
            validate_manifest_declaration(&parsed).expect("staged declaration validates");
            assert_eq!(parsed.name, fixture.extension.as_str());

            let projected = project_public_tools(
                Vec::new(),
                parsed
                    .tools
                    .iter()
                    .cloned()
                    .map(|declaration| ExtensionToolCandidate {
                        extension_id: fixture.extension.clone(),
                        declaration,
                        eligible: true,
                    })
                    .collect(),
            )
            .into_iter()
            .map(|tool| tool.name)
            .collect::<BTreeSet<_>>();
            assert_eq!(staged.tools, projected);

            let mut executables = Vec::new();
            files_named(&stage_root, &executable_name, &mut executables);
            assert_eq!(executables.len(), 1);
            let resolved_command = manifests[0]
                .parent()
                .expect("staged manifest parent")
                .join(&parsed.command[0]);
            assert_eq!(
                resolved_command.canonicalize().expect("resolved command"),
                executables[0].canonicalize().expect("copied executable")
            );
            let metadata = fs::metadata(&executables[0]).expect("copied executable metadata");
            assert!(metadata.is_file());
            assert_ne!(metadata.permissions().mode() & 0o111, 0);
            assert_eq!(file_digest(&executables[0]), expected_build.digest);
            assert!(!fixture.launch_marker.exists());

            adapter
                .discard_uncommitted(staged)
                .expect("successful case cleans its uncommitted stage");
        }

        let fixture = StageFixture::new("stage_substitution");
        fixture.write_manifest(
            "stage_substitution",
            "stage_substitution_extension",
            "lazy",
            &[],
            &[],
        );
        let request = fixture.request_with_actual_digest(5);
        let expected_build = request.build.build_id;
        let external = fixture
            .workspace
            .parent()
            .expect("temporary workspace parent")
            .join("external-stage");
        fs::create_dir(&external).expect("create external substitution target");
        let displaced = fixture
            .workspace
            .parent()
            .expect("temporary workspace parent")
            .join("displaced-owned-stage");
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone())
            .with_stage_created_hook({
                let external = external.clone();
                move |stage| {
                    fs::rename(stage, &displaced).expect("rename newly created owned stage");
                    symlink(&external, stage).expect("substitute external stage symlink");
                }
            });
        assert_eq!(
            adapter
                .stage(request)
                .expect_err("stage pathname substitution must fail closed"),
            InstallationError::StageFailed {
                build_id: expected_build,
                path: fixture.artifact.clone(),
            }
        );
        assert_eq!(
            fs::read_dir(&external)
                .expect("external substitution target remains readable")
                .count(),
            0,
            "staging must not write through a substituted pathname"
        );
    }

    #[test]
    fn failed_candidate_leaves_installation_and_daemon_unchanged() {
        let fixture = StageFixture::new("stage_failure");
        fixture.write_manifest("stage_failure", "stage_failure_extension", "lazy", &[], &[]);
        let markers = fixture.install_state_markers();
        let digest = file_digest(&fixture.artifact_path());
        let mut permissions = fs::metadata(fixture.artifact_path())
            .expect("artifact metadata")
            .permissions();
        permissions.set_mode(0o111);
        fs::set_permissions(fixture.artifact_path(), permissions).expect("unreadable artifact");
        let request = fixture.request(10, digest);
        let expected_build = request.build.build_id;
        assert_eq!(
            StagedInstallationAdapter::new(fixture.workspace.clone())
                .stage(request)
                .expect_err("contained stage creation must fail"),
            InstallationError::StageFailed {
                build_id: expected_build,
                path: fixture.artifact.clone(),
            }
        );
        fixture.assert_state_unchanged(&markers);

        let fixture = StageFixture::new("manifest_read");
        fs::create_dir_all(fixture.manifest_path().parent().expect("manifest parent"))
            .expect("manifest directory");
        fs::write(fixture.manifest_path(), [0xff, 0xfe]).expect("invalid UTF-8 manifest");
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            11,
            CandidateValidationError::ManifestRead {
                build_id: BuildId {
                    revision: InputRevision(11),
                    digest,
                },
                path: fixture.manifest.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("manifest_parse");
        fs::create_dir_all(fixture.manifest_path().parent().expect("manifest parent"))
            .expect("manifest directory");
        fs::write(fixture.manifest_path(), "this is not = valid TOML [")
            .expect("malformed manifest");
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            12,
            CandidateValidationError::ManifestParse {
                build_id: BuildId {
                    revision: InputRevision(12),
                    digest,
                },
                path: fixture.manifest.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("invalid_declaration");
        fixture.write_manifest(
            "invalid_declaration",
            "invalid_declaration_extension",
            "lazy",
            &[],
            &[""],
        );
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            13,
            CandidateValidationError::ManifestDeclaration {
                build_id: BuildId {
                    revision: InputRevision(13),
                    digest,
                },
                path: fixture.manifest.clone(),
                reason: ManifestValidationError::EmptyToolName,
            },
            digest,
        );

        let fixture = StageFixture::new("lazy_events");
        fixture.write_manifest(
            "lazy_events",
            "lazy_events_extension",
            "lazy",
            &["event/fileChanged"],
            &[],
        );
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            14,
            CandidateValidationError::LazyWithEvents {
                build_id: BuildId {
                    revision: InputRevision(14),
                    digest,
                },
                path: fixture.manifest.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("expected_identity");
        fixture.write_manifest(
            "different_identity",
            "expected_identity_extension",
            "lazy",
            &[],
            &[],
        );
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            15,
            CandidateValidationError::IdentityMismatch {
                build_id: BuildId {
                    revision: InputRevision(15),
                    digest,
                },
                path: fixture.manifest.clone(),
                expected: fixture.extension.clone(),
                actual: ExtensionId::new("different_identity"),
            },
            digest,
        );

        let fixture = StageFixture::new("missing_executable");
        fixture.write_manifest(
            "missing_executable",
            "missing_executable_extension",
            "lazy",
            &[],
            &[],
        );
        fs::remove_file(fixture.artifact_path()).expect("remove executable fixture");
        let digest = ContentHash::new([16; 32]);
        assert_validation_error(
            &fixture,
            16,
            CandidateValidationError::MissingExecutable {
                build_id: BuildId {
                    revision: InputRevision(16),
                    digest,
                },
                path: fixture.artifact.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("not_regular");
        fixture.write_manifest("not_regular", "not_regular_extension", "lazy", &[], &[]);
        fs::remove_file(fixture.artifact_path()).expect("replace executable with directory");
        fs::create_dir(fixture.artifact_path()).expect("directory artifact");
        let digest = ContentHash::new([17; 32]);
        assert_validation_error(
            &fixture,
            17,
            CandidateValidationError::NotRegularFile {
                build_id: BuildId {
                    revision: InputRevision(17),
                    digest,
                },
                path: fixture.artifact.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("not_executable");
        fixture.write_manifest(
            "not_executable",
            "not_executable_extension",
            "lazy",
            &[],
            &[],
        );
        let mut permissions = fs::metadata(fixture.artifact_path())
            .expect("artifact metadata")
            .permissions();
        permissions.set_mode(0o644);
        fs::set_permissions(fixture.artifact_path(), permissions).expect("non-executable artifact");
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            18,
            CandidateValidationError::NotExecutable {
                build_id: BuildId {
                    revision: InputRevision(18),
                    digest,
                },
                path: fixture.artifact.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("command_mismatch");
        fixture.write_manifest("command_mismatch", "extension.toml", "lazy", &[], &[]);
        let mut permissions = fs::metadata(fixture.manifest_path())
            .expect("manifest metadata")
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(fixture.manifest_path(), permissions)
            .expect("executable mismatched command");
        let digest = file_digest(&fixture.artifact_path());
        assert_validation_error(
            &fixture,
            19,
            CandidateValidationError::CommandMismatch {
                build_id: BuildId {
                    revision: InputRevision(19),
                    digest,
                },
                path: fixture.manifest.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("digest_mismatch");
        fixture.write_manifest(
            "digest_mismatch",
            "digest_mismatch_extension",
            "lazy",
            &[],
            &[],
        );
        let digest = ContentHash::new([20; 32]);
        assert_ne!(digest, file_digest(&fixture.artifact_path()));
        assert_validation_error(
            &fixture,
            20,
            CandidateValidationError::DigestMismatch {
                build_id: BuildId {
                    revision: InputRevision(20),
                    digest,
                },
                path: fixture.artifact.clone(),
            },
            digest,
        );

        let mut fixture = StageFixture::new("path_escape");
        fixture.write_manifest("path_escape", "path_escape_extension", "lazy", &[], &[]);
        let escaped_artifact = fixture
            .workspace
            .parent()
            .expect("temporary parent")
            .join("escaped_extension");
        executable(&escaped_artifact, "#!/bin/sh\nexit 0\n");
        fixture.artifact = RelativePath::new("../escaped_extension");
        let digest = file_digest(&escaped_artifact);
        assert_validation_error(
            &fixture,
            21,
            CandidateValidationError::PathEscape {
                build_id: BuildId {
                    revision: InputRevision(21),
                    digest,
                },
                path: fixture.artifact.clone(),
            },
            digest,
        );

        let fixture = StageFixture::new("symlink_escape");
        fixture.write_manifest(
            "symlink_escape",
            "symlink_escape_extension",
            "lazy",
            &[],
            &[],
        );
        let external_artifact = fixture
            .workspace
            .parent()
            .expect("temporary parent")
            .join("external_extension");
        executable(&external_artifact, "#!/bin/sh\nexit 0\n");
        fs::remove_file(fixture.artifact_path()).expect("replace artifact with symlink");
        symlink(&external_artifact, fixture.artifact_path()).expect("escaping artifact symlink");
        let digest = file_digest(&external_artifact);
        assert_validation_error(
            &fixture,
            22,
            CandidateValidationError::SymlinkEscape {
                build_id: BuildId {
                    revision: InputRevision(22),
                    digest,
                },
                path: fixture.artifact.clone(),
            },
            digest,
        );
    }

    #[test]
    fn discard_uncommitted_candidate_removes_only_the_owned_stage() {
        let fixture = StageFixture::new("discard");
        fixture.write_manifest("discard", "discard_extension", "lazy", &[], &["probe"]);
        let markers = fixture.install_state_markers();
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());

        let staged = adapter
            .stage(fixture.request_with_actual_digest(30))
            .expect("candidate stages for discard");
        let stage_path = fixture.workspace.join(staged.stage.as_str());
        assert!(stage_path.is_dir());
        adapter
            .discard_uncommitted(staged)
            .expect("owned stage is removed");
        assert!(!stage_path.exists());
        fixture.assert_state_unchanged(&markers);

        let mut staged = adapter
            .stage(fixture.request_with_actual_digest(31))
            .expect("candidate stages before public path mutation");
        let owned_stage = fixture.workspace.join(staged.stage.as_str());
        let sibling = fixture
            .workspace
            .parent()
            .expect("temporary workspace parent")
            .join("discard-sibling");
        fs::create_dir(&sibling).expect("create sibling outside workspace");
        fs::write(sibling.join("marker"), b"preserve").expect("write sibling marker");
        staged.stage = RelativePath::new("../discard-sibling");
        adapter
            .discard_uncommitted(staged)
            .expect("cleanup uses private adapter-owned identity");
        assert!(!owned_stage.exists());
        assert_eq!(
            fs::read(sibling.join("marker")).expect("sibling remains untouched"),
            b"preserve"
        );
        fixture.assert_state_unchanged(&markers);

        let staged = adapter
            .stage(fixture.request_with_actual_digest(32))
            .expect("second candidate stages");
        let absent_stage = fixture.workspace.join(staged.stage.as_str());
        fs::remove_dir_all(&absent_stage).expect("simulate already-absent owned stage");
        adapter
            .discard_uncommitted(staged)
            .expect("already-absent owned stage is successful cleanup");
        fixture.assert_state_unchanged(&markers);

        let staged = adapter
            .stage(fixture.request_with_actual_digest(33))
            .expect("third candidate stages");
        let failed_build = staged.build_id;
        let failed_stage = staged.stage.clone();
        let failed_stage_path = fixture.workspace.join(failed_stage.as_str());
        fs::remove_dir_all(&failed_stage_path).expect("replace owned stage directory");
        fs::write(&failed_stage_path, b"not a directory").expect("removal failure fixture");
        assert_eq!(
            adapter
                .discard_uncommitted(staged)
                .expect_err("non-directory stage path must report cleanup failure"),
            InstallationError::DiscardFailed {
                build_id: failed_build,
                path: failed_stage,
            }
        );
        fixture.assert_state_unchanged(&markers);
    }

    #[test]
    fn atomic_promotion_preserves_one_active_and_one_rollback_candidate() {
        let fixture = StageFixture::new("semantic_context");
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
        let old_payload = b"#!/bin/sh\nprintf old-generation\n";
        let new_payload = b"#!/bin/sh\nprintf new-generation\n";
        let old = stage_candidate(
            &adapter,
            &fixture,
            40,
            std::str::from_utf8(old_payload).unwrap(),
            "lazy",
            &[],
            &["semantic_search", "_tower_catch_up_fence"],
        );
        let old_build = old.build_id;
        let first = adapter.promote(&old).expect("first installation promotes");
        assert_eq!(first.staged, old_build);
        assert_eq!(first.active, old_build);
        assert_eq!(first.stage, old.stage);
        assert_eq!(
            first.location,
            RelativePath::new(".tower/extensions/semantic_context")
        );
        assert_eq!(first.rollback, None);

        let new = stage_candidate(
            &adapter,
            &fixture,
            41,
            std::str::from_utf8(new_payload).unwrap(),
            "lazy",
            &[],
            &["semantic_search"],
        );
        let new_build = new.build_id;
        let promoted = adapter
            .promote(&new)
            .expect("replacement promotes atomically");
        let rollback = promoted
            .rollback
            .clone()
            .expect("the previous installation is retained");
        assert_eq!(promoted.staged, new_build);
        assert_eq!(promoted.active, new_build);
        assert_eq!(promoted.stage, new.stage);
        assert_eq!(
            promoted.location,
            RelativePath::new(".tower/extensions/semantic_context")
        );
        assert_eq!(rollback.build_id, old_build);
        assert_eq!(
            rollback.location,
            RelativePath::new(".tower/extension-watch/semantic_context/rollback")
        );
        assert_eq!(
            rollback.tools,
            BTreeSet::from(["tower_semantic_search".to_owned()])
        );
        assert_installation_slot(
            &fixture,
            &active_installation_path(&fixture),
            Some(new_payload),
        );
        assert_installation_slot(
            &fixture,
            &rollback_installation_path(&fixture),
            Some(old_payload),
        );
        assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
        assert_watch_candidates(&fixture, &["rollback"]);

        let restored = adapter
            .restore(&rollback)
            .expect("rollback restores atomically");
        assert_eq!(restored.restored, old_build);
        assert_eq!(restored.retained, new_build);
        assert_installation_slot(
            &fixture,
            &active_installation_path(&fixture),
            Some(old_payload),
        );
        assert_installation_slot(&fixture, &rollback_installation_path(&fixture), None);
        assert_installation_slot(
            &fixture,
            &failed_installation_path(&fixture),
            Some(new_payload),
        );
        assert_watch_candidates(&fixture, &["failed"]);
        assert_eq!(
            fs::read(
                fixture
                    .workspace
                    .join(".tower/extensions/semantic_context/semantic_context_extension")
            )
            .expect("restored active bytes"),
            old_payload
        );
        assert!(
            !fixture
                .workspace
                .join(".tower/extension-watch/semantic_context/rollback")
                .exists()
        );

        let empty = StageFixture::new("empty");
        let empty_adapter = StagedInstallationAdapter::new(empty.workspace.clone());
        let empty_old = stage_candidate(
            &empty_adapter,
            &empty,
            42,
            "#!/bin/sh\nprintf empty-old\n",
            "lazy",
            &[],
            &[],
        );
        let empty_old_build = empty_old.build_id;
        assert_eq!(
            empty_adapter
                .promote(&empty_old)
                .expect("first empty-tool installation promotes")
                .rollback,
            None
        );
        let empty_new = stage_candidate(
            &empty_adapter,
            &empty,
            43,
            "#!/bin/sh\nprintf empty-new\n",
            "lazy",
            &[],
            &["probe"],
        );
        let empty_rollback = empty_adapter
            .promote(&empty_new)
            .expect("empty-tool active installation remains rollback eligible")
            .rollback
            .expect("empty tool set is represented by a candidate");
        assert_eq!(empty_rollback.build_id, empty_old_build);
        assert!(empty_rollback.tools.is_empty());

        #[derive(Clone, Copy)]
        enum RejectedSnapshot {
            Unreadable,
            Escaping,
            Malformed,
            InvalidDeclaration,
            LazyWithEvents,
            MismatchedName,
        }

        for (index, rejected) in [
            RejectedSnapshot::Unreadable,
            RejectedSnapshot::Escaping,
            RejectedSnapshot::Malformed,
            RejectedSnapshot::InvalidDeclaration,
            RejectedSnapshot::LazyWithEvents,
            RejectedSnapshot::MismatchedName,
        ]
        .into_iter()
        .enumerate()
        {
            let name = format!("rollback_snapshot_{index}");
            let fixture = StageFixture::new(&name);
            let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
            let old = stage_candidate(
                &adapter,
                &fixture,
                50 + index as u64 * 2,
                "#!/bin/sh\nprintf snapshot-old\n",
                "lazy",
                &[],
                &["probe"],
            );
            adapter
                .promote(&old)
                .expect("baseline installation promotes");
            let incoming = stage_candidate(
                &adapter,
                &fixture,
                51 + index as u64 * 2,
                "#!/bin/sh\nprintf snapshot-new\n",
                "lazy",
                &[],
                &["probe"],
            );
            let active_manifest = fixture
                .workspace
                .join(format!(".tower/extensions/{name}/extension.toml"));
            match rejected {
                RejectedSnapshot::Unreadable => {
                    fs::remove_file(&active_manifest).expect("remove active manifest");
                    fs::create_dir(&active_manifest).expect("replace manifest with directory");
                }
                RejectedSnapshot::Escaping => {
                    let external = fixture
                        .workspace
                        .parent()
                        .expect("temporary parent")
                        .join(format!("{name}-external.toml"));
                    fs::write(
                        &external,
                        format!(
                            "name = \"{name}\"\nversion = \"0.1.0\"\ncommand = [\"{name}_extension\"]\nactivation = \"lazy\"\n"
                        ),
                    )
                    .expect("external manifest");
                    fs::remove_file(&active_manifest).expect("remove active manifest");
                    symlink(external, &active_manifest).expect("escaping manifest symlink");
                }
                RejectedSnapshot::Malformed => {
                    fs::write(&active_manifest, "not valid = [").expect("malformed manifest");
                }
                RejectedSnapshot::InvalidDeclaration => {
                    fs::write(
                        &active_manifest,
                        format!(
                            "name = \"{name}\"\nversion = \"0.1.0\"\ncommand = [\"{name}_extension\"]\nactivation = \"lazy\"\n\n[[tools]]\nname = \"\"\ndescription = \"invalid\"\nschema_json = '{{}}'\n"
                        ),
                    )
                    .expect("invalid active declaration");
                }
                RejectedSnapshot::LazyWithEvents => {
                    fs::write(
                        &active_manifest,
                        format!(
                            "name = \"{name}\"\nversion = \"0.1.0\"\ncommand = [\"{name}_extension\"]\nactivation = \"lazy\"\n\n[events]\nsubscribe = [\"event/fileChanged\"]\n"
                        ),
                    )
                    .expect("invalid lazy active manifest");
                }
                RejectedSnapshot::MismatchedName => {
                    fs::write(
                        &active_manifest,
                        format!(
                            "name = \"other_extension\"\nversion = \"0.1.0\"\ncommand = [\"{name}_extension\"]\nactivation = \"lazy\"\n"
                        ),
                    )
                    .expect("mismatched active manifest");
                }
            }
            let operations = Arc::new(Mutex::new(Vec::new()));
            let checked = StagedInstallationAdapter::new(fixture.workspace.clone())
                .with_installation_hook({
                    let operations = Arc::clone(&operations);
                    move |operation, _| {
                        operations.lock().expect("operation log").push(operation);
                        Ok(())
                    }
                });
            let incoming_build = incoming.build_id;
            let incoming_stage = incoming.stage.clone();
            let incoming_executable = incoming.executable.clone();
            let error = checked
                .promote(&incoming)
                .expect_err("invalid rollback snapshot rejects promotion");
            assert_eq!(
                error,
                InstallationError::RollbackExpectationUnavailable {
                    build_id: incoming_build,
                    path: RelativePath::new(format!(".tower/extensions/{name}/extension.toml")),
                }
            );
            assert!(
                operations
                    .lock()
                    .expect("operation log")
                    .iter()
                    .all(|operation| !matches!(
                        operation,
                        InstallationOperation::PromoteActiveToRollbackRename
                            | InstallationOperation::PromoteStageToActiveRename
                    ))
            );
            drop(incoming);
            assert_stage_payload_at(
                &fixture,
                &incoming_stage,
                &incoming_executable,
                b"#!/bin/sh\nprintf snapshot-new\n",
            );
        }
    }

    #[test]
    fn promotion_rejects_a_substituted_owned_stage() {
        let fixture = StageFixture::new("substituted_stage");
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
        let staged = stage_candidate(
            &adapter,
            &fixture,
            69,
            "#!/bin/sh\nprintf validated-stage\n",
            "lazy",
            &[],
            &[],
        );
        let staged_path = fixture.workspace.join(staged.stage.as_str());
        let displaced_path = fixture.workspace.join("displaced-validated-stage");
        fs::rename(&staged_path, &displaced_path).expect("displace the owned stage");
        fs::create_dir(&staged_path).expect("replace the owned stage pathname");
        fs::write(staged_path.join("unvalidated"), b"replacement bytes")
            .expect("write replacement payload");

        assert_eq!(
            adapter
                .promote(&staged)
                .expect_err("a substituted stage must not promote"),
            InstallationError::PromoteFailed {
                build_id: staged.build_id,
                path: staged.stage.clone(),
            }
        );
        assert_eq!(
            staged.cleanup_owned_stage(),
            Err(()),
            "ownership failure must leave cleanup armed"
        );
        assert_eq!(
            fs::read(staged_path.join("unvalidated")).expect("replacement remains untouched"),
            b"replacement bytes"
        );
        assert!(
            displaced_path.is_dir(),
            "validated bytes remain recoverable"
        );
        assert_installation_slot(&fixture, &active_installation_path(&fixture), None);
    }

    #[test]
    fn promotion_and_restore_reject_substituted_installations_before_rename() {
        let fixture = StageFixture::new("substituted_installations");
        let base = StagedInstallationAdapter::new(fixture.workspace.clone());
        let old = stage_candidate(
            &base,
            &fixture,
            70,
            "#!/bin/sh\nprintf old-owned-installation\n",
            "lazy",
            &[],
            &[],
        );
        base.promote(&old).expect("baseline promotes");
        let incoming = stage_candidate(
            &base,
            &fixture,
            71,
            "#!/bin/sh\nprintf incoming-installation\n",
            "lazy",
            &[],
            &[],
        );
        let active = fixture
            .workspace
            .join(active_installation_path(&fixture).as_str());
        let displaced_active = fixture.workspace.join("displaced-active");
        let replacing = StagedInstallationAdapter::new(fixture.workspace.clone())
            .with_installation_hook({
                let active = active.clone();
                let displaced_active = displaced_active.clone();
                move |operation, _| {
                    if operation == InstallationOperation::PromoteActiveToRollbackRename {
                        fs::rename(&active, &displaced_active)
                            .expect("displace active after snapshot");
                        fs::create_dir(&active).expect("replace active pathname");
                    }
                    Ok(())
                }
            });
        assert_eq!(
            replacing
                .promote(&incoming)
                .expect_err("substituted active must not become rollback"),
            InstallationError::PromoteFailed {
                build_id: incoming.build_id,
                path: rollback_installation_path(&fixture),
            }
        );
        assert!(
            displaced_active.is_dir(),
            "original active remains recoverable"
        );
        assert!(active.is_dir(), "replacement active remains in place");

        fs::remove_dir(&active).expect("remove empty active replacement");
        fs::rename(&displaced_active, &active).expect("restore baseline active for setup");
        let promoted = base.promote(&incoming).expect("replacement promotes");
        let rollback = promoted.rollback.expect("rollback is retained");
        let rollback_path = fixture.workspace.join(rollback.location.as_str());
        let displaced_rollback = fixture.workspace.join("displaced-rollback");
        let replacing = StagedInstallationAdapter::new(fixture.workspace.clone())
            .with_installation_hook({
                let rollback_path = rollback_path.clone();
                let displaced_rollback = displaced_rollback.clone();
                move |operation, _| {
                    if operation == InstallationOperation::RestoreRollbackToActiveRename {
                        fs::rename(&rollback_path, &displaced_rollback)
                            .expect("displace rollback after snapshot");
                        fs::create_dir(&rollback_path).expect("replace rollback pathname");
                    }
                    Ok(())
                }
            });
        assert_eq!(
            replacing
                .restore(&rollback)
                .expect_err("substituted rollback must not restore"),
            InstallationError::RestoreFailed {
                build_id: rollback.build_id,
                path: active_installation_path(&fixture),
            }
        );
        assert!(
            displaced_rollback.is_dir(),
            "original rollback remains recoverable"
        );
        assert!(
            rollback_path.is_dir(),
            "replacement rollback remains in place"
        );
        assert_installation_slot(
            &fixture,
            &failed_installation_path(&fixture),
            Some(b"#!/bin/sh\nprintf incoming-installation\n"),
        );
    }

    #[test]
    fn promotion_rejects_cross_device_layout_before_mutation() {
        let fixture = StageFixture::new("cross_device");
        let base = StagedInstallationAdapter::new(fixture.workspace.clone());
        let staged = stage_candidate(
            &base,
            &fixture,
            70,
            "#!/bin/sh\nprintf cross-device\n",
            "lazy",
            &[],
            &[],
        );
        let failed_path = Arc::new(Mutex::new(None));
        let adapter = faulting_installation_adapter(
            fixture.workspace.clone(),
            InstallationOperation::VerifyLayout,
            InstallationFault::CrossDevice,
            Arc::clone(&failed_path),
        );
        let staged_build = staged.build_id;
        let staged_path = staged.stage.clone();
        let staged_executable = staged.executable.clone();
        let error = adapter
            .promote(&staged)
            .expect_err("cross-device layout is rejected");
        assert_eq!(
            error,
            InstallationError::CrossDeviceLayout {
                build_id: staged_build,
                path: staged_path.clone(),
            }
        );
        assert_eq!(
            failed_path.lock().expect("failed layout path").as_ref(),
            Some(&staged_path)
        );
        drop(staged);
        assert_stage_payload_at(
            &fixture,
            &staged_path,
            &staged_executable,
            b"#!/bin/sh\nprintf cross-device\n",
        );
        assert!(
            !fixture
                .workspace
                .join(".tower/extensions/cross_device")
                .exists()
        );
        assert_installation_slot(&fixture, &rollback_installation_path(&fixture), None);
        assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
        assert_watch_candidates(&fixture, &[]);
    }

    #[test]
    fn promotion_and_restore_preserve_recovery_evidence_on_failures() {
        let promote_cases = [
            (
                InstallationOperation::PromoteFlushFile,
                RenameProgress::None,
                PromotionFailurePath::Executable,
            ),
            (
                InstallationOperation::PromoteFlushDirectory,
                RenameProgress::None,
                PromotionFailurePath::Stage,
            ),
            (
                InstallationOperation::PromoteActiveToRollbackRename,
                RenameProgress::None,
                PromotionFailurePath::Rollback,
            ),
            (
                InstallationOperation::PromoteSyncParentOfActive,
                RenameProgress::First,
                PromotionFailurePath::Rollback,
            ),
            (
                InstallationOperation::PromoteSyncParentOfRollback,
                RenameProgress::First,
                PromotionFailurePath::Rollback,
            ),
            (
                InstallationOperation::PromoteStageToActiveRename,
                RenameProgress::First,
                PromotionFailurePath::Active,
            ),
            (
                InstallationOperation::PromoteSyncParentOfStage,
                RenameProgress::Second,
                PromotionFailurePath::Active,
            ),
            (
                InstallationOperation::PromoteSyncParentOfNewActive,
                RenameProgress::Second,
                PromotionFailurePath::Active,
            ),
        ];
        for (index, (operation, completed_renames, failure_path)) in
            promote_cases.into_iter().enumerate()
        {
            let fixture = StageFixture::new(&format!("promote_failure_{index}"));
            let base = StagedInstallationAdapter::new(fixture.workspace.clone());
            let old_payload = b"#!/bin/sh\nprintf promotion-old\n";
            let new_payload = b"#!/bin/sh\nprintf promotion-new\n";
            let old = stage_candidate(
                &base,
                &fixture,
                80 + index as u64 * 2,
                std::str::from_utf8(old_payload).unwrap(),
                "lazy",
                &[],
                &[],
            );
            base.promote(&old).expect("baseline promotes");
            let incoming = stage_candidate(
                &base,
                &fixture,
                81 + index as u64 * 2,
                std::str::from_utf8(new_payload).unwrap(),
                "lazy",
                &[],
                &[],
            );
            let failed_path = Arc::new(Mutex::new(None));
            let adapter = faulting_installation_adapter(
                fixture.workspace.clone(),
                operation,
                InstallationFault::Io,
                Arc::clone(&failed_path),
            );
            let incoming_build = incoming.build_id;
            let incoming_stage = incoming.stage.clone();
            let incoming_executable = incoming.executable.clone();
            let expected_path = expected_promotion_failure_path(&fixture, &incoming, failure_path);
            let error = adapter
                .promote(&incoming)
                .expect_err("injected promotion failure is reported");
            let path = failed_path
                .lock()
                .expect("failed promotion path")
                .clone()
                .expect("promotion reached injected checkpoint");
            assert_eq!(path, expected_path, "checkpoint uses its contract path");
            assert_eq!(
                error,
                InstallationError::PromoteFailed {
                    build_id: incoming_build,
                    path: expected_path,
                }
            );
            drop(incoming);
            match completed_renames {
                RenameProgress::None => {
                    assert_installation_slot(
                        &fixture,
                        &active_installation_path(&fixture),
                        Some(old_payload),
                    );
                    assert_installation_slot(&fixture, &rollback_installation_path(&fixture), None);
                    assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
                    assert_watch_candidates(&fixture, &[]);
                    assert_stage_payload_at(
                        &fixture,
                        &incoming_stage,
                        &incoming_executable,
                        new_payload,
                    );
                }
                RenameProgress::First => {
                    assert_installation_slot(&fixture, &active_installation_path(&fixture), None);
                    assert_installation_slot(
                        &fixture,
                        &rollback_installation_path(&fixture),
                        Some(old_payload),
                    );
                    assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
                    assert_watch_candidates(&fixture, &["rollback"]);
                    assert_stage_payload_at(
                        &fixture,
                        &incoming_stage,
                        &incoming_executable,
                        new_payload,
                    );
                }
                RenameProgress::Second => {
                    assert_installation_slot(
                        &fixture,
                        &active_installation_path(&fixture),
                        Some(new_payload),
                    );
                    assert_installation_slot(
                        &fixture,
                        &rollback_installation_path(&fixture),
                        Some(old_payload),
                    );
                    assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
                    assert_watch_candidates(&fixture, &["rollback"]);
                    assert!(!fixture.workspace.join(incoming_stage.as_str()).exists());
                }
            }
        }

        let restore_cases = [
            (
                InstallationOperation::RestoreActiveToFailedRename,
                RenameProgress::None,
                RestoreFailurePath::Failed,
            ),
            (
                InstallationOperation::RestoreSyncParentOfActive,
                RenameProgress::First,
                RestoreFailurePath::Failed,
            ),
            (
                InstallationOperation::RestoreSyncParentOfFailed,
                RenameProgress::First,
                RestoreFailurePath::Failed,
            ),
            (
                InstallationOperation::RestoreRollbackToActiveRename,
                RenameProgress::First,
                RestoreFailurePath::Active,
            ),
            (
                InstallationOperation::RestoreSyncParentOfRollback,
                RenameProgress::Second,
                RestoreFailurePath::Active,
            ),
            (
                InstallationOperation::RestoreSyncParentOfNewActive,
                RenameProgress::Second,
                RestoreFailurePath::Active,
            ),
        ];
        for (index, (operation, completed_renames, failure_path)) in
            restore_cases.into_iter().enumerate()
        {
            let fixture = StageFixture::new(&format!("restore_failure_{index}"));
            let base = StagedInstallationAdapter::new(fixture.workspace.clone());
            let old_payload = b"#!/bin/sh\nprintf restore-old\n";
            let new_payload = b"#!/bin/sh\nprintf restore-new\n";
            let old = stage_candidate(
                &base,
                &fixture,
                100 + index as u64 * 2,
                std::str::from_utf8(old_payload).unwrap(),
                "lazy",
                &[],
                &[],
            );
            base.promote(&old).expect("baseline promotes");
            let new = stage_candidate(
                &base,
                &fixture,
                101 + index as u64 * 2,
                std::str::from_utf8(new_payload).unwrap(),
                "lazy",
                &[],
                &[],
            );
            let rollback = base
                .promote(&new)
                .expect("replacement promotes")
                .rollback
                .expect("rollback candidate");
            let failed_path = Arc::new(Mutex::new(None));
            let adapter = faulting_installation_adapter(
                fixture.workspace.clone(),
                operation,
                InstallationFault::Io,
                Arc::clone(&failed_path),
            );
            let expected_path = expected_restore_failure_path(&fixture, failure_path);
            let error = adapter
                .restore(&rollback)
                .expect_err("injected restore failure is reported");
            let path = failed_path
                .lock()
                .expect("failed restore path")
                .clone()
                .expect("restore reached injected checkpoint");
            assert_eq!(path, expected_path, "checkpoint uses its contract path");
            assert_eq!(
                error,
                InstallationError::RestoreFailed {
                    build_id: rollback.build_id,
                    path: expected_path,
                }
            );
            match completed_renames {
                RenameProgress::None => {
                    assert_installation_slot(
                        &fixture,
                        &active_installation_path(&fixture),
                        Some(new_payload),
                    );
                    assert_installation_slot(
                        &fixture,
                        &rollback_installation_path(&fixture),
                        Some(old_payload),
                    );
                    assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
                    assert_watch_candidates(&fixture, &["rollback"]);
                }
                RenameProgress::First => {
                    assert_installation_slot(&fixture, &active_installation_path(&fixture), None);
                    assert_installation_slot(
                        &fixture,
                        &rollback_installation_path(&fixture),
                        Some(old_payload),
                    );
                    assert_installation_slot(
                        &fixture,
                        &failed_installation_path(&fixture),
                        Some(new_payload),
                    );
                    assert_watch_candidates(&fixture, &["rollback", "failed"]);
                }
                RenameProgress::Second => {
                    assert_installation_slot(
                        &fixture,
                        &active_installation_path(&fixture),
                        Some(old_payload),
                    );
                    assert_installation_slot(&fixture, &rollback_installation_path(&fixture), None);
                    assert_installation_slot(
                        &fixture,
                        &failed_installation_path(&fixture),
                        Some(new_payload),
                    );
                    assert_watch_candidates(&fixture, &["failed"]);
                }
            }
        }

        let fixture = StageFixture::new("occupied_promotion_destination");
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
        let old_payload = b"#!/bin/sh\nprintf occupied-promotion-old\n";
        let new_payload = b"#!/bin/sh\nprintf occupied-promotion-new\n";
        let old = stage_candidate(
            &adapter,
            &fixture,
            140,
            std::str::from_utf8(old_payload).unwrap(),
            "lazy",
            &[],
            &[],
        );
        adapter.promote(&old).expect("baseline promotes");
        let incoming = stage_candidate(
            &adapter,
            &fixture,
            141,
            std::str::from_utf8(new_payload).unwrap(),
            "lazy",
            &[],
            &[],
        );
        let incoming_build = incoming.build_id;
        let incoming_stage = incoming.stage.clone();
        let incoming_executable = incoming.executable.clone();
        let rollback_path = rollback_installation_path(&fixture);
        let occupied_payload = "#!/bin/sh\nprintf occupied-rollback\n";
        write_installation_slot(&fixture, &rollback_path, occupied_payload);
        assert_eq!(
            adapter
                .promote(&incoming)
                .expect_err("occupied rollback destination rejects before mutation"),
            InstallationError::PromoteFailed {
                build_id: incoming_build,
                path: rollback_path.clone(),
            }
        );
        drop(incoming);
        assert_installation_slot(
            &fixture,
            &active_installation_path(&fixture),
            Some(old_payload),
        );
        assert_installation_slot(&fixture, &rollback_path, Some(occupied_payload.as_bytes()));
        assert_installation_slot(&fixture, &failed_installation_path(&fixture), None);
        assert_watch_candidates(&fixture, &["rollback"]);
        assert_stage_payload_at(&fixture, &incoming_stage, &incoming_executable, new_payload);

        let fixture = StageFixture::new("occupied_restore_destination");
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
        let old_payload = b"#!/bin/sh\nprintf occupied-restore-old\n";
        let new_payload = b"#!/bin/sh\nprintf occupied-restore-new\n";
        let old = stage_candidate(
            &adapter,
            &fixture,
            142,
            std::str::from_utf8(old_payload).unwrap(),
            "lazy",
            &[],
            &[],
        );
        adapter.promote(&old).expect("baseline promotes");
        let new = stage_candidate(
            &adapter,
            &fixture,
            143,
            std::str::from_utf8(new_payload).unwrap(),
            "lazy",
            &[],
            &[],
        );
        let rollback = adapter
            .promote(&new)
            .expect("replacement promotes")
            .rollback
            .expect("rollback candidate");
        let failed_path = failed_installation_path(&fixture);
        let occupied_payload = "#!/bin/sh\nprintf occupied-failed\n";
        write_installation_slot(&fixture, &failed_path, occupied_payload);
        assert_eq!(
            adapter
                .restore(&rollback)
                .expect_err("occupied failed destination rejects before mutation"),
            InstallationError::RestoreFailed {
                build_id: rollback.build_id,
                path: failed_path.clone(),
            }
        );
        assert_installation_slot(
            &fixture,
            &active_installation_path(&fixture),
            Some(new_payload),
        );
        assert_installation_slot(
            &fixture,
            &rollback_installation_path(&fixture),
            Some(old_payload),
        );
        assert_installation_slot(&fixture, &failed_path, Some(occupied_payload.as_bytes()));
        assert_watch_candidates(&fixture, &["rollback", "failed"]);
    }

    #[test]
    fn staged_installation_port_routes_every_method_to_one_adapter() {
        let fixture = StageFixture::new("port_routing");
        let adapter = StagedInstallationAdapter::new(fixture.workspace.clone());
        let port: &dyn StagedInstallationPort = &adapter;

        let old = stage_candidate(
            &adapter,
            &fixture,
            120,
            "#!/bin/sh\nprintf routed-old\n",
            "lazy",
            &[],
            &["probe"],
        );
        let old_build = old.build_id;
        let first = port.promote(&old).expect("trait routes promotion");
        assert_eq!(first.active, old_build);
        assert_eq!(first.rollback, None);

        executable(&fixture.artifact_path(), "#!/bin/sh\nprintf discarded\n");
        fixture.write_manifest("port_routing", "port_routing_extension", "lazy", &[], &[]);
        let discarded = port
            .stage(fixture.request_with_actual_digest(121))
            .expect("trait routes staging for discard");
        let discarded_path = fixture.workspace.join(discarded.stage.as_str());
        port.discard_uncommitted(discarded)
            .expect("trait routes owned-stage discard");
        assert!(!discarded_path.exists());

        executable(&fixture.artifact_path(), "#!/bin/sh\nprintf routed-new\n");
        fixture.write_manifest(
            "port_routing",
            "port_routing_extension",
            "lazy",
            &[],
            &["probe"],
        );
        let new = port
            .stage(fixture.request_with_actual_digest(122))
            .expect("trait routes staging for promotion");
        let new_build = new.build_id;
        let rollback: RollbackCandidate = port
            .promote(&new)
            .expect("trait routes replacement promotion")
            .rollback
            .expect("previous installation retained");
        assert_eq!(rollback.build_id, old_build);
        let restored = port.restore(&rollback).expect("trait routes restoration");
        assert_eq!(restored.restored, old_build);
        assert_eq!(restored.retained, new_build);
    }

    fn process_outcome(
        status: TerminationStatus,
        timed_out: bool,
        stdout: &[u8],
        stderr: &[u8],
    ) -> ProcessOutcome {
        ProcessOutcome {
            status,
            stdout: BoundedOutput {
                bytes: stdout.to_vec(),
                truncated: false,
            },
            stderr: BoundedOutput {
                bytes: stderr.to_vec(),
                truncated: false,
            },
            timed_out,
        }
    }

    fn build_request(fixture: &Fixture, revision: InputRevision) -> BuildRequest {
        BuildRequest {
            revision,
            extension: fixture.args.extension.clone(),
            artifact: RelativePath::new("target/debug/example"),
            argv: fixture.args.build_argv.clone(),
        }
    }

    fn run_fake_build(
        fixture: &Fixture,
        result: Result<ProcessOutcome, ProcessError>,
    ) -> Result<crate::ports::extension_watch::BuildOutcome, BuildError> {
        let runner = FakeProcessRunner::returning(result);
        let adapter = SupervisedBuildAdapter::with_process_runner(
            &fixture.args,
            Arc::<FakeProcessRunner>::clone(&runner),
        );
        let request = build_request(fixture, InputRevision(7));
        let mut handle = adapter.start(request, &NeverCancelled)?;
        let result = adapter.wait(&mut handle, &NeverCancelled);
        drop(handle);
        result
    }

    #[test]
    fn supervised_build_maps_process_outcomes_without_mutating_installation() {
        let fixture = Fixture::new();
        let revision = InputRevision(7);
        let artifact = RelativePath::new("target/debug/example");
        let installation = fixture
            .args
            .workspace_root
            .join(".tower/extensions/example");
        let daemon_socket = fixture.args.workspace_root.join(".tower/daemon.sock");
        fs::write(&fixture.args.artifact, b"artifact-bytes").expect("build artifact");

        let mut args = fixture.args.clone();
        args.build_argv = vec![
            "/fixture/compiler".into(),
            "argument with spaces".into(),
            "$(must-not-expand)".into(),
        ];
        let runner = FakeProcessRunner::returning(Ok(process_outcome(
            TerminationStatus::Exited { code: 0 },
            false,
            b"out",
            b"error",
        )));
        let adapter = SupervisedBuildAdapter::with_process_runner(
            &args,
            Arc::<FakeProcessRunner>::clone(&runner),
        );
        let request = BuildRequest {
            revision,
            extension: args.extension.clone(),
            artifact: artifact.clone(),
            argv: args.build_argv.clone(),
        };
        let mut handle = adapter
            .start(request, &NeverCancelled)
            .expect("build worker starts");
        let outcome = adapter
            .wait(&mut handle, &NeverCancelled)
            .expect("successful process and artifact produce a build");
        adapter
            .cancel_and_reap(handle)
            .expect("completed build handle reaps cleanly");

        let expected_digest = ContentHash::new(Sha256::digest(b"artifact-bytes").into());
        assert_eq!(
            outcome,
            crate::ports::extension_watch::BuildOutcome {
                build_id: BuildId {
                    revision,
                    digest: expected_digest,
                },
                artifact: artifact.clone(),
                exit: WatchExit::Exited { code: 0 },
                stdout_bytes: 3,
                stderr_bytes: 5,
            }
        );
        let requests = runner.requests.lock().expect("request log");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].argv, args.build_argv);
        assert_eq!(requests[0].cwd, args.workspace_root);
        drop(requests);

        fs::remove_file(&fixture.args.artifact).expect("remove success artifact");
        let cases = [
            (
                Err(ProcessError::SpawnFailed),
                BuildError::SpawnFailed { revision },
            ),
            (
                Err(ProcessError::StdinWriteFailed),
                BuildError::InputWriteFailed { revision },
            ),
            (
                Err(ProcessError::PipeReadFailed {
                    stream: OutputStream::Stdout,
                }),
                BuildError::OutputReadFailed {
                    revision,
                    stream: BuildOutputStream::Stdout,
                },
            ),
            (
                Err(ProcessError::PipeReadFailed {
                    stream: OutputStream::Stderr,
                }),
                BuildError::OutputReadFailed {
                    revision,
                    stream: BuildOutputStream::Stderr,
                },
            ),
            (
                Err(ProcessError::WaitFailed),
                BuildError::WaitFailed { revision },
            ),
            (
                Ok(process_outcome(
                    TerminationStatus::Exited { code: 23 },
                    false,
                    b"private stdout",
                    b"private stderr",
                )),
                BuildError::NonZeroExit { revision, code: 23 },
            ),
            (
                Ok(process_outcome(
                    TerminationStatus::Signalled,
                    false,
                    b"private stdout",
                    b"private stderr",
                )),
                BuildError::Signalled { revision },
            ),
            (
                Ok(process_outcome(
                    TerminationStatus::OtherFailure,
                    false,
                    b"private stdout",
                    b"private stderr",
                )),
                BuildError::OtherFailure { revision },
            ),
            (
                Ok(process_outcome(
                    TerminationStatus::Exited { code: 0 },
                    true,
                    b"private stdout",
                    b"private stderr",
                )),
                BuildError::TimedOut { revision },
            ),
            (
                Ok(process_outcome(
                    TerminationStatus::Exited { code: 0 },
                    false,
                    b"private stdout",
                    b"private stderr",
                )),
                BuildError::MissingArtifact {
                    revision,
                    artifact: artifact.clone(),
                },
            ),
            (
                Err(ProcessError::Cancelled),
                BuildError::Cancelled { revision },
            ),
            (
                Err(ProcessError::CleanupFailed),
                BuildError::CleanupFailed { revision },
            ),
        ];

        for (process_result, expected) in cases {
            let error = run_fake_build(&fixture, process_result)
                .expect_err("process failure must retain its exact build classification");
            assert_eq!(error, expected);
            let public = format!("{error:?}");
            assert!(!public.contains("private stdout"));
            assert!(!public.contains("private stderr"));
        }
        assert!(!installation.exists());
        assert!(!daemon_socket.exists());
    }

    #[test]
    fn completed_build_handle_cannot_reap_a_newer_build() {
        let fixture = Fixture::new();
        fs::write(&fixture.args.artifact, b"artifact-bytes").expect("build artifact");
        let runner = FakeProcessRunner::returning_all([
            Ok(process_outcome(
                TerminationStatus::Exited { code: 0 },
                false,
                b"first",
                b"",
            )),
            Ok(process_outcome(
                TerminationStatus::Exited { code: 0 },
                false,
                b"second",
                b"",
            )),
        ]);
        let adapter = SupervisedBuildAdapter::with_process_runner(
            &fixture.args,
            Arc::<FakeProcessRunner>::clone(&runner),
        );

        let mut first = adapter
            .start(build_request(&fixture, InputRevision(1)), &NeverCancelled)
            .expect("first build starts");
        let first_outcome = adapter
            .wait(&mut first, &NeverCancelled)
            .expect("first build completes");
        assert_eq!(first_outcome.build_id.revision, InputRevision(1));

        let mut second = adapter
            .start(build_request(&fixture, InputRevision(2)), &NeverCancelled)
            .expect("second build starts");
        adapter
            .cancel_and_reap(first)
            .expect("completed first handle remains independently reapable");

        let second_outcome = adapter
            .wait(&mut second, &NeverCancelled)
            .expect("first handle must not consume the second execution");
        assert_eq!(second_outcome.build_id.revision, InputRevision(2));
        adapter
            .cancel_and_reap(second)
            .expect("completed second handle reaps cleanly");
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum CancellationCleanupCall {
        ReapBuild,
        DiscardStage,
    }

    #[derive(Default)]
    struct CancellationBuildPort {
        cancel_calls: Cell<usize>,
        failure: RefCell<Option<BuildError>>,
        trace: Option<Rc<RefCell<Vec<CancellationCleanupCall>>>>,
    }

    impl CancellationBuildPort {
        fn failing_with_trace(
            error: BuildError,
            trace: Rc<RefCell<Vec<CancellationCleanupCall>>>,
        ) -> Self {
            Self {
                cancel_calls: Cell::new(0),
                failure: RefCell::new(Some(error)),
                trace: Some(trace),
            }
        }
    }

    impl SupervisedBuildPort for CancellationBuildPort {
        fn start(
            &self,
            _request: BuildRequest,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<BuildHandle, BuildError> {
            panic!("cancellation cleanup must not start a build")
        }

        fn wait(
            &self,
            _handle: &mut BuildHandle,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<BuildOutcome, BuildError> {
            panic!("cancellation cleanup must not wait for a build")
        }

        fn cancel_and_reap(&self, _handle: BuildHandle) -> Result<(), BuildError> {
            self.cancel_calls.set(self.cancel_calls.get() + 1);
            if let Some(trace) = &self.trace {
                trace.borrow_mut().push(CancellationCleanupCall::ReapBuild);
            }
            match self.failure.borrow().clone() {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
    }

    #[derive(Default)]
    struct CancellationInstallationPort {
        discard_calls: Cell<usize>,
        failure: RefCell<Option<InstallationError>>,
        trace: Option<Rc<RefCell<Vec<CancellationCleanupCall>>>>,
    }

    impl CancellationInstallationPort {
        fn failing_with_trace(
            error: InstallationError,
            trace: Rc<RefCell<Vec<CancellationCleanupCall>>>,
        ) -> Self {
            Self {
                discard_calls: Cell::new(0),
                failure: RefCell::new(Some(error)),
                trace: Some(trace),
            }
        }
    }

    impl StagedInstallationPort for CancellationInstallationPort {
        fn stage(&self, _request: StageRequest) -> Result<StagedExtension, InstallationError> {
            panic!("cancellation cleanup must not stage an extension")
        }

        fn promote(
            &self,
            _staged: &StagedExtension,
        ) -> Result<PromotionEvidence, InstallationError> {
            panic!("cancellation cleanup must not promote an extension")
        }

        fn restore(
            &self,
            _rollback: &RollbackCandidate,
        ) -> Result<RestoreEvidence, InstallationError> {
            panic!("cancellation cleanup must not restore an extension")
        }

        fn discard_uncommitted(&self, _staged: StagedExtension) -> Result<(), InstallationError> {
            self.discard_calls.set(self.discard_calls.get() + 1);
            if let Some(trace) = &self.trace {
                trace
                    .borrow_mut()
                    .push(CancellationCleanupCall::DiscardStage);
            }
            match self.failure.borrow().clone() {
                Some(error) => Err(error),
                None => Ok(()),
            }
        }
    }

    fn cancellation_build_handle() -> BuildHandle {
        BuildHandle::new_for_adapter(|| {})
    }

    fn cancellation_stage(revision: u64, marker: u8) -> StagedExtension {
        let manifest: ExtensionManifest = toml::from_str(
            "name = 'cancel_extension'\nversion = '0.1.0'\ncommand = ['cancel_extension']\nactivation = 'eager'\n",
        )
        .expect("cancellation manifest");
        let build_id = build_id(InputRevision(revision), marker);
        StagedExtension::new_for_adapter(
            StageRequest {
                extension: ExtensionId::new("cancel_extension"),
                manifest: RelativePath::new("extensions/cancel_extension/extension.toml"),
                artifact: RelativePath::new("target/debug/cancel_extension"),
                build: BuildOutcome {
                    build_id,
                    artifact: RelativePath::new("target/debug/cancel_extension"),
                    exit: WatchExit::Exited { code: 0 },
                    stdout_bytes: 0,
                    stderr_bytes: 0,
                },
            },
            RelativePath::new(format!(
                ".tower/extension-watch/cancel_extension/stage-{revision}"
            )),
            manifest,
            BTreeSet::new(),
            || Ok(()),
            || Ok(()),
        )
    }

    fn reducer_at_cancellation_boundary(boundary: CancellationBoundary) -> ExtensionWatchReducer {
        let extension = ExtensionId::new("cancel_extension");
        let mut reducer = started_reducer(&extension);
        if boundary == CancellationBoundary::Scan {
            return reducer;
        }

        reducer
            .apply(WatchEvent::InputsReady {
                at: MonotonicMillis(10),
            })
            .expect("grouping begins");
        if boundary == CancellationBoundary::Grouping {
            return reducer;
        }

        reducer
            .apply(WatchEvent::GroupElapsed {
                at: MonotonicMillis(11),
            })
            .expect("build begins");
        if boundary == CancellationBoundary::Build {
            return reducer;
        }
        if boundary == CancellationBoundary::QueuedPass {
            reducer
                .apply(WatchEvent::BuildFailed {
                    revision: InputRevision(0),
                    exit: WatchExit::Exited { code: 1 },
                })
                .expect("failed pass releases to watching");
            return reducer;
        }

        let candidate = build_id(InputRevision(0), 0x71);
        reducer
            .apply(WatchEvent::Built {
                build_id: candidate,
            })
            .expect("validation begins");
        if boundary == CancellationBoundary::Validation {
            return reducer;
        }

        reducer
            .apply(WatchEvent::Validated {
                build_id: candidate,
            })
            .expect("initial guard begins");
        if boundary == CancellationBoundary::InitialGuard {
            return reducer;
        }

        reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: clear_guard(100),
                now: MonotonicMillis(100),
            })
            .expect("final guard begins");
        if boundary == CancellationBoundary::FinalGuard {
            return reducer;
        }

        reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: clear_guard(100),
                now: MonotonicMillis(100),
            })
            .expect("promotion begins");
        if boundary == CancellationBoundary::Promotion {
            return reducer;
        }

        let rollback = build_id(InputRevision(0), 0x61);
        reducer
            .apply(WatchEvent::Promoted {
                active: candidate,
                rollback: Some(rollback),
            })
            .expect("activation begins");
        if boundary == CancellationBoundary::Shutdown {
            return reducer;
        }

        reducer
            .apply(WatchEvent::ShutdownCompleted)
            .expect("shutdown completes");
        reducer
            .apply(WatchEvent::LaunchStarted {
                build_id: candidate,
                attempts: 1,
            })
            .expect("candidate restart begins");
        if boundary == CancellationBoundary::Restart {
            return reducer;
        }

        reducer
            .apply(WatchEvent::VerificationStarted {
                build_id: candidate,
            })
            .expect("candidate verification begins");
        if boundary == CancellationBoundary::Verification {
            return reducer;
        }

        reducer
            .apply(WatchEvent::RestoreStarted { rollback })
            .expect("rollback begins");
        if boundary == CancellationBoundary::Rollback {
            return reducer;
        }

        reducer
            .apply(WatchEvent::LaunchStarted {
                build_id: rollback,
                attempts: 2,
            })
            .expect("recovery begins");
        debug_assert_eq!(boundary, CancellationBoundary::Recovery);
        reducer
    }

    #[test]
    fn cancellation_at_every_phase_prevents_later_activation_and_restart() {
        let boundaries = [
            CancellationBoundary::Grouping,
            CancellationBoundary::Scan,
            CancellationBoundary::Build,
            CancellationBoundary::Validation,
            CancellationBoundary::InitialGuard,
            CancellationBoundary::FinalGuard,
            CancellationBoundary::Promotion,
            CancellationBoundary::Shutdown,
            CancellationBoundary::Restart,
            CancellationBoundary::Verification,
            CancellationBoundary::Rollback,
            CancellationBoundary::Recovery,
            CancellationBoundary::QueuedPass,
        ];
        let extension = ExtensionId::new("cancel_extension");
        for (index, boundary) in boundaries.into_iter().enumerate() {
            let signal = Arc::new(ToggleCancellation::default());
            let builder = CancellationBuildPort::default();
            let installation = CancellationInstallationPort::default();
            let mut reducer = reducer_at_cancellation_boundary(boundary);
            assert_eq!(
                reducer.phase(),
                boundary.phase(),
                "fixture must enter the asserted cancellation phase"
            );
            let mut coordinator =
                CancellationCoordinator::new(signal.as_ref(), &builder, &installation);
            assert_eq!(coordinator.checkpoint(boundary.phase()), Ok(()));

            let operation_entered = Arc::new(Barrier::new(2));
            let cancellation_visible = Arc::new(Barrier::new(2));
            let cancellation = Arc::clone(&signal);
            let cancellation_entered = Arc::clone(&operation_entered);
            let cancellation_release = Arc::clone(&cancellation_visible);
            let cancellation_thread = thread::spawn(move || {
                cancellation_entered.wait();
                cancellation.cancel();
                cancellation_release.wait();
            });

            let operation_count = Cell::new(0);
            operation_count.set(operation_count.get() + 1);
            operation_entered.wait();
            cancellation_visible.wait();
            assert_eq!(operation_count.get(), 1, "operation ran at {boundary:?}");
            assert_eq!(
                coordinator.checkpoint(boundary.phase()),
                Err(CancellationError::Transition(
                    WatchTransitionError::Cancelled
                ))
            );
            cancellation_thread.join().expect("boundary cancellation");

            assert_eq!(
                reducer.apply(WatchEvent::CancelRequested),
                Ok(vec![WatchEffect::CancelOutstanding])
            );
            let owns_build = boundary == CancellationBoundary::Build;
            let owns_stage = matches!(
                boundary,
                CancellationBoundary::Validation
                    | CancellationBoundary::InitialGuard
                    | CancellationBoundary::FinalGuard
                    | CancellationBoundary::Promotion
            );
            let cleanup = coordinator
                .cancel_build_and_stage(
                    owns_build.then(cancellation_build_handle),
                    owns_stage.then(|| cancellation_stage(100 + index as u64, index as u8)),
                )
                .expect("owned resources are cleaned");
            assert_eq!(cleanup.reaped_build, owns_build, "build at {boundary:?}");
            assert_eq!(
                cleanup.discarded_uncommitted_stage, owns_stage,
                "stage at {boundary:?}"
            );
            assert_eq!(builder.cancel_calls.get(), usize::from(owns_build));
            assert_eq!(installation.discard_calls.get(), usize::from(owns_stage));
            let mut effects = Vec::new();
            let evidence = coordinator
                .acknowledge(&mut reducer, &mut effects)
                .expect("cleanup acknowledgement");
            assert_eq!(evidence.acknowledged_phase, WatchPhase::Cancelled);
            assert!(matches!(
                effects.as_slice(),
                [WatchEffect::Emit { .. }, WatchEffect::Stop]
            ));
            let bounded_trace_len = effects.len();
            for offset in 0..32 {
                assert_eq!(
                    reducer.apply(WatchEvent::Changed {
                        at: MonotonicMillis(1_000 + offset),
                    }),
                    Err(WatchTransitionError::Cancelled)
                );
            }
            assert_eq!(effects.len(), bounded_trace_len);
        }

        let builder = CancellationBuildPort::default();
        let installation = CancellationInstallationPort::default();
        let signal = ToggleCancellation::default();
        signal.cancel();
        let mut premature_reducer = started_reducer(&extension);
        let mut premature_effects = Vec::new();
        let mut premature = CancellationCoordinator::new(&signal, &builder, &installation);
        assert_eq!(
            premature.acknowledge(&mut premature_reducer, &mut premature_effects),
            Err(CancellationError::Transition(
                WatchTransitionError::InvalidTransition {
                    phase: WatchPhase::Starting,
                    event: WatchEvent::CancellationAcknowledged,
                }
            ))
        );
        assert!(premature_effects.is_empty());

        let build_error = BuildError::CleanupFailed {
            revision: InputRevision(41),
        };
        let stage_path = RelativePath::new(".tower/extension-watch/cancel_extension/stage-41");
        let stage_error = InstallationError::DiscardFailed {
            build_id: build_id(InputRevision(41), 0x41),
            path: stage_path,
        };
        let dual_failure_trace = Rc::new(RefCell::new(Vec::new()));
        let failing_builder = CancellationBuildPort::failing_with_trace(
            build_error.clone(),
            Rc::clone(&dual_failure_trace),
        );
        let failing_installation = CancellationInstallationPort::failing_with_trace(
            stage_error.clone(),
            Rc::clone(&dual_failure_trace),
        );
        let mut dual_failure =
            CancellationCoordinator::new(&signal, &failing_builder, &failing_installation);
        assert_eq!(
            dual_failure.cancel_build_and_stage(
                Some(cancellation_build_handle()),
                Some(cancellation_stage(41, 0x41)),
            ),
            Err(CancellationError::BuildCleanup(build_error))
        );
        assert_eq!(failing_builder.cancel_calls.get(), 1);
        assert_eq!(failing_installation.discard_calls.get(), 1);
        assert_eq!(
            dual_failure_trace.borrow().as_slice(),
            [
                CancellationCleanupCall::ReapBuild,
                CancellationCleanupCall::DiscardStage
            ]
        );

        let stage_failure_trace = Rc::new(RefCell::new(Vec::new()));
        let stage_only_builder = CancellationBuildPort {
            trace: Some(Rc::clone(&stage_failure_trace)),
            ..CancellationBuildPort::default()
        };
        let stage_only_installation = CancellationInstallationPort::failing_with_trace(
            stage_error.clone(),
            Rc::clone(&stage_failure_trace),
        );
        let mut stage_failure =
            CancellationCoordinator::new(&signal, &stage_only_builder, &stage_only_installation);
        assert_eq!(
            stage_failure.cancel_build_and_stage(
                Some(cancellation_build_handle()),
                Some(cancellation_stage(41, 0x41)),
            ),
            Err(CancellationError::StageCleanup(stage_error.clone()))
        );
        assert_eq!(stage_only_builder.cancel_calls.get(), 1);
        assert_eq!(stage_only_installation.discard_calls.get(), 1);
        assert_eq!(
            stage_failure_trace.borrow().as_slice(),
            [
                CancellationCleanupCall::ReapBuild,
                CancellationCleanupCall::DiscardStage
            ]
        );
        let mut stage_failure_reducer = started_reducer(&extension);
        assert_eq!(
            stage_failure_reducer.apply(WatchEvent::CancelRequested),
            Ok(vec![WatchEffect::CancelOutstanding])
        );
        let mut stage_failure_effects = Vec::new();
        assert_eq!(
            stage_failure.acknowledge(&mut stage_failure_reducer, &mut stage_failure_effects),
            Err(CancellationError::Transition(
                WatchTransitionError::InvalidTransition {
                    phase: WatchPhase::Cancelling,
                    event: WatchEvent::CancellationAcknowledged,
                }
            ))
        );
        assert!(stage_failure_effects.is_empty());
        stage_only_installation.failure.replace(None);
        assert_eq!(
            stage_failure.cancel_build_and_stage(None, None),
            Err(CancellationError::StageCleanup(stage_error.clone()))
        );
        assert_eq!(stage_only_builder.cancel_calls.get(), 1);
        assert_eq!(stage_only_installation.discard_calls.get(), 1);
        assert_eq!(
            stage_failure.acknowledge(&mut stage_failure_reducer, &mut stage_failure_effects),
            Err(CancellationError::Transition(
                WatchTransitionError::InvalidTransition {
                    phase: WatchPhase::Cancelling,
                    event: WatchEvent::CancellationAcknowledged,
                }
            ))
        );
        assert!(stage_failure_effects.is_empty());

        let successful_builder = CancellationBuildPort::default();
        let successful_installation = CancellationInstallationPort::default();
        let mut coordinator =
            CancellationCoordinator::new(&signal, &successful_builder, &successful_installation);
        let cleanup = coordinator
            .cancel_build_and_stage(
                Some(cancellation_build_handle()),
                Some(cancellation_stage(42, 0x42)),
            )
            .expect("owned resources are cleaned");
        assert_eq!(cleanup.acknowledged_phase, WatchPhase::Cancelling);
        assert!(cleanup.reaped_build);
        assert!(cleanup.discarded_uncommitted_stage);
        assert_eq!(cleanup.preserved_verified_build, None);
        assert_eq!(cleanup.preserved_rollback, None);

        let mut reducer = started_reducer(&extension);
        assert_eq!(
            reducer.apply(WatchEvent::CancelRequested),
            Ok(vec![WatchEffect::CancelOutstanding])
        );
        let mut effects = Vec::new();
        let acknowledged = coordinator
            .acknowledge(&mut reducer, &mut effects)
            .expect("successful cleanup is acknowledged");
        assert_eq!(acknowledged.acknowledged_phase, WatchPhase::Cancelled);
        assert!(acknowledged.reaped_build);
        assert!(acknowledged.discarded_uncommitted_stage);
        assert_eq!(effects.len(), 2);
        assert!(matches!(
            effects.as_slice(),
            [
                WatchEffect::Emit {
                    event: WatchStatusEvent {
                        phase: WatchPhase::Cancelled,
                        reason: WatchReason::Cancelled,
                        ..
                    }
                },
                WatchEffect::Stop
            ]
        ));
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            WatchEffect::Build { .. }
                | WatchEffect::Stage { .. }
                | WatchEffect::Promote { .. }
                | WatchEffect::ActivateAndVerify { .. }
                | WatchEffect::CheckGuard
                | WatchEffect::CheckFinalGuard
        )));

        let bounded_trace_len = effects.len();
        assert_eq!(
            coordinator.acknowledge(&mut reducer, &mut effects),
            Ok(acknowledged)
        );
        for offset in 0..32 {
            assert_eq!(
                reducer.apply(WatchEvent::Changed {
                    at: MonotonicMillis(1_000 + offset),
                }),
                Err(WatchTransitionError::Cancelled)
            );
        }
        assert_eq!(effects.len(), bounded_trace_len);

        let absent_builder = CancellationBuildPort::default();
        let absent_installation = CancellationInstallationPort::default();
        let mut absent =
            CancellationCoordinator::new(&signal, &absent_builder, &absent_installation);
        let absent_evidence = absent
            .cancel_build_and_stage(None, None)
            .expect("absence is a completed cleanup");
        assert!(!absent_evidence.reaped_build);
        assert!(!absent_evidence.discarded_uncommitted_stage);
        assert_eq!(absent_builder.cancel_calls.get(), 0);
        assert_eq!(absent_installation.discard_calls.get(), 0);
    }

    #[test]
    #[allow(clippy::result_large_err)] // Exercise the frozen typed transition and activation errors.
    fn cancellation_after_verification_preserves_active_daemon_and_installation() {
        let (mut reducer, candidate) = reducer_at_initial_guard(0x71);
        let rollback = build_id(InputRevision(0), 0x61);
        reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: clear_guard(100),
                now: MonotonicMillis(100),
            })
            .expect("initial guard");
        reducer
            .apply(WatchEvent::GuardChecked {
                snapshot: clear_guard(100),
                now: MonotonicMillis(100),
            })
            .expect("final guard");
        reducer
            .apply(WatchEvent::Promoted {
                active: candidate,
                rollback: Some(rollback),
            })
            .expect("candidate promoted");

        let mut promoted_unverified_reducer = reducer.clone();
        assert_eq!(
            promoted_unverified_reducer.apply(WatchEvent::CancelRequested),
            Ok(vec![WatchEffect::CancelOutstanding])
        );
        let promoted_unverified_signal = ToggleCancellation::default();
        promoted_unverified_signal.cancel();
        let promoted_unverified_builder = CancellationBuildPort::default();
        let promoted_unverified_installation = CancellationInstallationPort::default();
        let mut promoted_unverified = CancellationCoordinator::new(
            &promoted_unverified_signal,
            &promoted_unverified_builder,
            &promoted_unverified_installation,
        );
        promoted_unverified
            .cancel_build_and_stage(None, None)
            .expect("promoted candidate is not an uncommitted stage");
        let mut promoted_unverified_effects = Vec::new();
        let promoted_unverified_evidence = promoted_unverified
            .acknowledge(
                &mut promoted_unverified_reducer,
                &mut promoted_unverified_effects,
            )
            .expect("promoted but unverified cancellation acknowledged");
        assert_eq!(promoted_unverified_evidence.preserved_verified_build, None);
        assert_eq!(
            promoted_unverified_evidence.preserved_rollback,
            Some(rollback)
        );
        assert!(matches!(
            promoted_unverified_effects.as_slice(),
            [WatchEffect::Emit { .. }, WatchEffect::Stop]
        ));
        assert_eq!(promoted_unverified_builder.cancel_calls.get(), 0);
        assert_eq!(promoted_unverified_installation.discard_calls.get(), 0);
        reducer
            .apply(WatchEvent::ShutdownCompleted)
            .expect("daemon shutdown completed before cancellation");
        reducer
            .apply(WatchEvent::LaunchStarted {
                build_id: candidate,
                attempts: 1,
            })
            .expect("candidate launched");
        reducer
            .apply(WatchEvent::VerificationStarted {
                build_id: candidate,
            })
            .expect("verification started");
        reducer
            .apply(WatchEvent::Activated {
                build_id: candidate,
                attempts: 1,
            })
            .expect("candidate verified");

        let signal = ToggleCancellation::default();
        signal.cancel();
        let builder = CancellationBuildPort::default();
        let installation = FakeActivationInstallation::new();
        let daemon = FakeActivationDaemon::new("workspace-project");
        let mut coordinator = CancellationCoordinator::new(&signal, &builder, &installation);
        assert_eq!(
            coordinator.checkpoint(WatchPhase::Watching),
            Err(CancellationError::Transition(
                WatchTransitionError::Cancelled
            ))
        );
        assert_eq!(
            reducer.apply(WatchEvent::CancelRequested),
            Ok(vec![WatchEffect::CancelOutstanding])
        );
        coordinator
            .cancel_build_and_stage(None, None)
            .expect("verified cancellation owns no transient resources");
        let mut effects = Vec::new();
        let operation_calls = Cell::new(0);
        let evidence = coordinator
            .acknowledge(&mut reducer, &mut effects)
            .expect("verified cancellation is acknowledged");

        assert_eq!(evidence.acknowledged_phase, WatchPhase::Cancelled);
        assert_eq!(evidence.preserved_verified_build, Some(candidate));
        assert_eq!(evidence.preserved_rollback, Some(rollback));
        assert!(!evidence.reaped_build);
        assert!(!evidence.discarded_uncommitted_stage);
        assert_eq!(builder.cancel_calls.get(), 0);
        assert_eq!(operation_calls.get(), 0);
        assert!(daemon.calls.borrow().is_empty());
        assert_eq!(daemon.shutdown_count(), 0);
        assert_eq!(daemon.launch_count(), 0);
        assert_eq!(daemon.wait_count(), 0);
        assert!(installation.restore_calls.borrow().is_empty());
        assert!(matches!(
            effects.as_slice(),
            [WatchEffect::Emit { .. }, WatchEffect::Stop]
        ));
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            WatchEffect::Promote { .. }
                | WatchEffect::ActivateAndVerify { .. }
                | WatchEffect::Build { .. }
        )));
    }

    #[test]
    fn cancelled_build_reaps_descendants_before_returning() {
        let _fixture_lock = process_fixture_lock();
        let mut fixture = Fixture::new();
        let leader_pid = fixture.args.workspace_root.join("leader.pid");
        let descendant_pid = fixture.args.workspace_root.join("descendant.pid");
        let script = fixture.args.workspace_root.join("build-fixture.sh");
        executable(
            &script,
            "#!/bin/sh\nprintf '%s\\n' \"$$\" > \"$1\"\nsh -c 'printf \"%s\\n\" \"$$\" > \"$1\"; while :; do sleep 1; done' descendant \"$2\" &\nwait\n",
        );
        fixture.args.build_argv = vec![
            script.to_string_lossy().into_owned(),
            leader_pid.to_string_lossy().into_owned(),
            descendant_pid.to_string_lossy().into_owned(),
        ];
        let adapter = SupervisedBuildAdapter::new(&fixture.args);
        let cancellation = Arc::new(ToggleCancellation::default());
        let mut handle = adapter
            .start(
                build_request(&fixture, InputRevision(9)),
                cancellation.as_ref(),
            )
            .expect("build worker starts");
        let cancel_after_spawn = Arc::clone(&cancellation);
        let descendant_ready = descendant_pid.clone();
        let cancellation_thread = thread::spawn(move || {
            wait_for_file(&descendant_ready);
            cancel_after_spawn.cancel();
        });

        let started_waiting = Instant::now();
        let error = adapter
            .wait(&mut handle, cancellation.as_ref())
            .expect_err("cancellation must stop the supervised build");
        assert!(started_waiting.elapsed() < Duration::from_secs(5));
        assert_eq!(
            error,
            BuildError::Cancelled {
                revision: InputRevision(9),
            }
        );
        assert_recorded_process_is_dead(&leader_pid);
        assert_recorded_process_is_dead(&descendant_pid);
        adapter
            .cancel_and_reap(handle)
            .expect("already-cancelled build remains fully reaped");
        cancellation_thread.join().expect("cancellation thread");
    }

    struct ControlledDaemonState {
        generation: u64,
        advance_generation_on_shutdown: bool,
        stall: Option<(&'static str, Arc<ToggleCancellation>)>,
        events: Vec<&'static str>,
    }

    struct ControlledDaemonFixture {
        _workspace: tempfile::TempDir,
        workspace_root: PathBuf,
        state: Arc<Mutex<ControlledDaemonState>>,
        stop: Arc<AtomicBool>,
        worker: Option<thread::JoinHandle<()>>,
    }

    impl ControlledDaemonFixture {
        fn start(advance_generation_on_shutdown: bool) -> Self {
            Self::start_owned(advance_generation_on_shutdown).0
        }

        fn start_owned(
            advance_generation_on_shutdown: bool,
        ) -> (Self, crate::adapters::daemon::socket::WorkspaceDaemonOwner) {
            let workspace = tempfile::tempdir().expect("controlled daemon workspace");
            let workspace_root = workspace.path().join("workspace-project");
            fs::create_dir_all(workspace_root.join(".tower"))
                .expect("controlled daemon metadata directory");
            let executable_path = workspace_root.join("controlled-daemon.sh");
            let spawn_count = workspace_root.join(".tower/spawn-count");
            let first_pid = workspace_root.join(".tower/first-child-pid");
            let child_pid = workspace_root.join(".tower/controlled-child-pid");
            executable(
                &executable_path,
                &format!(
                    "#!/bin/sh\nif [ ! -f '{}' ]; then printf '%s\\n' \"$$\" > '{}'; printf '1\\n' > '{}'; exec sleep 30; fi\nprintf '2\\n' > '{}'\nprintf '%s\\n' \"$$\" > '{}'\nexec sleep 30\n",
                    spawn_count.display(),
                    first_pid.display(),
                    spawn_count.display(),
                    spawn_count.display(),
                    child_pid.display(),
                ),
            );
            fs::write(
                workspace_root.join(".tower/test-daemon-exe"),
                executable_path.as_os_str().as_encoded_bytes(),
            )
            .expect("select controlled daemon executable");

            let owner =
                crate::adapters::daemon::socket::WorkspaceDaemonOwner::acquire(&workspace_root)
                    .unwrap();
            let listener = UnixListener::bind(socket_path(&workspace_root))
                .expect("bind controlled daemon socket");
            listener
                .set_nonblocking(true)
                .expect("configure controlled daemon socket");
            let state = Arc::new(Mutex::new(ControlledDaemonState {
                generation: 41,
                advance_generation_on_shutdown,
                stall: None,
                events: Vec::new(),
            }));
            let stop = Arc::new(AtomicBool::new(false));
            let worker_state = Arc::clone(&state);
            let worker_stop = Arc::clone(&stop);
            let worker = thread::spawn(move || {
                let mut connections = Vec::new();
                while !worker_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let connection_state = Arc::clone(&worker_state);
                            let connection_stop = Arc::clone(&worker_stop);
                            connections.push(thread::spawn(move || {
                                controlled_daemon_connection(
                                    stream,
                                    &connection_state,
                                    &connection_stop,
                                );
                            }));
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("accept controlled daemon connection: {error}"),
                    }
                }
                for connection in connections {
                    connection
                        .join()
                        .expect("controlled daemon connection exits");
                }
            });
            (
                Self {
                    _workspace: workspace,
                    workspace_root,
                    state,
                    stop,
                    worker: Some(worker),
                },
                owner,
            )
        }

        fn events(&self) -> Vec<&'static str> {
            self.state
                .lock()
                .expect("controlled daemon state")
                .events
                .clone()
        }
    }

    impl Drop for ControlledDaemonFixture {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            let _ = StdUnixStream::connect(socket_path(&self.workspace_root));
            if let Some(worker) = self.worker.take() {
                worker.join().expect("controlled daemon worker exits");
            }
            let pid_path = self.workspace_root.join(".tower/controlled-child-pid");
            if let Ok(pid) = fs::read_to_string(pid_path) {
                let _ = Command::new("kill")
                    .args(["-KILL", pid.trim()])
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status();
            }
        }
    }

    fn controlled_daemon_connection(
        stream: StdUnixStream,
        state: &Mutex<ControlledDaemonState>,
        stop: &AtomicBool,
    ) {
        stream
            .set_read_timeout(Some(Duration::from_millis(50)))
            .expect("configure controlled stream timeout");
        let mut reader = BufReader::new(stream.try_clone().expect("clone controlled stream"));
        let mut writer = stream;
        let Some(handshake) = controlled_read_line(&mut reader, stop) else {
            return;
        };
        if handshake.contains("\"role\":\"control\"") {
            let Some(line) = controlled_read_line(&mut reader, stop) else {
                return;
            };
            let request: ControlRequest =
                serde_json::from_str(&line).expect("decode controlled request");
            let response = match request {
                ControlRequest::Status => {
                    let mut state = state.lock().expect("controlled daemon state");
                    state.events.push("status");
                    ControlResponse::Status(controlled_status(state.generation))
                }
                ControlRequest::Shutdown => {
                    let mut state = state.lock().expect("controlled daemon state");
                    state.events.push("shutdown");
                    if state.advance_generation_on_shutdown {
                        state.generation += 1;
                    }
                    ControlResponse::Ok
                }
            };
            writeln!(
                writer,
                "{}",
                serde_json::to_string(&response).expect("encode controlled response")
            )
            .expect("write controlled response");
            writer.flush().expect("flush controlled response");
            return;
        }

        loop {
            let Some(line) = controlled_read_line(&mut reader, stop) else {
                return;
            };
            let frame: Value = serde_json::from_str(&line).expect("decode controlled MCP request");
            let Some(method) = frame.get("method").and_then(Value::as_str) else {
                continue;
            };
            let Some(id) = frame.get("id").cloned() else {
                continue;
            };
            let stall = state.lock().unwrap().stall.clone();
            if let Some((target, signal)) = stall
                && target == method
            {
                signal.cancel();
                // Bound the fixture even if the client ignores cancellation.
                let deadline = Instant::now() + Duration::from_secs(3);
                let mut byte = [0];
                while Instant::now() < deadline {
                    match reader.read(&mut byte) {
                        Ok(0) => return,
                        Err(err)
                            if !matches!(
                                err.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                            ) =>
                        {
                            return;
                        }
                        _ => {}
                    }
                }
                panic!("stalled {target} probe was not closed");
            }
            let close_after_response = method == "tools/list";
            let response = match method {
                "initialize" => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "controlled-watch", "version": "1"}
                    }
                }),
                "tools/list" => {
                    state
                        .lock()
                        .expect("controlled daemon state")
                        .events
                        .push("tools/list");
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {"tools": [{
                            "name": "new-only",
                            "description": "controlled tool",
                            "inputSchema": {"type": "object"}
                        }]}
                    })
                }
                _ => continue,
            };
            writeln!(writer, "{response}").expect("write controlled MCP response");
            writer.flush().expect("flush controlled MCP response");
            if close_after_response {
                return;
            }
        }
    }

    fn controlled_read_line(
        reader: &mut BufReader<StdUnixStream>,
        stop: &AtomicBool,
    ) -> Option<String> {
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) => return None,
                Ok(_) => return Some(line),
                Err(error) if error.kind() == io::ErrorKind::ConnectionReset => return None,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    if stop.load(Ordering::Acquire) {
                        return None;
                    }
                }
                Err(error) => panic!("read controlled daemon request: {error}"),
            }
        }
    }

    fn controlled_status(generation: u64) -> StatusSnapshot {
        StatusSnapshot {
            uptime_secs: 1,
            mcp_clients: 2,
            indexed_files: 3,
            extensions: vec!["example".to_owned()],
            instrumentation: Default::default(),
            generation,
            active_dispatches: 1,
            published_by_extension: Some(BTreeMap::from([(
                "example".to_owned(),
                activation_tools(&["new-only"]),
            )])),
            lifecycle: DaemonLifecycle::Ready,
            workspace: CapabilityReadiness::Ready,
            ast: CapabilityReadiness::Unavailable,
            lsp: CapabilityReadiness::Unavailable,
            extension_states: Vec::new(),
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ForegroundFailure {
        None,
        Transition,
        Subscription,
        Build,
        Validation,
        RollbackExpectationUnavailable,
        Daemon,
        GuardExpired,
        Shutdown,
        Restart,
        Verification,
        Recovery,
        RetryLimitReached,
        Diagnostics,
        Cancellation,
        CancelledDuringBuildWait,
        ChangeDuringGrouping,
        ChangeDuringStage,
        ChangeDuringGuard,
        Deferral,
        DeferralWithQueuedChange,
    }

    struct ForegroundState {
        failure: ForegroundFailure,
        trace: RefCell<Vec<&'static str>>,
        statuses: RefCell<Vec<WatchReason>>,
        expectations: RefCell<Vec<RestartExpectation>>,
        handoffs: RefCell<Vec<DaemonEvidence>>,
        drains: Cell<usize>,
        next_change_polls: Cell<usize>,
        pending_change: Cell<Option<InputRevision>>,
        change_injected: Cell<bool>,
        stage_cleanups: Cell<usize>,
        clock: Cell<u64>,
        clock_reads: RefCell<Vec<u64>>,
        cancellation: Rc<ToggleCancellation>,
    }

    impl ForegroundState {
        fn new(failure: ForegroundFailure) -> Rc<Self> {
            Rc::new(Self {
                failure,
                trace: RefCell::new(Vec::new()),
                statuses: RefCell::new(Vec::new()),
                expectations: RefCell::new(Vec::new()),
                handoffs: RefCell::new(Vec::new()),
                drains: Cell::new(0),
                next_change_polls: Cell::new(0),
                pending_change: Cell::new(None),
                change_injected: Cell::new(false),
                stage_cleanups: Cell::new(0),
                clock: Cell::new(10),
                clock_reads: RefCell::new(Vec::new()),
                cancellation: Rc::new(ToggleCancellation::default()),
            })
        }

        fn push(&self, effect: &'static str) {
            self.trace.borrow_mut().push(effect);
        }
    }

    struct ForegroundWatcher(Rc<ForegroundState>);

    impl ChangeSubscriptionPort for ForegroundWatcher {
        fn subscribe(
            &self,
            request: ChangeSubscriptionRequest,
        ) -> Result<ChangeSubscription, ChangeSubscriptionError> {
            self.0.push("subscribe");
            if self.0.failure == ForegroundFailure::Subscription {
                return Err(ChangeSubscriptionError::SubscribeFailed {
                    extension: request.extension,
                    path: None,
                });
            }
            Ok(ChangeSubscription::new_for_adapter(|| {}))
        }

        fn scan_inputs(
            &self,
            _subscription: &ChangeSubscription,
        ) -> Result<InputSnapshot, ChangeSubscriptionError> {
            self.0.push("scan");
            Ok(InputSnapshot {
                revision: InputRevision(0),
                digest: ContentHash::new([0x10; 32]),
            })
        }

        fn next_relevant_change(
            &self,
            _subscription: &mut ChangeSubscription,
        ) -> Result<Option<RelevantChange>, ChangeSubscriptionError> {
            let poll = self.0.next_change_polls.get().saturating_add(1);
            self.0.next_change_polls.set(poll);
            if self.0.failure == ForegroundFailure::ChangeDuringGrouping && poll == 5 {
                return Ok(Some(RelevantChange {
                    path: RelativePath::new("extensions/example/src/lib.rs"),
                    revision: InputRevision(2),
                }));
            }
            if self.0.failure == ForegroundFailure::DeferralWithQueuedChange
                && self
                    .0
                    .statuses
                    .borrow()
                    .contains(&WatchReason::OtherClients)
                && !self.0.change_injected.replace(true)
            {
                return Ok(Some(RelevantChange {
                    path: RelativePath::new("extensions/example/src/lib.rs"),
                    revision: InputRevision(2),
                }));
            }
            if self.0.failure == ForegroundFailure::Validation
                && self
                    .0
                    .statuses
                    .borrow()
                    .contains(&WatchReason::ValidationFailed)
                && !self.0.change_injected.replace(true)
            {
                return Ok(Some(RelevantChange {
                    path: RelativePath::new("extensions/example/src/lib.rs"),
                    revision: InputRevision(2),
                }));
            }
            if self.0.failure == ForegroundFailure::CancelledDuringBuildWait
                && self.0.trace.borrow().last() == Some(&"build_cancel")
                && !self.0.change_injected.replace(true)
            {
                return Ok(Some(RelevantChange {
                    path: RelativePath::new("extensions/example/src/lib.rs"),
                    revision: InputRevision(2),
                }));
            }
            Ok(None)
        }

        fn drain_through_barrier(
            &self,
            _subscription: &mut ChangeSubscription,
        ) -> Result<Vec<RelevantChange>, ChangeSubscriptionError> {
            self.0.push("drain");
            let drain = self.0.drains.get();
            self.0.drains.set(drain + 1);
            Ok(if drain == 0 {
                vec![RelevantChange {
                    path: RelativePath::new("extensions/example/src/lib.rs"),
                    revision: InputRevision(1),
                }]
            } else if let Some(revision) = self.0.pending_change.take() {
                vec![RelevantChange {
                    path: RelativePath::new("extensions/example/src/lib.rs"),
                    revision,
                }]
            } else {
                Vec::new()
            })
        }
    }

    struct ForegroundBuilder(Rc<ForegroundState>);

    impl SupervisedBuildPort for ForegroundBuilder {
        fn start(
            &self,
            request: BuildRequest,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<BuildHandle, BuildError> {
            self.0.push("build_start");
            if self.0.failure == ForegroundFailure::Build {
                return Err(BuildError::SpawnFailed {
                    revision: request.revision,
                });
            }
            if self.0.failure == ForegroundFailure::Cancellation {
                self.0.cancellation.cancel();
            }
            Ok(BuildHandle::new_for_adapter_with_state(
                request.revision,
                || {},
            ))
        }

        fn wait(
            &self,
            handle: &mut BuildHandle,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<BuildOutcome, BuildError> {
            self.0.push("build_wait");
            let revision = *handle
                .adapter_state::<InputRevision>()
                .expect("foreground build revision");
            if self.0.failure == ForegroundFailure::CancelledDuringBuildWait {
                self.0.cancellation.cancel();
                return Err(BuildError::Cancelled { revision });
            }
            Ok(BuildOutcome {
                build_id: build_id(revision, 0x22),
                artifact: RelativePath::new("target/debug/example"),
                exit: WatchExit::Exited { code: 0 },
                stdout_bytes: 0,
                stderr_bytes: 0,
            })
        }

        fn cancel_and_reap(&self, handle: BuildHandle) -> Result<(), BuildError> {
            self.0.push("build_cancel");
            let revision = *handle
                .adapter_state::<InputRevision>()
                .expect("cancelled foreground build revision");
            if self.0.failure == ForegroundFailure::Cancellation {
                return Err(BuildError::CleanupFailed { revision });
            }
            Ok(())
        }
    }

    struct ForegroundInstallation(Rc<ForegroundState>);

    impl StagedInstallationPort for ForegroundInstallation {
        fn stage(&self, request: StageRequest) -> Result<StagedExtension, InstallationError> {
            self.0.push("stage");
            if self.0.failure == ForegroundFailure::ChangeDuringStage
                && !self.0.change_injected.replace(true)
            {
                self.0.pending_change.set(Some(InputRevision(2)));
            }
            if self.0.failure == ForegroundFailure::Validation
                && !self
                    .0
                    .statuses
                    .borrow()
                    .contains(&WatchReason::ValidationFailed)
            {
                return Err(InstallationError::Validation(
                    CandidateValidationError::MissingExecutable {
                        build_id: request.build.build_id,
                        path: request.artifact,
                    },
                ));
            }
            let manifest: ExtensionManifest = toml::from_str(
                "name = 'example'\nversion = '0.1.0'\ncommand = ['example']\nactivation = 'eager'\n",
            )
            .expect("foreground manifest");
            let cleanup_state = Rc::clone(&self.0);
            Ok(StagedExtension::new_for_adapter(
                request,
                RelativePath::new(".tower/extension-watch/example/stage-1"),
                manifest,
                activation_tools(&["new-only"]),
                || Ok(()),
                move || {
                    cleanup_state
                        .stage_cleanups
                        .set(cleanup_state.stage_cleanups.get() + 1);
                    Ok(())
                },
            ))
        }

        fn promote(
            &self,
            staged: &StagedExtension,
        ) -> Result<PromotionEvidence, InstallationError> {
            self.0.push("promote");
            if self.0.failure == ForegroundFailure::RollbackExpectationUnavailable {
                return Err(InstallationError::RollbackExpectationUnavailable {
                    build_id: staged.build_id,
                    path: RelativePath::new(".tower/extensions/example.rollback"),
                });
            }
            staged.disarm_cleanup();
            Ok(PromotionEvidence {
                staged: staged.build_id,
                stage: staged.stage.clone(),
                active: staged.build_id,
                location: RelativePath::new(".tower/extensions/example"),
                rollback: (!matches!(
                    self.0.failure,
                    ForegroundFailure::Restart | ForegroundFailure::Verification
                ))
                .then(|| RollbackCandidate {
                    build_id: build_id(InputRevision(0), 0x11),
                    location: RelativePath::new(".tower/extensions/example.rollback"),
                    tools: activation_tools(&["old-only"]),
                }),
            })
        }

        fn restore(
            &self,
            rollback: &RollbackCandidate,
        ) -> Result<RestoreEvidence, InstallationError> {
            self.0.push("restore");
            Ok(RestoreEvidence {
                restored: rollback.build_id,
                retained: build_id(InputRevision(1), 0x22),
            })
        }

        fn discard_uncommitted(&self, _staged: StagedExtension) -> Result<(), InstallationError> {
            self.0.push("discard");
            Ok(())
        }
    }

    struct ForegroundDaemon(Rc<ForegroundState>);

    impl WorkspaceDaemonPort for ForegroundDaemon {
        fn status(&self) -> Result<DaemonEvidence, DaemonControlError> {
            self.0.push("guard");
            if self.0.failure == ForegroundFailure::ChangeDuringGuard
                && !self.0.change_injected.replace(true)
            {
                self.0.pending_change.set(Some(InputRevision(2)));
            }
            if self.0.failure == ForegroundFailure::Daemon {
                return Err(DaemonControlError::StatusFailed {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::Status,
                });
            }
            Ok(DaemonEvidence {
                project: "workspace-project".into(),
                generation: 1,
                ready: true,
                other_clients: usize::from(matches!(
                    self.0.failure,
                    ForegroundFailure::Deferral | ForegroundFailure::DeferralWithQueuedChange
                )),
                active_dispatches: 0,
                tools: None,
            })
        }

        fn shutdown(&self) -> Result<(), DaemonControlError> {
            self.0.push("shutdown");
            if self.0.failure == ForegroundFailure::Shutdown {
                return Err(DaemonControlError::ShutdownFailed {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::Shutdown,
                });
            }
            Ok(())
        }

        fn spawn(&self) -> Result<DaemonProcess, DaemonControlError> {
            self.0.push("spawn");
            if self.0.failure == ForegroundFailure::Restart {
                return Err(DaemonControlError::SpawnFailed {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::Spawn,
                });
            }
            Ok(DaemonProcess::new_for_adapter(|| {}))
        }

        fn wait_ready(
            &self,
            process: &mut DaemonProcess,
            expectation: &RestartExpectation,
            _cancellation: &dyn CancellationSignal,
        ) -> Result<DaemonEvidence, DaemonControlError> {
            self.0.push("wait_ready");
            self.0.expectations.borrow_mut().push(expectation.clone());
            let candidate = RestartExpectation {
                project: "workspace-project".into(),
                extension: ExtensionId::new("example"),
                tools: activation_tools(&["new-only"]),
                deadline: None,
            };
            let recovery = RestartExpectation {
                project: "workspace-project".into(),
                extension: ExtensionId::new("example"),
                tools: activation_tools(&["old-only"]),
                deadline: None,
            };
            let wait_number = self.0.expectations.borrow().len();
            let expected = if wait_number == 1 {
                &candidate
            } else {
                &recovery
            };
            if expectation != expected {
                return Err(DaemonControlError::ToolMismatch {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::WaitReady,
                    expected: expected.tools.clone(),
                    actual: expectation.tools.clone(),
                });
            }
            if self.0.failure == ForegroundFailure::Verification {
                return Err(DaemonControlError::Cancelled {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::WaitReady,
                });
            }
            if self.0.failure == ForegroundFailure::Recovery && wait_number == 2 {
                return Err(DaemonControlError::WaitFailed {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::WaitReady,
                });
            }
            if self.0.failure == ForegroundFailure::None && wait_number == 1 {
                return Err(DaemonControlError::ToolMismatch {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::WaitReady,
                    expected: candidate.tools.clone(),
                    actual: activation_tools(&["old-only"]),
                });
            }
            if matches!(
                self.0.failure,
                ForegroundFailure::Recovery | ForegroundFailure::RetryLimitReached
            ) && wait_number == 1
            {
                return Err(DaemonControlError::ToolMismatch {
                    project: "workspace-project".into(),
                    operation: DaemonOperation::WaitReady,
                    expected: candidate.tools.clone(),
                    actual: activation_tools(&["wrong-tool"]),
                });
            }
            let evidence = DaemonEvidence {
                project: "workspace-project".into(),
                generation: u64::try_from(wait_number + 1).expect("bounded foreground wait count"),
                ready: true,
                other_clients: 0,
                active_dispatches: 0,
                tools: Some(expected.tools.clone()),
            };
            process.disarm_cleanup();
            self.0.handoffs.borrow_mut().push(evidence.clone());
            Ok(evidence)
        }
    }

    struct ForegroundClock(Rc<ForegroundState>);

    impl MonotonicClockPort for ForegroundClock {
        fn now(&self) -> MonotonicMillis {
            let now = self.0.clock.get();
            let increment = if self.0.failure == ForegroundFailure::GuardExpired {
                501
            } else {
                1
            };
            self.0.clock.set(now.saturating_add(increment));
            self.0.clock_reads.borrow_mut().push(now);
            MonotonicMillis(now)
        }
    }

    struct ForegroundStatus(Rc<ForegroundState>);

    impl WatchStatusSink for ForegroundStatus {
        fn emit(&mut self, event: SafeWatchStatus) -> Result<(), DiagnosticError> {
            if self.0.failure == ForegroundFailure::Diagnostics {
                return Err(DiagnosticError::WriteFailed);
            }
            self.0.push("status");
            self.0.statuses.borrow_mut().push(event.reason);
            if matches!(
                event.reason,
                WatchReason::Activated | WatchReason::Recovered
            ) {
                self.0.cancellation.cancel();
            }
            Ok(())
        }
    }

    fn foreground_policy(failure: ForegroundFailure) -> ExtensionWatchConfig {
        ExtensionWatchConfig {
            dedicated_workspace: true,
            grouping_interval_ms: u64::from(failure != ForegroundFailure::Transition),
            restart_attempt_limit: if failure == ForegroundFailure::RetryLimitReached {
                1
            } else {
                3
            },
        }
    }

    #[allow(clippy::result_large_err)]
    fn run_foreground_scenario(
        failure: ForegroundFailure,
    ) -> (
        Result<super::WatchSessionSummary, ExtensionWatchError>,
        Rc<ForegroundState>,
    ) {
        let fixture = Fixture::new();
        let state = ForegroundState::new(failure);
        let mut adapter = ExtensionWatchAdapter::new(
            ForegroundWatcher(Rc::clone(&state)),
            ForegroundBuilder(Rc::clone(&state)),
            ForegroundInstallation(Rc::clone(&state)),
            ForegroundDaemon(Rc::clone(&state)),
            ForegroundClock(Rc::clone(&state)),
        );
        let mut status = ForegroundStatus(Rc::clone(&state));
        let result = run_watch_extension(
            &mut adapter,
            fixture.args,
            foreground_policy(failure),
            state.cancellation.as_ref(),
            &mut status,
        );
        (result, state)
    }

    #[test]
    fn watch_shutdown_waits_for_workspace_ownership_release() {
        struct CancelOnSecondPoll(AtomicBool);
        impl CancellationSignal for CancelOnSecondPoll {
            fn is_cancelled(&self) -> bool {
                self.0.swap(true, Ordering::SeqCst)
            }
        }

        let (fixture, owner) = ControlledDaemonFixture::start_owned(true);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let bridge = WorkspaceDaemonAdapter::new(
            runtime.handle().clone(),
            fixture.workspace_root.clone(),
            None,
            SessionClock::new(),
        );
        let cancellation = CancelOnSecondPoll(AtomicBool::new(false));
        assert!(matches!(
            bridge.shutdown_and_wait(&cancellation),
            Err(DaemonControlError::Cancelled {
                operation: DaemonOperation::Shutdown,
                ..
            })
        ));
        assert_eq!(fixture.events(), ["shutdown"]);
        drop(owner);
    }

    #[test]
    fn foreground_session_drives_effects_in_reducer_order() {
        let (result, state) = run_foreground_scenario(ForegroundFailure::None);
        let summary = match result {
            Ok(summary) => summary,
            Err(error) => panic!("foreground recovery session must succeed: {error:?}"),
        };

        assert_eq!(
            state.trace.borrow().as_slice(),
            [
                "status",
                "subscribe",
                "scan",
                "drain",
                "status",
                "status",
                "drain",
                "build_start",
                "build_wait",
                "drain",
                "status",
                "status",
                "drain",
                "stage",
                "drain",
                "status",
                "guard",
                "drain",
                "status",
                "drain",
                "guard",
                "drain",
                "status",
                "drain",
                "promote",
                "status",
                "shutdown",
                "status",
                "status",
                "spawn",
                "status",
                "wait_ready",
                "status",
                "restore",
                "status",
                "spawn",
                "status",
                "wait_ready",
                "status",
                "status",
            ]
        );
        assert_eq!(
            *state.expectations.borrow(),
            [
                RestartExpectation {
                    project: "workspace-project".into(),
                    extension: ExtensionId::new("example"),
                    tools: activation_tools(&["new-only"]),
                    deadline: None,
                },
                RestartExpectation {
                    project: "workspace-project".into(),
                    extension: ExtensionId::new("example"),
                    tools: activation_tools(&["old-only"]),
                    deadline: None,
                },
            ]
        );
        assert_eq!(
            state.handoffs.borrow().as_slice(),
            [DaemonEvidence {
                project: "workspace-project".into(),
                generation: 3,
                ready: true,
                other_clients: 0,
                active_dispatches: 0,
                tools: Some(activation_tools(&["old-only"])),
            },]
        );
        assert_eq!(
            state.statuses.borrow().as_slice(),
            [
                WatchReason::Started,
                WatchReason::ChangeGrouped,
                WatchReason::BuildStarted,
                WatchReason::BuildSucceeded,
                WatchReason::ValidationStarted,
                WatchReason::Validated,
                WatchReason::GuardChecked,
                WatchReason::GuardChecked,
                WatchReason::Promoted,
                WatchReason::ReconnectRequired,
                WatchReason::RestartStarted,
                WatchReason::VerificationStarted,
                WatchReason::RollbackStarted,
                WatchReason::RecoveryStarted,
                WatchReason::VerificationStarted,
                WatchReason::Recovered,
                WatchReason::Cancelled,
            ]
        );
        assert_eq!(summary.extension, ExtensionId::new("example"));
        assert_eq!(summary.final_phase, WatchPhase::Cancelled);
        assert_eq!(summary.latest_revision, InputRevision(1));
        assert_eq!(
            summary.verified_build,
            Some(build_id(InputRevision(0), 0x11))
        );
        assert_eq!(summary.restart_attempts, 2);

        let clock_reads = state.clock_reads.borrow();
        assert!(clock_reads.len() >= 2);
        assert!(clock_reads.windows(2).all(|pair| pair[0] <= pair[1]));

        let (result, state) = run_foreground_scenario(ForegroundFailure::ChangeDuringGrouping);
        let summary = result.expect("a change before the deadline joins the current group");
        assert_eq!(summary.latest_revision, InputRevision(2));
        assert_eq!(
            state
                .trace
                .borrow()
                .iter()
                .filter(|entry| **entry == "build_start")
                .count(),
            1
        );

        let session_clock = SessionClock::new();
        let first = session_clock.now();
        let second = session_clock.now();
        assert!(first <= second);

        for (failure, blocking_effect) in [
            (ForegroundFailure::ChangeDuringStage, "stage"),
            (ForegroundFailure::ChangeDuringGuard, "guard"),
        ] {
            let (result, state) = run_foreground_scenario(failure);
            let summary = result.expect("a stale blocking-effect result starts the latest pass");
            assert_eq!(summary.latest_revision, InputRevision(2));
            let trace = state.trace.borrow();
            let effect = trace
                .iter()
                .position(|entry| *entry == blocking_effect)
                .expect("blocking effect is traced");
            assert_eq!(trace.get(effect + 1), Some(&"drain"));
            assert!(state.statuses.borrow().contains(&WatchReason::StaleBuild));
            assert!(
                trace
                    .iter()
                    .skip(effect + 1)
                    .any(|entry| *entry == "discard")
            );
        }

        let (result, state) = run_foreground_scenario(ForegroundFailure::Deferral);
        let summary = result.expect("manual activation deferral is successful");
        assert_eq!(summary.final_phase, WatchPhase::Deferred);
        assert_eq!(state.stage_cleanups.get(), 0);
        assert!(!state.trace.borrow().contains(&"promote"));

        let (result, state) = run_foreground_scenario(ForegroundFailure::DeferralWithQueuedChange);
        let summary = result.expect("deferral completes before polling a queued change");
        assert_eq!(summary.final_phase, WatchPhase::Deferred);
        assert_eq!(state.stage_cleanups.get(), 0);

        let (result, state) = run_foreground_scenario(ForegroundFailure::CancelledDuringBuildWait);
        let summary = result.expect("a cancelled build is reaped before clean acknowledgement");
        assert_eq!(summary.final_phase, WatchPhase::Cancelled);
        assert!(state.trace.borrow().contains(&"build_cancel"));

        let fixture = ControlledDaemonFixture::start(true);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("controlled production bridge runtime");
        let clock = SessionClock::new();
        let bridge = WorkspaceDaemonAdapter::new(
            runtime.handle().clone(),
            fixture.workspace_root.clone(),
            None,
            clock.clone(),
        );
        let guard = bridge.status().expect("controlled guard status");
        assert_eq!(guard.generation, 41);
        assert_eq!(guard.tools, None);
        assert_eq!((guard.other_clients, guard.active_dispatches), (2, 1));
        bridge.shutdown().expect("controlled shutdown");
        let mut first = bridge.spawn().expect("first opaque child");
        wait_for_file(&fixture.workspace_root.join(".tower/spawn-count"));
        first
            .adapter_state_mut::<WorkspaceDaemonProcessState>()
            .expect("first process is bound to its opaque handle")
            .child
            .as_mut()
            .expect("first controlled child")
            .terminate_and_reap();
        let mut replacement = bridge.spawn().expect("replacement opaque child");
        let expectation = RestartExpectation {
            project: "workspace-project".to_owned(),
            extension: ExtensionId::new("example"),
            tools: activation_tools(&["new-only"]),
            deadline: Some(MonotonicMillis(clock.now().0.saturating_add(2_000))),
        };
        let handoff = bridge
            .wait_ready(&mut replacement, &expectation, &NeverCancelled)
            .expect("the supplied live child is verified instead of the earlier exited child");
        assert_eq!(handoff.generation, 42);
        assert_eq!(handoff.tools, Some(activation_tools(&["new-only"])));
        drop(first);
        assert_eq!(
            fixture
                .events()
                .iter()
                .filter(|event| **event == "shutdown")
                .count(),
            1
        );
        assert_eq!(
            fixture
                .events()
                .iter()
                .filter(|event| **event == "tools/list")
                .count(),
            1
        );

        let cancelled = ToggleCancellation::default();
        cancelled.cancel();
        let mut cancelled_process = bridge.spawn().expect("controlled cancellation child");
        assert!(matches!(
            bridge.wait_ready(&mut cancelled_process, &expectation, &cancelled),
            Err(DaemonControlError::Cancelled {
                operation: DaemonOperation::WaitReady,
                ..
            })
        ));
        let mut expired_process = bridge.spawn().expect("controlled deadline child");
        let expired = RestartExpectation {
            deadline: Some(clock.now()),
            ..expectation.clone()
        };
        assert!(matches!(
            bridge.wait_ready(&mut expired_process, &expired, &NeverCancelled),
            Err(DaemonControlError::WaitFailed {
                operation: DaemonOperation::WaitReady,
                ..
            })
        ));

        let predecessor = ControlledDaemonFixture::start(false);
        let predecessor_bridge = WorkspaceDaemonAdapter::new(
            runtime.handle().clone(),
            predecessor.workspace_root.clone(),
            None,
            SessionClock::new(),
        );
        predecessor_bridge
            .status()
            .expect("observe predecessor generation");
        predecessor_bridge
            .shutdown()
            .expect("controlled predecessor shutdown");
        let mut exited = predecessor_bridge.spawn().expect("exited opaque child");
        wait_for_file(&predecessor.workspace_root.join(".tower/spawn-count"));
        exited
            .adapter_state_mut::<WorkspaceDaemonProcessState>()
            .expect("predecessor process is bound to its opaque handle")
            .child
            .as_mut()
            .expect("predecessor controlled child")
            .terminate_and_reap();
        let mut unrelated = predecessor_bridge.spawn().expect("live opaque child");
        let same_generation = predecessor_bridge.wait_ready(
            &mut unrelated,
            &RestartExpectation {
                deadline: None,
                ..expectation
            },
            &NeverCancelled,
        );
        assert!(matches!(
            same_generation,
            Err(DaemonControlError::StatusFailed {
                operation: DaemonOperation::WaitReady,
                ..
            })
        ));
        drop(exited);
    }

    #[test]
    fn cancellation_during_mcp_verification_reaps_the_unverified_child() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        for method in ["initialize", "tools/list"] {
            let fixture = ControlledDaemonFixture::start(true);
            let signal = Arc::new(ToggleCancellation::default());
            fixture.state.lock().unwrap().stall = Some((method, signal.clone()));
            let bridge = WorkspaceDaemonAdapter::new(
                runtime.handle().clone(),
                fixture.workspace_root.clone(),
                None,
                SessionClock::new(),
            );
            bridge.status().unwrap();
            bridge.shutdown().unwrap();
            let mut child = bridge.spawn().unwrap();
            let pid = fixture.workspace_root.join(".tower/first-child-pid");
            wait_for_file(&fixture.workspace_root.join(".tower/spawn-count"));
            let expectation = RestartExpectation {
                project: "workspace-project".to_owned(),
                extension: ExtensionId::new("example"),
                tools: activation_tools(&["new-only"]),
                deadline: None,
            };
            assert!(
                matches!(
                    bridge.wait_ready(&mut child, &expectation, signal.as_ref()),
                    Err(DaemonControlError::Cancelled {
                        operation: DaemonOperation::WaitReady,
                        ..
                    })
                ),
                "stalled {method}"
            );
            assert_recorded_process_is_dead(&pid);
        }
    }

    #[test]
    fn foreground_session_preserves_typed_component_failures() {
        let (result, _) = run_foreground_scenario(ForegroundFailure::Transition);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Transition(
                WatchTransitionError::InvalidPolicy {
                    field: "grouping_interval_ms",
                    value: 0,
                }
            ))
        ));

        let (result, _) = run_foreground_scenario(ForegroundFailure::Subscription);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Subscription(
                ChangeSubscriptionError::SubscribeFailed { path: None, .. }
            ))
        ));

        let (result, _) = run_foreground_scenario(ForegroundFailure::Build);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Build(BuildError::SpawnFailed {
                revision: InputRevision(1),
            }))
        ));

        let (result, state) = run_foreground_scenario(ForegroundFailure::Validation);
        let summary = result.expect("candidate validation failure remains watchable");
        assert_eq!(summary.final_phase, WatchPhase::Cancelled);
        assert!(
            state
                .statuses
                .borrow()
                .contains(&WatchReason::ValidationFailed)
        );
        assert_eq!(
            state
                .trace
                .borrow()
                .iter()
                .filter(|operation| **operation == "build_start")
                .count(),
            2
        );

        let (result, state) =
            run_foreground_scenario(ForegroundFailure::RollbackExpectationUnavailable);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Installation(
                InstallationError::RollbackExpectationUnavailable {
                    build_id: BuildId {
                        revision: InputRevision(1),
                        ..
                    },
                    ..
                }
            ))
        ));
        assert!(
            state
                .statuses
                .borrow()
                .contains(&WatchReason::PromotionFailed)
        );
        assert_eq!(
            state
                .trace
                .borrow()
                .iter()
                .filter(|operation| matches!(operation, &&"shutdown" | &&"spawn"))
                .count(),
            0
        );

        let (result, _) = run_foreground_scenario(ForegroundFailure::Daemon);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Daemon(
                DaemonControlError::StatusFailed {
                    operation: DaemonOperation::Status,
                    ..
                }
            ))
        ));

        // Every T018 failure is injected at its port boundary and must retain its
        // typed payload through the orchestration sum rather than being collapsed.
        for failure in [
            ForegroundFailure::GuardExpired,
            ForegroundFailure::Shutdown,
            ForegroundFailure::Restart,
            ForegroundFailure::Verification,
            ForegroundFailure::Recovery,
            ForegroundFailure::RetryLimitReached,
        ] {
            let (result, _) = run_foreground_scenario(failure);
            match (failure, result) {
                (
                    ForegroundFailure::GuardExpired,
                    Err(ExtensionWatchError::Activation(ActivationError::GuardExpired {
                        age_ms: 501,
                        max_age_ms: 500,
                    })),
                ) => {}
                (
                    ForegroundFailure::Shutdown,
                    Err(ExtensionWatchError::Activation(ActivationError::Shutdown(
                        DaemonControlError::ShutdownFailed {
                            project,
                            operation: DaemonOperation::Shutdown,
                        },
                    ))),
                ) if project == "workspace-project" => {}
                (
                    ForegroundFailure::Restart,
                    Err(ExtensionWatchError::Activation(ActivationError::Restart(
                        DaemonControlError::SpawnFailed {
                            project,
                            operation: DaemonOperation::Spawn,
                        },
                    ))),
                ) if project == "workspace-project" => {}
                (
                    ForegroundFailure::Verification,
                    Err(ExtensionWatchError::Activation(ActivationError::Verification(
                        DaemonControlError::Cancelled {
                            project,
                            operation: DaemonOperation::WaitReady,
                        },
                    ))),
                ) if project == "workspace-project" => {}
                (
                    ForegroundFailure::Recovery,
                    Err(ExtensionWatchError::Activation(ActivationError::Recovery {
                        candidate:
                            BuildId {
                                revision: InputRevision(1),
                                ..
                            },
                        rollback:
                            BuildId {
                                revision: InputRevision(0),
                                ..
                            },
                        attempts: 2,
                        location,
                    })),
                ) if location == RelativePath::new(".tower/extensions/example.rollback") => {}
                (
                    ForegroundFailure::RetryLimitReached,
                    Err(ExtensionWatchError::Activation(ActivationError::RetryLimitReached {
                        attempts: 1,
                        limit,
                    })),
                ) if limit.get() == 1 => {}
                (failure, other) => {
                    panic!(
                        "{failure:?} must preserve its exact typed activation failure, got {other:?}"
                    );
                }
            }
        }

        let (result, _) = run_foreground_scenario(ForegroundFailure::Diagnostics);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Diagnostics(
                DiagnosticError::WriteFailed
            ))
        ));

        let (result, _) = run_foreground_scenario(ForegroundFailure::Cancellation);
        assert!(matches!(
            result,
            Err(ExtensionWatchError::Cancellation(
                CancellationError::BuildCleanup(BuildError::CleanupFailed {
                    revision: InputRevision(1),
                })
            ))
        ));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("controlled daemon bridge runtime");
        let root = tempfile::tempdir().expect("controlled daemon bridge workspace");
        let bridge = WorkspaceDaemonAdapter::new(
            runtime.handle().clone(),
            root.path().join("workspace-project"),
            None,
            SessionClock::new(),
        );
        let identity = || crate::adapters::config::ProjectIdentity {
            id: crate::adapters::config::ProjectId::new("workspace-project".to_owned())
                .expect("valid project id"),
            name: "workspace-project".to_owned(),
        };
        let operation = DaemonOperation::WaitReady;
        let io = || std::io::Error::other("controlled transport failure");
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::Connect {
                    project: identity(),
                    source: io(),
                },
                operation,
                false,
            ),
            DaemonControlError::ConnectFailed { project, operation: DaemonOperation::WaitReady }
                if project == "workspace-project"
        ));
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::Protocol {
                    project: identity(),
                    operation: "wait_ready".to_owned(),
                },
                operation,
                false,
            ),
            DaemonControlError::ProtocolFailed {
                operation: DaemonOperation::WaitReady,
                ..
            }
        ));
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::ProcessStart {
                    project: identity(),
                    source: io(),
                },
                DaemonOperation::Spawn,
                false,
            ),
            DaemonControlError::SpawnFailed {
                operation: DaemonOperation::Spawn,
                ..
            }
        ));
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::Wait {
                    project: identity(),
                    source: io(),
                },
                operation,
                false,
            ),
            DaemonControlError::WaitFailed {
                operation: DaemonOperation::WaitReady,
                ..
            }
        ));
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::Status {
                    project: identity(),
                    reason: "controlled".to_owned(),
                },
                operation,
                false,
            ),
            DaemonControlError::StatusFailed {
                operation: DaemonOperation::WaitReady,
                ..
            }
        ));
        let expected = activation_tools(&["new-only"]);
        let actual = activation_tools(&["old-only"]);
        assert_eq!(
            bridge.map_error(
                WorkspaceDaemonClientError::ToolMismatch {
                    project: identity(),
                    expected: expected.clone(),
                    actual: actual.clone(),
                },
                operation,
                false,
            ),
            DaemonControlError::ToolMismatch {
                project: "workspace-project".to_owned(),
                operation,
                expected,
                actual,
            }
        );
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::Cancelled {
                    project: identity(),
                    operation: "shutdown".to_owned(),
                },
                DaemonOperation::Shutdown,
                true,
            ),
            DaemonControlError::Cancelled {
                operation: DaemonOperation::Shutdown,
                ..
            }
        ));
        assert!(matches!(
            bridge.map_error(
                WorkspaceDaemonClientError::Connect {
                    project: identity(),
                    source: io(),
                },
                DaemonOperation::Shutdown,
                true,
            ),
            DaemonControlError::ShutdownFailed {
                operation: DaemonOperation::Shutdown,
                ..
            }
        ));
    }
}
