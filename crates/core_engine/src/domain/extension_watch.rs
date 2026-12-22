use std::num::NonZeroU32;

use super::{ContentHash, ExtensionId, RelativePath};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InputRevision(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct BuildId {
    pub revision: InputRevision,
    pub digest: ContentHash,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MonotonicMillis(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchPolicy {
    pub grouping_interval_ms: u64,
    pub restart_attempt_limit: NonZeroU32,
    pub final_guard_max_age_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GuardSnapshot {
    pub dedicated_workspace: bool,
    pub daemon_ready: bool,
    pub other_clients: usize,
    pub active_dispatches: usize,
    pub checked_at: MonotonicMillis,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchSession {
    phase: WatchPhase,
    labels: WatchStatusEvent,
    started: bool,
    revision: InputRevision,
    build_revision: Option<InputRevision>,
    group_deadline: Option<MonotonicMillis>,
    rebuild_pending: bool,
    staged_build: Option<BuildId>,
    active_build: Option<BuildId>,
    rollback_build: Option<BuildId>,
    verified_build: Option<BuildId>,
    last_launch: Option<BuildId>,
    restart_budget: RestartBudget,
    reconnect_emitted: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchPhase {
    Starting,
    Watching,
    Grouping,
    Building,
    Validating,
    CheckingGuard,
    CheckingFinalGuard,
    Deferred,
    Promoting,
    Activating,
    Restarting,
    Verifying,
    RollingBack,
    Recovering,
    Cancelling,
    Cancelled,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEvent {
    Started {
        labels: WatchStatusEvent,
    },
    InputsReady {
        at: MonotonicMillis,
    },
    Changed {
        at: MonotonicMillis,
    },
    GroupElapsed {
        at: MonotonicMillis,
    },
    Built {
        build_id: BuildId,
    },
    BuildFailed {
        revision: InputRevision,
        exit: WatchExit,
    },
    Validated {
        build_id: BuildId,
    },
    ValidationFailed {
        build_id: BuildId,
    },
    GuardChecked {
        snapshot: GuardSnapshot,
        now: MonotonicMillis,
    },
    Promoted {
        active: BuildId,
        rollback: Option<BuildId>,
    },
    PromotionFailed {
        build_id: BuildId,
    },
    ShutdownCompleted,
    LaunchStarted {
        build_id: BuildId,
        attempts: u32,
    },
    VerificationStarted {
        build_id: BuildId,
    },
    RestoreStarted {
        rollback: BuildId,
    },
    Activated {
        build_id: BuildId,
        attempts: u32,
    },
    Recovered {
        failed: BuildId,
        restored: BuildId,
        attempts: u32,
    },
    ActivationFailed {
        reason: WatchReason,
        attempts: u32,
        location: Option<RelativePath>,
    },
    Superseded,
    CancelRequested,
    CancellationAcknowledged,
}

// `Emit` deliberately carries the complete public status contract.  Boxing it
// would change the frozen effect shape, so this enum is allowed to be large.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchEffect {
    Subscribe,
    ScanInputs,
    DrainThroughBarrier,
    ScheduleGroup {
        deadline: MonotonicMillis,
    },
    Build {
        revision: InputRevision,
    },
    Stage {
        build_id: BuildId,
    },
    Discard {
        build_id: BuildId,
    },
    CheckGuard,
    CheckFinalGuard,
    ActivationDeferred {
        reasons: Vec<ActivationDeferralReason>,
        build_id: BuildId,
    },
    Promote {
        build_id: BuildId,
    },
    ActivateAndVerify {
        build_id: BuildId,
    },
    Emit {
        event: WatchStatusEvent,
    },
    CancelOutstanding,
    Stop,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivationDeferralReason {
    NotDedicated,
    DaemonNotReady,
    OtherClients { count: usize },
    ActiveDispatches { count: usize },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchSeverity {
    Info,
    Warning,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchReason {
    Started,
    ChangeGrouped,
    BuildQueued,
    BuildStarted,
    BuildSucceeded,
    BuildFailed,
    StaleBuild,
    ValidationStarted,
    Validated,
    ValidationFailed,
    GuardChecked,
    NotDedicated,
    DaemonNotReady,
    OtherClients,
    ActiveDispatches,
    GuardExpired,
    Promoted,
    PromotionFailed,
    ShutdownFailed,
    ReconnectRequired,
    RestartStarted,
    RestartFailed,
    VerificationStarted,
    VerificationFailed,
    Activated,
    RollbackStarted,
    RecoveryStarted,
    Recovered,
    RecoveryFailed,
    RetryLimitReached,
    Cancelled,
    TerminalFailure,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchExit {
    Exited { code: i32 },
    Signalled,
    OtherFailure,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchStatusEvent {
    pub workspace: String,
    pub extension: ExtensionId,
    pub daemon_target: String,
    pub watched: Vec<RelativePath>,
    pub ignored: Vec<RelativePath>,
    pub executable_basename: String,
    pub argument_labels: Vec<String>,
    pub phase: WatchPhase,
    pub severity: WatchSeverity,
    pub reason: WatchReason,
    pub revision: InputRevision,
    pub build_id: Option<BuildId>,
    pub exit: Option<WatchExit>,
    pub other_clients: usize,
    pub active_dispatches: usize,
    pub attempts: u32,
    pub limit: NonZeroU32,
    pub recovery_location: Option<RelativePath>,
    pub reconnect_required: bool,
}

// `InvalidTransition` retains the rejected public event for contextual errors.
// The frozen API returns this error by value, so keep the shape unboxed.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchTransitionError {
    InvalidPolicy {
        field: &'static str,
        value: u64,
    },
    RevisionOverflow,
    InvalidTransition {
        phase: WatchPhase,
        event: WatchEvent,
    },
    StaleBuild {
        build_revision: InputRevision,
        latest_revision: InputRevision,
    },
    GuardExpired {
        age_ms: u64,
        max_age_ms: u64,
    },
    RetryLimitReached {
        attempts: u32,
        limit: NonZeroU32,
    },
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestartBudget {
    attempts: u32,
    limit: NonZeroU32,
}

impl RestartBudget {
    pub fn new(limit: NonZeroU32) -> Self {
        Self { attempts: 0, limit }
    }

    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    pub fn limit(&self) -> NonZeroU32 {
        self.limit
    }

    #[allow(clippy::result_large_err)]
    pub fn charge(&mut self) -> Result<u32, WatchTransitionError> {
        if self.attempts >= self.limit.get() {
            return Err(WatchTransitionError::RetryLimitReached {
                attempts: self.attempts,
                limit: self.limit,
            });
        }
        self.attempts += 1;
        Ok(self.attempts)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExtensionWatchReducer {
    state: WatchSession,
    policy: WatchPolicy,
}

impl ExtensionWatchReducer {
    #[allow(clippy::result_large_err)]
    pub fn new(policy: WatchPolicy) -> Result<Self, WatchTransitionError> {
        if policy.grouping_interval_ms == 0 {
            return Err(WatchTransitionError::InvalidPolicy {
                field: "grouping_interval_ms",
                value: 0,
            });
        }
        if policy.final_guard_max_age_ms == 0 {
            return Err(WatchTransitionError::InvalidPolicy {
                field: "final_guard_max_age_ms",
                value: 0,
            });
        }

        Ok(Self {
            state: WatchSession {
                phase: WatchPhase::Starting,
                labels: WatchStatusEvent {
                    workspace: String::new(),
                    extension: ExtensionId::new(""),
                    daemon_target: String::new(),
                    watched: Vec::new(),
                    ignored: Vec::new(),
                    executable_basename: String::new(),
                    argument_labels: Vec::new(),
                    phase: WatchPhase::Starting,
                    severity: WatchSeverity::Info,
                    reason: WatchReason::Started,
                    revision: InputRevision(0),
                    build_id: None,
                    exit: None,
                    other_clients: 0,
                    active_dispatches: 0,
                    attempts: 0,
                    limit: policy.restart_attempt_limit,
                    recovery_location: None,
                    reconnect_required: false,
                },
                started: false,
                revision: InputRevision(0),
                build_revision: None,
                group_deadline: None,
                rebuild_pending: false,
                staged_build: None,
                active_build: None,
                rollback_build: None,
                verified_build: None,
                last_launch: None,
                restart_budget: RestartBudget::new(policy.restart_attempt_limit),
                reconnect_emitted: false,
            },
            policy,
        })
    }

    pub fn state(&self) -> &WatchSession {
        &self.state
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> WatchPhase {
        self.state.phase
    }

    pub(crate) fn verified_build(&self) -> Option<BuildId> {
        self.state.verified_build
    }

    pub(crate) fn rollback_build(&self) -> Option<BuildId> {
        self.state.rollback_build
    }

    #[allow(clippy::result_large_err)]
    pub fn apply(&mut self, event: WatchEvent) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        if self.state.phase == WatchPhase::Cancelled {
            return Err(WatchTransitionError::Cancelled);
        }

        let previous = self.state.clone();
        match self.apply_inner(event) {
            Ok(effects) => Ok(effects),
            Err(error) => {
                self.state = previous;
                Err(error)
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn apply_inner(&mut self, event: WatchEvent) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        let phase = self.state.phase;
        if matches!(event, WatchEvent::Changed { .. }) {
            self.increment_revision()?;
        }
        match (phase, event.clone()) {
            (WatchPhase::Starting, WatchEvent::Started { labels }) if !self.state.started => {
                self.state.labels = labels;
                self.state.started = true;
                Ok(vec![
                    self.emit(
                        WatchPhase::Starting,
                        WatchSeverity::Info,
                        WatchReason::Started,
                        InputRevision(0),
                        None,
                        0,
                    ),
                    WatchEffect::Subscribe,
                    WatchEffect::ScanInputs,
                    WatchEffect::DrainThroughBarrier,
                ])
            }
            (WatchPhase::Starting, WatchEvent::InputsReady { at }) if self.state.started => {
                Ok(self.schedule_group(at))
            }
            (WatchPhase::Starting, WatchEvent::Changed { .. }) if self.state.started => {
                Ok(Vec::new())
            }
            (WatchPhase::Watching, WatchEvent::Changed { at }) => Ok(self.schedule_group(at)),
            (WatchPhase::Grouping, WatchEvent::Changed { .. }) => Ok(Vec::new()),
            (WatchPhase::Grouping, WatchEvent::GroupElapsed { at }) => {
                let Some(deadline) = self.state.group_deadline else {
                    return self.invalid(phase, event);
                };
                if at < deadline {
                    return self.invalid(phase, event);
                }
                Ok(self.begin_latest_pass())
            }
            (
                WatchPhase::Building
                | WatchPhase::Validating
                | WatchPhase::CheckingGuard
                | WatchPhase::CheckingFinalGuard
                | WatchPhase::Promoting
                | WatchPhase::Activating
                | WatchPhase::Restarting
                | WatchPhase::Verifying
                | WatchPhase::RollingBack
                | WatchPhase::Recovering,
                WatchEvent::Changed { .. },
            ) => {
                if self.state.rebuild_pending {
                    return Ok(Vec::new());
                }
                self.state.rebuild_pending = true;
                Ok(vec![self.emit(
                    phase,
                    WatchSeverity::Info,
                    WatchReason::BuildQueued,
                    self.state.revision,
                    self.affected_build(),
                    self.state.restart_budget.attempts(),
                )])
            }
            (WatchPhase::Building, WatchEvent::Built { build_id }) => self.built(build_id, &event),
            (WatchPhase::Building, WatchEvent::BuildFailed { revision, exit }) => {
                self.build_failed(revision, exit, &event)
            }
            (WatchPhase::Validating, WatchEvent::Validated { build_id }) => {
                self.validated(build_id, &event)
            }
            (WatchPhase::Validating, WatchEvent::ValidationFailed { build_id }) => {
                self.validation_failed(build_id, &event)
            }
            (
                WatchPhase::CheckingGuard | WatchPhase::CheckingFinalGuard,
                WatchEvent::GuardChecked { snapshot, now },
            ) => self.guard_checked(phase, snapshot, now, &event),
            (WatchPhase::Promoting, WatchEvent::PromotionFailed { build_id }) => {
                self.promotion_failed(build_id, &event)
            }
            (WatchPhase::Promoting, WatchEvent::Promoted { active, rollback }) => {
                self.promoted(active, rollback, &event)
            }
            (WatchPhase::Activating, WatchEvent::ShutdownCompleted)
                if !self.state.reconnect_emitted =>
            {
                self.state.reconnect_emitted = true;
                let candidate = self.state.active_build;
                let revision = candidate.map_or(self.state.revision, |build| build.revision);
                let mut status = self.status(
                    WatchPhase::Activating,
                    WatchSeverity::Info,
                    WatchReason::ReconnectRequired,
                    revision,
                    candidate,
                    self.state.restart_budget.attempts(),
                );
                status.reconnect_required = true;
                Ok(vec![WatchEffect::Emit { event: status }])
            }
            (
                WatchPhase::Activating
                | WatchPhase::Restarting
                | WatchPhase::Verifying
                | WatchPhase::RollingBack
                | WatchPhase::Recovering,
                WatchEvent::LaunchStarted { build_id, attempts },
            ) => self.launch_started(phase, build_id, attempts, &event),
            (
                WatchPhase::Restarting | WatchPhase::Recovering,
                WatchEvent::VerificationStarted { build_id },
            ) if self.state.last_launch == Some(build_id) => {
                self.state.phase = WatchPhase::Verifying;
                Ok(vec![self.emit(
                    WatchPhase::Verifying,
                    WatchSeverity::Info,
                    WatchReason::VerificationStarted,
                    build_id.revision,
                    Some(build_id),
                    self.state.restart_budget.attempts(),
                )])
            }
            (
                WatchPhase::Restarting | WatchPhase::Verifying,
                WatchEvent::RestoreStarted { rollback },
            ) if self.state.last_launch == self.state.active_build
                && self.state.rollback_build == Some(rollback) =>
            {
                self.state.phase = WatchPhase::RollingBack;
                Ok(vec![self.emit(
                    WatchPhase::RollingBack,
                    WatchSeverity::Info,
                    WatchReason::RollbackStarted,
                    rollback.revision,
                    Some(rollback),
                    self.state.restart_budget.attempts(),
                )])
            }
            (WatchPhase::Verifying, WatchEvent::Activated { build_id, attempts })
                if self.state.active_build == Some(build_id)
                    && self.state.last_launch == Some(build_id)
                    && attempts == self.state.restart_budget.attempts() =>
            {
                Ok(self.verified(build_id, attempts, WatchReason::Activated))
            }
            (
                WatchPhase::Verifying,
                WatchEvent::Recovered {
                    failed,
                    restored,
                    attempts,
                },
            ) if self.state.active_build == Some(failed)
                && self.state.rollback_build == Some(restored)
                && self.state.last_launch == Some(restored)
                && attempts == self.state.restart_budget.attempts() =>
            {
                self.state.rollback_build = Some(restored);
                Ok(self.verified(restored, attempts, WatchReason::Recovered))
            }
            (
                WatchPhase::Activating
                | WatchPhase::Restarting
                | WatchPhase::Verifying
                | WatchPhase::RollingBack
                | WatchPhase::Recovering,
                WatchEvent::ActivationFailed {
                    reason,
                    attempts,
                    location,
                },
            ) if attempts == self.state.restart_budget.attempts() => {
                Ok(self.activation_failed(reason, attempts, location))
            }
            (
                WatchPhase::Building
                | WatchPhase::Validating
                | WatchPhase::CheckingGuard
                | WatchPhase::CheckingFinalGuard,
                WatchEvent::Superseded,
            ) if self.state.rebuild_pending => Ok(self.superseded()),
            (WatchPhase::Cancelling, WatchEvent::CancellationAcknowledged) => {
                Ok(self.cancellation_acknowledged())
            }
            (
                WatchPhase::Starting
                | WatchPhase::Watching
                | WatchPhase::Grouping
                | WatchPhase::Building
                | WatchPhase::Validating
                | WatchPhase::CheckingGuard
                | WatchPhase::CheckingFinalGuard
                | WatchPhase::Promoting
                | WatchPhase::Activating
                | WatchPhase::Restarting
                | WatchPhase::Verifying
                | WatchPhase::RollingBack
                | WatchPhase::Recovering,
                WatchEvent::CancelRequested,
            ) if self.state.started => {
                self.state.phase = WatchPhase::Cancelling;
                self.state.group_deadline = None;
                self.state.rebuild_pending = false;
                Ok(vec![WatchEffect::CancelOutstanding])
            }
            _ => self.invalid(phase, event),
        }
    }

    #[allow(clippy::result_large_err)]
    fn built(
        &mut self,
        build_id: BuildId,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        self.require_current_revision(build_id.revision, event)?;
        self.reject_stale(build_id.revision)?;
        self.state.phase = WatchPhase::Validating;
        self.state.staged_build = Some(build_id);
        Ok(vec![
            self.emit(
                WatchPhase::Validating,
                WatchSeverity::Info,
                WatchReason::BuildSucceeded,
                build_id.revision,
                Some(build_id),
                0,
            ),
            self.emit(
                WatchPhase::Validating,
                WatchSeverity::Info,
                WatchReason::ValidationStarted,
                build_id.revision,
                Some(build_id),
                0,
            ),
            WatchEffect::Stage { build_id },
        ])
    }

    #[allow(clippy::result_large_err)]
    fn build_failed(
        &mut self,
        revision: InputRevision,
        exit: WatchExit,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        self.require_current_revision(revision, event)?;
        self.state.phase = WatchPhase::Watching;
        let mut status = self.status(
            WatchPhase::Watching,
            WatchSeverity::Error,
            WatchReason::BuildFailed,
            revision,
            None,
            0,
        );
        status.exit = Some(exit);
        let mut effects = vec![WatchEffect::Emit { event: status }];
        effects.extend(self.release());
        Ok(effects)
    }

    #[allow(clippy::result_large_err)]
    fn validated(
        &mut self,
        build_id: BuildId,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        self.require_staged(build_id, event)?;
        self.reject_stale(build_id.revision)?;
        self.state.phase = WatchPhase::CheckingGuard;
        Ok(vec![
            self.emit(
                WatchPhase::CheckingGuard,
                WatchSeverity::Info,
                WatchReason::Validated,
                build_id.revision,
                Some(build_id),
                0,
            ),
            WatchEffect::CheckGuard,
        ])
    }

    #[allow(clippy::result_large_err)]
    fn validation_failed(
        &mut self,
        build_id: BuildId,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        self.require_staged(build_id, event)?;
        self.state.phase = WatchPhase::Watching;
        let mut effects = vec![self.emit(
            WatchPhase::Watching,
            WatchSeverity::Error,
            WatchReason::ValidationFailed,
            build_id.revision,
            Some(build_id),
            0,
        )];
        self.state.staged_build = None;
        effects.extend(self.release());
        Ok(effects)
    }

    #[allow(clippy::result_large_err)]
    fn promotion_failed(
        &mut self,
        build_id: BuildId,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        self.require_staged(build_id, event)?;
        self.state.phase = WatchPhase::Failed;
        Ok(vec![
            self.emit(
                WatchPhase::Failed,
                WatchSeverity::Error,
                WatchReason::PromotionFailed,
                build_id.revision,
                Some(build_id),
                0,
            ),
            WatchEffect::Stop,
        ])
    }

    #[allow(clippy::result_large_err)]
    fn promoted(
        &mut self,
        active: BuildId,
        rollback: Option<BuildId>,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        self.require_staged(active, event)?;
        self.state.phase = WatchPhase::Activating;
        self.state.active_build = Some(active);
        self.state.rollback_build = rollback;
        self.state.last_launch = None;
        self.state.reconnect_emitted = false;
        Ok(vec![
            self.emit(
                WatchPhase::Activating,
                WatchSeverity::Info,
                WatchReason::Promoted,
                active.revision,
                Some(active),
                0,
            ),
            WatchEffect::ActivateAndVerify { build_id: active },
        ])
    }

    fn activation_failed(
        &mut self,
        reason: WatchReason,
        attempts: u32,
        location: Option<RelativePath>,
    ) -> Vec<WatchEffect> {
        let build_id = self.state.last_launch.or(self.state.active_build);
        let revision = build_id.map_or(self.state.revision, |build| build.revision);
        self.state.phase = WatchPhase::Failed;
        let mut status = self.status(
            WatchPhase::Failed,
            WatchSeverity::Error,
            reason,
            revision,
            build_id,
            attempts,
        );
        status.recovery_location = location;
        vec![WatchEffect::Emit { event: status }, WatchEffect::Stop]
    }

    fn superseded(&mut self) -> Vec<WatchEffect> {
        let stale_revision = self
            .state
            .staged_build
            .map_or_else(|| self.current_revision(), |build| build.revision);
        let stale_build = self.state.staged_build;
        self.state.phase = WatchPhase::Watching;
        let mut effects = vec![self.emit(
            WatchPhase::Watching,
            WatchSeverity::Warning,
            WatchReason::StaleBuild,
            stale_revision,
            stale_build,
            self.state.restart_budget.attempts(),
        )];
        if let Some(build_id) = stale_build {
            effects.push(WatchEffect::Discard { build_id });
        }
        self.state.staged_build = None;
        effects.extend(self.release());
        effects
    }

    fn cancellation_acknowledged(&mut self) -> Vec<WatchEffect> {
        self.state.phase = WatchPhase::Cancelled;
        vec![
            self.emit(
                WatchPhase::Cancelled,
                WatchSeverity::Info,
                WatchReason::Cancelled,
                self.state.revision,
                self.affected_build(),
                self.state.restart_budget.attempts(),
            ),
            WatchEffect::Stop,
        ]
    }

    fn verified(
        &mut self,
        build_id: BuildId,
        attempts: u32,
        reason: WatchReason,
    ) -> Vec<WatchEffect> {
        self.state.active_build = Some(build_id);
        self.state.verified_build = Some(build_id);
        self.state.staged_build = None;
        self.state.phase = WatchPhase::Watching;
        let mut effects = vec![self.emit(
            WatchPhase::Watching,
            WatchSeverity::Info,
            reason,
            build_id.revision,
            Some(build_id),
            attempts,
        )];
        effects.extend(self.release());
        effects
    }

    #[allow(clippy::result_large_err)]
    fn increment_revision(&mut self) -> Result<(), WatchTransitionError> {
        self.state.revision.0 = self
            .state
            .revision
            .0
            .checked_add(1)
            .ok_or(WatchTransitionError::RevisionOverflow)?;
        Ok(())
    }

    fn schedule_group(&mut self, at: MonotonicMillis) -> Vec<WatchEffect> {
        let deadline = MonotonicMillis(at.0.saturating_add(self.policy.grouping_interval_ms));
        self.state.phase = WatchPhase::Grouping;
        self.state.group_deadline = Some(deadline);
        vec![
            self.emit(
                WatchPhase::Grouping,
                WatchSeverity::Info,
                WatchReason::ChangeGrouped,
                self.state.revision,
                None,
                0,
            ),
            WatchEffect::ScheduleGroup { deadline },
        ]
    }

    fn begin_latest_pass(&mut self) -> Vec<WatchEffect> {
        let revision = self.state.revision;
        self.state.phase = WatchPhase::Building;
        self.state.build_revision = Some(revision);
        self.state.group_deadline = None;
        self.state.rebuild_pending = false;
        self.state.staged_build = None;
        self.state.last_launch = None;
        self.state.restart_budget = RestartBudget::new(self.policy.restart_attempt_limit);
        self.state.reconnect_emitted = false;
        vec![
            self.emit(
                WatchPhase::Building,
                WatchSeverity::Info,
                WatchReason::BuildStarted,
                revision,
                None,
                0,
            ),
            WatchEffect::Build { revision },
        ]
    }

    fn release(&mut self) -> Vec<WatchEffect> {
        self.state.phase = WatchPhase::Watching;
        self.state.build_revision = None;
        self.state.last_launch = None;
        if self.state.rebuild_pending {
            self.begin_latest_pass()
        } else {
            Vec::new()
        }
    }

    #[allow(clippy::result_large_err)]
    fn guard_checked(
        &mut self,
        phase: WatchPhase,
        snapshot: GuardSnapshot,
        now: MonotonicMillis,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        let Some(build_id) = self.state.staged_build else {
            return self.invalid(phase, event.clone());
        };
        self.reject_stale(build_id.revision)?;
        if snapshot.checked_at > now {
            return self.invalid(phase, event.clone());
        }
        if phase == WatchPhase::CheckingFinalGuard {
            let age_ms = now.0 - snapshot.checked_at.0;
            if age_ms > self.policy.final_guard_max_age_ms {
                return Err(WatchTransitionError::GuardExpired {
                    age_ms,
                    max_age_ms: self.policy.final_guard_max_age_ms,
                });
            }
        }

        let reasons = Self::guard_conflicts(snapshot);
        if !reasons.is_empty() {
            self.state.phase = WatchPhase::Deferred;
            let mut effects = Vec::with_capacity(reasons.len() + 2);
            for reason in &reasons {
                let mut status = self.status(
                    WatchPhase::Deferred,
                    WatchSeverity::Warning,
                    Self::deferral_reason(*reason),
                    build_id.revision,
                    Some(build_id),
                    self.state.restart_budget.attempts(),
                );
                status.other_clients = snapshot.other_clients;
                status.active_dispatches = snapshot.active_dispatches;
                effects.push(WatchEffect::Emit { event: status });
            }
            effects.push(WatchEffect::ActivationDeferred { reasons, build_id });
            effects.push(WatchEffect::Stop);
            return Ok(effects);
        }

        if phase == WatchPhase::CheckingGuard {
            self.state.phase = WatchPhase::CheckingFinalGuard;
            return Ok(vec![
                self.emit(
                    WatchPhase::CheckingFinalGuard,
                    WatchSeverity::Info,
                    WatchReason::GuardChecked,
                    build_id.revision,
                    Some(build_id),
                    self.state.restart_budget.attempts(),
                ),
                WatchEffect::CheckFinalGuard,
            ]);
        }

        self.state.phase = WatchPhase::Promoting;
        Ok(vec![
            self.emit(
                WatchPhase::Promoting,
                WatchSeverity::Info,
                WatchReason::GuardChecked,
                build_id.revision,
                Some(build_id),
                self.state.restart_budget.attempts(),
            ),
            WatchEffect::Promote { build_id },
        ])
    }

    fn guard_conflicts(snapshot: GuardSnapshot) -> Vec<ActivationDeferralReason> {
        let mut reasons = Vec::with_capacity(4);
        if !snapshot.dedicated_workspace {
            reasons.push(ActivationDeferralReason::NotDedicated);
        }
        if !snapshot.daemon_ready {
            reasons.push(ActivationDeferralReason::DaemonNotReady);
        }
        if snapshot.other_clients > 0 {
            reasons.push(ActivationDeferralReason::OtherClients {
                count: snapshot.other_clients,
            });
        }
        if snapshot.active_dispatches > 0 {
            reasons.push(ActivationDeferralReason::ActiveDispatches {
                count: snapshot.active_dispatches,
            });
        }
        reasons
    }

    fn deferral_reason(reason: ActivationDeferralReason) -> WatchReason {
        match reason {
            ActivationDeferralReason::NotDedicated => WatchReason::NotDedicated,
            ActivationDeferralReason::DaemonNotReady => WatchReason::DaemonNotReady,
            ActivationDeferralReason::OtherClients { .. } => WatchReason::OtherClients,
            ActivationDeferralReason::ActiveDispatches { .. } => WatchReason::ActiveDispatches,
        }
    }

    #[allow(clippy::result_large_err)]
    fn launch_started(
        &mut self,
        phase: WatchPhase,
        build_id: BuildId,
        attempts: u32,
        event: &WatchEvent,
    ) -> Result<Vec<WatchEffect>, WatchTransitionError> {
        let candidate = self.state.active_build;
        let rollback = self.state.rollback_build;
        let candidate_launch = candidate == Some(build_id)
            && matches!(
                phase,
                WatchPhase::Activating | WatchPhase::Restarting | WatchPhase::Verifying
            )
            && (phase != WatchPhase::Activating || self.state.reconnect_emitted)
            && (phase != WatchPhase::Verifying || self.state.last_launch == candidate);
        let recovery_launch = rollback == Some(build_id)
            && matches!(
                phase,
                WatchPhase::RollingBack | WatchPhase::Recovering | WatchPhase::Verifying
            )
            && (phase != WatchPhase::Verifying || self.state.last_launch == rollback);
        if !candidate_launch && !recovery_launch {
            return self.invalid(phase, event.clone());
        }

        let current = self.state.restart_budget.attempts();
        if current >= self.state.restart_budget.limit().get() {
            return Err(WatchTransitionError::RetryLimitReached {
                attempts: current,
                limit: self.state.restart_budget.limit(),
            });
        }
        if attempts != current + 1 {
            return self.invalid(phase, event.clone());
        }
        // The adapter charges the shared budget before reporting the launch.
        // Recording that consecutive count here must not consume it again.
        self.state.restart_budget.attempts = attempts;
        self.state.last_launch = Some(build_id);

        let (next_phase, reason) = if candidate_launch {
            (WatchPhase::Restarting, WatchReason::RestartStarted)
        } else {
            (WatchPhase::Recovering, WatchReason::RecoveryStarted)
        };
        self.state.phase = next_phase;
        Ok(vec![self.emit(
            next_phase,
            WatchSeverity::Info,
            reason,
            build_id.revision,
            Some(build_id),
            attempts,
        )])
    }

    #[allow(clippy::result_large_err)]
    fn require_current_revision(
        &self,
        revision: InputRevision,
        event: &WatchEvent,
    ) -> Result<(), WatchTransitionError> {
        if self.state.build_revision != Some(revision) {
            return self.invalid(self.state.phase, event.clone());
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn require_staged(
        &self,
        build_id: BuildId,
        event: &WatchEvent,
    ) -> Result<(), WatchTransitionError> {
        if self.state.staged_build != Some(build_id) {
            return self.invalid(self.state.phase, event.clone());
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn reject_stale(&self, revision: InputRevision) -> Result<(), WatchTransitionError> {
        if revision >= self.state.revision {
            return Ok(());
        }
        Err(WatchTransitionError::StaleBuild {
            build_revision: revision,
            latest_revision: self.state.revision,
        })
    }

    fn current_revision(&self) -> InputRevision {
        self.state.build_revision.unwrap_or(self.state.revision)
    }

    fn affected_build(&self) -> Option<BuildId> {
        self.state
            .last_launch
            .or(self.state.staged_build)
            .or(self.state.active_build)
    }

    fn emit(
        &self,
        phase: WatchPhase,
        severity: WatchSeverity,
        reason: WatchReason,
        revision: InputRevision,
        build_id: Option<BuildId>,
        attempts: u32,
    ) -> WatchEffect {
        WatchEffect::Emit {
            event: self.status(phase, severity, reason, revision, build_id, attempts),
        }
    }

    fn status(
        &self,
        phase: WatchPhase,
        severity: WatchSeverity,
        reason: WatchReason,
        revision: InputRevision,
        build_id: Option<BuildId>,
        attempts: u32,
    ) -> WatchStatusEvent {
        let mut status = self.state.labels.clone();
        status.phase = phase;
        status.severity = severity;
        status.reason = reason;
        status.revision = revision;
        status.build_id = build_id;
        status.exit = None;
        status.other_clients = 0;
        status.active_dispatches = 0;
        status.attempts = attempts;
        status.limit = self.policy.restart_attempt_limit;
        status.recovery_location = None;
        status.reconnect_required = false;
        status
    }

    #[allow(clippy::result_large_err)]
    fn invalid<T>(&self, phase: WatchPhase, event: WatchEvent) -> Result<T, WatchTransitionError> {
        Err(WatchTransitionError::InvalidTransition { phase, event })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(limit: u32) -> WatchPolicy {
        WatchPolicy {
            grouping_interval_ms: 10,
            restart_attempt_limit: NonZeroU32::new(limit).unwrap(),
            final_guard_max_age_ms: 500,
        }
    }

    fn labels(limit: u32) -> WatchStatusEvent {
        WatchStatusEvent {
            workspace: "workspace-a".to_owned(),
            extension: ExtensionId::new("formatter"),
            daemon_target: "tower-daemon".to_owned(),
            watched: vec![RelativePath::new("extensions/formatter/src")],
            ignored: vec![RelativePath::new("extensions/formatter/target")],
            executable_basename: "formatter-extension".to_owned(),
            argument_labels: vec!["arg-1".to_owned(), "arg-2".to_owned()],
            phase: WatchPhase::Starting,
            severity: WatchSeverity::Info,
            reason: WatchReason::Started,
            revision: InputRevision(0),
            build_id: None,
            exit: None,
            other_clients: 0,
            active_dispatches: 0,
            attempts: 0,
            limit: NonZeroU32::new(limit).unwrap(),
            recovery_location: None,
            reconnect_required: false,
        }
    }

    fn status(
        limit: u32,
        phase: WatchPhase,
        severity: WatchSeverity,
        reason: WatchReason,
        revision: u64,
        build_id: Option<BuildId>,
        attempts: u32,
    ) -> WatchStatusEvent {
        WatchStatusEvent {
            phase,
            severity,
            reason,
            revision: InputRevision(revision),
            build_id,
            attempts,
            ..labels(limit)
        }
    }

    fn build(revision: u64, digest: u8) -> BuildId {
        BuildId {
            revision: InputRevision(revision),
            digest: ContentHash::new([digest; 32]),
        }
    }

    fn clear_guard(checked_at: u64) -> GuardSnapshot {
        GuardSnapshot {
            dedicated_workspace: true,
            daemon_ready: true,
            other_clients: 0,
            active_dispatches: 0,
            checked_at: MonotonicMillis(checked_at),
        }
    }

    fn apply_ok(reducer: &mut ExtensionWatchReducer, event: WatchEvent) -> Vec<WatchEffect> {
        match reducer.apply(event) {
            Ok(effects) => effects,
            Err(error) => panic!("expected accepted transition, got {error:?}"),
        }
    }

    fn start(reducer: &mut ExtensionWatchReducer, limit: u32) {
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::Started {
                    labels: labels(limit),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Starting,
                        WatchSeverity::Info,
                        WatchReason::Started,
                        0,
                        None,
                        0,
                    ),
                },
                WatchEffect::Subscribe,
                WatchEffect::ScanInputs,
                WatchEffect::DrainThroughBarrier,
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Starting);
    }

    fn begin_build(reducer: &mut ExtensionWatchReducer, limit: u32) {
        start(reducer, limit);
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::InputsReady {
                    at: MonotonicMillis(100),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Grouping,
                        WatchSeverity::Info,
                        WatchReason::ChangeGrouped,
                        0,
                        None,
                        0,
                    ),
                },
                WatchEffect::ScheduleGroup {
                    deadline: MonotonicMillis(110),
                },
            ]
        );
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::GroupElapsed {
                    at: MonotonicMillis(110),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Building,
                        WatchSeverity::Info,
                        WatchReason::BuildStarted,
                        0,
                        None,
                        0,
                    ),
                },
                WatchEffect::Build {
                    revision: InputRevision(0),
                },
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Building);
    }

    fn advance_to_validating(reducer: &mut ExtensionWatchReducer, limit: u32, candidate: BuildId) {
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::Built {
                    build_id: candidate,
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Validating,
                        WatchSeverity::Info,
                        WatchReason::BuildSucceeded,
                        candidate.revision.0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Validating,
                        WatchSeverity::Info,
                        WatchReason::ValidationStarted,
                        candidate.revision.0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::Stage {
                    build_id: candidate,
                },
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Validating);
    }

    fn advance_to_checking_guard(
        reducer: &mut ExtensionWatchReducer,
        limit: u32,
        candidate: BuildId,
    ) {
        advance_to_validating(reducer, limit, candidate);
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::Validated {
                    build_id: candidate,
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::CheckingGuard,
                        WatchSeverity::Info,
                        WatchReason::Validated,
                        candidate.revision.0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::CheckGuard,
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::CheckingGuard);
    }

    fn advance_to_promoting(reducer: &mut ExtensionWatchReducer, limit: u32, candidate: BuildId) {
        advance_to_checking_guard(reducer, limit, candidate);
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::GuardChecked {
                    snapshot: clear_guard(200),
                    now: MonotonicMillis(200),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::CheckingFinalGuard,
                        WatchSeverity::Info,
                        WatchReason::GuardChecked,
                        candidate.revision.0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::CheckFinalGuard,
            ]
        );
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::GuardChecked {
                    snapshot: clear_guard(300),
                    now: MonotonicMillis(800),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Promoting,
                        WatchSeverity::Info,
                        WatchReason::GuardChecked,
                        candidate.revision.0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::Promote {
                    build_id: candidate,
                },
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Promoting);
    }

    fn advance_to_activating(
        reducer: &mut ExtensionWatchReducer,
        limit: u32,
        candidate: BuildId,
        rollback: BuildId,
    ) {
        advance_to_promoting(reducer, limit, candidate);
        assert_eq!(
            apply_ok(
                reducer,
                WatchEvent::Promoted {
                    active: candidate,
                    rollback: Some(rollback),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        limit,
                        WatchPhase::Activating,
                        WatchSeverity::Info,
                        WatchReason::Promoted,
                        candidate.revision.0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::ActivateAndVerify {
                    build_id: candidate,
                },
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Activating);
    }

    #[test]
    fn twenty_changes_in_one_group_schedule_one_build() {
        let mut reducer = ExtensionWatchReducer::new(policy(2)).unwrap();
        start(&mut reducer, 2);
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::InputsReady {
                    at: MonotonicMillis(100),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Grouping,
                        WatchSeverity::Info,
                        WatchReason::ChangeGrouped,
                        0,
                        None,
                        0,
                    ),
                },
                WatchEffect::ScheduleGroup {
                    deadline: MonotonicMillis(110),
                },
            ]
        );

        for at in 101..=120 {
            assert_eq!(
                apply_ok(
                    &mut reducer,
                    WatchEvent::Changed {
                        at: MonotonicMillis(at),
                    },
                ),
                Vec::<WatchEffect>::new()
            );
        }

        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::GroupElapsed {
                    at: MonotonicMillis(120),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Building,
                        WatchSeverity::Info,
                        WatchReason::BuildStarted,
                        20,
                        None,
                        0,
                    ),
                },
                WatchEffect::Build {
                    revision: InputRevision(20),
                },
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Building);
    }

    #[test]
    fn changes_during_build_queue_one_latest_pass() {
        let mut reducer = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut reducer, 2);

        for revision in 1..=20 {
            let effects = apply_ok(
                &mut reducer,
                WatchEvent::Changed {
                    at: MonotonicMillis(200 + revision),
                },
            );
            if revision == 1 {
                assert_eq!(
                    effects,
                    vec![WatchEffect::Emit {
                        event: status(
                            2,
                            WatchPhase::Building,
                            WatchSeverity::Info,
                            WatchReason::BuildQueued,
                            1,
                            None,
                            0,
                        ),
                    }]
                );
            } else {
                assert!(effects.is_empty());
            }
        }

        let mut failed = status(
            2,
            WatchPhase::Watching,
            WatchSeverity::Error,
            WatchReason::BuildFailed,
            0,
            None,
            0,
        );
        failed.exit = Some(WatchExit::Exited { code: 7 });
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::BuildFailed {
                    revision: InputRevision(0),
                    exit: WatchExit::Exited { code: 7 },
                },
            ),
            vec![
                WatchEffect::Emit { event: failed },
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Building,
                        WatchSeverity::Info,
                        WatchReason::BuildStarted,
                        20,
                        None,
                        0,
                    ),
                },
                WatchEffect::Build {
                    revision: InputRevision(20),
                },
            ]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Building);

        // Validation failures release the same single queued latest-input pass.
        let candidate = build(0, 0x20);
        let mut validation_failure = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut validation_failure, 2);
        advance_to_validating(&mut validation_failure, 2, candidate);
        assert_eq!(
            apply_ok(
                &mut validation_failure,
                WatchEvent::Changed {
                    at: MonotonicMillis(220),
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Validating,
                    WatchSeverity::Info,
                    WatchReason::BuildQueued,
                    1,
                    Some(candidate),
                    0
                ),
            }]
        );
        assert_eq!(
            apply_ok(
                &mut validation_failure,
                WatchEvent::ValidationFailed {
                    build_id: candidate
                }
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Watching,
                        WatchSeverity::Error,
                        WatchReason::ValidationFailed,
                        0,
                        Some(candidate),
                        0
                    )
                },
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Building,
                        WatchSeverity::Info,
                        WatchReason::BuildStarted,
                        1,
                        None,
                        0
                    )
                },
                WatchEffect::Build {
                    revision: InputRevision(1)
                },
            ]
        );
        assert_eq!(validation_failure.state().phase, WatchPhase::Building);
    }

    #[test]
    fn completed_build_with_newer_revision_is_not_activatable() {
        let mut reducer = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut reducer, 2);
        let stale = build(0, 0x11);
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::Changed {
                    at: MonotonicMillis(200),
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Building,
                    WatchSeverity::Info,
                    WatchReason::BuildQueued,
                    1,
                    None,
                    0,
                ),
            }]
        );
        assert_eq!(
            reducer.apply(WatchEvent::Built { build_id: stale }),
            Err(WatchTransitionError::StaleBuild {
                build_revision: InputRevision(0),
                latest_revision: InputRevision(1),
            })
        );
        assert_eq!(reducer.state().phase, WatchPhase::Building);
        assert_eq!(
            apply_ok(&mut reducer, WatchEvent::Superseded),
            vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Watching,
                        WatchSeverity::Warning,
                        WatchReason::StaleBuild,
                        0,
                        None,
                        0,
                    ),
                },
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Building,
                        WatchSeverity::Info,
                        WatchReason::BuildStarted,
                        1,
                        None,
                        0,
                    ),
                },
                WatchEffect::Build {
                    revision: InputRevision(1),
                },
            ]
        );
    }

    #[test]
    fn activation_requires_dedicated_workspace_no_other_clients_and_no_active_dispatches() {
        let candidate = build(0, 0x22);
        let mut first_check = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut first_check, 2);
        advance_to_checking_guard(&mut first_check, 2, candidate);
        let conflicts = GuardSnapshot {
            dedicated_workspace: false,
            daemon_ready: false,
            other_clients: 3,
            active_dispatches: 4,
            checked_at: MonotonicMillis(200),
        };
        let conflict_status = |reason| {
            let mut event = status(
                2,
                WatchPhase::Deferred,
                WatchSeverity::Warning,
                reason,
                0,
                Some(candidate),
                0,
            );
            event.other_clients = 3;
            event.active_dispatches = 4;
            WatchEffect::Emit { event }
        };
        assert_eq!(
            apply_ok(
                &mut first_check,
                WatchEvent::GuardChecked {
                    snapshot: conflicts,
                    now: MonotonicMillis(200),
                },
            ),
            vec![
                conflict_status(WatchReason::NotDedicated),
                conflict_status(WatchReason::DaemonNotReady),
                conflict_status(WatchReason::OtherClients),
                conflict_status(WatchReason::ActiveDispatches),
                WatchEffect::ActivationDeferred {
                    reasons: vec![
                        ActivationDeferralReason::NotDedicated,
                        ActivationDeferralReason::DaemonNotReady,
                        ActivationDeferralReason::OtherClients { count: 3 },
                        ActivationDeferralReason::ActiveDispatches { count: 4 },
                    ],
                    build_id: candidate,
                },
                WatchEffect::Stop,
            ]
        );
        assert_eq!(first_check.state().phase, WatchPhase::Deferred);

        let mut second_check = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut second_check, 2);
        advance_to_checking_guard(&mut second_check, 2, candidate);
        assert_eq!(
            apply_ok(
                &mut second_check,
                WatchEvent::GuardChecked {
                    snapshot: clear_guard(200),
                    now: MonotonicMillis(200),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::CheckingFinalGuard,
                        WatchSeverity::Info,
                        WatchReason::GuardChecked,
                        0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::CheckFinalGuard,
            ]
        );
        let final_conflict = GuardSnapshot {
            dedicated_workspace: true,
            daemon_ready: true,
            other_clients: 1,
            active_dispatches: 1,
            checked_at: MonotonicMillis(250),
        };
        let mut other_client = status(
            2,
            WatchPhase::Deferred,
            WatchSeverity::Warning,
            WatchReason::OtherClients,
            0,
            Some(candidate),
            0,
        );
        other_client.other_clients = 1;
        other_client.active_dispatches = 1;
        let mut active_dispatch = other_client.clone();
        active_dispatch.reason = WatchReason::ActiveDispatches;
        assert_eq!(
            apply_ok(
                &mut second_check,
                WatchEvent::GuardChecked {
                    snapshot: final_conflict,
                    now: MonotonicMillis(250),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: other_client,
                },
                WatchEffect::Emit {
                    event: active_dispatch,
                },
                WatchEffect::ActivationDeferred {
                    reasons: vec![
                        ActivationDeferralReason::OtherClients { count: 1 },
                        ActivationDeferralReason::ActiveDispatches { count: 1 },
                    ],
                    build_id: candidate,
                },
                WatchEffect::Stop,
            ]
        );
    }

    #[test]
    fn new_client_before_shutdown_preserves_the_staged_build() {
        let candidate = build(0, 0x33);
        let mut reducer = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut reducer, 2);
        advance_to_checking_guard(&mut reducer, 2, candidate);
        apply_ok(
            &mut reducer,
            WatchEvent::GuardChecked {
                snapshot: clear_guard(200),
                now: MonotonicMillis(200),
            },
        );

        let snapshot = GuardSnapshot {
            dedicated_workspace: true,
            daemon_ready: true,
            other_clients: 1,
            active_dispatches: 0,
            checked_at: MonotonicMillis(300),
        };
        let mut warning = status(
            2,
            WatchPhase::Deferred,
            WatchSeverity::Warning,
            WatchReason::OtherClients,
            0,
            Some(candidate),
            0,
        );
        warning.other_clients = 1;
        let effects = apply_ok(
            &mut reducer,
            WatchEvent::GuardChecked {
                snapshot,
                now: MonotonicMillis(300),
            },
        );
        assert_eq!(
            effects,
            vec![
                WatchEffect::Emit { event: warning },
                WatchEffect::ActivationDeferred {
                    reasons: vec![ActivationDeferralReason::OtherClients { count: 1 }],
                    build_id: candidate,
                },
                WatchEffect::Stop,
            ]
        );
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            WatchEffect::Discard { .. }
                | WatchEffect::Promote { .. }
                | WatchEffect::ActivateAndVerify { .. }
        )));
        assert_eq!(reducer.state().phase, WatchPhase::Deferred);
        assert_eq!(reducer.state().staged_build, Some(candidate));
        assert_eq!(reducer.state().active_build, None);
        assert_eq!(reducer.state().verified_build, None);

        let mut promotion_failure = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut promotion_failure, 2);
        advance_to_promoting(&mut promotion_failure, 2, candidate);
        assert_eq!(
            apply_ok(
                &mut promotion_failure,
                WatchEvent::PromotionFailed {
                    build_id: candidate,
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Failed,
                        WatchSeverity::Error,
                        WatchReason::PromotionFailed,
                        0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::Stop,
            ]
        );
        assert_eq!(promotion_failure.state().phase, WatchPhase::Failed);
        assert_eq!(promotion_failure.state().staged_build, Some(candidate));
    }

    #[test]
    fn restart_and_rollback_recovery_share_the_configured_attempt_limit() {
        let limit = NonZeroU32::new(2).unwrap();
        let mut budget = RestartBudget::new(limit);
        assert_eq!(budget.attempts(), 0);
        assert_eq!(budget.limit(), limit);

        let candidate = build(0, 0x44);
        let rollback = build(0, 0x55);
        let mut reducer = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut reducer, 2);
        advance_to_activating(&mut reducer, 2, candidate, rollback);
        let mut reconnect = status(
            2,
            WatchPhase::Activating,
            WatchSeverity::Info,
            WatchReason::ReconnectRequired,
            0,
            Some(candidate),
            0,
        );
        reconnect.reconnect_required = true;
        assert_eq!(
            apply_ok(&mut reducer, WatchEvent::ShutdownCompleted),
            vec![WatchEffect::Emit { event: reconnect }]
        );

        let candidate_attempt = budget.charge();
        assert_eq!(candidate_attempt, Ok(1));
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::LaunchStarted {
                    build_id: candidate,
                    attempts: candidate_attempt.unwrap(),
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Restarting,
                    WatchSeverity::Info,
                    WatchReason::RestartStarted,
                    0,
                    Some(candidate),
                    1,
                ),
            }]
        );
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::VerificationStarted {
                    build_id: candidate,
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Verifying,
                    WatchSeverity::Info,
                    WatchReason::VerificationStarted,
                    0,
                    Some(candidate),
                    1,
                ),
            }]
        );
        assert_eq!(
            apply_ok(&mut reducer, WatchEvent::RestoreStarted { rollback },),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::RollingBack,
                    WatchSeverity::Info,
                    WatchReason::RollbackStarted,
                    0,
                    Some(rollback),
                    1,
                ),
            }]
        );

        let recovery_attempt = budget.charge();
        assert_eq!(recovery_attempt, Ok(2));
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::LaunchStarted {
                    build_id: rollback,
                    attempts: recovery_attempt.unwrap(),
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Recovering,
                    WatchSeverity::Info,
                    WatchReason::RecoveryStarted,
                    0,
                    Some(rollback),
                    2,
                ),
            }]
        );
        apply_ok(
            &mut reducer,
            WatchEvent::VerificationStarted { build_id: rollback },
        );
        assert_eq!(
            apply_ok(
                &mut reducer,
                WatchEvent::Recovered {
                    failed: candidate,
                    restored: rollback,
                    attempts: 2,
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Watching,
                    WatchSeverity::Info,
                    WatchReason::Recovered,
                    0,
                    Some(rollback),
                    2,
                ),
            }]
        );
        assert_eq!(reducer.state().phase, WatchPhase::Watching);
        assert_eq!(reducer.state().active_build, Some(rollback));
        assert_eq!(reducer.state().verified_build, Some(rollback));
        assert_eq!(reducer.state().rollback_build, Some(rollback));
        assert_eq!(
            budget.charge(),
            Err(WatchTransitionError::RetryLimitReached { attempts: 2, limit })
        );
        assert_eq!(budget.attempts(), 2);
        assert_eq!(budget.limit(), limit);

        let mut activation_success = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut activation_success, 2);
        advance_to_activating(&mut activation_success, 2, candidate, rollback);
        let premature_launch = WatchEvent::LaunchStarted {
            build_id: candidate,
            attempts: 1,
        };
        let activating_state = activation_success.state().clone();
        assert_eq!(
            activation_success.apply(premature_launch.clone()),
            Err(WatchTransitionError::InvalidTransition {
                phase: WatchPhase::Activating,
                event: premature_launch,
            })
        );
        assert_eq!(activation_success.state(), &activating_state);
        apply_ok(&mut activation_success, WatchEvent::ShutdownCompleted);
        apply_ok(
            &mut activation_success,
            WatchEvent::LaunchStarted {
                build_id: candidate,
                attempts: 1,
            },
        );
        apply_ok(
            &mut activation_success,
            WatchEvent::VerificationStarted {
                build_id: candidate,
            },
        );
        assert_eq!(
            apply_ok(
                &mut activation_success,
                WatchEvent::Activated {
                    build_id: candidate,
                    attempts: 1,
                },
            ),
            vec![WatchEffect::Emit {
                event: status(
                    2,
                    WatchPhase::Watching,
                    WatchSeverity::Info,
                    WatchReason::Activated,
                    0,
                    Some(candidate),
                    1,
                ),
            }]
        );
        assert_eq!(activation_success.state().active_build, Some(candidate));
        assert_eq!(activation_success.state().verified_build, Some(candidate));

        let location = RelativePath::new("extensions/formatter/recovery.log");
        let mut activation_failure = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut activation_failure, 2);
        advance_to_activating(&mut activation_failure, 2, candidate, rollback);
        let mut failure_status = status(
            2,
            WatchPhase::Failed,
            WatchSeverity::Error,
            WatchReason::RestartFailed,
            0,
            Some(candidate),
            0,
        );
        failure_status.recovery_location = Some(location.clone());
        assert_eq!(
            apply_ok(
                &mut activation_failure,
                WatchEvent::ActivationFailed {
                    reason: WatchReason::RestartFailed,
                    attempts: 0,
                    location: Some(location),
                },
            ),
            vec![
                WatchEffect::Emit {
                    event: failure_status,
                },
                WatchEffect::Stop,
            ]
        );
        assert_eq!(activation_failure.state().phase, WatchPhase::Failed);
    }

    #[test]
    fn acknowledged_cancellation_prevents_future_activation_and_restart() {
        let candidate = build(0, 0x66);
        let rollback = build(0, 0x77);
        let phases = [
            WatchPhase::Grouping,
            WatchPhase::Building,
            WatchPhase::Validating,
            WatchPhase::Activating,
            WatchPhase::RollingBack,
            WatchPhase::Verifying,
        ];

        for target in phases {
            let mut reducer = ExtensionWatchReducer::new(policy(2)).unwrap();
            start(&mut reducer, 2);
            apply_ok(
                &mut reducer,
                WatchEvent::InputsReady {
                    at: MonotonicMillis(100),
                },
            );
            if target != WatchPhase::Grouping {
                apply_ok(
                    &mut reducer,
                    WatchEvent::GroupElapsed {
                        at: MonotonicMillis(110),
                    },
                );
            }
            if matches!(
                target,
                WatchPhase::Validating
                    | WatchPhase::Activating
                    | WatchPhase::RollingBack
                    | WatchPhase::Verifying
            ) {
                apply_ok(
                    &mut reducer,
                    WatchEvent::Built {
                        build_id: candidate,
                    },
                );
            }
            if matches!(
                target,
                WatchPhase::Activating | WatchPhase::RollingBack | WatchPhase::Verifying
            ) {
                apply_ok(
                    &mut reducer,
                    WatchEvent::Validated {
                        build_id: candidate,
                    },
                );
                apply_ok(
                    &mut reducer,
                    WatchEvent::GuardChecked {
                        snapshot: clear_guard(200),
                        now: MonotonicMillis(200),
                    },
                );
                apply_ok(
                    &mut reducer,
                    WatchEvent::GuardChecked {
                        snapshot: clear_guard(300),
                        now: MonotonicMillis(800),
                    },
                );
                apply_ok(
                    &mut reducer,
                    WatchEvent::Promoted {
                        active: candidate,
                        rollback: Some(rollback),
                    },
                );
            }
            if matches!(target, WatchPhase::RollingBack | WatchPhase::Verifying) {
                apply_ok(&mut reducer, WatchEvent::ShutdownCompleted);
                apply_ok(
                    &mut reducer,
                    WatchEvent::LaunchStarted {
                        build_id: candidate,
                        attempts: 1,
                    },
                );
                apply_ok(
                    &mut reducer,
                    WatchEvent::VerificationStarted {
                        build_id: candidate,
                    },
                );
            }
            if target == WatchPhase::RollingBack {
                apply_ok(&mut reducer, WatchEvent::RestoreStarted { rollback });
            }

            assert_eq!(reducer.state().phase, target);
            assert_eq!(
                apply_ok(&mut reducer, WatchEvent::CancelRequested),
                vec![WatchEffect::CancelOutstanding]
            );
            assert_eq!(reducer.state().phase, WatchPhase::Cancelling);
            let effects = apply_ok(&mut reducer, WatchEvent::CancellationAcknowledged);
            assert_eq!(effects.len(), 2);
            assert_eq!(effects[1], WatchEffect::Stop);
            match &effects[0] {
                WatchEffect::Emit { event } => {
                    assert_eq!(event.phase, WatchPhase::Cancelled);
                    assert_eq!(event.severity, WatchSeverity::Info);
                    assert_eq!(event.reason, WatchReason::Cancelled);
                    assert_eq!(event.workspace, "workspace-a");
                    assert_eq!(event.extension, ExtensionId::new("formatter"));
                }
                effect => panic!("expected cancellation status, got {effect:?}"),
            }
            assert_eq!(reducer.state().phase, WatchPhase::Cancelled);
            assert_eq!(
                reducer.apply(WatchEvent::LaunchStarted {
                    build_id: candidate,
                    attempts: 1,
                }),
                Err(WatchTransitionError::Cancelled)
            );
            assert_eq!(
                reducer.apply(WatchEvent::Promoted {
                    active: candidate,
                    rollback: Some(rollback),
                }),
                Err(WatchTransitionError::Cancelled)
            );
        }
    }

    #[test]
    fn rejected_transitions_return_stable_contextual_errors() {
        assert_eq!(
            ExtensionWatchReducer::new(WatchPolicy {
                grouping_interval_ms: 0,
                ..policy(2)
            }),
            Err(WatchTransitionError::InvalidPolicy {
                field: "grouping_interval_ms",
                value: 0,
            })
        );
        assert_eq!(
            ExtensionWatchReducer::new(WatchPolicy {
                final_guard_max_age_ms: 0,
                ..policy(2)
            }),
            Err(WatchTransitionError::InvalidPolicy {
                field: "final_guard_max_age_ms",
                value: 0,
            })
        );

        let mut invalid = ExtensionWatchReducer::new(policy(2)).unwrap();
        let invalid_event = WatchEvent::GroupElapsed {
            at: MonotonicMillis(10),
        };
        assert_eq!(
            invalid.apply(invalid_event.clone()),
            Err(WatchTransitionError::InvalidTransition {
                phase: WatchPhase::Starting,
                event: invalid_event,
            })
        );
        assert_eq!(invalid.state().phase, WatchPhase::Starting);

        let mut early_timer = ExtensionWatchReducer::new(policy(2)).unwrap();
        start(&mut early_timer, 2);
        apply_ok(
            &mut early_timer,
            WatchEvent::InputsReady {
                at: MonotonicMillis(100),
            },
        );
        let early_event = WatchEvent::GroupElapsed {
            at: MonotonicMillis(109),
        };
        let early_state = early_timer.state().clone();
        assert_eq!(
            early_timer.apply(early_event.clone()),
            Err(WatchTransitionError::InvalidTransition {
                phase: WatchPhase::Grouping,
                event: early_event,
            })
        );
        assert_eq!(early_timer.state(), &early_state);

        let mut unsolicited = ExtensionWatchReducer::new(policy(2)).unwrap();
        let unsolicited_state = unsolicited.state().clone();
        assert_eq!(
            unsolicited.apply(WatchEvent::Superseded),
            Err(WatchTransitionError::InvalidTransition {
                phase: WatchPhase::Starting,
                event: WatchEvent::Superseded,
            })
        );
        assert_eq!(unsolicited.state(), &unsolicited_state);

        let mut overflow = ExtensionWatchReducer::new(policy(2)).unwrap();
        overflow.state.revision = InputRevision(u64::MAX);
        let overflow_state = overflow.state().clone();
        assert_eq!(
            overflow.apply(WatchEvent::Changed {
                at: MonotonicMillis(1),
            }),
            Err(WatchTransitionError::RevisionOverflow)
        );
        assert_eq!(overflow.state(), &overflow_state);

        let candidate = build(0, 0x88);
        let mut stale = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut stale, 2);
        apply_ok(
            &mut stale,
            WatchEvent::Changed {
                at: MonotonicMillis(200),
            },
        );
        assert_eq!(
            stale.apply(WatchEvent::Built {
                build_id: candidate,
            }),
            Err(WatchTransitionError::StaleBuild {
                build_revision: InputRevision(0),
                latest_revision: InputRevision(1),
            })
        );

        let mut expired = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut expired, 2);
        advance_to_checking_guard(&mut expired, 2, candidate);
        apply_ok(
            &mut expired,
            WatchEvent::GuardChecked {
                snapshot: clear_guard(200),
                now: MonotonicMillis(200),
            },
        );
        assert_eq!(
            expired.apply(WatchEvent::GuardChecked {
                snapshot: clear_guard(300),
                now: MonotonicMillis(801),
            }),
            Err(WatchTransitionError::GuardExpired {
                age_ms: 501,
                max_age_ms: 500,
            })
        );
        assert_eq!(expired.state().phase, WatchPhase::CheckingFinalGuard);

        let expired_state = expired.state().clone();
        assert_eq!(
            expired.apply(WatchEvent::GuardChecked {
                snapshot: GuardSnapshot {
                    other_clients: 1,
                    ..clear_guard(300)
                },
                now: MonotonicMillis(801),
            }),
            Err(WatchTransitionError::GuardExpired {
                age_ms: 501,
                max_age_ms: 500,
            })
        );
        assert_eq!(expired.state(), &expired_state);

        let mut wrong_identity = ExtensionWatchReducer::new(policy(2)).unwrap();
        let different = build(0, 0x99);
        begin_build(&mut wrong_identity, 2);
        advance_to_validating(&mut wrong_identity, 2, candidate);
        let wrong_event = WatchEvent::Validated {
            build_id: different,
        };
        let wrong_state = wrong_identity.state().clone();
        assert_eq!(
            wrong_identity.apply(wrong_event.clone()),
            Err(WatchTransitionError::InvalidTransition {
                phase: WatchPhase::Validating,
                event: wrong_event,
            })
        );
        assert_eq!(wrong_identity.state(), &wrong_state);

        let mut future_guard = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut future_guard, 2);
        advance_to_checking_guard(&mut future_guard, 2, candidate);
        let future_event = WatchEvent::GuardChecked {
            snapshot: clear_guard(201),
            now: MonotonicMillis(200),
        };
        let future_state = future_guard.state().clone();
        assert_eq!(
            future_guard.apply(future_event.clone()),
            Err(WatchTransitionError::InvalidTransition {
                phase: WatchPhase::CheckingGuard,
                event: future_event,
            })
        );
        assert_eq!(future_guard.state(), &future_state);

        let limit = NonZeroU32::new(1).unwrap();
        let mut exhausted = RestartBudget::new(limit);
        assert_eq!(exhausted.charge(), Ok(1));
        assert_eq!(
            exhausted.charge(),
            Err(WatchTransitionError::RetryLimitReached { attempts: 1, limit })
        );

        let mut cancelled = ExtensionWatchReducer::new(policy(2)).unwrap();
        start(&mut cancelled, 2);
        apply_ok(&mut cancelled, WatchEvent::CancelRequested);
        apply_ok(&mut cancelled, WatchEvent::CancellationAcknowledged);
        assert_eq!(
            cancelled.apply(WatchEvent::Changed {
                at: MonotonicMillis(1),
            }),
            Err(WatchTransitionError::Cancelled)
        );

        let mut deferred = ExtensionWatchReducer::new(policy(2)).unwrap();
        begin_build(&mut deferred, 2);
        advance_to_checking_guard(&mut deferred, 2, candidate);
        let deferral = deferred.apply(WatchEvent::GuardChecked {
            snapshot: GuardSnapshot {
                dedicated_workspace: false,
                daemon_ready: true,
                other_clients: 0,
                active_dispatches: 0,
                checked_at: MonotonicMillis(200),
            },
            now: MonotonicMillis(200),
        });
        assert_eq!(
            deferral,
            Ok(vec![
                WatchEffect::Emit {
                    event: status(
                        2,
                        WatchPhase::Deferred,
                        WatchSeverity::Warning,
                        WatchReason::NotDedicated,
                        0,
                        Some(candidate),
                        0,
                    ),
                },
                WatchEffect::ActivationDeferred {
                    reasons: vec![ActivationDeferralReason::NotDedicated],
                    build_id: candidate,
                },
                WatchEffect::Stop,
            ])
        );
        assert_eq!(deferred.state().phase, WatchPhase::Deferred);
        assert_eq!(deferred.state().staged_build, Some(candidate));
    }
}
