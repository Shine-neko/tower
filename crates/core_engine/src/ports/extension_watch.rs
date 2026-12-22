use std::any::Any;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt;

use extension_protocol::{ExtensionManifest, ManifestValidationError};

use crate::domain::extension_watch::{BuildId, InputRevision, MonotonicMillis, WatchExit};
use crate::domain::{CancellationSignal, ContentHash, ExtensionId, RelativePath};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeSubscriptionRequest {
    pub extension: ExtensionId,
    pub roots: BTreeSet<RelativePath>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InputSnapshot {
    pub revision: InputRevision,
    pub digest: ContentHash,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RelevantChange {
    pub path: RelativePath,
    pub revision: InputRevision,
}

#[derive(Debug)]
pub struct ChangeSubscription {
    _ownership: AdapterOwnership,
}

impl ChangeSubscription {
    pub(crate) fn new_for_adapter(cleanup: impl FnOnce() + 'static) -> Self {
        Self {
            _ownership: AdapterOwnership::new(cleanup),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeSubscriptionError {
    SubscribeFailed {
        extension: ExtensionId,
        path: Option<RelativePath>,
    },
    ScanFailed {
        extension: ExtensionId,
        path: Option<RelativePath>,
    },
    DrainFailed {
        extension: ExtensionId,
        path: Option<RelativePath>,
    },
    Closed {
        extension: ExtensionId,
        path: Option<RelativePath>,
    },
}

pub trait ChangeSubscriptionPort {
    fn subscribe(
        &self,
        request: ChangeSubscriptionRequest,
    ) -> Result<ChangeSubscription, ChangeSubscriptionError>;

    fn scan_inputs(
        &self,
        subscription: &ChangeSubscription,
    ) -> Result<InputSnapshot, ChangeSubscriptionError>;

    fn next_relevant_change(
        &self,
        subscription: &mut ChangeSubscription,
    ) -> Result<Option<RelevantChange>, ChangeSubscriptionError>;

    fn drain_through_barrier(
        &self,
        subscription: &mut ChangeSubscription,
    ) -> Result<Vec<RelevantChange>, ChangeSubscriptionError>;
}

#[derive(Clone, PartialEq, Eq)]
pub struct BuildRequest {
    pub revision: InputRevision,
    pub extension: ExtensionId,
    pub artifact: RelativePath,
    pub argv: Vec<String>,
}

impl fmt::Debug for BuildRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildRequest")
            .field("revision", &self.revision)
            .field("extension", &self.extension)
            .field("artifact", &self.artifact)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BuildOutcome {
    pub build_id: BuildId,
    pub artifact: RelativePath,
    pub exit: WatchExit,
    pub stdout_bytes: usize,
    pub stderr_bytes: usize,
}

pub struct BuildHandle {
    _ownership: AdapterOwnership,
    adapter_state: Option<Box<dyn Any>>,
}

impl fmt::Debug for BuildHandle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildHandle")
            .field("ownership", &self._ownership)
            .field("has_adapter_state", &self.adapter_state.is_some())
            .finish()
    }
}

impl BuildHandle {
    #[cfg(test)]
    pub(crate) fn new_for_adapter(cleanup: impl FnOnce() + 'static) -> Self {
        Self {
            _ownership: AdapterOwnership::new(cleanup),
            adapter_state: None,
        }
    }

    pub(crate) fn new_for_adapter_with_state<T: 'static>(
        state: T,
        cleanup: impl FnOnce() + 'static,
    ) -> Self {
        Self {
            _ownership: AdapterOwnership::new(cleanup),
            adapter_state: Some(Box::new(state)),
        }
    }

    pub(crate) fn adapter_state<T: 'static>(&self) -> Option<&T> {
        self.adapter_state.as_ref()?.downcast_ref()
    }

    pub(crate) fn disarm_cleanup(&self) {
        self._ownership.disarm();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuildOutputStream {
    Stdout,
    Stderr,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BuildError {
    SpawnFailed {
        revision: InputRevision,
    },
    InputWriteFailed {
        revision: InputRevision,
    },
    OutputReadFailed {
        revision: InputRevision,
        stream: BuildOutputStream,
    },
    WaitFailed {
        revision: InputRevision,
    },
    NonZeroExit {
        revision: InputRevision,
        code: i32,
    },
    Signalled {
        revision: InputRevision,
    },
    OtherFailure {
        revision: InputRevision,
    },
    TimedOut {
        revision: InputRevision,
    },
    MissingArtifact {
        revision: InputRevision,
        artifact: RelativePath,
    },
    Cancelled {
        revision: InputRevision,
    },
    CleanupFailed {
        revision: InputRevision,
    },
}

pub trait SupervisedBuildPort {
    fn start(
        &self,
        request: BuildRequest,
        cancellation: &dyn CancellationSignal,
    ) -> Result<BuildHandle, BuildError>;

    fn wait(
        &self,
        handle: &mut BuildHandle,
        cancellation: &dyn CancellationSignal,
    ) -> Result<BuildOutcome, BuildError>;

    fn cancel_and_reap(&self, handle: BuildHandle) -> Result<(), BuildError>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct StageRequest {
    pub extension: ExtensionId,
    pub manifest: RelativePath,
    pub artifact: RelativePath,
    pub build: BuildOutcome,
}

#[derive(Debug)]
pub struct StagedExtension {
    pub build_id: BuildId,
    pub extension: ExtensionId,
    pub stage: RelativePath,
    pub executable: RelativePath,
    pub manifest: ExtensionManifest,
    pub digest: ContentHash,
    pub tools: BTreeSet<String>,
    _cleanup: FallibleAdapterOwnership,
}

impl StagedExtension {
    pub(crate) fn new_for_adapter(
        request: StageRequest,
        stage: RelativePath,
        manifest: ExtensionManifest,
        tools: BTreeSet<String>,
        validate: impl Fn() -> Result<(), ()> + 'static,
        cleanup: impl Fn() -> Result<(), ()> + 'static,
    ) -> Self {
        let build_id = request.build.build_id;
        Self {
            build_id,
            extension: request.extension,
            stage,
            executable: request.artifact,
            manifest,
            digest: build_id.digest,
            tools,
            _cleanup: FallibleAdapterOwnership::new(validate, cleanup),
        }
    }

    pub(crate) fn validate_ownership(&self) -> Result<(), ()> {
        self._cleanup.validate()
    }

    pub(crate) fn disarm_cleanup(&self) {
        self._cleanup.disarm();
    }

    pub(crate) fn cleanup_owned_stage(&self) -> Result<(), ()> {
        self._cleanup.try_cleanup()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollbackCandidate {
    pub build_id: BuildId,
    pub location: RelativePath,
    pub tools: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromotionEvidence {
    pub staged: BuildId,
    pub stage: RelativePath,
    pub active: BuildId,
    pub location: RelativePath,
    pub rollback: Option<RollbackCandidate>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestoreEvidence {
    pub restored: BuildId,
    pub retained: BuildId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CandidateValidationError {
    ManifestRead {
        build_id: BuildId,
        path: RelativePath,
    },
    ManifestParse {
        build_id: BuildId,
        path: RelativePath,
    },
    ManifestDeclaration {
        build_id: BuildId,
        path: RelativePath,
        reason: ManifestValidationError,
    },
    LazyWithEvents {
        build_id: BuildId,
        path: RelativePath,
    },
    IdentityMismatch {
        build_id: BuildId,
        path: RelativePath,
        expected: ExtensionId,
        actual: ExtensionId,
    },
    MissingExecutable {
        build_id: BuildId,
        path: RelativePath,
    },
    NotRegularFile {
        build_id: BuildId,
        path: RelativePath,
    },
    NotExecutable {
        build_id: BuildId,
        path: RelativePath,
    },
    CommandMismatch {
        build_id: BuildId,
        path: RelativePath,
    },
    DigestMismatch {
        build_id: BuildId,
        path: RelativePath,
    },
    PathEscape {
        build_id: BuildId,
        path: RelativePath,
    },
    SymlinkEscape {
        build_id: BuildId,
        path: RelativePath,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstallationError {
    StageFailed {
        build_id: BuildId,
        path: RelativePath,
    },
    CrossDeviceLayout {
        build_id: BuildId,
        path: RelativePath,
    },
    RollbackExpectationUnavailable {
        build_id: BuildId,
        path: RelativePath,
    },
    PromoteFailed {
        build_id: BuildId,
        path: RelativePath,
    },
    RestoreFailed {
        build_id: BuildId,
        path: RelativePath,
    },
    DiscardFailed {
        build_id: BuildId,
        path: RelativePath,
    },
    Validation(CandidateValidationError),
}

pub trait StagedInstallationPort {
    fn stage(&self, request: StageRequest) -> Result<StagedExtension, InstallationError>;

    fn promote(&self, staged: &StagedExtension) -> Result<PromotionEvidence, InstallationError>;

    fn restore(&self, rollback: &RollbackCandidate) -> Result<RestoreEvidence, InstallationError>;

    fn discard_uncommitted(&self, staged: StagedExtension) -> Result<(), InstallationError>;
}

pub trait MonotonicClockPort {
    fn now(&self) -> MonotonicMillis;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DaemonEvidence {
    pub project: String,
    pub generation: u64,
    pub ready: bool,
    pub other_clients: usize,
    pub active_dispatches: usize,
    pub tools: Option<BTreeSet<String>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestartExpectation {
    pub project: String,
    pub extension: ExtensionId,
    pub tools: BTreeSet<String>,
    pub deadline: Option<MonotonicMillis>,
}

#[derive(Debug)]
pub struct DaemonProcess {
    _ownership: AdapterOwnership,
    adapter_state: Option<Box<dyn Any>>,
}

impl DaemonProcess {
    #[cfg(test)]
    pub(crate) fn new_for_adapter(cleanup: impl FnOnce() + 'static) -> Self {
        Self {
            _ownership: AdapterOwnership::new(cleanup),
            adapter_state: None,
        }
    }

    pub(crate) fn new_for_adapter_with_state<T: 'static>(
        state: T,
        cleanup: impl FnOnce() + 'static,
    ) -> Self {
        Self {
            _ownership: AdapterOwnership::new(cleanup),
            adapter_state: Some(Box::new(state)),
        }
    }

    pub(crate) fn adapter_state_mut<T: 'static>(&mut self) -> Option<&mut T> {
        self.adapter_state.as_mut()?.downcast_mut()
    }

    pub(crate) fn disarm_cleanup(&self) {
        self._ownership.disarm();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DaemonOperation {
    Status,
    Shutdown,
    Spawn,
    WaitReady,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DaemonControlError {
    ConnectFailed {
        project: String,
        operation: DaemonOperation,
    },
    ProtocolFailed {
        project: String,
        operation: DaemonOperation,
    },
    ShutdownFailed {
        project: String,
        operation: DaemonOperation,
    },
    SpawnFailed {
        project: String,
        operation: DaemonOperation,
    },
    WaitFailed {
        project: String,
        operation: DaemonOperation,
    },
    StatusFailed {
        project: String,
        operation: DaemonOperation,
    },
    ToolMismatch {
        project: String,
        operation: DaemonOperation,
        expected: BTreeSet<String>,
        actual: BTreeSet<String>,
    },
    Cancelled {
        project: String,
        operation: DaemonOperation,
    },
}

pub trait WorkspaceDaemonPort {
    fn status(&self) -> Result<DaemonEvidence, DaemonControlError>;

    fn shutdown(&self) -> Result<(), DaemonControlError>;

    /// Return only when the replacement can acquire workspace ownership.
    /// Synchronous implementations already release ownership during shutdown.
    fn shutdown_and_wait(
        &self,
        _cancellation: &dyn CancellationSignal,
    ) -> Result<(), DaemonControlError> {
        self.shutdown()
    }

    fn spawn(&self) -> Result<DaemonProcess, DaemonControlError>;

    fn wait_ready(
        &self,
        process: &mut DaemonProcess,
        expectation: &RestartExpectation,
        cancellation: &dyn CancellationSignal,
    ) -> Result<DaemonEvidence, DaemonControlError>;
}

struct AdapterOwnership {
    cleanup: RefCell<Option<Box<dyn FnOnce()>>>,
}

type FallibleCleanup = Box<dyn Fn() -> Result<(), ()>>;

struct FallibleAdapterOwnership {
    validate: Box<dyn Fn() -> Result<(), ()>>,
    cleanup: RefCell<Option<FallibleCleanup>>,
}

impl FallibleAdapterOwnership {
    fn new(
        validate: impl Fn() -> Result<(), ()> + 'static,
        cleanup: impl Fn() -> Result<(), ()> + 'static,
    ) -> Self {
        Self {
            validate: Box::new(validate),
            cleanup: RefCell::new(Some(Box::new(cleanup))),
        }
    }

    fn validate(&self) -> Result<(), ()> {
        (self.validate)()
    }

    fn try_cleanup(&self) -> Result<(), ()> {
        let result = self
            .cleanup
            .borrow()
            .as_ref()
            .map_or(Ok(()), |cleanup| cleanup());
        if result.is_ok() {
            self.disarm();
        }
        result
    }

    fn disarm(&self) {
        self.cleanup.borrow_mut().take();
    }
}

impl fmt::Debug for FallibleAdapterOwnership {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FallibleAdapterOwnership")
            .field("armed", &self.cleanup.borrow().is_some())
            .finish()
    }
}

impl Drop for FallibleAdapterOwnership {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.get_mut().take() {
            let _ = cleanup();
        }
    }
}

impl AdapterOwnership {
    fn new(cleanup: impl FnOnce() + 'static) -> Self {
        Self {
            cleanup: RefCell::new(Some(Box::new(cleanup))),
        }
    }

    fn disarm(&self) {
        self.cleanup.borrow_mut().take();
    }
}

impl fmt::Debug for AdapterOwnership {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AdapterOwnership")
            .field("armed", &self.cleanup.borrow().is_some())
            .finish()
    }
}

impl Drop for AdapterOwnership {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.get_mut().take() {
            cleanup();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::collections::{BTreeSet, VecDeque};
    use std::rc::Rc;

    use extension_protocol::Activation;
    use extension_protocol::manifest::{CapabilitiesSection, EventsSection};

    use super::*;

    struct TestCancellation(bool);

    impl CancellationSignal for TestCancellation {
        fn is_cancelled(&self) -> bool {
            self.0
        }
    }

    fn extension(name: &str) -> ExtensionId {
        ExtensionId::new(name)
    }

    fn path(value: &str) -> RelativePath {
        RelativePath::new(value)
    }

    fn hash(seed: u8) -> ContentHash {
        ContentHash::new([seed; 32])
    }

    fn build_id(revision: u64, seed: u8) -> BuildId {
        BuildId {
            revision: InputRevision(revision),
            digest: hash(seed),
        }
    }

    fn build_outcome(revision: u64, seed: u8) -> BuildOutcome {
        BuildOutcome {
            build_id: build_id(revision, seed),
            artifact: path("target/debug/watch_extension"),
            exit: WatchExit::Exited { code: 0 },
            stdout_bytes: 17,
            stderr_bytes: 3,
        }
    }

    fn manifest(name: &str) -> ExtensionManifest {
        ExtensionManifest {
            name: name.to_owned(),
            version: "0.1.0".to_owned(),
            command: vec!["watch_extension".to_owned()],
            activation: Activation::Eager,
            tools: Vec::new(),
            events: EventsSection::default(),
            capabilities: CapabilitiesSection::default(),
        }
    }

    fn stage_request(revision: u64, seed: u8) -> StageRequest {
        StageRequest {
            extension: extension("watch"),
            manifest: path("extensions/watch/extension.json"),
            artifact: path("target/debug/watch_extension"),
            build: build_outcome(revision, seed),
        }
    }

    fn cleanup(cleanup_calls: &Rc<Cell<usize>>) -> impl FnOnce() + 'static {
        let cleanup_calls = Rc::clone(cleanup_calls);
        move || cleanup_calls.set(cleanup_calls.get() + 1)
    }

    fn fallible_cleanup(cleanup_calls: &Rc<Cell<usize>>) -> impl Fn() -> Result<(), ()> + 'static {
        let cleanup_calls = Rc::clone(cleanup_calls);
        move || {
            cleanup_calls.set(cleanup_calls.get() + 1);
            Ok(())
        }
    }

    struct FakeChangeSubscription {
        extension: ExtensionId,
        snapshot: InputSnapshot,
        subscribe_error: RefCell<Option<ChangeSubscriptionError>>,
        scan_error: RefCell<Option<ChangeSubscriptionError>>,
        changes: RefCell<VecDeque<Result<Option<RelevantChange>, ChangeSubscriptionError>>>,
        drains: RefCell<VecDeque<Result<Vec<RelevantChange>, ChangeSubscriptionError>>>,
        cleanup_calls: Rc<Cell<usize>>,
    }

    impl ChangeSubscriptionPort for FakeChangeSubscription {
        fn subscribe(
            &self,
            request: ChangeSubscriptionRequest,
        ) -> Result<ChangeSubscription, ChangeSubscriptionError> {
            assert_eq!(request.extension, self.extension);
            if let Some(error) = self.subscribe_error.borrow_mut().take() {
                return Err(error);
            }
            Ok(ChangeSubscription::new_for_adapter(cleanup(
                &self.cleanup_calls,
            )))
        }

        fn scan_inputs(
            &self,
            _subscription: &ChangeSubscription,
        ) -> Result<InputSnapshot, ChangeSubscriptionError> {
            if let Some(error) = self.scan_error.borrow_mut().take() {
                return Err(error);
            }
            Ok(self.snapshot)
        }

        fn next_relevant_change(
            &self,
            _subscription: &mut ChangeSubscription,
        ) -> Result<Option<RelevantChange>, ChangeSubscriptionError> {
            self.changes.borrow_mut().pop_front().unwrap_or(Ok(None))
        }

        fn drain_through_barrier(
            &self,
            _subscription: &mut ChangeSubscription,
        ) -> Result<Vec<RelevantChange>, ChangeSubscriptionError> {
            self.drains
                .borrow_mut()
                .pop_front()
                .unwrap_or(Ok(Vec::new()))
        }
    }

    #[test]
    fn change_subscription_delivers_relevant_changes_and_reports_subscription_failures() {
        let selected = extension("watch");
        let source = path("extensions/watch/src/lib.rs");
        let change = RelevantChange {
            path: source.clone(),
            revision: InputRevision(8),
        };
        let subscription_wide = None;
        let fake = FakeChangeSubscription {
            extension: selected.clone(),
            snapshot: InputSnapshot {
                revision: InputRevision(7),
                digest: hash(7),
            },
            subscribe_error: RefCell::new(None),
            scan_error: RefCell::new(None),
            changes: RefCell::new(VecDeque::from([
                Ok(Some(change.clone())),
                Ok(None),
                Err(ChangeSubscriptionError::Closed {
                    extension: selected.clone(),
                    path: subscription_wide.clone(),
                }),
            ])),
            drains: RefCell::new(VecDeque::from([
                Ok(vec![change.clone()]),
                Err(ChangeSubscriptionError::DrainFailed {
                    extension: selected.clone(),
                    path: Some(source.clone()),
                }),
            ])),
            cleanup_calls: Rc::new(Cell::new(0)),
        };
        let request = ChangeSubscriptionRequest {
            extension: selected.clone(),
            roots: BTreeSet::from([path("extensions/watch")]),
        };
        let mut subscription = fake.subscribe(request.clone()).unwrap();

        assert_eq!(
            fake.scan_inputs(&subscription).unwrap(),
            InputSnapshot {
                revision: InputRevision(7),
                digest: hash(7),
            }
        );
        assert_eq!(
            fake.drain_through_barrier(&mut subscription).unwrap(),
            vec![change.clone()]
        );
        assert_eq!(
            fake.next_relevant_change(&mut subscription).unwrap(),
            Some(change)
        );
        assert_eq!(fake.next_relevant_change(&mut subscription).unwrap(), None);
        assert_eq!(
            fake.next_relevant_change(&mut subscription).unwrap_err(),
            ChangeSubscriptionError::Closed {
                extension: selected.clone(),
                path: None,
            }
        );
        assert_eq!(
            fake.drain_through_barrier(&mut subscription).unwrap_err(),
            ChangeSubscriptionError::DrainFailed {
                extension: selected.clone(),
                path: Some(source.clone()),
            }
        );

        *fake.subscribe_error.borrow_mut() = Some(ChangeSubscriptionError::SubscribeFailed {
            extension: selected.clone(),
            path: None,
        });
        assert_eq!(
            fake.subscribe(request).unwrap_err(),
            ChangeSubscriptionError::SubscribeFailed {
                extension: selected.clone(),
                path: None,
            }
        );
        *fake.scan_error.borrow_mut() = Some(ChangeSubscriptionError::ScanFailed {
            extension: selected.clone(),
            path: Some(source.clone()),
        });
        assert_eq!(
            fake.scan_inputs(&subscription).unwrap_err(),
            ChangeSubscriptionError::ScanFailed {
                extension: selected,
                path: Some(source),
            }
        );
        drop(subscription);
        assert_eq!(fake.cleanup_calls.get(), 1);
    }

    struct FakeSupervisedBuild {
        start_error: RefCell<Option<BuildError>>,
        wait_results: RefCell<VecDeque<Result<BuildOutcome, BuildError>>>,
        cleanup_error: RefCell<Option<BuildError>>,
        cleanup_calls: Rc<Cell<usize>>,
    }

    impl SupervisedBuildPort for FakeSupervisedBuild {
        fn start(
            &self,
            _request: BuildRequest,
            cancellation: &dyn CancellationSignal,
        ) -> Result<BuildHandle, BuildError> {
            if let Some(error) = self.start_error.borrow_mut().take() {
                return Err(error);
            }
            if cancellation.is_cancelled() {
                return Err(BuildError::Cancelled {
                    revision: InputRevision(11),
                });
            }
            Ok(BuildHandle::new_for_adapter(cleanup(&self.cleanup_calls)))
        }

        fn wait(
            &self,
            _handle: &mut BuildHandle,
            cancellation: &dyn CancellationSignal,
        ) -> Result<BuildOutcome, BuildError> {
            if cancellation.is_cancelled() {
                return Err(BuildError::Cancelled {
                    revision: InputRevision(11),
                });
            }
            self.wait_results
                .borrow_mut()
                .pop_front()
                .expect("a wait result is configured")
        }

        fn cancel_and_reap(&self, _handle: BuildHandle) -> Result<(), BuildError> {
            if let Some(error) = self.cleanup_error.borrow_mut().take() {
                return Err(error);
            }
            Ok(())
        }
    }

    #[test]
    fn supervised_build_reports_completion_cancellation_and_owned_failures() {
        let revision = InputRevision(11);
        let artifact = path("target/debug/watch_extension");
        let secret_argument = "--token=do-not-log";
        let request = BuildRequest {
            revision,
            extension: extension("watch"),
            artifact: artifact.clone(),
            argv: vec!["cargo".to_owned(), secret_argument.to_owned()],
        };
        assert!(
            !format!("{request:?}").contains(secret_argument),
            "direct argv must not appear in derived debug output"
        );

        let output = build_outcome(11, 11);
        let wait_errors = VecDeque::from([
            Err(BuildError::OutputReadFailed {
                revision,
                stream: BuildOutputStream::Stdout,
            }),
            Err(BuildError::OutputReadFailed {
                revision,
                stream: BuildOutputStream::Stderr,
            }),
            Err(BuildError::WaitFailed { revision }),
            Err(BuildError::NonZeroExit { revision, code: 23 }),
            Err(BuildError::Signalled { revision }),
            Err(BuildError::OtherFailure { revision }),
            Err(BuildError::TimedOut { revision }),
            Err(BuildError::MissingArtifact {
                revision,
                artifact: artifact.clone(),
            }),
        ]);
        let fake = FakeSupervisedBuild {
            start_error: RefCell::new(None),
            wait_results: RefCell::new(
                std::iter::once(Ok(output.clone()))
                    .chain(wait_errors)
                    .collect(),
            ),
            cleanup_error: RefCell::new(None),
            cleanup_calls: Rc::new(Cell::new(0)),
        };
        let active = TestCancellation(false);
        let cancelled = TestCancellation(true);
        let mut handle = fake.start(request.clone(), &active).unwrap();
        assert_eq!(fake.wait(&mut handle, &active).unwrap(), output);
        fake.cancel_and_reap(handle).unwrap();
        assert_eq!(fake.cleanup_calls.get(), 1);

        for expected in [
            BuildError::OutputReadFailed {
                revision,
                stream: BuildOutputStream::Stdout,
            },
            BuildError::OutputReadFailed {
                revision,
                stream: BuildOutputStream::Stderr,
            },
            BuildError::WaitFailed { revision },
            BuildError::NonZeroExit { revision, code: 23 },
            BuildError::Signalled { revision },
            BuildError::OtherFailure { revision },
            BuildError::TimedOut { revision },
            BuildError::MissingArtifact {
                revision,
                artifact: artifact.clone(),
            },
        ] {
            let mut handle = fake.start(request.clone(), &active).unwrap();
            assert_eq!(fake.wait(&mut handle, &active).unwrap_err(), expected);
            fake.cancel_and_reap(handle).unwrap();
        }

        let mut handle = fake.start(request.clone(), &active).unwrap();
        assert_eq!(
            fake.wait(&mut handle, &cancelled).unwrap_err(),
            BuildError::Cancelled { revision }
        );
        fake.cancel_and_reap(handle).unwrap();
        assert_eq!(
            fake.start(request.clone(), &cancelled).unwrap_err(),
            BuildError::Cancelled { revision }
        );

        for expected in [
            BuildError::SpawnFailed { revision },
            BuildError::InputWriteFailed { revision },
        ] {
            *fake.start_error.borrow_mut() = Some(expected.clone());
            assert_eq!(fake.start(request.clone(), &active).unwrap_err(), expected);
        }

        let handle = fake.start(request, &active).unwrap();
        let cleanup_calls_before_error = fake.cleanup_calls.get();
        *fake.cleanup_error.borrow_mut() = Some(BuildError::CleanupFailed { revision });
        assert_eq!(
            fake.cancel_and_reap(handle).unwrap_err(),
            BuildError::CleanupFailed { revision }
        );
        assert_eq!(fake.cleanup_calls.get(), cleanup_calls_before_error + 1);
    }

    #[derive(Clone)]
    struct InstalledExtension {
        build_id: BuildId,
        location: RelativePath,
        tools: Option<BTreeSet<String>>,
    }

    #[derive(Default)]
    struct InstallationState {
        active: Option<InstalledExtension>,
        rollback: Option<RollbackCandidate>,
        staged: BTreeSet<u64>,
    }

    struct FakeStagedInstallation {
        state: RefCell<InstallationState>,
        next_stage_error: RefCell<Option<InstallationError>>,
        next_promote_error: RefCell<Option<InstallationError>>,
        next_restore_error: RefCell<Option<InstallationError>>,
        next_discard_error: RefCell<Option<InstallationError>>,
        next_tools: RefCell<BTreeSet<String>>,
        calls: RefCell<Vec<&'static str>>,
        cleanup_calls: Rc<Cell<usize>>,
    }

    impl FakeStagedInstallation {
        fn staged(&self, build_id: BuildId) -> bool {
            self.state.borrow().staged.contains(&build_id.revision.0)
        }
    }

    impl StagedInstallationPort for FakeStagedInstallation {
        fn stage(&self, request: StageRequest) -> Result<StagedExtension, InstallationError> {
            self.calls.borrow_mut().push("stage");
            if let Some(error) = self.next_stage_error.borrow_mut().take() {
                return Err(error);
            }
            let build_id = request.build.build_id;
            self.state.borrow_mut().staged.insert(build_id.revision.0);
            Ok(StagedExtension::new_for_adapter(
                request,
                path(&format!(".tower/stages/{}", build_id.revision.0)),
                manifest("watch"),
                self.next_tools.borrow().clone(),
                || Ok(()),
                fallible_cleanup(&self.cleanup_calls),
            ))
        }

        fn promote(
            &self,
            staged: &StagedExtension,
        ) -> Result<PromotionEvidence, InstallationError> {
            self.calls.borrow_mut().push("promote");
            if let Some(error) = self.next_promote_error.borrow_mut().take() {
                return Err(error);
            }
            let mut state = self.state.borrow_mut();
            let rollback = match state.active.as_ref() {
                Some(active) => {
                    let Some(tools) = active.tools.clone() else {
                        return Err(InstallationError::RollbackExpectationUnavailable {
                            build_id: staged.build_id,
                            path: path("extensions/watch/extension.json"),
                        });
                    };
                    Some(RollbackCandidate {
                        build_id: active.build_id,
                        location: active.location.clone(),
                        tools,
                    })
                }
                None => None,
            };
            let location = path("extensions/watch/active");
            state.active = Some(InstalledExtension {
                build_id: staged.build_id,
                location: location.clone(),
                tools: Some(staged.tools.clone()),
            });
            state.rollback = rollback.clone();
            state.staged.remove(&staged.build_id.revision.0);
            staged.disarm_cleanup();
            Ok(PromotionEvidence {
                staged: staged.build_id,
                stage: staged.stage.clone(),
                active: staged.build_id,
                location,
                rollback,
            })
        }

        fn restore(
            &self,
            rollback: &RollbackCandidate,
        ) -> Result<RestoreEvidence, InstallationError> {
            self.calls.borrow_mut().push("restore");
            if let Some(error) = self.next_restore_error.borrow_mut().take() {
                return Err(error);
            }
            let mut state = self.state.borrow_mut();
            let retained = state.active.as_ref().expect("active installation").clone();
            state.active = Some(InstalledExtension {
                build_id: rollback.build_id,
                location: rollback.location.clone(),
                tools: Some(rollback.tools.clone()),
            });
            state.rollback = Some(RollbackCandidate {
                build_id: retained.build_id,
                location: retained.location,
                tools: retained.tools.expect("validated tools"),
            });
            Ok(RestoreEvidence {
                restored: rollback.build_id,
                retained: retained.build_id,
            })
        }

        fn discard_uncommitted(&self, staged: StagedExtension) -> Result<(), InstallationError> {
            self.calls.borrow_mut().push("discard");
            if let Some(error) = self.next_discard_error.borrow_mut().take() {
                return Err(error);
            }
            self.state
                .borrow_mut()
                .staged
                .remove(&staged.build_id.revision.0);
            Ok(())
        }
    }

    #[test]
    fn staged_installation_swap_preserves_active_and_single_rollback_candidates() {
        let old_tools = BTreeSet::from(["tower_watch_status".to_owned()]);
        let new_tools = BTreeSet::from([
            "tower_watch_status".to_owned(),
            "tower_watch_stop".to_owned(),
        ]);
        let old_build = build_id(20, 20);
        let fake = FakeStagedInstallation {
            state: RefCell::new(InstallationState {
                active: Some(InstalledExtension {
                    build_id: old_build,
                    location: path("extensions/watch/active"),
                    tools: Some(old_tools.clone()),
                }),
                ..InstallationState::default()
            }),
            next_stage_error: RefCell::new(None),
            next_promote_error: RefCell::new(None),
            next_restore_error: RefCell::new(None),
            next_discard_error: RefCell::new(None),
            next_tools: RefCell::new(new_tools.clone()),
            calls: RefCell::new(Vec::new()),
            cleanup_calls: Rc::new(Cell::new(0)),
        };

        let staged = fake.stage(stage_request(21, 21)).unwrap();
        assert_eq!(staged.extension, extension("watch"));
        assert_eq!(staged.executable, path("target/debug/watch_extension"));
        assert_eq!(staged.digest, hash(21));
        assert_eq!(staged.tools, new_tools);
        assert!(fake.staged(staged.build_id));
        let promotion = fake.promote(&staged).unwrap();
        assert_eq!(promotion.staged, staged.build_id);
        assert_eq!(promotion.stage, staged.stage);
        assert_eq!(promotion.active, staged.build_id);
        assert_eq!(promotion.location, path("extensions/watch/active"));
        assert_eq!(
            promotion.rollback,
            Some(RollbackCandidate {
                build_id: old_build,
                location: path("extensions/watch/active"),
                tools: old_tools.clone(),
            })
        );
        assert!(!fake.staged(staged.build_id));
        let rollback = promotion.rollback.unwrap();
        let restored = fake.restore(&rollback).unwrap();
        assert_eq!(restored.restored, rollback.build_id);
        assert_eq!(restored.retained, staged.build_id);
        assert_eq!(
            fake.state.borrow().active.as_ref().unwrap().build_id,
            old_build
        );
        assert_eq!(
            fake.state.borrow().rollback.as_ref().unwrap().build_id,
            staged.build_id
        );

        fake.state.borrow_mut().active = Some(InstalledExtension {
            build_id: old_build,
            location: path("extensions/watch/active"),
            tools: Some(BTreeSet::new()),
        });
        let empty_tools_stage = fake.stage(stage_request(22, 22)).unwrap();
        let empty_tools_promotion = fake.promote(&empty_tools_stage).unwrap();
        assert!(empty_tools_promotion.rollback.unwrap().tools.is_empty());
        assert_eq!(
            fake.state
                .borrow()
                .active
                .as_ref()
                .unwrap()
                .tools
                .as_ref()
                .unwrap(),
            &new_tools
        );

        fake.state.borrow_mut().active = None;
        let first = fake.stage(stage_request(23, 23)).unwrap();
        assert_eq!(fake.promote(&first).unwrap().rollback, None);

        fake.state.borrow_mut().active = Some(InstalledExtension {
            build_id: old_build,
            location: path("extensions/watch/active"),
            tools: None,
        });
        let unavailable = fake.stage(stage_request(24, 24)).unwrap();
        let active_before = fake.state.borrow().active.as_ref().unwrap().build_id;
        assert_eq!(
            fake.promote(&unavailable).unwrap_err(),
            InstallationError::RollbackExpectationUnavailable {
                build_id: unavailable.build_id,
                path: path("extensions/watch/extension.json"),
            }
        );
        assert_eq!(
            fake.state.borrow().active.as_ref().unwrap().build_id,
            active_before
        );
        assert!(fake.staged(unavailable.build_id));

        let discard = fake.stage(stage_request(25, 25)).unwrap();
        let cleanup_calls_before_discard = fake.cleanup_calls.get();
        fake.discard_uncommitted(discard).unwrap();
        assert!(!fake.staged(build_id(25, 25)));
        assert_eq!(fake.cleanup_calls.get(), cleanup_calls_before_discard + 1);

        let manifest_path = path("extensions/watch/extension.json");
        let validation_errors = [
            CandidateValidationError::ManifestRead {
                build_id: build_id(30, 30),
                path: manifest_path.clone(),
            },
            CandidateValidationError::ManifestParse {
                build_id: build_id(31, 31),
                path: manifest_path.clone(),
            },
            CandidateValidationError::ManifestDeclaration {
                build_id: build_id(32, 32),
                path: manifest_path.clone(),
                reason: ManifestValidationError::EmptyToolName,
            },
            CandidateValidationError::LazyWithEvents {
                build_id: build_id(33, 33),
                path: manifest_path.clone(),
            },
            CandidateValidationError::IdentityMismatch {
                build_id: build_id(34, 34),
                path: manifest_path.clone(),
                expected: extension("watch"),
                actual: extension("other"),
            },
            CandidateValidationError::MissingExecutable {
                build_id: build_id(35, 35),
                path: path("target/debug/watch_extension"),
            },
            CandidateValidationError::NotRegularFile {
                build_id: build_id(36, 36),
                path: path("target/debug/watch_extension"),
            },
            CandidateValidationError::NotExecutable {
                build_id: build_id(37, 37),
                path: path("target/debug/watch_extension"),
            },
            CandidateValidationError::CommandMismatch {
                build_id: build_id(38, 38),
                path: manifest_path.clone(),
            },
            CandidateValidationError::DigestMismatch {
                build_id: build_id(39, 39),
                path: path("target/debug/watch_extension"),
            },
            CandidateValidationError::PathEscape {
                build_id: build_id(40, 40),
                path: manifest_path.clone(),
            },
            CandidateValidationError::SymlinkEscape {
                build_id: build_id(41, 41),
                path: manifest_path.clone(),
            },
        ];
        for (index, reason) in validation_errors.into_iter().enumerate() {
            let expected = InstallationError::Validation(reason);
            *fake.next_stage_error.borrow_mut() = Some(expected.clone());
            assert_eq!(
                fake.stage(stage_request(30 + index as u64, 30 + index as u8))
                    .unwrap_err(),
                expected
            );
        }

        for expected in [
            InstallationError::StageFailed {
                build_id: build_id(42, 42),
                path: manifest_path.clone(),
            },
            InstallationError::CrossDeviceLayout {
                build_id: build_id(43, 43),
                path: path(".tower/stages/43"),
            },
        ] {
            *fake.next_stage_error.borrow_mut() = Some(expected.clone());
            assert_eq!(fake.stage(stage_request(42, 42)).unwrap_err(), expected);
        }

        let promote_failure_stage = fake.stage(stage_request(44, 44)).unwrap();
        let promote_error = InstallationError::PromoteFailed {
            build_id: promote_failure_stage.build_id,
            path: promote_failure_stage.stage.clone(),
        };
        *fake.next_promote_error.borrow_mut() = Some(promote_error.clone());
        assert_eq!(
            fake.promote(&promote_failure_stage).unwrap_err(),
            promote_error
        );
        assert!(fake.staged(promote_failure_stage.build_id));

        let restore_error = InstallationError::RestoreFailed {
            build_id: rollback.build_id,
            path: rollback.location.clone(),
        };
        fake.state.borrow_mut().rollback = Some(rollback.clone());
        *fake.next_restore_error.borrow_mut() = Some(restore_error.clone());
        assert_eq!(fake.restore(&rollback).unwrap_err(), restore_error);
        assert_eq!(rollback.build_id, old_build);
        assert_eq!(fake.state.borrow().rollback.as_ref(), Some(&rollback));

        let discard_failure_stage = fake.stage(stage_request(45, 45)).unwrap();
        let discard_build = discard_failure_stage.build_id;
        let cleanup_calls_before_error = fake.cleanup_calls.get();
        let discard_error = InstallationError::DiscardFailed {
            build_id: discard_build,
            path: discard_failure_stage.stage.clone(),
        };
        *fake.next_discard_error.borrow_mut() = Some(discard_error.clone());
        assert_eq!(
            fake.discard_uncommitted(discard_failure_stage).unwrap_err(),
            discard_error
        );
        assert!(fake.staged(discard_build));
        assert_eq!(fake.cleanup_calls.get(), cleanup_calls_before_error + 1);
        assert!(fake.state.borrow().rollback.is_some());
        assert!(fake.state.borrow().staged.len() >= 3);
        assert!(fake.calls.borrow().contains(&"stage"));
        assert!(fake.calls.borrow().contains(&"promote"));
        assert!(fake.calls.borrow().contains(&"restore"));
        assert!(fake.calls.borrow().contains(&"discard"));
    }

    struct FakeWorkspaceDaemon {
        project: String,
        statuses: RefCell<VecDeque<Result<DaemonEvidence, DaemonControlError>>>,
        shutdowns: RefCell<VecDeque<Result<(), DaemonControlError>>>,
        spawns: RefCell<VecDeque<Result<(), DaemonControlError>>>,
        waits: RefCell<VecDeque<Result<DaemonEvidence, DaemonControlError>>>,
        watcher_owns_process: Rc<Cell<bool>>,
        cleanup_calls: Rc<Cell<usize>>,
    }

    impl WorkspaceDaemonPort for FakeWorkspaceDaemon {
        fn status(&self) -> Result<DaemonEvidence, DaemonControlError> {
            self.statuses.borrow_mut().pop_front().unwrap()
        }

        fn shutdown(&self) -> Result<(), DaemonControlError> {
            self.shutdowns.borrow_mut().pop_front().unwrap()
        }

        fn spawn(&self) -> Result<DaemonProcess, DaemonControlError> {
            self.spawns.borrow_mut().pop_front().unwrap()?;
            self.watcher_owns_process.set(true);
            let watcher_owns_process = Rc::clone(&self.watcher_owns_process);
            let cleanup_calls = Rc::clone(&self.cleanup_calls);
            Ok(DaemonProcess::new_for_adapter(move || {
                watcher_owns_process.set(false);
                cleanup_calls.set(cleanup_calls.get() + 1);
            }))
        }

        fn wait_ready(
            &self,
            process: &mut DaemonProcess,
            expectation: &RestartExpectation,
            cancellation: &dyn CancellationSignal,
        ) -> Result<DaemonEvidence, DaemonControlError> {
            assert_eq!(expectation.project, self.project);
            if cancellation.is_cancelled() {
                return Err(DaemonControlError::Cancelled {
                    project: self.project.clone(),
                    operation: DaemonOperation::WaitReady,
                });
            }
            let result = self.waits.borrow_mut().pop_front().unwrap();
            if result.is_ok() {
                self.watcher_owns_process.set(false);
                process.disarm_cleanup();
            }
            result
        }
    }

    #[test]
    fn workspace_daemon_control_reports_status_restart_and_owned_failures() {
        let project = "project-7".to_owned();
        let tools = BTreeSet::from(["tower_watch_status".to_owned()]);
        let status = DaemonEvidence {
            project: project.clone(),
            generation: 4,
            ready: true,
            other_clients: 0,
            active_dispatches: 0,
            tools: Some(tools.clone()),
        };
        let restarted = DaemonEvidence {
            generation: 5,
            ..status.clone()
        };
        let errors = [
            DaemonControlError::ConnectFailed {
                project: project.clone(),
                operation: DaemonOperation::Status,
            },
            DaemonControlError::ProtocolFailed {
                project: project.clone(),
                operation: DaemonOperation::Status,
            },
            DaemonControlError::StatusFailed {
                project: project.clone(),
                operation: DaemonOperation::Status,
            },
        ];
        let shutdown_error = DaemonControlError::ShutdownFailed {
            project: project.clone(),
            operation: DaemonOperation::Shutdown,
        };
        let spawn_error = DaemonControlError::SpawnFailed {
            project: project.clone(),
            operation: DaemonOperation::Spawn,
        };
        let wait_error = DaemonControlError::WaitFailed {
            project: project.clone(),
            operation: DaemonOperation::WaitReady,
        };
        let mismatch = DaemonControlError::ToolMismatch {
            project: project.clone(),
            operation: DaemonOperation::WaitReady,
            expected: tools.clone(),
            actual: BTreeSet::new(),
        };
        let fake = FakeWorkspaceDaemon {
            project: project.clone(),
            statuses: RefCell::new(
                std::iter::once(Ok(status.clone()))
                    .chain(errors.iter().cloned().map(Err))
                    .collect(),
            ),
            shutdowns: RefCell::new(VecDeque::from([Ok(()), Err(shutdown_error.clone())])),
            spawns: RefCell::new(VecDeque::from([
                Ok(()),
                Err(spawn_error.clone()),
                Ok(()),
                Ok(()),
                Ok(()),
            ])),
            waits: RefCell::new(VecDeque::from([
                Ok(restarted.clone()),
                Err(wait_error.clone()),
                Err(mismatch.clone()),
            ])),
            watcher_owns_process: Rc::new(Cell::new(false)),
            cleanup_calls: Rc::new(Cell::new(0)),
        };
        let expectation = RestartExpectation {
            project: project.clone(),
            extension: extension("watch"),
            tools: tools.clone(),
            deadline: Some(MonotonicMillis(9_000)),
        };
        let active = TestCancellation(false);

        assert_eq!(fake.status().unwrap(), status);
        fake.shutdown().unwrap();
        let mut process = fake.spawn().unwrap();
        assert!(fake.watcher_owns_process.get());
        assert_eq!(
            fake.wait_ready(&mut process, &expectation, &active)
                .unwrap(),
            restarted
        );
        assert!(!fake.watcher_owns_process.get());
        drop(process);
        assert_eq!(fake.cleanup_calls.get(), 0);

        for expected in errors {
            assert_eq!(fake.status().unwrap_err(), expected);
        }
        assert_eq!(fake.shutdown().unwrap_err(), shutdown_error);
        assert_eq!(fake.spawn().unwrap_err(), spawn_error);

        let mut process = fake.spawn().unwrap();
        assert_eq!(
            fake.wait_ready(&mut process, &expectation, &active)
                .unwrap_err(),
            wait_error
        );
        assert!(fake.watcher_owns_process.get());
        drop(process);
        assert!(!fake.watcher_owns_process.get());
        assert_eq!(fake.cleanup_calls.get(), 1);
        let mut process = fake.spawn().unwrap();
        assert_eq!(
            fake.wait_ready(&mut process, &expectation, &active)
                .unwrap_err(),
            mismatch
        );
        assert!(fake.watcher_owns_process.get());
        drop(process);
        assert!(!fake.watcher_owns_process.get());
        assert_eq!(fake.cleanup_calls.get(), 2);
        let mut process = fake.spawn().unwrap();
        assert_eq!(
            fake.wait_ready(&mut process, &expectation, &TestCancellation(true))
                .unwrap_err(),
            DaemonControlError::Cancelled {
                project,
                operation: DaemonOperation::WaitReady,
            }
        );
        assert!(fake.watcher_owns_process.get());
        drop(process);
        assert!(!fake.watcher_owns_process.get());
        assert_eq!(fake.cleanup_calls.get(), 3);
    }

    struct FakeMonotonicClock(Cell<MonotonicMillis>);

    impl FakeMonotonicClock {
        fn advance(&self, millis: u64) {
            self.0.set(MonotonicMillis(self.0.get().0 + millis));
        }
    }

    impl MonotonicClockPort for FakeMonotonicClock {
        fn now(&self) -> MonotonicMillis {
            self.0.get()
        }
    }

    #[test]
    fn monotonic_clock_drives_guard_age_without_wall_clock_waits() {
        let clock = FakeMonotonicClock(Cell::new(MonotonicMillis(1_000)));
        let checked_at = clock.now();
        clock.advance(499);
        assert_eq!(clock.now().0 - checked_at.0, 499);
        clock.advance(1);
        assert_eq!(clock.now().0 - checked_at.0, 500);
    }
}
