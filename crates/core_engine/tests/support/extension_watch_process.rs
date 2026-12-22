use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::Shutdown;
use std::os::unix::fs::PermissionsExt as _;
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use core_engine::adapters::cli::GlobalOpts;
use core_engine::adapters::daemon::client::send_control_async;
use core_engine::adapters::daemon::socket::{socket_path, wait_for_socket};
use core_engine::adapters::daemon::wire::{
    ClientRole, ControlRequest, ControlResponse, Handshake, StatusSnapshot, read_line_capped,
    write_line,
};
use core_engine::adapters::daemon::{CapabilityReadiness, DaemonLifecycle};
use core_engine::domain::ContentHash;
use core_engine::domain::extension_watch::{BuildId, InputRevision};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tempfile::TempDir;
use tokio::io::AsyncWriteExt as _;
use tokio::net::UnixStream;

use super::process_binary::selected_binary;
use super::reconciliation_process::{
    ReconciliationProcessHarness, SlowStartInitializeConfiguration, StartupMilestone,
};

const BOUNDED_WAIT: Duration = Duration::from_secs(10);
const WORKSPACE_A_SHUTDOWN_LIMIT: Duration = Duration::from_millis(500);
const CONFIDENTIAL_SENTINEL: &str = "extension-watch-confidential-sentinel";
const STARTUP_STDOUT_SENTINEL: &str = "extension-watch-startup-stdout-secret";
const STARTUP_STDERR_SENTINEL: &str = "extension-watch-startup-stderr-secret";
const SPLIT_ARGUMENT_SECRET: &str = "extension-watch-split-argument-secret";
const EQUALS_ARGUMENT_SECRET: &str = "extension-watch-equals-argument-secret";
const ENVIRONMENT_SECRET: &str = "extension-watch-environment-secret";
const CLIENT_PAYLOAD_SECRET: &str = "extension-watch-client-payload-secret";
const ACTIVE_WORK_SECRET: &str = "extension-watch-active-work-secret";
const CHILD_STDOUT_MARKER: &str = "extension-watch-raw-child-stdout";
const CHILD_STDERR_MARKER: &str = "extension-watch-raw-child-stderr";
const CONFIDENTIAL_HELPER_RECEIPT: &str = "confidential-inputs-received";

#[derive(Debug, Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum ExtensionWatchMilestone {
    Subscribed,
    Scanned,
    Drained,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum FailedCandidateKind {
    Compile,
    Manifest,
    Executable,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) struct ExtensionWatchEvidence {
    pub(crate) startup_configuration: Value,
    pub(crate) generated_configuration_before_build: bool,
    pub(crate) startup_order: Vec<ExtensionWatchMilestone>,
    pub(crate) event_count: usize,
    pub(crate) burst_build_count: usize,
    pub(crate) queued_follow_up_build_count: usize,
    pub(crate) build_count: usize,
    pub(crate) build_ids: Vec<BuildId>,
    pub(crate) stale_build: BuildId,
    pub(crate) latest_build: BuildId,
    pub(crate) activated_build: BuildId,
    pub(crate) failed_candidate_kinds: [FailedCandidateKind; 3],
    pub(crate) installation_bytes_before_failures: Vec<u8>,
    pub(crate) installation_bytes_after_failures: [Vec<u8>; 3],
    pub(crate) failed_build_restart_counts: [u32; 3],
    pub(crate) guard_timestamps_ms: Vec<u64>,
    pub(crate) restart_count: u32,
    pub(crate) workspace_a_pid_before: u32,
    pub(crate) workspace_a_pid_after: u32,
    pub(crate) workspace_a_generation_before: u64,
    pub(crate) workspace_a_generation_after: u64,
    pub(crate) workspace_a_shutdown_elapsed: Duration,
    pub(crate) workspace_b_pid_before: u32,
    pub(crate) workspace_b_pid_after: u32,
    pub(crate) workspace_b_generation_before: u64,
    pub(crate) workspace_b_generation_after: u64,
    pub(crate) workspace_b_installation_unchanged: bool,
    pub(crate) workspace_b_session_remained_live: bool,
    pub(crate) activated_provider_tools: BTreeSet<String>,
    pub(crate) workspace_b_tools_before: BTreeSet<String>,
    pub(crate) workspace_b_tools_after: BTreeSet<String>,
    pub(crate) expected_provider_tools: BTreeSet<String>,
    pub(crate) reconnect_workspaces: BTreeSet<String>,
}

impl ExtensionWatchEvidence {
    pub(crate) fn assert_contract(self) {
        assert_eq!(self.startup_configuration["workspace"], "workspace-a");
        assert_eq!(self.startup_configuration["extension"], "hello");
        assert_eq!(self.startup_configuration["daemon_target"], "tower daemon");
        assert_eq!(
            self.startup_configuration["watched"],
            json!([
                "Cargo.lock",
                "Cargo.toml",
                "extension-src",
                "extension-src/extension.toml",
                "extension-src/inputs"
            ])
        );
        assert_eq!(self.startup_configuration["ignored"], json!([]));
        assert_eq!(self.startup_configuration["executable_basename"], "sh");
        assert_eq!(
            self.startup_configuration["argument_labels"],
            json!(["arg[0]", "arg[1]"])
        );
        assert!(
            self.generated_configuration_before_build,
            "the production formatter must print safe configuration before the first build"
        );
        assert_eq!(
            self.startup_order,
            [
                ExtensionWatchMilestone::Subscribed,
                ExtensionWatchMilestone::Scanned,
                ExtensionWatchMilestone::Drained,
            ],
            "subscription must precede the initial scan and barrier drain"
        );
        assert_eq!(self.event_count, 20, "all native save events are recorded");
        assert_eq!(
            self.burst_build_count, 1,
            "twenty saves inside the grouping window produce one build"
        );
        assert_eq!(
            self.queued_follow_up_build_count, 1,
            "a change during the blocked build queues exactly one additional build"
        );
        assert_eq!(self.build_count, self.build_ids.len());
        assert!(self.build_ids.contains(&self.stale_build));
        assert!(self.build_ids.contains(&self.latest_build));
        assert_ne!(self.stale_build, self.latest_build);
        assert_eq!(
            self.latest_build, self.activated_build,
            "the barrier-held stale result is rejected and only the latest exact BuildId activates"
        );
        assert_eq!(
            self.failed_candidate_kinds,
            [
                FailedCandidateKind::Compile,
                FailedCandidateKind::Manifest,
                FailedCandidateKind::Executable,
            ]
        );
        for bytes in &self.installation_bytes_after_failures {
            assert_eq!(
                bytes, &self.installation_bytes_before_failures,
                "compile, manifest, and executable failures preserve installed bytes"
            );
        }
        assert_eq!(self.failed_build_restart_counts, [0; 3]);
        assert!(
            self.guard_timestamps_ms
                .windows(2)
                .all(|pair| pair[0] <= pair[1]),
            "guard timestamps are recorded in observation order"
        );
        assert_eq!(self.restart_count, 1);
        assert_ne!(self.workspace_a_pid_before, self.workspace_a_pid_after);
        assert!(
            self.workspace_a_generation_after > self.workspace_a_generation_before,
            "workspace A restarts into a newer daemon generation"
        );
        assert!(
            self.workspace_a_shutdown_elapsed <= WORKSPACE_A_SHUTDOWN_LIMIT,
            "workspace A must shut down within 500 ms of its final clear guard"
        );
        assert_eq!(self.workspace_b_pid_before, self.workspace_b_pid_after);
        assert_eq!(
            self.workspace_b_generation_before,
            self.workspace_b_generation_after
        );
        assert!(self.workspace_b_installation_unchanged);
        assert!(self.workspace_b_session_remained_live);
        assert_eq!(self.workspace_b_tools_before, self.workspace_b_tools_after);
        assert_eq!(
            self.activated_provider_tools, self.expected_provider_tools,
            "the activated extension exposes the exact provider-scoped public MCP tool set"
        );
        assert_eq!(
            self.reconnect_workspaces,
            BTreeSet::from(["workspace-a".to_owned()]),
            "production reconnect guidance names only the restarted workspace"
        );
    }
}

#[derive(Debug)]
pub(crate) struct GuardDeferralEvidence {
    pub(crate) first_guard: StatusSnapshot,
    pub(crate) final_guard: Option<StatusSnapshot>,
    pub(crate) expected_reason: &'static str,
    pub(crate) observed_reason: String,
    pub(crate) expected_workspace: String,
    pub(crate) expected_extension: String,
    pub(crate) shutdowns_observed: u32,
    pub(crate) zero_shutdown_observed_at_ms: u64,
    pub(crate) retained_stage: bool,
    pub(crate) live_sessions_answered: u8,
    pub(crate) guidance: String,
    pub(crate) guard_timestamps_ms: Vec<u64>,
}

#[derive(Debug)]
pub(crate) struct ExtensionWatchClientArrivalDeferralEvidence {
    pub(crate) client_arrival: GuardDeferralEvidence,
    pub(crate) non_dedicated_workspace: GuardDeferralEvidence,
}

impl ExtensionWatchClientArrivalDeferralEvidence {
    pub(crate) fn assert_contract(self) {
        let client_arrival = self.client_arrival;
        assert_eq!(client_arrival.expected_reason, "other_clients");
        assert_eq!(
            client_arrival.first_guard.mcp_clients, 0,
            "the first activation guard must be clear before clients arrive"
        );
        assert_eq!(client_arrival.first_guard.active_dispatches, 0);
        let final_guard = client_arrival
            .final_guard
            .as_ref()
            .expect("the client-arrival case must record the lifecycle final guard");
        assert_eq!(
            final_guard.mcp_clients, 2,
            "both handshaken MCP clients must be visible to the final guard"
        );
        assert_eq!(final_guard.active_dispatches, 0);
        assert_eq!(client_arrival.guard_timestamps_ms.len(), 2);
        assert_eq!(client_arrival.live_sessions_answered, 2);
        assert_deferral_contract(&client_arrival);

        let non_dedicated = self.non_dedicated_workspace;
        assert_eq!(non_dedicated.expected_reason, "not_dedicated");
        assert_eq!(non_dedicated.first_guard.mcp_clients, 0);
        assert_eq!(non_dedicated.first_guard.active_dispatches, 0);
        assert!(
            non_dedicated.final_guard.is_none(),
            "the policy deferral is terminal at the first guard"
        );
        assert_eq!(non_dedicated.guard_timestamps_ms.len(), 1);
        assert_eq!(
            non_dedicated.live_sessions_answered, 0,
            "the workspace-policy case must remain idle"
        );
        assert_deferral_contract(&non_dedicated);
    }
}

#[derive(Debug)]
pub(crate) struct ExtensionWatchActiveDispatchDeferralEvidence {
    status_while_invocation_is_held: StatusSnapshot,
    guard: GuardSnapshotRecord,
    deferral: StatusRecord,
    shutdowns_observed: u32,
    retained_stage: bool,
    guidance: String,
    expected_workspace: String,
    status_after_release: StatusSnapshot,
    status_one_observed_at_ms: u64,
    guard_observed_at_ms: u64,
    release_observed_at_ms: u64,
    status_zero_observed_at_ms: u64,
    public_output: Vec<String>,
}

#[derive(Debug)]
struct RollbackRecoveryEvidence {
    candidate_builds: [BuildId; 2],
    restored_build: BuildId,
    installed_bytes_before: Vec<u8>,
    installed_manifest_before: Vec<u8>,
    installed_bytes_after_each_fault: [Vec<u8>; 2],
    installed_manifests_after_each_fault: [Vec<u8>; 2],
    active_builds_after_each_fault: [BuildId; 2],
    retained_failed_builds: [BuildId; 2],
    tools_before: BTreeSet<String>,
    tools_after_each_fault: [BTreeSet<String>; 2],
    launch_builds: Vec<BuildId>,
    attempts: [u64; 2],
    limits: [u64; 2],
    startup_daemon_attempted: bool,
    startup_sidecar_launched: bool,
    candidate_private_output: String,
    daemon_launches: Vec<u64>,
    reasons: Vec<String>,
    public_output: Vec<String>,
    daemon_log: String,
    redacted_values: Vec<String>,
}

#[derive(Debug)]
struct StagingCancellationEvidence {
    verified_build: BuildId,
    rollback_build: BuildId,
    active_build_after: BuildId,
    rollback_build_after: BuildId,
    active_bytes_before: Vec<u8>,
    active_bytes_after: Vec<u8>,
    rollback_bytes_before: Vec<u8>,
    rollback_bytes_after: Vec<u8>,
    staging_reader_observed: bool,
    build_descendant_reaped_while_owner_lived: bool,
    uncommitted_stage_removed: bool,
    later_launches: usize,
    later_activations: usize,
    reasons: Vec<String>,
    public_output: Vec<String>,
    redacted_values: Vec<String>,
}

#[derive(Debug)]
pub(crate) struct ExtensionWatchRollbackAndCancellationEvidence {
    rollback: RollbackRecoveryEvidence,
    cancellation: StagingCancellationEvidence,
}

#[derive(Debug)]
pub(crate) struct ExtensionWatchSharedRestartLimitEvidence {
    candidate_build: BuildId,
    rollback_build: BuildId,
    terminal_build: BuildId,
    configured_restart_attempt_limit: u64,
    actual_restart_attempts: u64,
    terminal_failure_codes: Vec<String>,
    recovery_location: PathBuf,
    healthy_baseline_bytes: Vec<u8>,
    restored_bytes: Vec<u8>,
    retained_failed_build: BuildId,
    launch_ledger: Vec<BuildId>,
    external_launch_ledger: Vec<BuildId>,
    external_launch_count: usize,
    terminal_event_count: usize,
    post_exhaustion_public_launch_count: usize,
    post_exhaustion_launch_count: usize,
}

#[derive(Debug)]
pub(crate) struct ExtensionWatchCancellationPreservationEvidence {
    verified_manifest_bytes: Vec<u8>,
    manifest_bytes_after: Vec<u8>,
    verified_binary_bytes: Vec<u8>,
    binary_bytes_after: Vec<u8>,
    verified_build: BuildId,
    build_after: BuildId,
    daemon_pid_before: u32,
    daemon_pid_after: u32,
    daemon_generation_before: u64,
    daemon_generation_after: u64,
    daemon_lifecycle_after: DaemonLifecycle,
    daemon_workspace_after: CapabilityReadiness,
    tools_before: BTreeSet<String>,
    tools_after: BTreeSet<String>,
    launch_count_before: usize,
    launch_count_after: usize,
    shutdown_count_before: u32,
    shutdown_count_after: u32,
    cancellation_acknowledged: bool,
    lazy_auto_start_observed: bool,
}

#[derive(Debug)]
pub(crate) struct ExtensionWatchDiagnosticConfidentialityEvidence {
    helper_receipt: String,
    watcher_exit_success: bool,
    failed_revision: InputRevision,
    failed_status: Value,
    stdout: Vec<String>,
    stderr: Vec<String>,
    production_logs: Vec<String>,
    canonical_workspace: String,
}

impl ExtensionWatchSharedRestartLimitEvidence {
    pub(crate) fn assert_contract(self) {
        const T018_RELIABILITY_TEST: &str =
            "one_hundred_consecutive_restart_faults_each_stop_at_the_configured_attempt_limit";

        assert_ne!(self.candidate_build, self.rollback_build);
        assert_eq!(self.terminal_build, self.rollback_build);
        assert_eq!(
            (
                self.configured_restart_attempt_limit,
                self.actual_restart_attempts,
                self.terminal_event_count,
                self.post_exhaustion_launch_count,
            ),
            (2, 2, 1, 0),
            "public evidence must use the same configured/actual/terminal/post-exhaustion row as {T018_RELIABILITY_TEST}"
        );
        assert_eq!(
            self.launch_ledger,
            [self.candidate_build, self.rollback_build],
            "the shared budget must charge exactly the candidate and rollback launches"
        );
        assert_eq!(
            self.external_launch_ledger,
            [self.candidate_build, self.rollback_build],
            "the external launcher must observe the candidate followed by the restored rollback"
        );
        assert_eq!(self.external_launch_count, 2);
        assert_eq!(
            self.terminal_failure_codes,
            ["startup_failed:42", "startup_failed:42"]
        );
        assert!(!self.recovery_location.is_absolute());
        assert!(
            self.recovery_location
                .components()
                .all(|component| !matches!(
                    component,
                    std::path::Component::ParentDir | std::path::Component::RootDir
                )),
            "recovery evidence must remain workspace-relative"
        );
        assert_eq!(self.retained_failed_build, self.candidate_build);
        assert!(!self.healthy_baseline_bytes.is_empty());
        assert_eq!(self.restored_bytes, self.healthy_baseline_bytes);
        assert_eq!(self.post_exhaustion_public_launch_count, 0);
    }
}

impl ExtensionWatchCancellationPreservationEvidence {
    pub(crate) fn assert_contract(self) {
        assert!(
            self.cancellation_acknowledged,
            "SIGINT to the watcher must receive the production clean cancellation acknowledgement"
        );
        assert_eq!(
            self.manifest_bytes_after, self.verified_manifest_bytes,
            "watcher cancellation must preserve the verified manifest bytes"
        );
        assert_eq!(
            self.binary_bytes_after, self.verified_binary_bytes,
            "watcher cancellation must preserve the verified binary bytes"
        );
        assert_eq!(
            self.build_after, self.verified_build,
            "watcher cancellation must preserve the verified BuildId"
        );
        assert_eq!(
            self.daemon_pid_after, self.daemon_pid_before,
            "bounded direct observation must retain the verified daemon PID"
        );
        assert_eq!(
            self.daemon_generation_after, self.daemon_generation_before,
            "bounded direct observation must retain the verified daemon generation"
        );
        assert_eq!(
            self.daemon_lifecycle_after,
            DaemonLifecycle::Ready,
            "bounded direct observation must retain a healthy daemon lifecycle"
        );
        assert_eq!(
            self.daemon_workspace_after,
            CapabilityReadiness::Ready,
            "bounded direct observation must retain ready workspace capabilities"
        );
        assert_eq!(
            self.tools_after, self.tools_before,
            "bounded direct observation must retain the verified public tools"
        );
        assert_eq!(
            self.launch_count_after, self.launch_count_before,
            "watcher cancellation must not launch or replace the healthy daemon"
        );
        assert_eq!(
            self.shutdown_count_after, self.shutdown_count_before,
            "watcher cancellation must not request daemon shutdown"
        );
        assert!(
            !self.lazy_auto_start_observed,
            "direct observation must not cause a lazy daemon auto-start"
        );
    }
}

impl ExtensionWatchDiagnosticConfidentialityEvidence {
    pub(crate) fn assert_contract(self) {
        assert_eq!(self.helper_receipt, CONFIDENTIAL_HELPER_RECEIPT);
        assert!(
            self.watcher_exit_success,
            "watcher must acknowledge cancellation and exit successfully"
        );
        assert_eq!(self.failed_revision, InputRevision(2));
        assert_eq!(self.failed_status["phase"], "watching");
        assert_eq!(self.failed_status["severity"], "error");
        assert_eq!(self.failed_status["reason"], "build_failed");
        assert_eq!(self.failed_status["revision"], 2);
        assert!(self.failed_status["build_id"].is_null());
        assert_eq!(self.failed_status["exit"], json!({ "exited": 17 }));
        assert_eq!(self.failed_status["executable_basename"], "sh");
        assert_eq!(
            self.failed_status["argument_labels"],
            json!(["arg[0]", "arg[1]", "arg[2]", "arg[3]", "arg[4]"])
        );

        let redacted = [
            CONFIDENTIAL_SENTINEL,
            SPLIT_ARGUMENT_SECRET,
            EQUALS_ARGUMENT_SECRET,
            ENVIRONMENT_SECRET,
            CLIENT_PAYLOAD_SECRET,
            ACTIVE_WORK_SECRET,
            CHILD_STDOUT_MARKER,
            CHILD_STDERR_MARKER,
            self.canonical_workspace.as_str(),
        ];
        for (sink_name, lines) in [
            ("stdout", self.stdout.as_slice()),
            ("stderr", self.stderr.as_slice()),
            ("logs", self.production_logs.as_slice()),
        ] {
            let captured = lines.join("\n");
            for (sensitive_index, value) in redacted.iter().enumerate() {
                // The daemon's operational log intentionally names its workspace;
                // the public watcher streams must still redact the canonical path.
                if sink_name == "logs" && sensitive_index == redacted.len() - 1 {
                    continue;
                }
                assert!(
                    !captured.contains(value),
                    "{sink_name} exposed confidential watcher diagnostic #{sensitive_index}"
                );
            }
            assert!(!captured.contains("--token"));
        }

        let log_refs = self
            .production_logs
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_private_watch_output(&self.stderr, &log_refs, &[]);
    }
}

impl ExtensionWatchRollbackAndCancellationEvidence {
    pub(crate) fn assert_contract(self) {
        let rollback = self.rollback;
        assert_ne!(rollback.candidate_builds[0], rollback.restored_build);
        assert_ne!(rollback.candidate_builds[1], rollback.restored_build);
        assert_ne!(rollback.candidate_builds[0], rollback.candidate_builds[1]);
        assert!(
            rollback.startup_daemon_attempted,
            "the startup-failure daemon candidate must actually launch"
        );
        assert!(
            rollback.startup_sidecar_launched,
            "the startup-failure candidate sidecar must actually launch"
        );
        assert!(
            [STARTUP_STDOUT_SENTINEL, STARTUP_STDERR_SENTINEL]
                .iter()
                .all(|value| rollback.candidate_private_output.contains(value)),
            "the real candidate producer must emit both injected output sentinels"
        );
        assert_eq!(
            rollback.daemon_launches,
            [1, 2, 1, 2],
            "startup candidate, first recovery, mismatch candidate, and second recovery must all launch"
        );
        for installed_bytes in &rollback.installed_bytes_after_each_fault {
            assert_eq!(installed_bytes, &rollback.installed_bytes_before);
        }
        for installed_manifest in &rollback.installed_manifests_after_each_fault {
            assert_eq!(installed_manifest, &rollback.installed_manifest_before);
        }
        assert_eq!(
            rollback.active_builds_after_each_fault, [rollback.restored_build; 2],
            "both recoveries must restore the recorded prior build identity"
        );
        assert_eq!(
            rollback.retained_failed_builds, rollback.candidate_builds,
            "rollback must retain each failed candidate as evidence"
        );
        for tools in &rollback.tools_after_each_fault {
            assert_eq!(tools, &rollback.tools_before);
        }
        assert_eq!(
            rollback.launch_builds,
            [
                rollback.candidate_builds[0],
                rollback.restored_build,
                rollback.candidate_builds[1],
                rollback.restored_build,
            ],
            "each candidate and recovery must record every consecutive daemon launch"
        );
        assert_eq!(
            rollback.attempts,
            [2, 2],
            "each public rollback run must share one candidate-to-recovery budget"
        );
        assert!(
            rollback
                .attempts
                .iter()
                .zip(&rollback.limits)
                .all(|(attempts, limit)| attempts <= limit)
        );
        assert_eq!(
            rollback
                .reasons
                .iter()
                .filter(|reason| reason.as_str() == "rollback_started")
                .count(),
            2,
            "startup failure and tool mismatch must each trigger rollback"
        );
        assert_eq!(
            rollback
                .reasons
                .windows(4)
                .filter(|reasons| {
                    *reasons
                        == [
                            "rollback_started",
                            "recovery_started",
                            "verification_started",
                            "recovered",
                        ]
                })
                .count(),
            2,
            "both deterministic faults must complete production recovery"
        );
        assert_private_watch_output(
            &rollback.public_output,
            &[&rollback.daemon_log],
            &rollback.redacted_values,
        );

        let cancellation = self.cancellation;
        assert_ne!(cancellation.verified_build, cancellation.rollback_build);
        assert_eq!(cancellation.active_build_after, cancellation.verified_build);
        assert_eq!(
            cancellation.rollback_build_after,
            cancellation.rollback_build
        );
        assert_eq!(
            cancellation.active_bytes_after,
            cancellation.active_bytes_before
        );
        assert_eq!(
            cancellation.rollback_bytes_after,
            cancellation.rollback_bytes_before
        );
        assert!(
            cancellation.staging_reader_observed,
            "SIGINT must be sent only after production staging is waiting at the barrier"
        );
        assert!(
            cancellation.build_descendant_reaped_while_owner_lived,
            "watcher teardown must not mask a leaked build descendant"
        );
        assert!(cancellation.uncommitted_stage_removed);
        assert_eq!(cancellation.later_launches, 0);
        assert_eq!(cancellation.later_activations, 0);
        assert!(cancellation.reasons.ends_with(&["cancelled".to_owned()]));
        assert_private_watch_output(
            &cancellation.public_output,
            &[],
            &cancellation.redacted_values,
        );
    }
}

fn contains_absolute_path(value: &Value) -> bool {
    match value {
        Value::String(text) => Path::new(text).is_absolute(),
        Value::Array(values) => values.iter().any(contains_absolute_path),
        Value::Object(object) => object.values().any(contains_absolute_path),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

fn assert_private_watch_output(
    lines: &[String],
    captured_logs: &[&str],
    redacted_values: &[String],
) {
    const ALLOWED_FIELDS: &[&str] = &[
        "workspace",
        "extension",
        "daemon_target",
        "watched",
        "ignored",
        "executable_basename",
        "argument_labels",
        "phase",
        "severity",
        "reason",
        "revision",
        "build_id",
        "exit",
        "other_clients",
        "active_dispatches",
        "attempts",
        "limit",
        "recovery_location",
        "reconnect_required",
        "guidance",
    ];

    let serialized_public_output = lines.join("\n");
    for (sensitive_index, value) in std::iter::once(CONFIDENTIAL_SENTINEL)
        .chain(redacted_values.iter().map(String::as_str))
        .enumerate()
    {
        assert!(
            !serialized_public_output.contains(value),
            "public watch output exposed a confidential value"
        );
        // The daemon's own operational log intentionally names its workspace.
        // Candidate-supplied output is identified by its injected sentinels;
        // public watch output must still never expose the canonical workspace.
        if sensitive_index != 3 {
            assert!(
                captured_logs.iter().all(|log| !log.contains(value)),
                "captured daemon log exposed confidential value #{sensitive_index}"
            );
        }
    }

    for line in lines {
        let record: Value = serde_json::from_str(line).expect("production-formatted watch status");
        let object = record.as_object().expect("watch status is a JSON object");
        assert!(
            object
                .keys()
                .all(|field| ALLOWED_FIELDS.contains(&field.as_str())),
            "watch status exposed a non-allowlisted field: {object:?}"
        );
        assert!(
            !contains_absolute_path(&record),
            "watch status exposed a canonical path: {object:?}"
        );
    }
}

impl ExtensionWatchActiveDispatchDeferralEvidence {
    pub(crate) fn assert_contract(self) {
        assert_eq!(self.status_while_invocation_is_held.active_dispatches, 1);
        assert_eq!(
            self.status_while_invocation_is_held.mcp_clients, 0,
            "active work must remain an independent guard conflict after its client disconnects"
        );
        assert_eq!(self.guard.snapshot.active_dispatches, 1);
        assert_eq!(self.guard.snapshot.mcp_clients, 0);
        assert_eq!(self.deferral.value["reason"], "active_dispatches");
        assert_eq!(self.deferral.value["active_dispatches"], 1);
        assert_eq!(self.deferral.value["other_clients"], 0);
        assert_eq!(
            self.shutdowns_observed, 0,
            "active work must defer activation before daemon shutdown"
        );
        assert!(
            self.retained_stage,
            "active-work deferral must retain the staged build"
        );
        assert!(self.guidance.contains("hello"));
        assert!(self.guidance.contains(&self.expected_workspace));
        assert!(!self.guidance.contains(CONFIDENTIAL_SENTINEL));
        assert!(
            self.public_output
                .iter()
                .all(|line| !line.contains(CONFIDENTIAL_SENTINEL)),
            "public watch output must not expose the invoke payload"
        );
        assert_eq!(self.status_after_release.active_dispatches, 0);
        assert!(
            self.status_one_observed_at_ms <= self.guard_observed_at_ms
                && self.guard_observed_at_ms <= self.release_observed_at_ms
                && self.release_observed_at_ms <= self.status_zero_observed_at_ms,
            "the held invocation must span status observation and guard deferral before release"
        );
    }
}

fn assert_deferral_contract(evidence: &GuardDeferralEvidence) {
    if let Some(final_guard) = &evidence.final_guard {
        assert_eq!(
            evidence.first_guard.generation, final_guard.generation,
            "deferral must not replace the daemon generation"
        );
    }
    assert_eq!(
        evidence.shutdowns_observed, 0,
        "a conflicting final guard must not request daemon shutdown"
    );
    assert!(
        evidence.retained_stage,
        "deferral must retain the staged build"
    );
    assert_eq!(
        evidence.observed_reason, evidence.expected_reason,
        "production diagnostics must preserve the exact deferral reason"
    );
    assert!(
        evidence.guidance.contains(&evidence.expected_extension),
        "manual guidance must name the selected extension"
    );
    assert!(
        evidence.guidance.contains(&evidence.expected_workspace),
        "manual guidance must name the workspace"
    );
    assert!(
        evidence
            .guard_timestamps_ms
            .windows(2)
            .all(|pair| pair[0] <= pair[1]),
        "guard snapshots must be recorded in lifecycle observation order"
    );
    assert!(
        evidence
            .guard_timestamps_ms
            .last()
            .is_some_and(|observed_at| *observed_at <= evidence.zero_shutdown_observed_at_ms),
        "zero shutdowns must be observed after the terminal lifecycle guard"
    );
}

#[derive(Clone, Debug)]
struct StatusRecord {
    observed_at: Instant,
    value: Value,
    raw: String,
}

struct WatchProcess {
    child: Child,
    statuses: Receiver<StatusRecord>,
    stdout_reader: Option<JoinHandle<Vec<String>>>,
    stderr_reader: Option<JoinHandle<Vec<String>>>,
    records: Vec<StatusRecord>,
}

struct CapturedWatchOutput {
    status: ExitStatus,
    records: Vec<StatusRecord>,
    stdout: Vec<String>,
    stderr: Vec<String>,
}

impl WatchProcess {
    fn start_subscribed(tower: &Path, workspace: &Path) -> Self {
        let mut observer = NativeEventObserver::new_recursive(&workspace.join(".tower"));
        let mut watch = Self::spawn(tower, workspace);
        watch.wait_reason("started");
        wait_for_subscription(workspace);
        observer.wait_for_watch_barrier();
        watch
    }

    fn spawn(tower: &Path, workspace: &Path) -> Self {
        Self::spawn_with_build_context(tower, workspace, &[], &[])
    }

    fn spawn_with_build_context(
        tower: &Path,
        workspace: &Path,
        build_args: &[&str],
        environment: &[(&str, &str)],
    ) -> Self {
        let mut command = Command::new(tower);
        command
            .arg("--workspace-dir")
            .arg(workspace)
            .args([
                "extension",
                "watch",
                "hello",
                "extension-src",
                "--artifact",
                "build/hello_extension",
                "--watch",
                "extension-src/inputs",
                "--",
                "/bin/sh",
                "build-extension.sh",
            ])
            .args(build_args)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", workspace)
            .env(
                "XDG_RUNTIME_DIR",
                std::env::var_os("XDG_RUNTIME_DIR").unwrap_or_default(),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (name, value) in environment {
            command.env(name, value);
        }
        let daemon_launcher = workspace.join(".tower/watch-daemon-launcher");
        if daemon_launcher.is_file() {
            command.env("TOWER_TEST_BIN", daemon_launcher);
        }
        let mut child = command
            .spawn()
            .expect("launch public extension watch command");
        let stdout = child.stdout.take().expect("capture extension watch stdout");
        let stderr = child.stderr.take().expect("capture extension watch stderr");
        let (sender, statuses) = mpsc::channel();
        let stdout_reader = std::thread::Builder::new()
            .name("watch-stdout-reader".to_owned())
            .spawn(move || {
                BufReader::new(stdout)
                    .lines()
                    .map(|line| line.expect("read extension watch stdout"))
                    .collect()
            })
            .expect("spawn watch stdout reader");
        let stderr_reader = std::thread::Builder::new()
            .name("watch-status-reader".to_owned())
            .spawn(move || {
                let mut lines = Vec::new();
                for line in BufReader::new(stderr).lines() {
                    let line = line.expect("read extension watch diagnostic");
                    if let Ok(value) = serde_json::from_str::<Value>(&line) {
                        let _ = sender.send(StatusRecord {
                            observed_at: Instant::now(),
                            value,
                            raw: line.clone(),
                        });
                    }
                    lines.push(line);
                }
                lines
            })
            .expect("spawn watch status reader");
        Self {
            child,
            statuses,
            stdout_reader: Some(stdout_reader),
            stderr_reader: Some(stderr_reader),
            records: Vec::new(),
        }
    }

    fn wait_reason(&mut self, reason: &str) -> StatusRecord {
        let deadline = Instant::now() + BOUNDED_WAIT;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let record = self
                .statuses
                .recv_timeout(remaining)
                .unwrap_or_else(|error| {
                    let status = self.child.try_wait().expect("poll failed watch command");
                    let reasons = self
                        .records
                        .iter()
                        .map(|record| record.value["reason"].clone())
                        .collect::<Vec<_>>();
                    panic!(
                        "timed out waiting for watch reason {reason}: {error}; status={status:?}; reasons={reasons:?}"
                    )
                });
            let matched = record.value["reason"] == reason;
            self.records.push(record.clone());
            if matched {
                return record;
            }
        }
    }

    fn wait_for_exit(&mut self) -> ExitStatus {
        let deadline = Instant::now() + BOUNDED_WAIT;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll extension watch process") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "extension watch process exceeded its exit deadline"
            );
            std::thread::yield_now();
        }
    }

    fn interrupt(&mut self) {
        let status = Command::new("kill")
            .args(["-INT", &self.child.id().to_string()])
            .status()
            .expect("signal extension watch process");
        assert!(status.success(), "SIGINT delivery failed");
    }

    fn is_running(&mut self) -> bool {
        self.child
            .try_wait()
            .expect("poll extension watch process")
            .is_none()
    }

    fn observe_for(&mut self, duration: Duration) -> Vec<StatusRecord> {
        let deadline = Instant::now() + duration;
        let mut observed = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match self.statuses.recv_timeout(remaining) {
                Ok(record) => {
                    self.records.push(record.clone());
                    observed.push(record);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => break,
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    std::thread::sleep(remaining);
                    break;
                }
            }
        }
        observed
    }

    fn finish(self) -> (ExitStatus, Vec<StatusRecord>, Vec<String>) {
        let captured = self.finish_streams();
        (captured.status, captured.records, captured.stderr)
    }

    fn finish_streams(mut self) -> CapturedWatchOutput {
        let status = self.wait_for_exit();
        while let Ok(record) = self.statuses.try_recv() {
            self.records.push(record);
        }
        let stdout = self
            .stdout_reader
            .take()
            .expect("watch stdout reader exists")
            .join()
            .expect("join watch stdout reader");
        let stderr = self
            .stderr_reader
            .take()
            .expect("watch stderr reader exists")
            .join()
            .expect("join watch stderr reader");
        CapturedWatchOutput {
            status,
            records: self.records.clone(),
            stdout,
            stderr,
        }
    }
}

impl Drop for WatchProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

struct DaemonProcess {
    child: Child,
}

impl DaemonProcess {
    fn spawn(tower: &Path, workspace: &Path) -> Self {
        let log =
            File::create(workspace.join(".tower/daemon.log")).expect("create daemon process log");
        let child = Command::new(tower)
            .arg("daemon")
            .arg("--workspace-dir")
            .arg(workspace)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", workspace)
            .env(
                "XDG_RUNTIME_DIR",
                std::env::var_os("XDG_RUNTIME_DIR").unwrap_or_default(),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(log))
            .spawn()
            .expect("spawn production daemon");
        Self { child }
    }

    fn wait_for_exit(&mut self, deadline: Instant) {
        loop {
            if self
                .child
                .try_wait()
                .expect("poll production daemon")
                .is_some()
            {
                return;
            }
            assert!(Instant::now() < deadline, "daemon did not exit in time");
            std::thread::yield_now();
        }
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[derive(Clone, Debug)]
struct GuardSnapshotRecord {
    observed_at: Instant,
    snapshot: StatusSnapshot,
}

#[derive(Default)]
struct GuardProxyState {
    status_requests: usize,
    snapshots: Vec<GuardSnapshotRecord>,
    second_status_waiting: bool,
    release_second_status: bool,
    shutdown_requests: u32,
}

struct GuardStatusProxy {
    socket: PathBuf,
    backend: PathBuf,
    state: Arc<(Mutex<GuardProxyState>, Condvar)>,
    stop: Arc<AtomicBool>,
    listener: Option<JoinHandle<()>>,
    restored: bool,
}

impl GuardStatusProxy {
    fn install(workspace: &Path, block_second_status: bool) -> Self {
        let socket = socket_path(workspace);
        let backend = socket.with_file_name(".g");
        fs::rename(&socket, &backend).expect("move daemon socket behind guard proxy");
        let listener = StdUnixListener::bind(&socket).expect("bind guard status proxy");
        listener
            .set_nonblocking(true)
            .expect("make guard status proxy nonblocking");

        let state = Arc::new((Mutex::new(GuardProxyState::default()), Condvar::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let listener_state = Arc::clone(&state);
        let listener_stop = Arc::clone(&stop);
        let listener_backend = backend.clone();
        let listener_thread = std::thread::Builder::new()
            .name("watch-guard-status-proxy".to_owned())
            .spawn(move || {
                while !listener_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((client, _)) => {
                            let connection_state = Arc::clone(&listener_state);
                            let connection_backend = listener_backend.clone();
                            std::thread::spawn(move || {
                                proxy_daemon_connection(
                                    client,
                                    &connection_backend,
                                    block_second_status,
                                    &connection_state,
                                );
                            });
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            std::thread::yield_now();
                        }
                        Err(error) => panic!("guard status proxy accept failed: {error}"),
                    }
                }
            })
            .expect("spawn guard status proxy");

        Self {
            socket,
            backend,
            state,
            stop,
            listener: Some(listener_thread),
            restored: false,
        }
    }

    fn wait_for_snapshot(&self, index: usize) -> GuardSnapshotRecord {
        let deadline = Instant::now() + BOUNDED_WAIT;
        let (lock, changed) = &*self.state;
        let state = lock.lock().expect("lock guard proxy state");
        let (state, timeout) = changed
            .wait_timeout_while(
                state,
                deadline.saturating_duration_since(Instant::now()),
                |state| state.snapshots.len() <= index,
            )
            .expect("wait for guard snapshot");
        assert!(
            state.snapshots.len() > index,
            "guard snapshot {index} was not observed; timeout={timeout:?}"
        );
        state.snapshots[index].clone()
    }

    fn wait_for_second_status_request(&self) {
        let deadline = Instant::now() + BOUNDED_WAIT;
        let (lock, changed) = &*self.state;
        let state = lock.lock().expect("lock guard proxy state");
        let (state, timeout) = changed
            .wait_timeout_while(
                state,
                deadline.saturating_duration_since(Instant::now()),
                |state| !state.second_status_waiting,
            )
            .expect("wait for final guard request");
        assert!(
            state.second_status_waiting,
            "final guard request was not held; timeout={timeout:?}"
        );
    }

    fn release_second_status(&self) {
        let (lock, changed) = &*self.state;
        let mut state = lock.lock().expect("lock guard proxy state");
        state.release_second_status = true;
        changed.notify_all();
    }

    fn shutdown_requests(&self) -> u32 {
        self.state
            .0
            .lock()
            .expect("lock guard proxy state")
            .shutdown_requests
    }

    fn restore(mut self) {
        self.stop_and_restore();
    }

    fn stop_and_restore(&mut self) {
        if self.restored {
            return;
        }
        self.stop.store(true, Ordering::Release);
        if let Some(listener) = self.listener.take() {
            listener.join().expect("join guard status proxy");
        }
        if self.socket.exists() {
            fs::remove_file(&self.socket).expect("remove guard status proxy socket");
        }
        if self.backend.exists() {
            fs::rename(&self.backend, &self.socket).expect("restore daemon socket path");
        }
        self.restored = true;
    }
}

impl Drop for GuardStatusProxy {
    fn drop(&mut self) {
        self.stop_and_restore();
    }
}

fn proxy_daemon_connection(
    mut client: StdUnixStream,
    backend: &Path,
    block_second_status: bool,
    state: &Arc<(Mutex<GuardProxyState>, Condvar)>,
) {
    let handshake_line = read_std_line(&mut client).expect("read proxied daemon handshake");
    let handshake: Handshake =
        serde_json::from_str(&handshake_line).expect("decode proxied daemon handshake");
    let mut daemon = StdUnixStream::connect(backend).expect("connect proxied daemon socket");
    daemon
        .write_all(handshake_line.as_bytes())
        .expect("forward daemon handshake");

    if handshake.role == ClientRole::Control {
        proxy_control_request(&mut client, &mut daemon, block_second_status, state);
        return;
    }

    let mut client_to_daemon = client.try_clone().expect("clone proxied client stream");
    let mut daemon_writer = daemon.try_clone().expect("clone proxied daemon stream");
    let writer = std::thread::spawn(move || {
        let _ = std::io::copy(&mut client_to_daemon, &mut daemon_writer);
        let _ = daemon_writer.shutdown(Shutdown::Write);
    });
    let _ = std::io::copy(&mut daemon, &mut client);
    let _ = writer.join();
}

fn proxy_control_request(
    client: &mut StdUnixStream,
    daemon: &mut StdUnixStream,
    block_second_status: bool,
    state: &Arc<(Mutex<GuardProxyState>, Condvar)>,
) {
    let request_line = read_std_line(client).expect("read proxied control request");
    let request: ControlRequest =
        serde_json::from_str(&request_line).expect("decode proxied control request");
    if matches!(request, ControlRequest::Status) {
        let (lock, changed) = &**state;
        let mut proxy = lock.lock().expect("lock guard proxy state");
        proxy.status_requests += 1;
        if block_second_status && proxy.status_requests == 2 {
            proxy.second_status_waiting = true;
            changed.notify_all();
            proxy = changed
                .wait_while(proxy, |state| !state.release_second_status)
                .expect("hold final guard status request");
        }
        drop(proxy);
    } else if matches!(request, ControlRequest::Shutdown) {
        state
            .0
            .lock()
            .expect("lock guard proxy state")
            .shutdown_requests += 1;
    }

    daemon
        .write_all(request_line.as_bytes())
        .expect("forward daemon control request");
    let response_line = read_std_line(daemon).expect("read proxied control response");
    if matches!(request, ControlRequest::Status) {
        let response: ControlResponse =
            serde_json::from_str(&response_line).expect("decode proxied control response");
        let ControlResponse::Status(snapshot) = response else {
            panic!("proxied status request returned a non-status response")
        };
        let (lock, changed) = &**state;
        lock.lock()
            .expect("lock guard proxy state")
            .snapshots
            .push(GuardSnapshotRecord {
                observed_at: Instant::now(),
                snapshot,
            });
        changed.notify_all();
    }
    client
        .write_all(response_line.as_bytes())
        .expect("forward daemon control response");
}

fn read_std_line(stream: &mut StdUnixStream) -> std::io::Result<String> {
    let mut bytes = Vec::new();
    loop {
        let mut byte = [0_u8; 1];
        let count = stream.read(&mut byte)?;
        if count == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "daemon socket closed before newline",
            ));
        }
        bytes.push(byte[0]);
        if byte[0] == b'\n' {
            return String::from_utf8(bytes)
                .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error));
        }
    }
}

pub(crate) struct ExtensionWatchProcessHarness {
    tower: PathBuf,
    root: TempDir,
}

impl ExtensionWatchProcessHarness {
    pub(crate) fn new() -> Self {
        let root = tempfile::Builder::new()
            .prefix("extension-watch-process-")
            .tempdir()
            .expect("create extension-watch process root");
        Self {
            tower: selected_binary("TOWER_PRODUCTION_BIN"),
            root,
        }
    }

    pub(crate) fn run(self) -> ExtensionWatchEvidence {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create extension-watch fixture runtime");

        runtime.block_on(async {
            let mut reconciliation =
                ReconciliationProcessHarness::new(SlowStartInitializeConfiguration::Block);
            reconciliation.start_generation().await;
            let deadline = Instant::now() + BOUNDED_WAIT;
            reconciliation
                .await_milestone(StartupMilestone::CatchUpBlocked, deadline)
                .await;
            reconciliation.release_probe().await;
            reconciliation
                .await_milestone(StartupMilestone::CatchUpReleased, deadline)
                .await;
            reconciliation.shutdown_and_await_release(deadline).await;
            reconciliation
                .await_milestone(StartupMilestone::ResourcesReleased, deadline)
                .await;
        });

        let workspace_a = self.root.path().join("workspace-a");
        let workspace_b = self.root.path().join("workspace-b");
        prepare_workspace(&workspace_a);
        prepare_workspace(&workspace_b);
        let installation_a = installed_artifact(&workspace_a);
        let installation_b = installed_artifact(&workspace_b);
        let installation_bytes_before_failures =
            fs::read(&installation_a).expect("read initial workspace A installation");
        let workspace_b_installation_before =
            fs::read(&installation_b).expect("read initial workspace B installation");

        let mut daemon_a = DaemonProcess::spawn(&self.tower, &workspace_a);
        let mut daemon_b = DaemonProcess::spawn(&self.tower, &workspace_b);
        let status_a_before = runtime.block_on(wait_ready_status(&workspace_a));
        let status_b_before = runtime.block_on(wait_ready_status(&workspace_b));
        let workspace_a_pid_before = daemon_a.child.id();
        let workspace_b_pid_before = daemon_b.child.id();
        let workspace_a_generation_before = status_a_before.generation;
        let workspace_b_generation_before = status_b_before.generation;
        let mut workspace_b_mcp = runtime.block_on(connect_mcp(&workspace_b));
        let workspace_b_tools_before = runtime.block_on(list_tools(&mut workspace_b_mcp, 10));

        write_build_mode(&workspace_a, "compile");
        clear_build_observations(&workspace_a);
        let mut startup_observer = NativeEventObserver::new_recursive(&workspace_a.join(".tower"));
        let mut watch = WatchProcess::spawn(&self.tower, &workspace_a);
        let started = watch.wait_reason("started");
        let build_log_was_empty = build_log_lines(&workspace_a).is_empty();
        assert!(!started.raw.contains(CONFIDENTIAL_SENTINEL));
        let mut startup_order = Vec::new();
        wait_for_subscription(&workspace_a);
        startup_order.push(ExtensionWatchMilestone::Subscribed);

        startup_observer.wait_for_watch_barrier();
        startup_order.push(ExtensionWatchMilestone::Scanned);

        let mut installation_bytes_after_failures = Vec::new();
        let mut failed_build_restart_counts = Vec::new();
        let mut revision_before_burst = 0;
        for (kind, mode) in [
            (FailedCandidateKind::Compile, "compile"),
            (FailedCandidateKind::Manifest, "manifest"),
            (FailedCandidateKind::Executable, "executable"),
        ] {
            write_build_mode(&workspace_a, mode);
            if kind == FailedCandidateKind::Manifest {
                fs::write(
                    workspace_a.join("extension-src/extension.toml"),
                    "this is not valid toml",
                )
                .expect("write malformed candidate manifest");
            }
            trigger_save(&workspace_a, &format!("failure-{mode}.rs"), mode);
            let reason = if kind == FailedCandidateKind::Compile {
                "build_failed"
            } else {
                "validation_failed"
            };
            let failure = watch.wait_reason(reason);
            revision_before_burst = failure.value["revision"]
                .as_u64()
                .expect("failed candidate status revision");
            installation_bytes_after_failures.push(
                fs::read(&installation_a).expect("read installation after candidate failure"),
            );
            let current = runtime.block_on(status(&workspace_a));
            failed_build_restart_counts.push(u32::from(
                current.generation != workspace_a_generation_before,
            ));
            if kind == FailedCandidateKind::Manifest {
                write_hello_manifest(&workspace_a.join("extension-src/extension.toml"));
            }
        }

        write_build_mode(&workspace_a, "success");
        fs::write(workspace_a.join(".tower/build-block"), b"blocked").expect("arm build barrier");
        clear_build_observations(&workspace_a);

        let expected_burst_paths = (0..20)
            .map(|ordinal| format!("burst-{ordinal}.rs"))
            .collect::<BTreeSet<_>>();
        let mut burst_observer =
            NativeEventObserver::new(&workspace_a.join("extension-src/inputs"));
        for (ordinal, name) in expected_burst_paths.iter().enumerate() {
            trigger_save(
                &workspace_a,
                name,
                &format!("pub const SAVE_{ordinal}: usize = {ordinal};\n"),
            );
        }
        let observed_burst_paths = burst_observer.wait_for_names(&expected_burst_paths);
        let first_build = watch.wait_reason("build_started");
        let production_event_count = first_build.value["revision"]
            .as_u64()
            .expect("burst build revision")
            .checked_sub(revision_before_burst)
            .expect("watch revisions are monotonic") as usize;
        let event_count = observed_burst_paths.len();
        assert!(
            production_event_count >= event_count,
            "the production subscription must consume every native burst save"
        );
        wait_for_path(&workspace_a.join(".tower/build-blocked"), true);
        startup_order.push(ExtensionWatchMilestone::Drained);
        let burst_build_count = build_log_lines(&workspace_a).len();

        let mut native_observer =
            NativeEventObserver::new(&workspace_a.join("extension-src/inputs"));
        trigger_save(
            &workspace_a,
            "stale-result.rs",
            "pub fn supersede_the_blocked_build() {}\n",
        );
        native_observer.wait_for("stale-result.rs");
        fs::remove_file(workspace_a.join(".tower/build-block")).expect("release build barrier");
        let stale = watch.wait_reason("stale_build");
        let second_build = watch.wait_reason("build_started");
        let latest_succeeded = watch.wait_reason("build_succeeded");
        let first_guard = watch.wait_reason("guard_checked");
        let final_guard = watch.wait_reason("guard_checked");
        let _reconnect = watch.wait_reason("reconnect_required");
        daemon_a.wait_for_exit(Instant::now() + BOUNDED_WAIT);
        let workspace_a_shutdown_elapsed = final_guard.observed_at.elapsed();
        let activated = watch.wait_reason("activated");

        let status_a_after = runtime.block_on(wait_ready_status(&workspace_a));
        let workspace_a_pid_after = wait_for_daemon_pid(&workspace_a, workspace_a_pid_before);
        let activated_provider_tools = runtime.block_on(async {
            let mut connection = connect_mcp(&workspace_a).await;
            provider_tools(&list_tools(&mut connection, 20).await, "hello")
        });
        let expected_provider_tools = BTreeSet::from(["tower_hello_greet".to_owned()]);

        let workspace_b_tools_after = runtime.block_on(list_tools(&mut workspace_b_mcp, 11));
        let workspace_b_session_remained_live = runtime.block_on(async {
            let response = call_tool(
                &mut workspace_b_mcp,
                12,
                "tower_hello_greet",
                json!({"name": "Workspace B"}),
            )
            .await;
            response.get("result").is_some()
        });
        let status_b_after = runtime.block_on(status(&workspace_b));
        let workspace_b_pid_after = wait_for_daemon_pid(&workspace_b, 0);
        let workspace_b_installation_unchanged = fs::read(&installation_b)
            .expect("read final workspace B installation")
            == workspace_b_installation_before;

        watch.interrupt();
        let _cancelled = watch.wait_reason("cancelled");
        let (watch_exit, mut final_records, final_lines) = watch.finish();
        assert!(watch_exit.success(), "watch command did not cancel cleanly");
        assert!(
            final_lines
                .iter()
                .all(|line| !line.contains(CONFIDENTIAL_SENTINEL)),
            "generated configuration or reconnect output exposed confidential input"
        );

        let all_records = std::mem::take(&mut final_records);
        let queued_follow_up_build_count = all_records
            .iter()
            .filter(|record| {
                record.value["reason"] == "build_started"
                    && record.value["revision"].as_u64() > first_build.value["revision"].as_u64()
            })
            .count();
        let latest_build = record_build_id(&latest_succeeded);
        let stale_build = BuildId {
            revision: InputRevision(
                first_build.value["revision"]
                    .as_u64()
                    .expect("stale build revision"),
            ),
            digest: ContentHash::new(
                Sha256::digest(
                    fs::read(workspace_a.join(".tower/build-artifact-1"))
                        .expect("read retained stale build artifact"),
                )
                .into(),
            ),
        };
        let mut build_ids = all_records
            .iter()
            .filter(|record| record.value["reason"] == "build_succeeded")
            .map(record_build_id)
            .collect::<Vec<_>>();
        build_ids.push(stale_build);
        let activated_build = record_build_id(&activated);
        let installed_digest = ContentHash::new(
            Sha256::digest(fs::read(&installation_a).expect("read activated artifact")).into(),
        );
        assert_eq!(
            activated_build.digest, installed_digest,
            "activated BuildId must exactly identify installed bytes"
        );
        assert_eq!(
            second_build.value["revision"].as_u64(),
            Some(latest_build.revision.0)
        );
        assert_eq!(stale.value["revision"], first_build.value["revision"]);

        let reconnect_workspaces = all_records
            .iter()
            .filter(|record| record.value["reason"] == "reconnect_required")
            .filter_map(|record| {
                let guidance = record.value["guidance"].as_str()?;
                assert!(!guidance.contains("workspace-b"), "{guidance}");
                guidance
                    .contains("workspace-a")
                    .then(|| "workspace-a".to_owned())
            })
            .collect();
        let guard_started = first_guard.observed_at;
        let guard_timestamps_ms = all_records
            .iter()
            .filter(|record| record.value["reason"] == "guard_checked")
            .map(|record| {
                record
                    .observed_at
                    .saturating_duration_since(guard_started)
                    .as_millis() as u64
            })
            .collect();

        runtime.block_on(shutdown(&workspace_a));
        runtime.block_on(shutdown(&workspace_b));
        daemon_b.wait_for_exit(Instant::now() + BOUNDED_WAIT);

        ExtensionWatchEvidence {
            startup_configuration: started.value,
            generated_configuration_before_build: build_log_was_empty,
            startup_order,
            event_count,
            burst_build_count,
            queued_follow_up_build_count,
            build_count: build_ids.len(),
            build_ids,
            stale_build,
            latest_build,
            activated_build,
            failed_candidate_kinds: [
                FailedCandidateKind::Compile,
                FailedCandidateKind::Manifest,
                FailedCandidateKind::Executable,
            ],
            installation_bytes_before_failures,
            installation_bytes_after_failures: installation_bytes_after_failures
                .try_into()
                .expect("three failed candidates"),
            failed_build_restart_counts: failed_build_restart_counts
                .try_into()
                .expect("three failed candidates"),
            guard_timestamps_ms,
            restart_count: status_a_after
                .generation
                .checked_sub(workspace_a_generation_before)
                .and_then(|count| u32::try_from(count).ok())
                .expect("workspace A daemon generation must increase within u32 range"),
            workspace_a_pid_before,
            workspace_a_pid_after,
            workspace_a_generation_before,
            workspace_a_generation_after: status_a_after.generation,
            workspace_a_shutdown_elapsed,
            workspace_b_pid_before,
            workspace_b_pid_after,
            workspace_b_generation_before,
            workspace_b_generation_after: status_b_after.generation,
            workspace_b_installation_unchanged,
            workspace_b_session_remained_live,
            activated_provider_tools,
            workspace_b_tools_before,
            workspace_b_tools_after,
            expected_provider_tools,
            reconnect_workspaces,
        }
    }

    fn run_client_arrival_deferral(self) -> ExtensionWatchClientArrivalDeferralEvidence {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create extension-watch deferral runtime");

        runtime.block_on(async {
            let mut reconciliation =
                ReconciliationProcessHarness::new(SlowStartInitializeConfiguration::Block);
            reconciliation.start_generation().await;
            let deadline = Instant::now() + BOUNDED_WAIT;
            reconciliation
                .await_milestone(StartupMilestone::CatchUpBlocked, deadline)
                .await;
            reconciliation.release_probe().await;
            reconciliation
                .await_milestone(StartupMilestone::CatchUpReleased, deadline)
                .await;
            reconciliation.shutdown_and_await_release(deadline).await;
            reconciliation
                .await_milestone(StartupMilestone::ResourcesReleased, deadline)
                .await;
        });

        let client_workspace = self.root.path().join("client");
        let policy_workspace = self.root.path().join("policy");
        let client_arrival =
            run_guard_deferral_case(&self.tower, &client_workspace, true, true, &runtime);
        let non_dedicated_workspace =
            run_guard_deferral_case(&self.tower, &policy_workspace, false, false, &runtime);

        ExtensionWatchClientArrivalDeferralEvidence {
            client_arrival,
            non_dedicated_workspace,
        }
    }

    fn run_active_dispatch_deferral(self) -> ExtensionWatchActiveDispatchDeferralEvidence {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("create extension-watch active-dispatch runtime");
        let workspace = self.root.path().join("active-dispatch");
        prepare_workspace(&workspace);
        let gate = workspace.join(".tower/test-helper-gate");
        fs::create_dir_all(&gate).expect("create test-helper gate directory");
        install_gated_test_helper(&workspace, &gate);
        clear_build_observations(&workspace);

        let mut daemon = DaemonProcess::spawn(&self.tower, &workspace);
        runtime.block_on(wait_ready_status(&workspace));
        let evidence_started = Instant::now();
        let mut invocation = runtime.block_on(connect_mcp(&workspace));
        let tools = runtime.block_on(list_tools(&mut invocation, 79));
        assert!(
            tools.contains("tower_test_helper_echo"),
            "the real gated test-helper tool was not registered: {tools:?}"
        );
        runtime.block_on(async {
            write_line(
                &mut invocation,
                &json!({
                    "jsonrpc": "2.0",
                    "id": 80,
                    "method": "tools/call",
                    "params": {
                        "name": "tower_test_helper_echo",
                        "arguments": {"message": CONFIDENTIAL_SENTINEL}
                    }
                })
                .to_string(),
            )
            .await
            .expect("invoke the real gated test-helper tool");
        });
        let early_response = runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_millis(250),
                read_line_capped(&mut invocation, 1 << 20),
            )
            .await
        });
        let daemon_log = fs::read_to_string(workspace.join(".tower/daemon.log"))
            .unwrap_or_else(|error| format!("<unreadable daemon log: {error}>"));
        assert!(
            early_response.is_err(),
            "gated invocation completed before admission was observed: {early_response:?}; daemon log: {daemon_log}"
        );
        wait_for_path(&gate.join("invoke_tool_entered"), true);
        let admitted = runtime.block_on(wait_for_status(&workspace, |snapshot| {
            snapshot.active_dispatches == 1
        }));
        assert_eq!(admitted.active_dispatches, 1);

        drop(invocation);
        let status_while_invocation_is_held = runtime
            .block_on(wait_for_status(&workspace, |snapshot| {
                snapshot.mcp_clients == 0 && snapshot.active_dispatches == 1
            }));
        let status_one_observed_at_ms = evidence_started.elapsed().as_millis() as u64;

        let proxy = GuardStatusProxy::install(&workspace, false);
        let mut watch = WatchProcess::spawn(&self.tower, &workspace);
        watch.wait_reason("started");
        wait_for_subscription(&workspace);
        trigger_save(
            &workspace,
            "active-dispatch.rs",
            "pub fn activation_waits_for_active_work() {}\n",
        );
        watch.wait_reason("build_succeeded");
        let guard = proxy.wait_for_snapshot(0);
        let deferral = watch.wait_reason("active_dispatches");
        assert_eq!(guard.snapshot.active_dispatches, 1);
        assert_eq!(deferral.value["active_dispatches"], 1);

        let retained_stage = fs::read_dir(workspace.join(".tower/extension-watch/staging"))
            .expect("read retained staging root")
            .filter_map(Result::ok)
            .any(|entry| entry.path().is_dir());
        let expected_workspace = workspace
            .file_name()
            .and_then(|name| name.to_str())
            .expect("fixture workspace has a UTF-8 name")
            .to_owned();
        let guidance = deferral.value["guidance"]
            .as_str()
            .expect("active-dispatch deferral has production guidance")
            .to_owned();
        let (watch_exit, _, public_output) = watch.finish();
        assert!(watch_exit.success(), "watch command did not defer cleanly");
        let shutdowns_observed = proxy.shutdown_requests();
        let guard_observed_at_ms = guard
            .observed_at
            .saturating_duration_since(evidence_started)
            .as_millis() as u64;
        proxy.restore();

        let release_observed_at_ms = evidence_started.elapsed().as_millis() as u64;
        release_test_helper_gate(&gate, "invoke_tool_release");
        let status_after_release = runtime.block_on(wait_for_status(&workspace, |snapshot| {
            snapshot.active_dispatches == 0
        }));
        let status_zero_observed_at_ms = evidence_started.elapsed().as_millis() as u64;
        runtime.block_on(shutdown(&workspace));
        daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);

        ExtensionWatchActiveDispatchDeferralEvidence {
            status_while_invocation_is_held,
            guard,
            deferral,
            shutdowns_observed,
            retained_stage,
            guidance,
            expected_workspace,
            status_after_release,
            status_one_observed_at_ms,
            guard_observed_at_ms,
            release_observed_at_ms,
            status_zero_observed_at_ms,
            public_output,
        }
    }
}

fn run_guard_deferral_case(
    tower: &Path,
    workspace: &Path,
    dedicated_workspace: bool,
    connect_clients: bool,
    runtime: &tokio::runtime::Runtime,
) -> GuardDeferralEvidence {
    prepare_workspace(workspace);
    if !dedicated_workspace {
        let config_path = workspace.join(".tower/config.toml");
        let config = fs::read_to_string(&config_path).expect("read workspace configuration");
        fs::write(
            &config_path,
            config.replace("dedicated_workspace = true", "dedicated_workspace = false"),
        )
        .expect("configure non-dedicated workspace");
    }
    write_build_mode(workspace, "success");
    clear_build_observations(workspace);

    let mut daemon = DaemonProcess::spawn(tower, workspace);
    runtime.block_on(wait_ready_status(workspace));
    let proxy = GuardStatusProxy::install(workspace, connect_clients);
    let evidence_started = Instant::now();
    let mut watch = WatchProcess::spawn(tower, workspace);
    watch.wait_reason("started");
    wait_for_subscription(workspace);
    trigger_save(
        workspace,
        "deferral.rs",
        "pub fn activation_must_be_deferred() {}\n",
    );
    watch.wait_reason("build_succeeded");

    let first_guard_record = proxy.wait_for_snapshot(0);
    if dedicated_workspace {
        let first_guard_status = watch.wait_reason("guard_checked");
        assert_eq!(
            first_guard_status.value["other_clients"].as_u64(),
            u64::try_from(first_guard_record.snapshot.mcp_clients).ok(),
            "the public first-guard diagnostic must describe the recorded daemon snapshot"
        );
    }

    let mut clients = Vec::new();
    let (final_guard_record, deferral) = if connect_clients {
        proxy.wait_for_second_status_request();
        clients.push(runtime.block_on(connect_mcp(workspace)));
        clients.push(runtime.block_on(connect_mcp(workspace)));
        proxy.release_second_status();
        let final_guard_record = proxy.wait_for_snapshot(1);
        let deferral = watch.wait_reason("other_clients");
        assert_eq!(
            deferral.value["other_clients"].as_u64(),
            u64::try_from(final_guard_record.snapshot.mcp_clients).ok(),
            "the public deferral diagnostic must describe the recorded final guard"
        );
        (Some(final_guard_record), deferral)
    } else {
        let deferral = watch.wait_reason("not_dedicated");
        (None, deferral)
    };

    let live_sessions_answered = clients
        .iter_mut()
        .enumerate()
        .map(|(index, client)| {
            let tools = runtime.block_on(list_tools(client, 100 + index as u64));
            u8::from(!tools.is_empty())
        })
        .sum();
    let retained_stage = fs::read_dir(workspace.join(".tower/extension-watch/staging"))
        .expect("read retained staging root")
        .filter_map(Result::ok)
        .any(|entry| entry.path().is_dir());
    let expected_workspace = workspace
        .file_name()
        .and_then(|name| name.to_str())
        .expect("fixture workspace has a UTF-8 name")
        .to_owned();
    let expected_extension = "hello".to_owned();
    let expected_reason = if connect_clients {
        "other_clients"
    } else {
        "not_dedicated"
    };
    let observed_reason = deferral.value["reason"]
        .as_str()
        .expect("deferral status has a stable reason")
        .to_owned();
    let guidance = deferral.value["guidance"]
        .as_str()
        .expect("deferral status has production guidance")
        .to_owned();
    let mut guard_timestamps_ms = vec![
        first_guard_record
            .observed_at
            .saturating_duration_since(evidence_started)
            .as_millis() as u64,
    ];
    if let Some(record) = &final_guard_record {
        guard_timestamps_ms.push(
            record
                .observed_at
                .saturating_duration_since(evidence_started)
                .as_millis() as u64,
        );
    }

    let (watch_exit, _, _) = watch.finish();
    assert!(watch_exit.success(), "watch command did not defer cleanly");
    let shutdowns_observed = proxy.shutdown_requests();
    let zero_shutdown_observed_at_ms = evidence_started.elapsed().as_millis() as u64;
    drop(clients);
    proxy.restore();
    runtime.block_on(shutdown(workspace));
    daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);

    GuardDeferralEvidence {
        first_guard: first_guard_record.snapshot,
        final_guard: final_guard_record.map(|record| record.snapshot),
        expected_reason,
        observed_reason,
        expected_workspace,
        expected_extension,
        shutdowns_observed,
        zero_shutdown_observed_at_ms,
        retained_stage,
        live_sessions_answered,
        guidance,
        guard_timestamps_ms,
    }
}

struct NativeEventObserver {
    receiver: Receiver<notify::Result<notify::Event>>,
    _watcher: notify::RecommendedWatcher,
}

impl NativeEventObserver {
    fn new(path: &Path) -> Self {
        Self::with_mode(path, notify::RecursiveMode::NonRecursive)
    }

    fn new_recursive(path: &Path) -> Self {
        Self::with_mode(path, notify::RecursiveMode::Recursive)
    }

    fn with_mode(path: &Path, mode: notify::RecursiveMode) -> Self {
        use notify::Watcher as _;
        let (sender, receiver) = mpsc::channel();
        let mut watcher = notify::recommended_watcher(move |event| {
            let _ = sender.send(event);
        })
        .expect("create native event observer");
        watcher
            .watch(path, mode)
            .expect("watch native save fixture");
        Self {
            receiver,
            _watcher: watcher,
        }
    }

    fn wait_for(&mut self, name: &str) {
        self.wait_for_path("fixture save", |path| {
            path.file_name().is_some_and(|candidate| candidate == name)
        });
    }

    fn wait_for_names(&mut self, expected: &BTreeSet<String>) -> BTreeSet<String> {
        let deadline = Instant::now() + BOUNDED_WAIT;
        let mut observed = BTreeSet::new();
        while observed.len() < expected.len() {
            let event = self
                .receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("native burst ledger was incomplete: {error}"))
                .expect("native watcher returned an error");
            for path in event.paths {
                if let Some(name) = path.file_name().and_then(|name| name.to_str())
                    && expected.contains(name)
                {
                    observed.insert(name.to_owned());
                }
            }
        }
        observed
    }

    fn wait_for_watch_barrier(&mut self) {
        self.wait_for_path("production watch barrier", |path| {
            path.extension()
                .is_some_and(|extension| extension == "tmp_write")
                && path
                    .components()
                    .any(|component| component.as_os_str() == "watch-barriers")
        });
    }

    fn wait_for_path(&mut self, description: &str, predicate: impl Fn(&Path) -> bool) {
        let deadline = Instant::now() + BOUNDED_WAIT;
        loop {
            let event = self
                .receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    panic!("native watcher did not observe {description}: {error}")
                })
                .expect("native watcher returned an error");
            if event.paths.iter().any(|path| predicate(path)) {
                return;
            }
        }
    }
}

fn prepare_workspace(workspace: &Path) {
    fs::create_dir_all(workspace.join(".tower/extensions/hello"))
        .expect("create installed extension directory");
    fs::create_dir_all(workspace.join("extension-src/inputs"))
        .expect("create extension source inputs");
    fs::create_dir_all(workspace.join("build")).expect("create build output directory");
    fs::write(
        workspace.join(".tower/config.toml"),
        "[daemon]\nidle_timeout_secs = 300\n\n[extension_watch]\ndedicated_workspace = true\ngrouping_interval_ms = 75\nrestart_attempt_limit = 3\n",
    )
    .expect("write workspace configuration");
    fs::write(
        workspace.join("extension-src/inputs/private.rs"),
        format!("pub const PRIVATE: &str = \"{CONFIDENTIAL_SENTINEL}\";\n"),
    )
    .expect("write confidential watched input");

    let hello = super::workspace_root().join("target/debug/hello_extension");
    assert!(hello.is_file(), "build workspace binaries before this test");
    fs::copy(&hello, workspace.join(".tower/fixture-hello")).expect("copy build fixture binary");
    fs::copy(&hello, installed_artifact(workspace)).expect("seed installed extension binary");
    let mut installed_build_id = Vec::with_capacity(40);
    installed_build_id.extend_from_slice(&0_u64.to_le_bytes());
    installed_build_id.extend_from_slice(&Sha256::digest(
        fs::read(&hello).expect("read hello build fixture"),
    ));
    fs::write(
        workspace.join(".tower/extensions/hello/.tower-build-id"),
        installed_build_id,
    )
    .expect("seed installed extension build identity");
    write_hello_manifest(&workspace.join("extension-src/extension.toml"));
    write_hello_manifest(&workspace.join(".tower/extensions/hello/extension.toml"));
    fs::write(
        workspace.join("build-extension.sh"),
        r#"set -eu
count_file=.tower/build-count
count=0
if test -f "$count_file"; then count=$(cat "$count_file"); fi
count=$((count + 1))
printf '%s' "$count" > "$count_file"
mode=$(cat .tower/build-mode)
printf 'start:%s:%s\n' "$count" "$mode" >> .tower/build.log
if test -f .tower/build-block; then
  printf 'blocked' > .tower/build-blocked
  while test -f .tower/build-block; do sleep 0.01; done
fi
if test "$mode" = confidentiality; then
  test "$#" -eq 3
  test "$1" = --token
  test "$2" = extension-watch-split-argument-secret
  case "$3" in
    --token=*) equals_secret=${3#--token=} ;;
    *) exit 98 ;;
  esac
  test "$equals_secret" = extension-watch-equals-argument-secret
  test "${WATCH_SENSITIVE_TOKEN:-}" = extension-watch-environment-secret
  printf 'confidential-inputs-received' > .tower/confidential-helper-receipt
  workspace=$(pwd -P)
  printf '%s:%s:%s:%s:%s:%s:%s\n' \
    'extension-watch-raw-child-stdout' "$2" "$equals_secret" "$WATCH_SENSITIVE_TOKEN" \
    'extension-watch-client-payload-secret' 'extension-watch-active-work-secret' "$workspace"
  printf '%s:%s:%s:%s:%s:%s:%s\n' \
    'extension-watch-raw-child-stderr' "$2" "$equals_secret" "$WATCH_SENSITIVE_TOKEN" \
    'extension-watch-client-payload-secret' 'extension-watch-active-work-secret' "$workspace" >&2
  exit 17
fi
if test "$mode" = compile; then exit 17; fi
if test "$mode" = startup; then
  workspace=$(pwd -P)
  printf '#!/bin/sh\nprintf launched > "%s"\nprintf "%%s\\n" "%s"\nprintf "%%s: %%s\\n" "%s" "%s" >&2\nexit 42\n' \
    "$workspace/.tower/candidate-sidecar-launched" \
    'extension-watch-startup-stdout-secret' \
    'extension-watch-startup-stderr-secret' \
    "$workspace" > build/hello_extension
else
  cp .tower/fixture-hello build/hello_extension
fi
if test "$mode" = cancellation; then
  sleep 300 &
  printf '%s' "$!" > .tower/build-descendant-pid
fi
if test "$mode" = executable; then chmod 0644 build/hello_extension; else chmod 0755 build/hello_extension; fi
cp build/hello_extension ".tower/build-artifact-$count"
"#,
    )
    .expect("write build subprocess fixture");
    write_build_mode(workspace, "success");
}

fn install_watch_daemon_launcher(tower: &Path, workspace: &Path) {
    let tower = tower
        .canonicalize()
        .expect("canonicalize tower binary for daemon launcher");
    assert!(
        !tower.as_os_str().as_encoded_bytes().contains(&b'\''),
        "test daemon launcher does not support single quotes in the tower path"
    );
    let workspace = workspace
        .canonicalize()
        .expect("canonicalize workspace for daemon launcher");
    assert!(
        !workspace.as_os_str().as_encoded_bytes().contains(&b'\''),
        "test daemon launcher does not support single quotes in the workspace path"
    );
    let launcher = workspace.join(".tower/watch-daemon-launcher");
    fs::write(
        &launcher,
        format!(
            r#"#!/bin/sh
set -eu
workspace='{}'
tower='{}'
count_file="$workspace/.tower/watch-daemon-launch-count"
count=0
if test -f "$count_file"; then count=$(cat "$count_file"); fi
count=$((count + 1))
printf '%s' "$count" > "$count_file"
printf '%s\n' "$count" >> "$workspace/.tower/watch-daemon-launches"
mode_file="$workspace/.tower/watch-daemon-launch-mode"
mode=normal
if test -f "$mode_file"; then mode=$(cat "$mode_file"); rm -f "$mode_file"; fi
case "$mode" in
  startup_fail)
    printf launched > "$workspace/.tower/candidate-daemon-startup-attempted"
    set +e
    "$workspace/build/hello_extension" \
      > "$workspace/.tower/candidate-private.stdout" \
      2> "$workspace/.tower/candidate-private.stderr"
    candidate_status=$?
    set -e
    printf '%s' "$candidate_status" > "$workspace/.tower/candidate-sidecar-launched"
    test "$candidate_status" -eq 42 || exit 99
    exit 42
    ;;
  tool_mismatch_barrier)
    printf blocked > "$workspace/.tower/candidate-daemon-blocked"
    while test ! -f "$workspace/.tower/candidate-daemon-release"; do sleep 0.01; done
    ;;
esac
exec "$tower" "$@"
"#,
            workspace.display(),
            tower.display()
        ),
    )
    .expect("write deterministic daemon launcher");
    let mut permissions = fs::metadata(&launcher)
        .expect("read daemon launcher metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&launcher, permissions).expect("make daemon launcher executable");
}

fn install_persistently_failing_watch_daemon_launcher(
    workspace: &Path,
    external_launch_ledger: &Path,
) {
    let workspace = workspace
        .canonicalize()
        .expect("canonicalize workspace for persistent daemon launcher");
    assert!(
        !workspace.as_os_str().as_encoded_bytes().contains(&b'\''),
        "test daemon launcher does not support single quotes in the workspace path"
    );
    assert!(
        !external_launch_ledger
            .as_os_str()
            .as_encoded_bytes()
            .contains(&b'\''),
        "test daemon launcher does not support single quotes in the ledger path"
    );
    let launcher = workspace.join(".tower/watch-daemon-launcher");
    fs::write(
        &launcher,
        format!(
            r#"#!/bin/sh
set -eu
build_id_hex=$(od -An -v -tx1 '{}/.tower/extensions/hello/.tower-build-id' | tr -d ' \n')
printf '%s\t%s\n' "$build_id_hex" startup_failed:42 >> '{}'
exit 42
"#,
            workspace.display(),
            external_launch_ledger.display()
        ),
    )
    .expect("write persistent daemon startup fault");
    let mut permissions = fs::metadata(&launcher)
        .expect("read persistent daemon launcher metadata")
        .permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&launcher, permissions)
        .expect("make persistent daemon launcher executable");
}

fn install_gated_test_helper(workspace: &Path, gate: &Path) {
    let extension_dir = workspace.join(".tower/extensions/test_helper");
    fs::create_dir_all(&extension_dir).expect("create test-helper extension directory");
    let binary = super::workspace_root().join("target/debug/test_helper_extension");
    assert!(
        binary.is_file(),
        "build the test-helper extension before this test"
    );
    let manifest = format!(
        "name = \"test_helper\"\nversion = \"0.1.0\"\ncommand = [\"/usr/bin/env\", \"TOWER_TEST_HELPER_GATE=invokeTool\", \"TOWER_TEST_HELPER_CONTROL_DIR={}\", \"{}\"]\nactivation = \"eager\"\n\n[[tools]]\nname = \"echo\"\ndescription = \"Echo params through the real gated test helper.\"\nschema_json = \"{}\"\n",
        gate.display(),
        binary.display(),
        "{}"
    );
    fs::write(extension_dir.join("extension.toml"), manifest)
        .expect("write gated test-helper manifest");
}

fn release_test_helper_gate(control_dir: &Path, marker: &str) {
    let staged = control_dir.join(format!(".{marker}.tmp"));
    fs::write(&staged, []).expect("stage test-helper gate release");
    fs::rename(staged, control_dir.join(marker)).expect("publish test-helper gate release");
}

fn write_hello_manifest(path: &Path) {
    fs::write(
        path,
        r#"name = "hello"
version = "0.1.0"
command = ["hello_extension"]
activation = "lazy"

[[tools]]
name = "greet"
description = "Return a greeting."
schema_json = '{"type":"object","properties":{"name":{"type":"string"}}}'
"#,
    )
    .expect("write hello extension manifest");
}

fn installed_artifact(workspace: &Path) -> PathBuf {
    workspace.join(".tower/extensions/hello/hello_extension")
}

fn write_build_mode(workspace: &Path, mode: &str) {
    fs::write(workspace.join(".tower/build-mode"), mode).expect("select build fixture mode");
}

fn clear_build_observations(workspace: &Path) {
    for path in [".tower/build.log", ".tower/build-blocked"] {
        let path = workspace.join(path);
        if path.exists() {
            fs::remove_file(path).expect("clear build observation");
        }
    }
    fs::write(workspace.join(".tower/build-count"), b"0").expect("reset build count");
}

fn build_log_lines(workspace: &Path) -> Vec<String> {
    fs::read_to_string(workspace.join(".tower/build.log"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn trigger_save(workspace: &Path, name: &str, content: &str) {
    fs::write(workspace.join("extension-src/inputs").join(name), content)
        .expect("write native watcher input");
}

fn wait_for_path(path: &Path, present: bool) {
    let deadline = Instant::now() + BOUNDED_WAIT;
    while path.exists() != present {
        assert!(
            Instant::now() < deadline,
            "path state did not converge: {path:?}"
        );
        std::thread::yield_now();
    }
}

fn wait_for_fifo_reader(path: &Path) -> File {
    use rustix::fs::{Mode, OFlags};

    let deadline = Instant::now() + BOUNDED_WAIT;
    loop {
        match rustix::fs::open(
            path,
            OFlags::WRONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(writer) => return File::from(writer),
            Err(rustix::io::Errno::NXIO) if Instant::now() < deadline => {
                std::thread::yield_now();
            }
            Err(error) => panic!("observe staging FIFO reader before deadline: {error}"),
        }
    }
}

fn wait_for_subscription(workspace: &Path) {
    let root = workspace.join(".tower/watch-barriers");
    let deadline = Instant::now() + BOUNDED_WAIT;
    loop {
        let subscribed = fs::read_dir(&root).ok().is_some_and(|entries| {
            entries
                .filter_map(Result::ok)
                .any(|entry| entry.path().is_dir())
        });
        if subscribed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "watch subscription was not installed"
        );
        std::thread::yield_now();
    }
}

async fn wait_ready_status(workspace: &Path) -> StatusSnapshot {
    wait_for_socket(&socket_path(workspace), BOUNDED_WAIT)
        .await
        .expect("daemon binds its public socket");
    let deadline = Instant::now() + BOUNDED_WAIT;
    loop {
        let current = status(workspace).await;
        if matches!(
            current.lifecycle,
            core_engine::adapters::daemon::DaemonLifecycle::Ready
        ) && matches!(
            current.workspace,
            core_engine::adapters::daemon::CapabilityReadiness::Ready
        ) {
            return current;
        }
        assert!(
            Instant::now() < deadline,
            "daemon did not become ready: {current:?}"
        );
        tokio::task::yield_now().await;
    }
}

async fn status(workspace: &Path) -> StatusSnapshot {
    let response = send_control_async(
        &GlobalOpts {
            workspace_dir: Some(workspace.to_owned()),
            extensions_dir: None,
        },
        ControlRequest::Status,
    )
    .await
    .expect("read daemon status");
    let ControlResponse::Status(status) = response else {
        panic!("daemon returned a non-status response")
    };
    status
}

async fn wait_for_status(
    workspace: &Path,
    predicate: impl Fn(&StatusSnapshot) -> bool,
) -> StatusSnapshot {
    let deadline = Instant::now() + BOUNDED_WAIT;
    loop {
        let current = status(workspace).await;
        if predicate(&current) {
            return current;
        }
        assert!(
            Instant::now() < deadline,
            "daemon status did not reach the expected state: {current:?}"
        );
        tokio::task::yield_now().await;
    }
}

async fn shutdown(workspace: &Path) {
    let _ = send_control_async(
        &GlobalOpts {
            workspace_dir: Some(workspace.to_owned()),
            extensions_dir: None,
        },
        ControlRequest::Shutdown,
    )
    .await;
}

async fn connect_mcp(workspace: &Path) -> UnixStream {
    let mut stream = wait_for_socket(&socket_path(workspace), Duration::from_secs(5))
        .await
        .expect("connect public MCP socket");
    stream
        .write_all(Handshake::new(ClientRole::Mcp).to_line().as_bytes())
        .await
        .expect("send MCP handshake");
    write_line(
        &mut stream,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "extension-watch-process", "version": "1"}
            }
        })
        .to_string(),
    )
    .await
    .expect("send MCP initialize");
    read_line_capped(&mut stream, 1 << 20)
        .await
        .expect("read MCP initialize")
        .expect("daemon returned MCP initialize response");
    stream
}

async fn list_tools(stream: &mut UnixStream, id: u64) -> BTreeSet<String> {
    write_line(
        stream,
        &json!({"jsonrpc":"2.0","id":id,"method":"tools/list","params":{}}).to_string(),
    )
    .await
    .expect("list public MCP tools");
    let response: Value = serde_json::from_str(
        &read_line_capped(stream, 1 << 20)
            .await
            .expect("read tools/list")
            .expect("daemon returned tools/list response"),
    )
    .expect("decode tools/list response");
    response["result"]["tools"]
        .as_array()
        .expect("tools/list result")
        .iter()
        .map(|tool| tool["name"].as_str().expect("public tool name").to_owned())
        .collect()
}

async fn call_tool(stream: &mut UnixStream, id: u64, name: &str, arguments: Value) -> Value {
    write_line(
        stream,
        &json!({
            "jsonrpc":"2.0",
            "id":id,
            "method":"tools/call",
            "params":{"name":name,"arguments":arguments}
        })
        .to_string(),
    )
    .await
    .expect("call public MCP tool");
    serde_json::from_str(
        &read_line_capped(stream, 1 << 20)
            .await
            .expect("read tools/call")
            .expect("daemon returned tools/call response"),
    )
    .expect("decode tools/call response")
}

fn provider_tools(tools: &BTreeSet<String>, provider: &str) -> BTreeSet<String> {
    let prefix = format!("tower_{provider}_");
    tools
        .iter()
        .filter(|tool| tool.starts_with(&prefix))
        .cloned()
        .collect()
}

fn record_build_id(record: &StatusRecord) -> BuildId {
    let wire = record
        .value
        .get("build_id")
        .and_then(Value::as_object)
        .unwrap_or_else(|| panic!("status has no BuildId: {}", record.raw));
    let revision = wire["revision"].as_u64().expect("BuildId revision");
    let digest = wire["digest"].as_str().expect("BuildId digest");
    let mut bytes = [0_u8; 32];
    assert_eq!(digest.len(), 64, "SHA-256 digest width");
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&digest[index * 2..index * 2 + 2], 16)
            .expect("lowercase hexadecimal BuildId digest");
    }
    BuildId {
        revision: InputRevision(revision),
        digest: ContentHash::new(bytes),
    }
}

fn read_installed_build_id(path: &Path) -> BuildId {
    let bytes = fs::read(path).expect("read installed build identity");
    build_id_from_wire_bytes(&bytes)
}

fn build_id_from_wire_bytes(bytes: &[u8]) -> BuildId {
    assert_eq!(bytes.len(), 40, "installed BuildId wire width");
    let revision = u64::from_le_bytes(bytes[..8].try_into().expect("BuildId revision bytes"));
    let digest: [u8; 32] = bytes[8..].try_into().expect("BuildId digest bytes");
    BuildId {
        revision: InputRevision(revision),
        digest: ContentHash::new(digest),
    }
}

fn parse_external_launch_record(record: &str) -> (BuildId, String) {
    let (encoded_build_id, failure_code) = record
        .split_once('\t')
        .expect("external launch record contains build identity and failure code");
    assert_eq!(
        encoded_build_id.len(),
        80,
        "external BuildId hex wire width"
    );
    let mut bytes = [0_u8; 40];
    for (index, byte) in bytes.iter_mut().enumerate() {
        let offset = index * 2;
        *byte = u8::from_str_radix(&encoded_build_id[offset..offset + 2], 16)
            .expect("external BuildId hex byte");
    }
    (build_id_from_wire_bytes(&bytes), failure_code.to_owned())
}

fn process_is_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn wait_for_daemon_pid(workspace: &Path, excluded: u32) -> u32 {
    let expected = workspace.as_os_str().as_encoded_bytes();
    let deadline = Instant::now() + BOUNDED_WAIT;
    loop {
        let mut matches = fs::read_dir("/proc")
            .expect("read procfs")
            .filter_map(Result::ok)
            .filter_map(|entry| entry.file_name().to_string_lossy().parse::<u32>().ok())
            .filter(|pid| *pid != excluded)
            .filter(|pid| {
                let command = fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
                command
                    .windows(expected.len())
                    .any(|window| window == expected)
                    && command
                        .split(|byte| *byte == 0)
                        .any(|argument| argument == b"daemon")
            })
            .collect::<Vec<_>>();
        matches.sort_unstable();
        matches.dedup();
        if let [pid] = matches.as_slice() {
            return *pid;
        }
        assert!(
            Instant::now() < deadline,
            "could not identify unique daemon PID for {}: {matches:?}",
            workspace.display()
        );
        std::thread::yield_now();
    }
}

pub(crate) fn run_watch_extension_scenario() -> ExtensionWatchEvidence {
    ExtensionWatchProcessHarness::new().run()
}

pub(crate) fn run_watch_extension_client_arrival_deferral_scenario()
-> ExtensionWatchClientArrivalDeferralEvidence {
    ExtensionWatchProcessHarness::new().run_client_arrival_deferral()
}

pub(crate) fn run_watch_extension_active_dispatch_deferral_scenario()
-> ExtensionWatchActiveDispatchDeferralEvidence {
    ExtensionWatchProcessHarness::new().run_active_dispatch_deferral()
}

pub(crate) fn run_watch_extension_rollback_and_cancellation_scenario()
-> ExtensionWatchRollbackAndCancellationEvidence {
    let harness = ExtensionWatchProcessHarness::new();
    let rollback_workspace = harness.root.path().join("rollback-recovery");
    let cancellation_workspace = harness.root.path().join("staging-cancellation");
    let rollback = run_rollback_recovery_case(&harness.tower, &rollback_workspace);
    let cancellation = run_staging_cancellation_case(&harness.tower, &cancellation_workspace);
    ExtensionWatchRollbackAndCancellationEvidence {
        rollback,
        cancellation,
    }
}

pub(crate) fn run_watch_extension_shared_restart_limit_scenario()
-> ExtensionWatchSharedRestartLimitEvidence {
    let harness = ExtensionWatchProcessHarness::new();
    let workspace = harness.root.path().join("shared-restart-limit");
    let external_launch_ledger = harness.root.path().join("daemon-launches.log");
    assert!(!external_launch_ledger.starts_with(&workspace));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create shared restart-limit runtime");

    prepare_workspace(&workspace);
    let configuration = workspace.join(".tower/config.toml");
    let configuration_body = fs::read_to_string(&configuration)
        .expect("read shared restart-limit configuration")
        .replace("restart_attempt_limit = 3", "restart_attempt_limit = 2");
    fs::write(&configuration, configuration_body)
        .expect("configure the shared two-attempt restart limit");

    let active = workspace.join(".tower/extensions/hello");
    let active_binary = active.join("hello_extension");
    let healthy_bytes = fs::read(&active_binary).expect("read healthy baseline bytes");
    let rollback_build = read_installed_build_id(&active.join(".tower-build-id"));
    let mut healthy_daemon = DaemonProcess::spawn(&harness.tower, &workspace);
    runtime.block_on(wait_ready_status(&workspace));

    let source_manifest = workspace.join("extension-src/extension.toml");
    let eager_manifest = fs::read_to_string(&source_manifest)
        .expect("read candidate manifest")
        .replace("activation = \"lazy\"", "activation = \"eager\"");
    fs::write(&source_manifest, eager_manifest).expect("write eager candidate manifest");
    write_build_mode(&workspace, "success");
    install_persistently_failing_watch_daemon_launcher(&workspace, &external_launch_ledger);

    let mut watch = WatchProcess::start_subscribed(&harness.tower, &workspace);
    trigger_save(
        &workspace,
        "shared-restart-limit.rs",
        "pub fn exhausts_the_shared_restart_budget() {}\n",
    );

    let built = watch.wait_reason("build_succeeded");
    let candidate_build = record_build_id(&built);
    let candidate_launch = watch.wait_reason("restart_started");
    let rollback_launch = watch.wait_reason("recovery_started");
    let terminal = watch.wait_reason("recovery_failed");
    healthy_daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);

    let configured_restart_attempt_limit = terminal.value["limit"]
        .as_u64()
        .expect("terminal configured restart-attempt limit");
    let actual_restart_attempts = terminal.value["attempts"]
        .as_u64()
        .expect("terminal actual restart-attempt count");
    let recovery_location = PathBuf::from(
        terminal.value["recovery_location"]
            .as_str()
            .expect("terminal safe recovery location"),
    );
    assert!(!recovery_location.is_absolute());
    assert!(
        recovery_location.components().all(|component| !matches!(
            component,
            std::path::Component::ParentDir | std::path::Component::RootDir
        )),
        "terminal recovery evidence must remain workspace-relative"
    );
    let launch_ledger = vec![
        record_build_id(&candidate_launch),
        record_build_id(&rollback_launch),
    ];
    let restored_bytes = fs::read(&active_binary).expect("read restored healthy bytes");
    let recovery_root = recovery_location
        .parent()
        .expect("terminal recovery location has an extension watch root");
    let retained_failed_build =
        read_installed_build_id(&workspace.join(recovery_root).join("failed/.tower-build-id"));

    let external_launch_records = fs::read_to_string(&external_launch_ledger)
        .expect("read external daemon launch ledger")
        .lines()
        .map(parse_external_launch_record)
        .collect::<Vec<_>>();
    let external_launch_count = external_launch_records.len();
    let external_launch_ids = external_launch_records
        .iter()
        .map(|(build_id, _)| *build_id)
        .collect::<Vec<_>>();
    let terminal_failure_codes = external_launch_records
        .into_iter()
        .map(|(_, failure_code)| failure_code)
        .collect::<Vec<_>>();
    let quiet_records = watch.observe_for(Duration::from_millis(250));
    let post_exhaustion_public_launch_count = quiet_records
        .iter()
        .filter(|record| {
            matches!(
                record.value["reason"].as_str(),
                Some("restart_started" | "recovery_started")
            )
        })
        .count();
    let launch_count_after_quiet_window = fs::read_to_string(&external_launch_ledger)
        .expect("read external daemon launch ledger after quiet window")
        .lines()
        .count();
    let post_exhaustion_launch_count =
        launch_count_after_quiet_window.saturating_sub(external_launch_count);

    watch.wait_for_exit();
    let (_exit, records, _public_output) = watch.finish();
    let terminal_event_count = records
        .iter()
        .filter(|record| record.value["reason"] == "recovery_failed")
        .count();

    ExtensionWatchSharedRestartLimitEvidence {
        candidate_build,
        rollback_build,
        terminal_build: record_build_id(&terminal),
        configured_restart_attempt_limit,
        actual_restart_attempts,
        terminal_failure_codes,
        recovery_location,
        healthy_baseline_bytes: healthy_bytes,
        restored_bytes,
        retained_failed_build,
        launch_ledger,
        external_launch_ledger: external_launch_ids,
        external_launch_count,
        terminal_event_count,
        post_exhaustion_public_launch_count,
        post_exhaustion_launch_count,
    }
}

pub(crate) fn run_watch_extension_cancellation_preserves_verified_installation_and_daemon_scenario()
-> ExtensionWatchCancellationPreservationEvidence {
    let harness = ExtensionWatchProcessHarness::new();
    let workspace = harness
        .root
        .path()
        .join("cancellation-preserves-verified-daemon");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create cancellation-preservation runtime");

    prepare_workspace(&workspace);
    let active = workspace.join(".tower/extensions/hello");
    let active_manifest = active.join("extension.toml");
    let active_binary = active.join("hello_extension");
    let mut initial_daemon = DaemonProcess::spawn(&harness.tower, &workspace);
    runtime.block_on(wait_ready_status(&workspace));
    install_watch_daemon_launcher(&harness.tower, &workspace);
    let proxy = GuardStatusProxy::install(&workspace, false);

    let mut watch = WatchProcess::start_subscribed(&harness.tower, &workspace);
    trigger_save(
        &workspace,
        "verified.rs",
        "pub fn establish_verified_installation() {}\n",
    );
    watch.wait_reason("activated");
    initial_daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);
    let daemon_status_before = runtime.block_on(wait_ready_status(&workspace));
    let daemon_pid_before = wait_for_daemon_pid(&workspace, initial_daemon.child.id());

    let verified_manifest_bytes = fs::read(&active_manifest).expect("read verified manifest bytes");
    let verified_binary_bytes = fs::read(&active_binary).expect("read verified binary bytes");
    let verified_build = read_installed_build_id(&active.join(".tower-build-id"));
    let mut daemon_connection = runtime.block_on(connect_mcp(&workspace));
    let tools_before = runtime.block_on(list_tools(&mut daemon_connection, 401));
    let launch_count_before =
        fs::read_to_string(workspace.join(".tower/watch-daemon-launch-count"))
            .expect("read verified daemon launch count")
            .parse()
            .expect("parse verified daemon launch count");
    let shutdown_count_before = proxy.shutdown_requests();

    watch.interrupt();
    let cancelled = watch.wait_reason("cancelled");
    let quiet_records = watch.observe_for(Duration::from_millis(250));
    let daemon_status_after = runtime.block_on(status(&workspace));
    let daemon_pid_after = wait_for_daemon_pid(&workspace, initial_daemon.child.id());
    assert!(
        process_is_alive(daemon_pid_after),
        "direct observation must retain the recorded daemon process"
    );
    let tools_after = runtime.block_on(list_tools(&mut daemon_connection, 402));
    drop(daemon_connection);
    let launch_count_after = fs::read_to_string(workspace.join(".tower/watch-daemon-launch-count"))
        .expect("read daemon launch count after watcher cancellation")
        .parse()
        .expect("parse daemon launch count after watcher cancellation");
    let shutdown_count_after = proxy.shutdown_requests();
    let manifest_bytes_after =
        fs::read(&active_manifest).expect("read manifest after cancellation");
    let binary_bytes_after = fs::read(&active_binary).expect("read binary after cancellation");
    let build_after = read_installed_build_id(&active.join(".tower-build-id"));
    let cancellation_acknowledged = cancelled.value["reason"] == "cancelled";
    let lazy_auto_start_observed = launch_count_after > launch_count_before
        || quiet_records.iter().any(|record| {
            matches!(
                record.value["reason"].as_str(),
                Some("restart_started" | "recovery_started")
            )
        });
    let (exit, _records, _public_output) = watch.finish();
    assert!(
        exit.success(),
        "watcher must exit cleanly after its production cancellation acknowledgement"
    );

    proxy.restore();
    runtime.block_on(shutdown(&workspace));

    ExtensionWatchCancellationPreservationEvidence {
        verified_manifest_bytes,
        manifest_bytes_after,
        verified_binary_bytes,
        binary_bytes_after,
        verified_build,
        build_after,
        daemon_pid_before,
        daemon_pid_after,
        daemon_generation_before: daemon_status_before.generation,
        daemon_generation_after: daemon_status_after.generation,
        daemon_lifecycle_after: daemon_status_after.lifecycle,
        daemon_workspace_after: daemon_status_after.workspace,
        tools_before,
        tools_after,
        launch_count_before,
        launch_count_after,
        shutdown_count_before,
        shutdown_count_after,
        cancellation_acknowledged,
        lazy_auto_start_observed,
    }
}

pub(crate) fn run_watch_extension_redacts_sensitive_build_diagnostics_scenario()
-> ExtensionWatchDiagnosticConfidentialityEvidence {
    let harness = ExtensionWatchProcessHarness::new();
    let workspace = harness.root.path().join("diagnostic-confidentiality");
    prepare_workspace(&workspace);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create diagnostic-confidentiality runtime");
    let mut daemon = DaemonProcess::spawn(&harness.tower, &workspace);
    runtime.block_on(wait_ready_status(&workspace));
    write_build_mode(&workspace, "confidentiality");
    let canonical_workspace = workspace
        .canonicalize()
        .expect("canonicalize confidential watcher workspace")
        .to_string_lossy()
        .into_owned();

    let mut observer = NativeEventObserver::new_recursive(&workspace.join(".tower"));
    let mut watch = WatchProcess::spawn_with_build_context(
        &harness.tower,
        &workspace,
        &[
            "--token",
            SPLIT_ARGUMENT_SECRET,
            concat!("--token=", "extension-watch-equals-argument-secret"),
        ],
        &[("WATCH_SENSITIVE_TOKEN", ENVIRONMENT_SECRET)],
    );
    watch.wait_reason("started");
    wait_for_subscription(&workspace);
    observer.wait_for_watch_barrier();
    trigger_save(
        &workspace,
        "confidential.rs",
        "pub fn emits_confidential_build_output() {}\n",
    );
    let failed = watch.wait_reason("build_failed");
    let helper_receipt = fs::read_to_string(workspace.join(".tower/confidential-helper-receipt"))
        .expect("real failing helper must acknowledge every confidential input");
    let failed_revision = InputRevision(
        failed.value["revision"]
            .as_u64()
            .expect("failed status carries its input revision"),
    );

    watch.interrupt();
    watch.wait_reason("cancelled");
    let captured = watch.finish_streams();
    runtime.block_on(shutdown(&workspace));
    daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);
    let production_logs = fs::read_to_string(workspace.join(".tower/daemon.log"))
        .expect("read production daemon log after watcher exit")
        .lines()
        .map(str::to_owned)
        .collect();

    ExtensionWatchDiagnosticConfidentialityEvidence {
        helper_receipt,
        watcher_exit_success: captured.status.success(),
        failed_revision,
        failed_status: failed.value,
        stdout: captured.stdout,
        stderr: captured.stderr,
        production_logs,
        canonical_workspace,
    }
}

fn trigger_startup_failure(
    tower: &Path,
    workspace: &Path,
) -> (WatchProcess, BuildId, StatusRecord) {
    let source_manifest = workspace.join("extension-src/extension.toml");
    let eager_manifest = fs::read_to_string(&source_manifest)
        .expect("read candidate manifest")
        .replace("activation = \"lazy\"", "activation = \"eager\"");
    fs::write(&source_manifest, eager_manifest).expect("write eager candidate manifest");
    write_build_mode(workspace, "startup");
    install_watch_daemon_launcher(tower, workspace);
    fs::write(
        workspace.join(".tower/watch-daemon-launch-mode"),
        "startup_fail",
    )
    .expect("arm deterministic candidate startup failure");
    clear_build_observations(workspace);
    let mut watch = WatchProcess::start_subscribed(tower, workspace);
    trigger_save(
        workspace,
        "candidate-startup.rs",
        "pub fn candidate_startup_fails_verification() {}\n",
    );
    let startup_built = watch.wait_reason("build_succeeded");
    let startup_candidate_build = record_build_id(&startup_built);
    wait_for_path(
        &workspace.join(".tower/candidate-daemon-startup-attempted"),
        true,
    );
    wait_for_path(&workspace.join(".tower/candidate-sidecar-launched"), true);
    watch.wait_reason("rollback_started");
    watch.wait_reason("recovery_started");
    let recovered = watch.wait_reason("recovered");
    (watch, startup_candidate_build, recovered)
}

fn trigger_tool_mismatch(
    tower: &Path,
    workspace: &Path,
    installed_manifest_before: &[u8],
) -> (WatchProcess, BuildId, StatusRecord) {
    let active = workspace.join(".tower/extensions/hello");
    let source_manifest = workspace.join("extension-src/extension.toml");
    let eager_manifest = fs::read_to_string(&source_manifest)
        .expect("read mismatch candidate manifest")
        .replace("activation = \"lazy\"", "activation = \"eager\"");
    fs::write(&source_manifest, eager_manifest).expect("write mismatch candidate manifest");
    install_watch_daemon_launcher(tower, workspace);

    write_build_mode(workspace, "success");
    fs::write(
        workspace.join(".tower/watch-daemon-launch-mode"),
        "tool_mismatch_barrier",
    )
    .expect("arm deterministic tool-mismatch barrier");
    let mut watch = WatchProcess::start_subscribed(tower, workspace);
    let mismatched_manifest = fs::read_to_string(&source_manifest)
        .expect("read eager source manifest")
        .replace("name = \"greet\"", "name = \"candidate_only\"");
    assert!(
        mismatched_manifest.contains("name = \"candidate_only\""),
        "tool-mismatch fixture must declare a tool the real candidate does not advertise"
    );
    fs::write(&source_manifest, mismatched_manifest)
        .expect("write deterministic tool-mismatch manifest");
    trigger_save(
        workspace,
        "candidate-tool-mismatch.rs",
        "pub fn candidate_advertises_mismatched_tools() {}\n",
    );
    let mismatch_built = watch.wait_reason("build_succeeded");
    let mismatch_candidate_build = record_build_id(&mismatch_built);
    watch.wait_reason("restart_started");
    wait_for_path(&workspace.join(".tower/candidate-daemon-blocked"), true);
    assert_eq!(
        read_installed_build_id(&active.join(".tower-build-id")),
        mismatch_candidate_build,
        "the committed candidate identity must remain active until verification fails"
    );
    let candidate_manifest = fs::read_to_string(active.join("extension.toml"))
        .expect("read committed candidate manifest");
    let daemon_mismatch_manifest =
        candidate_manifest.replace("name = \"candidate_only\"", "name = \"daemon_only\"");
    assert_ne!(
        daemon_mismatch_manifest.as_bytes(),
        installed_manifest_before
    );
    let replacement = active.join("extension.toml.replacement");
    fs::write(&replacement, daemon_mismatch_manifest)
        .expect("stage deterministic tool-mismatch manifest");
    fs::rename(&replacement, active.join("extension.toml"))
        .expect("publish deterministic tool-mismatch manifest");
    fs::write(workspace.join(".tower/candidate-daemon-release"), [])
        .expect("release tool-mismatch candidate daemon");
    watch.wait_reason("rollback_started");
    watch.wait_reason("recovery_started");
    let recovered = watch.wait_reason("recovered");
    (watch, mismatch_candidate_build, recovered)
}

fn run_rollback_recovery_case(tower: &Path, workspace: &Path) -> RollbackRecoveryEvidence {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create rollback recovery runtime");
    prepare_workspace(workspace);
    let active = workspace.join(".tower/extensions/hello");
    let installed = active.join("hello_extension");
    let installed_bytes_before = fs::read(&installed).expect("read prior active bytes");
    let installed_manifest_before =
        fs::read(active.join("extension.toml")).expect("read prior active manifest");
    let restored_build = read_installed_build_id(&active.join(".tower-build-id"));
    let canonical_workspace = fs::canonicalize(workspace)
        .expect("canonicalize rollback workspace")
        .display()
        .to_string();

    let mut daemon = DaemonProcess::spawn(tower, workspace);
    runtime.block_on(wait_ready_status(workspace));
    let tools_before = runtime.block_on(async {
        let mut connection = connect_mcp(workspace).await;
        provider_tools(&list_tools(&mut connection, 301).await, "hello")
    });

    let (mut watch, startup_candidate_build, startup_recovered) =
        trigger_startup_failure(tower, workspace);
    daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);

    runtime.block_on(wait_ready_status(workspace));
    let tools_after_startup_failure = runtime.block_on(async {
        let mut connection = connect_mcp(workspace).await;
        provider_tools(&list_tools(&mut connection, 302).await, "hello")
    });
    let installed_bytes_after_startup_failure =
        fs::read(&installed).expect("read active bytes after startup-failure recovery");
    let installed_manifest_after_startup_failure = fs::read(active.join("extension.toml"))
        .expect("read active manifest after startup-failure recovery");
    let active_build_after_startup_failure =
        read_installed_build_id(&active.join(".tower-build-id"));
    let retained_startup_build = read_installed_build_id(
        &workspace.join(".tower/extension-watch/hello/failed/.tower-build-id"),
    );
    let startup_daemon_attempted = workspace
        .join(".tower/candidate-daemon-startup-attempted")
        .is_file();
    let startup_sidecar_launched = workspace
        .join(".tower/candidate-sidecar-launched")
        .is_file();
    watch.interrupt();
    watch.wait_reason("cancelled");
    let (startup_exit, startup_records, mut public_output) = watch.finish();
    assert!(
        startup_exit.success(),
        "startup-fault rollback watcher did not stop cleanly"
    );
    runtime.block_on(shutdown(workspace));
    let startup_daemon_log = fs::read_to_string(workspace.join(".tower/daemon.log"))
        .expect("read startup-fault daemon log");
    let startup_daemon_launches =
        fs::read_to_string(workspace.join(".tower/watch-daemon-launches"))
            .expect("read startup-fault daemon launch ledger");
    let candidate_private_output = format!(
        "{}\n{}",
        fs::read_to_string(workspace.join(".tower/candidate-private.stdout"))
            .expect("read privately captured candidate stdout"),
        fs::read_to_string(workspace.join(".tower/candidate-private.stderr"))
            .expect("read privately captured candidate stderr")
    );

    let mismatch_workspace = workspace.with_file_name("rollback-tool");
    let workspace = mismatch_workspace.as_path();
    prepare_workspace(workspace);
    let active = workspace.join(".tower/extensions/hello");
    let installed = active.join("hello_extension");
    let mismatch_installed_manifest_before =
        fs::read(active.join("extension.toml")).expect("read mismatch prior manifest");
    assert_eq!(
        mismatch_installed_manifest_before,
        installed_manifest_before
    );
    let mismatch_restored_build = read_installed_build_id(&active.join(".tower-build-id"));
    assert_eq!(mismatch_restored_build, restored_build);
    let mut mismatch_daemon = DaemonProcess::spawn(tower, workspace);
    runtime.block_on(wait_ready_status(workspace));
    let mismatch_tools_before = runtime.block_on(async {
        let mut connection = connect_mcp(workspace).await;
        provider_tools(&list_tools(&mut connection, 303).await, "hello")
    });
    assert_eq!(mismatch_tools_before, tools_before);
    let (mut watch, mismatch_candidate_build, mismatch_recovered) =
        trigger_tool_mismatch(tower, workspace, &installed_manifest_before);
    mismatch_daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);

    runtime.block_on(wait_ready_status(workspace));
    let tools_after_tool_mismatch = runtime.block_on(async {
        let mut connection = connect_mcp(workspace).await;
        provider_tools(&list_tools(&mut connection, 303).await, "hello")
    });
    let installed_bytes_after_tool_mismatch =
        fs::read(&installed).expect("read active bytes after tool-mismatch recovery");
    let installed_manifest_after_tool_mismatch = fs::read(active.join("extension.toml"))
        .expect("read active manifest after tool-mismatch recovery");
    let active_build_after_tool_mismatch = read_installed_build_id(&active.join(".tower-build-id"));
    let retained_mismatch_build = read_installed_build_id(
        &workspace.join(".tower/extension-watch/hello/failed/.tower-build-id"),
    );

    watch.interrupt();
    watch.wait_reason("cancelled");
    let (exit, mismatch_records, mismatch_public_output) = watch.finish();
    assert!(
        exit.success(),
        "tool-mismatch rollback watcher did not stop cleanly"
    );
    public_output.extend(mismatch_public_output);
    let records = startup_records
        .iter()
        .chain(&mismatch_records)
        .collect::<Vec<_>>();
    let launch_builds = records
        .iter()
        .filter(|record| {
            matches!(
                record.value["reason"].as_str(),
                Some("restart_started" | "recovery_started")
            )
        })
        .map(|record| record_build_id(record))
        .collect();
    let reasons = records
        .iter()
        .filter_map(|record| record.value["reason"].as_str().map(str::to_owned))
        .collect();
    let startup_attempts = startup_recovered.value["attempts"]
        .as_u64()
        .expect("startup recovered attempt count");
    let startup_limit = startup_recovered.value["limit"]
        .as_u64()
        .expect("startup recovered attempt limit");
    let mismatch_attempts = mismatch_recovered.value["attempts"]
        .as_u64()
        .expect("tool-mismatch recovered attempt count");
    let mismatch_limit = mismatch_recovered.value["limit"]
        .as_u64()
        .expect("tool-mismatch recovered attempt limit");
    assert_eq!(record_build_id(&startup_recovered), restored_build);
    assert_eq!(record_build_id(&mismatch_recovered), restored_build);

    runtime.block_on(shutdown(workspace));
    let daemon_log = format!(
        "{startup_daemon_log}\n{}",
        fs::read_to_string(workspace.join(".tower/daemon.log"))
            .expect("read tool-mismatch daemon log")
    );
    let daemon_launches = format!(
        "{startup_daemon_launches}{}",
        fs::read_to_string(workspace.join(".tower/watch-daemon-launches"))
            .expect("read tool-mismatch daemon launch ledger")
    )
    .lines()
    .map(|line| line.parse().expect("parse daemon launch ordinal"))
    .collect();
    RollbackRecoveryEvidence {
        candidate_builds: [startup_candidate_build, mismatch_candidate_build],
        restored_build,
        installed_bytes_before,
        installed_manifest_before,
        installed_bytes_after_each_fault: [
            installed_bytes_after_startup_failure,
            installed_bytes_after_tool_mismatch,
        ],
        installed_manifests_after_each_fault: [
            installed_manifest_after_startup_failure,
            installed_manifest_after_tool_mismatch,
        ],
        active_builds_after_each_fault: [
            active_build_after_startup_failure,
            active_build_after_tool_mismatch,
        ],
        retained_failed_builds: [retained_startup_build, retained_mismatch_build],
        tools_before,
        tools_after_each_fault: [tools_after_startup_failure, tools_after_tool_mismatch],
        launch_builds,
        attempts: [startup_attempts, mismatch_attempts],
        limits: [startup_limit, mismatch_limit],
        startup_daemon_attempted,
        startup_sidecar_launched,
        candidate_private_output,
        daemon_launches,
        reasons,
        public_output,
        daemon_log,
        redacted_values: vec![
            STARTUP_STDOUT_SENTINEL.to_owned(),
            STARTUP_STDERR_SENTINEL.to_owned(),
            canonical_workspace,
        ],
    }
}

fn run_staging_cancellation_case(tower: &Path, workspace: &Path) -> StagingCancellationEvidence {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("create staging cancellation runtime");
    prepare_workspace(workspace);
    let canonical_workspace = fs::canonicalize(workspace)
        .expect("canonicalize staging cancellation workspace")
        .display()
        .to_string();
    let active = workspace.join(".tower/extensions/hello");
    let rollback = workspace.join(".tower/extension-watch/hello/rollback");
    let mut daemon = DaemonProcess::spawn(tower, workspace);
    runtime.block_on(wait_ready_status(workspace));

    let mut watch = WatchProcess::start_subscribed(tower, workspace);
    trigger_save(
        workspace,
        "verified.rs",
        "pub fn establish_verified_installation() {}\n",
    );
    watch.wait_reason("activated");
    daemon.wait_for_exit(Instant::now() + BOUNDED_WAIT);
    runtime.block_on(wait_ready_status(workspace));

    let verified_build = read_installed_build_id(&active.join(".tower-build-id"));
    let rollback_build = read_installed_build_id(&rollback.join(".tower-build-id"));
    let active_binary = active.join("hello_extension");
    let rollback_binary = rollback.join("hello_extension");
    let active_bytes_before = fs::read(&active_binary).expect("read verified active bytes");
    let rollback_bytes_before = fs::read(&rollback_binary).expect("read rollback bytes");

    write_build_mode(workspace, "cancellation");
    let manifest = workspace.join("extension-src/extension.toml");
    let manifest_fifo = workspace.join("extension-src/extension.fifo");
    let mkfifo = Command::new("mkfifo")
        .arg(&manifest_fifo)
        .status()
        .expect("create staging manifest barrier");
    assert!(mkfifo.success(), "mkfifo staging barrier failed");
    fs::rename(&manifest_fifo, &manifest).expect("publish staging manifest barrier");
    trigger_save(
        workspace,
        "cancel-staging.rs",
        "pub fn cancel_during_staging() {}\n",
    );
    watch.wait_reason("build_succeeded");
    watch.wait_reason("validation_started");

    let staging_root = workspace.join(".tower/extension-watch/staging");
    wait_for_path(&workspace.join(".tower/build-descendant-pid"), true);
    let mut manifest_writer = wait_for_fifo_reader(&manifest);
    let staging_reader_observed = true;
    let descendant_pid: u32 = fs::read_to_string(workspace.join(".tower/build-descendant-pid"))
        .expect("read build descendant pid")
        .parse()
        .expect("parse build descendant pid");
    watch.interrupt();
    manifest_writer
        .write_all(
            br#"name = "hello"
version = "0.1.0"
command = ["hello_extension"]
activation = "lazy"

[[tools]]
name = "greet"
description = "Return a greeting."
schema_json = '{"type":"object"}'
"#,
        )
        .expect("release staging manifest barrier");
    drop(manifest_writer);

    let cleanup_deadline = Instant::now() + BOUNDED_WAIT;
    while process_is_alive(descendant_pid) && Instant::now() < cleanup_deadline {
        std::thread::yield_now();
    }
    let build_descendant_reaped_while_owner_lived =
        !process_is_alive(descendant_pid) && watch.is_running();
    watch.wait_reason("cancelled");
    let quiet_records = watch.observe_for(Duration::from_millis(250));
    let later_launches = quiet_records
        .iter()
        .filter(|record| {
            matches!(
                record.value["reason"].as_str(),
                Some("restart_started" | "recovery_started")
            )
        })
        .count();
    let later_activations = quiet_records
        .iter()
        .filter(|record| record.value["reason"] == "activated")
        .count();
    let (exit, records, public_output) = watch.finish();
    assert!(exit.success(), "staging cancellation did not exit cleanly");

    let uncommitted_stage_removed = !staging_root.exists()
        || fs::read_dir(&staging_root)
            .expect("read staging root after cancellation")
            .next()
            .is_none();
    let active_bytes_after =
        fs::read(&active_binary).expect("read active bytes after cancellation");
    let rollback_bytes_after =
        fs::read(&rollback_binary).expect("read rollback bytes after cancellation");
    let active_build_after = read_installed_build_id(&active.join(".tower-build-id"));
    let rollback_build_after = read_installed_build_id(&rollback.join(".tower-build-id"));
    let reasons = records
        .iter()
        .filter_map(|record| record.value["reason"].as_str().map(str::to_owned))
        .collect();
    runtime.block_on(shutdown(workspace));

    StagingCancellationEvidence {
        verified_build,
        rollback_build,
        active_build_after,
        rollback_build_after,
        active_bytes_before,
        active_bytes_after,
        rollback_bytes_before,
        rollback_bytes_after,
        staging_reader_observed,
        build_descendant_reaped_while_owner_lived,
        uncommitted_stage_removed,
        later_launches,
        later_activations,
        reasons,
        public_output,
        redacted_values: vec![canonical_workspace],
    }
}
