use core_engine::adapters::{
    cli::GlobalOpts,
    daemon::{
        CapabilityReadiness, DaemonLifecycle,
        client::send_control_async,
        wire::{ControlRequest, ControlResponse},
    },
};
use std::{
    fmt,
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

type HarnessResult<T> = Result<T, BenchmarkHarnessError>;
type EvidenceRecordMutator = fn(&mut EvidenceRecord);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BenchmarkRelease {
    Baseline,
    Pr108,
    Candidate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BenchmarkScenario {
    DenseInvalid,
    Absent,
    Rare,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct BuildProvenance {
    release: BenchmarkRelease,
    commit: String,
    candidate_dirty: Option<bool>,
    artifact: PathBuf,
    sha256: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct SearchPayload {
    matches: Vec<SearchHit>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct SearchHit {
    path: String,
    line_number: u32,
    line_content: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ScenarioMeasurement {
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    latency_ns: [u64; 9],
    median_ns: u64,
    rss_bytes: [u64; 12],
    post_first_search_rss_bytes: u64,
    peak_rss_bytes: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Comparison {
    candidate: u64,
    reference: u64,
    passed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ThresholdEvaluation {
    dense_latency_ns: Comparison,
    dense_rss_bytes: Comparison,
    absent_latency_ns: Comparison,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Cleanup {
    ShutdownAndReaped,
    KilledAndReaped,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct EvidenceRecord {
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    commit: Option<String>,
    candidate_dirty: Option<bool>,
    artifact: Option<PathBuf>,
    sha256: Option<String>,
    recipe_id: Option<&'static str>,
    file_count: Option<usize>,
    bytes_per_file: Option<usize>,
    naming_rule: Option<&'static str>,
    pattern_id: Option<&'static str>,
    expected_count: Option<usize>,
    expected_sha256: Option<String>,
    workers: Option<usize>,
    warmups: Option<usize>,
    sample_count: Option<usize>,
    latency_ns: Option<[u64; 9]>,
    median_ns: Option<u64>,
    rss_provider: Option<&'static str>,
    rss_bytes: Option<[u64; 12]>,
    post_first_search_rss_bytes: Option<u64>,
    peak_rss_bytes: Option<u64>,
    thresholds: Option<ThresholdEvaluation>,
    cleanup: Option<Cleanup>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum BenchmarkHarnessError {
    Provenance {
        release: BenchmarkRelease,
        rule: &'static str,
    },
    Build {
        release: BenchmarkRelease,
        stage: &'static str,
    },
    Readiness {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
    },
    Reindex {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
    },
    Mcp {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
        operation: &'static str,
    },
    Shutdown {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
    },
    Reap {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
    },
    IncompleteMeasurement {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
        field: &'static str,
    },
    ResultMismatch {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
        field: &'static str,
    },
    Threshold {
        scenario: BenchmarkScenario,
        rule: &'static str,
    },
    IncompleteEvidence {
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
        field: &'static str,
    },
    ConfidentialData {
        field: &'static str,
    },
}

impl fmt::Display for BenchmarkHarnessError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Provenance { release, rule } => {
                write!(formatter, "provenance {release:?}: {rule}")
            }
            Self::Build { release, stage } => write!(formatter, "build {release:?}: {stage}"),
            Self::Readiness { release, scenario } => {
                write!(formatter, "readiness {release:?}/{scenario:?}")
            }
            Self::Reindex { release, scenario } => {
                write!(formatter, "reindex {release:?}/{scenario:?}")
            }
            Self::Mcp {
                release,
                scenario,
                operation,
            } => write!(formatter, "mcp {release:?}/{scenario:?}: {operation}"),
            Self::Shutdown { release, scenario } => {
                write!(formatter, "shutdown {release:?}/{scenario:?}")
            }
            Self::Reap { release, scenario } => {
                write!(formatter, "reap {release:?}/{scenario:?}")
            }
            Self::IncompleteMeasurement {
                release,
                scenario,
                field,
            } => write!(
                formatter,
                "incomplete measurement {release:?}/{scenario:?}: {field}"
            ),
            Self::ResultMismatch {
                release,
                scenario,
                field,
            } => write!(
                formatter,
                "result mismatch {release:?}/{scenario:?}: {field}"
            ),
            Self::Threshold { scenario, rule } => {
                write!(formatter, "threshold {scenario:?}: {rule}")
            }
            Self::IncompleteEvidence {
                release,
                scenario,
                field,
            } => write!(
                formatter,
                "incomplete evidence {release:?}/{scenario:?}: {field}"
            ),
            Self::ConfidentialData { field } => {
                write!(formatter, "confidential data: {field}")
            }
        }
    }
}

impl std::error::Error for BenchmarkHarnessError {}

struct BenchmarkCheckout {
    release: BenchmarkRelease,
    root: PathBuf,
}

struct BenchmarkRun {
    provenance: BuildProvenance,
    scenario: BenchmarkScenario,
}

struct BenchmarkObservation {
    measurement: ScenarioMeasurement,
    cleanup: Cleanup,
}

struct ReleaseTextSearchBenchmark {
    runner: RealProcessRunner,
    checkouts: Vec<BenchmarkCheckout>,
}

impl ReleaseTextSearchBenchmark {
    fn run(&mut self) -> HarnessResult<Vec<String>> {
        let mut provenances = Vec::with_capacity(3);
        for checkout in &self.checkouts {
            provenances.push(self.runner.build_release(checkout)?);
        }

        let mut observations = Vec::with_capacity(9);
        for provenance in &provenances {
            for scenario in BenchmarkScenario::ALL {
                observations.push(self.runner.measure_scenario(&BenchmarkRun {
                    provenance: provenance.clone(),
                    scenario,
                })?);
            }
        }
        let measurements = observations
            .iter()
            .map(|observation| observation.measurement.clone())
            .collect::<Vec<_>>();
        let thresholds = evaluate_thresholds(&measurements)?;
        let records = observations
            .iter()
            .map(|observation| {
                let provenance = provenances
                    .iter()
                    .find(|candidate| candidate.release == observation.measurement.release)
                    .expect("each measurement has build provenance");
                evidence_record(provenance, observation, &thresholds)
            })
            .collect::<Vec<_>>();
        validate_and_format_evidence(&records)
    }
}

impl BenchmarkScenario {
    const ALL: [Self; 3] = [Self::DenseInvalid, Self::Absent, Self::Rare];
}

/// Deterministic seam for the lifecycle branches that the ignored process benchmark owns.
/// It deliberately carries no transport diagnostics into the public observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LifecycleStep {
    Readiness,
    Reindex,
    Initialize,
    WarmupSearch,
    MeasuredSearch,
    DecodeSearchResponse,
    Shutdown,
    Reap,
}

fn lifecycle_error(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    step: LifecycleStep,
) -> BenchmarkHarnessError {
    match step {
        LifecycleStep::Readiness => BenchmarkHarnessError::Readiness { release, scenario },
        LifecycleStep::Reindex => BenchmarkHarnessError::Reindex { release, scenario },
        LifecycleStep::Initialize => BenchmarkHarnessError::Mcp {
            release,
            scenario,
            operation: "initialize",
        },
        LifecycleStep::WarmupSearch => BenchmarkHarnessError::Mcp {
            release,
            scenario,
            operation: "warmup_search",
        },
        LifecycleStep::MeasuredSearch => BenchmarkHarnessError::Mcp {
            release,
            scenario,
            operation: "measured_search",
        },
        LifecycleStep::DecodeSearchResponse => BenchmarkHarnessError::Mcp {
            release,
            scenario,
            operation: "decode_search_response",
        },
        LifecycleStep::Shutdown => BenchmarkHarnessError::Shutdown { release, scenario },
        LifecycleStep::Reap => BenchmarkHarnessError::Reap { release, scenario },
    }
}

fn map_lifecycle_result<T, E>(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    step: LifecycleStep,
    result: Result<T, E>,
) -> HarnessResult<T> {
    result.map_err(|_| lifecycle_error(release, scenario, step))
}

fn write_lifecycle_observation(
    output: &mut impl Write,
    result: &HarnessResult<()>,
) -> std::io::Result<()> {
    match result {
        Ok(()) => writeln!(output, "lifecycle: ok"),
        Err(error) => writeln!(output, "{error}\n{error:?}"),
    }
}

enum ShutdownAction {
    Tower {
        binary: PathBuf,
        workspace: PathBuf,
    },
    Injected {
        cleanup_events: Arc<Mutex<Vec<&'static str>>>,
    },
}

struct TeardownOutcome {
    shutdown_ok: bool,
    reaped: bool,
    cleanup: Cleanup,
}

struct BenchmarkDaemonOwner {
    child: Option<Child>,
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    shutdown: ShutdownAction,
    grace: Duration,
}

impl BenchmarkDaemonOwner {
    fn tower(
        child: Child,
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
        binary: &Path,
        workspace: &Path,
    ) -> Self {
        Self {
            child: Some(child),
            release,
            scenario,
            shutdown: ShutdownAction::Tower {
                binary: binary.to_path_buf(),
                workspace: workspace.to_path_buf(),
            },
            grace: Duration::from_secs(2),
        }
    }

    fn injected(
        child: Child,
        release: BenchmarkRelease,
        scenario: BenchmarkScenario,
        cleanup_events: Arc<Mutex<Vec<&'static str>>>,
    ) -> Self {
        Self {
            child: Some(child),
            release,
            scenario,
            shutdown: ShutdownAction::Injected { cleanup_events },
            grace: Duration::from_millis(100),
        }
    }

    fn request_shutdown(&self, deadline: Instant) -> bool {
        match &self.shutdown {
            ShutdownAction::Tower { binary, workspace } => Command::new(binary)
                .arg("shutdown")
                .arg("--workspace-dir")
                .arg(workspace)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .is_ok_and(|child| wait_for_command_until(child, deadline)),
            ShutdownAction::Injected { cleanup_events } => {
                cleanup_events
                    .lock()
                    .expect("cleanup event lock")
                    .push("shutdown");
                false
            }
        }
    }

    fn record_injected(&self, event: &'static str) {
        if let ShutdownAction::Injected { cleanup_events } = &self.shutdown {
            cleanup_events
                .lock()
                .expect("cleanup event lock")
                .push(event);
        }
    }

    fn teardown(&mut self) -> TeardownOutcome {
        let deadline = Instant::now() + self.grace;
        let shutdown_ok = self.request_shutdown(deadline);
        let Some(mut child) = self.child.take() else {
            return TeardownOutcome {
                shutdown_ok,
                reaped: true,
                cleanup: Cleanup::ShutdownAndReaped,
            };
        };
        while Instant::now() < deadline {
            match child.try_wait() {
                Ok(Some(_)) => {
                    let reaped = child.wait().is_ok();
                    self.record_injected("wait");
                    return TeardownOutcome {
                        shutdown_ok,
                        reaped,
                        cleanup: Cleanup::ShutdownAndReaped,
                    };
                }
                Ok(None) => thread::sleep(Duration::from_millis(10)),
                Err(_) => break,
            }
        }
        self.record_injected("kill");
        let killed = child.kill().is_ok();
        let reaped = child.wait().is_ok();
        self.record_injected("wait");
        TeardownOutcome {
            shutdown_ok,
            reaped: killed && reaped,
            cleanup: Cleanup::KilledAndReaped,
        }
    }

    fn finish<T>(&mut self, primary: HarnessResult<T>) -> HarnessResult<(T, Cleanup)> {
        let outcome = self.teardown();
        resolve_teardown(self.release, self.scenario, primary, outcome)
    }
}

fn resolve_teardown<T>(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    primary: HarnessResult<T>,
    outcome: TeardownOutcome,
) -> HarnessResult<(T, Cleanup)> {
    if !outcome.reaped {
        return map_lifecycle_result(
            release,
            scenario,
            LifecycleStep::Reap,
            Err::<(T, Cleanup), _>(()),
        );
    }
    match primary {
        Err(error) => Err(error),
        Ok(_) if !outcome.shutdown_ok => map_lifecycle_result(
            release,
            scenario,
            LifecycleStep::Shutdown,
            Err::<(T, Cleanup), _>(()),
        ),
        Ok(value) => Ok((value, outcome.cleanup)),
    }
}

impl Drop for BenchmarkDaemonOwner {
    fn drop(&mut self) {
        if self.child.is_some() {
            let _outcome = self.teardown();
        }
    }
}

const BASELINE_COMMIT: &str = "a92a06764d78636ce88ad8043e207435abdad65a";
const PR108_COMMIT: &str = "79ef9ba5bc13e964f978191da3df036ad30f2d9e";
const WORKER_COUNT: usize = 4;
const WARMUP_COUNT: usize = 3;
const SAMPLE_COUNT: usize = 9;
const GENERATED_FILE_COUNT: usize = 384;
const GENERATED_BYTES_PER_FILE: usize = 4_096;
const RARE_FILE_INDEX: usize = 191;
const DENSE_PATTERN: &str = "x";
const ABSENT_PATTERN: &str = "absent_search_needle_144";
const RARE_PATTERN: &str = "rare_search_needle_144";

struct ScenarioSpec {
    scenario: BenchmarkScenario,
    search_pattern: &'static str,
    recipe_id: &'static str,
    naming_rule: &'static str,
    pattern_id: &'static str,
    file_count: usize,
    bytes_per_file: usize,
    expected: SearchPayload,
}

impl ScenarioSpec {
    fn new(scenario: BenchmarkScenario) -> Self {
        match scenario {
            BenchmarkScenario::DenseInvalid => Self {
                scenario,
                search_pattern: DENSE_PATTERN,
                recipe_id: "dense_invalid_v1:x_lf_repeated_500000_then_ff",
                naming_rule: "single_file_dense_invalid.txt",
                pattern_id: "dense_invalid_needle",
                file_count: 1,
                bytes_per_file: 1_000_001,
                expected: SearchPayload {
                    matches: Vec::new(),
                },
            },
            BenchmarkScenario::Absent => Self {
                scenario,
                search_pattern: ABSENT_PATTERN,
                recipe_id: "generated_text_v1:4096_bytes_file_NNN_prefix_ascii_a_padding_rare_marker_file_191_offset_32_final_lf",
                naming_rule: "corpus/file_NNN.txt_zero_padded_3",
                pattern_id: "absent_needle",
                file_count: GENERATED_FILE_COUNT,
                bytes_per_file: GENERATED_BYTES_PER_FILE,
                expected: SearchPayload {
                    matches: Vec::new(),
                },
            },
            BenchmarkScenario::Rare => {
                let content = generated_text_file(RARE_FILE_INDEX);
                let line_content =
                    String::from_utf8(content[..GENERATED_BYTES_PER_FILE - 1].to_vec())
                        .expect("generated corpus is UTF-8");
                Self {
                    scenario,
                    search_pattern: RARE_PATTERN,
                    recipe_id: "generated_text_v1:4096_bytes_file_NNN_prefix_ascii_a_padding_rare_marker_file_191_offset_32_final_lf",
                    naming_rule: "corpus/file_NNN.txt_zero_padded_3",
                    pattern_id: "rare_needle",
                    file_count: GENERATED_FILE_COUNT,
                    bytes_per_file: GENERATED_BYTES_PER_FILE,
                    expected: SearchPayload {
                        matches: vec![SearchHit {
                            path: generated_file_path(RARE_FILE_INDEX),
                            line_number: 1,
                            line_content,
                        }],
                    },
                }
            }
        }
    }

    fn write_to(&self, workspace: &Path) -> HarnessResult<()> {
        let corpus_result = match self.scenario {
            BenchmarkScenario::DenseInvalid => {
                let mut bytes = b"x\n".repeat(500_000);
                bytes.push(0xff);
                std::fs::write(workspace.join("dense_invalid.txt"), bytes)
            }
            BenchmarkScenario::Absent | BenchmarkScenario::Rare => {
                let directory = workspace.join("corpus");
                std::fs::create_dir_all(&directory).and_then(|()| {
                    for index in 0..GENERATED_FILE_COUNT {
                        std::fs::write(
                            workspace.join(generated_file_path(index)),
                            generated_text_file(index),
                        )?;
                    }
                    Ok(())
                })
            }
        };
        corpus_result.map_err(|_| BenchmarkHarnessError::Reindex {
            release: BenchmarkRelease::Candidate,
            scenario: self.scenario,
        })
    }
}

fn generated_file_path(index: usize) -> String {
    format!("corpus/file_{index:03}.txt")
}

fn generated_text_file(index: usize) -> Vec<u8> {
    let mut bytes = vec![b'a'; GENERATED_BYTES_PER_FILE];
    let prefix = format!("file-{index:03}:");
    bytes[..prefix.len()].copy_from_slice(prefix.as_bytes());
    if index == RARE_FILE_INDEX {
        let start = 32;
        let end = start + RARE_PATTERN.len();
        bytes[start..end].copy_from_slice(RARE_PATTERN.as_bytes());
    }
    bytes[GENERATED_BYTES_PER_FILE - 1] = b'\n';
    bytes
}

fn evidence_record(
    provenance: &BuildProvenance,
    observation: &BenchmarkObservation,
    thresholds: &ThresholdEvaluation,
) -> EvidenceRecord {
    let spec = ScenarioSpec::new(observation.measurement.scenario);
    EvidenceRecord {
        release: provenance.release,
        scenario: observation.measurement.scenario,
        commit: Some(provenance.commit.clone()),
        candidate_dirty: provenance.candidate_dirty,
        artifact: Some(provenance.artifact.clone()),
        sha256: Some(provenance.sha256.clone()),
        recipe_id: Some(spec.recipe_id),
        file_count: Some(spec.file_count),
        bytes_per_file: Some(spec.bytes_per_file),
        naming_rule: Some(spec.naming_rule),
        pattern_id: Some(spec.pattern_id),
        expected_count: Some(spec.expected.matches.len()),
        expected_sha256: Some(search_payload_digest(&spec.expected)),
        workers: Some(WORKER_COUNT),
        warmups: Some(WARMUP_COUNT),
        sample_count: Some(SAMPLE_COUNT),
        latency_ns: Some(observation.measurement.latency_ns),
        median_ns: Some(observation.measurement.median_ns),
        rss_provider: Some("ps_rss_kib"),
        rss_bytes: Some(observation.measurement.rss_bytes),
        post_first_search_rss_bytes: Some(observation.measurement.post_first_search_rss_bytes),
        peak_rss_bytes: Some(observation.measurement.peak_rss_bytes),
        thresholds: Some(thresholds.clone()),
        cleanup: Some(observation.cleanup),
    }
}

struct RealProcessRunner {
    target_roots: Vec<tempfile::TempDir>,
}

impl RealProcessRunner {
    fn new() -> Self {
        Self {
            target_roots: Vec::with_capacity(3),
        }
    }

    fn provenance_error(release: BenchmarkRelease, rule: &'static str) -> BenchmarkHarnessError {
        BenchmarkHarnessError::Provenance { release, rule }
    }

    fn git_text(
        checkout: &Path,
        release: BenchmarkRelease,
        arguments: &[&str],
        rule: &'static str,
    ) -> HarnessResult<String> {
        let output = Command::new("git")
            .args(arguments)
            .current_dir(checkout)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .map_err(|_| Self::provenance_error(release, rule))?;
        if !output.status.success() {
            return Err(Self::provenance_error(release, rule));
        }
        String::from_utf8(output.stdout)
            .map(|text| text.trim().to_owned())
            .map_err(|_| Self::provenance_error(release, rule))
    }

    fn measure_with_mcp(
        run: &BenchmarkRun,
        workspace: &Path,
        daemon_pid: u32,
    ) -> HarnessResult<ScenarioMeasurement> {
        let release = run.provenance.release;
        let scenario = run.scenario;
        let spec = ScenarioSpec::new(scenario);
        let mut session = map_lifecycle_result(
            release,
            scenario,
            LifecycleStep::Initialize,
            McpSession::start(&run.provenance.artifact, workspace),
        )?;
        map_lifecycle_result(
            release,
            scenario,
            LifecycleStep::Initialize,
            session.initialize(),
        )?;
        map_lifecycle_result(release, scenario, LifecycleStep::Reindex, session.reindex())?;

        let mut rss_bytes = Vec::with_capacity(WARMUP_COUNT + SAMPLE_COUNT);
        for _ in 0..WARMUP_COUNT {
            let search = session.search(spec.search_pattern, false);
            let step = search
                .as_ref()
                .err()
                .copied()
                .unwrap_or(LifecycleStep::WarmupSearch);
            let actual = map_lifecycle_result(release, scenario, step, search)?.0;
            validate_result_parity(release, scenario, &spec.expected, &actual)?;
            let field = if rss_bytes.is_empty() {
                "post_first_search_rss"
            } else {
                "peak_rss"
            };
            rss_bytes.push(sample_rss(daemon_pid).map_err(|()| {
                BenchmarkHarnessError::IncompleteMeasurement {
                    release,
                    scenario,
                    field,
                }
            })?);
        }

        let mut latency_ns = Vec::with_capacity(SAMPLE_COUNT);
        for _ in 0..SAMPLE_COUNT {
            let search = session.search(spec.search_pattern, true);
            let step = search
                .as_ref()
                .err()
                .copied()
                .unwrap_or(LifecycleStep::MeasuredSearch);
            let (actual, elapsed) = map_lifecycle_result(release, scenario, step, search)?;
            validate_result_parity(release, scenario, &spec.expected, &actual)?;
            let elapsed_ns = u64::try_from(elapsed.as_nanos()).map_err(|_| {
                BenchmarkHarnessError::IncompleteMeasurement {
                    release,
                    scenario,
                    field: "latency_samples",
                }
            })?;
            latency_ns.push(elapsed_ns);
            rss_bytes.push(sample_rss(daemon_pid).map_err(|()| {
                BenchmarkHarnessError::IncompleteMeasurement {
                    release,
                    scenario,
                    field: "peak_rss",
                }
            })?);
        }
        validate_measurement(release, scenario, &latency_ns, &rss_bytes)
    }

    fn build_release(&mut self, checkout: &BenchmarkCheckout) -> HarnessResult<BuildProvenance> {
        let release = checkout.release;
        let head = Self::git_text(
            &checkout.root,
            release,
            &["rev-parse", "HEAD^{commit}"],
            "commit_lookup",
        )?;
        let candidate_dirty = if release == BenchmarkRelease::Candidate {
            Some(
                !Self::git_text(
                    &checkout.root,
                    release,
                    &["status", "--porcelain", "--untracked-files=normal"],
                    "dirty_state_lookup",
                )?
                .is_empty(),
            )
        } else {
            None
        };
        let expected_commit = match release {
            BenchmarkRelease::Baseline => Some(BASELINE_COMMIT),
            BenchmarkRelease::Pr108 => Some(PR108_COMMIT),
            BenchmarkRelease::Candidate => None,
        };

        let target_root = tempfile::Builder::new()
            .prefix("tower-text-search-target-")
            .tempdir_in("/tmp")
            .map_err(|_| Self::provenance_error(release, "target_create"))?;
        let target = target_root
            .path()
            .canonicalize()
            .map_err(|_| Self::provenance_error(release, "target_missing"))?;
        let build_ok = Command::new("cargo")
            .args([
                "build",
                "--release",
                "--locked",
                "-p",
                "core_engine",
                "--bin",
                "tower",
            ])
            .current_dir(&checkout.root)
            .env("CARGO_TARGET_DIR", &target)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success());
        let artifact = target.join("release/tower");
        let provenance = validate_build_provenance(
            release,
            &checkout.root,
            &head,
            candidate_dirty,
            expected_commit,
            &target,
            build_ok,
            &artifact,
        )?;
        self.target_roots.push(target_root);
        Ok(provenance)
    }

    fn measure_scenario(&mut self, run: &BenchmarkRun) -> HarnessResult<BenchmarkObservation> {
        let release = run.provenance.release;
        let scenario = run.scenario;
        let workspace = tempfile::Builder::new()
            .prefix("tower-text-search-workspace-")
            .tempdir_in("/tmp")
            .map_err(|_| BenchmarkHarnessError::Reindex { release, scenario })?;
        ScenarioSpec::new(scenario)
            .write_to(workspace.path())
            .map_err(|_| BenchmarkHarnessError::Reindex { release, scenario })?;

        let child = map_lifecycle_result(
            release,
            scenario,
            LifecycleStep::Readiness,
            Command::new(&run.provenance.artifact)
                .arg("daemon")
                .arg("--workspace-dir")
                .arg(workspace.path())
                .env("RAYON_NUM_THREADS", WORKER_COUNT.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn(),
        )?;
        let daemon_pid = child.id();
        let mut owner = BenchmarkDaemonOwner::tower(
            child,
            release,
            scenario,
            &run.provenance.artifact,
            workspace.path(),
        );
        let primary = await_workspace(
            release,
            scenario,
            &run.provenance.artifact,
            workspace.path(),
        )
        .and_then(|()| Self::measure_with_mcp(run, workspace.path(), daemon_pid));
        owner
            .finish(primary)
            .map(|(measurement, cleanup)| BenchmarkObservation {
                measurement,
                cleanup,
            })
    }
}

fn await_workspace(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    binary: &Path,
    workspace: &Path,
) -> HarnessResult<()> {
    let deadline = Instant::now() + Duration::from_secs(20);
    let opts = GlobalOpts {
        workspace_dir: Some(workspace.to_owned()),
        extensions_dir: None,
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| BenchmarkHarnessError::Readiness { release, scenario })?;
    wait_for_readiness(release, scenario, || {
        if Instant::now() >= deadline {
            return Err(());
        }
        let child = Command::new(binary)
            .arg("status")
            .arg("--workspace-dir")
            .arg(workspace)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| ())?;
        // The CLI prints counts only. Query the same daemon for the typed state
        // under the original deadline, without spawning a replacement daemon.
        let snapshot = if wait_for_command_until(child, deadline) {
            let response = runtime
                .block_on(async {
                    tokio::time::timeout_at(
                        deadline.into(),
                        send_control_async(&opts, ControlRequest::Status),
                    )
                    .await
                })
                .map_err(|_| ())?
                .map_err(|_| ())?;
            let ControlResponse::Status(status) = response else {
                return Err(());
            };
            Some((status.lifecycle, status.workspace))
        } else {
            None
        };
        if Instant::now() >= deadline {
            return Err(());
        }
        if matches!(
            snapshot,
            None | Some((_, CapabilityReadiness::Preparing { .. }))
        ) {
            thread::sleep(Duration::from_millis(25));
        }
        Ok(snapshot)
    })
}

fn wait_for_readiness(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    mut probe: impl FnMut() -> Result<Option<(DaemonLifecycle, CapabilityReadiness)>, ()>,
) -> HarnessResult<()> {
    loop {
        match probe() {
            Ok(Some((DaemonLifecycle::Failed { .. } | DaemonLifecycle::Stopping, _))) => break,
            Ok(Some((_, CapabilityReadiness::Ready))) => return Ok(()),
            Ok(None | Some((_, CapabilityReadiness::Preparing { .. }))) => continue,
            Ok(Some(_)) | Err(()) => break,
        }
    }
    Err(BenchmarkHarnessError::Readiness { release, scenario })
}

fn wait_for_command_until(mut child: Child, deadline: Instant) -> bool {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return status.success(),
            Ok(None) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(None) | Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
        }
    }
}

fn sample_rss(pid: u32) -> Result<u64, ()> {
    let output = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|_| ())?;
    if !output.status.success() {
        return Err(());
    }
    let kib = std::str::from_utf8(&output.stdout)
        .map_err(|_| ())?
        .trim()
        .parse::<u64>()
        .map_err(|_| ())?;
    kib.checked_mul(1024).ok_or(())
}

struct McpSession {
    child: Option<Child>,
    stdin: Option<std::process::ChildStdin>,
    responses: mpsc::Receiver<String>,
    reader: Option<thread::JoinHandle<()>>,
    next_id: u64,
}

enum McpReceiveError {
    Transport,
    Decode,
}

#[derive(Deserialize)]
struct ReindexPayload {
    #[serde(rename = "files_indexed")]
    _files_indexed: u64,
}

fn validate_reindex_response(response: &Value) -> Result<(), ()> {
    let text = tool_text(response).ok_or(())?;
    serde_json::from_str::<ReindexPayload>(text)
        .map(|_| ())
        .map_err(|_| ())
}

impl McpSession {
    fn start(binary: &Path, workspace: &Path) -> Result<Self, ()> {
        let mut child = Command::new(binary)
            .arg("mcp")
            .arg("--workspace-dir")
            .arg(workspace)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| ())?;
        let stdin = child.stdin.take().ok_or(())?;
        let stdout = child.stdout.take().ok_or(())?;
        let (sender, responses) = mpsc::channel();
        let reader = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else {
                    break;
                };
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Ok(Self {
            child: Some(child),
            stdin: Some(stdin),
            responses,
            reader: Some(reader),
            next_id: 1,
        })
    }

    fn initialize(&mut self) -> Result<(), ()> {
        let id = self.next_id();
        let request = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "text-search-benchmark", "version": "1"}
            }
        });
        let response = self.exchange(id, &request).map_err(|_| ())?;
        if response.get("error").is_some() || !response["result"].is_object() {
            return Err(());
        }
        self.write_value(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
    }

    fn reindex(&mut self) -> Result<(), ()> {
        let id = self.next_id();
        let response = self
            .exchange(
                id,
                &json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": {"name": "tower_reindex", "arguments": {}}
                }),
            )
            .map_err(|_| ())?;
        validate_reindex_response(&response)
    }

    fn search(
        &mut self,
        pattern: &str,
        measured: bool,
    ) -> Result<(SearchPayload, Duration), LifecycleStep> {
        let operation = if measured {
            LifecycleStep::MeasuredSearch
        } else {
            LifecycleStep::WarmupSearch
        };
        let id = self.next_id();
        let request = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {"name": "tower_search_text", "arguments": {"pattern": pattern}}
        });
        let encoded = serde_json::to_vec(&request).map_err(|_| operation)?;
        let started = Instant::now();
        self.write_encoded(&encoded).map_err(|()| operation)?;
        let response = self.receive(id).map_err(|error| match error {
            McpReceiveError::Transport => operation,
            McpReceiveError::Decode => LifecycleStep::DecodeSearchResponse,
        })?;
        if tool_call_failed(&response) {
            return Err(operation);
        }
        let text = tool_text(&response).ok_or(LifecycleStep::DecodeSearchResponse)?;
        let payload = serde_json::from_str::<SearchPayload>(text)
            .map_err(|_| LifecycleStep::DecodeSearchResponse)?;
        let elapsed = started.elapsed();
        Ok((payload, elapsed))
    }

    fn next_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn exchange(&mut self, id: u64, request: &Value) -> Result<Value, McpReceiveError> {
        self.write_value(request)
            .map_err(|()| McpReceiveError::Transport)?;
        self.receive(id)
    }

    fn write_value(&mut self, request: &Value) -> Result<(), ()> {
        let encoded = serde_json::to_vec(request).map_err(|_| ())?;
        self.write_encoded(&encoded)
    }

    fn write_encoded(&mut self, encoded: &[u8]) -> Result<(), ()> {
        let stdin = self.stdin.as_mut().ok_or(())?;
        stdin.write_all(encoded).map_err(|_| ())?;
        stdin.write_all(b"\n").map_err(|_| ())?;
        stdin.flush().map_err(|_| ())
    }

    fn receive(&self, id: u64) -> Result<Value, McpReceiveError> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(McpReceiveError::Transport)?;
            let line = self
                .responses
                .recv_timeout(remaining)
                .map_err(|_| McpReceiveError::Transport)?;
            let response =
                serde_json::from_str::<Value>(&line).map_err(|_| McpReceiveError::Decode)?;
            if response.get("id").and_then(Value::as_u64) == Some(id) {
                return Ok(response);
            }
        }
    }

    fn close(&mut self) {
        self.stdin = None;
        if let Some(child) = self.child.as_mut() {
            let deadline = Instant::now() + Duration::from_secs(1);
            let mut exited = false;
            while Instant::now() < deadline {
                match child.try_wait() {
                    Ok(Some(_)) => {
                        exited = true;
                        break;
                    }
                    Ok(None) => thread::sleep(Duration::from_millis(10)),
                    Err(_) => break,
                }
            }
            if !exited {
                let _kill_result = child.kill();
            }
            let _wait_result = child.wait();
        }
        self.child = None;
        if let Some(reader) = self.reader.take() {
            let _join_result = reader.join();
        }
    }
}

impl Drop for McpSession {
    fn drop(&mut self) {
        self.close();
    }
}

fn tool_text(response: &Value) -> Option<&str> {
    if tool_call_failed(response) {
        return None;
    }
    response["result"]["content"]
        .as_array()?
        .first()?
        .get("text")?
        .as_str()
}

fn tool_call_failed(response: &Value) -> bool {
    response.get("error").is_some_and(|error| !error.is_null())
        || response["result"]["isError"] == Value::Bool(true)
}

#[allow(clippy::too_many_arguments)]
fn validate_build_provenance(
    release: BenchmarkRelease,
    checkout: &Path,
    head: &str,
    candidate_dirty: Option<bool>,
    expected_commit: Option<&str>,
    target: &Path,
    build_ok: bool,
    artifact: &Path,
) -> HarnessResult<BuildProvenance> {
    use sha2::{Digest, Sha256};

    let provenance_error = |rule| BenchmarkHarnessError::Provenance { release, rule };
    if !build_ok {
        return Err(BenchmarkHarnessError::Build {
            release,
            stage: "cargo_build",
        });
    }

    let canonical_checkout = checkout
        .canonicalize()
        .map_err(|_| provenance_error("checkout_missing"))?;
    if canonical_checkout != checkout {
        return Err(provenance_error("checkout_not_canonical"));
    }
    let canonical_target = target
        .canonicalize()
        .map_err(|_| provenance_error("target_missing"))?;
    if canonical_target != target {
        return Err(provenance_error("target_not_canonical"));
    }
    let is_resolved_commit = |commit: &str| {
        matches!(commit.len(), 40 | 64)
            && commit
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    if head.is_empty() {
        return Err(provenance_error("commit_missing"));
    }
    if !is_resolved_commit(head) {
        return Err(provenance_error("commit_not_resolved"));
    }
    match release {
        BenchmarkRelease::Baseline | BenchmarkRelease::Pr108 => {
            let expected_commit =
                expected_commit.ok_or_else(|| provenance_error("historical_commit_missing"))?;
            if !is_resolved_commit(expected_commit) {
                return Err(provenance_error("historical_commit_not_resolved"));
            }
            if head != expected_commit {
                return Err(provenance_error("historical_head_mismatch"));
            }
            if candidate_dirty.is_some() {
                return Err(provenance_error("historical_dirty_state"));
            }
        }
        BenchmarkRelease::Candidate => {
            if expected_commit.is_some() {
                return Err(provenance_error("candidate_historical_commit"));
            }
            if candidate_dirty.is_none() {
                return Err(provenance_error("candidate_dirty_state_missing"));
            }
        }
    }
    let canonical_artifact = artifact
        .canonicalize()
        .map_err(|_| provenance_error("artifact_missing"))?;
    if canonical_artifact != artifact {
        return Err(provenance_error("artifact_not_canonical"));
    }
    if !canonical_artifact.starts_with(&canonical_target) {
        return Err(provenance_error("artifact_outside_target"));
    }
    let bytes =
        std::fs::read(&canonical_artifact).map_err(|_| provenance_error("artifact_hash_source"))?;
    let sha256 = Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();

    Ok(BuildProvenance {
        release,
        commit: head.to_owned(),
        candidate_dirty,
        artifact: canonical_artifact,
        sha256,
    })
}

fn validate_measurement(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    latency_ns: &[u64],
    rss_bytes: &[u64],
) -> HarnessResult<ScenarioMeasurement> {
    let latency_ns: [u64; 9] =
        latency_ns
            .try_into()
            .map_err(|_| BenchmarkHarnessError::IncompleteMeasurement {
                release,
                scenario,
                field: "latency_samples",
            })?;
    let rss_bytes: [u64; 12] =
        rss_bytes
            .try_into()
            .map_err(|_| BenchmarkHarnessError::IncompleteMeasurement {
                release,
                scenario,
                field: "peak_rss",
            })?;
    let mut sorted_latency = latency_ns;
    sorted_latency.sort_unstable();

    Ok(ScenarioMeasurement {
        release,
        scenario,
        latency_ns,
        median_ns: sorted_latency[4],
        rss_bytes,
        post_first_search_rss_bytes: rss_bytes[0],
        peak_rss_bytes: rss_bytes.into_iter().max().expect("RSS array is non-empty"),
    })
}

fn validate_result_parity(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    expected: &SearchPayload,
    actual: &SearchPayload,
) -> HarnessResult<()> {
    let mismatch = |field| BenchmarkHarnessError::ResultMismatch {
        release,
        scenario,
        field,
    };
    if expected.matches.len() != actual.matches.len() {
        return Err(mismatch("count"));
    }
    if expected == actual {
        return Ok(());
    }

    let mut used = vec![false; actual.matches.len()];
    let same_members = expected.matches.iter().all(|expected_hit| {
        actual
            .matches
            .iter()
            .enumerate()
            .find(|(index, actual_hit)| !used[*index] && *actual_hit == expected_hit)
            .is_some_and(|(index, _)| {
                used[index] = true;
                true
            })
    });
    if same_members {
        return Err(mismatch("order"));
    }

    for (expected_hit, actual_hit) in expected.matches.iter().zip(&actual.matches) {
        if expected_hit.path != actual_hit.path {
            return Err(mismatch("path"));
        }
        if expected_hit.line_number != actual_hit.line_number {
            return Err(mismatch("line_number"));
        }
        if expected_hit.line_content != actual_hit.line_content {
            return Err(mismatch("line_content"));
        }
    }
    Err(mismatch("order"))
}

fn search_payload_digest(payload: &SearchPayload) -> String {
    use sha2::{Digest, Sha256};

    let compact_matches = serde_json::to_vec(&payload.matches)
        .expect("serializing the typed search payload cannot fail");
    Sha256::digest(compact_matches)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn evaluate_thresholds(measurements: &[ScenarioMeasurement]) -> HarnessResult<ThresholdEvaluation> {
    let releases = [
        BenchmarkRelease::Baseline,
        BenchmarkRelease::Pr108,
        BenchmarkRelease::Candidate,
    ];
    let scenarios = [
        BenchmarkScenario::DenseInvalid,
        BenchmarkScenario::Absent,
        BenchmarkScenario::Rare,
    ];
    for release in releases {
        for scenario in scenarios {
            if measurements
                .iter()
                .filter(|measurement| {
                    measurement.release == release && measurement.scenario == scenario
                })
                .count()
                != 1
            {
                return Err(BenchmarkHarnessError::IncompleteMeasurement {
                    release,
                    scenario,
                    field: "pair",
                });
            }
        }
    }

    let get = |release, scenario| {
        measurements
            .iter()
            .find(|measurement| measurement.release == release && measurement.scenario == scenario)
            .expect("release/scenario completeness was validated")
    };
    let baseline_dense = get(BenchmarkRelease::Baseline, BenchmarkScenario::DenseInvalid);
    let candidate_dense = get(BenchmarkRelease::Candidate, BenchmarkScenario::DenseInvalid);
    let pr108_absent = get(BenchmarkRelease::Pr108, BenchmarkScenario::Absent);
    let candidate_absent = get(BenchmarkRelease::Candidate, BenchmarkScenario::Absent);

    let dense_latency_limit =
        baseline_dense
            .median_ns
            .checked_mul(2)
            .ok_or(BenchmarkHarnessError::Threshold {
                scenario: BenchmarkScenario::DenseInvalid,
                rule: "candidate_median_le_2x_baseline",
            })?;
    if candidate_dense.median_ns > dense_latency_limit {
        return Err(BenchmarkHarnessError::Threshold {
            scenario: BenchmarkScenario::DenseInvalid,
            rule: "candidate_median_le_2x_baseline",
        });
    }

    let dense_rss_limit = baseline_dense.peak_rss_bytes.checked_add(2_097_152).ok_or(
        BenchmarkHarnessError::Threshold {
            scenario: BenchmarkScenario::DenseInvalid,
            rule: "candidate_peak_rss_le_baseline_plus_2mib",
        },
    )?;
    if candidate_dense.peak_rss_bytes > dense_rss_limit {
        return Err(BenchmarkHarnessError::Threshold {
            scenario: BenchmarkScenario::DenseInvalid,
            rule: "candidate_peak_rss_le_baseline_plus_2mib",
        });
    }

    let absent_candidate =
        candidate_absent
            .median_ns
            .checked_mul(5)
            .ok_or(BenchmarkHarnessError::Threshold {
                scenario: BenchmarkScenario::Absent,
                rule: "candidate_median_le_1_2x_pr108",
            })?;
    let absent_reference =
        pr108_absent
            .median_ns
            .checked_mul(6)
            .ok_or(BenchmarkHarnessError::Threshold {
                scenario: BenchmarkScenario::Absent,
                rule: "candidate_median_le_1_2x_pr108",
            })?;
    if absent_candidate > absent_reference {
        return Err(BenchmarkHarnessError::Threshold {
            scenario: BenchmarkScenario::Absent,
            rule: "candidate_median_le_1_2x_pr108",
        });
    }

    Ok(ThresholdEvaluation {
        dense_latency_ns: Comparison {
            candidate: candidate_dense.median_ns,
            reference: baseline_dense.median_ns,
            passed: true,
        },
        dense_rss_bytes: Comparison {
            candidate: candidate_dense.peak_rss_bytes,
            reference: baseline_dense.peak_rss_bytes,
            passed: true,
        },
        absent_latency_ns: Comparison {
            candidate: candidate_absent.median_ns,
            reference: pr108_absent.median_ns,
            passed: true,
        },
    })
}

fn validate_and_format_evidence(records: &[EvidenceRecord]) -> HarnessResult<Vec<String>> {
    let releases = [
        BenchmarkRelease::Baseline,
        BenchmarkRelease::Pr108,
        BenchmarkRelease::Candidate,
    ];
    let scenarios = [
        BenchmarkScenario::DenseInvalid,
        BenchmarkScenario::Absent,
        BenchmarkScenario::Rare,
    ];
    let mut ordered = Vec::with_capacity(9);
    for release in releases {
        for scenario in scenarios {
            let matches = records
                .iter()
                .filter(|record| record.release == release && record.scenario == scenario)
                .collect::<Vec<_>>();
            if matches.len() != 1 {
                return Err(BenchmarkHarnessError::IncompleteEvidence {
                    release,
                    scenario,
                    field: "pair",
                });
            }
            ordered.push(matches[0]);
        }
    }

    for record in &ordered {
        validate_evidence_record(record)?;
    }
    Ok(ordered.into_iter().map(format_evidence_record).collect())
}

fn validate_evidence_record(record: &EvidenceRecord) -> HarnessResult<()> {
    let incomplete = |field| BenchmarkHarnessError::IncompleteEvidence {
        release: record.release,
        scenario: record.scenario,
        field,
    };
    let require = |present: bool, field| {
        if present {
            Ok(())
        } else {
            Err(incomplete(field))
        }
    };

    require(record.commit.is_some(), "commit")?;
    if record.release == BenchmarkRelease::Candidate {
        require(record.candidate_dirty.is_some(), "candidate_dirty")?;
    } else if record.candidate_dirty.is_some() {
        return Err(BenchmarkHarnessError::ConfidentialData {
            field: "candidate_dirty",
        });
    }
    require(record.artifact.is_some(), "artifact")?;
    require(record.sha256.is_some(), "sha256")?;
    require(record.recipe_id.is_some(), "recipe_id")?;
    require(record.file_count.is_some(), "file_count")?;
    require(record.bytes_per_file.is_some(), "bytes_per_file")?;
    require(record.naming_rule.is_some(), "naming_rule")?;
    require(record.pattern_id.is_some(), "pattern_id")?;
    require(record.expected_count.is_some(), "expected_count")?;
    require(record.expected_sha256.is_some(), "expected_sha256")?;
    require(record.workers.is_some(), "workers")?;
    require(record.warmups.is_some(), "warmups")?;
    require(record.sample_count.is_some(), "sample_count")?;
    require(record.latency_ns.is_some(), "latency_ns")?;
    require(record.median_ns.is_some(), "median_ns")?;
    require(record.rss_provider.is_some(), "rss_provider")?;
    require(record.rss_bytes.is_some(), "rss_bytes")?;
    require(
        record.post_first_search_rss_bytes.is_some(),
        "post_first_search_rss_bytes",
    )?;
    require(record.peak_rss_bytes.is_some(), "peak_rss_bytes")?;
    require(record.thresholds.is_some(), "thresholds")?;
    require(record.cleanup.is_some(), "cleanup")?;

    let spec = ScenarioSpec::new(record.scenario);
    if record.recipe_id != Some(spec.recipe_id) {
        return Err(BenchmarkHarnessError::ConfidentialData { field: "recipe_id" });
    }
    if record.naming_rule != Some(spec.naming_rule) {
        return Err(BenchmarkHarnessError::ConfidentialData {
            field: "naming_rule",
        });
    }
    let expected_pattern = match record.scenario {
        BenchmarkScenario::DenseInvalid => "dense_invalid_needle",
        BenchmarkScenario::Absent => "absent_needle",
        BenchmarkScenario::Rare => "rare_needle",
    };
    if record.pattern_id != Some(expected_pattern) {
        return Err(BenchmarkHarnessError::ConfidentialData {
            field: "pattern_id",
        });
    }
    if record.rss_provider != Some("ps_rss_kib") {
        return Err(BenchmarkHarnessError::ConfidentialData {
            field: "rss_provider",
        });
    }
    Ok(())
}

fn format_evidence_record(record: &EvidenceRecord) -> String {
    let candidate_dirty = record
        .candidate_dirty
        .map_or_else(|| "n/a".to_owned(), |value| value.to_string());
    let cleanup = match record.cleanup.expect("validated cleanup") {
        Cleanup::ShutdownAndReaped => "shutdown_and_reaped",
        Cleanup::KilledAndReaped => "killed_and_reaped",
    };
    let thresholds = record.thresholds.as_ref().expect("validated thresholds");
    format!(
        "release={} scenario={} commit={} candidate_dirty={} artifact={} sha256={} recipe_id={} file_count={} bytes_per_file={} naming_rule={} pattern_id={} expected_count={} expected_sha256={} workers={} warmups={} sample_count={} latency_ns={:?} median_ns={} rss_provider={} rss_bytes={:?} post_first_search_rss_bytes={} peak_rss_bytes={} dense_latency_ns(candidate={},reference={},passed={}) dense_rss_bytes(candidate={},reference={},passed={}) absent_latency_ns(candidate={},reference={},passed={}) cleanup={cleanup}",
        release_label(record.release),
        scenario_label(record.scenario),
        record.commit.as_deref().expect("validated commit"),
        candidate_dirty,
        record
            .artifact
            .as_ref()
            .expect("validated artifact")
            .display(),
        record.sha256.as_deref().expect("validated sha256"),
        record.recipe_id.expect("validated recipe id"),
        record.file_count.expect("validated file count"),
        record.bytes_per_file.expect("validated bytes per file"),
        record.naming_rule.expect("validated naming rule"),
        record.pattern_id.expect("validated pattern id"),
        record.expected_count.expect("validated expected count"),
        record
            .expected_sha256
            .as_deref()
            .expect("validated expected digest"),
        record.workers.expect("validated workers"),
        record.warmups.expect("validated warmups"),
        record.sample_count.expect("validated sample count"),
        record.latency_ns.expect("validated latency samples"),
        record.median_ns.expect("validated median"),
        record.rss_provider.expect("validated RSS provider"),
        record.rss_bytes.expect("validated RSS samples"),
        record
            .post_first_search_rss_bytes
            .expect("validated post-first-search RSS"),
        record.peak_rss_bytes.expect("validated peak RSS"),
        thresholds.dense_latency_ns.candidate,
        thresholds.dense_latency_ns.reference,
        thresholds.dense_latency_ns.passed,
        thresholds.dense_rss_bytes.candidate,
        thresholds.dense_rss_bytes.reference,
        thresholds.dense_rss_bytes.passed,
        thresholds.absent_latency_ns.candidate,
        thresholds.absent_latency_ns.reference,
        thresholds.absent_latency_ns.passed,
    )
}

fn measurement(
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    median_ns: u64,
    post_first_search_rss_bytes: u64,
    peak_rss_bytes: u64,
) -> ScenarioMeasurement {
    let mut rss_bytes = [post_first_search_rss_bytes; 12];
    rss_bytes[11] = peak_rss_bytes;
    ScenarioMeasurement {
        release,
        scenario,
        latency_ns: [median_ns; 9],
        median_ns,
        rss_bytes,
        post_first_search_rss_bytes,
        peak_rss_bytes,
    }
}

fn threshold_measurements() -> Vec<ScenarioMeasurement> {
    let mut measurements = Vec::new();
    for release in [
        BenchmarkRelease::Baseline,
        BenchmarkRelease::Pr108,
        BenchmarkRelease::Candidate,
    ] {
        for scenario in [
            BenchmarkScenario::DenseInvalid,
            BenchmarkScenario::Absent,
            BenchmarkScenario::Rare,
        ] {
            let (median_ns, first_rss, peak_rss) = match (release, scenario) {
                (BenchmarkRelease::Baseline, BenchmarkScenario::DenseInvalid) => {
                    (100, 1_000, 2_000)
                }
                (BenchmarkRelease::Pr108, BenchmarkScenario::Absent) => (100, 3_000, 4_000),
                (BenchmarkRelease::Candidate, BenchmarkScenario::DenseInvalid) => {
                    (200, 1_500, 2_000 + 2_097_152)
                }
                (BenchmarkRelease::Candidate, BenchmarkScenario::Absent) => (120, 3_500, 4_500),
                (_, BenchmarkScenario::Rare) => (50, 5_000, u64::MAX),
                _ => (75, 2_500, 3_500),
            };
            measurements.push(measurement(
                release, scenario, median_ns, first_rss, peak_rss,
            ));
        }
    }
    measurements
}

fn expect_threshold_error(
    result: HarnessResult<ThresholdEvaluation>,
    expected_scenario: BenchmarkScenario,
) -> &'static str {
    let (scenario, rule) =
        match result.expect_err("threshold evaluation should reject the regression") {
            BenchmarkHarnessError::Threshold { scenario, rule } => Some((scenario, rule)),
            _ => None,
        }
        .expect("expected Threshold error");
    assert_eq!(scenario, expected_scenario);
    assert!(!rule.is_empty());
    rule
}

fn release_label(release: BenchmarkRelease) -> &'static str {
    match release {
        BenchmarkRelease::Baseline => "Baseline",
        BenchmarkRelease::Pr108 => "Pr108",
        BenchmarkRelease::Candidate => "Candidate",
    }
}

fn scenario_label(scenario: BenchmarkScenario) -> &'static str {
    match scenario {
        BenchmarkScenario::DenseInvalid => "DenseInvalid",
        BenchmarkScenario::Absent => "Absent",
        BenchmarkScenario::Rare => "Rare",
    }
}

fn complete_evidence_records() -> Vec<EvidenceRecord> {
    let thresholds = ThresholdEvaluation {
        dense_latency_ns: Comparison {
            candidate: 200,
            reference: 100,
            passed: true,
        },
        dense_rss_bytes: Comparison {
            candidate: 2_098_152,
            reference: 1_000,
            passed: true,
        },
        absent_latency_ns: Comparison {
            candidate: 120,
            reference: 100,
            passed: true,
        },
    };
    let mut records = Vec::new();
    for (release_index, release) in [
        BenchmarkRelease::Baseline,
        BenchmarkRelease::Pr108,
        BenchmarkRelease::Candidate,
    ]
    .into_iter()
    .enumerate()
    {
        for (scenario_index, scenario) in [
            BenchmarkScenario::DenseInvalid,
            BenchmarkScenario::Absent,
            BenchmarkScenario::Rare,
        ]
        .into_iter()
        .enumerate()
        {
            let id = (release_index * 3 + scenario_index + 1) as u64;
            let spec = ScenarioSpec::new(scenario);
            records.push(EvidenceRecord {
                release,
                scenario,
                commit: Some(format!("{id:040x}")),
                candidate_dirty: (release == BenchmarkRelease::Candidate)
                    .then_some(id.is_multiple_of(2)),
                artifact: Some(PathBuf::from(format!(
                    "/benchmark/target-{id}/release/tower"
                ))),
                sha256: Some(format!("{id:064x}")),
                recipe_id: Some(spec.recipe_id),
                file_count: Some(380 + id as usize),
                bytes_per_file: Some(4_000 + id as usize),
                naming_rule: Some(spec.naming_rule),
                pattern_id: Some(match scenario {
                    BenchmarkScenario::DenseInvalid => "dense_invalid_needle",
                    BenchmarkScenario::Absent => "absent_needle",
                    BenchmarkScenario::Rare => "rare_needle",
                }),
                expected_count: Some(id as usize),
                expected_sha256: Some(format!("{:064x}", id + 100)),
                workers: Some(1 + id as usize),
                warmups: Some(3),
                sample_count: Some(9),
                latency_ns: Some(std::array::from_fn(|sample| id * 1_000 + sample as u64)),
                median_ns: Some(id * 1_000 + 4),
                rss_provider: Some("ps_rss_kib"),
                rss_bytes: Some(std::array::from_fn(|sample| id * 10_000 + sample as u64)),
                post_first_search_rss_bytes: Some(id * 10_000),
                peak_rss_bytes: Some(id * 10_000 + 11),
                thresholds: Some(thresholds.clone()),
                cleanup: Some(if id.is_multiple_of(2) {
                    Cleanup::KilledAndReaped
                } else {
                    Cleanup::ShutdownAndReaped
                }),
            });
        }
    }
    records
}

fn expect_incomplete_evidence(
    result: HarnessResult<Vec<String>>,
    release: BenchmarkRelease,
    scenario: BenchmarkScenario,
    field: &'static str,
) {
    assert_eq!(
        result.expect_err("incomplete evidence should be rejected"),
        BenchmarkHarnessError::IncompleteEvidence {
            release,
            scenario,
            field,
        }
    );
}

fn expected_evidence_record(record: &EvidenceRecord) -> String {
    let candidate_dirty = record
        .candidate_dirty
        .map_or_else(|| "n/a".to_owned(), |value| value.to_string());
    let cleanup = match record.cleanup.expect("complete cleanup") {
        Cleanup::ShutdownAndReaped => "shutdown_and_reaped",
        Cleanup::KilledAndReaped => "killed_and_reaped",
    };
    let thresholds = record.thresholds.as_ref().expect("complete thresholds");
    format!(
        "release={} scenario={} commit={} candidate_dirty={} artifact={} sha256={} recipe_id={} file_count={} bytes_per_file={} naming_rule={} pattern_id={} expected_count={} expected_sha256={} workers={} warmups={} sample_count={} latency_ns={:?} median_ns={} rss_provider={} rss_bytes={:?} post_first_search_rss_bytes={} peak_rss_bytes={} dense_latency_ns(candidate={},reference={},passed={}) dense_rss_bytes(candidate={},reference={},passed={}) absent_latency_ns(candidate={},reference={},passed={}) cleanup={cleanup}",
        release_label(record.release),
        scenario_label(record.scenario),
        record.commit.as_deref().expect("complete commit"),
        candidate_dirty,
        record
            .artifact
            .as_ref()
            .expect("complete artifact")
            .display(),
        record.sha256.as_deref().expect("complete sha256"),
        record.recipe_id.expect("complete recipe id"),
        record.file_count.expect("complete file count"),
        record.bytes_per_file.expect("complete bytes per file"),
        record.naming_rule.expect("complete naming rule"),
        record.pattern_id.expect("complete pattern id"),
        record.expected_count.expect("complete expected count"),
        record
            .expected_sha256
            .as_deref()
            .expect("complete expected digest"),
        record.workers.expect("complete workers"),
        record.warmups.expect("complete warmups"),
        record.sample_count.expect("complete sample count"),
        record.latency_ns.expect("complete latency samples"),
        record.median_ns.expect("complete median"),
        record.rss_provider.expect("complete RSS provider"),
        record.rss_bytes.expect("complete RSS samples"),
        record
            .post_first_search_rss_bytes
            .expect("complete post-first-search RSS"),
        record.peak_rss_bytes.expect("complete peak RSS"),
        thresholds.dense_latency_ns.candidate,
        thresholds.dense_latency_ns.reference,
        thresholds.dense_latency_ns.passed,
        thresholds.dense_rss_bytes.candidate,
        thresholds.dense_rss_bytes.reference,
        thresholds.dense_rss_bytes.passed,
        thresholds.absent_latency_ns.candidate,
        thresholds.absent_latency_ns.reference,
        thresholds.absent_latency_ns.passed,
    )
}

#[test]
fn benchmark_provenance_rejects_mismatched_builds() {
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().expect("temporary harness root");
    let checkout = root.path().join("checkout");
    let target = checkout.join("target-baseline");
    let artifact = target.join("release/tower");
    std::fs::create_dir_all(artifact.parent().expect("artifact parent")).expect("target tree");
    std::fs::write(&artifact, b"tower-binary").expect("artifact fixture");
    let checkout = checkout.canonicalize().expect("canonical checkout");
    let target = target.canonicalize().expect("canonical target");
    let artifact = artifact.canonicalize().expect("canonical artifact");
    let head = "1111111111111111111111111111111111111111";

    assert_eq!(
        validate_build_provenance(
            BenchmarkRelease::Baseline,
            &checkout,
            head,
            None,
            Some(head),
            &target,
            false,
            &artifact,
        )
        .expect_err("failed build must be mapped before provenance inspection"),
        BenchmarkHarnessError::Build {
            release: BenchmarkRelease::Baseline,
            stage: "cargo_build",
        }
    );

    #[derive(Clone, Copy)]
    struct Inputs<'a> {
        release: BenchmarkRelease,
        checkout: &'a Path,
        head: &'a str,
        dirty: Option<bool>,
        historical: Option<&'a str>,
        target: &'a Path,
        artifact: &'a Path,
    }
    let baseline = Inputs {
        release: BenchmarkRelease::Baseline,
        checkout: &checkout,
        head,
        dirty: None,
        historical: Some(head),
        target: &target,
        artifact: &artifact,
    };
    let candidate = Inputs {
        release: BenchmarkRelease::Candidate,
        dirty: Some(false),
        historical: None,
        ..baseline
    };
    let outside = root.path().join("outside-tower");
    std::fs::write(&outside, b"outside").expect("outside artifact fixture");
    let outside = outside.canonicalize().expect("canonical outside artifact");
    for (rule, input) in [
        (
            "checkout_missing",
            Inputs {
                checkout: &root.path().join("missing-checkout"),
                ..baseline
            },
        ),
        (
            "checkout_not_canonical",
            Inputs {
                checkout: &root.path().join("checkout/../checkout"),
                ..baseline
            },
        ),
        (
            "target_missing",
            Inputs {
                target: &root.path().join("missing-target"),
                ..baseline
            },
        ),
        (
            "target_not_canonical",
            Inputs {
                target: &target.join("../target-baseline"),
                ..baseline
            },
        ),
        (
            "historical_head_mismatch",
            Inputs {
                historical: Some("2222222222222222222222222222222222222222"),
                ..baseline
            },
        ),
        (
            "historical_commit_missing",
            Inputs {
                release: BenchmarkRelease::Pr108,
                historical: None,
                ..baseline
            },
        ),
        (
            "historical_dirty_state",
            Inputs {
                dirty: Some(false),
                ..baseline
            },
        ),
        (
            "historical_commit_not_resolved",
            Inputs {
                historical: Some("baseline-branch"),
                ..baseline
            },
        ),
        (
            "candidate_historical_commit",
            Inputs {
                historical: Some(head),
                ..candidate
            },
        ),
        (
            "candidate_dirty_state_missing",
            Inputs {
                dirty: None,
                ..candidate
            },
        ),
        (
            "commit_missing",
            Inputs {
                head: "",
                ..candidate
            },
        ),
        (
            "commit_not_resolved",
            Inputs {
                head: "candidate-commit",
                dirty: Some(true),
                ..candidate
            },
        ),
        (
            "artifact_missing",
            Inputs {
                artifact: &target.join("release/missing-tower"),
                ..baseline
            },
        ),
        (
            "artifact_not_canonical",
            Inputs {
                artifact: &target.join("release/../release/tower"),
                ..baseline
            },
        ),
        (
            "artifact_outside_target",
            Inputs {
                artifact: &outside,
                ..baseline
            },
        ),
        (
            "artifact_hash_source",
            Inputs {
                artifact: &target.join("release"),
                ..baseline
            },
        ),
    ] {
        let result = validate_build_provenance(
            input.release,
            input.checkout,
            input.head,
            input.dirty,
            input.historical,
            input.target,
            true,
            input.artifact,
        );
        assert_eq!(
            result.expect_err(rule),
            BenchmarkHarnessError::Provenance {
                release: input.release,
                rule
            }
        );
    }

    let accepted = validate_build_provenance(
        BenchmarkRelease::Baseline,
        &checkout,
        head,
        None,
        Some(head),
        &target,
        true,
        &artifact,
    )
    .expect("valid historical artifact");
    assert_eq!(accepted.release, BenchmarkRelease::Baseline);
    assert_eq!(accepted.commit, head);
    assert_eq!(accepted.candidate_dirty, None);
    assert_eq!(accepted.artifact, artifact);
    let expected_sha256 = Sha256::digest(b"tower-binary")
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert_eq!(accepted.sha256, expected_sha256);
    assert_eq!(accepted.sha256.len(), 64);
    assert!(
        accepted
            .sha256
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    );

    let sibling_target = root.path().join("target-sibling");
    let sibling_artifact = sibling_target.join("release/tower");
    std::fs::create_dir_all(sibling_artifact.parent().expect("sibling artifact parent"))
        .expect("sibling target tree");
    std::fs::write(&sibling_artifact, b"tower-binary").expect("sibling artifact fixture");
    let sibling_target = sibling_target
        .canonicalize()
        .expect("canonical sibling target");
    let sibling_artifact = sibling_artifact
        .canonicalize()
        .expect("canonical sibling artifact");
    let accepted_sibling_target = validate_build_provenance(
        BenchmarkRelease::Baseline,
        &checkout,
        head,
        None,
        Some(head),
        &sibling_target,
        true,
        &sibling_artifact,
    )
    .expect("harness-owned target may be a checkout sibling");
    assert_eq!(accepted_sibling_target.artifact, sibling_artifact);

    let candidate_head = "3333333333333333333333333333333333333333";
    let candidate = validate_build_provenance(
        BenchmarkRelease::Candidate,
        &checkout,
        candidate_head,
        Some(true),
        None,
        &target,
        true,
        &artifact,
    )
    .expect("valid candidate artifact");
    assert_eq!(candidate.release, BenchmarkRelease::Candidate);
    assert_eq!(candidate.commit, candidate_head);
    assert_eq!(candidate.candidate_dirty, Some(true));
    assert_eq!(candidate.artifact, artifact);
    assert_eq!(candidate.sha256, expected_sha256);
}

#[test]
fn benchmark_thresholds_reject_regressions() {
    let latency = [9, 1, 8, 2, 7, 3, 6, 4, 5];
    let rss = [40, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 50];
    let validated = validate_measurement(
        BenchmarkRelease::Baseline,
        BenchmarkScenario::DenseInvalid,
        &latency,
        &rss,
    )
    .expect("complete measurement");
    assert_eq!(validated.latency_ns, latency);
    assert_eq!(validated.median_ns, 5);
    assert_eq!(validated.rss_bytes, rss);
    assert_eq!(validated.post_first_search_rss_bytes, 40);
    assert_eq!(validated.peak_rss_bytes, 50);

    for invalid_latency in [&latency[..0], &latency[..8], &[0; 10][..]] {
        assert_eq!(
            validate_measurement(
                BenchmarkRelease::Candidate,
                BenchmarkScenario::Absent,
                invalid_latency,
                &rss,
            )
            .expect_err("latency sample cardinality must be exact"),
            BenchmarkHarnessError::IncompleteMeasurement {
                release: BenchmarkRelease::Candidate,
                scenario: BenchmarkScenario::Absent,
                field: "latency_samples",
            }
        );
    }
    for invalid_rss in [&rss[..0], &rss[..11], &[0; 13][..]] {
        assert_eq!(
            validate_measurement(
                BenchmarkRelease::Candidate,
                BenchmarkScenario::DenseInvalid,
                &latency,
                invalid_rss,
            )
            .expect_err("RSS observation cardinality must be exact"),
            BenchmarkHarnessError::IncompleteMeasurement {
                release: BenchmarkRelease::Candidate,
                scenario: BenchmarkScenario::DenseInvalid,
                field: "peak_rss",
            }
        );
    }

    let equality =
        evaluate_thresholds(&threshold_measurements()).expect("boundary equality passes");
    assert_eq!(
        equality,
        ThresholdEvaluation {
            dense_latency_ns: Comparison {
                candidate: 200,
                reference: 100,
                passed: true,
            },
            dense_rss_bytes: Comparison {
                candidate: 2_099_152,
                reference: 2_000,
                passed: true,
            },
            absent_latency_ns: Comparison {
                candidate: 120,
                reference: 100,
                passed: true,
            },
        }
    );

    let mut dense_latency_regression = threshold_measurements();
    dense_latency_regression[6].median_ns = 201;
    let dense_latency_rule = expect_threshold_error(
        evaluate_thresholds(&dense_latency_regression),
        BenchmarkScenario::DenseInvalid,
    );

    let mut dense_rss_regression = threshold_measurements();
    dense_rss_regression[6].post_first_search_rss_bytes = 1_500;
    dense_rss_regression[6].peak_rss_bytes = 2_000 + 2_097_153;
    dense_rss_regression[6].rss_bytes[11] = 2_000 + 2_097_153;
    let dense_rss_rule = expect_threshold_error(
        evaluate_thresholds(&dense_rss_regression),
        BenchmarkScenario::DenseInvalid,
    );

    let mut first_reading_is_peak = threshold_measurements();
    first_reading_is_peak[6].post_first_search_rss_bytes = 2_000 + 2_097_152;
    first_reading_is_peak[6].peak_rss_bytes = 2_000 + 2_097_152;
    first_reading_is_peak[6].rss_bytes = [1_000; 12];
    first_reading_is_peak[6].rss_bytes[0] = 2_000 + 2_097_152;
    assert!(evaluate_thresholds(&first_reading_is_peak).is_ok());

    let mut absent_regression = threshold_measurements();
    absent_regression[7].median_ns = 121;
    let absent_rule = expect_threshold_error(
        evaluate_thresholds(&absent_regression),
        BenchmarkScenario::Absent,
    );
    assert_ne!(dense_latency_rule, dense_rss_rule);
    assert_ne!(dense_latency_rule, absent_rule);
    assert_ne!(dense_rss_rule, absent_rule);

    let mut missing_pair = threshold_measurements();
    missing_pair.pop();
    assert_eq!(
        evaluate_thresholds(&missing_pair).expect_err("all release/scenario pairs are required"),
        BenchmarkHarnessError::IncompleteMeasurement {
            release: BenchmarkRelease::Candidate,
            scenario: BenchmarkScenario::Rare,
            field: "pair",
        }
    );
    let mut duplicate_pair = threshold_measurements();
    duplicate_pair.push(duplicate_pair[0].clone());
    assert_eq!(
        evaluate_thresholds(&duplicate_pair).expect_err("duplicate pairs are rejected"),
        BenchmarkHarnessError::IncompleteMeasurement {
            release: BenchmarkRelease::Baseline,
            scenario: BenchmarkScenario::DenseInvalid,
            field: "pair",
        }
    );

    let mut dense_overflow = threshold_measurements();
    dense_overflow[0].median_ns = u64::MAX;
    dense_overflow[6].median_ns = u64::MAX;
    assert_eq!(
        expect_threshold_error(
            evaluate_thresholds(&dense_overflow),
            BenchmarkScenario::DenseInvalid,
        ),
        dense_latency_rule
    );
    let mut rss_overflow = threshold_measurements();
    rss_overflow[0].peak_rss_bytes = u64::MAX;
    rss_overflow[6].peak_rss_bytes = u64::MAX;
    assert_eq!(
        expect_threshold_error(
            evaluate_thresholds(&rss_overflow),
            BenchmarkScenario::DenseInvalid,
        ),
        dense_rss_rule
    );
    let mut absent_overflow = threshold_measurements();
    absent_overflow[4].median_ns = u64::MAX;
    absent_overflow[7].median_ns = u64::MAX;
    assert_eq!(
        expect_threshold_error(
            evaluate_thresholds(&absent_overflow),
            BenchmarkScenario::Absent
        ),
        absent_rule
    );
}

#[test]
fn benchmark_result_parity_rejects_mismatched_payloads() {
    let dense = ScenarioSpec::new(BenchmarkScenario::DenseInvalid);
    assert_eq!(dense.search_pattern, "x");
    assert!(dense.expected.matches.is_empty());

    let expected = SearchPayload {
        matches: vec![
            SearchHit {
                path: "alpha.txt".into(),
                line_number: 1,
                line_content: "first needle".into(),
            },
            SearchHit {
                path: "beta.txt".into(),
                line_number: 7,
                line_content: "second needle".into(),
            },
        ],
    };
    validate_result_parity(
        BenchmarkRelease::Candidate,
        BenchmarkScenario::Rare,
        &expected,
        &expected,
    )
    .expect("an exact payload passes");

    let decoded: SearchPayload = serde_json::from_str(
        r#"{"matches":[{"path":"alpha.txt","line_number":1,"line_content":"first needle"},{"path":"beta.txt","line_number":7,"line_content":"second needle"}]}"#,
    )
    .expect("the public payload shape decodes");
    assert_eq!(decoded, expected);
    for payload in [
        r#"{"matches":[{"path":"alpha.txt","line_number":1,"line_content":"first needle","file_id":"private"}]}"#,
        r#"{"matches":[],"unexpected":"private"}"#,
    ] {
        assert!(
            serde_json::from_str::<SearchPayload>(payload).is_err(),
            "unexpected response fields must be rejected"
        );
    }
    assert_eq!(
        search_payload_digest(&expected),
        "ae17e7225b85ebfb4235bc76a0c51dea61b4b2c8346be75f9053b3e4a5f8ec50"
    );
    assert_eq!(
        search_payload_digest(&SearchPayload {
            matches: Vec::new()
        }),
        "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
    );

    let mut mismatches = Vec::new();
    let mut count = expected.clone();
    count.matches.pop();
    mismatches.push((count, "count"));
    let mut path = expected.clone();
    path.matches[0].path = "changed.txt".into();
    mismatches.push((path, "path"));
    let mut line_number = expected.clone();
    line_number.matches[0].line_number = 0;
    mismatches.push((line_number, "line_number"));
    let mut line_content = expected.clone();
    line_content.matches[0].line_content = "changed".into();
    mismatches.push((line_content, "line_content"));
    let mut order = expected.clone();
    order.matches.swap(0, 1);
    mismatches.push((order, "order"));

    for (actual, field) in mismatches {
        assert_eq!(
            validate_result_parity(
                BenchmarkRelease::Candidate,
                BenchmarkScenario::Rare,
                &expected,
                &actual,
            )
            .expect_err("all structured payload differences are fatal"),
            BenchmarkHarnessError::ResultMismatch {
                release: BenchmarkRelease::Candidate,
                scenario: BenchmarkScenario::Rare,
                field,
            }
        );
    }
}

#[test]
fn benchmark_evidence_formats_complete_records() {
    let records = complete_evidence_records();
    let expected = records
        .iter()
        .map(expected_evidence_record)
        .collect::<Vec<_>>();
    let mut shuffled = records;
    shuffled.rotate_left(4);
    let formatted = validate_and_format_evidence(&shuffled).expect("complete evidence set");
    assert_eq!(formatted.len(), 9);
    assert_eq!(formatted, expected);
}

#[test]
fn benchmark_evidence_rejects_incomplete_records() {
    type OmitField = fn(&mut EvidenceRecord);
    let omissions: &[(&str, OmitField)] = &[
        ("commit", |record| record.commit = None),
        ("artifact", |record| record.artifact = None),
        ("sha256", |record| record.sha256 = None),
        ("recipe_id", |record| record.recipe_id = None),
        ("file_count", |record| record.file_count = None),
        ("bytes_per_file", |record| record.bytes_per_file = None),
        ("naming_rule", |record| record.naming_rule = None),
        ("pattern_id", |record| record.pattern_id = None),
        ("expected_count", |record| record.expected_count = None),
        ("expected_sha256", |record| record.expected_sha256 = None),
        ("workers", |record| record.workers = None),
        ("warmups", |record| record.warmups = None),
        ("sample_count", |record| record.sample_count = None),
        ("latency_ns", |record| record.latency_ns = None),
        ("median_ns", |record| record.median_ns = None),
        ("rss_provider", |record| record.rss_provider = None),
        ("rss_bytes", |record| record.rss_bytes = None),
        ("post_first_search_rss_bytes", |record| {
            record.post_first_search_rss_bytes = None;
        }),
        ("peak_rss_bytes", |record| record.peak_rss_bytes = None),
        ("thresholds", |record| record.thresholds = None),
        ("cleanup", |record| record.cleanup = None),
    ];
    for (field, omit) in omissions {
        let mut records = complete_evidence_records();
        omit(&mut records[0]);
        expect_incomplete_evidence(
            validate_and_format_evidence(&records),
            BenchmarkRelease::Baseline,
            BenchmarkScenario::DenseInvalid,
            field,
        );
    }

    let mut missing_candidate_dirty = complete_evidence_records();
    missing_candidate_dirty[6].candidate_dirty = None;
    expect_incomplete_evidence(
        validate_and_format_evidence(&missing_candidate_dirty),
        BenchmarkRelease::Candidate,
        BenchmarkScenario::DenseInvalid,
        "candidate_dirty",
    );

    let mut missing_pair = complete_evidence_records();
    missing_pair.pop();
    expect_incomplete_evidence(
        validate_and_format_evidence(&missing_pair),
        BenchmarkRelease::Candidate,
        BenchmarkScenario::Rare,
        "pair",
    );
    let mut duplicate_pair = complete_evidence_records();
    duplicate_pair.push(duplicate_pair[0].clone());
    expect_incomplete_evidence(
        validate_and_format_evidence(&duplicate_pair),
        BenchmarkRelease::Baseline,
        BenchmarkScenario::DenseInvalid,
        "pair",
    );
}

fn run_confidentiality_assertions() {
    const SENTINEL_PATH: &str = "PRIVATE_SOCKET_RUNTIME_PATH_4fcb";
    const SENTINEL_LINE: &str = "PRIVATE_SOURCE_LINE_91bd";
    const SENTINEL_PATTERN: &str = "PRIVATE_SEARCH_PATTERN_2a61";
    const SENTINEL_STDERR: &str = "PRIVATE_DAEMON_STDERR_bf37";
    const SENTINEL_COMMAND: &str = "PRIVATE_COMMAND_OUTPUT_68c0";

    let expected = SearchPayload {
        matches: vec![SearchHit {
            path: SENTINEL_PATH.into(),
            line_number: 1,
            line_content: SENTINEL_LINE.into(),
        }],
    };
    validate_result_parity(
        BenchmarkRelease::Baseline,
        BenchmarkScenario::Rare,
        &expected,
        &expected,
    )
    .expect("matching sensitive payload is accepted without rendering it");
    let actual = SearchPayload {
        matches: vec![SearchHit {
            path: format!("changed-{SENTINEL_PATH}"),
            line_number: 1,
            line_content: format!("changed-{SENTINEL_LINE}"),
        }],
    };
    let mismatch = validate_result_parity(
        BenchmarkRelease::Baseline,
        BenchmarkScenario::Rare,
        &expected,
        &actual,
    )
    .expect_err("mismatched sensitive payload is rejected");

    let root = tempfile::tempdir().expect("temporary confidentiality root");
    let checkout = root.path().join("checkout");
    let target = checkout.join("target");
    std::fs::create_dir_all(&target).expect("confidentiality target");
    let rejected_artifact = root.path().join(SENTINEL_PATH);
    std::fs::write(&rejected_artifact, b"artifact").expect("sentinel artifact");
    let checkout = checkout.canonicalize().expect("canonical checkout");
    let target = target.canonicalize().expect("canonical target");
    let rejected_artifact = rejected_artifact
        .canonicalize()
        .expect("canonical rejected artifact");
    let provenance = validate_build_provenance(
        BenchmarkRelease::Candidate,
        &checkout,
        "4444444444444444444444444444444444444444",
        Some(false),
        None,
        &target,
        true,
        &rejected_artifact,
    )
    .expect_err("artifact outside the harness target is rejected");

    let records = complete_evidence_records();
    let evidence = validate_and_format_evidence(&records).expect("sanitized evidence");
    let mut incomplete = records.clone();
    incomplete[0].commit = None;
    let incomplete = validate_and_format_evidence(&incomplete)
        .expect_err("incomplete sensitive evidence is rejected");

    let confidential_labels: &[(&str, EvidenceRecordMutator)] = &[
        ("recipe_id", |record| {
            record.recipe_id = Some(SENTINEL_PATTERN)
        }),
        ("naming_rule", |record| {
            record.naming_rule = Some(SENTINEL_PATTERN)
        }),
        ("pattern_id", |record| {
            record.pattern_id = Some(SENTINEL_PATTERN)
        }),
        ("rss_provider", |record| {
            record.rss_provider = Some(SENTINEL_PATTERN)
        }),
    ];
    for (field, replace) in confidential_labels {
        let mut confidential_label = records.clone();
        replace(&mut confidential_label[0]);
        assert_eq!(
            validate_and_format_evidence(&confidential_label)
                .expect_err("unapproved labels are confidential input"),
            BenchmarkHarnessError::ConfidentialData { field }
        );
    }

    let observable = format!(
        "{evidence:?}\n{mismatch}\n{mismatch:?}\n{provenance}\n{provenance:?}\n{incomplete}\n{incomplete:?}"
    );
    for secret in [
        SENTINEL_PATH,
        SENTINEL_LINE,
        SENTINEL_PATTERN,
        SENTINEL_STDERR,
        SENTINEL_COMMAND,
        "TOWER_PRIVATE_ENV_NAME_0d20",
        "PRIVATE_ENV_VALUE_e753",
    ] {
        assert!(
            !observable.contains(secret),
            "observable output leaked {secret}"
        );
    }
}

#[test]
fn benchmark_evidence_omits_sensitive_data() {
    run_confidentiality_assertions();
}

#[test]
fn benchmark_lifecycle_failures_map_to_exact_errors() {
    let release = BenchmarkRelease::Candidate;
    let scenario = BenchmarkScenario::DenseInvalid;
    assert_readiness_polling(release, scenario);
    assert_lifecycle_mapping_and_redaction(release, scenario);
    assert_reindex_validation(release, scenario);
    assert_teardown_precedence(release, scenario);
}

fn assert_readiness_polling(release: BenchmarkRelease, scenario: BenchmarkScenario) {
    use core_engine::adapters::daemon::{StartupFailureClass, StartupPhase};
    let phase = StartupPhase::WorkspaceReconciling;
    let failure_class = StartupFailureClass::Reconciliation;
    let starting = DaemonLifecycle::Starting { phase };
    let preparing = Ok(Some((
        starting.clone(),
        CapabilityReadiness::Preparing { phase },
    )));
    let ready = Ok(Some((DaemonLifecycle::Ready, CapabilityReadiness::Ready)));
    let mut delayed = [Ok(None), preparing.clone(), ready].into_iter();
    wait_for_readiness(release, scenario, || {
        delayed.next().expect("unexpected extra probe")
    })
    .expect("workspace eventually ready");
    assert_eq!(delayed.len(), 0);

    for terminal in [
        Err(()), // deadline expired
        Ok(Some((
            starting,
            CapabilityReadiness::Failed { failure_class },
        ))),
        Ok(Some((
            DaemonLifecycle::Failed { failure_class },
            CapabilityReadiness::Ready,
        ))),
        Ok(Some((
            DaemonLifecycle::Stopping,
            CapabilityReadiness::Ready,
        ))),
        Ok(Some((
            DaemonLifecycle::Stopping,
            CapabilityReadiness::Stopping,
        ))),
    ] {
        let mut probes = [preparing.clone(), terminal].into_iter();
        let result = wait_for_readiness(release, scenario, || {
            probes.next().expect("polled after terminal status")
        });
        assert_eq!(
            result,
            Err(BenchmarkHarnessError::Readiness { release, scenario })
        );
        assert_eq!(probes.len(), 0);
    }
}

fn assert_lifecycle_mapping_and_redaction(release: BenchmarkRelease, scenario: BenchmarkScenario) {
    let secrets = [
        "PRIVATE_STDERR_4c01",
        "PRIVATE_COMMAND_OUTPUT_5a02",
        "PRIVATE_RESPONSE_BODY_6b03",
        "PRIVATE_ENVIRONMENT_NAME_7c04",
        "PRIVATE_ENVIRONMENT_VALUE_8d05",
        "PRIVATE_SOCKET_PATH_9e06",
    ];
    let success = map_lifecycle_result(
        release,
        scenario,
        LifecycleStep::Readiness,
        Ok::<(), ()>(()),
    );
    let mut captured_output = Vec::new();
    write_lifecycle_observation(&mut captured_output, &success)
        .expect("capture sanitized success output");

    let cases = [
        (
            LifecycleStep::Readiness,
            BenchmarkHarnessError::Readiness { release, scenario },
        ),
        (
            LifecycleStep::Reindex,
            BenchmarkHarnessError::Reindex { release, scenario },
        ),
        (
            LifecycleStep::Initialize,
            BenchmarkHarnessError::Mcp {
                release,
                scenario,
                operation: "initialize",
            },
        ),
        (
            LifecycleStep::WarmupSearch,
            BenchmarkHarnessError::Mcp {
                release,
                scenario,
                operation: "warmup_search",
            },
        ),
        (
            LifecycleStep::MeasuredSearch,
            BenchmarkHarnessError::Mcp {
                release,
                scenario,
                operation: "measured_search",
            },
        ),
        (
            LifecycleStep::DecodeSearchResponse,
            BenchmarkHarnessError::Mcp {
                release,
                scenario,
                operation: "decode_search_response",
            },
        ),
        (
            LifecycleStep::Shutdown,
            BenchmarkHarnessError::Shutdown { release, scenario },
        ),
        (
            LifecycleStep::Reap,
            BenchmarkHarnessError::Reap { release, scenario },
        ),
    ];
    for (step, expected) in cases {
        let result = map_lifecycle_result(release, scenario, step, Err::<(), _>(secrets));
        write_lifecycle_observation(&mut captured_output, &result)
            .expect("capture sanitized failure output");
        let actual = result.expect_err("injected lifecycle boundary must fail");
        assert_eq!(actual, expected);
    }

    let observable = String::from_utf8(captured_output).expect("captured output is UTF-8");
    for secret in secrets {
        assert!(
            !observable.contains(secret),
            "lifecycle output leaked a boundary input"
        );
    }
}

fn assert_reindex_validation(release: BenchmarkRelease, scenario: BenchmarkScenario) {
    let valid_reindex = json!({
        "result": {
            "content": [{"type": "text", "text": "{\"files_indexed\":384}"}]
        }
    });
    validate_reindex_response(&valid_reindex).expect("valid reindex payload");
    for malformed in ["null", "{}", "{\"files_indexed\":\"384\"}"] {
        let response = json!({
            "result": {"content": [{"type": "text", "text": malformed}]}
        });
        let result = map_lifecycle_result(
            release,
            scenario,
            LifecycleStep::Reindex,
            validate_reindex_response(&response),
        );

        assert_eq!(
            result.expect_err("malformed reindex payload must fail"),
            BenchmarkHarnessError::Reindex { release, scenario }
        );
    }
}

fn assert_teardown_precedence(release: BenchmarkRelease, scenario: BenchmarkScenario) {
    let readiness = BenchmarkHarnessError::Readiness { release, scenario };
    assert_eq!(
        resolve_teardown(
            release,
            scenario,
            Err::<(), _>(readiness.clone()),
            TeardownOutcome {
                shutdown_ok: false,
                reaped: true,
                cleanup: Cleanup::KilledAndReaped,
            },
        )
        .expect_err("the causal operation failure outranks shutdown failure"),
        readiness
    );
    assert_eq!(
        resolve_teardown(
            release,
            scenario,
            Ok(()),
            TeardownOutcome {
                shutdown_ok: false,
                reaped: true,
                cleanup: Cleanup::KilledAndReaped,
            },
        )
        .expect_err("shutdown failure is reported after successful work"),
        BenchmarkHarnessError::Shutdown { release, scenario }
    );
    assert_eq!(
        resolve_teardown(
            release,
            scenario,
            Err::<(), _>(readiness),
            TeardownOutcome {
                shutdown_ok: false,
                reaped: false,
                cleanup: Cleanup::KilledAndReaped,
            },
        )
        .expect_err("reap failure has deterministic precedence"),
        BenchmarkHarnessError::Reap { release, scenario }
    );
}

#[cfg(unix)]
#[test]
#[rustfmt::skip]
fn benchmark_daemon_is_reaped_after_error_and_panic
() {
    fn spawn_child() -> Child {
        Command::new("sh")
            .args(["-c", "exec sleep 60"])
            .spawn()
            .expect("spawn short-lived test-owned child")
    }

    for panic_path in [false, true] {
        let child = spawn_child();
        let pid = child.id().to_string();
        let events = Arc::new(Mutex::new(Vec::new()));
        let cleanup_events = Arc::clone(&events);
        let result = std::panic::catch_unwind(move || {
            let _owner = BenchmarkDaemonOwner::injected(
                child,
                BenchmarkRelease::Candidate,
                BenchmarkScenario::DenseInvalid,
                cleanup_events,
            );
            assert!(!panic_path, "exercise panic unwind cleanup");
            Err::<(), ()>(())
        });
        if panic_path {
            assert!(result.is_err(), "panic path reaches catch_unwind");
        } else {
            assert!(
                matches!(result, Ok(Err(()))),
                "ordinary error unwinds guard scope"
            );
        }

        let status = Command::new("kill")
            .args(["-0", &pid])
            .stderr(Stdio::null())
            .status()
            .expect("probe exact test-owned child");
        assert!(!status.success(), "test-owned child {pid} was not reaped");
        assert_eq!(
            *events.lock().expect("cleanup event lock"),
            vec!["shutdown", "kill", "wait"],
            "cleanup requests shutdown before forced kill and always waits"
        );
    }

    let child = spawn_child();
    let pid = child.id().to_string();
    let started = Instant::now();
    assert!(
        !wait_for_command_until(child, Instant::now() + Duration::from_millis(50)),
        "a helper command that exceeds its deadline must fail"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "helper command timeout must remain bounded"
    );
    let status = Command::new("kill")
        .args(["-0", &pid])
        .stderr(Stdio::null())
        .status()
        .expect("probe timed-out helper child");
    assert!(!status.success(), "timed-out helper child {pid} was not reaped");
}

#[test]
#[ignore = "requires three explicitly supplied release checkouts and release binaries"]
fn release_text_search_preserves_results_and_meets_performance_limits() -> HarnessResult<()> {
    let checkout_inputs = [
        (
            BenchmarkRelease::Baseline,
            "TOWER_TEXT_SEARCH_BASELINE_CHECKOUT",
        ),
        (BenchmarkRelease::Pr108, "TOWER_TEXT_SEARCH_PR108_CHECKOUT"),
        (
            BenchmarkRelease::Candidate,
            "TOWER_TEXT_SEARCH_CANDIDATE_CHECKOUT",
        ),
    ];
    let mut checkouts = Vec::with_capacity(checkout_inputs.len());
    for (release, variable) in checkout_inputs {
        let supplied = std::env::var_os(variable).ok_or(BenchmarkHarnessError::Provenance {
            release,
            rule: "checkout_env_missing",
        })?;
        let supplied = PathBuf::from(supplied);
        if !supplied.is_absolute() {
            return Err(BenchmarkHarnessError::Provenance {
                release,
                rule: "checkout_not_absolute",
            });
        }
        let root = supplied
            .canonicalize()
            .map_err(|_| BenchmarkHarnessError::Provenance {
                release,
                rule: "checkout_missing",
            })?;
        checkouts.push(BenchmarkCheckout { release, root });
    }

    let mut benchmark = ReleaseTextSearchBenchmark {
        runner: RealProcessRunner::new(),
        checkouts,
    };
    for record in benchmark.run()? {
        println!("{record}");
    }
    println!(
        "historical_context pr108_absent_observation_ms=0.69 rounded_1_20x_ms=0.83 role=context_only"
    );
    Ok(())
}
