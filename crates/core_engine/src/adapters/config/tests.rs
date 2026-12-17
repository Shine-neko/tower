use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::tempdir;

use super::{
    AgentMemoryConfigurationReason, AgentMemoryPersistenceMode, AgentMemoryStartupPolicy,
    ConfigError, load,
};
use crate::adapters::cli::GlobalOpts;
use crate::adapters::daemon::engine::{
    AgentMemoryProviderOutcome, AgentMemoryProviderStep, AgentMemoryRuntime,
};
use crate::adapters::daemon::engine::{build_engine, host_memory_configuration};
use crate::ports::{
    AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryNamespace, AgentMemoryScanRequest,
    AgentMemoryScanResult, AgentMemoryStorageError, AgentMemoryStoragePort,
    AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest,
};

fn write_config(root: &Path, body: &str) {
    let directory = root.join(".tower");
    fs::create_dir_all(&directory).expect("create configuration directory");
    fs::write(directory.join("config.toml"), body).expect("write configuration");
}

fn assert_agent_memory_error(
    body: &str,
    expected_field: &'static str,
    expected_reason: AgentMemoryConfigurationReason,
) {
    let workspace = tempdir().expect("create workspace");
    let eager_sidecar_marker = workspace.path().join("eager-sidecar-started");
    let extensions = workspace.path().join("extensions");
    write_capturing_eager_extension(&extensions, &eager_sidecar_marker);
    write_config(workspace.path(), body);
    match load(workspace.path()).expect_err("invalid agent-memory configuration must fail") {
        ConfigError::InvalidAgentMemoryConfiguration { field, reason } => {
            assert_eq!(field, expected_field);
            assert_eq!(reason, expected_reason);
        }
        other => panic!("expected InvalidAgentMemoryConfiguration, got {other:?}"),
    }
    assert!(
        !eager_sidecar_marker.exists(),
        "an invalid configuration must be rejected before eager sidecar startup"
    );
}

#[test]
fn agent_memory_config_rejects_unknown_zero_and_inconsistent_bounds() {
    let defaults = tempdir().expect("create defaults workspace");
    let config = load(defaults.path()).expect("agent-memory defaults must load");
    let limits = config.agent_memory.limits;
    assert_eq!(
        config.agent_memory.storage.startup_policy,
        AgentMemoryStartupPolicy::Fail
    );
    assert_eq!(limits.max_title_bytes, 1_024);
    assert_eq!(limits.max_body_bytes, 65_536);
    assert_eq!(limits.max_metadata_items, 100);
    assert_eq!(limits.max_metadata_string_bytes, 1_024);
    assert_eq!(limits.max_batch_items, 100);
    assert_eq!(limits.default_results, 20);
    assert_eq!(limits.max_results, 100);
    assert_eq!(limits.default_response_bytes, 32_768);
    assert_eq!(limits.max_response_bytes, 131_072);
    assert_eq!(limits.max_query_bytes, 4_096);

    for (field, assignment, reason) in [
        (
            "agent_memory.limits.max_title_bytes",
            "max_title_bytes=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_title_bytes",
            "max_title_bytes=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_body_bytes",
            "max_body_bytes=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_body_bytes",
            "max_body_bytes=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_metadata_items",
            "max_metadata_items=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_metadata_items",
            "max_metadata_items=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_metadata_string_bytes",
            "max_metadata_string_bytes=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_metadata_string_bytes",
            "max_metadata_string_bytes=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_batch_items",
            "max_batch_items=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_batch_items",
            "max_batch_items=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.default_results",
            "default_results=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.default_results",
            "default_results=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_results",
            "max_results=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_results",
            "max_results=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.default_response_bytes",
            "default_response_bytes=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.default_response_bytes",
            "default_response_bytes=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_response_bytes",
            "max_response_bytes=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_response_bytes",
            "max_response_bytes=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
        (
            "agent_memory.limits.max_query_bytes",
            "max_query_bytes=0",
            AgentMemoryConfigurationReason::Zero,
        ),
        (
            "agent_memory.limits.max_query_bytes",
            "max_query_bytes=16777217",
            AgentMemoryConfigurationReason::OutOfRange,
        ),
    ] {
        assert_agent_memory_error(
            &format!("[agent_memory.limits]\n{assignment}\n"),
            field,
            reason,
        );
    }
    for (body, field) in [
        (
            "[agent_memory.limits]\ndefault_results=21\nmax_results=20\n",
            "agent_memory.limits.default_results",
        ),
        (
            "[agent_memory.limits]\nmax_results=101\nmax_batch_items=100\n",
            "agent_memory.limits.max_results",
        ),
        (
            "[agent_memory.limits]\ndefault_response_bytes=9\nmax_response_bytes=8\n",
            "agent_memory.limits.default_response_bytes",
        ),
    ] {
        assert_agent_memory_error(
            body,
            field,
            AgentMemoryConfigurationReason::InconsistentBounds,
        );
    }

    for body in [
        "[agent_memory]\nunknown=true\n",
        "[agent_memory.storage]\nunknown=true\n",
        "[agent_memory.limits]\nunknown=1\n",
        "[agent_memory.privacy]\nunknown=true\n",
        "[[agent_memory.privacy.rules]]\nid=\"rule\"\npattern=\"secret\"\naction=\"reject\"\nunknown=true\n",
        "[agent_memory.provider]\nname=\"local\"\nunknown=true\n",
    ] {
        let workspace = tempdir().expect("create unknown-field workspace");
        let marker = workspace.path().join("eager-sidecar-started");
        write_capturing_eager_extension(&workspace.path().join("extensions"), &marker);
        write_config(workspace.path(), body);
        assert!(
            matches!(load(workspace.path()), Err(ConfigError::Parse { .. })),
            "unknown fields must use the strict parse error: {body}"
        );
        assert!(
            !marker.exists(),
            "strict parsing must precede eager sidecar startup"
        );
    }
}

#[derive(Default)]
struct FailingRuntimeStorage;

impl AgentMemoryStoragePort for FailingRuntimeStorage {
    fn get(
        &self,
        _namespace: &AgentMemoryNamespace,
        _request: AgentMemoryGetRequest,
    ) -> Result<AgentMemoryGetResult, AgentMemoryStorageError> {
        Err(AgentMemoryStorageError::Unavailable)
    }

    fn scan(
        &self,
        _namespace: &AgentMemoryNamespace,
        _request: AgentMemoryScanRequest,
    ) -> Result<AgentMemoryScanResult, AgentMemoryStorageError> {
        Err(AgentMemoryStorageError::Unavailable)
    }

    fn transact(
        &self,
        _namespace: &AgentMemoryNamespace,
        _request: AgentMemoryTransactionRequest,
    ) -> Result<AgentMemoryTransactionOutcome, AgentMemoryStorageError> {
        Err(AgentMemoryStorageError::Unavailable)
    }
}

#[test]
fn agent_memory_config_rejects_invalid_privacy_rules() {
    let cases = [
        (
            "id=\"\"\npattern=\"secret\"\naction=\"reject\"",
            "agent_memory.privacy.rules[0].id",
        ),
        (
            "id=\"rule\"\npattern=\"(\"\naction=\"reject\"",
            "agent_memory.privacy.rules[0].pattern",
        ),
        (
            "id=\"rule\"\npattern=\"secret\"\naction=\"redact\"",
            "agent_memory.privacy.rules[0].replacement",
        ),
        (
            "id=\"rule\"\npattern=\"secret\"\naction=\"reject\"\nreplacement=\"[x]\"",
            "agent_memory.privacy.rules[0].replacement",
        ),
    ];
    for (rule, field) in cases {
        assert_agent_memory_error(
            &format!("[[agent_memory.privacy.rules]]\n{rule}\n"),
            field,
            AgentMemoryConfigurationReason::InvalidPrivacyRule,
        );
    }
    assert_agent_memory_error(
        "[[agent_memory.privacy.rules]]\nid=\"same\"\npattern=\"a\"\naction=\"reject\"\n[[agent_memory.privacy.rules]]\nid=\"same\"\npattern=\"b\"\naction=\"reject\"\n",
        "agent_memory.privacy.rules[1].id",
        AgentMemoryConfigurationReason::InvalidPrivacyRule,
    );
}

#[test]
fn agent_memory_provider_timeout_is_optional_and_finite_when_set() {
    let absent = tempdir().expect("create provider-free workspace");
    let absent_config = load(absent.path())
        .expect("provider may be absent")
        .agent_memory;
    assert!(absent_config.provider.is_none());
    let (storage, init) = host_memory_configuration(absent.path(), &absent_config)
        .expect("provider-free baseline storage starts");
    let runtime = AgentMemoryRuntime::new(storage, init);
    assert_eq!(
        runtime.run_provider_operation::<(), ()>(|_| panic!("absent provider must not be called")),
        AgentMemoryProviderOutcome::NotConfigured
    );

    let defaulted = tempdir().expect("create defaulted-provider workspace");
    write_config(
        defaulted.path(),
        "[agent_memory.provider]\nname=\"local\"\n",
    );
    assert_eq!(
        load(defaulted.path())
            .expect("provider timeout defaults")
            .agent_memory
            .provider
            .expect("provider")
            .timeout_ms,
        5_000
    );

    for timeout_ms in [1_u64, 86_400_000] {
        let workspace = tempdir().expect("create bounded-provider workspace");
        write_config(
            workspace.path(),
            &format!("[agent_memory.provider]\nname=\"local\"\ntimeout_ms={timeout_ms}\n"),
        );
        assert_eq!(
            load(workspace.path())
                .expect("valid timeout bound")
                .agent_memory
                .provider
                .expect("provider")
                .timeout_ms,
            timeout_ms
        );
    }

    for value in ["null", "0", "86400001"] {
        assert_agent_memory_error(
            &format!("[agent_memory.provider]\nname=\"local\"\ntimeout_ms={value}\n"),
            "agent_memory.provider.timeout_ms",
            AgentMemoryConfigurationReason::InvalidProviderTimeout,
        );
    }
    for assignment in ["\"timeout_ms\" = null", "timeout_ms = null # explicit null"] {
        assert_agent_memory_error(
            &format!("[agent_memory.provider]\nname=\"local\"\n{assignment}\n"),
            "agent_memory.provider.timeout_ms",
            AgentMemoryConfigurationReason::InvalidProviderTimeout,
        );
    }
}

#[test]
fn agent_memory_provider_retries_share_one_deadline_and_leave_baseline_available() {
    let workspace = tempdir().expect("create provider workspace");
    write_config(
        workspace.path(),
        "[agent_memory.provider]\nname=\"local\"\ntimeout_ms=5\n",
    );
    let config = load(workspace.path())
        .expect("provider configuration")
        .agent_memory;
    let (storage, init) =
        host_memory_configuration(workspace.path(), &config).expect("start durable baseline");
    let runtime = AgentMemoryRuntime::new(storage, init);
    let started = Instant::now();
    let ticks = [
        started,
        started,
        started + Duration::from_millis(2),
        started + Duration::from_millis(5),
    ];
    let mut tick = 0;
    let mut deadlines = Vec::new();
    let outcome = runtime.run_provider_operation_with_clock(
        || {
            let now = ticks[tick];
            tick += 1;
            now
        },
        &mut |deadline| {
            deadlines.push(deadline);
            AgentMemoryProviderStep::<(), ()>::Retry
        },
    );
    assert_eq!(outcome, AgentMemoryProviderOutcome::TimedOut);
    assert_eq!(deadlines, vec![started + Duration::from_millis(5); 2]);

    let namespace = AgentMemoryNamespace::from_trusted_identity(b"project", b"agent_memory")
        .expect("trusted namespace");
    assert_eq!(
        runtime
            .get(
                &namespace,
                AgentMemoryGetRequest {
                    key: b"baseline".to_vec()
                }
            )
            .expect("provider expiry must not block baseline storage"),
        AgentMemoryGetResult {
            value: None,
            generation: 0,
        }
    );
    assert_eq!(
        runtime.initialization().persistence_mode,
        AgentMemoryPersistenceMode::Durable
    );
}

#[test]
fn agent_memory_runtime_storage_failure_preserves_selected_mode_and_store() {
    let workspace = tempdir().expect("create runtime-failure workspace");
    let config = load(workspace.path())
        .expect("default configuration")
        .agent_memory;
    let (_, init) =
        host_memory_configuration(workspace.path(), &config).expect("select durable mode");
    let schema = workspace.path().join(".tower/agent_memory/schema");
    let before = fs::read(&schema).expect("read compatible schema marker");
    let runtime = AgentMemoryRuntime::new(Arc::new(FailingRuntimeStorage), init);
    let namespace = AgentMemoryNamespace::from_trusted_identity(b"project", b"agent_memory")
        .expect("trusted namespace");

    assert_eq!(
        runtime.get(&namespace, AgentMemoryGetRequest { key: vec![1] }),
        Err(AgentMemoryStorageError::Unavailable)
    );
    assert_eq!(
        runtime.initialization().persistence_mode,
        AgentMemoryPersistenceMode::Durable,
        "runtime failure must not switch to volatile storage"
    );
    assert!(!runtime.initialization().durable_data_unavailable);
    assert_eq!(
        fs::read(schema).expect("runtime failure leaves durable store intact"),
        before
    );
}

/// The staging contract a new durable store is built under: a directory
/// named `agent_memory.staging-<unique>` beside the store root, holding the
/// ownership marker and the schema marker until it is renamed into place.
const STAGING_OWNERSHIP_MARKER: &str = ".tower-agent-memory-staging";
const STAGING_OWNERSHIP_CONTENTS: &[u8] = b"tower agent-memory staging v1\n";

fn assert_durable_store_started(workspace: &Path) {
    let config = load(workspace)
        .expect("default memory configuration")
        .agent_memory;
    let (_, initialized) =
        host_memory_configuration(workspace, &config).expect("the durable store starts");
    assert_eq!(
        initialized.persistence_mode,
        AgentMemoryPersistenceMode::Durable
    );
    assert!(!initialized.durable_data_unavailable);
    assert_eq!(
        fs::read(workspace.join(".tower/agent_memory/schema")).expect("read schema marker"),
        b"1"
    );
}

fn staging_entries(workspace: &Path) -> Vec<String> {
    let mut entries: Vec<String> = fs::read_dir(workspace.join(".tower"))
        .expect("list tower directory")
        .map(|entry| {
            entry
                .expect("tower entry")
                .file_name()
                .into_string()
                .unwrap()
        })
        .filter(|name| name.starts_with("agent_memory."))
        .collect();
    entries.sort();
    entries
}

#[test]
fn agent_memory_store_interrupted_after_its_schema_marker_starts_durable() {
    // A daemon killed after the marked root was renamed into place, but
    // before Sled created the store, leaves a marked root without data.
    let workspace = tempdir().expect("create interrupted-store workspace");
    let root = workspace.path().join(".tower/agent_memory");
    fs::create_dir_all(&root).expect("create interrupted store root");
    fs::write(root.join("schema"), b"1").expect("write schema marker");

    assert_durable_store_started(workspace.path());
    assert!(staging_entries(workspace.path()).is_empty());
}

#[test]
fn agent_memory_store_interrupted_while_staging_starts_durable_and_clears_its_staging() {
    // A daemon killed before the rename leaves no store root, only staging
    // directories that Tower created and marked as its own.
    let workspace = tempdir().expect("create interrupted-staging workspace");
    let tower = workspace.path().join(".tower");
    for (name, with_schema) in [
        ("agent_memory.staging-4242-1", true),
        ("agent_memory.staging-4242-2", false),
    ] {
        let staged = tower.join(name);
        fs::create_dir_all(&staged).expect("create interrupted staging directory");
        fs::write(
            staged.join(STAGING_OWNERSHIP_MARKER),
            STAGING_OWNERSHIP_CONTENTS,
        )
        .expect("write staging ownership marker");
        if with_schema {
            fs::write(staged.join("schema"), b"1").expect("write staged schema marker");
        }
    }

    // A kill between creating the directory and writing its marker leaves
    // an empty directory with no proof of ownership. It is harmless and kept.
    fs::create_dir_all(tower.join("agent_memory.staging-4242-3"))
        .expect("create unmarked staging directory");

    assert_durable_store_started(workspace.path());
    assert_eq!(
        staging_entries(workspace.path()),
        ["agent_memory.staging-4242-3"],
        "only Tower's marked interrupted staging must be cleared"
    );
}

/// A directory at a staging-like path: its name, the ownership marker it
/// holds (if any), and one other file it holds (if any).
type ForeignStaging = (
    &'static str,
    Option<&'static [u8]>,
    Option<(&'static str, &'static [u8])>,
);

#[test]
fn agent_memory_store_creation_never_touches_directories_it_did_not_stage() {
    // Anything at a staging-like path that Tower cannot prove it created,
    // such as a backup or a manual migration, must survive startup intact.
    let workspace = tempdir().expect("create foreign-directory workspace");
    let tower = workspace.path().join(".tower");
    let data: Option<(&str, &[u8])> = Some(("db", b"precious user data"));
    let foreign: [ForeignStaging; 6] = [
        // A manual backup at the name an earlier fix used for staging.
        ("agent_memory.new", None, data),
        // The staging name pattern without Tower's ownership marker.
        ("agent_memory.staging-1-1", None, data),
        // Tower's marker beside content Tower never stages.
        (
            "agent_memory.staging-1-2",
            Some(STAGING_OWNERSHIP_CONTENTS),
            data,
        ),
        // A marker whose contents Tower did not write.
        ("agent_memory.staging-1-3", Some(b"someone else\n"), data),
        // An empty directory that only shares the staging name prefix.
        ("agent_memory.staging-backup", None, None),
        // Tower's marker beside a schema marker Tower never writes.
        (
            "agent_memory.staging-1-4",
            Some(STAGING_OWNERSHIP_CONTENTS),
            Some(("schema", b"2")),
        ),
    ];
    for (name, marker, file) in foreign {
        let directory = tower.join(name);
        fs::create_dir_all(&directory).expect("create foreign directory");
        if let Some((file_name, contents)) = file {
            fs::write(directory.join(file_name), contents).expect("write foreign data");
        }
        if let Some(contents) = marker {
            fs::write(directory.join(STAGING_OWNERSHIP_MARKER), contents)
                .expect("write foreign marker");
        }
    }

    assert_durable_store_started(workspace.path());
    for (name, marker, file) in foreign {
        let directory = tower.join(name);
        assert!(directory.is_dir(), "{name} must be left in place");
        if let Some((file_name, contents)) = file {
            assert_eq!(
                fs::read(directory.join(file_name)).unwrap_or_default(),
                contents,
                "{name}/{file_name} must be left untouched"
            );
        }
        if let Some(contents) = marker {
            assert_eq!(
                fs::read(directory.join(STAGING_OWNERSHIP_MARKER)).unwrap_or_default(),
                contents,
                "{name} marker must be left untouched"
            );
        }
    }
}

/// Peak resident memory of this process, in KiB.
#[cfg(target_os = "linux")]
fn peak_resident_kib() -> u64 {
    fs::read_to_string("/proc/self/status")
        .expect("read process status")
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
        .expect("process status reports peak resident memory")
}

#[cfg(target_os = "linux")]
#[test]
fn agent_memory_staging_check_never_reads_oversized_files() {
    // Ownership is not established yet when a staging-like directory is
    // inspected, so a huge or sparse file under the marker or schema name must
    // be rejected without being read. The startup runs in a child process so
    // its peak memory is not shared with other tests.
    const OVERSIZED: u64 = 1 << 30;
    const CHILD_WORKSPACE: &str = "TOWER_TEST_OVERSIZED_STAGING_WORKSPACE";
    if let Some(workspace) = std::env::var_os(CHILD_WORKSPACE) {
        let before = peak_resident_kib();
        assert_durable_store_started(Path::new(&workspace));
        println!("PEAK_GROWTH_KIB={}", peak_resident_kib() - before);
        return;
    }

    let workspace = tempdir().expect("create oversized-staging workspace");
    let tower = workspace.path().join(".tower");
    let oversized_marker = tower.join("agent_memory.staging-9-1");
    let oversized_schema = tower.join("agent_memory.staging-9-2");
    for directory in [&oversized_marker, &oversized_schema] {
        fs::create_dir_all(directory).expect("create oversized staging directory");
    }
    fs::File::create(oversized_marker.join(STAGING_OWNERSHIP_MARKER))
        .and_then(|file| file.set_len(OVERSIZED))
        .expect("create sparse oversized marker");
    fs::write(
        oversized_schema.join(STAGING_OWNERSHIP_MARKER),
        STAGING_OWNERSHIP_CONTENTS,
    )
    .expect("write ownership marker");
    fs::File::create(oversized_schema.join("schema"))
        .and_then(|file| file.set_len(OVERSIZED))
        .expect("create sparse oversized schema");

    let test_name = format!(
        "{}::agent_memory_staging_check_never_reads_oversized_files",
        module_path!().split_once("::").expect("test module path").1
    );
    let child = std::process::Command::new(std::env::current_exe().expect("test executable"))
        .args([
            test_name.as_str(),
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_WORKSPACE, workspace.path())
        .output()
        .expect("run startup in a child process");
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success(),
        "child startup failed: {stdout}{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let growth_kib: u64 = stdout
        .lines()
        // libtest prints the test name on the same line.
        .find_map(|line| line.split_once("PEAK_GROWTH_KIB=").map(|(_, value)| value))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or_else(|| panic!("child reported no memory growth: {stdout}"));
    assert!(
        growth_kib < 64 * 1024,
        "startup read oversized staging files: peak memory grew by {growth_kib} KiB"
    );

    for (directory, name) in [
        (&oversized_marker, STAGING_OWNERSHIP_MARKER),
        (&oversized_schema, "schema"),
    ] {
        assert_eq!(
            fs::metadata(directory.join(name))
                .expect("oversized file is left in place")
                .len(),
            OVERSIZED
        );
    }
    assert_eq!(
        fs::read(oversized_schema.join(STAGING_OWNERSHIP_MARKER)).expect("marker is kept"),
        STAGING_OWNERSHIP_CONTENTS
    );
}

#[test]
fn agent_memory_startup_policy_preserves_unavailable_corrupt_and_future_stores() {
    let workspace = tempdir().expect("create durable workspace");
    let config = load(workspace.path())
        .expect("default memory configuration")
        .agent_memory;
    let (_, initialized) = host_memory_configuration(workspace.path(), &config)
        .expect("an empty durable store initializes");
    assert_eq!(
        initialized.persistence_mode,
        AgentMemoryPersistenceMode::Durable
    );
    assert!(!initialized.durable_data_unavailable);

    let unavailable = tempdir().expect("create unavailable-store workspace");
    fs::create_dir_all(unavailable.path().join(".tower")).expect("create tower directory");
    fs::write(
        unavailable.path().join(".tower/agent_memory"),
        b"not a directory",
    )
    .expect("block the durable store root");

    let fail = load(unavailable.path())
        .expect("default policy parses")
        .agent_memory;
    assert!(matches!(
        host_memory_configuration(unavailable.path(), &fail),
        Err(ConfigError::InvalidAgentMemoryConfiguration {
            field: "agent_memory.storage.startup_policy",
            reason: AgentMemoryConfigurationReason::IncompatibleStartupPolicy,
        })
    ));

    for (policy, expected_mode) in [
        (AgentMemoryStartupPolicy::ReadOnly, None),
        (
            AgentMemoryStartupPolicy::InMemory,
            Some(AgentMemoryPersistenceMode::InMemory),
        ),
    ] {
        let mut configured = fail.clone();
        configured.storage.startup_policy = policy;
        match expected_mode {
            None => assert!(matches!(
                host_memory_configuration(unavailable.path(), &configured),
                Err(ConfigError::InvalidAgentMemoryConfiguration {
                    field: "agent_memory.storage.startup_policy",
                    reason: AgentMemoryConfigurationReason::IncompatibleStartupPolicy,
                })
            )),
            Some(mode) => {
                let (_, initialized) = host_memory_configuration(unavailable.path(), &configured)
                    .expect("explicit volatile fallback is allowed");
                assert_eq!(initialized.persistence_mode, mode);
                assert!(initialized.durable_data_unavailable);
            }
        }
        assert_eq!(
            fs::read(unavailable.path().join(".tower/agent_memory")).unwrap(),
            b"not a directory"
        );
    }

    for (name, contents) in [
        ("corrupt", b"not a sled database".as_slice()),
        ("future", b"{\"version\":2}".as_slice()),
    ] {
        let fixture = tempdir().expect("create incompatible-store workspace");
        let root = fixture.path().join(".tower/agent_memory");
        fs::create_dir_all(&root).expect("create durable store fixture root");
        let state = root.join("schema");
        fs::write(&state, contents).expect("write incompatible durable store fixture");

        let config = load(fixture.path())
            .expect("default policy parses")
            .agent_memory;
        assert!(
            matches!(
                host_memory_configuration(fixture.path(), &config),
                Err(ConfigError::InvalidAgentMemoryConfiguration {
                    field: "agent_memory.storage.startup_policy",
                    reason: AgentMemoryConfigurationReason::IncompatibleStartupPolicy,
                })
            ),
            "{name} durable fixture must be rejected under fail policy"
        );

        let mut read_only = config.clone();
        read_only.storage.startup_policy = AgentMemoryStartupPolicy::ReadOnly;
        assert!(
            matches!(
                host_memory_configuration(fixture.path(), &read_only),
                Err(ConfigError::InvalidAgentMemoryConfiguration {
                    field: "agent_memory.storage.startup_policy",
                    reason: AgentMemoryConfigurationReason::IncompatibleStartupPolicy,
                })
            ),
            "{name} durable fixture must be rejected under read-only policy"
        );

        let mut in_memory = config;
        in_memory.storage.startup_policy = AgentMemoryStartupPolicy::InMemory;
        let (_, initialized) = host_memory_configuration(fixture.path(), &in_memory)
            .expect("explicit volatile fallback is allowed");
        assert_eq!(
            initialized.persistence_mode,
            AgentMemoryPersistenceMode::InMemory
        );
        assert!(initialized.durable_data_unavailable);
        assert_eq!(
            fs::read(&state).expect("incompatible fixture remains present"),
            contents,
            "{name} durable fixture must not be overwritten or treated as empty"
        );
    }

    let compatible = tempdir().expect("create compatible-store workspace");
    let config = load(compatible.path())
        .expect("default memory configuration")
        .agent_memory;
    let (_, durable) = host_memory_configuration(compatible.path(), &config)
        .expect("empty durable store initializes consistently");
    assert_eq!(
        durable.persistence_mode,
        AgentMemoryPersistenceMode::Durable
    );
    let mut read_only = config;
    read_only.storage.startup_policy = AgentMemoryStartupPolicy::ReadOnly;
    let (_, initialized) = host_memory_configuration(compatible.path(), &read_only)
        .expect("a compatible consistent store supports read-only startup");
    assert_eq!(
        initialized.persistence_mode,
        AgentMemoryPersistenceMode::ReadOnly
    );
    assert!(!initialized.durable_data_unavailable);
}

#[test]
fn agent_memory_initialize_payload_contains_only_validated_values() {
    let workspace = tempdir().expect("create initialized workspace");
    write_config(
        workspace.path(),
        "[agent_memory.limits]\nmax_title_bytes=64\ndefault_results=2\nmax_results=3\nmax_batch_items=4\ndefault_response_bytes=1024\nmax_response_bytes=2048\n\n[[agent_memory.privacy.rules]]\nid=\"token\"\npattern=\"token-[0-9]+\"\naction=\"redact\"\nreplacement=\"[token]\"\n\n[agent_memory.provider]\nname=\"local\"\n",
    );
    let extensions = workspace.path().join("extensions");
    let marker = workspace.path().join("agent-memory-init.json");
    write_capturing_eager_extension(&extensions, &marker);
    let engine = build_engine(
        &GlobalOpts {
            workspace_dir: Some(workspace.path().to_path_buf()),
            extensions_dir: Some(extensions),
        },
        load(workspace.path()).expect("validated configuration reaches public assembly"),
    )
    .expect("public assembly initializes the eager sidecar");
    drop(engine);

    let initialize = fs::read_to_string(&marker).expect("capturing sidecar received initialize");
    let initialize: serde_json::Value =
        serde_json::from_str(&initialize).expect("captured initialize is JSON-RPC");
    let payload = initialize["params"]["extension_config"].clone();
    let object = payload.as_object().expect("payload object");
    assert_eq!(
        object
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        [
            "durable_data_unavailable",
            "limits",
            "persistence_mode",
            "privacy",
            "project_key",
            "provider",
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(payload["limits"]["max_title_bytes"], 64);
    assert_eq!(payload["limits"]["default_results"], 2);
    assert_eq!(payload["limits"]["max_results"], 3);
    assert_eq!(payload["provider"]["timeout_ms"], 5_000);
    assert_eq!(payload["privacy"]["rules"][0]["replacement"], "[token]");
    assert!(
        payload["project_key"]
            .as_str()
            .is_some_and(|key| !key.is_empty())
    );
    assert!(!payload.to_string().contains("config.toml"));
    assert!(!payload.to_string().contains("agent_memory"));
}

#[test]
fn agent_memory_daemon_payload_overrides_untrusted_extension_initialization() {
    let workspace = tempdir().expect("create daemon configuration workspace");
    write_config(
        workspace.path(),
        "[extensions.initialize.agent_memory]\nproject_key=\"untrusted\"\n\n[agent_memory.provider]\nname=\"local\"\n",
    );
    let mut config = load(workspace.path()).expect("load validated daemon configuration");
    let (_, init) = host_memory_configuration(workspace.path(), &config.agent_memory)
        .expect("prepare host-owned memory configuration");

    super::super::daemon::engine::install_agent_memory_init(&mut config, &init)
        .expect("compose daemon extension initialization");

    let payload = config
        .extensions
        .initialize
        .get("agent_memory")
        .expect("daemon configuration contains agent-memory initialization");
    assert_ne!(
        payload
            .get("project_key")
            .and_then(serde_json::Value::as_str),
        Some("untrusted")
    );
    assert_eq!(
        payload
            .get("provider")
            .and_then(|provider| provider.get("timeout_ms"))
            .and_then(serde_json::Value::as_u64),
        Some(5_000)
    );
}

#[cfg(unix)]
fn write_capturing_eager_extension(extensions: &Path, marker: &Path) {
    let extension = extensions.join("agent_memory");
    fs::create_dir_all(&extension).expect("create capturing extension directory");
    let script = extension.join("capture-init.sh");
    fs::write(
        &script,
        format!(
            "#!/bin/sh\nIFS= read -r initialize\nprintf '%s' \"$initialize\" > '{}'\nprintf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":0,\"result\":{{\"type\":\"Initialized\",\"data\":{{\"tools\":[],\"events\":[],\"capabilities\":[]}}}}}}'\nIFS= read -r _shutdown\nprintf '%s\\n' '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"type\":\"Ack\"}}}}'\n",
            marker.display()
        ),
    )
    .expect("write capturing extension script");
    fs::write(
        extension.join("extension.toml"),
        format!(
            "name = \"agent_memory\"\nversion = \"0.1.0\"\ncommand = [\"/bin/sh\", \"{}\"]\nactivation = \"eager\"\n\n[capabilities]\nrequired = [\"agent_memory_storage\"]\n",
            script.display()
        ),
    )
    .expect("write capturing extension manifest");
}
