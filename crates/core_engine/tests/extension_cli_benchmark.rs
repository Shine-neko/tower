#![cfg(unix)]
#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

use extension_protocol::ExtensionManifest;
use tempfile::TempDir;

const TOOL_COUNT: usize = 100;
const WARMUP_COUNT: usize = 3;
const SAMPLE_COUNT: usize = 20;
const P95_INDEX: usize = 18;
const LATENCY_LIMIT: Duration = Duration::from_secs(2);

struct PackageCheckBenchmarkFixture {
    _temp: TempDir,
    package_root: PathBuf,
}

impl PackageCheckBenchmarkFixture {
    fn with_tool_count(tool_count: usize) -> Self {
        let temp = tempfile::tempdir().expect("create package-check benchmark fixture");
        let package_root = temp.path().join("package");
        fs::create_dir(&package_root).expect("create package root");

        let executable = package_root.join("sidecar");
        fs::write(&executable, "#!/bin/sh\nexit 99\n").expect("write fixture executable");
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755))
            .expect("make fixture executable");

        let mut manifest = String::from(
            "protocol_version = 1\n\
             name = \"benchmark\"\n\
             version = \"1.2.3\"\n\
             command = [\"sidecar\"]\n\
             activation = \"eager\"\n\
             \n\
             [capabilities]\n\
             required = [\"read_file\"]\n",
        );
        for index in 0..tool_count {
            manifest.push_str(&format!(
                "\n[[tools]]\n\
                 name = \"benchmark_tool_{index:03}\"\n\
                 description = \"Benchmark tool {index}\"\n\
                 schema_json = \"{{}}\"\n"
            ));
        }
        fs::write(package_root.join("extension.toml"), manifest).expect("write benchmark manifest");

        Self {
            _temp: temp,
            package_root,
        }
    }

    fn package_root(&self) -> &Path {
        &self.package_root
    }

    fn assert_distinct_tool_count(&self, expected: usize) {
        let source = fs::read_to_string(self.package_root.join("extension.toml"))
            .expect("read benchmark manifest");
        let manifest: ExtensionManifest =
            toml::from_str(&source).expect("parse benchmark manifest");
        manifest.validate().expect("validate benchmark manifest");
        let distinct_names = manifest
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<HashSet<_>>();
        assert_eq!(manifest.tools.len(), expected);
        assert_eq!(distinct_names.len(), expected);
    }
}

fn tower_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tower"));
    command.env_clear();
    command.env("PATH", std::env::var_os("PATH").unwrap_or_default());
    command
}

fn assert_successful_check(output: &Output) {
    assert!(
        output.status.success(),
        "package check failed with {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.stdout, b"tower: extension package is valid\n");
    assert!(output.stderr.is_empty());
}

fn run_public_check(package_root: &Path) -> Duration {
    let mut command = tower_command();
    command.args(["extension", "check"]).arg(package_root);

    let started = Instant::now();
    let output = command.output().expect("run public extension check");
    let elapsed = started.elapsed();

    assert_successful_check(&output);
    elapsed
}

#[test]
#[ignore]
fn package_check_with_one_hundred_tools_meets_local_budget() {
    let fixture = PackageCheckBenchmarkFixture::with_tool_count(TOOL_COUNT);
    fixture.assert_distinct_tool_count(TOOL_COUNT);

    for _ in 0..WARMUP_COUNT {
        run_public_check(fixture.package_root());
    }

    let samples = (0..SAMPLE_COUNT)
        .map(|_| run_public_check(fixture.package_root()))
        .collect::<Vec<_>>();
    let mut sorted = samples.clone();
    sorted.sort_unstable();
    let p95 = sorted[P95_INDEX];

    let sample_ms = samples
        .iter()
        .map(|sample| sample.as_millis().to_string())
        .collect::<Vec<_>>()
        .join(",");
    println!(
        "tools={TOOL_COUNT} samples={SAMPLE_COUNT} warmups={WARMUP_COUNT} \
         percentile=nearest-rank rank=19 p95_ms={} limit_ms=2000 sample_ms=[{sample_ms}]",
        p95.as_millis()
    );

    assert!(
        p95 < LATENCY_LIMIT,
        "package-check p95 {:?} must be below {:?}",
        p95,
        LATENCY_LIMIT
    );
}
