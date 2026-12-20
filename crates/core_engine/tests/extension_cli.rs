#![cfg(unix)]
#![forbid(unsafe_code)]

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use core_engine::adapters::daemon::socket::socket_path;
use core_engine::adapters::daemon::wire::{ClientRole, Handshake};
use serde_json::{Value, json};
use tempfile::TempDir;

const ENV_SENTINEL: &str = "PRIVATE_EXTENSION_ENV_7A2C";
const RELEASE_REVISION: &str = "987e24f24bd0d238a97acfbfc90f8a08c9133579";
const RELEASE_SOURCE: &str = "git+https://github.com/awf-project/tower.git?rev=987e24f24bd0d238a97acfbfc90f8a08c9133579#987e24f24bd0d238a97acfbfc90f8a08c9133579";
const LINK_SUCCESS: &str =
    "tower: extension linked; restart the workspace daemon to apply changes\n";

fn tower_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tower"));
    command.env_clear();
    command.env("PATH", std::env::var_os("PATH").unwrap_or_default());
    command
}

fn cargo_command(root: &Path) -> Command {
    // The generated project is outside the workspace's rust-toolchain.toml scope.
    let mut command = Command::new("rustup");
    command.args(["run", env!("CARGO_PKG_RUST_VERSION"), "cargo"]);
    command.current_dir(root);
    command.env_clear();
    command.env("PATH", std::env::var_os("PATH").unwrap_or_default());
    if let Some(home) = std::env::var_os("HOME") {
        command.env("HOME", home);
    }
    if let Some(cargo_home) = std::env::var_os("CARGO_HOME") {
        command.env("CARGO_HOME", cargo_home);
    }
    if let Some(rustup_home) = std::env::var_os("RUSTUP_HOME") {
        command.env("RUSTUP_HOME", rustup_home);
    }
    command
}

fn assert_success(output: &Output, operation: &str) {
    assert!(
        output.status.success(),
        "{operation} failed with {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn generate_starter(root: &Path, name: &str) -> PathBuf {
    let destination = root.join(name);
    let output = tower_command()
        .arg("extension")
        .arg("new")
        .arg(name)
        .arg(&destination)
        .output()
        .expect("run tower extension new");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stdout, b"tower: extension project created\n\nRun these commands in the new project directory:\n  cargo build\n  tower extension check .\n");
    assert!(output.stderr.is_empty());
    destination
}

fn generated_files(root: &Path) -> Vec<String> {
    fn visit(root: &Path, directory: &Path, files: &mut Vec<String>) {
        for entry in fs::read_dir(directory).expect("read generated directory") {
            let entry = entry.expect("read generated entry");
            let path = entry.path();
            if path.is_dir() {
                visit(root, &path, files);
            } else {
                files.push(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_str()
                        .expect("generated path is UTF-8")
                        .to_owned(),
                );
            }
        }
    }

    let mut files = Vec::new();
    visit(root, root, &mut files);
    files.sort();
    files
}

fn spawn_barriered_public_check(package: &Path, ready: &Path) -> Child {
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg("printf ready > \"$1\"\nIFS= read -r _\nexec \"$2\" extension check \"$3\"")
        .arg("tower-extension-check-barrier")
        .arg(ready)
        .arg(env!("CARGO_BIN_EXE_tower"))
        .arg(package)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("TOWER_EXTENSIONS_DIR", ENV_SENTINEL)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
        .spawn()
        .expect("spawn barriered tower extension check")
}

fn wait_for_check_barrier(child: &mut Child, ready: &Path) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if ready.exists() {
            return;
        }
        if let Some(status) = child
            .try_wait()
            .expect("poll tower extension check barrier")
        {
            panic!("tower extension check exited before its barrier: {status}");
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for tower extension check barrier"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn extension_new_generates_an_independently_buildable_project_with_a_working_tool() {
    let external = tempfile::tempdir().expect("create external generation root");
    assert!(!external.path().starts_with(workspace_root()));
    let started = Instant::now();
    let project = generate_starter(external.path(), "Tower-Starter");

    assert_eq!(
        generated_files(&project),
        [
            "Cargo.toml",
            "extension.toml",
            "src/lib.rs",
            "src/main.rs",
            "tests/starter_tool.rs",
        ]
    );
    let cargo_toml = fs::read_to_string(project.join("Cargo.toml")).unwrap();
    assert_eq!(
        cargo_toml,
        format!(
            "[package]\nname = \"tower_starter\"\nversion = \"0.1.0\"\nedition = \"2024\"\nrust-version = \"{rust_version}\"\npublish = false\n\n[[bin]]\nname = \"tower_starter\"\npath = \"src/main.rs\"\n\n[dependencies]\nextension_sdk = {{ git = \"https://github.com/awf-project/tower.git\", rev = \"{RELEASE_REVISION}\", version = \"=0.1.0\" }}\nserde_json = \"1\"\n\n[workspace]\n",
            rust_version = env!("CARGO_PKG_RUST_VERSION"),
        )
    );
    let parsed_manifest: toml::Value =
        toml::from_str(&cargo_toml).expect("generated Cargo.toml is TOML");
    assert!(
        parsed_manifest["dependencies"]["extension_sdk"]
            .get("path")
            .is_none()
    );
    assert_eq!(
        fs::read_to_string(project.join("extension.toml")).unwrap(),
        "protocol_version = 1\nname = \"tower_starter\"\nversion = \"0.1.0\"\ncommand = [\"target/debug/tower_starter\"]\nactivation = \"eager\"\n\n[[tools]]\nname = \"hello\"\ndescription = \"Return a greeting from the starter extension.\"\nschema_json = '{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"string\"}},\"required\":[\"name\"],\"additionalProperties\":false}'\n"
    );
    let library = fs::read_to_string(project.join("src/lib.rs")).unwrap();
    assert_eq!(
        library,
        r#"use extension_sdk::{HostContext, Plugin, PluginError, ProtocolError, Value};
use serde_json::json;

#[derive(Default)]
pub struct StarterPlugin;

impl Plugin for StarterPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &["hello"]
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        _host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if name != "hello" || params.get("name").and_then(Value::as_str) != Some("Tower") {
            return Err(PluginError::Protocol {
                error: ProtocolError {
                    code: -32_602,
                    message: "Invalid params".to_owned(),
                    data: None,
                },
            });
        }

        Ok(json!({"message":"Hello, Tower!"}))
    }
}
"#
    );
    assert_eq!(
        fs::read_to_string(project.join("src/main.rs")).unwrap(),
        "use tower_starter::StarterPlugin;\n\nfn main() {\n    if extension_sdk::run(StarterPlugin::default()).is_err() {\n        eprintln!(\"extension failed\");\n        std::process::exit(1);\n    }\n}\n"
    );
    let starter_test = fs::read_to_string(project.join("tests/starter_tool.rs")).unwrap();
    assert_eq!(
        starter_test,
        r#"use extension_sdk::InMemoryTestHost;
use tower_starter::StarterPlugin;
use serde_json::json;

#[test]
fn hello_returns_the_starter_greeting() {
    let mut host = InMemoryTestHost::new(StarterPlugin::default(), [], [])
        .expect("starter manifest is valid");
    let result = host
        .invoke_tool("hello", json!({"name":"Tower"}))
        .expect("hello tool succeeds");

    assert_eq!(result, json!({"message":"Hello, Tower!"}));
}
"#
    );

    let unbuilt = run_public_check(&project);
    assert_eq!(unbuilt.status.code(), Some(1));
    assert!(unbuilt.stdout.is_empty());
    assert_eq!(
        unbuilt.stderr,
        ErrorCase::ExecutableMetadata.expected_stderr().as_bytes()
    );

    let lock = cargo_command(&project)
        .arg("generate-lockfile")
        .output()
        .expect("generate standalone Cargo.lock");
    assert_success(&lock, "cargo generate-lockfile");
    let lock_source = fs::read_to_string(project.join("Cargo.lock")).unwrap();
    let lock: toml::Value = toml::from_str(&lock_source).expect("Cargo.lock is TOML");
    let packages = lock["package"].as_array().expect("Cargo.lock packages");
    for package_name in [
        "extension_sdk",
        "extension_protocol",
        "extension_sidecar_harness",
    ] {
        let package = packages
            .iter()
            .find(|package| package["name"].as_str() == Some(package_name))
            .unwrap_or_else(|| panic!("Cargo.lock lacks {package_name}"));
        assert_eq!(package["source"].as_str(), Some(RELEASE_SOURCE));
        if package_name == "extension_sdk" {
            assert_eq!(package["version"].as_str(), Some("0.1.0"));
        }
    }

    let build = cargo_command(&project)
        .args(["build", "--locked"])
        .output()
        .expect("build generated project");
    assert_success(&build, "cargo build --locked");
    let built = run_public_check(&project);
    assert_success(&built, "tower extension check after cargo build");
    assert_eq!(built.stdout, b"tower: extension package is valid\n");
    assert!(built.stderr.is_empty());

    let test = cargo_command(&project)
        .args(["test", "--locked", "--", "--nocapture"])
        .output()
        .expect("test generated project");
    assert_success(&test, "cargo test --locked");
    assert!(String::from_utf8_lossy(&test.stdout).contains(&format!(
        "test hello_returns_the_starter_greeting {} ok",
        ".".repeat(3)
    )));

    let elapsed_ms = started.elapsed().as_millis();
    println!("starter_flow_elapsed_ms={elapsed_ms} limit_ms=300000 dependency_prefetch=false");
    assert!(elapsed_ms < 300_000, "starter flow took {elapsed_ms}ms");
}

struct PackageFixture {
    _temp: TempDir,
    package_root: PathBuf,
    executable: PathBuf,
    launched: PathBuf,
    initialized: PathBuf,
}

impl PackageFixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("create external package fixture");
        let package_root = temp.path().join("PRIVATE_PACKAGE_PATH_4D91");
        let executable = package_root.join("sidecar");
        let launched = temp.path().join("launched");
        let initialized = temp.path().join("initialized");
        fs::create_dir(&package_root).expect("create package root");
        fs::write(
            &executable,
            format!(
                "#!/bin/sh\nprintf launched > '{}'\nprintf initialized > '{}'\n",
                launched.display(),
                initialized.display()
            ),
        )
        .expect("write side-effecting executable");
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755))
            .expect("make fixture executable");
        fs::write(package_root.join("extension.toml"), valid_manifest())
            .expect("write valid manifest");
        Self {
            _temp: temp,
            package_root,
            executable,
            launched,
            initialized,
        }
    }

    fn manifest_path(&self) -> PathBuf {
        self.package_root.join("extension.toml")
    }

    fn replace_manifest(&self, target: &str, replacement: &str) {
        let source = fs::read_to_string(self.manifest_path()).expect("read fixture manifest");
        assert!(
            source.contains(target),
            "fixture target must exist: {target}"
        );
        fs::write(
            self.manifest_path(),
            source.replacen(target, replacement, 1),
        )
        .expect("write mutated fixture manifest");
    }

    fn append_manifest(&self, suffix: &str) {
        let mut source = fs::read_to_string(self.manifest_path()).expect("read fixture manifest");
        source.push_str(suffix);
        fs::write(self.manifest_path(), source).expect("append fixture manifest");
    }

    fn run_check_observing_no_launch(&self, case: &str) -> Output {
        let ready = self._temp.path().join("check-ready");
        let mut child = spawn_barriered_public_check(&self.package_root, &ready);
        wait_for_check_barrier(&mut child, &ready);
        assert!(
            child
                .try_wait()
                .expect("poll barriered tower extension check")
                .is_none(),
            "{case}: tower extension check exited at its no-launch barrier"
        );
        self.assert_not_started(case);
        child
            .stdin
            .take()
            .expect("barriered tower extension check stdin")
            .write_all(b"continue\n")
            .expect("release tower extension check barrier");

        let output = child
            .wait_with_output()
            .expect("collect tower extension check output");
        self.assert_not_started(case);
        output
    }

    fn assert_not_started(&self, case: &str) {
        assert!(!self.launched.exists(), "{case}: executable was launched");
        assert!(
            !self.initialized.exists(),
            "{case}: executable was initialized"
        );
    }
}

fn valid_manifest() -> &'static str {
    r#"protocol_version = 1
name = "starter"
version = "1.2.3"
command = ["sidecar"]
activation = "eager"

[capabilities]
required = ["read_file"]
"#
}

fn assert_process_contract(
    fixture: &PackageFixture,
    case: &str,
    expected_code: i32,
    expected_stdout: &str,
    expected_stderr: &str,
) {
    let output = fixture.run_check_observing_no_launch(case);
    assert_eq!(output.status.code(), Some(expected_code), "{case}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        expected_stdout,
        "{case}"
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert_eq!(stderr, expected_stderr, "{case}");
    assert!(!stderr.contains("PRIVATE_PACKAGE_PATH_4D91"), "{case}");
    assert!(!stderr.contains(ENV_SENTINEL), "{case}");
}

fn linked_warning_lines(stderr: &str) -> Vec<&str> {
    stderr
        .split_inclusive('\n')
        .filter(|line| line.contains("tower: warning — skipping linked extension entry"))
        .collect()
}

#[test]
fn extension_check_validates_a_package_without_launching_its_executable() {
    let fixture = PackageFixture::new();
    assert_process_contract(
        &fixture,
        "valid package",
        0,
        "tower: extension package is valid\n",
        "",
    );
}

#[derive(Clone, Copy, Debug)]
enum ErrorCase {
    PackageRoot,
    ManifestRead,
    ManifestParse,
    ProtocolVersionMissing,
    ProtocolVersionWrongType,
    ProtocolVersionUnsupported,
    Declaration,
    CommandMissing,
    ExecutableAbsolute,
    ExecutableTraversal,
    ExecutableMetadata,
    ExecutableNotFile,
    ExecutableNotExecutable,
    ExecutableEscapesPackage,
}

impl ErrorCase {
    const MANIFEST: [Self; 7] = [
        Self::PackageRoot,
        Self::ManifestRead,
        Self::ManifestParse,
        Self::ProtocolVersionMissing,
        Self::ProtocolVersionWrongType,
        Self::ProtocolVersionUnsupported,
        Self::Declaration,
    ];

    const EXECUTABLE: [Self; 7] = [
        Self::CommandMissing,
        Self::ExecutableAbsolute,
        Self::ExecutableTraversal,
        Self::ExecutableMetadata,
        Self::ExecutableNotFile,
        Self::ExecutableNotExecutable,
        Self::ExecutableEscapesPackage,
    ];

    fn arrange(self, fixture: &PackageFixture) {
        match self {
            Self::PackageRoot => fs::remove_dir_all(&fixture.package_root).unwrap(),
            Self::ManifestRead => fs::remove_file(fixture.manifest_path()).unwrap(),
            Self::ManifestParse => fs::write(
                fixture.manifest_path(),
                "PRIVATE_MANIFEST_BODY_99AF = [",
            )
            .unwrap(),
            Self::ProtocolVersionMissing => {
                fixture.replace_manifest("protocol_version = 1\n", "")
            }
            Self::ProtocolVersionWrongType => fixture
                .replace_manifest("protocol_version = 1", "protocol_version = \"PRIVATE_VERSION\""),
            Self::ProtocolVersionUnsupported => {
                fixture.replace_manifest("protocol_version = 1", "protocol_version = 2")
            }
            Self::Declaration => fixture.append_manifest(
                "\n[[tools]]\nname = \"\"\ndescription = \"PRIVATE_DECLARATION\"\nschema_json = \"{}\"\n",
            ),
            Self::CommandMissing => fixture.replace_manifest("command = [\"sidecar\"]\n", ""),
            Self::ExecutableAbsolute => {
                fixture.replace_manifest("sidecar", "/PRIVATE_ABSOLUTE/sidecar")
            }
            Self::ExecutableTraversal => fixture.replace_manifest("sidecar", "../PRIVATE_TRAVERSAL"),
            Self::ExecutableMetadata => fixture.replace_manifest("sidecar", "PRIVATE_MISSING"),
            Self::ExecutableNotFile => {
                fs::create_dir(fixture.package_root.join("PRIVATE_DIRECTORY")).unwrap();
                fixture.replace_manifest("sidecar", "PRIVATE_DIRECTORY");
            }
            Self::ExecutableNotExecutable => {
                fs::set_permissions(&fixture.executable, fs::Permissions::from_mode(0o644)).unwrap();
            }
            Self::ExecutableEscapesPackage => {
                let external = fixture._temp.path().join("PRIVATE_EXTERNAL_EXECUTABLE");
                fs::write(&external, "external").unwrap();
                symlink(&external, fixture.package_root.join("PRIVATE_ESCAPE")).unwrap();
                fixture.replace_manifest("sidecar", "PRIVATE_ESCAPE");
            }
        }
    }

    fn expected_stderr(self) -> &'static str {
        match self {
            Self::PackageRoot => {
                "tower: extension package failed [E_EXT_PACKAGE_ROOT]: select a readable extension package directory\n"
            }
            Self::ManifestRead => {
                "tower: extension package failed [E_EXT_PACKAGE_MANIFEST_READ]: create a readable extension.toml at the package root\n"
            }
            Self::ManifestParse => {
                "tower: extension package failed [E_EXT_PACKAGE_MANIFEST]: fix extension.toml syntax and required fields\n"
            }
            Self::ProtocolVersionMissing
            | Self::ProtocolVersionWrongType
            | Self::ProtocolVersionUnsupported => {
                "tower: extension package failed [E_EXT_PACKAGE_PROTOCOL]: set integer protocol_version = 1\n"
            }
            Self::Declaration => {
                "tower: extension package failed [E_EXT_PACKAGE_DECLARATION]: fix the invalid extension declaration\n"
            }
            Self::CommandMissing
            | Self::ExecutableAbsolute
            | Self::ExecutableTraversal
            | Self::ExecutableEscapesPackage => {
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE_PATH]: set command[0] to a contained package-relative executable path\n"
            }
            Self::ExecutableMetadata => {
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: cannot access the executable specified by command[0] in extension.toml. For a project created with `tower extension new`, run `cargo build` in the project directory and retry.\n"
            }
            Self::ExecutableNotFile => {
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: command[0] in extension.toml must point to a regular file.\n"
            }
            Self::ExecutableNotExecutable => {
                "tower: extension package failed [E_EXT_PACKAGE_EXECUTABLE]: the file specified by command[0] in extension.toml lacks execute permission.\n"
            }
        }
    }
}

#[test]
fn extension_check_reports_actionable_manifest_errors() {
    for case in ErrorCase::MANIFEST {
        let fixture = PackageFixture::new();
        case.arrange(&fixture);
        assert_process_contract(
            &fixture,
            &format!("{case:?}"),
            1,
            "",
            case.expected_stderr(),
        );
    }
}

#[test]
fn extension_check_reports_an_unavailable_declared_executable() {
    for case in ErrorCase::EXECUTABLE {
        let fixture = PackageFixture::new();
        case.arrange(&fixture);
        assert_process_contract(
            &fixture,
            &format!("{case:?}"),
            1,
            "",
            case.expected_stderr(),
        );
    }
}

const BUNDLED_RELEASE_EXTENSIONS: [&str; 7] = [
    "ast",
    "debug",
    "fmt",
    "lint",
    "lsp",
    "semantic_context",
    "agent_memory",
];

fn makefile_release_extensions() -> Vec<&'static str> {
    let makefile = include_str!("../../../Makefile");
    let selection = makefile
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once("?=")?;
            (name.trim() == "EXTENSIONS").then_some(value.trim())
        })
        .expect("Makefile defines EXTENSIONS");
    selection.split_whitespace().collect()
}

struct StagedReleaseArchive {
    _temp: TempDir,
    root: PathBuf,
    sidecar_launched: PathBuf,
    runtime_dir: PathBuf,
}

impl StagedReleaseArchive {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("create staged release archive");
        let root = temp.path().join("extracted");
        let runtime_dir = temp.path().join("runtime");
        let sidecar_launched = temp.path().join("sidecar-launched");
        fs::create_dir_all(root.join("extensions")).unwrap();
        fs::create_dir(&runtime_dir).unwrap();
        fs::copy(env!("CARGO_BIN_EXE_tower"), root.join("tower")).unwrap();
        fs::set_permissions(root.join("tower"), fs::Permissions::from_mode(0o755)).unwrap();

        let selected = makefile_release_extensions();
        assert_eq!(selected, BUNDLED_RELEASE_EXTENSIONS);
        for name in selected {
            let package = root.join("extensions").join(name);
            fs::create_dir(&package).unwrap();
            fs::copy(
                workspace_root()
                    .join("extensions")
                    .join(name)
                    .join("extension.toml"),
                package.join("extension.toml"),
            )
            .unwrap();
            let executable = package.join(format!("{name}_extension"));
            fs::write(
                &executable,
                format!(
                    "#!/bin/sh\nprintf launched > '{}'\n",
                    sidecar_launched.display()
                ),
            )
            .unwrap();
            fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
        }

        Self {
            _temp: temp,
            root,
            sidecar_launched,
            runtime_dir,
        }
    }

    fn run_verifier(&self) -> Output {
        let mut command = Command::new("/bin/sh");
        command
            .arg(workspace_root().join("scripts/verify_release_extensions.sh"))
            .arg(&self.root)
            .args(makefile_release_extensions())
            .current_dir(&self.root)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", self._temp.path().join("home"))
            .env("XDG_RUNTIME_DIR", &self.runtime_dir);
        command.output().expect("run staged archive verifier")
    }

    fn assert_no_runtime_started(&self, case: &str) {
        thread::sleep(Duration::from_millis(100));
        assert!(
            !self.sidecar_launched.exists(),
            "{case}: a packaged sidecar was launched"
        );
        assert!(
            !self.root.join(".tower/daemon.sock").exists(),
            "{case}: a workspace daemon socket was created"
        );
        assert_eq!(
            fs::read_dir(&self.runtime_dir).unwrap().count(),
            0,
            "{case}: the verifier created daemon runtime state"
        );
    }
}

#[test]
fn complete_bundled_extension_archive_passes_static_validation() {
    let archive = StagedReleaseArchive::new();
    let output = archive.run_verifier();

    assert_success(&output, "complete staged archive verification");
    archive.assert_no_runtime_started("complete staged archive");
}

#[test]
fn missing_expected_extension_package_fails_validation() {
    let archive = StagedReleaseArchive::new();
    fs::remove_dir_all(archive.root.join("extensions/debug")).unwrap();

    let output = archive.run_verifier();

    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        "release extension debug: package directory is missing\n"
    );
    archive.assert_no_runtime_started("missing selected package");
}

fn deterministic_package(root: &Path) -> PathBuf {
    let package = root.join("package");
    fs::create_dir(&package).unwrap();
    fs::write(package.join("extension.toml"), valid_manifest()).unwrap();
    fs::write(package.join("sidecar"), "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(package.join("sidecar"), fs::Permissions::from_mode(0o755)).unwrap();
    package
}

fn process_bytes(output: Output) -> (Option<i32>, Vec<u8>, Vec<u8>) {
    (output.status.code(), output.stdout, output.stderr)
}

#[test]
fn extension_commands_are_deterministic_for_equivalent_inputs() {
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();

    let first_new = process_bytes(
        tower_command()
            .args(["extension", "new", "deterministic"])
            .arg(first.path().join("new-destination"))
            .output()
            .unwrap(),
    );
    let second_new = process_bytes(
        tower_command()
            .args(["extension", "new", "deterministic"])
            .arg(second.path().join("new-destination"))
            .output()
            .unwrap(),
    );
    assert_eq!(first_new, second_new);

    let first_package = deterministic_package(first.path());
    let second_package = deterministic_package(second.path());
    let first_check = process_bytes(
        tower_command()
            .args(["extension", "check"])
            .arg(&first_package)
            .output()
            .unwrap(),
    );
    let second_check = process_bytes(
        tower_command()
            .args(["extension", "check"])
            .arg(&second_package)
            .output()
            .unwrap(),
    );
    assert_eq!(first_check, second_check);

    let first_workspace = first.path().join("workspace");
    let second_workspace = second.path().join("workspace");
    fs::create_dir(&first_workspace).unwrap();
    fs::create_dir(&second_workspace).unwrap();
    let first_link = process_bytes(
        tower_command()
            .arg("--workspace-dir")
            .arg(&first_workspace)
            .args(["extension", "link"])
            .arg(&first_package)
            .env("HOME", first.path().join("home"))
            .env("XDG_CONFIG_HOME", first.path().join("xdg"))
            .output()
            .unwrap(),
    );
    let second_link = process_bytes(
        tower_command()
            .args(["extension", "link"])
            .arg(&second_package)
            .arg("--workspace-dir")
            .arg(&second_workspace)
            .env("HOME", second.path().join("home"))
            .env("XDG_CONFIG_HOME", second.path().join("xdg"))
            .output()
            .unwrap(),
    );
    assert_eq!(first_link, second_link);
}

#[test]
fn extension_command_diagnostics_redact_real_sensitive_inputs() {
    let fixture = PackageFixture::new();
    fs::write(fixture.manifest_path(), "PRIVATE_MANIFEST_BODY_6A20 = [")
        .expect("write malformed manifest");
    let package_output = tower_command()
        .arg("extension")
        .arg("check")
        .arg(&fixture.package_root)
        .env("TOWER_EXTENSIONS_DIR", ENV_SENTINEL)
        .output()
        .expect("run extension command through the public binary");
    assert_eq!(package_output.status.code(), Some(1));
    assert!(package_output.stdout.is_empty());
    let package_stderr = String::from_utf8(package_output.stderr).unwrap();
    assert_eq!(
        package_stderr,
        "tower: extension package failed [E_EXT_PACKAGE_MANIFEST]: fix extension.toml syntax and required fields\n"
    );

    let private = tempfile::tempdir().expect("create private config fixtures");
    let malformed_workspace = private.path().join("PRIVATE_WORKSPACE_PATH_2E84");
    fs::create_dir_all(malformed_workspace.join(".tower")).unwrap();
    fs::write(
        malformed_workspace.join(".tower/config.toml"),
        "PRIVATE_WORKSPACE_CONFIG_BODY_0C11 = [",
    )
    .unwrap();
    let malformed_output = tower_command()
        .arg("--workspace-dir")
        .arg(&malformed_workspace)
        .arg("daemon")
        .env("HOME", private.path().join("home"))
        .env("XDG_CONFIG_HOME", private.path().join("empty-xdg"))
        .env("TOWER_EXTENSIONS_DIR", "/PRIVATE_EXTENSION_ENV_7A2C")
        .output()
        .expect("reject malformed workspace config");
    assert_eq!(malformed_output.status.code(), Some(1));
    assert!(malformed_output.stdout.is_empty());

    let user_workspace = private.path().join("PRIVATE_USER_WORKSPACE_17D0");
    let xdg = private.path().join("PRIVATE_USER_CONFIG_PATH_A831");
    let user_config = xdg.join("tower/config.toml");
    fs::create_dir_all(user_workspace.join(".tower")).unwrap();
    fs::create_dir_all(user_config.parent().unwrap()).unwrap();
    fs::write(
        user_workspace.join(".tower/config.toml"),
        "[extensions]\nlinked = []\n",
    )
    .unwrap();
    fs::write(
        &user_config,
        "# PRIVATE_USER_CONFIG_BODY_8B31\n[extensions]\nlinked = [\"/PRIVATE_USER_LINK_9C42\"]\n",
    )
    .unwrap();
    let user_output = tower_command()
        .arg("--workspace-dir")
        .arg(&user_workspace)
        .arg("daemon")
        .env("HOME", private.path().join("PRIVATE_HOME_1D73"))
        .env("XDG_CONFIG_HOME", &xdg)
        .output()
        .expect("reject user-owned extension links before merge");
    assert_eq!(user_output.status.code(), Some(1));
    assert!(user_output.stdout.is_empty());

    let warning_workspace = private.path().join("PRIVATE_WARNING_WORKSPACE_42EE");
    let missing_link = private.path().join("PRIVATE_LINKED_PACKAGE_PATH_11F4");
    fs::create_dir(&warning_workspace).unwrap();
    write_link_config(&warning_workspace, Some(&missing_link));
    let warning_stderr_path = private.path().join("linked-warning.stderr");
    let mut daemon = spawn_daemon(
        &warning_workspace,
        &private.path().join("warning-home"),
        &warning_stderr_path,
    );
    let _ = listed_tools(&warning_workspace, &mut daemon, &warning_stderr_path);
    let warning_deadline = Instant::now() + Duration::from_secs(10);
    let warning_stderr = loop {
        let captured = fs::read_to_string(&warning_stderr_path).unwrap();
        if captured.contains("tower: warning — skipping linked extension entry") {
            break captured;
        }
        assert!(
            daemon.try_wait().unwrap().is_none(),
            "daemon exited before linked warning: {captured}"
        );
        assert!(
            Instant::now() < warning_deadline,
            "timed out waiting for linked warning: {captured}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    reap(&mut daemon);
    assert_eq!(
        linked_warning_lines(&warning_stderr),
        ["tower: warning — skipping linked extension entry 0 [stale-path]\n"],
        "unexpected linked warnings: {warning_stderr:?}"
    );

    let linked_warnings = linked_warning_lines(&warning_stderr).concat();
    let all_output = [
        package_stderr,
        String::from_utf8(malformed_output.stderr).unwrap(),
        String::from_utf8(user_output.stderr).unwrap(),
        linked_warnings,
    ]
    .join("\n");
    for sentinel in [
        "PRIVATE_PACKAGE_PATH_4D91",
        "PRIVATE_MANIFEST_BODY_6A20",
        "PRIVATE_WORKSPACE_PATH_2E84",
        "PRIVATE_WORKSPACE_CONFIG_BODY_0C11",
        "PRIVATE_USER_WORKSPACE_17D0",
        "PRIVATE_USER_CONFIG_PATH_A831",
        "PRIVATE_USER_CONFIG_BODY_8B31",
        "PRIVATE_USER_LINK_9C42",
        "PRIVATE_HOME_1D73",
        "PRIVATE_WARNING_WORKSPACE_42EE",
        "PRIVATE_LINKED_PACKAGE_PATH_11F4",
        ENV_SENTINEL,
        user_config.to_str().unwrap(),
    ] {
        assert!(
            !all_output.contains(sentinel),
            "command or discovery diagnostic leaked {sentinel}: {all_output}"
        );
    }
    fixture.assert_not_started("malformed package rejection");
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("core_engine belongs to the Tower workspace")
        .to_path_buf()
}

fn write_link_config(workspace: &Path, linked: Option<&Path>) {
    fs::create_dir_all(workspace.join(".tower")).unwrap();
    let linked = linked.map_or_else(
        || "[]".to_owned(),
        |path| format!("[{:?}]", path.to_str().expect("UTF-8 test path")),
    );
    fs::write(
        workspace.join(".tower/config.toml"),
        format!("[daemon]\nidle_timeout_secs = 60\n[extensions]\nlinked = {linked}\n"),
    )
    .unwrap();
}

fn spawn_daemon(workspace: &Path, isolated_home: &Path, stderr_path: &Path) -> Child {
    let stderr = fs::File::create(stderr_path).expect("create daemon stderr capture");
    Command::new(env!("CARGO_BIN_EXE_tower"))
        .arg("--workspace-dir")
        .arg(workspace)
        .arg("daemon")
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", isolated_home)
        .env("XDG_CONFIG_HOME", isolated_home.join("xdg-config"))
        .env("XDG_DATA_HOME", isolated_home.join("xdg-data"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .spawn()
        .expect("start Tower daemon")
}

fn connect_mcp(workspace: &Path, child: &mut Child, stderr_path: &Path) -> UnixStream {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(stream) = UnixStream::connect(socket_path(workspace)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            return stream;
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!(
                "daemon exited before publishing its socket ({status}): {}",
                fs::read_to_string(stderr_path).unwrap_or_default()
            );
        }
        assert!(
            Instant::now() < deadline,
            "daemon socket was not published: {}",
            fs::read_to_string(stderr_path).unwrap_or_default()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn request(reader: &mut BufReader<UnixStream>, stream: &mut UnixStream, frame: Value) -> Value {
    let id = frame["id"].as_u64().unwrap();
    writeln!(stream, "{frame}").unwrap();
    stream.flush().unwrap();
    loop {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).unwrap() > 0, "MCP closed");
        let response: Value = serde_json::from_str(line.trim()).expect("MCP response JSON");
        if response["id"] == id {
            return response;
        }
    }
}

fn listed_tools(workspace: &Path, child: &mut Child, stderr_path: &Path) -> Vec<String> {
    let mut stream = connect_mcp(workspace, child, stderr_path);
    stream
        .write_all(Handshake::new(ClientRole::Mcp).to_line().as_bytes())
        .unwrap();
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let initialized = request(
        &mut reader,
        &mut stream,
        json!({
            "jsonrpc":"2.0", "id":1, "method":"initialize",
            "params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"linked-extension-test","version":"1"}}
        }),
    );
    assert!(initialized["result"].is_object(), "{initialized}");
    writeln!(
        stream,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    let listed = request(
        &mut reader,
        &mut stream,
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
    );
    listed["result"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("tools/list response lacks tools: {listed}"))
        .iter()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect()
}

fn await_listed_tool(
    workspace: &Path,
    child: &mut Child,
    stderr_path: &Path,
    expected: &str,
) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let tools = listed_tools(workspace, child, stderr_path);
        if tools.iter().any(|name| name == expected) {
            return tools;
        }
        assert!(
            Instant::now() < deadline,
            "fresh daemon did not discover {expected}: {tools:?}; stderr: {}",
            fs::read_to_string(stderr_path).unwrap_or_default()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn invoke_tool(
    workspace: &Path,
    child: &mut Child,
    stderr_path: &Path,
    tool: &str,
    arguments: Value,
) -> Value {
    let mut stream = connect_mcp(workspace, child, stderr_path);
    stream
        .write_all(Handshake::new(ClientRole::Mcp).to_line().as_bytes())
        .unwrap();
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let initialized = request(
        &mut reader,
        &mut stream,
        json!({
            "jsonrpc":"2.0", "id":1, "method":"initialize",
            "params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"linked-extension-test","version":"1"}}
        }),
    );
    assert!(initialized["result"].is_object(), "{initialized}");
    writeln!(
        stream,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    let response = request(
        &mut reader,
        &mut stream,
        json!({
            "jsonrpc":"2.0", "id":2, "method":"tools/call",
            "params":{"name":tool,"arguments":arguments}
        }),
    );
    let text = response["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("tool result lacks text content: {response}"));
    serde_json::from_str(text)
        .unwrap_or_else(|error| panic!("tool result is not JSON: {error}: {response}"))
}

fn build_generated_starter(project: &Path) {
    let lock = cargo_command(project)
        .arg("generate-lockfile")
        .output()
        .expect("generate starter lockfile");
    assert_success(&lock, "cargo generate-lockfile");
    let build = cargo_command(project)
        .args(["build", "--locked"])
        .output()
        .expect("build generated starter");
    assert_success(&build, "cargo build --locked");
}

fn run_public_check(package: &Path) -> Output {
    tower_command()
        .args(["extension", "check"])
        .arg(package)
        .output()
        .expect("run public extension check")
}

fn run_public_link(package: &Path, workspace: &Path, home: &Path) -> Output {
    tower_command()
        .args(["extension", "link"])
        .arg(package)
        .arg("--workspace-dir")
        .arg(workspace)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("xdg-config"))
        .env("XDG_DATA_HOME", home.join("xdg-data"))
        .output()
        .expect("run public extension link")
}

fn reap(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn linked_extension_is_discovered_after_daemon_restart() {
    let fixture = tempfile::tempdir().expect("create linked extension fixture");
    let workspace = fixture.path().join("workspace");
    let isolated_home = fixture.path().join("home");
    fs::create_dir_all(&workspace).unwrap();
    fs::create_dir_all(&isolated_home).unwrap();
    let package = generate_starter(fixture.path(), "restart_starter");
    build_generated_starter(&package);

    let checked = run_public_check(&package);
    assert_eq!(checked.status.code(), Some(0));
    assert_eq!(checked.stdout, b"tower: extension package is valid\n");
    assert!(checked.stderr.is_empty());

    write_link_config(&workspace, None);
    let first_stderr = fixture.path().join("first-daemon.stderr");
    let mut first = spawn_daemon(&workspace, &isolated_home, &first_stderr);
    let first_tools = listed_tools(&workspace, &mut first, &first_stderr);
    assert!(
        !first_tools
            .iter()
            .any(|name| name == "tower_restart_starter_hello")
    );

    for attempt in 0..10 {
        let linked = run_public_link(&package, &workspace, &isolated_home);
        assert_eq!(linked.status.code(), Some(0), "attempt {attempt}");
        assert_eq!(linked.stdout, LINK_SUCCESS.as_bytes(), "attempt {attempt}");
        assert!(linked.stderr.is_empty(), "attempt {attempt}");
    }
    let config_path = workspace.join(".tower/config.toml");
    let linked_config = fs::read(&config_path).unwrap();
    let linked_config_source = String::from_utf8(linked_config.clone()).unwrap();
    let parsed: toml::Value = toml::from_str(&linked_config_source).unwrap();
    let links = parsed["extensions"]["linked"].as_array().unwrap();
    assert_eq!(links.len(), 1);
    assert_eq!(
        links[0].as_str(),
        fs::canonicalize(&package).unwrap().to_str()
    );
    assert!(!workspace.join(".tower/extensions").exists());

    let failed = run_public_link(
        &fixture.path().join("missing-package"),
        &workspace,
        &isolated_home,
    );
    assert_eq!(failed.status.code(), Some(1));
    assert!(failed.stdout.is_empty());
    assert_eq!(fs::read(&config_path).unwrap(), linked_config);

    assert!(
        !listed_tools(&workspace, &mut first, &first_stderr)
            .iter()
            .any(|name| name == "tower_restart_starter_hello")
    );
    reap(&mut first);

    let second_stderr = fixture.path().join("second-daemon.stderr");
    let mut second = spawn_daemon(&workspace, &isolated_home, &second_stderr);
    let tools = await_listed_tool(
        &workspace,
        &mut second,
        &second_stderr,
        "tower_restart_starter_hello",
    );
    assert!(
        tools
            .iter()
            .any(|name| name == "tower_restart_starter_hello"),
        "fresh daemon did not discover the persisted linked extension: {tools:?}; stderr: {}",
        fs::read_to_string(&second_stderr).unwrap_or_default()
    );
    assert_eq!(
        invoke_tool(
            &workspace,
            &mut second,
            &second_stderr,
            "tower_restart_starter_hello",
            json!({"name":"Tower"}),
        ),
        json!({"message":"Hello, Tower!"})
    );
    reap(&mut second);

    let warning_workspace = fixture.path().join("warning-workspace");
    let conflicting = fixture.path().join("conflicting-package");
    fs::create_dir(&warning_workspace).unwrap();
    fs::create_dir_all(conflicting.join("target/debug")).unwrap();
    fs::write(
        conflicting.join("extension.toml"),
        fs::read(package.join("extension.toml")).unwrap(),
    )
    .unwrap();
    fs::copy(
        package.join("target/debug/restart_starter"),
        conflicting.join("target/debug/restart_starter"),
    )
    .unwrap();
    let first_root = fs::canonicalize(&package).unwrap();
    let second_root = fs::canonicalize(&conflicting).unwrap();
    fs::create_dir_all(warning_workspace.join(".tower")).unwrap();
    fs::write(
        warning_workspace.join(".tower/config.toml"),
        format!(
            "[daemon]\nidle_timeout_secs = 60\n[extensions]\nlinked = [{:?}, {:?}]\n",
            first_root.to_str().unwrap(),
            second_root.to_str().unwrap()
        ),
    )
    .unwrap();
    let conflict_stderr = fixture.path().join("conflict-daemon.stderr");
    let mut conflict_daemon = spawn_daemon(&warning_workspace, &isolated_home, &conflict_stderr);
    await_listed_tool(
        &warning_workspace,
        &mut conflict_daemon,
        &conflict_stderr,
        "tower_restart_starter_hello",
    );
    reap(&mut conflict_daemon);
    let conflict_stderr = fs::read_to_string(conflict_stderr).unwrap();
    assert_eq!(
        linked_warning_lines(&conflict_stderr),
        ["tower: warning — skipping linked extension entry 1 [identity-conflict]\n"],
        "unexpected linked warnings: {conflict_stderr:?}"
    );
}

#[test]
fn linked_extension_uses_the_rebuilt_executable_after_restart() {
    let fixture = tempfile::tempdir().expect("create rebuilt extension fixture");
    let workspace = fixture.path().join("workspace");
    let home = fixture.path().join("home");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&home).unwrap();
    let package = generate_starter(fixture.path(), "rebuilt_starter");
    build_generated_starter(&package);
    write_link_config(&workspace, None);
    let linked = run_public_link(&package, &workspace, &home);
    assert_eq!(linked.status.code(), Some(0));
    assert_eq!(linked.stdout, LINK_SUCCESS.as_bytes());
    assert!(linked.stderr.is_empty());
    let config_before_rebuild = fs::read(workspace.join(".tower/config.toml")).unwrap();

    let first_stderr = fixture.path().join("before-rebuild.stderr");
    let mut first = spawn_daemon(&workspace, &home, &first_stderr);
    await_listed_tool(
        &workspace,
        &mut first,
        &first_stderr,
        "tower_rebuilt_starter_hello",
    );
    assert_eq!(
        invoke_tool(
            &workspace,
            &mut first,
            &first_stderr,
            "tower_rebuilt_starter_hello",
            json!({"name":"Tower"}),
        ),
        json!({"message":"Hello, Tower!"})
    );
    reap(&mut first);

    let library_path = package.join("src/lib.rs");
    let library = fs::read_to_string(&library_path).unwrap();
    fs::write(
        &library_path,
        library.replace("Hello, Tower!", "Hello from the rebuilt executable!"),
    )
    .unwrap();
    let rebuilt = cargo_command(&package)
        .args(["build", "--locked"])
        .output()
        .expect("rebuild linked executable in place");
    assert_success(&rebuilt, "cargo build --locked after source change");
    assert_eq!(
        fs::read(workspace.join(".tower/config.toml")).unwrap(),
        config_before_rebuild
    );
    assert!(!workspace.join(".tower/extensions").exists());

    let second_stderr = fixture.path().join("after-rebuild.stderr");
    let mut second = spawn_daemon(&workspace, &home, &second_stderr);
    await_listed_tool(
        &workspace,
        &mut second,
        &second_stderr,
        "tower_rebuilt_starter_hello",
    );
    assert_eq!(
        invoke_tool(
            &workspace,
            &mut second,
            &second_stderr,
            "tower_rebuilt_starter_hello",
            json!({"name":"Tower"}),
        ),
        json!({"message":"Hello from the rebuilt executable!"})
    );
    reap(&mut second);
}
