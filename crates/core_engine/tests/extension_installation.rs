#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use tempfile::TempDir;

use core_engine::adapters::extension::discovery::read_manifests_from_dir;

const CURRENT_BINARY: &[u8] = b"current lint extension\n";
const STALE_MANIFEST: &[u8] = b"stale manifest\n";
const STALE_BINARY: &[u8] = b"stale binary\n";

struct MakeInstallFixture {
    sandbox: TempDir,
    working_tree: PathBuf,
    bin_dir: PathBuf,
    daemon_marker: PathBuf,
    manifest: Vec<u8>,
}

impl MakeInstallFixture {
    fn new() -> Self {
        let sandbox = tempfile::tempdir().expect("create installation sandbox");
        let working_tree = sandbox.path().join("working tree");
        let bin_dir = sandbox.path().join("fixture bin");
        let daemon_marker = sandbox.path().join("tower-invocations");
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(Path::parent)
            .expect("core_engine crate belongs to the workspace");
        let manifest = fs::read(repo_root.join("extensions/lint/extension.toml"))
            .expect("read repository lint manifest");

        fs::create_dir_all(working_tree.join("extensions/lint"))
            .expect("create fixture extension directory");
        fs::create_dir_all(&bin_dir).expect("create fixture binary directory");
        fs::copy(repo_root.join("Makefile"), working_tree.join("Makefile"))
            .expect("copy repository Makefile");
        fs::write(
            working_tree.join("extensions/lint/extension.toml"),
            &manifest,
        )
        .expect("copy lint manifest");

        write_executable(
            &bin_dir.join("cargo"),
            "#!/bin/sh\nset -eu\nmkdir -p target/release\nprintf 'current lint extension\\n' > target/release/lint_extension\n",
        );
        write_executable(
            &bin_dir.join("tower"),
            "#!/bin/sh\nset -eu\nprintf '%s\\n' \"$*\" >> \"$TOWER_SENTINEL_MARKER\"\nexit 97\n",
        );

        let fixture = Self {
            sandbox,
            working_tree,
            bin_dir,
            daemon_marker,
            manifest,
        };
        fixture.verify_tower_sentinel();
        fixture
    }

    fn path(&self, name: &str) -> PathBuf {
        self.sandbox.path().join(name)
    }

    fn local_destination(&self) -> PathBuf {
        self.working_tree.join(".tower/extensions")
    }

    fn install(
        &self,
        home: &Path,
        xdg_data_home: Option<&Path>,
        global: bool,
        explicit_destination: Option<&Path>,
    ) -> Output {
        let mut command = Command::new("make");
        command
            .current_dir(&self.working_tree)
            .env_clear()
            .env("HOME", home)
            .env("PATH", self.fixture_path())
            .env("TOWER_SENTINEL_MARKER", &self.daemon_marker);
        if let Some(path) = xdg_data_home {
            command.env("XDG_DATA_HOME", path);
        }
        command.arg("EXTENSIONS=lint");
        if global {
            command.arg("GLOBAL=1");
        }
        if let Some(destination) = explicit_destination {
            command.arg(format!("EXT_DEST={}", destination.display()));
        }
        command
            .arg("install-extensions")
            .output()
            .expect("run make install-extensions")
    }

    fn fixture_path(&self) -> std::ffi::OsString {
        std::env::join_paths([
            self.bin_dir.clone(),
            PathBuf::from("/usr/bin"),
            PathBuf::from("/bin"),
        ])
        .expect("construct fixture PATH")
    }

    fn verify_tower_sentinel(&self) {
        let status = Command::new(self.bin_dir.join("tower"))
            .arg("harmless-fixture-probe")
            .env("TOWER_SENTINEL_MARKER", &self.daemon_marker)
            .status()
            .expect("invoke tower sentinel directly");
        assert_eq!(status.code(), Some(97));
        assert_eq!(
            fs::read_to_string(&self.daemon_marker).expect("read tower marker"),
            "harmless-fixture-probe\n"
        );
        fs::remove_file(&self.daemon_marker).expect("clear tower setup marker");
    }

    fn seed_stale_extension(&self, destination: &Path) {
        let extension_dir = destination.join("lint");
        fs::create_dir_all(&extension_dir).expect("create stale extension directory");
        fs::write(extension_dir.join("extension.toml"), STALE_MANIFEST)
            .expect("seed stale manifest");
        fs::write(extension_dir.join("lint_extension"), STALE_BINARY).expect("seed stale binary");
    }

    fn assert_installed(&self, destination: &Path) {
        let extension_dir = destination.join("lint");
        assert_eq!(
            fs::read(extension_dir.join("extension.toml")).expect("read installed manifest"),
            self.manifest
        );
        let binary = extension_dir.join("lint_extension");
        assert_eq!(
            fs::read(&binary).expect("read installed binary"),
            CURRENT_BINARY
        );
        assert_ne!(
            fs::metadata(binary)
                .expect("inspect installed binary")
                .permissions()
                .mode()
                & 0o111,
            0,
            "installed extension binary must be executable"
        );
    }

    fn assert_destination_empty(&self, destination: &Path) {
        if destination.exists() {
            assert_eq!(
                fs::read_dir(destination)
                    .expect("read competing destination")
                    .count(),
                0,
                "competing destination {} must remain empty",
                destination.display()
            );
        }
    }

    fn assert_daemon_untouched(&self) {
        assert!(
            !self.daemon_marker.exists(),
            "install-extensions invoked tower: {}",
            fs::read_to_string(&self.daemon_marker).unwrap_or_default()
        );
    }
}

fn write_executable(path: &Path, content: &str) {
    // Open the writable executable only in a child process. Otherwise a
    // concurrent test's fork can inherit that descriptor until exec, causing
    // ETXTBSY when this test launches its newly written script.
    let status = Command::new("/bin/sh")
        .arg("-c")
        .arg("printf '%s' \"$2\" > \"$1\" && chmod 755 \"$1\"")
        .arg("write-fixture-executable")
        .arg(path)
        .arg(content)
        .status()
        .expect("spawn fixture executable writer");
    assert!(status.success(), "write fixture executable: {status}");
}

fn assert_success(output: &Output, operation: &str) {
    assert!(
        output.status.success(),
        "{operation} failed with {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

enum XdgDataHome {
    Unset,
    Empty,
    Set,
}

struct InstallationCase {
    name: &'static str,
    global: bool,
    xdg_data_home: XdgDataHome,
    explicit: bool,
}

fn run_installation_case(case: InstallationCase) {
    let fixture = MakeInstallFixture::new();
    let home = fixture.path("home");
    let xdg = fixture.path("xdg data");
    let explicit = fixture.path("explicit destination");
    let local = fixture.local_destination();
    let home_global = home.join(".local/share/tower/extensions");
    let xdg_global = xdg.join("tower/extensions");
    let xdg_data_home = match case.xdg_data_home {
        XdgDataHome::Unset => None,
        XdgDataHome::Empty => Some(Path::new("")),
        XdgDataHome::Set => Some(xdg.as_path()),
    };
    let effective = if case.explicit {
        &explicit
    } else if !case.global {
        &local
    } else if matches!(case.xdg_data_home, XdgDataHome::Set) {
        &xdg_global
    } else {
        &home_global
    };
    let reported_destination = if case.global || case.explicit {
        effective.display().to_string()
    } else {
        ".tower/extensions".to_owned()
    };
    let competitors = [&local, &xdg_global, &home_global, &explicit];
    fixture.seed_stale_extension(effective);

    let output = fixture.install(
        &home,
        xdg_data_home,
        case.global,
        case.explicit.then_some(explicit.as_path()),
    );

    assert_success(&output, case.name);
    assert!(
        output.stderr.is_empty(),
        "{} wrote stderr:\n{}",
        case.name,
        String::from_utf8_lossy(&output.stderr)
    );
    fixture.assert_installed(effective);
    for destination in competitors.iter().filter(|path| *path != &effective) {
        fixture.assert_destination_empty(destination);
    }
    fixture.assert_daemon_untouched();

    let stdout = String::from_utf8(output.stdout).expect("installation stdout is UTF-8");
    let lines: Vec<_> = stdout.lines().collect();
    let copy_line = lines
        .iter()
        .position(|line| line.contains("installed extension 'lint'"))
        .expect("installation reports the lint copy");
    assert!(
        lines[..copy_line]
            .iter()
            .any(|line| *line == format!("installing extensions into {reported_destination}")),
        "{} must print effective root {} before copying; stdout:\n{}",
        case.name,
        reported_destination,
        stdout
    );
    assert!(
        lines[copy_line + 1..].iter().any(|line| {
            line.contains("reload the relevant shared daemon")
                && line.contains("reconnect its clients")
        }),
        "installation must report reload and reconnect guidance after copying; stdout:\n{stdout}"
    );
}

#[test]
fn extension_installation_populates_and_reports_effective_scope() {
    for case in [
        InstallationCase {
            name: "local default",
            global: false,
            xdg_data_home: XdgDataHome::Set,
            explicit: false,
        },
        InstallationCase {
            name: "local default without XDG",
            global: false,
            xdg_data_home: XdgDataHome::Unset,
            explicit: false,
        },
        InstallationCase {
            name: "XDG global",
            global: true,
            xdg_data_home: XdgDataHome::Set,
            explicit: false,
        },
        InstallationCase {
            name: "HOME fallback global",
            global: true,
            xdg_data_home: XdgDataHome::Unset,
            explicit: false,
        },
        InstallationCase {
            name: "HOME fallback with empty XDG",
            global: true,
            xdg_data_home: XdgDataHome::Empty,
            explicit: false,
        },
        InstallationCase {
            name: "explicit destination",
            global: true,
            xdg_data_home: XdgDataHome::Set,
            explicit: true,
        },
    ] {
        run_installation_case(case);
    }
}

#[test]
fn extension_installation_reports_copy_failure() {
    let fixture = MakeInstallFixture::new();
    fs::remove_file(fixture.working_tree.join("extensions/lint/extension.toml"))
        .expect("remove source manifest");

    let output = fixture.install(&fixture.path("home"), None, false, None);

    assert!(
        !output.status.success(),
        "missing manifest must fail installation"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("installed extension 'lint'"));
    assert!(!stdout.contains("reload the relevant shared daemon"));
    assert!(
        !fixture
            .local_destination()
            .join("lint/lint_extension")
            .exists()
    );
    fixture.assert_daemon_untouched();
}

#[test]
fn packaged_extensions_are_workspace_built_shipped_manifest_valid_and_discoverable() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("core_engine crate belongs to the workspace");
    let workspace_manifest =
        fs::read_to_string(repo_root.join("Cargo.toml")).expect("read workspace manifest");
    let workspace: toml::Value =
        toml::from_str(&workspace_manifest).expect("parse workspace manifest");
    let workspace = workspace
        .get("workspace")
        .and_then(toml::Value::as_table)
        .expect("workspace table");
    let values = |key: &str| {
        workspace[key]
            .as_array()
            .expect("workspace member list")
            .iter()
            .filter_map(toml::Value::as_str)
            .collect::<Vec<_>>()
    };

    let makefile = fs::read_to_string(repo_root.join("Makefile")).expect("read Makefile");
    let packaged = makefile
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once("?=")?;
            (name.trim() == "EXTENSIONS").then_some(value.split_whitespace().collect::<Vec<_>>())
        })
        .expect("default shipped extension list");
    assert_eq!(packaged.len(), 7, "all bundled extensions must be selected");

    for extension in &packaged {
        let binary = format!("{extension}_extension");
        let member = format!("extensions/{extension}");
        assert!(values("members").contains(&member.as_str()));
        assert!(
            values("default-members").contains(&member.as_str()),
            "the native {extension} sidecar must be built by default workspace commands"
        );
        let package_manifest = fs::read_to_string(repo_root.join(&member).join("Cargo.toml"))
            .unwrap_or_else(|error| panic!("read {extension} package manifest: {error}"));
        let package: toml::Value = toml::from_str(&package_manifest)
            .unwrap_or_else(|error| panic!("parse {extension} package manifest: {error}"));
        assert_eq!(package["package"]["name"].as_str(), Some(binary.as_str()));
        assert!(repo_root.join(&member).join("src/main.rs").is_file());
    }

    let sandbox = tempfile::tempdir().expect("create extension packaging sandbox");
    let working_tree = sandbox.path().join("working tree");
    let bin_dir = sandbox.path().join("bin");
    let destination = sandbox.path().join("extensions");
    fs::create_dir_all(&working_tree).expect("create packaging working tree");
    fs::create_dir_all(&bin_dir).expect("create fixture bin directory");
    fs::copy(repo_root.join("Makefile"), working_tree.join("Makefile"))
        .expect("copy repository Makefile");
    for extension in &packaged {
        let fixture_dir = working_tree.join("extensions").join(extension);
        fs::create_dir_all(&fixture_dir).expect("create packaged extension fixture");
        fs::copy(
            repo_root
                .join("extensions")
                .join(extension)
                .join("extension.toml"),
            fixture_dir.join("extension.toml"),
        )
        .unwrap_or_else(|error| panic!("copy {extension} manifest: {error}"));
    }
    let binaries = packaged
        .iter()
        .map(|extension| format!("{extension}_extension"))
        .collect::<Vec<_>>()
        .join(" ");
    write_executable(
        &bin_dir.join("cargo"),
        &format!(
            "#!/bin/sh\nset -eu\nmkdir -p target/release\nfor binary in {binaries}; do\n  printf '#!/bin/sh\\nexit 0\\n' > \"target/release/$binary\"\n  chmod 755 \"target/release/$binary\"\ndone\n"
        ),
    );

    let output = Command::new("make")
        .current_dir(&working_tree)
        .env_clear()
        .env("HOME", sandbox.path().join("home"))
        .env(
            "PATH",
            std::env::join_paths([bin_dir, PathBuf::from("/usr/bin"), PathBuf::from("/bin")])
                .expect("construct fixture PATH"),
        )
        .arg(format!("EXTENSIONS={}", packaged.join(" ")))
        .arg(format!("EXT_DEST={}", destination.display()))
        .arg("install-extensions")
        .output()
        .expect("install packaged extensions");
    assert_success(&output, "packaged extension installation");

    let mut errors = Vec::new();
    let discovered = read_manifests_from_dir(&destination, &mut errors);
    assert!(errors.is_empty(), "packaged manifest errors: {errors:?}");
    assert_eq!(discovered.len(), packaged.len());
    for extension in &packaged {
        let binary = format!("{extension}_extension");
        let extension_dir = destination.join(extension);
        assert!(extension_dir.join("extension.toml").is_file());
        assert!(extension_dir.join(&binary).is_file());
        let strict_check = Command::new(env!("CARGO_BIN_EXE_tower"))
            .args(["extension", "check"])
            .arg(&extension_dir)
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .output()
            .unwrap_or_else(|error| panic!("strict-check packaged {extension}: {error}"));
        assert_success(&strict_check, &format!("strict-check packaged {extension}"));
        let (_, manifest) = discovered
            .iter()
            .find(|(directory, _)| directory == &extension_dir)
            .unwrap_or_else(|| panic!("discover packaged {extension} manifest"));
        assert_eq!(manifest.name, *extension);
        assert_eq!(manifest.command, [binary]);
    }
}

#[test]
fn release_targets_validate_extensions_before_publication() {
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("core_engine crate belongs to the workspace");
    let workflow = fs::read_to_string(repo_root.join(".github/workflows/release.yml"))
        .expect("read release workflow");
    let makefile = fs::read_to_string(repo_root.join("Makefile")).expect("read Makefile");

    let package = workflow
        .find("- name: Package release tarball")
        .expect("release workflow packages an archive");
    let upload = workflow
        .find("- name: Upload artifact")
        .expect("release workflow uploads the validated archive");
    assert!(package < upload, "publication must follow archive creation");
    let build_steps = &workflow[package..upload];
    assert!(!workflow.contains("run: make dist"));
    let archive_extracted = build_steps
        .find("tar -xzf \"dist/$ARCHIVE\" -C \"$staging\"")
        .expect("release workflow extracts the target archive");
    let extensions_selected = build_steps
        .find("extensions=$(awk '$1 == \"EXTENSIONS\" && $2 == \"?=\"")
        .expect("release workflow derives the validator inputs from EXTENSIONS");
    let archive_validated = build_steps
        .find("scripts/verify_release_extensions.sh \"$staging\" $extensions")
        .expect("release workflow validates the extracted target archive");
    assert!(archive_extracted < extensions_selected);
    assert!(extensions_selected < archive_validated);
    let archive = "dist/tower-${{ needs.prepare.outputs.version }}-${{ matrix.target }}.tar.gz";
    assert!(workflow[upload..].contains(&format!(
        "path: |\n            {archive}\n            {archive}.sha256\n"
    )));
    assert!(!workflow.contains("dist/*"));
    assert!(build_steps.contains("VERSION: ${{ needs.prepare.outputs.version }}\n        run: make release-extension-validation-performance"));
    assert!(build_steps.contains("shasum -a 256 -c \"$ARCHIVE.sha256\""));

    let archive_created = makefile
        .find("tar -czf \"dist/$$archive\"")
        .expect("dist creates the target archive");
    let archive_extracted = makefile
        .find("tar -xzf \"dist/$$archive\"")
        .expect("dist extracts the target archive");
    let archive_validated = makefile
        .find("scripts/verify_release_extensions.sh \"$$extracted\" $(EXTENSIONS)")
        .expect("dist validates the extracted target archive");
    let archive_checksummed = makefile
        .find("sha256sum \"$$archive\"")
        .expect("dist checksums the validated target archive");
    assert!(archive_created < archive_extracted);
    assert!(archive_extracted < archive_validated);
    assert!(archive_validated < archive_checksummed);

    let download = workflow
        .find("- name: Download all artifacts")
        .expect("release job downloads build artifacts");
    let publish_dev = workflow
        .find("- name: Publish dev release")
        .expect("development publication path");
    let publish_prod = workflow
        .find("- name: Publish production release")
        .expect("production publication path");
    assert!(workflow.contains("needs: [prepare, build]"));
    assert!(download < publish_dev && download < publish_prod);
    for publish in [
        &workflow[publish_dev..publish_prod],
        &workflow[publish_prod..],
    ] {
        assert!(publish.contains("VERSION: ${{ needs.prepare.outputs.version }}"));
        assert!(
            publish.contains(
                r#"gh release create "$VERSION" dist/tower-"$VERSION"-*.tar.gz{,.sha256}"#
            )
        );
    }
    assert_eq!(workflow.matches("gh release create ").count(), 2);
}

#[test]
fn installed_extension_discovery_accepts_legacy_compatible_manifests() {
    let root = tempfile::tempdir().expect("create installed extension root");
    let extension_dir = root.path().join("legacy-compatible");
    fs::create_dir(&extension_dir).expect("create installed extension directory");
    fs::write(
        extension_dir.join("extension.toml"),
        "name = \"legacy-compatible\"\nversion = \"1.0.0\"\ncommand = [\"legacy-sidecar\"]\nactivation = \"lazy\"\n",
    )
    .expect("write legacy-compatible manifest");

    let mut errors = Vec::new();
    let discovered = read_manifests_from_dir(root.path(), &mut errors);

    assert!(errors.is_empty(), "legacy manifest errors: {errors:?}");
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].0, extension_dir);
    assert_eq!(discovered[0].1.name, "legacy-compatible");
    assert_eq!(discovered[0].1.command, ["legacy-sidecar"]);
}
