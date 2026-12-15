use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path, PathBuf};

use extension_protocol::{
    Activation, Capability, ExtensionManifest, ManifestValidationError, PROTOCOL_VERSION,
};
use semver::Version;
use thiserror::Error;

#[allow(dead_code)]
pub(crate) struct DeclaredExecutable {
    pub(crate) canonical_path: PathBuf,
}

#[allow(dead_code)]
pub(crate) struct ExternalPackage {
    pub(crate) canonical_root: PathBuf,
    pub(crate) manifest: ExtensionManifest,
    pub(crate) executable: DeclaredExecutable,
}

#[derive(Debug, Error)]
#[allow(dead_code)]
pub(crate) enum ManifestDeclarationError {
    #[error("invalid manifest declaration")]
    InvalidManifest(#[source] ManifestValidationError),
    #[error("lazy activation cannot declare events")]
    LazyWithEvents,
}

#[derive(Debug, Error)]
pub enum ExternalPackageError {
    #[error("invalid package root")]
    PackageRoot,
    #[error("cannot read manifest")]
    ManifestRead,
    #[error("cannot parse manifest")]
    ManifestParse,
    #[error("protocol version is missing")]
    ProtocolVersionMissing,
    #[error("protocol version has the wrong type")]
    ProtocolVersionWrongType,
    #[error("unsupported protocol version {found}; supported version is {supported}")]
    ProtocolVersionUnsupported { found: i64, supported: i64 },
    #[error("invalid manifest declaration")]
    Declaration,
    #[error("invalid package version")]
    Version,
    #[error("invalid package identity")]
    Identity,
    #[error("invalid capability")]
    Capability,
    #[error("forbidden capability grant")]
    Grant,
    #[error("missing executable command")]
    CommandMissing,
    #[error("executable command must be relative")]
    ExecutableAbsolute,
    #[error("executable command must not traverse parents")]
    ExecutableTraversal,
    #[error("cannot read executable metadata")]
    ExecutableMetadata,
    #[error("executable is not a regular file")]
    ExecutableNotFile,
    #[error("executable is not executable")]
    ExecutableNotExecutable,
    #[error("executable escapes package")]
    ExecutableEscapesPackage,
}

#[allow(dead_code)]
pub(crate) fn validate_manifest_declaration(
    manifest: &ExtensionManifest,
) -> Result<(), ManifestDeclarationError> {
    manifest
        .validate()
        .map_err(ManifestDeclarationError::InvalidManifest)?;
    if manifest.activation == Activation::Lazy && !manifest.events.subscribe.is_empty() {
        return Err(ManifestDeclarationError::LazyWithEvents);
    }
    Ok(())
}

#[allow(dead_code)]
pub(crate) fn load_external_package(
    package_root: &Path,
) -> Result<ExternalPackage, ExternalPackageError> {
    let canonical_root = canonical_package_root(package_root)?;
    let document = read_manifest_document(&canonical_root)?;
    validate_manifest_document(&document)?;
    let manifest = document
        .try_into::<ExtensionManifest>()
        .map_err(|_| ExternalPackageError::ManifestParse)?;
    validate_external_manifest(&manifest)?;
    let executable = resolve_declared_executable(&canonical_root, &manifest)?;

    Ok(ExternalPackage {
        canonical_root,
        manifest,
        executable,
    })
}

fn canonical_package_root(package_root: &Path) -> Result<PathBuf, ExternalPackageError> {
    let canonical_root = package_root
        .canonicalize()
        .map_err(|_| ExternalPackageError::PackageRoot)?;
    canonical_root
        .is_dir()
        .then_some(canonical_root)
        .ok_or(ExternalPackageError::PackageRoot)
}

fn read_manifest_document(canonical_root: &Path) -> Result<toml::Value, ExternalPackageError> {
    let canonical_manifest = canonical_root
        .join("extension.toml")
        .canonicalize()
        .map_err(|_| ExternalPackageError::ManifestRead)?;
    if !canonical_manifest.starts_with(canonical_root) {
        return Err(ExternalPackageError::ManifestRead);
    }
    let manifest_source =
        fs::read_to_string(canonical_manifest).map_err(|_| ExternalPackageError::ManifestRead)?;
    toml::from_str(&manifest_source).map_err(|_| ExternalPackageError::ManifestParse)
}

fn validate_manifest_document(document: &toml::Value) -> Result<(), ExternalPackageError> {
    let protocol_version = document
        .get("protocol_version")
        .ok_or(ExternalPackageError::ProtocolVersionMissing)?
        .as_integer()
        .ok_or(ExternalPackageError::ProtocolVersionWrongType)?;
    let supported = i64::from(PROTOCOL_VERSION);
    if protocol_version != supported {
        return Err(ExternalPackageError::ProtocolVersionUnsupported {
            found: protocol_version,
            supported,
        });
    }

    match document.get("command") {
        None => return Err(ExternalPackageError::CommandMissing),
        Some(toml::Value::Array(command)) if command.is_empty() => {
            return Err(ExternalPackageError::CommandMissing);
        }
        Some(toml::Value::Array(command))
            if command
                .first()
                .and_then(toml::Value::as_str)
                .is_some_and(str::is_empty) =>
        {
            return Err(ExternalPackageError::CommandMissing);
        }
        _ => {}
    }
    Ok(())
}

fn validate_external_manifest(manifest: &ExtensionManifest) -> Result<(), ExternalPackageError> {
    if manifest.name.is_empty()
        || !manifest
            .name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err(ExternalPackageError::Identity);
    }
    Version::parse(&manifest.version).map_err(|_| ExternalPackageError::Version)?;
    validate_manifest_declaration(manifest).map_err(|_| ExternalPackageError::Declaration)?;

    let capabilities = manifest
        .capabilities
        .required
        .iter()
        .map(|name| {
            serde_json::from_value::<Capability>(serde_json::Value::String(name.clone()))
                .map_err(|_| ExternalPackageError::Capability)
        })
        .collect::<Result<Vec<_>, _>>()?;
    if capabilities
        .iter()
        .any(|capability| !super::sidecar::manifest_grants_capability(manifest, capability))
    {
        return Err(ExternalPackageError::Grant);
    }
    Ok(())
}

fn resolve_declared_executable(
    canonical_root: &Path,
    manifest: &ExtensionManifest,
) -> Result<DeclaredExecutable, ExternalPackageError> {
    let command = manifest
        .command
        .first()
        .expect("manifest command was validated as non-empty");
    let command_path = Path::new(command);
    if command_path.is_absolute() {
        return Err(ExternalPackageError::ExecutableAbsolute);
    }
    if command_path
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return Err(ExternalPackageError::ExecutableTraversal);
    }

    let canonical_path = canonical_root
        .join(command_path)
        .canonicalize()
        .map_err(|_| ExternalPackageError::ExecutableMetadata)?;
    if !canonical_path.starts_with(canonical_root) {
        return Err(ExternalPackageError::ExecutableEscapesPackage);
    }
    let metadata =
        fs::metadata(&canonical_path).map_err(|_| ExternalPackageError::ExecutableMetadata)?;
    if !metadata.is_file() {
        return Err(ExternalPackageError::ExecutableNotFile);
    }
    #[cfg(unix)]
    if metadata.permissions().mode() & 0o111 == 0 {
        return Err(ExternalPackageError::ExecutableNotExecutable);
    }

    Ok(DeclaredExecutable { canonical_path })
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::PathBuf;

    use extension_protocol::PROTOCOL_VERSION;
    use tempfile::TempDir;

    use super::{
        ExternalPackageError, ManifestDeclarationError, load_external_package,
        validate_manifest_declaration,
    };

    const VALID_MANIFEST: &str = r#"protocol_version = 1
name = "starter"
version = "1.2.3"
command = ["sidecar"]
activation = "eager"

[capabilities]
required = ["read_file"]
"#;

    struct PackageFixture {
        _temp: TempDir,
        package_root: PathBuf,
        executable: PathBuf,
        sentinel: PathBuf,
    }

    impl PackageFixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("create package fixture");
            let package_root = temp.path().join("starter");
            let executable = package_root.join("sidecar");
            let sentinel = temp.path().join("launched");
            fs::create_dir(&package_root).expect("create package root");
            fs::write(
                &executable,
                format!("#!/bin/sh\nprintf launched > '{}'\n", sentinel.display()),
            )
            .expect("write executable fixture");
            let mut permissions = fs::metadata(&executable)
                .expect("read executable permissions")
                .permissions();
            permissions.set_mode(0o755);
            fs::set_permissions(&executable, permissions).expect("make fixture executable");
            fs::write(package_root.join("extension.toml"), VALID_MANIFEST)
                .expect("write valid manifest");
            Self {
                _temp: temp,
                package_root,
                executable,
                sentinel,
            }
        }

        fn manifest_path(&self) -> PathBuf {
            self.package_root.join("extension.toml")
        }

        fn write_manifest(&self, manifest: &str) {
            fs::write(self.manifest_path(), manifest).expect("write mutated manifest");
        }

        fn replace_manifest(&self, from: &str, to: &str) {
            let manifest = fs::read_to_string(self.manifest_path()).expect("read valid manifest");
            assert!(
                manifest.contains(from),
                "fixture mutation must match {from:?}"
            );
            self.write_manifest(&manifest.replacen(from, to, 1));
        }

        fn append_manifest(&self, suffix: &str) {
            let mut manifest =
                fs::read_to_string(self.manifest_path()).expect("read valid manifest");
            manifest.push_str(suffix);
            self.write_manifest(&manifest);
        }

        fn assert_not_launched(&self, case: &str) {
            assert!(
                !self.sentinel.exists(),
                "{case}: validation launched or initialized the executable"
            );
        }
    }

    #[test]
    fn valid_package_resolves_executable_without_launching() {
        let fixture = PackageFixture::new();

        let package = load_external_package(&fixture.package_root).expect("validate package");

        assert_eq!(
            package.canonical_root,
            fixture
                .package_root
                .canonicalize()
                .expect("canonicalize package root")
        );
        assert_eq!(package.manifest.name, "starter");
        assert_eq!(package.manifest.version, "1.2.3");
        assert_eq!(
            package.executable.canonical_path,
            fixture
                .executable
                .canonicalize()
                .expect("canonicalize executable")
        );
        fixture.assert_not_launched("valid package");
    }

    #[test]
    fn package_validation_rejects_unsafe_executables_without_launching() {
        macro_rules! rejected {
            ($case:literal, $fixture:ident, $matches_error:expr, $mutate:block) => {{
                let $fixture = PackageFixture::new();
                $mutate
                let error = match load_external_package(&$fixture.package_root) {
                    Ok(_) => panic!("{}: unsafe package was accepted", $case),
                    Err(error) => error,
                };
                let matches_error: fn(&ExternalPackageError) -> bool = $matches_error;
                assert!(
                    matches_error(&error),
                    "{}: unexpected error: {error:?}",
                    $case
                );
                $fixture.assert_not_launched($case);
            }};
        }

        rejected!(
            "missing package root",
            fixture,
            |error| matches!(error, ExternalPackageError::PackageRoot),
            {
                fs::remove_dir_all(&fixture.package_root).expect("remove package root");
            }
        );
        rejected!(
            "package root is not a directory",
            fixture,
            |error| matches!(error, ExternalPackageError::PackageRoot),
            {
                fs::remove_dir_all(&fixture.package_root).expect("remove package root");
                fs::write(&fixture.package_root, "not a directory").expect("write root file");
            }
        );
        rejected!(
            "package root cannot be canonicalized",
            fixture,
            |error| matches!(error, ExternalPackageError::PackageRoot),
            {
                fs::remove_dir_all(&fixture.package_root).expect("remove package root");
                symlink("missing-root", &fixture.package_root)
                    .expect("create dangling root symlink");
            }
        );
        rejected!(
            "missing manifest",
            fixture,
            |error| matches!(error, ExternalPackageError::ManifestRead),
            {
                fs::remove_file(fixture.manifest_path()).expect("remove manifest");
            }
        );
        rejected!(
            "unreadable manifest",
            fixture,
            |error| matches!(error, ExternalPackageError::ManifestRead),
            {
                fs::remove_file(fixture.manifest_path()).expect("remove manifest");
                fs::create_dir(fixture.manifest_path()).expect("replace manifest with directory");
            }
        );
        rejected!(
            "manifest symlink escapes package",
            fixture,
            |error| matches!(error, ExternalPackageError::ManifestRead),
            {
                let external_manifest = fixture._temp.path().join("external.toml");
                fs::write(&external_manifest, VALID_MANIFEST).expect("write external manifest");
                fs::remove_file(fixture.manifest_path()).expect("remove manifest");
                symlink(&external_manifest, fixture.manifest_path())
                    .expect("create escaping manifest symlink");
            }
        );
        rejected!(
            "invalid TOML syntax",
            fixture,
            |error| matches!(error, ExternalPackageError::ManifestParse),
            {
                fixture.write_manifest("protocol_version = [");
            }
        );
        rejected!(
            "manifest shape cannot deserialize",
            fixture,
            |error| matches!(error, ExternalPackageError::ManifestParse),
            {
                fixture.replace_manifest("activation = \"eager\"", "activation = 7");
            }
        );
        rejected!(
            "protocol version is missing",
            fixture,
            |error| matches!(error, ExternalPackageError::ProtocolVersionMissing),
            {
                fixture.replace_manifest("protocol_version = 1\n", "");
            }
        );
        rejected!(
            "protocol version has wrong type",
            fixture,
            |error| matches!(error, ExternalPackageError::ProtocolVersionWrongType),
            {
                fixture.replace_manifest("protocol_version = 1", "protocol_version = \"1\"");
            }
        );
        rejected!(
            "protocol version is unsupported",
            fixture,
            |error| matches!(
                error,
                ExternalPackageError::ProtocolVersionUnsupported {
                    found: 2,
                    supported
                } if *supported == i64::from(PROTOCOL_VERSION)
            ),
            {
                fixture.replace_manifest("protocol_version = 1", "protocol_version = 2");
            }
        );
        rejected!(
            "protocol validation precedes missing command",
            fixture,
            |error| matches!(error, ExternalPackageError::ProtocolVersionMissing),
            {
                fixture.replace_manifest("protocol_version = 1\n", "");
                fixture.replace_manifest("command = [\"sidecar\"]\n", "");
            }
        );
        rejected!(
            "command is absent",
            fixture,
            |error| matches!(error, ExternalPackageError::CommandMissing),
            {
                fixture.replace_manifest("command = [\"sidecar\"]\n", "");
            }
        );
        rejected!(
            "command array is empty",
            fixture,
            |error| matches!(error, ExternalPackageError::CommandMissing),
            {
                fixture.replace_manifest("command = [\"sidecar\"]", "command = []");
            }
        );
        rejected!(
            "command executable is empty",
            fixture,
            |error| matches!(error, ExternalPackageError::CommandMissing),
            {
                fixture.replace_manifest("command = [\"sidecar\"]", "command = [\"\"]");
            }
        );
        rejected!(
            "empty identity",
            fixture,
            |error| matches!(error, ExternalPackageError::Identity),
            {
                fixture.replace_manifest("name = \"starter\"", "name = \"\"");
            }
        );
        rejected!(
            "unsafe identity",
            fixture,
            |error| matches!(error, ExternalPackageError::Identity),
            {
                fixture.replace_manifest("name = \"starter\"", "name = \"../starter\"");
            }
        );
        rejected!(
            "invalid semantic version",
            fixture,
            |error| matches!(error, ExternalPackageError::Version),
            {
                fixture.replace_manifest("version = \"1.2.3\"", "version = \"not-semver\"");
            }
        );
        rejected!(
            "invalid tool declaration",
            fixture,
            |error| matches!(error, ExternalPackageError::Declaration),
            {
                fixture.append_manifest(
                    "\n[[tools]]\nname = \"\"\ndescription = \"invalid\"\nschema_json = \"{}\"\n",
                );
                let manifest =
                    toml::from_str(&fs::read_to_string(fixture.manifest_path()).unwrap())
                        .expect("deserialize invalid declaration fixture");
                assert!(matches!(
                    validate_manifest_declaration(&manifest),
                    Err(ManifestDeclarationError::InvalidManifest(_))
                ));
            }
        );
        rejected!(
            "lazy activation declares events",
            fixture,
            |error| matches!(error, ExternalPackageError::Declaration),
            {
                fixture.replace_manifest("activation = \"eager\"", "activation = \"lazy\"");
                fixture.append_manifest("\n[events]\nsubscribe = [\"event/fileIndexed\"]\n");
                let manifest =
                    toml::from_str(&fs::read_to_string(fixture.manifest_path()).unwrap())
                        .expect("deserialize lazy event fixture");
                assert!(matches!(
                    validate_manifest_declaration(&manifest),
                    Err(ManifestDeclarationError::LazyWithEvents)
                ));
            }
        );
        rejected!(
            "unknown capability",
            fixture,
            |error| matches!(error, ExternalPackageError::Capability),
            {
                fixture.replace_manifest("[\"read_file\"]", "[\"unknown\"]");
            }
        );
        rejected!(
            "forbidden sidecar grant",
            fixture,
            |error| matches!(error, ExternalPackageError::Grant),
            {
                fixture.replace_manifest("[\"read_file\"]", "[\"agent_memory_storage\"]");
            }
        );
        rejected!(
            "capability decoding precedes grant checks",
            fixture,
            |error| matches!(error, ExternalPackageError::Capability),
            {
                fixture
                    .replace_manifest("[\"read_file\"]", "[\"agent_memory_storage\", \"unknown\"]");
            }
        );
        rejected!(
            "absolute executable",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableAbsolute),
            {
                let absolute = fixture.executable.to_string_lossy();
                fixture.replace_manifest(
                    "command = [\"sidecar\"]",
                    &format!("command = [{absolute:?}]"),
                );
            }
        );
        rejected!(
            "parent-traversing executable",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableTraversal),
            {
                fixture.replace_manifest("sidecar", "../sidecar");
            }
        );
        rejected!(
            "missing executable metadata",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableMetadata),
            {
                fixture.replace_manifest("sidecar", "missing-sidecar");
            }
        );
        rejected!(
            "dangling executable symlink",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableMetadata),
            {
                let dangling = fixture.package_root.join("dangling-sidecar");
                symlink("missing-sidecar", &dangling).expect("create dangling executable symlink");
                fixture.replace_manifest("sidecar", "dangling-sidecar");
            }
        );
        rejected!(
            "executable is not a regular file",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableNotFile),
            {
                fs::create_dir(fixture.package_root.join("sidecar-directory"))
                    .expect("create executable directory");
                fixture.replace_manifest("sidecar", "sidecar-directory");
            }
        );
        rejected!(
            "executable lacks execute bit",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableNotExecutable),
            {
                let mut permissions = fs::metadata(&fixture.executable).unwrap().permissions();
                permissions.set_mode(0o644);
                fs::set_permissions(&fixture.executable, permissions)
                    .expect("remove execute permission");
            }
        );
        rejected!(
            "executable symlink escapes package before execute-bit check",
            fixture,
            |error| matches!(error, ExternalPackageError::ExecutableEscapesPackage),
            {
                let external = fixture._temp.path().join("external-sidecar");
                fs::write(&external, "not executable").expect("write external target");
                let escaping = fixture.package_root.join("escaping-sidecar");
                symlink(&external, &escaping).expect("create escaping executable symlink");
                fixture.replace_manifest("sidecar", "escaping-sidecar");
            }
        );
    }
}
