use semver::Version;

use crate::adapters::extension::{ExternalPackageError, package::load_external_package};

use super::CheckArgs;

pub struct CheckOutcome {
    pub package_name: String,
    pub package_version: Version,
}

pub enum CheckError {
    Package(ExternalPackageError),
}

pub fn check_extension(args: &CheckArgs) -> Result<CheckOutcome, CheckError> {
    let package = load_external_package(&args.package).map_err(CheckError::Package)?;
    let package_version = Version::parse(&package.manifest.version)
        .expect("external package loader validates manifest versions");

    Ok(CheckOutcome {
        package_name: package.manifest.name,
        package_version,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    use extension_protocol::PROTOCOL_VERSION;
    use semver::Version;
    use tempfile::TempDir;

    use crate::adapters::extension::ExternalPackageError;

    use super::{CheckArgs, CheckError, check_extension};

    struct PackageFixture {
        _temp: TempDir,
        package_root: PathBuf,
        sentinel: PathBuf,
    }

    impl PackageFixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("create check package fixture");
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
            fs::write(
                package_root.join("extension.toml"),
                Self::manifest(i64::from(PROTOCOL_VERSION), "sidecar"),
            )
            .expect("write valid manifest");
            Self {
                _temp: temp,
                package_root,
                sentinel,
            }
        }

        fn manifest(protocol_version: i64, executable: &str) -> String {
            format!(
                r#"protocol_version = {protocol_version}
name = "starter"
version = "1.2.3"
command = ["{executable}"]
activation = "eager"

[capabilities]
required = ["read_file"]
"#
            )
        }

        fn write_manifest(&self, protocol_version: i64, executable: &str) {
            fs::write(
                self.package_root.join("extension.toml"),
                Self::manifest(protocol_version, executable),
            )
            .expect("write mutated manifest");
        }

        fn args(&self) -> CheckArgs {
            CheckArgs {
                package: self.package_root.clone(),
            }
        }

        fn assert_not_launched(&self, case: &str) {
            assert!(
                !self.sentinel.exists(),
                "{case}: check launched or initialized the executable"
            );
        }
    }

    #[test]
    fn check_accepts_a_valid_package_without_launching_its_executable() {
        let fixture = PackageFixture::new();

        let outcome = match check_extension(&fixture.args()) {
            Ok(outcome) => outcome,
            Err(_) => panic!("valid package was rejected"),
        };

        assert_eq!(outcome.package_name, "starter");
        assert_eq!(outcome.package_version, Version::new(1, 2, 3));
        fixture.assert_not_launched("valid package");
    }

    #[test]
    fn check_rejects_unsupported_and_unsafe_package_declarations() {
        let unsupported = PackageFixture::new();
        let supported = i64::from(PROTOCOL_VERSION);
        let found = supported + 1;
        unsupported.write_manifest(found, "sidecar");

        match check_extension(&unsupported.args()) {
            Err(CheckError::Package(ExternalPackageError::ProtocolVersionUnsupported {
                found: actual_found,
                supported: actual_supported,
            })) => {
                assert_eq!(actual_found, found);
                assert_eq!(actual_supported, supported);
            }
            Err(_) => panic!("unsupported protocol version was reclassified"),
            Ok(_) => panic!("unsupported protocol version was accepted"),
        }
        unsupported.assert_not_launched("unsupported protocol version");

        let traversal = PackageFixture::new();
        traversal.write_manifest(supported, "../sidecar");

        match check_extension(&traversal.args()) {
            Err(CheckError::Package(ExternalPackageError::ExecutableTraversal)) => {}
            Err(_) => panic!("executable traversal was reclassified"),
            Ok(_) => panic!("executable traversal was accepted"),
        }
        traversal.assert_not_launched("executable traversal");
    }
}
