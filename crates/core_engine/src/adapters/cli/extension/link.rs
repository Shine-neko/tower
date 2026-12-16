use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use extension_protocol::ExtensionManifest;

use crate::adapters::config::links::{
    RecordLinkError, RecordLinkOutcome, RecordLinkTransactionError,
};
use crate::adapters::config::{self, TowerConfig};
use crate::adapters::extension::discovery::{
    Shadow, decide_shadowing, load_linked_package, read_manifests_from_dir,
};
use crate::adapters::extension::package::load_external_package;
use crate::adapters::extension::{ExternalPackageError, ManifestLoadError};
use crate::adapters::mcp::tool_catalog::public_extension_tool_name;

use super::LinkArgs;

#[derive(Debug, Eq, PartialEq)]
pub struct LinkOutcome {
    pub disposition: LinkDisposition,
}

#[derive(Debug, Eq, PartialEq)]
pub enum LinkDisposition {
    Unchanged,
    Committed,
    CommittedWithDurabilityWarning,
}

#[derive(Debug)]
pub enum LinkError {
    Workspace,
    Package(ExternalPackageError),
    IdentityConflict { name: String },
    ToolConflict { name: String },
    Persist(RecordLinkError),
}

trait LinkPersistence: Sync {
    fn record_link(
        &self,
        workspace_root: &Path,
        package_root: &Path,
        validate: &mut dyn FnMut(&TowerConfig) -> Result<(), LinkError>,
    ) -> Result<RecordLinkOutcome, LinkError>;
}

struct RealLinkPersistence;

impl LinkPersistence for RealLinkPersistence {
    fn record_link(
        &self,
        workspace_root: &Path,
        package_root: &Path,
        validate: &mut dyn FnMut(&TowerConfig) -> Result<(), LinkError>,
    ) -> Result<RecordLinkOutcome, LinkError> {
        crate::adapters::config::links::record_link_validated(
            workspace_root,
            package_root,
            validate,
        )
        .map_err(|error| match error {
            RecordLinkTransactionError::Validation(error) => error,
            RecordLinkTransactionError::Persist(error) => LinkError::Persist(error),
        })
    }
}

struct LinkDependencies<'a> {
    // Kept at the handler boundary so tests do not inherit process-global XDG
    // discovery state. Production supplies the real global directory below.
    global_extensions_dir: Option<PathBuf>,
    persistence: &'a dyn LinkPersistence,
}

pub fn link_extension(args: &LinkArgs) -> Result<LinkOutcome, LinkError> {
    link_extension_with_dependencies(
        args,
        LinkDependencies {
            global_extensions_dir: crate::adapters::extension::global_extensions_dir(),
            persistence: &RealLinkPersistence,
        },
    )
}

fn link_extension_with_dependencies(
    args: &LinkArgs,
    dependencies: LinkDependencies<'_>,
) -> Result<LinkOutcome, LinkError> {
    let config = validate_workspace(&args.workspace)?;
    let package = load_external_package(&args.package).map_err(LinkError::Package)?;

    let installed = installed_winners(
        dependencies.global_extensions_dir.as_deref(),
        &args.workspace,
    );
    let mut winners = installed.clone();
    admit_existing_links(&mut winners, &config, package.canonical_root.as_path());
    reject_conflicts(&package.manifest, &winners)?;

    let mut validate = |fresh_config: &TowerConfig| {
        let mut winners = installed.clone();
        admit_existing_links(&mut winners, fresh_config, package.canonical_root.as_path());
        reject_conflicts(&package.manifest, &winners)
    };

    let disposition = match dependencies.persistence.record_link(
        &args.workspace,
        &package.canonical_root,
        &mut validate,
    )? {
        RecordLinkOutcome::Unchanged => LinkDisposition::Unchanged,
        RecordLinkOutcome::Committed => LinkDisposition::Committed,
        RecordLinkOutcome::CommittedWithDurabilityWarning { .. } => {
            LinkDisposition::CommittedWithDurabilityWarning
        }
    };
    Ok(LinkOutcome { disposition })
}

fn validate_workspace(workspace_root: &Path) -> Result<TowerConfig, LinkError> {
    let workspace_metadata =
        fs::symlink_metadata(workspace_root).map_err(|_| LinkError::Workspace)?;
    if !workspace_metadata.is_dir() || workspace_metadata.file_type().is_symlink() {
        return Err(LinkError::Workspace);
    }

    let tower_dir = workspace_root.join(".tower");
    let tower_metadata = fs::symlink_metadata(&tower_dir).map_err(|_| LinkError::Workspace)?;
    if !tower_metadata.is_dir() || tower_metadata.file_type().is_symlink() {
        return Err(LinkError::Workspace);
    }

    let config_path = tower_dir.join("config.toml");
    match fs::symlink_metadata(config_path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {}
        Ok(_) => return Err(LinkError::Workspace),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return Err(LinkError::Workspace),
    }

    config::load_with_user(workspace_root, None).map_err(|_| LinkError::Workspace)
}

fn installed_winners(
    global_extensions_dir: Option<&Path>,
    workspace_root: &Path,
) -> Vec<ExtensionManifest> {
    let mut directories = Vec::with_capacity(2);
    if let Some(global) = global_extensions_dir {
        directories.push(global.to_path_buf());
    }
    directories.push(workspace_root.join(".tower/extensions"));

    let mut entries = Vec::new();
    let mut errors: Vec<(PathBuf, ManifestLoadError)> = Vec::new();
    for (scope, directory) in directories.iter().enumerate() {
        for (_, manifest) in read_manifests_from_dir(directory, &mut errors) {
            entries.push((scope, manifest));
        }
    }

    let shadow_input = entries
        .iter()
        .map(|(scope, manifest)| (*scope, manifest.name.clone()))
        .collect::<Vec<_>>();
    entries
        .into_iter()
        .zip(decide_shadowing(&shadow_input))
        .filter_map(|((_, manifest), decision)| (decision == Shadow::Keep).then_some(manifest))
        .collect()
}

fn admit_existing_links(
    winners: &mut Vec<ExtensionManifest>,
    config: &TowerConfig,
    proposed_root: &Path,
) {
    for linked_root in &config.extensions.linked {
        let Ok(linked) = load_linked_package(linked_root) else {
            continue;
        };
        if linked.canonical_root == proposed_root
            || reject_conflicts(&linked.manifest, winners).is_err()
        {
            continue;
        }
        winners.push(linked.manifest);
    }
}

fn reject_conflicts(
    candidate: &ExtensionManifest,
    winners: &[ExtensionManifest],
) -> Result<(), LinkError> {
    if winners.iter().any(|winner| winner.name == candidate.name) {
        return Err(LinkError::IdentityConflict {
            name: candidate.name.clone(),
        });
    }

    let occupied_tools = winners
        .iter()
        .flat_map(|winner| {
            winner
                .tools
                .iter()
                .map(|tool| public_extension_tool_name(&winner.name, &tool.name))
        })
        .collect::<HashSet<_>>();
    for tool in &candidate.tools {
        let name = public_extension_tool_name(&candidate.name, &tool.name);
        if occupied_tools.contains(&name) {
            return Err(LinkError::ToolConflict { name });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::fmt::Write as _;
    use std::fs;
    use std::io::ErrorKind;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::os::unix::net::UnixListener;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use clap::Parser;
    use tempfile::{TempDir, tempdir};

    use crate::adapters::cli::extension::ExtensionCommand;
    use crate::adapters::cli::{Cli, Command};
    use crate::adapters::config;
    use crate::adapters::config::links::DurabilityOperation;

    use super::*;

    struct FailingPersistence;

    impl LinkPersistence for FailingPersistence {
        fn record_link(
            &self,
            _workspace_root: &Path,
            _package_root: &Path,
            _validate: &mut dyn FnMut(&TowerConfig) -> Result<(), LinkError>,
        ) -> Result<RecordLinkOutcome, LinkError> {
            Err(LinkError::Persist(RecordLinkError::StageCreate {
                source: std::io::Error::from(ErrorKind::PermissionDenied),
            }))
        }
    }

    struct WarningPersistence;

    impl LinkPersistence for WarningPersistence {
        fn record_link(
            &self,
            _workspace_root: &Path,
            _package_root: &Path,
            _validate: &mut dyn FnMut(&TowerConfig) -> Result<(), LinkError>,
        ) -> Result<RecordLinkOutcome, LinkError> {
            Ok(RecordLinkOutcome::CommittedWithDurabilityWarning {
                operation: DurabilityOperation::SyncParentDirectory,
                error_kind: ErrorKind::Other,
            })
        }
    }

    struct BarrierPersistence {
        gate: Barrier,
    }

    impl LinkPersistence for BarrierPersistence {
        fn record_link(
            &self,
            workspace_root: &Path,
            package_root: &Path,
            validate: &mut dyn FnMut(&TowerConfig) -> Result<(), LinkError>,
        ) -> Result<RecordLinkOutcome, LinkError> {
            self.gate.wait();
            crate::adapters::config::links::record_link_validated(
                workspace_root,
                package_root,
                validate,
            )
            .map_err(|error| match error {
                RecordLinkTransactionError::Validation(error) => error,
                RecordLinkTransactionError::Persist(error) => LinkError::Persist(error),
            })
        }
    }

    fn link_with_dependencies(
        args: &LinkArgs,
        global_extensions_dir: Option<PathBuf>,
        persistence: &dyn LinkPersistence,
    ) -> Result<LinkOutcome, LinkError> {
        link_extension_with_dependencies(
            args,
            LinkDependencies {
                global_extensions_dir,
                persistence,
            },
        )
    }

    struct PackageFixture {
        _temp: TempDir,
        root: PathBuf,
        executable: PathBuf,
    }

    impl PackageFixture {
        fn new(name: &str, tools: &[&str]) -> Self {
            let temp = tempdir().expect("create package fixture");
            let root = temp.path().join("package");
            let executable = root.join("sidecar");
            fs::create_dir(&root).expect("create package root");
            fs::write(&executable, b"#!/bin/sh\nexit 0\n").expect("write package executable");
            let mut permissions = fs::metadata(&executable)
                .expect("read executable metadata")
                .permissions();
            permissions.set_mode(0o755);
            fs::set_permissions(&executable, permissions).expect("make package executable");
            write_manifest(&root, name, tools);
            Self {
                _temp: temp,
                root,
                executable,
            }
        }
    }

    fn write_manifest(root: &Path, name: &str, tools: &[&str]) {
        fs::create_dir_all(root).expect("create manifest root");
        let mut manifest = format!(
            "protocol_version = 1\nname = {name:?}\nversion = \"1.0.0\"\ncommand = [\"sidecar\"]\nactivation = \"lazy\"\n"
        );
        for tool in tools {
            write!(
                manifest,
                "\n[[tools]]\nname = {tool:?}\ndescription = \"fixture tool\"\nschema_json = \"{{}}\"\n"
            )
            .expect("render manifest");
        }
        fs::write(root.join("extension.toml"), manifest).expect("write package manifest");
    }

    fn workspace_with_config(config_bytes: &[u8]) -> (TempDir, PathBuf) {
        let temp = tempdir().expect("create workspace fixture");
        let workspace = temp.path().join("workspace");
        fs::create_dir_all(workspace.join(".tower")).expect("create tower directory");
        fs::write(workspace.join(".tower/config.toml"), config_bytes)
            .expect("write workspace config");
        (temp, workspace)
    }

    fn args(package: &Path, workspace: &Path) -> LinkArgs {
        LinkArgs {
            package: package.to_owned(),
            workspace: workspace.to_owned(),
        }
    }

    fn linked_config(roots: &[&Path], disabled: &[&str]) -> Vec<u8> {
        let linked = roots
            .iter()
            .map(|root| format!("{:?}", root.to_string_lossy()))
            .collect::<Vec<_>>()
            .join(", ");
        let disabled = disabled
            .iter()
            .map(|name| format!("{name:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "# preserve exactly\n[daemon]\nidle_timeout_secs = 41\n[extensions]\nlinked = [{linked}]\ndisabled = [{disabled}]\n"
        )
        .into_bytes()
    }

    fn assert_config_unchanged(workspace: &Path, expected: &[u8]) {
        assert_eq!(
            fs::read(workspace.join(".tower/config.toml")).expect("read preserved config"),
            expected
        );
    }

    #[test]
    fn link_records_a_canonical_external_package_reference() {
        let package = PackageFixture::new("weather", &["forecast"]);
        let workspace = tempdir().expect("create workspace");
        fs::create_dir(workspace.path().join(".tower")).expect("create tower directory");
        let daemon_socket = workspace.path().join(".tower/daemon.sock");
        let daemon_listener = UnixListener::bind(&daemon_socket).expect("bind daemon observer");
        daemon_listener
            .set_nonblocking(true)
            .expect("make daemon observer nonblocking");

        let cli = Cli::try_parse_from([
            OsString::from("tower"),
            OsString::from("extension"),
            OsString::from("link"),
            package.root.as_os_str().to_owned(),
            OsString::from("--workspace-dir"),
            workspace.path().as_os_str().to_owned(),
        ])
        .expect("parse exact extension link syntax");
        match cli.command {
            Some(Command::Extension(extension)) => match extension.command {
                ExtensionCommand::Link(parsed) => {
                    assert_eq!(parsed, args(&package.root, workspace.path()));
                }
                other => panic!("unexpected extension command: {other:?}"),
            },
            other => panic!("unexpected top-level command: {other:?}"),
        }

        let outcome = link_with_dependencies(
            &args(&package.root, workspace.path()),
            None,
            &RealLinkPersistence,
        )
        .expect("link valid external package");

        assert_eq!(outcome.disposition, LinkDisposition::Committed);
        assert_eq!(
            config::load_with_user(workspace.path(), None)
                .expect("load linked workspace config")
                .extensions
                .linked,
            [package.root.canonicalize().expect("canonical package root")]
        );
        assert!(
            !workspace.path().join(".tower/extensions").exists(),
            "linking must persist a reference without copying the package"
        );
        assert!(package.executable.is_file());
        assert!(
            matches!(daemon_listener.accept(), Err(error) if error.kind() == ErrorKind::WouldBlock),
            "linking must not contact a running daemon or request a restart"
        );

        let warning_workspace = tempdir().expect("create warning workspace");
        fs::create_dir(warning_workspace.path().join(".tower"))
            .expect("create warning tower directory");
        assert_eq!(
            link_with_dependencies(
                &args(&package.root, warning_workspace.path()),
                None,
                &WarningPersistence,
            )
            .expect("a committed durability warning remains successful")
            .disposition,
            LinkDisposition::CommittedWithDurabilityWarning
        );
    }

    #[test]
    fn link_preserves_one_discovery_entry_for_the_same_package() {
        let package = PackageFixture::new("weather", &["forecast"]);
        let workspace = tempdir().expect("create workspace");
        fs::create_dir(workspace.path().join(".tower")).expect("create tower directory");
        let alias = package._temp.path().join("package-alias");
        symlink(&package.root, &alias).expect("create package root alias");

        for attempt in 0..10 {
            let selected_root = if attempt % 2 == 0 {
                &package.root
            } else {
                &alias
            };
            let outcome = link_with_dependencies(
                &args(selected_root, workspace.path()),
                None,
                &RealLinkPersistence,
            )
            .expect("equivalent links remain successful");
            assert_eq!(
                outcome.disposition,
                if attempt == 0 {
                    LinkDisposition::Committed
                } else {
                    LinkDisposition::Unchanged
                },
                "attempt {attempt}"
            );
        }

        assert_eq!(
            config::load_with_user(workspace.path(), None)
                .expect("load deduplicated links")
                .extensions
                .linked,
            [package.root.canonicalize().expect("canonical package root")]
        );
    }

    #[test]
    fn concurrent_links_recheck_identity_conflicts_under_the_writer_lock() {
        let package_a = PackageFixture::new("weather", &["forecast"]);
        let package_b = PackageFixture::new("weather", &["forecast"]);
        let workspace = tempdir().expect("create workspace");
        fs::create_dir(workspace.path().join(".tower")).expect("create tower directory");
        let persistence = Arc::new(BarrierPersistence {
            gate: Barrier::new(2),
        });
        let workspace_path = workspace.path().to_path_buf();
        let package_a_root = package_a.root.clone();
        let package_b_root = package_b.root.clone();

        let results = thread::scope(|scope| {
            let first = {
                let persistence = Arc::clone(&persistence);
                let workspace_path = workspace_path.clone();
                scope.spawn(move || {
                    link_with_dependencies(
                        &args(&package_a_root, &workspace_path),
                        None,
                        persistence.as_ref(),
                    )
                })
            };
            let second = {
                let persistence = Arc::clone(&persistence);
                let workspace_path = workspace_path.clone();
                scope.spawn(move || {
                    link_with_dependencies(
                        &args(&package_b_root, &workspace_path),
                        None,
                        persistence.as_ref(),
                    )
                })
            };
            [first.join().unwrap(), second.join().unwrap()]
        });

        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(
                    result,
                    Ok(LinkOutcome {
                        disposition: LinkDisposition::Committed
                    })
                ))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(LinkError::IdentityConflict { name }) if name == "weather"))
                .count(),
            1
        );
        assert_eq!(
            config::load_with_user(workspace.path(), None)
                .expect("load conflict-free links")
                .extensions
                .linked
                .len(),
            1
        );
    }

    #[test]
    fn configured_noncanonical_roots_do_not_reserve_identity_or_public_tools() {
        let same_identity = PackageFixture::new("a", &["other"]);
        let alias = same_identity._temp.path().join("alias");
        symlink(&same_identity.root, &alias).unwrap();
        let same_tool = PackageFixture::new("a_b", &["c"]);
        let dotted = same_tool._temp.path().join("./package");
        let original = linked_config(&[&alias, &dotted], &[]);
        let (_temp, workspace) = workspace_with_config(&original);

        let proposal = PackageFixture::new("a", &["b_c"]);
        let proposed_alias = proposal._temp.path().join("alias");
        symlink(&proposal.root, &proposed_alias).unwrap();
        let result = link_with_dependencies(
            &args(&proposed_alias, &workspace),
            None,
            &RealLinkPersistence,
        );
        assert_eq!(
            result
                .expect("only canonical configured roots reserve names")
                .disposition,
            LinkDisposition::Committed
        );
        assert_eq!(
            config::load_with_user(&workspace, None)
                .unwrap()
                .extensions
                .linked,
            [alias, dotted, proposal.root.canonicalize().unwrap()]
        );
    }

    #[test]
    fn public_tool_collision_loser_does_not_reserve_its_identity() {
        let first = PackageFixture::new("a_b", &["c"]);
        let second = PackageFixture::new("a", &["b_c"]);
        let proposal = PackageFixture::new("a", &["safe"]);
        let original = linked_config(&[&first.root, &second.root], &[]);
        let (_temp, workspace) = workspace_with_config(&original);
        let result = link_with_dependencies(
            &args(&proposal.root, &workspace),
            None,
            &RealLinkPersistence,
        );
        assert_eq!(
            result.expect("second package lost tower_a_b_c").disposition,
            LinkDisposition::Committed
        );

        let reversed = linked_config(&[&second.root, &first.root], &[]);
        let (_temp, workspace) = workspace_with_config(&reversed);
        let result = link_with_dependencies(
            &args(&proposal.root, &workspace),
            None,
            &RealLinkPersistence,
        );
        assert!(matches!(result, Err(LinkError::IdentityConflict { name }) if name == "a"));
        assert_config_unchanged(&workspace, &reversed);
    }

    #[test]
    fn link_validation_failure_preserves_workspace_configuration() {
        let original = linked_config(&[], &[]);
        let valid = PackageFixture::new("candidate", &["search"]);

        let (_invalid_package_temp, invalid_package_workspace) = workspace_with_config(&original);
        let invalid_package = PackageFixture::new("invalid", &[]);
        fs::write(
            invalid_package.root.join("extension.toml"),
            b"name = \"invalid\"\nversion = \"1.0.0\"\ncommand = [\"sidecar\"]\n",
        )
        .expect("invalidate package manifest");
        assert!(matches!(
            link_with_dependencies(
                &args(&invalid_package.root, &invalid_package_workspace),
                None,
                &RealLinkPersistence,
            ),
            Err(LinkError::Package(
                ExternalPackageError::ProtocolVersionMissing
            ))
        ));
        assert_config_unchanged(&invalid_package_workspace, &original);

        let workspace_file = valid._temp.path().join("workspace-file");
        fs::write(&workspace_file, b"not a directory").expect("write invalid workspace root");
        assert!(matches!(
            link_with_dependencies(
                &args(&valid.root, &workspace_file),
                None,
                &RealLinkPersistence
            ),
            Err(LinkError::Workspace)
        ));

        let missing_tower_workspace = valid._temp.path().join("workspace-without-tower");
        fs::create_dir(&missing_tower_workspace).expect("create workspace without tower directory");
        assert!(matches!(
            link_with_dependencies(
                &args(&valid.root, &missing_tower_workspace),
                None,
                &RealLinkPersistence,
            ),
            Err(LinkError::Workspace)
        ));

        let symlinked_tower_workspace = valid._temp.path().join("workspace-with-symlinked-tower");
        let external_tower = valid._temp.path().join("external-tower");
        fs::create_dir(&symlinked_tower_workspace).expect("create symlinked tower workspace");
        fs::create_dir(&external_tower).expect("create external tower directory");
        symlink(&external_tower, symlinked_tower_workspace.join(".tower"))
            .expect("symlink tower directory");
        assert!(matches!(
            link_with_dependencies(
                &args(&valid.root, &symlinked_tower_workspace),
                None,
                &RealLinkPersistence,
            ),
            Err(LinkError::Workspace)
        ));

        let malformed = b"[extensions\nlinked = []\n";
        let (_malformed_temp, malformed_workspace) = workspace_with_config(malformed);
        assert!(matches!(
            link_with_dependencies(
                &args(&valid.root, &malformed_workspace),
                None,
                &RealLinkPersistence
            ),
            Err(LinkError::Workspace)
        ));
        assert_config_unchanged(&malformed_workspace, malformed);

        let (_identity_temp, identity_workspace) = workspace_with_config(&original);
        let installed_identity = identity_workspace.join(".tower/extensions/installed");
        write_manifest(&installed_identity, "candidate", &["search"]);
        assert!(matches!(
            link_with_dependencies(&args(&valid.root, &identity_workspace), None, &RealLinkPersistence),
            Err(LinkError::IdentityConflict { name }) if name == "candidate"
        ));
        assert_config_unchanged(&identity_workspace, &original);

        let disabled_bytes = linked_config(&[], &["candidate"]);
        let (_disabled_temp, disabled_workspace) = workspace_with_config(&disabled_bytes);
        write_manifest(
            &disabled_workspace.join(".tower/extensions/installed"),
            "candidate",
            &["search"],
        );
        assert!(matches!(
            link_with_dependencies(&args(&valid.root, &disabled_workspace), None, &RealLinkPersistence),
            Err(LinkError::IdentityConflict { name }) if name == "candidate"
        ));
        assert_config_unchanged(&disabled_workspace, &disabled_bytes);

        let ambiguous = PackageFixture::new("a", &["b_c"]);
        let (_tool_temp, tool_workspace) = workspace_with_config(&original);
        write_manifest(
            &tool_workspace.join(".tower/extensions/installed"),
            "a_b",
            &["c"],
        );
        assert!(matches!(
            link_with_dependencies(&args(&ambiguous.root, &tool_workspace), None, &RealLinkPersistence),
            Err(LinkError::ToolConflict { name }) if name == "tower_a_b_c"
        ));
        assert_config_unchanged(&tool_workspace, &original);

        let shortened = PackageFixture::new("semantic_context", &["semantic_search"]);
        let (_shortened_temp, shortened_workspace) = workspace_with_config(&original);
        write_manifest(
            &shortened_workspace.join(".tower/extensions/installed"),
            "semantic",
            &["search"],
        );
        assert!(matches!(
            link_with_dependencies(&args(&shortened.root, &shortened_workspace), None, &RealLinkPersistence),
            Err(LinkError::ToolConflict { name }) if name == "tower_semantic_search"
        ));
        assert_config_unchanged(&shortened_workspace, &original);

        let existing = PackageFixture::new("candidate", &["other"]);
        let existing_bytes = linked_config(&[&existing.root], &[]);
        let (_linked_temp, linked_workspace) = workspace_with_config(&existing_bytes);
        assert!(matches!(
            link_with_dependencies(&args(&valid.root, &linked_workspace), None, &RealLinkPersistence),
            Err(LinkError::IdentityConflict { name }) if name == "candidate"
        ));
        assert_config_unchanged(&linked_workspace, &existing_bytes);

        let linked_tool = PackageFixture::new("a_b", &["c"]);
        let linked_tool_bytes = linked_config(&[&linked_tool.root], &[]);
        let (_linked_tool_temp, linked_tool_workspace) = workspace_with_config(&linked_tool_bytes);
        assert!(matches!(
            link_with_dependencies(&args(&ambiguous.root, &linked_tool_workspace), None, &RealLinkPersistence),
            Err(LinkError::ToolConflict { name }) if name == "tower_a_b_c"
        ));
        assert_config_unchanged(&linked_tool_workspace, &linked_tool_bytes);

        let distinct = PackageFixture::new("other", &["search"]);
        let (_distinct_temp, distinct_workspace) = workspace_with_config(&original);
        write_manifest(
            &distinct_workspace.join(".tower/extensions/installed"),
            "candidate",
            &["search"],
        );
        assert_eq!(
            link_with_dependencies(
                &args(&distinct.root, &distinct_workspace),
                None,
                &RealLinkPersistence
            )
            .expect("equal local tool names have distinct public names")
            .disposition,
            LinkDisposition::Committed
        );

        let loser_only_conflict = PackageFixture::new("a", &["b_c"]);
        let (_shadow_temp, shadow_workspace) = workspace_with_config(&original);
        write_manifest(
            &shadow_workspace.join(".tower/extensions/a-winner"),
            "a_b",
            &["safe"],
        );
        write_manifest(
            &shadow_workspace.join(".tower/extensions/z-loser"),
            "a_b",
            &["c"],
        );
        assert_eq!(
            link_with_dependencies(
                &args(&loser_only_conflict.root, &shadow_workspace),
                None,
                &RealLinkPersistence
            )
            .expect("shadowed installed losers do not reserve tools")
            .disposition,
            LinkDisposition::Committed
        );

        let linked_winner = PackageFixture::new("a_b", &["safe"]);
        let linked_loser = PackageFixture::new("a_b", &["c"]);
        let invalid_link = PackageFixture::new("invalid_link", &[]);
        fs::write(invalid_link.root.join("extension.toml"), b"not valid toml")
            .expect("invalidate linked package");
        let stale_link = linked_winner._temp.path().join("missing-package");
        let filtered_link_bytes = linked_config(
            &[
                &stale_link,
                &invalid_link.root,
                &linked_winner.root,
                &linked_loser.root,
            ],
            &[],
        );
        let (_filtered_temp, filtered_workspace) = workspace_with_config(&filtered_link_bytes);
        assert_eq!(
            link_with_dependencies(
                &args(&loser_only_conflict.root, &filtered_workspace),
                None,
                &RealLinkPersistence
            )
            .expect("stale, invalid, and shadowed linked entries are skipped in array order")
            .disposition,
            LinkDisposition::Committed
        );

        let writer_bytes = linked_config(&[], &[]);
        let (_writer_temp, writer_workspace) = workspace_with_config(&writer_bytes);
        let writer_result = link_with_dependencies(
            &args(&valid.root, &writer_workspace),
            None,
            &FailingPersistence,
        );
        assert!(matches!(
            writer_result,
            Err(LinkError::Persist(RecordLinkError::StageCreate { source }))
                if source.kind() == std::io::ErrorKind::PermissionDenied
        ));
        assert_config_unchanged(&writer_workspace, &writer_bytes);

        let global_extensions = valid._temp.path().join("global-extensions");
        let (_precedence_temp, precedence_workspace) = workspace_with_config(&original);
        write_manifest(
            &global_extensions.join("global-provider"),
            "provider",
            &["search"],
        );
        write_manifest(
            &precedence_workspace.join(".tower/extensions/local-provider"),
            "provider",
            &["local_search"],
        );
        assert_eq!(
            link_with_dependencies(
                &args(&valid.root, &precedence_workspace),
                Some(global_extensions),
                &RealLinkPersistence,
            )
            .expect("a workspace manifest shadows its global predecessor"),
            LinkOutcome {
                disposition: LinkDisposition::Committed
            }
        );
    }
}
