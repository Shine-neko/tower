//! Binary CLI surface (clap, derive).
//!
//! Lives in `adapters/` (infrastructure): it parses process arguments and
//! resolves filesystem paths. The `domain/` crate never imports it.
#![forbid(unsafe_code)]

use std::io;
use std::path::{Component, Path, PathBuf};

use clap::{Args, Parser, Subcommand};

use crate::domain::ExtensionId;

pub mod extension;

/// `tower` command-line interface.
#[derive(Debug, Parser)]
#[command(name = "tower", version, about = "Tower core engine", long_about = None)]
pub struct Cli {
    #[command(flatten)]
    pub global_opts: GlobalOpts,

    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Flags valid on every subcommand. Workspace resolution stays homogeneous.
#[derive(Debug, clap::Args)]
pub struct GlobalOpts {
    /// Workspace root (required for `extension link`, otherwise `$TOWER_WORKSPACE` or cwd).
    #[arg(
        id = "--workspace-dir",
        long = "workspace-dir",
        global = true,
        value_name = "PATH"
    )]
    pub workspace_dir: Option<PathBuf>,

    /// Extension search dir. Overrides `$TOWER_EXTENSIONS_DIR`.
    #[arg(long, global = true, value_name = "PATH")]
    pub extensions_dir: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Develop Tower extensions outside the engine workspace.
    Extension(extension::ExtensionArgs),
    /// Run an MCP stdio client: connect-or-spawn the daemon and relay stdio.
    Mcp,
    /// Run the daemon in the foreground (auto-spawn target; systemd-friendly).
    Daemon {
        /// Set by the auto-spawn path: detach into a new session (setsid).
        #[arg(long, hide = true)]
        detach: bool,
    },
    /// Scaffold Tower files, then synchronize guidance (AGENTS.md before CLAUDE.md).
    /// Use `tower init --sync-instructions` to refresh guidance only or recover.
    Init {
        /// Synchronize instruction guidance without creating config or ignore files.
        #[arg(long)]
        sync_instructions: bool,
    },
    /// Print the running daemon's status snapshot.
    Status {
        /// Print the full snapshot as JSON (including per-extension states).
        #[arg(long)]
        json: bool,
    },
    /// Ask the running daemon to shut down.
    Shutdown,
}

#[derive(Args, Clone, Debug, Eq, PartialEq)]
pub struct WatchExtensionArgs {
    /// Extension manifest name to rebuild.
    #[arg(value_name = "NAME")]
    pub extension: String,
    /// Extension source directory containing extension.toml.
    #[arg(value_name = "PATH")]
    pub source: PathBuf,
    /// Deterministic build output destination; it need not exist yet.
    #[arg(long, value_name = "PATH")]
    pub artifact: PathBuf,
    /// Repeatable source path or directory that triggers a rebuild.
    #[arg(long, value_name = "PATH")]
    pub watch: Vec<PathBuf>,
    /// Direct argv passed to the build process after `--`; no shell is used.
    #[arg(last = true, required = true, value_name = "BUILD_ARG")]
    pub build: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidatedWatchExtensionArgs {
    pub extension: ExtensionId,
    pub workspace_root: PathBuf,
    pub source_root: PathBuf,
    pub manifest: PathBuf,
    pub artifact: PathBuf,
    pub watch_inputs: Vec<PathBuf>,
    pub build_argv: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WatchExtensionInputError {
    MissingWorkspace,
    MissingExtension,
    MissingBuildArgv,
    MissingArtifact,
    MissingManifest,
    MissingWatchInput { index: usize },
    Inaccessible { argument: &'static str },
    ParentDir { argument: &'static str },
    OutsideWorkspace { argument: &'static str },
    SymlinkEscape { argument: &'static str },
}

pub fn validate_watch_extension_args(
    opts: &GlobalOpts,
    args: WatchExtensionArgs,
) -> Result<ValidatedWatchExtensionArgs, WatchExtensionInputError> {
    if args.extension.trim().is_empty() {
        return Err(WatchExtensionInputError::MissingExtension);
    }
    if args.build.is_empty() {
        return Err(WatchExtensionInputError::MissingBuildArgv);
    }
    if args.artifact.as_os_str().is_empty() {
        return Err(WatchExtensionInputError::MissingArtifact);
    }
    for (argument, path) in [
        ("source", args.source.as_path()),
        ("artifact", args.artifact.as_path()),
    ] {
        reject_parent_components(path, argument)?;
    }
    for path in &args.watch {
        reject_parent_components(path, "watch")?;
    }

    let workspace_input = absolute_path(&resolve_workspace_root(opts)).map_err(|_| {
        WatchExtensionInputError::Inaccessible {
            argument: "workspace",
        }
    })?;
    let workspace_root = match std::fs::canonicalize(&workspace_input) {
        Ok(path) if path.is_dir() => path,
        Ok(_) => return Err(WatchExtensionInputError::MissingWorkspace),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(WatchExtensionInputError::MissingWorkspace);
        }
        Err(_) => {
            return Err(WatchExtensionInputError::Inaccessible {
                argument: "workspace",
            });
        }
    };

    let source = resolve_watch_path(&workspace_root, &args.source);
    let source_root = canonicalize_required(
        &source,
        &workspace_root,
        "source",
        WatchExtensionInputError::Inaccessible { argument: "source" },
    )?;
    let manifest_path = source_root.join("extension.toml");
    let manifest = match std::fs::canonicalize(&manifest_path) {
        Ok(path) if path.starts_with(&workspace_root) => path,
        Ok(_) => {
            return Err(WatchExtensionInputError::SymlinkEscape { argument: "source" });
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(WatchExtensionInputError::MissingManifest);
        }
        Err(_) => {
            return Err(WatchExtensionInputError::Inaccessible { argument: "source" });
        }
    };

    let mut watch_inputs = Vec::with_capacity(args.watch.len());
    for (index, watch) in args.watch.iter().enumerate() {
        let watch = resolve_watch_path(&workspace_root, watch);
        watch_inputs.push(canonicalize_required(
            &watch,
            &workspace_root,
            "watch",
            WatchExtensionInputError::MissingWatchInput { index },
        )?);
    }

    let artifact = resolve_watch_path(&workspace_root, &args.artifact);
    validate_artifact_destination(&artifact, &workspace_root)?;

    Ok(ValidatedWatchExtensionArgs {
        extension: ExtensionId::new(args.extension),
        workspace_root,
        source_root,
        manifest,
        artifact,
        watch_inputs,
        build_argv: args.build,
    })
}

fn reject_parent_components(
    path: &Path,
    argument: &'static str,
) -> Result<(), WatchExtensionInputError> {
    if path
        .components()
        .any(|component| component == Component::ParentDir)
    {
        return Err(WatchExtensionInputError::ParentDir { argument });
    }
    Ok(())
}

fn absolute_path(path: &Path) -> io::Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn resolve_watch_path(workspace_root: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        workspace_root.join(path)
    }
}

fn canonicalize_required(
    path: &Path,
    workspace_root: &Path,
    argument: &'static str,
    missing: WatchExtensionInputError,
) -> Result<PathBuf, WatchExtensionInputError> {
    if !path.starts_with(workspace_root) {
        return Err(WatchExtensionInputError::OutsideWorkspace { argument });
    }
    match std::fs::canonicalize(path) {
        Ok(canonical) if canonical.starts_with(workspace_root) => Ok(canonical),
        Ok(_) => Err(WatchExtensionInputError::SymlinkEscape { argument }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Err(missing),
        Err(_) => Err(WatchExtensionInputError::Inaccessible { argument }),
    }
}

fn validate_artifact_destination(
    artifact: &Path,
    workspace_root: &Path,
) -> Result<(), WatchExtensionInputError> {
    if !artifact.starts_with(workspace_root) {
        return Err(WatchExtensionInputError::OutsideWorkspace {
            argument: "artifact",
        });
    }

    let mut existing = artifact;
    loop {
        match std::fs::symlink_metadata(existing) {
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                existing = existing
                    .parent()
                    .ok_or(WatchExtensionInputError::OutsideWorkspace {
                        argument: "artifact",
                    })?;
            }
            Err(_) => {
                return Err(WatchExtensionInputError::Inaccessible {
                    argument: "artifact",
                });
            }
        }
    }

    let canonical =
        std::fs::canonicalize(existing).map_err(|_| WatchExtensionInputError::Inaccessible {
            argument: "artifact",
        })?;
    if !canonical.starts_with(workspace_root) {
        return Err(WatchExtensionInputError::SymlinkEscape {
            argument: "artifact",
        });
    }
    Ok(())
}

/// Resolve the workspace root: `--workspace-dir` > `$TOWER_WORKSPACE` > cwd.
#[must_use]
pub fn resolve_workspace_root(opts: &GlobalOpts) -> PathBuf {
    if let Some(p) = &opts.workspace_dir {
        return p.clone();
    }
    if let Ok(val) = std::env::var("TOWER_WORKSPACE")
        && !val.is_empty()
    {
        return PathBuf::from(val);
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

/// Resolve the `--extensions-dir` override as a string, if present.
/// Falls back (in the caller) to `$TOWER_EXTENSIONS_DIR` then the XDG default.
#[must_use]
pub fn resolve_extensions_dir_arg(opts: &GlobalOpts) -> Option<String> {
    opts.extensions_dir
        .as_ref()
        .map(|p| p.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn init_command_parses_sync_mode_and_rejects_invalid_placement() {
        let plain = Cli::try_parse_from(["tower", "init"]).expect("plain init parses");
        assert!(matches!(
            plain.command,
            Some(Command::Init {
                sync_instructions: false
            })
        ));

        let sync = Cli::try_parse_from([
            "tower",
            "--workspace-dir",
            "/workspace-before",
            "init",
            "--sync-instructions",
        ])
        .expect("sync-only init parses");
        assert_eq!(
            sync.global_opts.workspace_dir,
            Some(PathBuf::from("/workspace-before"))
        );
        assert!(matches!(
            sync.command,
            Some(Command::Init {
                sync_instructions: true
            })
        ));

        let trailing_global =
            Cli::try_parse_from(["tower", "init", "--workspace-dir", "/workspace-after"])
                .expect("global workspace option parses after init");
        assert_eq!(
            trailing_global.global_opts.workspace_dir,
            Some(PathBuf::from("/workspace-after"))
        );
        assert!(matches!(
            trailing_global.command,
            Some(Command::Init {
                sync_instructions: false
            })
        ));

        let misplaced = Cli::try_parse_from(["tower", "--sync-instructions", "init"])
            .expect_err("init-only flag is rejected at top level");
        assert_eq!(misplaced.kind(), clap::error::ErrorKind::UnknownArgument);
    }
}
