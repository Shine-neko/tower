//! Binary CLI surface (clap, derive).
//!
//! Lives in `adapters/` (infrastructure): it parses process arguments and
//! resolves filesystem paths. The `domain/` crate never imports it.
#![forbid(unsafe_code)]

use std::path::PathBuf;

use clap::{Parser, Subcommand};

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
