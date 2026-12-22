use std::path::PathBuf;

use clap::{Args, Subcommand};

mod check;
mod link;
mod new;
mod templates;

pub use check::{CheckError, CheckOutcome, check_extension};
pub use link::{LinkDisposition, LinkError, LinkOutcome, link_extension};
pub use new::{ScaffoldError, ScaffoldOutcome, ScaffoldRequest, scaffold_extension};

const BUILD_HINT: &str = "After `new`, run `cargo build` in the project directory before checking or linking the extension.";

#[derive(Args, Debug)]
#[command(after_help = BUILD_HINT)]
pub struct ExtensionArgs {
    #[command(subcommand)]
    pub command: ExtensionCommand,
}

#[derive(Debug, Subcommand)]
pub enum ExtensionCommand {
    /// Generate an independently buildable extension project.
    #[command(
        after_help = "In the new project directory, run `cargo build` and then `tower extension check .`."
    )]
    New(NewArgs),
    /// Validate an extension package without launching it.
    #[command(
        after_help = "The executable declared in extension.toml must already exist. For a generated project, run `cargo build` in its directory first."
    )]
    Check(CheckArgs),
    /// Link an external extension package to a Tower workspace.
    #[command(after_help = BUILD_HINT, override_usage = "tower extension link [OPTIONS] <PATH> --workspace-dir <PATH>")]
    Link(LinkArgs),
    /// Watch a development extension and rebuild it from direct argv input.
    Watch(super::WatchExtensionArgs),
}

#[derive(Args, Clone, Debug, Eq, PartialEq)]
pub struct CheckArgs {
    /// Path to the package directory containing extension.toml.
    #[arg(value_name = "PATH")]
    pub package: PathBuf,
}

#[derive(Args, Clone, Debug, Eq, PartialEq)]
pub struct LinkArgs {
    /// Path to the package directory containing extension.toml.
    #[arg(value_name = "PATH")]
    pub package: PathBuf,
    #[arg(from_global, id = "--workspace-dir")]
    pub workspace: PathBuf,
}

#[derive(Args, Clone, Debug, Eq, PartialEq)]
pub struct NewArgs {
    /// Rust package name for the new extension.
    pub name: String,
    /// Path to a new or empty project directory.
    #[arg(value_name = "PATH")]
    pub destination: PathBuf,
}

pub fn new_request(args: NewArgs) -> ScaffoldRequest {
    ScaffoldRequest {
        name: args.name,
        destination: args.destination,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extension_new_arguments_map_exactly_to_scaffold_request() {
        let args = NewArgs {
            name: "tower-weather".to_owned(),
            destination: PathBuf::from("external/extensions/weather-service"),
        };

        let request = new_request(args.clone());

        assert_eq!(request.name, args.name);
        assert_eq!(request.destination, args.destination);
    }
}
