//! Unit tests for the clap CLI surface (Task 1).
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as ProcessCommand, Output};

use clap::{CommandFactory, Parser};
use core_engine::adapters::cli::extension::ExtensionCommand;
use core_engine::adapters::cli::{
    Cli, Command, GlobalOpts, ValidatedWatchExtensionArgs, WatchExtensionArgs,
    WatchExtensionInputError, resolve_workspace_root, validate_watch_extension_args,
};
use core_engine::adapters::mcp::native_tools::NativeToolRegistry;
use extension_protocol::ExtensionManifest;

#[path = "support/process_binary.rs"]
mod process_binary;
use process_binary::selected_binary;

fn parse(args: &[&str]) -> Cli {
    Cli::try_parse_from(args).expect("args parse")
}

#[derive(Debug, Default, Eq, PartialEq)]
struct WatchEffectProbe {
    watcher: usize,
    process: usize,
    stage: usize,
    daemon: usize,
}

fn validate_before_watch_effects(
    opts: &GlobalOpts,
    args: WatchExtensionArgs,
    probe: &mut WatchEffectProbe,
) -> Result<ValidatedWatchExtensionArgs, WatchExtensionInputError> {
    let validated = validate_watch_extension_args(opts, args)?;
    probe.watcher += 1;
    probe.process += 1;
    probe.stage += 1;
    probe.daemon += 1;
    Ok(validated)
}

fn watch_extension_fixture() -> (tempfile::TempDir, GlobalOpts, WatchExtensionArgs) {
    let workspace = tempfile::tempdir().unwrap();
    let source = workspace.path().join("extensions/formatter");
    std::fs::create_dir_all(source.join("src")).unwrap();
    std::fs::write(source.join("extension.toml"), "name = \"formatter\"\n").unwrap();
    std::fs::write(source.join("src/lib.rs"), "pub fn format() {}\n").unwrap();
    let opts = GlobalOpts {
        workspace_dir: Some(workspace.path().to_path_buf()),
        extensions_dir: None,
    };
    let args = WatchExtensionArgs {
        extension: "formatter".to_owned(),
        source: source.clone(),
        artifact: workspace.path().join("target/debug/formatter_extension"),
        watch: vec![source.join("src/lib.rs")],
        build: vec![
            "cargo".to_owned(),
            "build".to_owned(),
            "--package".to_owned(),
            "formatter_extension".to_owned(),
        ],
    };
    (workspace, opts, args)
}

fn run_init(workspace: &Path) -> Output {
    instruction_init_command(workspace, "TOWER_PRODUCTION_BIN", false)
        .output()
        .expect("run tower init")
}

fn instruction_init_command(workspace: &Path, selector: &str, sync_only: bool) -> ProcessCommand {
    let mut command = ProcessCommand::new(selected_binary(selector));
    command
        .arg("init")
        .arg("--workspace-dir")
        .arg(workspace)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", workspace)
        .env("XDG_CONFIG_HOME", workspace.join("xdg-config"))
        .env("XDG_DATA_HOME", workspace.join("xdg-data"))
        .env("TOWER_EXTENSIONS_DIR", workspace.join("extensions"));
    if sync_only {
        command.arg("--sync-instructions");
    }
    command
}

fn run_daemon(workspace: &Path) -> Output {
    ProcessCommand::new(env!("CARGO_BIN_EXE_tower"))
        .arg("daemon")
        .arg("--workspace-dir")
        .arg(workspace)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("HOME", workspace)
        .output()
        .expect("run tower daemon")
}

fn generated_files(root: &Path) -> Vec<PathBuf> {
    fn visit(root: &Path, current: &Path, files: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(current).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(root, &path, files);
            } else {
                files.push(path.strip_prefix(root).unwrap().to_path_buf());
            }
        }
    }

    let mut files = Vec::new();
    visit(root, root, &mut files);
    files.sort();
    files
}

const START_MARKER: &str = "<!-- tower:mcp:start -->";
const END_MARKER: &str = "<!-- tower:mcp:end -->";

fn native_tool_rows() -> Vec<(String, String)> {
    let mut rows = NativeToolRegistry::descriptions()
        .into_iter()
        .map(|tool| (tool.name, tool.description))
        .collect::<Vec<_>>();
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    rows
}

fn manifest_tool_rows(name: &str, manifest_toml: &str) -> Vec<(String, String)> {
    let manifest = toml::from_str::<ExtensionManifest>(manifest_toml).unwrap();
    manifest
        .tools
        .into_iter()
        .map(|tool| (format!("tower_{name}_{}", tool.name), tool.description))
        .collect()
}

fn escape_markdown_cell(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}

fn unescape_markdown_cell(value: &str) -> String {
    let mut unescaped = String::new();
    let mut chars = value.chars();
    while let Some(character) = chars.next() {
        if character != '\\' {
            unescaped.push(character);
            continue;
        }
        match chars.next() {
            Some('\\') => unescaped.push('\\'),
            Some('|') => unescaped.push('|'),
            Some('r') => unescaped.push('\r'),
            Some('n') => unescaped.push('\n'),
            Some(other) => {
                unescaped.push('\\');
                unescaped.push(other);
            }
            None => unescaped.push('\\'),
        }
    }
    unescaped
}

fn expected_guidance_block(rows: &[(String, String)], newline: &str) -> String {
    let mut block = [
        START_MARKER,
        "## Tower MCP Usage",
        "",
        "Tower is a virtual file system for code search and symbol lookup. Use workspace-relative paths. Check the connected server's `tools/list` for additional tools.",
        "",
        "| Tool | Purpose |",
        "| --- | --- |",
    ]
    .join(newline);
    for (name, description) in rows {
        block.push_str(newline);
        block.push_str("| `");
        block.push_str(&escape_markdown_cell(name));
        block.push_str("` | ");
        block.push_str(&escape_markdown_cell(description));
        block.push_str(" |");
    }
    block.push_str(newline);
    block.push_str(END_MARKER);
    block
}

fn parse_guidance_rows(contents: &str) -> Vec<(String, String)> {
    assert_eq!(contents.matches(START_MARKER).count(), 1);
    assert_eq!(contents.matches(END_MARKER).count(), 1);
    assert!(
        contents.contains("Check the connected server's `tools/list` for additional tools."),
        "generated guidance must direct clients to the live tool list"
    );

    contents
        .lines()
        .filter_map(|line| {
            let row = line.strip_prefix("| `")?;
            let (name, description) = row.split_once("` | ")?;
            let description = description.strip_suffix(" |")?;
            Some((
                unescape_markdown_cell(name),
                unescape_markdown_cell(description),
            ))
        })
        .collect()
}

fn instruction_inventory(root: &Path) -> BTreeMap<String, Vec<u8>> {
    ["AGENTS.md", "CLAUDE.md"]
        .into_iter()
        .filter_map(|name| {
            let path = root.join(name);
            path.is_file()
                .then(|| (name.to_owned(), std::fs::read(path).unwrap()))
        })
        .collect()
}

fn non_instruction_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    generated_files(root)
        .into_iter()
        .filter(|path| path != Path::new("AGENTS.md") && path != Path::new("CLAUDE.md"))
        .map(|path| {
            let bytes = std::fs::read(root.join(&path)).unwrap();
            (path, bytes)
        })
        .collect()
}

fn extension_binary(name: &str) -> PathBuf {
    let tower = selected_binary("TOWER_PRODUCTION_BIN");
    let profile_dir = tower.parent().unwrap();
    let binary = profile_dir.join(format!("{name}_extension{}", std::env::consts::EXE_SUFFIX));
    if binary.is_file() {
        return binary;
    }

    let target_dir = profile_dir.parent().unwrap();
    let profile = profile_dir.file_name().unwrap().to_string_lossy();
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .unwrap();
    let mut build = ProcessCommand::new(env!("CARGO"));
    build
        .current_dir(workspace)
        .args(["build", "--locked", "--offline", "-p"])
        .arg(format!("{name}_extension"));
    if profile == "release" {
        build.arg("--release");
    }
    let status = build
        .arg("--target-dir")
        .arg(target_dir)
        .status()
        .expect("build packaged extension fixture");
    assert!(status.success(), "failed to build {name}_extension");
    assert!(
        binary.is_file(),
        "missing built extension fixture: {binary:?}"
    );
    binary
}

fn stage_extension(scope: &Path, name: &str, manifest_toml: &str) {
    let directory = scope.join(name);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("extension.toml"), manifest_toml).unwrap();
    let destination = directory.join(format!("{name}_extension{}", std::env::consts::EXE_SUFFIX));
    let source = extension_binary(name);
    if std::fs::hard_link(&source, &destination).is_err() {
        std::fs::copy(source, &destination).unwrap();
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(destination, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

fn disk_backed_tempdir() -> tempfile::TempDir {
    let target_dir = selected_binary("TOWER_PRODUCTION_BIN")
        .parent()
        .and_then(Path::parent)
        .unwrap()
        .to_path_buf();
    tempfile::Builder::new()
        .prefix("cli-parsing-")
        .tempdir_in(target_dir)
        .unwrap()
}

#[test]
fn bare_invocation_has_no_subcommand() {
    let cli = parse(&["tower"]);
    assert!(cli.command.is_none());
}

#[test]
fn mcp_subcommand_parses() {
    let cli = parse(&["tower", "mcp"]);
    assert!(matches!(cli.command, Some(Command::Mcp)));
}

#[test]
fn watch_extension_command_preserves_direct_build_arguments_and_declared_inputs() {
    let cli = parse(&[
        "tower",
        "--workspace-dir",
        "workspaces/editor",
        "extension",
        "watch",
        "formatter",
        "extensions/formatter",
        "--artifact",
        "target/debug/formatter_extension",
        "--watch",
        "extensions/formatter/src",
        "--watch",
        "extensions/formatter/Cargo.toml",
        "--",
        "cargo",
        "build",
        "--package",
        "formatter extension",
    ]);

    assert_eq!(
        cli.global_opts.workspace_dir.as_deref(),
        Some(Path::new("workspaces/editor"))
    );
    let Some(Command::Extension(core_engine::adapters::cli::extension::ExtensionArgs {
        command: ExtensionCommand::Watch(args),
    })) = cli.command
    else {
        panic!("extension watch command was not preserved")
    };
    assert_eq!(args.extension, "formatter");
    assert_eq!(args.source, PathBuf::from("extensions/formatter"));
    assert_eq!(
        args.artifact,
        PathBuf::from("target/debug/formatter_extension")
    );
    assert_eq!(
        args.watch,
        [
            PathBuf::from("extensions/formatter/src"),
            PathBuf::from("extensions/formatter/Cargo.toml"),
        ]
    );
    assert_eq!(
        args.build,
        ["cargo", "build", "--package", "formatter extension"]
    );
}

#[test]
fn watch_extension_command_rejects_missing_inputs_before_effects() {
    for (argv, missing) in [
        (
            vec![
                "tower",
                "extension",
                "watch",
                "--artifact",
                "target/formatter",
                "--",
                "cargo",
            ],
            "<NAME>",
        ),
        (
            vec![
                "tower",
                "extension",
                "watch",
                "formatter",
                "--artifact",
                "target/formatter",
                "--",
                "cargo",
            ],
            "<PATH>",
        ),
        (
            vec![
                "tower",
                "extension",
                "watch",
                "formatter",
                "extensions/formatter",
                "--",
                "cargo",
            ],
            "--artifact",
        ),
        (
            vec![
                "tower",
                "extension",
                "watch",
                "formatter",
                "extensions/formatter",
                "--artifact",
                "target/formatter",
            ],
            "<BUILD_ARG>",
        ),
    ] {
        let error = Cli::try_parse_from(argv).expect_err("required input must be rejected");
        assert_eq!(
            error.kind(),
            clap::error::ErrorKind::MissingRequiredArgument
        );
        assert!(error.to_string().contains(missing), "{error}");
    }

    let (_workspace, opts, valid) = watch_extension_fixture();
    let mut probe = WatchEffectProbe::default();

    let missing_workspace = GlobalOpts {
        workspace_dir: Some(opts.workspace_dir.as_ref().unwrap().join("missing")),
        extensions_dir: None,
    };
    assert_eq!(
        validate_before_watch_effects(&missing_workspace, valid.clone(), &mut probe),
        Err(WatchExtensionInputError::MissingWorkspace)
    );

    let mut args = valid.clone();
    args.extension.clear();
    assert_eq!(
        validate_before_watch_effects(&opts, args, &mut probe),
        Err(WatchExtensionInputError::MissingExtension)
    );

    let mut args = valid.clone();
    args.build.clear();
    assert_eq!(
        validate_before_watch_effects(&opts, args, &mut probe),
        Err(WatchExtensionInputError::MissingBuildArgv)
    );

    let mut args = valid.clone();
    args.artifact = PathBuf::new();
    assert_eq!(
        validate_before_watch_effects(&opts, args, &mut probe),
        Err(WatchExtensionInputError::MissingArtifact)
    );

    let source_without_manifest = opts.workspace_dir.as_ref().unwrap().join("manifestless");
    std::fs::create_dir(&source_without_manifest).unwrap();
    let mut args = valid.clone();
    args.source = source_without_manifest;
    assert_eq!(
        validate_before_watch_effects(&opts, args, &mut probe),
        Err(WatchExtensionInputError::MissingManifest)
    );

    let mut args = valid.clone();
    args.watch.push(
        opts.workspace_dir
            .as_ref()
            .unwrap()
            .join("missing-watch-input"),
    );
    assert_eq!(
        validate_before_watch_effects(&opts, args, &mut probe),
        Err(WatchExtensionInputError::MissingWatchInput { index: 1 })
    );

    #[cfg(unix)]
    {
        let loop_path = opts.workspace_dir.as_ref().unwrap().join("watch-loop");
        std::os::unix::fs::symlink("watch-loop", &loop_path).unwrap();
        let mut args = valid.clone();
        args.watch = vec![loop_path];
        let error = validate_before_watch_effects(&opts, args, &mut probe)
            .expect_err("a self-referential watch input must be inaccessible");
        assert_eq!(
            error,
            WatchExtensionInputError::Inaccessible { argument: "watch" }
        );
        let diagnostic = format!("{error:?}");
        assert!(!diagnostic.contains(&opts.workspace_dir.as_ref().unwrap().display().to_string()));
        assert!(!diagnostic.contains("watch-loop"));
    }

    assert_eq!(probe, WatchEffectProbe::default());

    let workspace_root = std::fs::canonicalize(opts.workspace_dir.as_ref().unwrap()).unwrap();
    let source_root = std::fs::canonicalize(&valid.source).unwrap();
    let manifest = std::fs::canonicalize(valid.source.join("extension.toml")).unwrap();
    let artifact = valid.artifact.clone();
    let watch_inputs = valid
        .watch
        .iter()
        .map(|path| std::fs::canonicalize(path).unwrap())
        .collect::<Vec<_>>();
    let build_argv = valid.build.clone();
    let validated = validate_watch_extension_args(&opts, valid)
        .expect("a contained artifact destination may be absent before the build");
    assert_eq!(validated.extension.as_str(), "formatter");
    assert_eq!(validated.workspace_root, workspace_root);
    assert_eq!(validated.source_root, source_root);
    assert_eq!(validated.manifest, manifest);
    assert_eq!(validated.artifact, artifact);
    assert_eq!(validated.watch_inputs, watch_inputs);
    assert_eq!(validated.build_argv, build_argv);
    assert!(!validated.artifact.exists());
}

#[test]
fn watch_extension_command_rejects_workspace_escape_before_effects() {
    let (_workspace, opts, valid) = watch_extension_fixture();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(
        outside.path().join("extension.toml"),
        "name = \"outside\"\n",
    )
    .unwrap();
    std::fs::write(outside.path().join("watched.rs"), "outside\n").unwrap();
    let mut probe = WatchEffectProbe::default();

    let mut source_escape = valid.clone();
    source_escape.source = outside.path().to_path_buf();
    assert_eq!(
        validate_before_watch_effects(&opts, source_escape, &mut probe),
        Err(WatchExtensionInputError::OutsideWorkspace { argument: "source" })
    );

    let mut watch_escape = valid.clone();
    watch_escape.watch = vec![outside.path().join("watched.rs")];
    assert_eq!(
        validate_before_watch_effects(&opts, watch_escape, &mut probe),
        Err(WatchExtensionInputError::OutsideWorkspace { argument: "watch" })
    );

    let mut artifact_escape = valid;
    artifact_escape.artifact = outside.path().join("formatter_extension");
    assert_eq!(
        validate_before_watch_effects(&opts, artifact_escape, &mut probe),
        Err(WatchExtensionInputError::OutsideWorkspace {
            argument: "artifact"
        })
    );
    assert_eq!(probe, WatchEffectProbe::default());
}

#[cfg(unix)]
#[test]
fn watch_extension_command_rejects_symlink_escape_before_effects() {
    let (_workspace, opts, valid) = watch_extension_fixture();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(
        outside.path().join("extension.toml"),
        "name = \"outside\"\n",
    )
    .unwrap();
    std::fs::write(outside.path().join("watched.rs"), "outside\n").unwrap();
    let root = opts.workspace_dir.as_ref().unwrap();
    let source_link = root.join("source-link");
    let watch_link = root.join("watch-link");
    let artifact_link = root.join("artifact-link");
    std::os::unix::fs::symlink(outside.path(), &source_link).unwrap();
    std::os::unix::fs::symlink(outside.path().join("watched.rs"), &watch_link).unwrap();
    std::os::unix::fs::symlink(outside.path(), &artifact_link).unwrap();
    let mut probe = WatchEffectProbe::default();

    let mut source_escape = valid.clone();
    source_escape.source = source_link;
    assert_eq!(
        validate_before_watch_effects(&opts, source_escape, &mut probe),
        Err(WatchExtensionInputError::SymlinkEscape { argument: "source" })
    );

    let mut watch_escape = valid.clone();
    watch_escape.watch = vec![watch_link];
    assert_eq!(
        validate_before_watch_effects(&opts, watch_escape, &mut probe),
        Err(WatchExtensionInputError::SymlinkEscape { argument: "watch" })
    );

    let mut artifact_escape = valid;
    artifact_escape.artifact = artifact_link.join("formatter_extension");
    assert_eq!(
        validate_before_watch_effects(&opts, artifact_escape, &mut probe),
        Err(WatchExtensionInputError::SymlinkEscape {
            argument: "artifact"
        })
    );
    assert_eq!(probe, WatchEffectProbe::default());
}

#[test]
fn watch_extension_command_rejects_parent_components_before_effects() {
    let (_workspace, opts, valid) = watch_extension_fixture();
    let root = opts.workspace_dir.as_ref().unwrap();
    let mut probe = WatchEffectProbe::default();

    for (argument, mutate) in [("source", 0_u8), ("watch", 1_u8), ("artifact", 2_u8)] {
        let mut args = valid.clone();
        match mutate {
            0 => args.source = root.join("extensions/../extensions/formatter"),
            1 => args.watch = vec![root.join("extensions/formatter/src/../src/lib.rs")],
            2 => args.artifact = root.join("target/../target/formatter_extension"),
            _ => unreachable!(),
        }
        assert_eq!(
            validate_before_watch_effects(&opts, args, &mut probe),
            Err(WatchExtensionInputError::ParentDir { argument })
        );
    }
    assert_eq!(probe, WatchEffectProbe::default());
}

#[test]
fn watch_extension_help_describes_direct_argv_artifact_and_repeatable_inputs() {
    let output = ProcessCommand::new(env!("CARGO_BIN_EXE_tower"))
        .args(["extension", "watch", "--help"])
        .output()
        .expect("run tower extension watch --help");
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("Usage: tower extension watch "), "{help}");
    assert!(help.contains("--artifact <PATH>"), "{help}");
    assert!(help.contains("--watch <PATH>"), "{help}");
    assert!(help.contains("direct argv"), "{help}");
    let trailing_argv = format!("-- <BUILD_ARG>{0}{0}{0}", '.');
    assert!(help.contains(&trailing_argv), "{help}");
    assert!(!help.contains("sh -c"), "{help}");
}

#[test]
fn extension_commands_parse_their_documented_arguments() {
    let new = parse(&[
        "tower",
        "extension",
        "new",
        "weather-sidecar",
        "external/weather-sidecar",
    ]);
    assert!(matches!(
        new.command,
        Some(Command::Extension(args))
            if matches!(
                args.command,
                ExtensionCommand::New(ref args)
                    if args.name == "weather-sidecar"
                        && args.destination == Path::new("external/weather-sidecar")
            )
    ));

    let check = parse(&["tower", "extension", "check", "external/weather-sidecar"]);
    assert!(matches!(
        check.command,
        Some(Command::Extension(args))
            if matches!(
                args.command,
                ExtensionCommand::Check(ref args)
                    if args.package == Path::new("external/weather-sidecar")
            )
    ));

    for position in 1..=4 {
        let mut argv = vec!["tower", "extension", "link", "external/weather-sidecar"];
        argv.splice(position..position, ["--workspace-dir", "workspaces/editor"]);
        let link = parse(&argv);
        assert_eq!(
            link.global_opts.workspace_dir.as_deref(),
            Some(Path::new("workspaces/editor"))
        );
        assert!(matches!(
            link.command,
            Some(Command::Extension(args))
                if matches!(
                    args.command,
                    ExtensionCommand::Link(ref args)
                        if args.package == Path::new("external/weather-sidecar")
                            && args.workspace == Path::new("workspaces/editor")
                )
        ));
    }
}

#[test]
fn link_requires_the_explicit_global_workspace_option() {
    let obsolete = Cli::try_parse_from([
        "tower",
        "--workspace-dir",
        "editor",
        "extension",
        "link",
        "weather",
        "--workspace",
        "other",
    ])
    .expect_err("a second workspace selector must be rejected");
    assert_eq!(obsolete.kind(), clap::error::ErrorKind::UnknownArgument);

    let missing_workspace =
        Cli::try_parse_from(["tower", "extension", "link", "external/weather-sidecar"])
            .expect_err("link requires an explicit workspace");
    assert_eq!(
        missing_workspace.kind(),
        clap::error::ErrorKind::MissingRequiredArgument
    );

    let process_error = ProcessCommand::new(env!("CARGO_BIN_EXE_tower"))
        .args(["extension", "link", "external/weather-sidecar"])
        .env("TOWER_WORKSPACE", "workspaces/editor")
        .output()
        .expect("run malformed extension link command");
    assert_eq!(process_error.status.code(), Some(2));
    assert!(process_error.stdout.is_empty());
    assert!(String::from_utf8_lossy(&process_error.stderr).contains("--workspace-dir"));
}

#[test]
fn all_commands_inherit_the_same_directory_options() {
    fn check(command: &clap::Command) {
        for name in ["workspace-dir", "extensions-dir"] {
            let option = command
                .get_arguments()
                .find(|arg| arg.get_long() == Some(name))
                .unwrap_or_else(|| panic!("{} lacks --{name}", command.get_name()));
            assert!(option.is_global_set());
            assert_eq!(option.get_value_names().unwrap(), ["PATH"]);
        }
        assert!(
            !command
                .get_arguments()
                .any(|arg| arg.get_long() == Some("workspace"))
        );
        for sub in command
            .get_subcommands()
            .filter(|sub| sub.get_name() != "help")
        {
            check(sub);
        }
    }

    let mut command = Cli::command();
    command.build();
    check(&command);
}

#[test]
fn extension_help_describes_paths_and_required_options() {
    for (name, usage, description) in [
        ("new", "<NAME> <PATH>", "new or empty project directory"),
        ("check", "<PATH>", "directory containing extension.toml"),
        (
            "link",
            "<PATH> --workspace-dir <PATH>",
            "directory containing extension.toml",
        ),
    ] {
        let output = ProcessCommand::new(env!("CARGO_BIN_EXE_tower"))
            .args(["extension", name, "--help"])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        let help = String::from_utf8(output.stdout).unwrap();
        assert!(
            help.contains(&format!(
                "Usage: tower extension {name} [OPTIONS] {usage}\n"
            )),
            "{help}"
        );
        assert!(help.contains(description), "{help}");
        assert!(help.contains("cargo build"), "{help}");
        assert!(!help.contains("--workspace "), "{help}");
    }
}

#[test]
fn extension_help_documents_new_check_link_and_watch() {
    let output = ProcessCommand::new(env!("CARGO_BIN_EXE_tower"))
        .args(["extension", "--help"])
        .output()
        .expect("run tower extension --help");

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stderr, b"");
    assert_eq!(
        String::from_utf8(output.stdout).expect("help is UTF-8"),
        concat!(
            "Develop Tower extensions outside the engine workspace\n",
            "\n",
            "Usage: tower extension [OPTIONS] <COMMAND>\n",
            "\n",
            "Commands:\n",
            "  new    Generate an independently buildable extension project\n",
            "  check  Validate an extension package without launching it\n",
            "  link   Link an external extension package to a Tower workspace\n",
            "  watch  Watch a development extension and rebuild it from direct argv input\n",
            "  help   Print this message or the help of the given subcommand(s)\n",
            "\n",
            "Options:\n",
            "      --workspace-dir <PATH>   Workspace root (required for `extension link`, otherwise `$TOWER_WORKSPACE` or cwd)\n",
            "      --extensions-dir <PATH>  Extension search dir. Overrides `$TOWER_EXTENSIONS_DIR`\n",
            "  -h, --help                   Print help\n",
            "\n",
            "After `new`, run `cargo build` in the project directory before checking or linking the extension.\n",
        )
    );
}

#[test]
fn extension_new_dispatch_is_not_gated_by_workspace_config() {
    let workspace = tempfile::tempdir().expect("create workspace");
    let tower_dir = workspace.path().join(".tower");
    std::fs::create_dir(&tower_dir).expect("create .tower directory");
    std::fs::write(tower_dir.join("config.toml"), "not valid TOML = [")
        .expect("write malformed workspace config");
    let destination = workspace.path().join("weather-extension");

    let output = ProcessCommand::new(env!("CARGO_BIN_EXE_tower"))
        .arg("extension")
        .arg("--workspace-dir")
        .arg(workspace.path())
        .arg("new")
        .arg("weather")
        .arg(&destination)
        .output()
        .expect("run tower extension new");

    assert_eq!(output.status.code(), Some(0));
    assert_eq!(output.stdout, b"tower: extension project created\n\nRun these commands in the new project directory:\n  cargo build\n  tower extension check .\n");
    assert!(output.stderr.is_empty());
    assert!(destination.join("extension.toml").is_file());
}

#[test]
fn daemon_detach_flag_parses() {
    let cli = parse(&["tower", "daemon", "--detach"]);
    assert!(matches!(
        cli.command,
        Some(Command::Daemon { detach: true })
    ));
    let cli = parse(&["tower", "daemon"]);
    assert!(matches!(
        cli.command,
        Some(Command::Daemon { detach: false })
    ));
}

#[test]
fn init_status_shutdown_parse() {
    assert!(matches!(
        parse(&["tower", "init"]).command,
        Some(Command::Init {
            sync_instructions: false
        })
    ));
    assert!(matches!(
        parse(&["tower", "init", "--sync-instructions"]).command,
        Some(Command::Init {
            sync_instructions: true
        })
    ));
    assert!(matches!(
        parse(&["tower", "status"]).command,
        Some(Command::Status)
    ));
    assert!(matches!(
        parse(&["tower", "shutdown"]).command,
        Some(Command::Shutdown)
    ));
}

#[test]
fn workspace_dir_flag_is_global_and_wins_over_env() {
    let cli = parse(&["tower", "--workspace-dir", "/tmp/ws", "mcp"]);
    let root = resolve_workspace_root(&cli.global_opts);
    assert_eq!(root, PathBuf::from("/tmp/ws"));
}

#[test]
fn version_flag_is_recognized() {
    // clap returns a DisplayVersion "error" for --version; assert that kind.
    let err = Cli::try_parse_from(["tower", "--version"]).unwrap_err();
    assert_eq!(err.kind(), clap::error::ErrorKind::DisplayVersion);
}

#[test]
fn unknown_subcommand_is_rejected() {
    assert!(Cli::try_parse_from(["tower", "bogus"]).is_err());
}

#[cfg(unix)]
#[test]
fn dependency_configuration_startup_diagnostic_redacts_path_and_os_error() {
    let workspace = tempfile::tempdir().unwrap();
    let private_path = workspace.path().join("unrelated-private-path-sentinel");
    std::os::unix::fs::symlink(&private_path, &private_path).unwrap();
    std::fs::create_dir_all(workspace.path().join(".tower")).unwrap();
    std::fs::write(
        workspace.path().join(".tower/config.toml"),
        "[[dependencies.roots]]\nid = \"private\"\npath = \"unrelated-private-path-sentinel\"\n",
    )
    .unwrap();

    let output = run_daemon(workspace.path());
    assert!(
        !output.status.success(),
        "invalid dependency root must fail startup"
    );
    assert!(
        output.stdout.is_empty(),
        "startup failure stdout must be empty"
    );
    let stderr = String::from_utf8(output.stderr).expect("startup stderr must be UTF-8");
    assert!(
        stderr.contains("tower: invalid dependency root at index 0: Unsafe"),
        "unexpected startup diagnostic: {stderr}"
    );
    assert!(
        !stderr.contains(private_path.to_string_lossy().as_ref()),
        "startup diagnostic leaked the configured path: {stderr}"
    );
    assert!(
        !stderr.contains("os error") && !stderr.contains("Too many levels"),
        "startup diagnostic leaked the raw canonicalization error: {stderr}"
    );
}

#[test]
fn init_preserves_all_config_and_ignore_existence_combinations() {
    let cases = [
        (false, false, true),
        (true, false, true),
        (false, true, false),
        (true, true, false),
    ];

    for (config_exists, ignore_exists, succeeds) in cases {
        let workspace = tempfile::tempdir().unwrap();
        let config_path = workspace.path().join(".tower/config.toml");
        let ignore_path = workspace.path().join(".towerignore");
        let config_bytes = b"custom-config-bytes\n";
        let ignore_bytes = b"custom-ignore-bytes\n";

        if config_exists {
            std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
            std::fs::write(&config_path, config_bytes).unwrap();
        }
        if ignore_exists {
            std::fs::write(&ignore_path, ignore_bytes).unwrap();
            std::fs::write(
                workspace.path().join("AGENTS.md"),
                b"agents refusal sentinel\n",
            )
            .unwrap();
            std::fs::write(
                workspace.path().join("CLAUDE.md"),
                b"claude refusal sentinel\n",
            )
            .unwrap();
        }
        let instructions_before = instruction_inventory(workspace.path());

        let output = run_init(workspace.path());
        assert_eq!(
            output.status.success(),
            succeeds,
            "config_exists={config_exists}, ignore_exists={ignore_exists}, stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        if succeeds {
            assert!(stderr.is_empty(), "successful init stderr: {stderr}");
            assert!(
                stdout.contains("created"),
                "successful init stdout: {stdout}"
            );
            if config_exists {
                assert!(stdout.contains("note:"), "existing config stdout: {stdout}");
            }
        } else {
            assert!(stdout.is_empty(), "refused init stdout: {stdout}");
            assert!(
                stderr.contains(".towerignore") && stderr.contains("refusing to overwrite"),
                "refused init stderr: {stderr}"
            );
        }

        if config_exists {
            assert_eq!(std::fs::read(&config_path).unwrap(), config_bytes);
        } else if ignore_exists {
            assert!(
                !config_path.exists(),
                "ignore refusal must precede config creation"
            );
        } else {
            assert!(config_path.is_file());
        }
        if ignore_exists {
            assert_eq!(std::fs::read(&ignore_path).unwrap(), ignore_bytes);
        } else {
            assert!(ignore_path.is_file());
        }

        if succeeds {
            let expected = format!("{}\n", expected_guidance_block(&native_tool_rows(), "\n"));
            assert_eq!(
                instruction_inventory(workspace.path()),
                BTreeMap::from([("AGENTS.md".to_owned(), expected.into_bytes())])
            );
        } else {
            assert_eq!(instruction_inventory(workspace.path()), instructions_before);
        }

        let expected = if !ignore_exists {
            vec![
                PathBuf::from(".tower/config.toml"),
                PathBuf::from(".towerignore"),
                PathBuf::from("AGENTS.md"),
            ]
        } else if config_exists {
            vec![
                PathBuf::from(".tower/config.toml"),
                PathBuf::from(".towerignore"),
                PathBuf::from("AGENTS.md"),
                PathBuf::from("CLAUDE.md"),
            ]
        } else {
            vec![
                PathBuf::from(".towerignore"),
                PathBuf::from("AGENTS.md"),
                PathBuf::from("CLAUDE.md"),
            ]
        };
        assert_eq!(generated_files(workspace.path()), expected);
    }
}

#[test]
fn init_synchronizes_guidance_for_each_root_instruction_file_combination() {
    let rows = native_tool_rows();
    let block = expected_guidance_block(&rows, "\n");
    for (agents_exists, claude_exists, selected_name, action) in [
        (false, false, "AGENTS.md", "created"),
        (true, false, "AGENTS.md", "updated"),
        (false, true, "CLAUDE.md", "updated"),
        (true, true, "AGENTS.md", "updated"),
    ] {
        let workspace = tempfile::tempdir().unwrap();
        let agents_bytes = b"agents handwritten sentinel";
        let claude_bytes = b"claude handwritten sentinel\n";
        if agents_exists {
            std::fs::write(workspace.path().join("AGENTS.md"), agents_bytes).unwrap();
        }
        if claude_exists {
            std::fs::write(workspace.path().join("CLAUDE.md"), claude_bytes).unwrap();
        }
        let unselected_name = if selected_name == "AGENTS.md" {
            "CLAUDE.md"
        } else {
            "AGENTS.md"
        };
        let unselected_before = std::fs::read(workspace.path().join(unselected_name)).ok();

        let output = instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", false)
            .env("TOWER_TEST_INSTRUCTION_SYNC_FAIL_OPERATION", "write")
            .env(
                "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLAIM",
                "environment-private-sentinel",
            )
            .env(
                "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_AFTER_CLAIM",
                "environment-private-sentinel",
            )
            .env(
                "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLEANUP",
                "environment-private-sentinel",
            )
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "root combination failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(
            stdout,
            format!(
                "created {}\ncreated {}\n{}: {action}\n",
                workspace.path().join(".towerignore").display(),
                workspace.path().join(".tower/config.toml").display(),
                workspace.path().join(selected_name).display(),
            )
        );
        assert!(!stdout.contains("handwritten sentinel"));
        assert!(!stdout.contains("environment-private-sentinel"));

        let selected = std::fs::read_to_string(workspace.path().join(selected_name)).unwrap();
        let prefix = match selected_name {
            "AGENTS.md" if agents_exists => "agents handwritten sentinel\n",
            "CLAUDE.md" => "claude handwritten sentinel\n",
            _ => "",
        };
        assert_eq!(selected, format!("{prefix}{block}\n"));
        assert_eq!(parse_guidance_rows(&selected), rows);
        assert_eq!(
            std::fs::read(workspace.path().join(unselected_name)).ok(),
            unselected_before
        );
    }
}

#[test]
fn init_scaffolding_write_failure_leaves_instruction_files_untouched() {
    let workspace = tempfile::tempdir().unwrap();
    let tower_path = workspace.path().join(".tower");
    let ignore_path = workspace.path().join(".towerignore");
    let agents_path = workspace.path().join("AGENTS.md");
    let claude_path = workspace.path().join("CLAUDE.md");
    std::fs::write(&tower_path, b"config parent sentinel").unwrap();
    std::fs::write(&agents_path, b"agents private sentinel\n").unwrap();
    std::fs::write(&claude_path, b"claude private sentinel\n").unwrap();
    let instructions_before = instruction_inventory(workspace.path());

    let output = instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", false)
        .env("PRIVATE_ENV_SENTINEL", "environment private sentinel")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("created {}\n", ignore_path.display())
    );
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("failed to write"));
    assert!(
        stderr.contains(
            workspace
                .path()
                .join(".tower/config.toml")
                .to_string_lossy()
                .as_ref()
        )
    );
    for sentinel in [
        "config parent sentinel",
        "agents private sentinel",
        "claude private sentinel",
        "environment private sentinel",
    ] {
        assert!(
            !stderr.contains(sentinel),
            "diagnostic leaked {sentinel}: {stderr}"
        );
    }
    assert!(
        ignore_path.is_file(),
        "ignore creation must precede config failure"
    );
    assert_eq!(instruction_inventory(workspace.path()), instructions_before);
    assert_eq!(
        generated_files(workspace.path()),
        vec![
            PathBuf::from(".tower"),
            PathBuf::from(".towerignore"),
            PathBuf::from("AGENTS.md"),
            PathBuf::from("CLAUDE.md"),
        ]
    );
}

#[cfg(unix)]
#[test]
fn sync_instructions_preserves_selected_file_bytes_newlines_and_permissions() {
    use std::os::unix::fs::PermissionsExt as _;

    let rows = native_tool_rows();
    let lf_block = expected_guidance_block(&rows, "\n");
    let crlf_block = expected_guidance_block(&rows, "\r\n");
    let cases = [
        ("empty", Vec::new(), format!("{lf_block}\n").into_bytes()),
        (
            "no trailing newline",
            b"handwritten sentinel".to_vec(),
            format!("handwritten sentinel\n{lf_block}\n").into_bytes(),
        ),
        (
            "stale LF",
            format!("handwritten sentinel\n{START_MARKER}\nstale\n{END_MARKER}\nZPM sentinel\n")
                .into_bytes(),
            format!("handwritten sentinel\n{lf_block}\nZPM sentinel\n").into_bytes(),
        ),
        (
            "current LF",
            format!("handwritten sentinel\n{lf_block}\nZPM sentinel\n").into_bytes(),
            format!("handwritten sentinel\n{lf_block}\nZPM sentinel\n").into_bytes(),
        ),
        (
            "stale CRLF",
            format!(
                "handwritten sentinel\r\n{START_MARKER}\r\nstale\r\n{END_MARKER}\r\nZPM sentinel\r\n"
            )
            .into_bytes(),
            format!("handwritten sentinel\r\n{crlf_block}\r\nZPM sentinel\r\n").into_bytes(),
        ),
        (
            "current CRLF",
            format!("handwritten sentinel\r\n{crlf_block}\r\nZPM sentinel\r\n").into_bytes(),
            format!("handwritten sentinel\r\n{crlf_block}\r\nZPM sentinel\r\n").into_bytes(),
        ),
    ];

    for (case, initial, expected) in cases {
        let workspace = tempfile::tempdir().unwrap();
        let selected = workspace.path().join("AGENTS.md");
        std::fs::create_dir_all(workspace.path().join(".tower")).unwrap();
        std::fs::write(
            workspace.path().join(".tower/config.toml"),
            b"# valid configuration sentinel\n",
        )
        .unwrap();
        std::fs::write(
            workspace.path().join(".tower/index-sentinel"),
            b"index state sentinel\n",
        )
        .unwrap();
        std::fs::write(
            workspace.path().join(".towerignore"),
            b"ignore state sentinel\n",
        )
        .unwrap();
        std::fs::write(&selected, initial).unwrap();
        std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o640)).unwrap();
        let unrelated_before = non_instruction_snapshot(workspace.path());

        let first = run_sync(workspace.path(), "TOWER_PRODUCTION_BIN");
        assert!(
            first.status.success(),
            "{case}: {}",
            String::from_utf8_lossy(&first.stderr)
        );
        assert!(first.stderr.is_empty(), "{case}");
        let first_stdout = String::from_utf8(first.stdout).unwrap();
        for sentinel in [
            "valid configuration sentinel",
            "index state sentinel",
            "ignore state sentinel",
            "handwritten sentinel",
            "ZPM sentinel",
        ] {
            assert!(
                !first_stdout.contains(sentinel),
                "{case}: process output leaked {sentinel}: {first_stdout}"
            );
        }
        assert_eq!(std::fs::read(&selected).unwrap(), expected, "{case}");
        assert_eq!(
            std::fs::metadata(&selected).unwrap().permissions().mode() & 0o777,
            0o640,
            "{case}"
        );
        assert_eq!(
            non_instruction_snapshot(workspace.path()),
            unrelated_before,
            "{case}"
        );

        let first_bytes = std::fs::read(&selected).unwrap();
        let second = run_sync(workspace.path(), "TOWER_PRODUCTION_BIN");
        assert!(second.status.success(), "{case}");
        assert!(second.stderr.is_empty(), "{case}");
        assert_eq!(
            String::from_utf8(second.stdout).unwrap(),
            format!("{}: unchanged\n", selected.display()),
            "{case}"
        );
        assert_eq!(std::fs::read(&selected).unwrap(), first_bytes, "{case}");
        assert_eq!(
            parse_guidance_rows(&String::from_utf8(first_bytes).unwrap()),
            rows
        );
        assert_eq!(
            non_instruction_snapshot(workspace.path()),
            unrelated_before,
            "{case}"
        );
    }
}

#[test]
fn sync_instructions_catalog_matches_controlled_public_tool_advertisements() {
    const LINT_MANIFEST: &str = include_str!("../../../extensions/lint/extension.toml");
    const DEBUG_MANIFEST: &str = include_str!("../../../extensions/debug/extension.toml");
    const MANIFEST_SENTINEL: &str = "PRIVATE_INSTALLED_MANIFEST_PROSE_MUST_NOT_ESCAPE_159";

    let native = native_tool_rows();
    let mut native_and_lint = native.clone();
    native_and_lint.extend(manifest_tool_rows("lint", LINT_MANIFEST));
    native_and_lint.sort_by(|left, right| left.0.cmp(&right.0));

    let assert_catalog = |workspace: &tempfile::TempDir,
                          mut command: ProcessCommand,
                          expected: &[(String, String)]| {
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "catalog sync failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let contents = std::fs::read_to_string(workspace.path().join("AGENTS.md")).unwrap();
        let actual = parse_guidance_rows(&contents);
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual, expected);
        assert_eq!(
            contents,
            format!("{}\n", expected_guidance_block(expected, "\n"))
        );
        let process_output = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!process_output.contains(MANIFEST_SENTINEL));
        for (_, description) in manifest_tool_rows("lint", LINT_MANIFEST) {
            assert!(
                !process_output.contains(&description),
                "process diagnostics leaked embedded manifest prose"
            );
        }
    };

    let workspace = disk_backed_tempdir();
    assert_catalog(
        &workspace,
        instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true),
        &native,
    );

    let workspace = disk_backed_tempdir();
    stage_extension(&workspace.path().join("extensions"), "lint", LINT_MANIFEST);
    assert_catalog(
        &workspace,
        instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true),
        &native_and_lint,
    );

    let workspace = disk_backed_tempdir();
    stage_extension(&workspace.path().join("extensions"), "lint", LINT_MANIFEST);
    std::fs::create_dir_all(workspace.path().join(".tower")).unwrap();
    std::fs::write(
        workspace.path().join(".tower/config.toml"),
        "[extensions]\ndisabled = [\"lint\"]\n",
    )
    .unwrap();
    assert_catalog(
        &workspace,
        instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true),
        &native,
    );

    let workspace = disk_backed_tempdir();
    let lint_directory = workspace.path().join("extensions/lint");
    std::fs::create_dir_all(&lint_directory).unwrap();
    std::fs::write(lint_directory.join("extension.toml"), LINT_MANIFEST).unwrap();
    assert_catalog(
        &workspace,
        instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true),
        &native,
    );

    let workspace = disk_backed_tempdir();
    stage_extension(
        &workspace.path().join("extensions"),
        "debug",
        DEBUG_MANIFEST,
    );
    assert_catalog(
        &workspace,
        instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true),
        &native,
    );

    let workspace = disk_backed_tempdir();
    std::fs::create_dir_all(workspace.path().join(".tower")).unwrap();
    std::fs::write(workspace.path().join(".tower/config.toml"), "malformed = [").unwrap();
    assert_catalog(
        &workspace,
        instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true),
        &native,
    );

    let workspace = disk_backed_tempdir();
    let global_scope = workspace.path().join("xdg-data/tower/extensions");
    let local_scope = workspace.path().join(".tower/extensions");
    stage_extension(&global_scope, "lint", LINT_MANIFEST);
    let modified_lint = LINT_MANIFEST.replacen(
        "Run configured linters for one workspace-relative path, or all supported indexed files when path is omitted.",
        MANIFEST_SENTINEL,
        1,
    );
    stage_extension(&local_scope, "lint", &modified_lint);
    let unrelated = LINT_MANIFEST
        .replacen("name       = \"lint\"", "name       = \"unrelated\"", 1)
        .replacen(
            "command    = [\"lint_extension\"]",
            "command    = [\"unrelated_extension\"]",
            1,
        )
        .replacen(
            "Run configured linters for one workspace-relative path, or all supported indexed files when path is omitted.",
            MANIFEST_SENTINEL,
            1,
        );
    let unrelated_directory = local_scope.join("unrelated");
    std::fs::create_dir_all(&unrelated_directory).unwrap();
    std::fs::write(unrelated_directory.join("extension.toml"), unrelated).unwrap();
    std::fs::copy(
        extension_binary("lint"),
        unrelated_directory.join(format!(
            "unrelated_extension{}",
            std::env::consts::EXE_SUFFIX
        )),
    )
    .unwrap();
    let mut command = instruction_init_command(workspace.path(), "TOWER_PRODUCTION_BIN", true);
    command.env_remove("TOWER_EXTENSIONS_DIR");
    assert_catalog(&workspace, command, &native);
}

#[test]
fn init_help_describes_sync_selection_and_recovery() {
    let output = ProcessCommand::new(selected_binary("TOWER_PRODUCTION_BIN"))
        .args(["init", "--help"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let help = String::from_utf8(output.stdout).unwrap();
    let semantic = help.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(semantic.contains("Scaffold Tower files, then synchronize guidance"));
    assert!(semantic.contains("AGENTS.md before CLAUDE.md"));
    assert!(semantic.contains("--sync-instructions"));
    assert!(
        semantic
            .contains("Synchronize instruction guidance without creating config or ignore files")
    );
    assert!(semantic.contains("tower init --sync-instructions"));
    assert!(semantic.contains("refresh guidance only or recover"));
}

fn assert_no_owned_instruction_siblings(workspace: &Path) {
    let siblings = owned_instruction_siblings(workspace);
    assert!(siblings.is_empty(), "owned siblings remain: {siblings:?}");
}

fn owned_instruction_siblings(workspace: &Path) -> Vec<PathBuf> {
    let mut siblings = std::fs::read_dir(workspace)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.to_string_lossy().contains(".tower-instruction."))
        .collect::<Vec<_>>();
    siblings.sort();
    siblings
}

fn run_sync(workspace: &Path, selector: &str) -> Output {
    instruction_init_command(workspace, selector, true)
        .output()
        .expect("run instruction synchronization")
}

fn wait_for_file(child: &mut Child, phase: &str, path: &Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !path.is_file() && std::time::Instant::now() < deadline {
        if let Some(status) = child.try_wait().expect("poll synchronization child") {
            panic!("coordination child exited before {phase}: {status}");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    if path.is_file() {
        return;
    }

    child.kill().expect("kill timed-out synchronization child");
    let status = child.wait().expect("reap timed-out synchronization child");
    let inventory = path
        .parent()
        .and_then(|directory| std::fs::read_dir(directory).ok())
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| entry.file_name())
        .collect::<Vec<_>>();
    panic!("coordination timeout at {phase}; child={status}; inventory={inventory:?}");
}

fn structural_inventory(root: &Path) -> Vec<(String, bool, bool)> {
    let mut inventory = std::fs::read_dir(root)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = std::fs::symlink_metadata(entry.path()).unwrap();
            (
                entry.file_name().to_string_lossy().into_owned(),
                metadata.is_dir(),
                metadata.file_type().is_symlink(),
            )
        })
        .collect::<Vec<_>>();
    inventory.sort();
    inventory
}

fn sync_failure_diagnostics(output: &Output, selected: &Path, cause: &str) -> String {
    const RECOVERY: &str = "recover with `tower init --sync-instructions`";

    assert!(
        output.status.code() == Some(1),
        "synchronization failure must exit with status 1"
    );
    let stdout = String::from_utf8(output.stdout.clone()).expect("failure stdout must be UTF-8");
    let stderr = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(
        stderr.contains(selected.to_string_lossy().as_ref()),
        "selected path missing from failure diagnostic"
    );
    assert!(
        stderr.contains(cause),
        "failure diagnostic missing expected cause class"
    );
    assert!(
        stderr.matches(RECOVERY).count() == 1,
        "failure diagnostic must contain exactly one recovery command"
    );
    format!("{stdout}{stderr}")
}

#[cfg(unix)]
#[test]
fn sync_instructions_rejects_malformed_and_unsafe_selected_targets() {
    use std::os::unix::fs::{PermissionsExt as _, symlink};

    const LINT_MANIFEST: &str = include_str!("../../../extensions/lint/extension.toml");
    const MANIFEST_SENTINEL: &str = "PRIVATE_T008_INSTALLED_MANIFEST_DESCRIPTION";
    let malformed = [
        ("missing-end", "<!-- tower:mcp:start -->\nunterminated"),
        ("missing-start", "<!-- tower:mcp:end -->"),
        (
            "reversed",
            "<!-- tower:mcp:end -->\n<!-- tower:mcp:start -->",
        ),
        (
            "nested",
            "<!-- tower:mcp:start -->\n<!-- tower:mcp:start -->\n<!-- tower:mcp:end -->",
        ),
        (
            "repeated-start",
            "<!-- tower:mcp:start -->\n<!-- tower:mcp:end -->\n<!-- tower:mcp:start -->",
        ),
        (
            "repeated-end",
            "<!-- tower:mcp:start -->\n<!-- tower:mcp:end -->\n<!-- tower:mcp:end -->",
        ),
    ];
    for (case, markers) in malformed {
        let workspace = disk_backed_tempdir();
        let selected = workspace.path().join("AGENTS.md");
        let fallback = workspace.path().join("CLAUDE.md");
        let contents = format!("PRIVATE_T008_MALFORMED_{case}\n{markers}");
        std::fs::write(&selected, &contents).unwrap();
        std::fs::write(&fallback, "fallback sentinel").unwrap();
        if case == "missing-end" {
            let modified_lint = LINT_MANIFEST.replacen(
                "Run configured linters for one workspace-relative path, or all supported indexed files when path is omitted.",
                MANIFEST_SENTINEL,
                1,
            );
            stage_extension(&workspace.path().join("extensions"), "lint", &modified_lint);
        }
        let inventory_before = structural_inventory(workspace.path());
        let output = run_sync(workspace.path(), "TOWER_PRODUCTION_BIN");
        let diagnostics = sync_failure_diagnostics(&output, &selected, "document update failed");
        assert!(!diagnostics.contains(&format!("PRIVATE_T008_MALFORMED_{case}")));
        assert!(!diagnostics.contains(MANIFEST_SENTINEL));
        for (_, description) in manifest_tool_rows("lint", LINT_MANIFEST) {
            assert!(!diagnostics.contains(&description));
        }
        assert!(
            std::fs::read_to_string(&selected).unwrap() == contents,
            "malformed-target case {case} changed selected bytes"
        );
        assert!(
            std::fs::read_to_string(&fallback).unwrap() == "fallback sentinel",
            "malformed-target case {case} changed the fallback file"
        );
        assert_eq!(structural_inventory(workspace.path()), inventory_before);
        assert_no_owned_instruction_siblings(workspace.path());
    }

    enum UnsafeFixture {
        Symlink,
        Directory,
        InvalidUtf8,
        Unreadable,
    }
    for (fixture, cause) in [
        (UnsafeFixture::Symlink, "unsafe target"),
        (UnsafeFixture::Directory, "unsafe target"),
        (UnsafeFixture::InvalidUtf8, "invalid UTF-8"),
        (UnsafeFixture::Unreadable, "read failed"),
    ] {
        let workspace = tempfile::tempdir().unwrap();
        let selected = workspace.path().join("AGENTS.md");
        let fallback = workspace.path().join("CLAUDE.md");
        std::fs::write(&fallback, "fallback sentinel").unwrap();
        match fixture {
            UnsafeFixture::Symlink => {
                let destination = workspace.path().join("private-destination");
                std::fs::write(&destination, "private bytes").unwrap();
                symlink(destination, &selected).unwrap();
            }
            UnsafeFixture::Directory => std::fs::create_dir(&selected).unwrap(),
            UnsafeFixture::InvalidUtf8 => std::fs::write(&selected, [0xff]).unwrap(),
            UnsafeFixture::Unreadable => {
                std::fs::write(&selected, "private bytes").unwrap();
                std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o000))
                    .unwrap();
            }
        }
        let inventory_before = structural_inventory(workspace.path());
        let output = run_sync(workspace.path(), "TOWER_PRODUCTION_BIN");
        let selected_metadata = std::fs::symlink_metadata(&selected).unwrap();
        if matches!(fixture, UnsafeFixture::Unreadable) {
            assert_eq!(selected_metadata.permissions().mode() & 0o777, 0o000);
            std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let diagnostics = sync_failure_diagnostics(&output, &selected, cause);
        assert!(
            !diagnostics.contains("private bytes") && !diagnostics.contains("fallback sentinel"),
            "unsafe-target case must redact private content"
        );
        match fixture {
            UnsafeFixture::Symlink => {
                assert!(selected_metadata.file_type().is_symlink());
                let destination = std::fs::read_link(&selected).unwrap();
                assert!(
                    std::fs::read_to_string(destination).unwrap() == "private bytes",
                    "symlink target bytes changed"
                );
            }
            UnsafeFixture::Directory => assert!(selected_metadata.is_dir()),
            UnsafeFixture::InvalidUtf8 => assert!(
                std::fs::read(&selected).unwrap() == [0xff],
                "invalid UTF-8 target bytes changed"
            ),
            UnsafeFixture::Unreadable => {
                assert!(
                    std::fs::read_to_string(&selected).unwrap() == "private bytes",
                    "unreadable target bytes changed"
                );
            }
        }
        assert!(
            std::fs::read_to_string(&fallback).unwrap() == "fallback sentinel",
            "unsafe-target case changed the fallback file"
        );
        let inventory_after = structural_inventory(workspace.path());
        assert_eq!(inventory_after, inventory_before);
        assert_no_owned_instruction_siblings(workspace.path());
    }
}

#[test]
fn sync_instructions_preserves_concurrent_content_and_cleans_failed_commits() {
    assert_injected_sync_failures();
    assert_pause_errors_restore_original();
    assert_before_claim_replacement();
    assert_absent_target_race();
    assert_occupied_publish_race();
    assert_new_target_sync_failure();
    assert_restore_failure_leaves_claim();
}

fn assert_injected_sync_failures() {
    use std::os::unix::fs::PermissionsExt as _;

    let cases = [
        ("write", "write failed", false),
        ("file_sync", "file sync failed", false),
        ("claim", "claim failed", false),
        ("validate", "claim validation failed", false),
        ("publish", "publish failed", false),
        (
            "directory_sync",
            "directory sync failed during claim",
            false,
        ),
        ("cleanup", "cleanup failed", true),
    ];
    for (operation, cause, published) in cases {
        let workspace = tempfile::tempdir().unwrap();
        let selected = workspace.path().join("AGENTS.md");
        let original = "PRIVATE_T008_FAULT_ORIGINAL\n";
        std::fs::write(&selected, original).unwrap();
        std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o640)).unwrap();
        let output = instruction_init_command(workspace.path(), "TOWER_TEST_BIN", true)
            .env("TOWER_TEST_INSTRUCTION_SYNC_FAIL_OPERATION", operation)
            .output()
            .unwrap();
        let diagnostics = sync_failure_diagnostics(&output, &selected, cause);
        if operation == "validate" {
            let expected = format!("claim validation failed: {selected:?}: unreadable");
            assert!(
                diagnostics.contains(&expected),
                "validate failure must report the unreadable claim reason"
            );
            for generated_fragment in [
                START_MARKER,
                END_MARKER,
                "## Tower MCP Usage",
                "Check the connected server's `tools/list` for additional tools.",
            ] {
                assert!(
                    !diagnostics.contains(generated_fragment),
                    "validate failure diagnostics leaked generated guidance"
                );
            }
            for (name, description) in native_tool_rows() {
                assert!(
                    !diagnostics.contains(&name) && !diagnostics.contains(&description),
                    "validate failure diagnostics leaked a generated tool row"
                );
            }
        }
        assert!(!diagnostics.contains(original.trim()));
        let final_contents = std::fs::read_to_string(&selected).unwrap();
        if published {
            assert!(final_contents.contains(START_MARKER));
            assert!(final_contents.contains(END_MARKER));
            assert!(final_contents.starts_with(original));
        } else {
            assert!(
                final_contents == original,
                "{operation} changed original bytes"
            );
            assert!(!final_contents.contains(START_MARKER));
        }
        assert_eq!(
            std::fs::metadata(&selected).unwrap().permissions().mode() & 0o777,
            0o640,
            "{operation} changed permissions"
        );
        assert_no_owned_instruction_siblings(workspace.path());
    }
}

fn assert_pause_errors_restore_original() {
    for (hook, label, cause, detail, ready_exists) in [
        (
            "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_AFTER_CLAIM",
            "PRIVATE_T008_AFTER_CLAIM_HOOK",
            "publish failed",
            "already exists",
            true,
        ),
        (
            "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLAIM",
            "PRIVATE_T008_BEFORE_CLAIM_HOOK_ERROR",
            "claim failed",
            "timed out",
            false,
        ),
    ] {
        let workspace = tempfile::tempdir().unwrap();
        let selected = workspace.path().join("AGENTS.md");
        std::fs::write(&selected, "original\n").unwrap();
        let pause_root = tempfile::tempdir().unwrap();
        let pause = pause_root.path().join(label);
        std::fs::create_dir(&pause).unwrap();
        if ready_exists {
            std::fs::write(pause.join("ready"), []).unwrap();
        }
        let output = instruction_init_command(workspace.path(), "TOWER_TEST_BIN", true)
            .env(hook, &pause)
            .output()
            .unwrap();
        let diagnostics = sync_failure_diagnostics(&output, &selected, cause);
        assert!(!diagnostics.contains(label));
        assert!(!diagnostics.contains(detail) && !diagnostics.contains("resume"));
        assert!(
            std::fs::read_to_string(&selected).unwrap() == "original\n",
            "{hook} changed original bytes"
        );
        assert_no_owned_instruction_siblings(workspace.path());
    }
}

fn run_before_claim_race(
    workspace: &Path,
    label: &str,
    failure: Option<&str>,
    mutate: impl FnOnce(),
) -> Output {
    let pause_root = tempfile::tempdir().unwrap();
    let pause = pause_root.path().join(label);
    std::fs::create_dir(&pause).unwrap();
    let mut command = instruction_init_command(workspace, "TOWER_TEST_BIN", true);
    if let Some(operation) = failure {
        command.env("TOWER_TEST_INSTRUCTION_SYNC_FAIL_OPERATION", operation);
    }
    let mut child = command
        .env("TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLAIM", &pause)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_file(&mut child, "before-claim", &pause.join("ready"));
    mutate();
    std::fs::write(pause.join("resume"), []).unwrap();
    child.wait_with_output().unwrap()
}

fn assert_before_claim_replacement() {
    use std::os::unix::fs::PermissionsExt as _;
    let workspace = tempfile::tempdir().unwrap();
    let selected = workspace.path().join("AGENTS.md");
    std::fs::write(&selected, "original\n").unwrap();
    let output = run_before_claim_race(
        workspace.path(),
        "PRIVATE_T008_BEFORE_CLAIM_PHASE",
        None,
        || {
            let replacement = workspace.path().join("replacement");
            std::fs::write(&replacement, "concurrent private sentinel\n").unwrap();
            std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o604)).unwrap();
            std::fs::rename(replacement, &selected).unwrap();
        },
    );
    assert!(
        std::fs::read_to_string(&selected).unwrap() == "concurrent private sentinel\n",
        "before-claim replacement bytes were not preserved"
    );
    assert_eq!(
        std::fs::metadata(&selected).unwrap().permissions().mode() & 0o777,
        0o604
    );
    let diagnostics = sync_failure_diagnostics(&output, &selected, "identity changed");
    assert!(!diagnostics.contains("concurrent private sentinel"));
    assert!(!diagnostics.contains("PRIVATE_T008_BEFORE_CLAIM_PHASE"));
    assert_no_owned_instruction_siblings(workspace.path());
}

fn assert_absent_target_race() {
    use std::os::unix::fs::PermissionsExt as _;
    let workspace = tempfile::tempdir().unwrap();
    let selected = workspace.path().join("AGENTS.md");
    let output = run_before_claim_race(
        workspace.path(),
        "PRIVATE_T008_ABSENT_TARGET_PHASE",
        None,
        || {
            std::fs::write(&selected, "late absent-target occupant\n").unwrap();
            std::fs::set_permissions(&selected, std::fs::Permissions::from_mode(0o620)).unwrap();
        },
    );
    assert!(
        std::fs::read_to_string(&selected).unwrap() == "late absent-target occupant\n",
        "absent-target replacement bytes were not preserved"
    );
    assert_eq!(
        std::fs::metadata(&selected).unwrap().permissions().mode() & 0o777,
        0o620
    );
    let diagnostics = sync_failure_diagnostics(&output, &selected, "publish failed");
    assert!(!diagnostics.contains("late absent-target occupant"));
    assert!(!diagnostics.contains("PRIVATE_T008_ABSENT_TARGET_PHASE"));
    assert_no_owned_instruction_siblings(workspace.path());
}

fn assert_occupied_publish_race() {
    use std::os::unix::fs::PermissionsExt as _;
    let workspace = tempfile::tempdir().unwrap();
    let selected = workspace.path().join("AGENTS.md");
    std::fs::write(&selected, "original\n").unwrap();
    let pause_root = tempfile::tempdir().unwrap();
    let after_claim = pause_root.path().join("PRIVATE_T008_AFTER_CLAIM_PHASE");
    let before_cleanup = pause_root.path().join("PRIVATE_T008_BEFORE_CLEANUP_PHASE");
    std::fs::create_dir(&after_claim).unwrap();
    std::fs::create_dir(&before_cleanup).unwrap();
    let mut child = instruction_init_command(workspace.path(), "TOWER_TEST_BIN", true)
        .env(
            "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_AFTER_CLAIM",
            &after_claim,
        )
        .env(
            "TOWER_TEST_INSTRUCTION_SYNC_PAUSE_BEFORE_CLEANUP",
            &before_cleanup,
        )
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    wait_for_file(&mut child, "after-claim", &after_claim.join("ready"));
    std::os::unix::fs::symlink("missing-concurrent-target", &selected).unwrap();
    std::fs::write(after_claim.join("resume"), []).unwrap();
    wait_for_file(&mut child, "before-cleanup", &before_cleanup.join("ready"));
    assert!(
        std::fs::symlink_metadata(&selected)
            .unwrap()
            .file_type()
            .is_symlink(),
        "the dangling namespace occupant must survive publish conflict"
    );
    let latest = workspace.path().join("latest");
    std::fs::write(&latest, "latest concurrent occupant\n").unwrap();
    std::fs::set_permissions(&latest, std::fs::Permissions::from_mode(0o660)).unwrap();
    std::fs::rename(latest, &selected).unwrap();
    std::fs::write(before_cleanup.join("resume"), []).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(
        std::fs::read_to_string(&selected).unwrap() == "latest concurrent occupant\n",
        "latest concurrent bytes were not preserved"
    );
    assert_eq!(
        std::fs::metadata(&selected).unwrap().permissions().mode() & 0o777,
        0o660
    );
    let diagnostics = sync_failure_diagnostics(&output, &selected, "publish failed");
    assert!(!diagnostics.contains("latest concurrent occupant"));
    assert!(!diagnostics.contains("PRIVATE_T008_AFTER_CLAIM_PHASE"));
    assert!(!diagnostics.contains("PRIVATE_T008_BEFORE_CLEANUP_PHASE"));
    assert_no_owned_instruction_siblings(workspace.path());
}

fn assert_new_target_sync_failure() {
    let workspace = tempfile::tempdir().unwrap();
    let selected = workspace.path().join("AGENTS.md");
    let output = instruction_init_command(workspace.path(), "TOWER_TEST_BIN", true)
        .env(
            "TOWER_TEST_INSTRUCTION_SYNC_FAIL_OPERATION",
            "directory_sync",
        )
        .output()
        .unwrap();
    let diagnostics =
        sync_failure_diagnostics(&output, &selected, "directory sync failed during publish");
    assert!(!diagnostics.contains(START_MARKER));
    assert!(
        selected.is_file(),
        "published file remains after its sync failure"
    );
    let contents = std::fs::read_to_string(&selected).unwrap();
    assert!(contents.contains(START_MARKER) && contents.contains(END_MARKER));
    assert_no_owned_instruction_siblings(workspace.path());
}

fn assert_restore_failure_leaves_claim() {
    use std::os::unix::fs::PermissionsExt as _;
    let workspace = tempfile::tempdir().unwrap();
    let selected = workspace.path().join("AGENTS.md");
    std::fs::write(&selected, "original\n").unwrap();
    let output = run_before_claim_race(
        workspace.path(),
        "PRIVATE_T008_RESTORE_PHASE",
        Some("restore"),
        || {
            let replacement = workspace.path().join("replacement");
            std::fs::write(&replacement, "recoverable concurrent bytes\n").unwrap();
            std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o604)).unwrap();
            std::fs::rename(replacement, &selected).unwrap();
        },
    );
    let selected_error = std::fs::symlink_metadata(&selected)
        .expect_err("restore failure must leave the selected namespace vacant");
    assert_eq!(selected_error.kind(), std::io::ErrorKind::NotFound);
    let siblings = owned_instruction_siblings(workspace.path());
    assert!(
        siblings.len() == 1,
        "restore failure must leave only its recoverable claim sibling"
    );
    let claim = &siblings[0];
    assert!(
        claim.to_string_lossy().ends_with(".claim"),
        "the sole restore sibling must be the recoverable claim"
    );
    assert!(
        std::fs::read_to_string(claim).unwrap() == "recoverable concurrent bytes\n",
        "recoverable claim bytes changed"
    );
    assert_eq!(
        std::fs::metadata(claim).unwrap().permissions().mode() & 0o777,
        0o604
    );
    let diagnostics = sync_failure_diagnostics(&output, &selected, "restore failed");
    assert!(!diagnostics.contains("recoverable concurrent bytes"));
    assert!(!diagnostics.contains("PRIVATE_T008_RESTORE_PHASE"));
}

#[test]
fn init_sync_failure_preserves_scaffolding_and_refresh_recovers() {
    let workspace = tempfile::tempdir().unwrap();
    let selected = workspace.path().join("AGENTS.md");
    let malformed = "<!-- tower:mcp:start -->\nprivate sentinel\n";
    std::fs::write(&selected, malformed).unwrap();
    let output = run_init(workspace.path());
    let diagnostics = sync_failure_diagnostics(&output, &selected, "document update failed");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains(&format!(
        "created {}",
        workspace.path().join(".towerignore").display()
    )));
    assert!(stdout.contains(&format!(
        "created {}",
        workspace.path().join(".tower/config.toml").display()
    )));
    assert!(!diagnostics.contains("private sentinel"));
    assert!(
        std::fs::read_to_string(&selected).unwrap() == malformed,
        "failed synchronization changed selected bytes"
    );
    assert_no_owned_instruction_siblings(workspace.path());
    let scaffolding = non_instruction_snapshot(workspace.path());

    std::fs::write(&selected, "handwritten instructions\n").unwrap();
    let output = run_sync(workspace.path(), "TOWER_PRODUCTION_BIN");
    assert!(
        output.status.success(),
        "refresh failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(non_instruction_snapshot(workspace.path()), scaffolding);
    let contents = std::fs::read_to_string(&selected).unwrap();
    assert_eq!(contents.matches("<!-- tower:mcp:start -->").count(), 1);
    assert_eq!(contents.matches("<!-- tower:mcp:end -->").count(), 1);
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("{}: updated\n", selected.display())
    );
    assert_no_owned_instruction_siblings(workspace.path());
}
