mod owned {
    #![allow(dead_code)]

    use std::collections::BTreeMap;
    use std::ffi::OsStr;
    use std::fs::File;
    use std::io::Read;
    use std::path::{Component, Path, PathBuf};
    use std::time::Duration;

    use ignore::Match;
    use ignore::gitignore::GitignoreBuilder;
    use serde::{Deserialize, Serialize};

    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
    pub struct RelativePath(String);

    impl RelativePath {
        pub fn new(path: impl Into<String>) -> Self {
            Self(path.into())
        }

        pub fn as_str(&self) -> &str {
            &self.0
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Position {
        pub line: u32,
        pub character: u32,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Range {
        pub start: Position,
        pub end: Position,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Severity {
        Error,
        Warning,
        Information,
        Hint,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Diagnostic {
        pub range: Range,
        pub severity: Severity,
        pub message: String,
        pub source: Option<String>,
        pub code: Option<String>,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Location {
        pub path: RelativePath,
        pub range: Range,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Hover {
        pub contents: String,
        pub range: Option<Range>,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Symbol {
        pub name: String,
        pub kind: String,
        pub range: Range,
        pub selection_range: Range,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum CodeIntelError {
        Unsupported,
        Backend(String),
    }

    impl std::fmt::Display for CodeIntelError {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Unsupported => {
                    formatter.write_str("no code-intelligence backend for this file type")
                }
                Self::Backend(message) => {
                    write!(formatter, "code-intelligence backend error: {message}")
                }
            }
        }
    }

    impl std::error::Error for CodeIntelError {}

    pub trait CodeIntelligencePort: Send + Sync {
        fn check(&self, path: &RelativePath, text: &str)
        -> Result<Vec<Diagnostic>, CodeIntelError>;
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct PrepareRenameResult {
        pub range: Option<Range>,
        pub placeholder: Option<String>,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum RenameNavigationError {
        NotRenameable,
        UnsupportedLanguage,
        Backend(String),
    }

    pub trait NavigationPort: Send + Sync {
        fn definition(
            &self,
            path: &RelativePath,
            text: &str,
            position: Position,
        ) -> Result<Vec<Location>, CodeIntelError>;
        fn implementations(
            &self,
            path: &RelativePath,
            text: &str,
            position: Position,
        ) -> Result<Vec<Location>, CodeIntelError>;
        fn references(
            &self,
            path: &RelativePath,
            text: &str,
            position: Position,
        ) -> Result<Vec<Location>, CodeIntelError>;
        fn hover(
            &self,
            path: &RelativePath,
            text: &str,
            position: Position,
        ) -> Result<Option<Hover>, CodeIntelError>;
        fn document_symbols(
            &self,
            path: &RelativePath,
            text: &str,
        ) -> Result<Vec<Symbol>, CodeIntelError>;
        fn prepare_rename(
            &self,
            path: &RelativePath,
            text: &str,
            position: Position,
        ) -> Result<PrepareRenameResult, RenameNavigationError>;
    }

    pub trait DocumentSyncPort: Send + Sync {
        fn serves(&self, path: &RelativePath) -> bool;
        fn document_opened(&self, path: &RelativePath, text: &str);
        fn document_changed(&self, path: &RelativePath, text: &str);
        fn document_closed(&self, path: &RelativePath);
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum PathExclusionDecision {
        Allowed,
        Excluded(PathExclusionReason),
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum PathExclusionReason {
        Policy,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum PathExclusionError {
        OutsideWorkspace,
        SymlinkEscape,
        PolicyEvaluation,
    }

    pub trait PathExclusionPort: Send + Sync {
        fn classify(
            &self,
            path: &RelativePath,
        ) -> Result<PathExclusionDecision, PathExclusionError>;
    }

    pub struct WorkspacePathExclusion {
        root: PathBuf,
    }

    impl WorkspacePathExclusion {
        pub fn new(root: PathBuf) -> Result<Self, PathExclusionError> {
            let root = root
                .canonicalize()
                .map_err(|_| PathExclusionError::PolicyEvaluation)?;
            if !root.is_dir() {
                return Err(PathExclusionError::PolicyEvaluation);
            }
            Ok(Self { root })
        }

        fn validate_containment(&self, path: &RelativePath) -> Result<PathBuf, PathExclusionError> {
            let relative = Path::new(path.as_str());
            if relative.components().any(|component| {
                matches!(
                    component,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            }) {
                return Err(PathExclusionError::OutsideWorkspace);
            }
            let candidate = self.root.join(relative);
            let mut existing = candidate.as_path();
            while !existing.exists() {
                existing = existing
                    .parent()
                    .ok_or(PathExclusionError::OutsideWorkspace)?;
            }
            let canonical = existing
                .canonicalize()
                .map_err(|_| PathExclusionError::PolicyEvaluation)?;
            if !canonical.starts_with(&self.root) {
                return Err(PathExclusionError::SymlinkEscape);
            }
            Ok(candidate)
        }

        fn ignore_match(
            &self,
            candidate: &Path,
            is_dir: bool,
        ) -> Result<Match<()>, PathExclusionError> {
            let relative_parent = candidate
                .parent()
                .and_then(|parent| parent.strip_prefix(&self.root).ok())
                .ok_or(PathExclusionError::OutsideWorkspace)?;
            let mut directory = self.root.clone();
            let mut result = match_ignore_file(&directory, candidate, is_dir, Match::None)?;
            for component in relative_parent.components() {
                directory.push(component);
                result = match_ignore_file(&directory, candidate, is_dir, result)?;
            }
            Ok(result)
        }
    }

    fn match_ignore_file(
        directory: &Path,
        candidate: &Path,
        is_dir: bool,
        previous: Match<()>,
    ) -> Result<Match<()>, PathExclusionError> {
        let ignore_file = directory.join(".towerignore");
        if !ignore_file.is_file() {
            return Ok(previous);
        }
        let mut builder = GitignoreBuilder::new(directory);
        if builder.add(ignore_file).is_some() {
            return Err(PathExclusionError::PolicyEvaluation);
        }
        let matcher = builder
            .build()
            .map_err(|_| PathExclusionError::PolicyEvaluation)?;
        Ok(
            match matcher.matched_path_or_any_parents(candidate, is_dir) {
                Match::None => previous,
                matched => matched.map(|_| ()),
            },
        )
    }

    impl PathExclusionPort for WorkspacePathExclusion {
        fn classify(
            &self,
            path: &RelativePath,
        ) -> Result<PathExclusionDecision, PathExclusionError> {
            let candidate = self.validate_containment(path)?;
            let excluded = path
                .as_str()
                .split('/')
                .any(|part| part == ".git" || part.starts_with('.'))
                || path.as_str().ends_with(".tmp_write")
                || path.as_str().contains(".fmt.tmp");
            if excluded {
                return Ok(PathExclusionDecision::Excluded(PathExclusionReason::Policy));
            }
            let relative_parent = candidate
                .parent()
                .and_then(|parent| parent.strip_prefix(&self.root).ok())
                .ok_or(PathExclusionError::OutsideWorkspace)?;
            let mut ancestor = self.root.clone();
            for component in relative_parent.components() {
                ancestor.push(component);
                if self.ignore_match(&ancestor, true)?.is_ignore() {
                    return Ok(PathExclusionDecision::Excluded(PathExclusionReason::Policy));
                }
            }
            if self.ignore_match(&candidate, false)?.is_ignore() {
                return Ok(PathExclusionDecision::Excluded(PathExclusionReason::Policy));
            }
            Ok(PathExclusionDecision::Allowed)
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum LspInitializeError {
        MissingConfiguration,
        InvalidConfiguration,
    }

    #[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
    pub struct LspServerConfig {
        pub command: String,
        pub extensions: Vec<String>,
        #[serde(default)]
        pub args: Vec<String>,
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct LspConfig {
        pub servers: BTreeMap<String, LspServerConfig>,
        pub idle_timeout: Option<Duration>,
    }

    impl LspConfig {
        pub fn for_extension(&self, extension: &str) -> Option<&LspServerConfig> {
            self.servers
                .values()
                .find(|server| server.extensions.iter().any(|item| item == extension))
        }
    }

    #[derive(Deserialize)]
    struct InitializePayload {
        servers: BTreeMap<String, LspServerConfig>,
        idle_timeout_secs: Option<u64>,
    }

    pub fn decode_lsp_initialize_config(
        payload: Option<&serde_json::Value>,
    ) -> Result<LspConfig, LspInitializeError> {
        let payload = payload.ok_or(LspInitializeError::MissingConfiguration)?;
        let payload: InitializePayload = serde_json::from_value(payload.clone())
            .map_err(|_| LspInitializeError::InvalidConfiguration)?;
        Ok(LspConfig {
            servers: payload.servers,
            idle_timeout: payload.idle_timeout_secs.map(Duration::from_secs),
        })
    }

    pub fn decode_diagnostics_timeout(
        payload: Option<&serde_json::Value>,
    ) -> Result<Option<Duration>, LspInitializeError> {
        let Some(value) = payload
            .and_then(|config| config.get("diagnostics_timeout_secs"))
            .filter(|value| !value.is_null())
        else {
            return Ok(None);
        };
        let seconds = value
            .as_u64()
            .filter(|seconds| *seconds > 0)
            .ok_or(LspInitializeError::InvalidConfiguration)?;
        let timeout = Duration::from_secs(seconds);
        std::time::Instant::now()
            .checked_add(timeout)
            .ok_or(LspInitializeError::InvalidConfiguration)?;
        Ok(Some(timeout))
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum LspCommandError {
        InvalidCommand,
        ServerMissing,
        ServerNotExecutable,
        ServerLaunchFailed,
    }

    pub struct ResolvedLspCommand {
        pub executable: PathBuf,
    }

    pub fn resolve_lsp_command(
        command: &str,
        workspace_root: &Path,
        search_path: Option<&OsStr>,
    ) -> Result<ResolvedLspCommand, LspCommandError> {
        if command.trim().is_empty() {
            return Err(LspCommandError::InvalidCommand);
        }
        let command_path = Path::new(command);
        if is_explicit_path(command, command_path) {
            let candidate = if command_path.is_absolute() {
                command_path.to_path_buf()
            } else {
                workspace_root.join(command_path)
            };
            return validate_executable(&candidate);
        }
        let search_path = search_path.ok_or(LspCommandError::ServerMissing)?;
        let mut detected_error = None;
        for directory in std::env::split_paths(search_path) {
            let directory = if directory.is_absolute() {
                directory
            } else {
                workspace_root.join(directory)
            };
            for candidate in executable_candidates(command_path) {
                match validate_executable(&directory.join(candidate)) {
                    Ok(resolved) => return Ok(resolved),
                    Err(LspCommandError::ServerMissing) => {}
                    Err(error) => {
                        detected_error.get_or_insert(error);
                    }
                }
            }
        }
        Err(detected_error.unwrap_or(LspCommandError::ServerMissing))
    }

    fn is_explicit_path(command: &str, path: &Path) -> bool {
        path.is_absolute()
            || path.components().count() > 1
            || matches!(command, "." | "..")
            || command.chars().any(std::path::is_separator)
    }

    #[cfg(not(windows))]
    fn executable_candidates(command: &Path) -> Vec<PathBuf> {
        vec![command.to_path_buf()]
    }

    #[cfg(windows)]
    fn executable_candidates(command: &Path) -> Vec<PathBuf> {
        if command.extension().is_some() {
            return vec![command.to_path_buf()];
        }
        let extensions = std::env::var_os("PATHEXT")
            .map(|value| {
                value
                    .to_string_lossy()
                    .split(';')
                    .filter(|extension| !extension.is_empty())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .filter(|extensions| !extensions.is_empty())
            .unwrap_or_else(|| [".COM", ".EXE", ".BAT", ".CMD"].map(str::to_owned).to_vec());
        std::iter::once(command.to_path_buf())
            .chain(extensions.into_iter().map(|extension| {
                let mut candidate = command.as_os_str().to_os_string();
                candidate.push(extension);
                PathBuf::from(candidate)
            }))
            .collect()
    }

    fn validate_executable(path: &Path) -> Result<ResolvedLspCommand, LspCommandError> {
        let metadata = match path.metadata() {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(LspCommandError::ServerMissing);
            }
            Err(_) => return Err(LspCommandError::ServerLaunchFailed),
        };
        if !metadata.is_file() || !has_execute_permission(&metadata) {
            return Err(LspCommandError::ServerNotExecutable);
        }
        match probe_executable_format(path) {
            Ok(true) => {}
            Ok(false) => return Err(LspCommandError::ServerNotExecutable),
            Err(error) if probe_failure_allows_execution(&error) => {}
            Err(_) => return Err(LspCommandError::ServerLaunchFailed),
        }
        let executable =
            std::path::absolute(path).map_err(|_| LspCommandError::ServerLaunchFailed)?;
        Ok(ResolvedLspCommand { executable })
    }

    #[cfg(unix)]
    fn has_execute_permission(metadata: &std::fs::Metadata) -> bool {
        use std::os::unix::fs::PermissionsExt as _;
        metadata.permissions().mode() & 0o111 != 0
    }

    #[cfg(not(unix))]
    fn has_execute_permission(_metadata: &std::fs::Metadata) -> bool {
        true
    }

    fn probe_executable_format(path: &Path) -> std::io::Result<bool> {
        let mut header = [0_u8; 4];
        let mut file = File::open(path)?;
        let read = file.read(&mut header)?;
        Ok(read >= 2
            && (header.starts_with(b"#!")
                || header.starts_with(b"MZ")
                || (read == header.len()
                    && matches!(
                        header,
                        [0x7f, b'E', b'L', b'F']
                            | [0xfe, 0xed, 0xfa, 0xce]
                            | [0xfe, 0xed, 0xfa, 0xcf]
                            | [0xce, 0xfa, 0xed, 0xfe]
                            | [0xcf, 0xfa, 0xed, 0xfe]
                            | [0xca, 0xfe, 0xba, 0xbe]
                            | [0xbe, 0xba, 0xfe, 0xca]
                    ))))
    }

    #[cfg(unix)]
    fn probe_failure_allows_execution(error: &std::io::Error) -> bool {
        error.kind() == std::io::ErrorKind::PermissionDenied
    }

    #[cfg(not(unix))]
    fn probe_failure_allows_execution(_error: &std::io::Error) -> bool {
        false
    }

    pub fn compute_content_version(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let digest = Sha256::digest(bytes);
        let mut result = String::with_capacity(64);
        for byte in digest {
            result.push(HEX[(byte >> 4) as usize] as char);
            result.push(HEX[(byte & 0x0f) as usize] as char);
        }
        result
    }
}

pub use owned::*;

#[cfg(test)]
mod production_tests {
    use std::ffi::OsString;
    use std::fs;

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;

    use tempfile::TempDir;

    use super::owned::{
        PathExclusionDecision, PathExclusionPort, RelativePath, WorkspacePathExclusion,
        resolve_lsp_command,
    };

    #[test]
    fn extension_owned_path_policy_honors_nested_towerignore_rules() {
        let workspace = TempDir::new().expect("workspace fixture must be created");
        fs::create_dir_all(workspace.path().join("private/nested"))
            .expect("nested fixture directory must be created");
        fs::write(workspace.path().join(".towerignore"), "private/**\n")
            .expect("root ignore policy must be written");
        fs::write(
            workspace.path().join("private/nested/secret.rs"),
            "fn secret() {}\n",
        )
        .expect("ignored fixture must be written");

        let policy = WorkspacePathExclusion::new(workspace.path().to_path_buf())
            .expect("workspace policy must initialize");

        assert!(matches!(
            policy.classify(&RelativePath::new("private/nested/secret.rs")),
            Ok(PathExclusionDecision::Excluded(_))
        ));
    }

    #[test]
    fn extension_owned_command_resolution_anchors_relative_path_entries_to_workspace() {
        let workspace = TempDir::new().expect("workspace fixture must be created");
        let bin = workspace.path().join("tools");
        fs::create_dir_all(&bin).expect("tool directory must be created");
        let executable = bin.join("language-server");
        fs::write(&executable, b"#!/bin/sh\nexit 0\n").expect("tool fixture must be written");
        #[cfg(unix)]
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755))
            .expect("tool fixture must be executable");

        let resolved = resolve_lsp_command(
            "language-server",
            workspace.path(),
            Some(&OsString::from("tools")),
        )
        .expect("relative PATH entries must resolve from the verified workspace root");

        assert_eq!(resolved.executable, executable);
    }

    #[cfg(windows)]
    #[test]
    fn extension_owned_command_resolution_expands_windows_pathext() {
        let workspace = TempDir::new().expect("workspace fixture must be created");
        let executable = workspace.path().join("language-server.exe");
        fs::write(&executable, b"MZfixture").expect("tool fixture must be written");
        let resolved = resolve_lsp_command(
            "language-server",
            workspace.path(),
            Some(workspace.path().as_os_str()),
        )
        .expect("bare commands must resolve executable PATHEXT candidates");
        assert_eq!(resolved.executable, executable);
    }
}
