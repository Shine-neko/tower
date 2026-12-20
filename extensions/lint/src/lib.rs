#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

use extension_protocol::{
    ProtocolError, WorkspaceApplyEditsErrorCode, WorkspaceApplyEditsRequest,
    WorkspaceApplyEditsResult, WorkspaceEditSpan, WorkspaceReadFailure, WorkspaceReadResult,
};
use extension_sdk::{Event, HostCallError, HostContext, InitParams, Plugin, PluginError, Value};
use serde::de::DeserializeOwned;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::config::LintConfig;
use crate::diagnostics::{LintDiagnostic, severity_json};
use crate::fixes::{FixApplicability, LintByteEdit, LintFix};
use crate::protocol::{
    CheckRequest, CheckResult, FixPreviewDto, FixPreviewEditDto, FixRequest, FixResult,
    FixToolErrorResponse, LintDiagnosticDto, LintToolErrorResponse, SkippedFixDto,
    SkippedFixReason,
};
use crate::runner::{LintToolError, RunRequest, run_linter, run_linter_fixes};

pub mod config;
pub mod diagnostics;
pub mod fixes;
pub mod parsers;
pub mod protocol;
pub mod runner;

const TOOL_BINDINGS: &[&str] = &["check", "fix"];
const INVALID_PARAMS: i32 = -32_602;
const METHOD_NOT_FOUND: i32 = -32_601;
const INTERNAL_ERROR: i32 = -32_000;

#[derive(Default)]
pub struct LintPlugin {
    config: Option<Result<LintConfig, String>>,
}

impl Plugin for LintPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        TOOL_BINDINGS
    }

    fn initialize(
        &mut self,
        _params: &InitParams,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        self.config = load_config(host)?;
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        match name {
            "check" => {
                let request = parse_params::<CheckRequest>(params, "lint check")?;
                let result = check_lint(request, self.config()?, host)?;
                serialize_result(result)
            }
            "fix" => {
                let request = parse_params::<FixRequest>(params, "lint fix")?;
                match fix_lint(request, self.config()?, host)? {
                    Ok(result) => serialize_result(result),
                    Err(error) => serialize_result(json!({ "error": error.into_response() })),
                }
            }
            _ => Err(protocol_error(METHOD_NOT_FOUND, "unknown lint tool")),
        }
    }

    fn deliver_event(
        &mut self,
        _event: Event,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        Ok(())
    }
}

impl LintPlugin {
    fn config(&self) -> Result<&Result<LintConfig, String>, PluginError> {
        self.config.as_ref().ok_or_else(internal_error)
    }
}

fn parse_params<T: DeserializeOwned>(
    params: Value,
    operation: &'static str,
) -> Result<T, PluginError> {
    if !params.is_object() {
        return Err(protocol_error(
            INVALID_PARAMS,
            "invalid lint tool parameters",
        ));
    }
    serde_json::from_value(params).map_err(|_| protocol_error(INVALID_PARAMS, operation))
}

fn serialize_result(value: impl serde::Serialize) -> Result<Value, PluginError> {
    serde_json::to_value(value).map_err(|_| internal_error())
}

fn check_lint(
    request: CheckRequest,
    config: &Result<LintConfig, String>,
    host: &mut dyn HostContext,
) -> Result<CheckResult, PluginError> {
    let config = match config {
        Ok(config) => config,
        Err(message) => {
            return Ok(CheckResult {
                supported: false,
                diagnostics: Vec::new(),
                error: Some(LintToolErrorResponse {
                    code: "lint_invalid_config".to_owned(),
                    message: message.clone(),
                    detail: None,
                }),
            });
        }
    };
    if config.is_empty() {
        return Ok(unsupported_check());
    }

    let deadline =
        match OperationDeadline::from_timeout_secs(timeout_for(config, request.path.as_deref())) {
            Ok(deadline) => deadline,
            Err(error) => return Ok(check_failure(error)),
        };

    if let Some(path) = request.path {
        check_one(&path, config, host, deadline)
    } else {
        check_workspace(config, host, deadline)
    }
}

fn check_workspace(
    config: &LintConfig,
    host: &mut dyn HostContext,
    deadline: OperationDeadline,
) -> Result<CheckResult, PluginError> {
    let mut paths = host.list_files().map_err(|_| sanitized_host_error(host))?;
    paths.sort();
    let mut diagnostics = Vec::new();
    let mut supported = false;
    for path in paths {
        if config.command_for_path(&path).is_none() {
            continue;
        }
        let result = check_one(&path, config, host, deadline)?;
        if result.error.is_some() {
            return Ok(result);
        }
        supported |= result.supported;
        diagnostics.extend(result.diagnostics);
    }
    sort_diagnostics(&mut diagnostics);
    Ok(CheckResult {
        supported,
        diagnostics,
        error: None,
    })
}

fn check_one(
    path: &str,
    config: &LintConfig,
    host: &mut dyn HostContext,
    deadline: OperationDeadline,
) -> Result<CheckResult, PluginError> {
    let Some((_, command)) = config.command_for_path(path) else {
        return Ok(unsupported_check());
    };
    let content = read_workspace_file(host, path)?;
    let timeout = match deadline.remaining("check") {
        Ok(timeout) => timeout,
        Err(error) => return Ok(check_failure(error)),
    };
    match run_linter(RunRequest {
        config: command,
        workspace_root: &workspace_root(),
        target_path: Some(path),
        stdin_content: Some(&content),
        timeout,
    }) {
        Ok(outcome) => {
            let mut diagnostics = outcome
                .diagnostics
                .into_iter()
                .map(diagnostic_to_dto)
                .collect::<Vec<_>>();
            sort_diagnostics(&mut diagnostics);
            Ok(CheckResult {
                supported: outcome.supported,
                diagnostics,
                error: None,
            })
        }
        Err(LintToolError::Timeout { .. }) => Ok(check_failure(deadline.timeout_failure("check"))),
        Err(error) => Ok(CheckResult {
            supported: false,
            diagnostics: Vec::new(),
            error: Some(lint_error_response(error)),
        }),
    }
}

fn fix_lint(
    request: FixRequest,
    config: &Result<LintConfig, String>,
    host: &mut dyn HostContext,
) -> Result<Result<FixResult, FixFailure>, PluginError> {
    if let Some(path) = request.path.as_deref()
        && !valid_workspace_path(path)
    {
        return Ok(Err(FixFailure::new(
            "lint_fix_invalid_request",
            "invalid path",
        )));
    }
    let config = match config {
        Ok(config) => config,
        Err(message) => {
            return Ok(Err(FixFailure::new("lint_fix_unavailable", message)));
        }
    };
    if config.is_empty() {
        return Ok(Err(FixFailure::new(
            "lint_fix_unavailable",
            "missing lint configuration",
        )));
    }
    let deadline =
        match OperationDeadline::from_timeout_secs(timeout_for(config, request.path.as_deref())) {
            Ok(deadline) => deadline,
            Err(error) => return Ok(Err(error)),
        };

    let mut paths = if let Some(path) = request.path.clone() {
        vec![path]
    } else {
        host.list_files().map_err(|_| sanitized_host_error(host))?
    };
    paths.sort();

    let mut plans = Vec::new();
    for path in paths {
        let Some((_, command)) = config.command_for_path(&path) else {
            continue;
        };
        let content = read_workspace_file(host, &path)?;
        let expected_version = content_hash(content.as_bytes());
        let timeout = match deadline.remaining("fix") {
            Ok(timeout) => timeout,
            Err(error) => return Ok(Err(error)),
        };
        let outcome = match run_linter_fixes(RunRequest {
            config: command,
            workspace_root: &workspace_root(),
            target_path: Some(&path),
            stdin_content: Some(&content),
            timeout,
        }) {
            Ok(outcome) => outcome,
            Err(LintToolError::Timeout { .. }) => {
                return Ok(Err(deadline.timeout_failure("fix")));
            }
            Err(error) => {
                return Ok(Err(FixFailure::new(
                    "lint_fix_unavailable",
                    lint_error_message(error),
                )));
            }
        };
        if outcome.supported {
            plans.push(FileFixPlan {
                path,
                expected_version,
                fixes: outcome.fixes,
            });
        }
    }

    let mut result = FixResult::default();
    let mut changed_files = BTreeSet::new();
    for plan in plans {
        if let Err(error) = apply_fix_plan(
            plan,
            request.unsafe_fixes,
            request.dry_run,
            host,
            &mut result,
            &mut changed_files,
        ) {
            return Ok(Err(error));
        }
    }
    result.files_changed = changed_files.len();
    if !request.dry_run && result.files_changed > 0 {
        let follow_up = if let Some(path) = request.path {
            check_one(&path, config, host, deadline)
        } else {
            check_workspace(config, host, deadline)
        };
        let follow_up = match follow_up {
            Ok(result) => result,
            Err(_) => {
                return Ok(Err(FixFailure::new(
                    "lint_fix_apply_failed",
                    "edits were applied before the follow-up lint check failed",
                )));
            }
        };
        if let Some(error) = follow_up.error {
            if error.code == "lint_timeout" {
                return Ok(Err(deadline.timeout_failure("fix")));
            }
            return Ok(Err(FixFailure {
                code: "lint_fix_apply_failed",
                message: "edits were applied before the follow-up lint check failed".to_owned(),
                detail: None,
            }));
        }
        result.remaining_diagnostics = follow_up.diagnostics;
    }
    sort_diagnostics(&mut result.remaining_diagnostics);
    Ok(Ok(result))
}

struct FileFixPlan {
    path: String,
    expected_version: String,
    fixes: Vec<LintFix>,
}

struct PreparedFix {
    fix: LintFix,
    edits: Vec<LintByteEdit>,
}

fn apply_fix_plan(
    plan: FileFixPlan,
    unsafe_fixes: bool,
    dry_run: bool,
    host: &mut dyn HostContext,
    result: &mut FixResult,
    changed_files: &mut BTreeSet<String>,
) -> Result<(), FixFailure> {
    let (prepared, mut skipped) = prepare_fixes(plan.fixes, unsafe_fixes, &plan.path);
    result.fixes_skipped.append(&mut skipped);
    if prepared.is_empty() {
        return Ok(());
    }
    let edits = prepared
        .iter()
        .flat_map(|fix| &fix.edits)
        .map(|edit| WorkspaceEditSpan {
            path: plan.path.clone(),
            start_byte: edit.start_byte,
            end_byte: edit.end_byte,
            replacement: edit.replacement.clone(),
            base_hash: Some(plan.expected_version.clone()),
        })
        .collect();
    let response = host
        .request_apply_edits(WorkspaceApplyEditsRequest {
            edits,
            dry_run: Some(dry_run),
        })
        .map_err(|_| FixFailure::new("lint_fix_apply_failed", "failed to apply lint fixes"))?;
    map_apply_result(
        &plan.path,
        &prepared,
        response,
        dry_run,
        result,
        changed_files,
    )
}

fn map_apply_result(
    path: &str,
    prepared: &[PreparedFix],
    response: WorkspaceApplyEditsResult,
    dry_run: bool,
    result: &mut FixResult,
    changed_files: &mut BTreeSet<String>,
) -> Result<(), FixFailure> {
    for file in response.per_file {
        if let Some(error) = file.error {
            let reason = match error.code {
                WorkspaceApplyEditsErrorCode::Conflict => Some(SkippedFixReason::CasConflict),
                WorkspaceApplyEditsErrorCode::InvalidRange => Some(SkippedFixReason::InvalidRange),
                WorkspaceApplyEditsErrorCode::CapabilityDenied
                | WorkspaceApplyEditsErrorCode::InvalidPath
                | WorkspaceApplyEditsErrorCode::EmptyEdits
                | WorkspaceApplyEditsErrorCode::OverlappingSpans
                | WorkspaceApplyEditsErrorCode::Unsupported
                | WorkspaceApplyEditsErrorCode::Internal => None,
            };
            if let Some(reason) = reason {
                result.fixes_skipped.extend(
                    prepared
                        .iter()
                        .map(|fix| skipped_fix(&fix.fix, reason.clone(), true)),
                );
                continue;
            }
            return Err(FixFailure::new(
                "lint_fix_apply_failed",
                "host rejected lint fixes",
            ));
        }
        if file.applied || file.edits_applied > 0 {
            result.fixes_applied += prepared.len();
            if !dry_run {
                changed_files.insert(path.to_owned());
            }
        }
        if dry_run && let Some(preview_content) = file.preview {
            result.previews.push(FixPreviewDto {
                path: path.to_owned(),
                edits: prepared
                    .iter()
                    .flat_map(|fix| &fix.edits)
                    .map(|edit| FixPreviewEditDto {
                        start_byte: edit.start_byte,
                        end_byte: edit.end_byte,
                        replacement: edit.replacement.clone(),
                    })
                    .collect(),
                preview_content,
            });
        }
    }
    Ok(())
}

fn prepare_fixes(
    fixes: Vec<LintFix>,
    unsafe_fixes: bool,
    target_path: &str,
) -> (Vec<PreparedFix>, Vec<SkippedFixDto>) {
    let mut prepared = Vec::new();
    let mut skipped = Vec::new();
    let mut accepted = Vec::<LintByteEdit>::new();
    for fix in fixes {
        if fix.path != target_path {
            skipped.push(skipped_fix(&fix, SkippedFixReason::Unsupported, true));
            continue;
        }
        match fix.applicability {
            FixApplicability::Unsupported => {
                skipped.push(skipped_fix(&fix, SkippedFixReason::Unsupported, false));
            }
            FixApplicability::Unsafe if !unsafe_fixes => {
                skipped.push(skipped_fix(&fix, SkippedFixReason::Unsafe, true));
            }
            FixApplicability::Safe | FixApplicability::Unsafe => {
                let conflicts = fix.edits.iter().enumerate().any(|(index, edit)| {
                    accepted.iter().any(|other| edits_conflict(edit, other))
                        || fix
                            .edits
                            .iter()
                            .skip(index + 1)
                            .any(|other| edits_conflict(edit, other))
                });
                if conflicts {
                    skipped.push(skipped_fix(&fix, SkippedFixReason::Conflict, true));
                } else if !fix.edits.is_empty() {
                    let edits = fix.edits.clone();
                    accepted.extend(edits.clone());
                    prepared.push(PreparedFix { fix, edits });
                }
            }
        }
    }
    (prepared, skipped)
}

fn edits_conflict(left: &LintByteEdit, right: &LintByteEdit) -> bool {
    left.start_byte < right.end_byte && right.start_byte < left.end_byte
}

fn skipped_fix(fix: &LintFix, reason: SkippedFixReason, supported_fix: bool) -> SkippedFixDto {
    SkippedFixDto {
        path: fix.path.clone(),
        reason,
        diagnostic: Some(diagnostic_to_dto(fix.diagnostic.clone())),
        supported_fix,
    }
}

fn load_config(
    host: &mut dyn HostContext,
) -> Result<Option<Result<LintConfig, String>>, PluginError> {
    match host.read_file(".tower/config.toml") {
        Ok(WorkspaceReadResult::Ok { content }) => Ok(Some(LintConfig::parse(&content))),
        Ok(WorkspaceReadResult::Error {
            kind: WorkspaceReadFailure::NotFound,
        }) => Ok(Some(Ok(LintConfig::default()))),
        Err(HostCallError::CapabilityDenied { .. }) => Ok(None),
        Ok(WorkspaceReadResult::Error { .. }) | Err(_) => Err(sanitized_host_error(host)),
    }
}

fn read_workspace_file(host: &mut dyn HostContext, path: &str) -> Result<String, PluginError> {
    match host.read_file(path) {
        Ok(WorkspaceReadResult::Ok { content }) => Ok(content),
        Err(HostCallError::CapabilityDenied { .. }) => Err(internal_error()),
        Ok(WorkspaceReadResult::Error { .. }) | Err(_) => Err(sanitized_host_error(host)),
    }
}

fn timeout_for(config: &LintConfig, path: Option<&str>) -> Option<u64> {
    path.map_or_else(
        || {
            config
                .commands
                .values()
                .filter_map(|command| command.timeout_secs)
                .min()
        },
        |path| {
            config
                .command_for_path(path)
                .and_then(|(_, command)| command.timeout_secs)
        },
    )
}

#[derive(Clone, Copy)]
struct OperationDeadline {
    deadline: Option<Instant>,
    budget_ms: Option<u64>,
}

impl OperationDeadline {
    fn from_timeout_secs(timeout_secs: Option<u64>) -> Result<Self, FixFailure> {
        let Some(seconds) = timeout_secs else {
            return Ok(Self {
                deadline: None,
                budget_ms: None,
            });
        };
        let budget_ms = seconds
            .checked_mul(1_000)
            .ok_or_else(|| FixFailure::new("lint_invalid_config", "lint timeout is too large"))?;
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(seconds))
            .ok_or_else(|| {
                FixFailure::new(
                    "lint_invalid_config",
                    "lint timeout deadline is not representable",
                )
            })?;
        Ok(Self {
            deadline: Some(deadline),
            budget_ms: Some(budget_ms),
        })
    }

    fn remaining(self, operation: &'static str) -> Result<Option<Duration>, FixFailure> {
        let Some(deadline) = self.deadline else {
            return Ok(None);
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(self.timeout_failure(operation));
        }
        Ok(Some(remaining))
    }

    fn timeout_failure(self, operation: &'static str) -> FixFailure {
        FixFailure {
            code: "lint_timeout",
            message: "lint command timed out".to_owned(),
            detail: Some(extension_protocol::TimeoutDetail {
                operation: operation.to_owned(),
                layer: "subprocess".to_owned(),
                budget_ms: self
                    .budget_ms
                    .expect("an expired lint deadline has an original budget"),
            }),
        }
    }
}

struct FixFailure {
    code: &'static str,
    message: String,
    detail: Option<extension_protocol::TimeoutDetail>,
}

impl FixFailure {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            detail: None,
        }
    }

    fn into_response(self) -> FixToolErrorResponse {
        FixToolErrorResponse {
            code: self.code.to_owned(),
            message: self.message,
            detail: self.detail,
        }
    }
}

fn check_failure(error: FixFailure) -> CheckResult {
    CheckResult {
        supported: false,
        diagnostics: Vec::new(),
        error: Some(LintToolErrorResponse {
            code: error.code.to_owned(),
            message: error.message,
            detail: error.detail,
        }),
    }
}

fn lint_error_response(error: LintToolError) -> LintToolErrorResponse {
    let code = error.code().to_owned();
    let (message, detail) = match error {
        LintToolError::Timeout { detail } => ("lint command timed out".to_owned(), Some(detail)),
        other => (lint_error_message(other), None),
    };
    LintToolErrorResponse {
        code,
        message,
        detail,
    }
}

fn lint_error_message(error: LintToolError) -> String {
    match error {
        LintToolError::MissingBinary { .. } => "lint command is unavailable".to_owned(),
        LintToolError::UnparseableOutput => "lint output could not be parsed".to_owned(),
        LintToolError::NonzeroExit { .. } => "lint command exited with errors".to_owned(),
        LintToolError::Timeout { .. } => "lint command timed out".to_owned(),
        LintToolError::InvalidConfig(message) => message,
    }
}

fn diagnostic_to_dto(diagnostic: LintDiagnostic) -> LintDiagnosticDto {
    let range = diagnostic.diagnostic.range;
    LintDiagnosticDto {
        path: diagnostic.path,
        line: range.start.line,
        character: range.start.character,
        end_line: range.end.line,
        end_character: range.end.character,
        severity: severity_json(diagnostic.diagnostic.severity).to_owned(),
        code: diagnostic.diagnostic.code,
        message: diagnostic.diagnostic.message,
        source: diagnostic.diagnostic.source,
    }
}

fn unsupported_check() -> CheckResult {
    CheckResult {
        supported: false,
        diagnostics: Vec::new(),
        error: None,
    }
}

fn sort_diagnostics(diagnostics: &mut [LintDiagnosticDto]) {
    diagnostics.sort_by(|left, right| {
        (
            left.path.as_str(),
            left.line,
            left.character,
            left.message.as_str(),
        )
            .cmp(&(
                right.path.as_str(),
                right.line,
                right.character,
                right.message.as_str(),
            ))
    });
}

fn content_hash(content: &[u8]) -> String {
    use std::fmt::Write as _;

    Sha256::digest(content)
        .iter()
        .fold(String::with_capacity(64), |mut output, byte| {
            write!(output, "{byte:02x}").expect("writing to a String cannot fail");
            output
        })
}

fn valid_workspace_path(path: &str) -> bool {
    let has_windows_drive_prefix =
        matches!(path.as_bytes(), [drive, b':', ..] if drive.is_ascii_alphabetic());
    let workspace_path = Path::new(path);
    !workspace_path.as_os_str().is_empty()
        && !workspace_path.is_absolute()
        && !has_windows_drive_prefix
        && !path.contains('\\')
        && workspace_path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

fn workspace_root() -> PathBuf {
    std::env::var_os("TOWER_WORKSPACE")
        .map(PathBuf::from)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."))
}

fn sanitized_host_error(host: &mut dyn HostContext) -> PluginError {
    let _ = host.log("warn", "lint host operation failed");
    internal_error()
}

fn internal_error() -> PluginError {
    protocol_error(INTERNAL_ERROR, "lint operation failed")
}

fn protocol_error(code: i32, message: &'static str) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.to_owned(),
            data: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::LintPlugin;
    use extension_protocol::{
        Capability, HostCall, InitParams, PROTOCOL_VERSION, PerFileEditResult,
        WorkspaceApplyEditsError, WorkspaceApplyEditsErrorCode, WorkspaceApplyEditsResult,
    };
    use extension_sdk::{
        HostCallError, HostOperation, InMemoryHostResult, InMemoryTestHost, PluginError,
    };
    use serde_json::json;

    const SOURCE: &str = "let old = 1;\n";
    const SOURCE_HASH: &str = "3627f93f1ec4d9bd62c37689babddaec02c3e192208105123a12d2aafa6b8931";
    const RUSTC_CONFIG: &str = r#"
[lint.fixture]
command = "/bin/echo"
args = ['{"reason":"compiler-message","message":{"message":"replace old","level":"warning","spans":[{"file_name":"src/lib.rs","is_primary":true,"line_start":1,"column_start":5,"line_end":1,"column_end":8,"byte_start":4,"byte_end":7,"suggested_replacement":"new","applicability":"MachineApplicable"}]}}']
extensions = ["rs"]
format = "rustc-json"
target = "none"
source = "fixture-lint"
"#;

    fn init_params() -> InitParams {
        InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "lint-unit-contract".to_owned(),
            extension_config: None,
        }
    }

    fn host(
        capabilities: impl IntoIterator<Item = Capability>,
        config: &str,
    ) -> InMemoryTestHost<LintPlugin> {
        let mut host = InMemoryTestHost::new(
            LintPlugin::default(),
            capabilities,
            [
                (".tower/config.toml".to_owned(), config.to_owned()),
                ("src/lib.rs".to_owned(), SOURCE.to_owned()),
            ],
        )
        .expect("lint plugin descriptor must be valid");
        host.initialize(init_params())
            .expect("lint plugin initialization must succeed");
        host
    }

    fn protocol_code(error: PluginError) -> i32 {
        match error {
            PluginError::Protocol { error } => error.code,
            other => panic!("expected protocol error, got {other:?}"),
        }
    }

    #[test]
    fn fix_rejects_windows_paths_before_host_access() {
        let mut host = host([Capability::ReadFile], RUSTC_CONFIG);
        let initial_calls = host.recorded_host_calls().len();
        for path in [
            "C:outside.rs",
            "d:/outside.rs",
            r"C:\outside.rs",
            r"src\lib.rs",
        ] {
            let result = host.invoke_tool("fix", json!({"path": path})).unwrap();
            assert_eq!(
                result["error"]["code"], "lint_fix_invalid_request",
                "{path}"
            );
            assert_eq!(host.recorded_host_calls().len(), initial_calls);
        }
    }

    #[test]
    fn plugin_dispatch_preserves_lint_check_and_fix_outcomes() {
        let mut host = host([Capability::ReadFile], RUSTC_CONFIG);

        let unsupported = host
            .invoke_tool("check", json!({"path": "README.md"}))
            .expect("an unsupported path is a typed check result");
        assert_eq!(unsupported, json!({"supported": false, "diagnostics": []}));

        let unsupported_fix = host
            .invoke_tool(
                "fix",
                json!({"path": "README.md", "dry_run": true, "unsafe": true}),
            )
            .expect("an unsupported path is an empty typed fix result");
        assert_eq!(
            unsupported_fix,
            json!({
                "files_changed": 0,
                "fixes_applied": 0,
                "fixes_skipped": [],
                "remaining_diagnostics": [],
                "previews": []
            })
        );

        let invalid_fix = host
            .invoke_tool("fix", json!({"path": ""}))
            .expect("a semantically invalid fix request remains a typed result");
        assert_eq!(
            invalid_fix,
            json!({"error": {
                "code": "lint_fix_invalid_request",
                "message": "invalid path",
                "detail": null
            }})
        );
    }

    #[test]
    fn plugin_dispatch_keeps_expected_linter_failures_as_typed_results() {
        let invalid_config = host(
            [Capability::ReadFile],
            "[lint.fixture]\ncommand = \"\"\nextensions = [\"rs\"]\nformat = \"rustc-json\"\ntarget = \"none\"\n",
        );
        let mut invalid_config = invalid_config;
        let invalid = invalid_config
            .invoke_tool("check", json!({"path": "src/lib.rs"}))
            .expect("invalid linter configuration must remain a check payload");
        assert_eq!(invalid["error"]["code"], "lint_invalid_config");

        let mut unavailable = host([Capability::ReadFile], "");
        let unavailable = unavailable
            .invoke_tool("fix", json!({"path": "src/lib.rs", "dry_run": true}))
            .expect("an unavailable fix must remain a fix payload");
        assert_eq!(unavailable["error"]["code"], "lint_fix_unavailable");
    }

    #[test]
    fn plugin_dispatch_maps_lint_protocol_errors_exactly() {
        let mut host = host([Capability::ReadFile], RUSTC_CONFIG);

        let malformed = host
            .invoke_tool("check", json!({"path": 17}))
            .expect_err("malformed params must be rejected");
        assert_eq!(protocol_code(malformed), -32_602);

        let unknown = host
            .invoke_tool("unknown_lint_tool", json!({}))
            .expect_err("unknown tools must be rejected");
        assert_eq!(protocol_code(unknown), -32_601);

        host.inject_host_failure(HostOperation::ReadFile, HostCallError::Transport);
        let unexpected = host
            .invoke_tool("check", json!({"path": "src/lib.rs"}))
            .expect_err("unexpected host failures must be sanitized");
        assert_eq!(protocol_code(unexpected), -32_000);
    }

    #[test]
    fn lint_fix_uses_fresh_versioned_structured_edits() {
        let cases = [
            (WorkspaceApplyEditsErrorCode::Conflict, Some("cas_conflict")),
            (
                WorkspaceApplyEditsErrorCode::InvalidRange,
                Some("invalid_range"),
            ),
            (WorkspaceApplyEditsErrorCode::CapabilityDenied, None),
            (WorkspaceApplyEditsErrorCode::InvalidPath, None),
            (WorkspaceApplyEditsErrorCode::EmptyEdits, None),
            (WorkspaceApplyEditsErrorCode::OverlappingSpans, None),
            (WorkspaceApplyEditsErrorCode::Unsupported, None),
            (WorkspaceApplyEditsErrorCode::Internal, None),
        ];

        for (code, skipped_reason) in cases {
            let mut host = host(
                [Capability::ReadFile, Capability::RequestApplyEdits],
                RUSTC_CONFIG,
            );
            host.seed_host_result(InMemoryHostResult::RequestApplyEdits(
                WorkspaceApplyEditsResult {
                    files_changed: 0,
                    per_file: vec![PerFileEditResult {
                        path: "src/lib.rs".to_owned(),
                        applied: false,
                        edits_applied: 0,
                        edits_skipped: 1,
                        new_version: None,
                        preview: None,
                        error: Some(WorkspaceApplyEditsError {
                            code,
                            message: "host rejected edit".to_owned(),
                            path: Some("src/lib.rs".to_owned()),
                        }),
                    }],
                },
            ));

            let result = host
                .invoke_tool("fix", json!({"path": "src/lib.rs"}))
                .expect("all host edit failures remain typed fix outcomes");
            match skipped_reason {
                Some(reason) => {
                    assert_eq!(result["files_changed"], 0);
                    assert_eq!(result["fixes_applied"], 0);
                    assert_eq!(result["fixes_skipped"][0]["reason"], reason);
                }
                None => assert_eq!(
                    result,
                    json!({"error": {
                        "code": "lint_fix_apply_failed",
                        "message": "host rejected lint fixes",
                        "detail": null
                    }})
                ),
            }

            let edits = host.recorded_edits();
            assert_eq!(edits.len(), 1);
            assert_eq!(edits[0].edits.len(), 1);
            assert_eq!(edits[0].edits[0].path, "src/lib.rs");
            assert_eq!(edits[0].edits[0].start_byte, 4);
            assert_eq!(edits[0].edits[0].end_byte, 7);
            assert_eq!(edits[0].edits[0].replacement, "new");
            assert_eq!(edits[0].edits[0].base_hash.as_deref(), Some(SOURCE_HASH));
            assert!(host.recorded_host_calls().iter().any(|record| {
                matches!(
                    &record.call,
                    HostCall::RequestApplyEdits { expected_version, .. }
                        if expected_version == SOURCE_HASH
                )
            }));
        }
    }
}
