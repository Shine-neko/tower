#![forbid(unsafe_code)]

use extension_protocol::TimeoutDetail;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CheckRequest {
    pub path: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FixRequest {
    pub path: Option<String>,
    #[serde(default, rename = "unsafe")]
    pub unsafe_fixes: bool,
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct CheckResult {
    pub supported: bool,
    pub diagnostics: Vec<LintDiagnosticDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<LintToolErrorResponse>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct LintToolErrorResponse {
    pub code: String,
    pub message: String,
    pub detail: Option<TimeoutDetail>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct FixResult {
    pub files_changed: usize,
    pub fixes_applied: usize,
    pub fixes_skipped: Vec<SkippedFixDto>,
    pub remaining_diagnostics: Vec<LintDiagnosticDto>,
    pub previews: Vec<FixPreviewDto>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct SkippedFixDto {
    pub path: String,
    pub reason: SkippedFixReason,
    pub diagnostic: Option<LintDiagnosticDto>,
    pub supported_fix: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SkippedFixReason {
    Conflict,
    Unsafe,
    Unsupported,
    CasConflict,
    InvalidRange,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct FixPreviewDto {
    pub path: String,
    pub edits: Vec<FixPreviewEditDto>,
    pub preview_content: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct FixPreviewEditDto {
    pub start_byte: usize,
    pub end_byte: usize,
    pub replacement: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct FixToolErrorResponse {
    pub code: String,
    pub message: String,
    pub detail: Option<TimeoutDetail>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct LintDiagnosticDto {
    pub path: String,
    pub line: u32,
    pub character: u32,
    #[serde(rename = "endLine")]
    pub end_line: u32,
    #[serde(rename = "endCharacter")]
    pub end_character: u32,
    pub severity: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}
