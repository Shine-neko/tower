#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use serde::Deserialize;

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct LintConfig {
    pub commands: BTreeMap<String, LintCommandConfig>,
}

impl LintConfig {
    pub fn parse(source: &str) -> Result<Self, String> {
        let config = toml::from_str::<TowerConfig>(source)
            .map_err(|error| format!("invalid lint configuration: {error}"))?
            .lint;
        for (language, command) in &config.commands {
            command.validate(language)?;
        }
        Ok(config)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.commands.is_empty()
    }

    #[must_use]
    pub fn command_for_path(&self, path: &str) -> Option<(&str, &LintCommandConfig)> {
        std::path::Path::new(path)
            .extension()
            .and_then(std::ffi::OsStr::to_str)
            .and_then(|extension| {
                self.commands.iter().find(|(_, command)| {
                    command
                        .extensions
                        .iter()
                        .any(|candidate| candidate == extension)
                })
            })
            .map(|(language, command)| (language.as_str(), command))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LintCommandConfig {
    pub command: String,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub args: Vec<String>,
    pub extensions: Vec<String>,
    pub format: ParserFormat,
    pub target: TargetMode,
    #[serde(default)]
    pub regex: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
}

impl LintCommandConfig {
    fn validate(&self, language: &str) -> Result<(), String> {
        if self.command.is_empty() {
            return Err(format!("lint.{language}.command must not be empty"));
        }
        if self.extensions.is_empty() || self.extensions.iter().any(String::is_empty) {
            return Err(format!("lint.{language}.extensions must not be empty"));
        }
        if self.timeout_secs == Some(0) {
            return Err(format!("lint.{language}.timeout_secs must be positive"));
        }
        if self
            .timeout_secs
            .is_some_and(|seconds| seconds.checked_mul(1_000).is_none())
        {
            return Err(format!("lint.{language}.timeout_secs is too large"));
        }
        if matches!(self.format, ParserFormat::GenericRegex) && self.regex.is_none() {
            return Err(format!(
                "lint.{language}.regex is required for generic-regex"
            ));
        }
        Ok(())
    }
}

pub type RunnerLintConfig = LintCommandConfig;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ParserFormat {
    RustcJson,
    EslintJson,
    GenericRegex,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TargetMode {
    Append,
    Stdin,
    None,
}

#[derive(Deserialize)]
struct TowerConfig {
    #[serde(default)]
    lint: LintConfig,
}

#[cfg(test)]
mod tests {
    use super::{LintConfig, ParserFormat, TargetMode};

    #[test]
    fn parses_local_lint_configuration_and_preserves_absent_timeout() {
        let config = LintConfig::parse(
            "[lint.rust]\ncommand = \"cargo\"\nextensions = [\"rs\"]\nformat = \"rustc-json\"\ntarget = \"append\"\n",
        )
        .expect("valid lint config");
        let command = &config.commands["rust"];
        assert_eq!(command.timeout_secs, None);
        assert_eq!(command.format, ParserFormat::RustcJson);
        assert_eq!(command.target, TargetMode::Append);
        assert!(config.command_for_path("src/lib.rs").is_some());
        assert!(config.command_for_path("README.md").is_none());
    }

    #[test]
    fn rejects_invalid_local_lint_configuration() {
        for source in [
            "[lint.rust]\ncommand = \"\"\nextensions = [\"rs\"]\nformat = \"rustc-json\"\ntarget = \"none\"\n",
            "[lint.rust]\ncommand = \"cargo\"\ntimeout_secs = 0\nextensions = [\"rs\"]\nformat = \"rustc-json\"\ntarget = \"none\"\n",
            "[lint.rust]\ncommand = \"cargo\"\nextensions = [\"rs\"]\nformat = \"generic-regex\"\ntarget = \"none\"\n",
        ] {
            assert!(LintConfig::parse(source).is_err(), "source: {source}");
        }
    }
}
