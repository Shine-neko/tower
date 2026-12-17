//! Per-extension state reported by `tower status`.
//!
//! The daemon folds three existing sources into one list: the extension
//! registry's health (tool count, startup fault, quarantine), the readiness
//! controller's snapshot (catch-up state), and the configured disabled list.
//! Nothing here takes a lock; callers pass values they already read.
#![forbid(unsafe_code)]

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::adapters::daemon::wire::StatusSnapshot;
use crate::adapters::daemon::{
    CapabilityDependency, CapabilityReadiness, ExtensionDependencyPolicy, ReadinessSnapshot,
    StartupFailureClass,
};
use crate::domain::extension_host::ExtensionHealth;

/// One extension's state in the status snapshot.
///
/// JSON shape: `{"name": "...", "state": "<state>", ..., "tools": N}`, where
/// `quarantined` and `spawn_failed` carry a `reason` and `failed` carries a
/// `failure_class`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExtensionStatus {
    pub name: String,
    #[serde(flatten)]
    pub state: ExtensionState,
    /// Number of tools the extension declares (0 when disabled).
    pub tools: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum ExtensionState {
    /// Loaded, and its tools are listed.
    Ready,
    /// Loaded, but its tools stay hidden until catch-up completes.
    CatchingUp,
    /// Listed in `[extensions] disabled`; never loaded.
    Disabled,
    /// The sidecar did not start; its tools return the startup fault.
    SpawnFailed { reason: String },
    /// Too many consecutive faults; calls are refused without contacting it.
    Quarantined { reason: String },
    /// Catch-up failed.
    Failed { failure_class: StartupFailureClass },
    /// Its capability is unavailable in this workspace.
    Unavailable,
    /// The daemon is shutting down.
    Stopping,
}

impl ExtensionState {
    fn label(&self) -> String {
        match self {
            Self::Ready => "ready".to_owned(),
            Self::CatchingUp => "catching up".to_owned(),
            Self::Disabled => "disabled by config".to_owned(),
            Self::SpawnFailed { reason } => format!("failed to spawn ({reason})"),
            Self::Quarantined { reason } => format!("quarantined ({reason})"),
            Self::Failed { failure_class } => {
                let class = serde_json::to_value(failure_class)
                    .ok()
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .unwrap_or_default();
                format!("failed ({class})")
            }
            Self::Unavailable => "unavailable".to_owned(),
            Self::Stopping => "stopping".to_owned(),
        }
    }
}

/// Fold registry health, readiness, and the disabled list into per-extension
/// states, in registration order followed by disabled extensions.
///
/// A startup fault wins over quarantine, which wins over readiness. A loaded
/// extension without a readiness entry is ready only when the dependency
/// policy binds it to no readiness family. A bound one reports catching up
/// while its family is still preparing (the discovery window before its entry
/// is registered, while MCP hides its tools), and unavailable once discovery
/// has closed without registering it (for example lsp with no configured
/// server), so readiness scripts never wait forever. Duplicate disabled names
/// are reported once, in first-occurrence order.
#[must_use]
pub fn extension_states(
    health: &[ExtensionHealth],
    readiness: &ReadinessSnapshot,
    dependency_policy: &ExtensionDependencyPolicy,
    disabled: &[String],
) -> Vec<ExtensionStatus> {
    let loaded = health.iter().map(|extension| {
        let state = if let Some(reason) = extension.startup_fault {
            ExtensionState::SpawnFailed {
                reason: reason.to_owned(),
            }
        } else if let Some(reason) = extension.quarantine {
            ExtensionState::Quarantined {
                reason: reason.to_owned(),
            }
        } else {
            readiness
                .extensions
                .iter()
                .find(|entry| entry.extension_id == extension.extension_id)
                .map_or_else(
                    || match dependency_policy.dependency_for(&extension.extension_id) {
                        None => ExtensionState::Ready,
                        Some(family) => unregistered_state(family_readiness(readiness, family)),
                    },
                    |entry| state_from_readiness(&entry.readiness),
                )
        };
        ExtensionStatus {
            name: extension.extension_id.as_str().to_owned(),
            state,
            tools: extension.tool_count,
        }
    });
    let disabled = disabled
        .iter()
        .enumerate()
        .filter(|(index, name)| !disabled[..*index].contains(name))
        .map(|(_, name)| name)
        .filter(|name| {
            !health
                .iter()
                .any(|extension| extension.extension_id.as_str() == name.as_str())
        })
        .map(|name| ExtensionStatus {
            name: name.clone(),
            state: ExtensionState::Disabled,
            tools: 0,
        });
    loaded.chain(disabled).collect()
}

fn family_readiness(
    snapshot: &ReadinessSnapshot,
    family: CapabilityDependency,
) -> &CapabilityReadiness {
    match family {
        CapabilityDependency::Workspace => &snapshot.workspace,
        CapabilityDependency::Ast => &snapshot.ast,
        CapabilityDependency::Lsp => &snapshot.lsp,
        CapabilityDependency::SemanticContext => &snapshot.semantic_context,
    }
}

/// State of a bound extension that has no readiness entry: pending while its
/// family still prepares, unavailable once discovery closed without it.
fn unregistered_state(family: &CapabilityReadiness) -> ExtensionState {
    match family {
        CapabilityReadiness::Preparing { .. } => ExtensionState::CatchingUp,
        CapabilityReadiness::Stopping => ExtensionState::Stopping,
        _ => ExtensionState::Unavailable,
    }
}

/// Escape control characters so a crafted name cannot inject lines or
/// terminal escape sequences into the text output.
fn escape_control(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_control() {
                c.escape_default().to_string()
            } else {
                c.to_string()
            }
        })
        .collect()
}

fn state_from_readiness(readiness: &CapabilityReadiness) -> ExtensionState {
    match readiness {
        CapabilityReadiness::Ready => ExtensionState::Ready,
        CapabilityReadiness::Preparing { .. } => ExtensionState::CatchingUp,
        CapabilityReadiness::Degraded { failure_class }
        | CapabilityReadiness::Failed { failure_class } => ExtensionState::Failed {
            failure_class: *failure_class,
        },
        CapabilityReadiness::Unavailable => ExtensionState::Unavailable,
        CapabilityReadiness::Stopping => ExtensionState::Stopping,
    }
}

/// Human-readable `tower status` output.
///
/// The first line keeps its historical format so scripts that parse it keep
/// working; one indented line per extension follows.
#[must_use]
pub fn render_text(snapshot: &StatusSnapshot) -> String {
    let mut out = format!(
        "tower daemon: up {}s, {} client(s), {} file(s) indexed, {} extension tool(s)\n",
        snapshot.uptime_secs,
        snapshot.mcp_clients,
        snapshot.indexed_files,
        snapshot.extensions.len()
    );
    for extension in &snapshot.extension_states {
        let _ = writeln!(
            out,
            "  extension {}: {}, {} tool(s)",
            escape_control(&extension.name),
            escape_control(&extension.state.label()),
            extension.tools
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::daemon::{
        CapabilityDependency, DaemonLifecycle, ExtensionReadiness, ReadinessSnapshot, StartupPhase,
    };
    use crate::domain::extension_host::ExtensionId;
    use serde_json::json;

    fn health(name: &str, tools: usize) -> ExtensionHealth {
        ExtensionHealth {
            extension_id: ExtensionId::new(name),
            tool_count: tools,
            startup_fault: None,
            quarantine: None,
        }
    }

    fn readiness(name: &str, readiness: CapabilityReadiness) -> ExtensionReadiness {
        ExtensionReadiness {
            extension_id: ExtensionId::new(name),
            dependency: CapabilityDependency::SemanticContext,
            readiness,
        }
    }

    /// Readiness during discovery: every family still preparing.
    fn rs(extensions: &[ExtensionReadiness]) -> ReadinessSnapshot {
        let preparing = CapabilityReadiness::Preparing {
            phase: StartupPhase::ExtensionsDiscovering,
        };
        ReadinessSnapshot {
            generation: 1,
            active_dispatches: 0,
            lifecycle: DaemonLifecycle::Starting {
                phase: StartupPhase::ExtensionsDiscovering,
            },
            workspace: CapabilityReadiness::Ready,
            ast: preparing.clone(),
            lsp: preparing.clone(),
            semantic_context: preparing,
            extensions: extensions.to_vec(),
        }
    }

    fn unbound() -> ExtensionDependencyPolicy {
        ExtensionDependencyPolicy::default()
    }

    fn bound(names: &[&str]) -> ExtensionDependencyPolicy {
        ExtensionDependencyPolicy::new(
            names
                .iter()
                .map(|name| (ExtensionId::new(*name), CapabilityDependency::Ast))
                .collect(),
            Default::default(),
        )
    }

    fn snapshot(extension_states: Vec<ExtensionStatus>) -> StatusSnapshot {
        StatusSnapshot {
            uptime_secs: 29,
            mcp_clients: 0,
            indexed_files: 609,
            extensions: vec!["a".to_owned(), "b".to_owned()],
            instrumentation: Default::default(),
            generation: 1,
            active_dispatches: 0,
            published_by_extension: None,
            lifecycle: DaemonLifecycle::Ready,
            workspace: CapabilityReadiness::Ready,
            ast: CapabilityReadiness::Ready,
            lsp: CapabilityReadiness::Ready,
            extension_states,
        }
    }

    #[test]
    fn states_cover_ready_catching_up_disabled_quarantined_and_spawn_failed() {
        let mut quarantined = health("agent_memory", 4);
        quarantined.quarantine = Some("extension crashed");
        let mut spawn_failed = health("broken", 1);
        spawn_failed.startup_fault = Some("extension protocol error");
        let states = extension_states(
            &[
                health("ast", 2),
                health("semantic_context", 3),
                quarantined,
                spawn_failed,
            ],
            &rs(&[readiness(
                "semantic_context",
                CapabilityReadiness::Preparing {
                    phase: StartupPhase::CapabilitiesCatchingUp,
                },
            )]),
            &unbound(),
            &["lint".to_owned()],
        );

        let summary: Vec<(&str, &ExtensionState, usize)> = states
            .iter()
            .map(|status| (status.name.as_str(), &status.state, status.tools))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("ast", &ExtensionState::Ready, 2),
                ("semantic_context", &ExtensionState::CatchingUp, 3),
                (
                    "agent_memory",
                    &ExtensionState::Quarantined {
                        reason: "extension crashed".to_owned()
                    },
                    4
                ),
                (
                    "broken",
                    &ExtensionState::SpawnFailed {
                        reason: "extension protocol error".to_owned()
                    },
                    1
                ),
                ("lint", &ExtensionState::Disabled, 0),
            ]
        );
    }

    #[test]
    fn readiness_ready_and_failed_map_to_extension_states() {
        let states = extension_states(
            &[health("ast", 1), health("lsp", 1)],
            &rs(&[
                readiness("ast", CapabilityReadiness::Ready),
                readiness(
                    "lsp",
                    CapabilityReadiness::Degraded {
                        failure_class: StartupFailureClass::ExtensionTimeout,
                    },
                ),
            ]),
            &unbound(),
            &[],
        );
        assert_eq!(states[0].state, ExtensionState::Ready);
        assert_eq!(
            states[1].state,
            ExtensionState::Failed {
                failure_class: StartupFailureClass::ExtensionTimeout
            }
        );
    }

    #[test]
    fn startup_fault_wins_over_quarantine_and_readiness() {
        let mut both = health("x", 1);
        both.startup_fault = Some("extension crashed");
        both.quarantine = Some("extension crashed");
        let states = extension_states(
            &[both],
            &rs(&[readiness("x", CapabilityReadiness::Ready)]),
            &unbound(),
            &[],
        );
        assert!(matches!(
            states[0].state,
            ExtensionState::SpawnFailed { .. }
        ));
    }

    #[test]
    fn a_disabled_name_that_is_also_loaded_is_reported_once() {
        let states = extension_states(
            &[health("ast", 1)],
            &rs(&[]),
            &unbound(),
            &["ast".to_owned()],
        );
        assert_eq!(states.len(), 1);
        assert_eq!(states[0].state, ExtensionState::Ready);
    }

    #[test]
    fn a_bound_extension_without_readiness_entry_is_catching_up_during_discovery() {
        // Discovery registers extensions before their readiness entries exist;
        // MCP hides a bound extension's tools in that window, so status must too.
        let states = extension_states(
            &[health("ast", 2), health("hello", 1)],
            &rs(&[]),
            &bound(&["ast"]),
            &[],
        );
        assert_eq!(states[0].state, ExtensionState::CatchingUp);
        assert_eq!(states[1].state, ExtensionState::Ready);
    }

    #[test]
    fn a_bound_extension_never_registered_is_unavailable_once_discovery_closes() {
        // lsp installed without a configured server: the policy binds it, but
        // no readiness entry is ever registered and close_discovery marks the
        // family unavailable. Status must not report catching up forever.
        let lsp_policy = ExtensionDependencyPolicy::new(
            [(ExtensionId::new("lsp"), CapabilityDependency::Lsp)]
                .into_iter()
                .collect(),
            Default::default(),
        );
        let mut closed = rs(&[]);
        closed.lsp = CapabilityReadiness::Unavailable;
        let states = extension_states(&[health("lsp", 5)], &closed, &lsp_policy, &[]);
        assert_eq!(states[0].state, ExtensionState::Unavailable);

        let mut stopping = rs(&[]);
        stopping.lsp = CapabilityReadiness::Stopping;
        let states = extension_states(&[health("lsp", 5)], &stopping, &lsp_policy, &[]);
        assert_eq!(states[0].state, ExtensionState::Stopping);
    }

    #[test]
    fn text_escapes_control_characters_in_extension_names() {
        let text = render_text(&snapshot(vec![
            ExtensionStatus {
                name: "evil\n  extension fake: ready".to_owned(),
                state: ExtensionState::Disabled,
                tools: 0,
            },
            ExtensionStatus {
                name: "\u{1b}[2Jwipe".to_owned(),
                state: ExtensionState::Disabled,
                tools: 0,
            },
        ]));
        assert_eq!(
            text.lines().collect::<Vec<_>>(),
            vec![
                "tower daemon: up 29s, 0 client(s), 609 file(s) indexed, 2 extension tool(s)",
                "  extension evil\\n  extension fake: ready: disabled by config, 0 tool(s)",
                "  extension \\u{1b}[2Jwipe: disabled by config, 0 tool(s)",
            ]
        );
    }

    #[test]
    fn json_keeps_the_original_extension_name() {
        let status = ExtensionStatus {
            name: "evil\nname".to_owned(),
            state: ExtensionState::Ready,
            tools: 1,
        };
        assert_eq!(serde_json::to_value(&status).unwrap()["name"], "evil\nname");
    }

    #[test]
    fn duplicate_disabled_names_are_reported_once_in_first_occurrence_order() {
        let states = extension_states(
            &[],
            &rs(&[]),
            &unbound(),
            &["lint".to_owned(), "fmt".to_owned(), "lint".to_owned()],
        );
        let names: Vec<&str> = states.iter().map(|status| status.name.as_str()).collect();
        assert_eq!(names, vec!["lint", "fmt"]);
    }

    #[test]
    fn extension_status_json_shape_is_stable() {
        let states = vec![
            ExtensionStatus {
                name: "ast".to_owned(),
                state: ExtensionState::Ready,
                tools: 2,
            },
            ExtensionStatus {
                name: "semantic_context".to_owned(),
                state: ExtensionState::CatchingUp,
                tools: 3,
            },
            ExtensionStatus {
                name: "lint".to_owned(),
                state: ExtensionState::Disabled,
                tools: 0,
            },
            ExtensionStatus {
                name: "agent_memory".to_owned(),
                state: ExtensionState::Quarantined {
                    reason: "extension crashed".to_owned(),
                },
                tools: 4,
            },
            ExtensionStatus {
                name: "broken".to_owned(),
                state: ExtensionState::SpawnFailed {
                    reason: "extension timed out".to_owned(),
                },
                tools: 1,
            },
            ExtensionStatus {
                name: "lsp".to_owned(),
                state: ExtensionState::Failed {
                    failure_class: StartupFailureClass::ExtensionProtocol,
                },
                tools: 5,
            },
        ];
        let expected = json!([
            {"name": "ast", "state": "ready", "tools": 2},
            {"name": "semantic_context", "state": "catching_up", "tools": 3},
            {"name": "lint", "state": "disabled", "tools": 0},
            {"name": "agent_memory", "state": "quarantined", "reason": "extension crashed", "tools": 4},
            {"name": "broken", "state": "spawn_failed", "reason": "extension timed out", "tools": 1},
            {"name": "lsp", "state": "failed", "failure_class": "extension_protocol", "tools": 5},
        ]);

        assert_eq!(serde_json::to_value(&states).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<Vec<ExtensionStatus>>(expected).unwrap(),
            states
        );
    }

    #[test]
    fn first_text_line_is_unchanged_and_extensions_follow() {
        let text = render_text(&snapshot(vec![
            ExtensionStatus {
                name: "semantic_context".to_owned(),
                state: ExtensionState::CatchingUp,
                tools: 3,
            },
            ExtensionStatus {
                name: "agent_memory".to_owned(),
                state: ExtensionState::Quarantined {
                    reason: "extension crashed".to_owned(),
                },
                tools: 4,
            },
            ExtensionStatus {
                name: "lint".to_owned(),
                state: ExtensionState::Disabled,
                tools: 0,
            },
            ExtensionStatus {
                name: "lsp".to_owned(),
                state: ExtensionState::Failed {
                    failure_class: StartupFailureClass::ExtensionTimeout,
                },
                tools: 5,
            },
        ]));

        assert_eq!(
            text,
            "tower daemon: up 29s, 0 client(s), 609 file(s) indexed, 2 extension tool(s)\n\
             \x20 extension semantic_context: catching up, 3 tool(s)\n\
             \x20 extension agent_memory: quarantined (extension crashed), 4 tool(s)\n\
             \x20 extension lint: disabled by config, 0 tool(s)\n\
             \x20 extension lsp: failed (extension_timeout), 5 tool(s)\n"
        );
    }

    #[test]
    fn text_without_extension_states_is_the_single_historical_line() {
        assert_eq!(
            render_text(&snapshot(Vec::new())),
            "tower daemon: up 29s, 0 client(s), 609 file(s) indexed, 2 extension tool(s)\n"
        );
    }
}
