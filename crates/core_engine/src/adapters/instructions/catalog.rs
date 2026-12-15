use std::collections::HashSet;

use extension_protocol::ExtensionManifest;

use crate::adapters::mcp::native_tools::NativeToolDescriptor;
use crate::adapters::mcp::tool_catalog::{ExtensionToolCandidate, project_public_tools};
use crate::adapters::mcp::types::ToolDesc;
use crate::domain::extension_host::ExtensionId;

const CATCH_UP_FENCE: &str = "_tower_catch_up_fence";
const RR_TOOLS: [&str; 9] = [
    "record",
    "replay",
    "reverse_continue",
    "step_back",
    "watchpoint",
    "traces",
    "delete_trace",
    "find_origin",
    "record_and_find_origin",
];
const EMBEDDED_BUNDLES: [(&str, &str); 7] = [
    (
        "ast",
        include_str!("../../../../../extensions/ast/extension.toml"),
    ),
    (
        "debug",
        include_str!("../../../../../extensions/debug/extension.toml"),
    ),
    (
        "fmt",
        include_str!("../../../../../extensions/fmt/extension.toml"),
    ),
    (
        "lint",
        include_str!("../../../../../extensions/lint/extension.toml"),
    ),
    (
        "lsp",
        include_str!("../../../../../extensions/lsp/extension.toml"),
    ),
    (
        "semantic_context",
        include_str!("../../../../../extensions/semantic_context/extension.toml"),
    ),
    (
        "agent_memory",
        include_str!("../../../../../extensions/agent_memory/extension.toml"),
    ),
];

pub struct OfflineCatalogEligibility {
    pub disabled_extensions: HashSet<String>,
    pub available_bundles: HashSet<String>,
    pub statically_available_tools: HashSet<(String, String)>,
}

struct TrustedBundledManifest {
    extension_id: ExtensionId,
    manifest: ExtensionManifest,
}

pub fn build_offline_catalog(
    native: &[NativeToolDescriptor],
    eligibility: &OfflineCatalogEligibility,
) -> Vec<ToolDesc> {
    let trusted_bundles = load_trusted_bundles();
    project_offline_catalog(native, &trusted_bundles, eligibility)
}

fn project_offline_catalog(
    native: &[NativeToolDescriptor],
    trusted_bundles: &[TrustedBundledManifest],
    eligibility: &OfflineCatalogEligibility,
) -> Vec<ToolDesc> {
    let native = native
        .iter()
        .map(|descriptor| descriptor.tool.clone())
        .collect();
    let extensions = trusted_bundles
        .iter()
        .filter(|bundle| {
            let name = bundle.manifest.name.as_str();
            !eligibility.disabled_extensions.contains(name)
                && eligibility.available_bundles.contains(name)
        })
        .flat_map(|bundle| {
            bundle
                .manifest
                .tools
                .iter()
                .filter(|declaration| {
                    eligibility
                        .statically_available_tools
                        .contains(&(bundle.manifest.name.clone(), declaration.name.clone()))
                })
                .map(|declaration| ExtensionToolCandidate {
                    extension_id: bundle.extension_id.clone(),
                    declaration: declaration.clone(),
                    eligible: true,
                })
        })
        .collect();

    project_public_tools(native, extensions)
}

pub fn eligible_bundle_tools(
    name: &str,
    installed_toml: Option<&str>,
    debug_enabled: bool,
    rr_enabled: bool,
) -> Option<Vec<String>> {
    let (_, embedded_toml) = EMBEDDED_BUNDLES
        .iter()
        .find(|(embedded_name, _)| *embedded_name == name)?;

    match installed_toml {
        Some(installed_toml) if installed_toml == *embedded_toml => {}
        None if name == "debug" => {}
        _ => return None,
    }

    let trusted = load_trusted_bundle(name, embedded_toml)?;
    if name == "debug" && !debug_enabled {
        return Some(Vec::new());
    }

    Some(
        trusted
            .manifest
            .tools
            .into_iter()
            .filter(|tool| tool.name != CATCH_UP_FENCE)
            .filter(|tool| name != "debug" || rr_enabled || !RR_TOOLS.contains(&tool.name.as_str()))
            .map(|tool| tool.name)
            .collect(),
    )
}

fn load_trusted_bundles() -> Vec<TrustedBundledManifest> {
    EMBEDDED_BUNDLES
        .iter()
        .filter_map(|(name, manifest_toml)| load_trusted_bundle(name, manifest_toml))
        .collect()
}

fn load_trusted_bundle(name: &str, manifest_toml: &str) -> Option<TrustedBundledManifest> {
    let manifest = toml::from_str::<ExtensionManifest>(manifest_toml).ok()?;
    let expected_command = format!("{name}_extension");
    if manifest.validate().is_err()
        || manifest.name != name
        || manifest.command.len() != 1
        || manifest.command.first().map(String::as_str) != Some(expected_command.as_str())
    {
        return None;
    }

    Some(TrustedBundledManifest {
        extension_id: ExtensionId::new(name),
        manifest,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::process::Command;

    use extension_protocol::manifest::{Activation, CapabilitiesSection, EventsSection, ToolDecl};
    use serde_json::json;

    use super::{
        EMBEDDED_BUNDLES, OfflineCatalogEligibility, TrustedBundledManifest, build_offline_catalog,
        eligible_bundle_tools, project_offline_catalog,
    };
    use crate::adapters::mcp::native_tools::{ExternalAccess, NativeToolDescriptor};
    use crate::adapters::mcp::tool_catalog::{ExtensionToolCandidate, project_public_tools};
    use crate::adapters::mcp::types::ToolDesc;
    use crate::domain::extension_host::ExtensionId;

    const UNTRUSTED_SENTINEL: &str = "PRIVATE_INSTALLED_MANIFEST_PROSE_MUST_NOT_ESCAPE_159";
    const LOG_CAPTURE_CHILD: &str = "TOWER_OFFLINE_CATALOG_LOG_CAPTURE_CHILD";

    fn tool(name: &str, description: &str, schema_json: &str) -> ToolDecl {
        ToolDecl {
            name: name.to_owned(),
            description: description.to_owned(),
            schema_json: schema_json.to_owned(),
        }
    }

    fn native(
        name: &str,
        description: &str,
        input_schema: serde_json::Value,
    ) -> NativeToolDescriptor {
        NativeToolDescriptor {
            tool: ToolDesc {
                name: name.to_owned(),
                description: description.to_owned(),
                input_schema,
            },
            external_access: ExternalAccess::ReadOnly,
        }
    }

    fn trusted_bundle(name: &str, tools: Vec<ToolDecl>) -> TrustedBundledManifest {
        TrustedBundledManifest {
            extension_id: ExtensionId::new(name),
            manifest: extension_protocol::ExtensionManifest {
                name: name.to_owned(),
                version: "0.1.0".to_owned(),
                command: vec![format!("{name}_extension")],
                activation: Activation::Lazy,
                tools,
                events: EventsSection::default(),
                capabilities: CapabilitiesSection::default(),
            },
        }
    }

    fn eligibility(
        disabled: &[&str],
        available: &[&str],
        statically_available: &[(&str, &str)],
    ) -> OfflineCatalogEligibility {
        OfflineCatalogEligibility {
            disabled_extensions: disabled.iter().map(|name| (*name).to_owned()).collect(),
            available_bundles: available.iter().map(|name| (*name).to_owned()).collect(),
            statically_available_tools: statically_available
                .iter()
                .map(|(extension, tool)| ((*extension).to_owned(), (*tool).to_owned()))
                .collect(),
        }
    }

    fn modified_untrusted_manifest() -> String {
        let semantic_toml =
            include_str!("../../../../../extensions/semantic_context/extension.toml");
        let modified = semantic_toml.replacen(
            "Search indexed semantic context.",
            &format!("{UNTRUSTED_SENTINEL} description"),
            1,
        );
        modified.replacen(
            r#"{"type":"object","properties":{"query"#,
            &format!(r#"{{"{UNTRUSTED_SENTINEL}":true,"type":"object","properties":{{"query"#),
            1,
        )
    }

    fn reject_untrusted_installed_manifest() -> (Option<Vec<String>>, Vec<ToolDesc>) {
        let installed_toml = modified_untrusted_manifest();
        let rejected = eligible_bundle_tools("semantic_context", Some(&installed_toml), true, true);
        let mut installed_eligibility = eligibility(&[], &[], &[]);
        if let Some(local_names) = &rejected {
            installed_eligibility
                .available_bundles
                .insert("semantic_context".to_owned());
            installed_eligibility.statically_available_tools.extend(
                local_names
                    .iter()
                    .cloned()
                    .map(|name| ("semantic_context".to_owned(), name)),
            );
        }
        let rows = build_offline_catalog(&[], &installed_eligibility);
        (rejected, rows)
    }

    #[test]
    fn offline_catalog_matches_public_projection_for_controlled_registries() {
        let native = vec![
            native("tower_z_native", "native z", json!({"type": "object"})),
            native("tower_ast_outline", "native collision", json!({})),
        ];
        let native_only = project_offline_catalog(&native, &[], &eligibility(&[], &[], &[]));
        let expected_native = project_public_tools(
            native
                .iter()
                .map(|descriptor| descriptor.tool.clone())
                .collect(),
            vec![],
        );

        assert_eq!(native_only, expected_native);
        assert_eq!(
            native_only,
            vec![
                ToolDesc {
                    name: "tower_ast_outline".to_owned(),
                    description: "native collision".to_owned(),
                    input_schema: json!({}),
                },
                ToolDesc {
                    name: "tower_z_native".to_owned(),
                    description: "native z".to_owned(),
                    input_schema: json!({"type": "object"}),
                },
            ]
        );

        let ast_outline = tool(
            "outline",
            "trusted AST outline",
            r#"{"type":"object","properties":{"path":{"type":"string"}}}"#,
        );
        let semantic_search = tool(
            "semantic_search",
            "trusted semantic search",
            r#"{"type":"object","required":["query"]}"#,
        );
        let semantic_related = tool(
            "semantic_related_files",
            "trusted related files",
            r#"{"type":"object","required":["path"]}"#,
        );
        let bundles = vec![
            trusted_bundle("ast", vec![ast_outline.clone()]),
            trusted_bundle(
                "semantic_context",
                vec![semantic_search.clone(), semantic_related.clone()],
            ),
        ];
        let eligible = eligibility(
            &[],
            &["ast", "semantic_context"],
            &[
                ("ast", "outline"),
                ("semantic_context", "semantic_search"),
                ("semantic_context", "semantic_related_files"),
            ],
        );
        let projected = project_offline_catalog(&native, &bundles, &eligible);
        let expected_projection = project_public_tools(
            native
                .iter()
                .map(|descriptor| descriptor.tool.clone())
                .collect(),
            vec![
                ExtensionToolCandidate {
                    extension_id: ExtensionId::new("ast"),
                    declaration: ast_outline,
                    eligible: true,
                },
                ExtensionToolCandidate {
                    extension_id: ExtensionId::new("semantic_context"),
                    declaration: semantic_search,
                    eligible: true,
                },
                ExtensionToolCandidate {
                    extension_id: ExtensionId::new("semantic_context"),
                    declaration: semantic_related,
                    eligible: true,
                },
            ],
        );

        assert_eq!(projected, expected_projection);
        assert_eq!(
            projected,
            vec![
                ToolDesc {
                    name: "tower_ast_outline".to_owned(),
                    description: "native collision".to_owned(),
                    input_schema: json!({}),
                },
                ToolDesc {
                    name: "tower_semantic_related_files".to_owned(),
                    description: "trusted related files".to_owned(),
                    input_schema: json!({"type": "object", "required": ["path"]}),
                },
                ToolDesc {
                    name: "tower_semantic_search".to_owned(),
                    description: "trusted semantic search".to_owned(),
                    input_schema: json!({"type": "object", "required": ["query"]}),
                },
                ToolDesc {
                    name: "tower_z_native".to_owned(),
                    description: "native z".to_owned(),
                    input_schema: json!({"type": "object"}),
                },
            ]
        );

        let mut embedded_eligibility = eligibility(&[], &[], &[]);
        for (name, manifest_toml) in EMBEDDED_BUNDLES {
            let local_names = eligible_bundle_tools(name, Some(manifest_toml), true, true)
                .unwrap_or_else(|| panic!("embedded {name} manifest must be trusted"));
            assert!(
                !local_names.is_empty(),
                "embedded {name} manifest has no public tools"
            );
            assert!(
                local_names
                    .iter()
                    .all(|tool_name| tool_name != "_tower_catch_up_fence"),
                "embedded {name} eligibility exposed the private fence"
            );
            embedded_eligibility
                .available_bundles
                .insert(name.to_owned());
            embedded_eligibility.statically_available_tools.extend(
                local_names
                    .into_iter()
                    .map(|tool_name| (name.to_owned(), tool_name)),
            );
        }
        let embedded = build_offline_catalog(&[], &embedded_eligibility);
        let embedded_names: HashSet<_> = embedded.iter().map(|row| row.name.as_str()).collect();
        for representative in [
            "tower_ast_get_outline",
            "tower_debug_launch",
            "tower_fmt_format",
            "tower_lint_check",
            "tower_lsp_diagnostics",
            "tower_semantic_search",
            "tower_memory_remember",
        ] {
            assert!(
                embedded_names.contains(representative),
                "trusted embedded bundle did not publish {representative}"
            );
        }
    }

    #[test]
    fn offline_catalog_omits_ineligible_and_untrusted_extension_tools() {
        if std::env::var_os(LOG_CAPTURE_CHILD).is_some() {
            let (rejected, rows) = reject_untrusted_installed_manifest();
            assert_eq!(rejected, None);
            assert!(rows.is_empty());
            return;
        }

        const RR_TOOLS: [&str; 9] = [
            "record",
            "replay",
            "reverse_continue",
            "step_back",
            "watchpoint",
            "traces",
            "delete_trace",
            "find_origin",
            "record_and_find_origin",
        ];

        let debug_disabled = eligible_bundle_tools("debug", None, false, false)
            .expect("verified adjacent debug fallback must be representable");
        assert!(debug_disabled.is_empty());
        let debug_without_rr = eligible_bundle_tools("debug", None, true, false)
            .expect("enabled adjacent debug fallback must be representable");
        assert!(
            RR_TOOLS
                .iter()
                .all(|tool| !debug_without_rr.iter().any(|name| name == tool))
        );
        let debug_with_rr = eligible_bundle_tools("debug", None, true, true)
            .expect("rr-enabled adjacent debug fallback must be representable");
        assert!(
            RR_TOOLS
                .iter()
                .all(|tool| debug_with_rr.iter().any(|name| name == tool))
        );
        assert_eq!(debug_with_rr.len(), debug_without_rr.len() + RR_TOOLS.len());

        for (name, _) in EMBEDDED_BUNDLES {
            if name != "debug" {
                assert_eq!(eligible_bundle_tools(name, None, true, true), None);
            }
        }
        assert_eq!(eligible_bundle_tools("unknown", None, true, true), None);

        let (rejected, real_rows) = reject_untrusted_installed_manifest();
        assert_eq!(rejected, None);
        assert!(!format!("{rejected:?}").contains(UNTRUSTED_SENTINEL));
        assert!(real_rows.is_empty());
        assert!(!format!("{real_rows:?}").contains(UNTRUSTED_SENTINEL));

        let native = vec![native("tower_native_collision", "native wins", json!({}))];
        let bundles = vec![
            trusted_bundle("disabled", vec![tool("tool", "disabled", "{}")]),
            trusted_bundle("missing", vec![tool("tool", "missing binary", "{}")]),
            trusted_bundle(
                "configured",
                vec![tool("tool", "needs configuration", "{}")],
            ),
            trusted_bundle("debug", vec![tool("record", "runtime conditional", "{}")]),
            trusted_bundle(
                "duplicate",
                vec![
                    tool("probe", "first duplicate", r#"{"first":true}"#),
                    tool("probe", "second duplicate", r#"{"second":true}"#),
                ],
            ),
            trusted_bundle("native", vec![tool("collision", "extension loses", "{}")]),
            trusted_bundle("alpha_beta", vec![tool("probe", "first collision", "{}")]),
            trusted_bundle("alpha", vec![tool("beta_probe", "second collision", "{}")]),
            trusted_bundle(
                "semantic_context",
                vec![tool("semantic_search", "short semantic name", "{}")],
            ),
            trusted_bundle(
                "agent_memory",
                vec![tool("memory_get", "short memory name", "{}")],
            ),
        ];
        let eligible = eligibility(
            &["disabled"],
            &[
                "disabled",
                "configured",
                "debug",
                "duplicate",
                "native",
                "alpha_beta",
                "alpha",
                "semantic_context",
                "agent_memory",
            ],
            &[
                ("disabled", "tool"),
                ("duplicate", "probe"),
                ("native", "collision"),
                ("alpha_beta", "probe"),
                ("alpha", "beta_probe"),
                ("semantic_context", "semantic_search"),
                ("agent_memory", "memory_get"),
            ],
        );
        let rows = project_offline_catalog(&native, &bundles, &eligible);

        assert_eq!(
            rows,
            vec![
                ToolDesc {
                    name: "tower_alpha_beta_probe".to_owned(),
                    description: "first collision".to_owned(),
                    input_schema: json!({}),
                },
                ToolDesc {
                    name: "tower_duplicate_probe".to_owned(),
                    description: "first duplicate".to_owned(),
                    input_schema: json!({"first": true}),
                },
                ToolDesc {
                    name: "tower_memory_get".to_owned(),
                    description: "short memory name".to_owned(),
                    input_schema: json!({}),
                },
                ToolDesc {
                    name: "tower_native_collision".to_owned(),
                    description: "native wins".to_owned(),
                    input_schema: json!({}),
                },
                ToolDesc {
                    name: "tower_semantic_search".to_owned(),
                    description: "short semantic name".to_owned(),
                    input_schema: json!({}),
                },
            ]
        );
        let observable = format!("rows={rows:?}; rejected={rejected:?}");
        assert!(!observable.contains(UNTRUSTED_SENTINEL));

        let captured = Command::new(std::env::current_exe().expect("locate unit-test binary"))
            .args([
                "--exact",
                "adapters::instructions::catalog::tests::offline_catalog_omits_ineligible_and_untrusted_extension_tools",
                "--nocapture",
            ])
            .env(LOG_CAPTURE_CHILD, "1")
            .output()
            .expect("run isolated catalog log capture");
        assert!(
            captured.status.success(),
            "isolated catalog invocation failed: stdout={} stderr={}",
            String::from_utf8_lossy(&captured.stdout),
            String::from_utf8_lossy(&captured.stderr)
        );
        let captured_logs = format!(
            "stdout={} stderr={}",
            String::from_utf8_lossy(&captured.stdout),
            String::from_utf8_lossy(&captured.stderr)
        );
        assert!(!captured_logs.contains(UNTRUSTED_SENTINEL));
    }
}
