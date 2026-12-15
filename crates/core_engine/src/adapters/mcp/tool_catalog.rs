use std::collections::HashSet;

use extension_protocol::ToolDecl;

use crate::adapters::mcp::types::ToolDesc;
use crate::domain::extension_host::ExtensionId;

#[derive(Clone, Debug)]
pub(crate) struct ExtensionToolCandidate {
    pub extension_id: ExtensionId,
    pub declaration: ToolDecl,
    pub eligible: bool,
}

pub(crate) fn project_public_tools(
    native: Vec<ToolDesc>,
    mut extensions: Vec<ExtensionToolCandidate>,
) -> Vec<ToolDesc> {
    let mut published_names = HashSet::new();
    let mut tools = native
        .into_iter()
        .filter(|tool| published_names.insert(tool.name.clone()))
        .collect::<Vec<_>>();

    extensions.sort_by_key(|candidate| {
        !owns_shortened_public_name(candidate.extension_id.as_str(), &candidate.declaration.name)
    });
    for candidate in extensions {
        if !candidate.eligible || candidate.declaration.name == "_tower_catch_up_fence" {
            continue;
        }

        let public_name = public_extension_tool_name(
            candidate.extension_id.as_str(),
            &candidate.declaration.name,
        );
        if !published_names.insert(public_name.clone()) {
            continue;
        }

        tools.push(ToolDesc {
            name: public_name,
            description: candidate.declaration.description,
            input_schema: serde_json::from_str(&candidate.declaration.schema_json)
                .unwrap_or_else(|_| serde_json::json!({})),
        });
    }

    tools.sort_by(|left, right| left.name.cmp(&right.name));
    tools
}

pub(super) fn public_extension_tool_name(extension: &str, tool: &str) -> String {
    if owns_shortened_public_name(extension, tool) {
        format!("tower_{tool}")
    } else {
        format!("tower_{extension}_{tool}")
    }
}

pub(super) fn owns_shortened_public_name(extension: &str, tool: &str) -> bool {
    (extension == "semantic_context" && tool.starts_with("semantic_"))
        || (extension == "agent_memory" && tool.starts_with("memory_"))
}

#[cfg(test)]
mod tests {
    use extension_protocol::ToolDecl;
    use serde_json::json;

    use super::{ExtensionToolCandidate, project_public_tools};
    use crate::adapters::mcp::types::ToolDesc;
    use crate::domain::extension_host::ExtensionId;

    fn candidate(
        extension: &str,
        name: &str,
        description: &str,
        schema_json: &str,
        eligible: bool,
    ) -> ExtensionToolCandidate {
        ExtensionToolCandidate {
            extension_id: ExtensionId::new(extension),
            declaration: ToolDecl {
                name: name.to_owned(),
                description: description.to_owned(),
                schema_json: schema_json.to_owned(),
            },
            eligible,
        }
    }

    #[test]
    fn public_tool_projection_applies_shared_names_precedence_and_stable_order() {
        const UNTRUSTED_SENTINEL: &str = "PRIVATE_MANIFEST_PROSE_MUST_NOT_ESCAPE";
        let native_collision = ToolDesc {
            name: "tower_native_collision".to_owned(),
            description: "trusted native".to_owned(),
            input_schema: json!({"type": "object"}),
        };
        let native_last = ToolDesc {
            name: "tower_z_native".to_owned(),
            description: "another native".to_owned(),
            input_schema: json!({}),
        };

        let projected = project_public_tools(
            vec![native_last.clone(), native_collision.clone()],
            vec![
                candidate("semantic", "search", "non-owner", "{}", true),
                candidate(
                    "ast",
                    "outline",
                    "outline",
                    r#"{"path":{"type":"string"}}"#,
                    true,
                ),
                candidate("dup", "probe", "first duplicate", r#"{"first":true}"#, true),
                candidate(
                    "dup",
                    "probe",
                    "second duplicate",
                    r#"{"second":true}"#,
                    true,
                ),
                candidate(
                    "alpha_beta",
                    "probe",
                    "first distinct collision owner",
                    r#"{"first_owner":true}"#,
                    true,
                ),
                candidate(
                    "alpha",
                    "beta_probe",
                    "second distinct collision owner",
                    r#"{"second_owner":true}"#,
                    true,
                ),
                candidate("native", "collision", "extension collision", "{}", true),
                candidate(
                    "semantic_context",
                    "semantic_search",
                    "shortened owner",
                    "{}",
                    true,
                ),
                candidate("agent_memory", "memory_get", "memory owner", "{}", true),
                candidate("broken", "schema", "malformed schema", "not-json", true),
                candidate(
                    "internal",
                    "_tower_catch_up_fence",
                    "internal fence",
                    "{}",
                    true,
                ),
                candidate(
                    "secret",
                    "leak",
                    UNTRUSTED_SENTINEL,
                    UNTRUSTED_SENTINEL,
                    false,
                ),
            ],
        );

        assert!(!format!("{projected:?}").contains(UNTRUSTED_SENTINEL));
        assert_eq!(
            projected,
            vec![
                ToolDesc {
                    name: "tower_alpha_beta_probe".to_owned(),
                    description: "first distinct collision owner".to_owned(),
                    input_schema: json!({"first_owner":true}),
                },
                ToolDesc {
                    name: "tower_ast_outline".to_owned(),
                    description: "outline".to_owned(),
                    input_schema: json!({"path":{"type":"string"}}),
                },
                ToolDesc {
                    name: "tower_broken_schema".to_owned(),
                    description: "malformed schema".to_owned(),
                    input_schema: json!({}),
                },
                ToolDesc {
                    name: "tower_dup_probe".to_owned(),
                    description: "first duplicate".to_owned(),
                    input_schema: json!({"first":true}),
                },
                ToolDesc {
                    name: "tower_memory_get".to_owned(),
                    description: "memory owner".to_owned(),
                    input_schema: json!({}),
                },
                native_collision,
                ToolDesc {
                    name: "tower_semantic_search".to_owned(),
                    description: "shortened owner".to_owned(),
                    input_schema: json!({}),
                },
                native_last,
            ]
        );
    }
}
