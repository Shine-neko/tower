use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::adapters::mcp::ToolDesc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstructionTarget {
    pub path: PathBuf,
    pub existed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NewlineStyle {
    Lf,
    CrLf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncAction {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DocumentUpdate {
    pub(crate) bytes: Vec<u8>,
    pub(crate) action: SyncAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkerKind {
    Start,
    End,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstructionDocumentError {
    MissingMarker { missing: MarkerKind },
    ReversedMarkers,
    NestedMarkers,
    RepeatedMarker { marker: MarkerKind },
}

pub fn select_instruction_target(
    root: &Path,
    agents_exists: bool,
    claude_exists: bool,
) -> InstructionTarget {
    if agents_exists {
        InstructionTarget {
            path: root.join("AGENTS.md"),
            existed: true,
        }
    } else if claude_exists {
        InstructionTarget {
            path: root.join("CLAUDE.md"),
            existed: true,
        }
    } else {
        InstructionTarget {
            path: root.join("AGENTS.md"),
            existed: false,
        }
    }
}

pub(crate) fn render_guidance_block(tools: &[ToolDesc], newline: NewlineStyle) -> String {
    const START_MARKER: &str = "<!-- tower:mcp:start -->";
    const END_MARKER: &str = "<!-- tower:mcp:end -->";

    let newline = newline.as_str();
    let tools = tools
        .iter()
        .fold(BTreeMap::<&str, &str>::new(), |mut unique, tool| {
            unique
                .entry(tool.name.as_str())
                .or_insert(tool.description.as_str());
            unique
        });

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

    for (name, description) in tools {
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

pub(crate) fn update_instruction_document(
    current: Option<&str>,
    block: &str,
    newline: NewlineStyle,
) -> Result<DocumentUpdate, InstructionDocumentError> {
    const START_MARKER: &str = "<!-- tower:mcp:start -->";
    const END_MARKER: &str = "<!-- tower:mcp:end -->";

    let Some(current) = current else {
        let mut bytes = block.as_bytes().to_vec();
        bytes.extend_from_slice(newline.as_str().as_bytes());
        return Ok(DocumentUpdate {
            bytes,
            action: SyncAction::Created,
        });
    };

    let markers = marker_positions(current, START_MARKER, END_MARKER);
    let marker_range = validate_markers(&markers)?;
    let bytes = match marker_range {
        None => {
            let mut bytes = current.as_bytes().to_vec();
            if !current.is_empty() && !current.ends_with('\n') {
                bytes.extend_from_slice(newline.as_str().as_bytes());
            }
            bytes.extend_from_slice(block.as_bytes());
            bytes.extend_from_slice(newline.as_str().as_bytes());
            bytes
        }
        Some((start, end)) => {
            let mut bytes =
                Vec::with_capacity(current.len() - (end + END_MARKER.len() - start) + block.len());
            bytes.extend_from_slice(&current.as_bytes()[..start]);
            bytes.extend_from_slice(block.as_bytes());
            bytes.extend_from_slice(&current.as_bytes()[end + END_MARKER.len()..]);
            bytes
        }
    };

    let action = if bytes == current.as_bytes() {
        SyncAction::Unchanged
    } else {
        SyncAction::Updated
    };
    Ok(DocumentUpdate { bytes, action })
}

impl NewlineStyle {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Lf => "\n",
            Self::CrLf => "\r\n",
        }
    }
}

fn escape_markdown_cell(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('|', "\\|")
        .replace('\r', "\\r")
        .replace('\n', "\\n")
}

fn marker_positions(
    document: &str,
    start_marker: &str,
    end_marker: &str,
) -> Vec<(usize, MarkerKind)> {
    let mut markers = document
        .match_indices(start_marker)
        .map(|(position, _)| (position, MarkerKind::Start))
        .chain(
            document
                .match_indices(end_marker)
                .map(|(position, _)| (position, MarkerKind::End)),
        )
        .collect::<Vec<_>>();
    markers.sort_by_key(|(position, _)| *position);
    markers
}

fn validate_markers(
    markers: &[(usize, MarkerKind)],
) -> Result<Option<(usize, usize)>, InstructionDocumentError> {
    let Some(&(first_position, first_marker)) = markers.first() else {
        return Ok(None);
    };

    if first_marker == MarkerKind::End {
        return if markers
            .iter()
            .any(|(_, marker)| *marker == MarkerKind::Start)
        {
            Err(InstructionDocumentError::ReversedMarkers)
        } else {
            Err(InstructionDocumentError::MissingMarker {
                missing: MarkerKind::Start,
            })
        };
    }

    let Some(&(second_position, second_marker)) = markers.get(1) else {
        return Err(InstructionDocumentError::MissingMarker {
            missing: MarkerKind::End,
        });
    };
    if second_marker == MarkerKind::Start {
        return Err(InstructionDocumentError::NestedMarkers);
    }
    if let Some(&(_, repeated)) = markers.get(2) {
        return Err(InstructionDocumentError::RepeatedMarker { marker: repeated });
    }

    Ok(Some((first_position, second_position)))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::*;

    const START_MARKER: &str = "<!-- tower:mcp:start -->";
    const END_MARKER: &str = "<!-- tower:mcp:end -->";

    #[test]
    fn instruction_target_selection_prefers_agents_then_claude() {
        let root = Path::new("/workspace");
        let cases = [
            (true, true, "AGENTS.md", true),
            (true, false, "AGENTS.md", true),
            (false, true, "CLAUDE.md", true),
            (false, false, "AGENTS.md", false),
        ];

        for (agents_exists, claude_exists, expected_name, expected_existed) in cases {
            assert_eq!(
                select_instruction_target(root, agents_exists, claude_exists),
                InstructionTarget {
                    path: root.join(expected_name),
                    existed: expected_existed,
                }
            );
        }
    }

    #[test]
    fn guidance_block_renders_sorted_unique_and_escaped_tool_rows() {
        let tools = [
            ToolDesc {
                name: "tower_zeta".to_owned(),
                description: "path\\to | first\rsecond\nlast".to_owned(),
                input_schema: json!({"type": "object"}),
            },
            ToolDesc {
                name: "tower_alpha".to_owned(),
                description: "Alpha tool".to_owned(),
                input_schema: json!({"type": "object"}),
            },
            ToolDesc {
                name: "tower_alpha".to_owned(),
                description: "Alpha tool".to_owned(),
                input_schema: json!({"type": "object"}),
            },
        ];

        let rendered = render_guidance_block(&tools, NewlineStyle::CrLf);
        let expected = concat!(
            "<!-- tower:mcp:start -->\r\n",
            "## Tower MCP Usage\r\n",
            "\r\n",
            "Tower is a virtual file system for code search and symbol lookup. Use workspace-relative paths. Check the connected server's `tools/list` for additional tools.\r\n",
            "\r\n",
            "| Tool | Purpose |\r\n",
            "| --- | --- |\r\n",
            "| `tower_alpha` | Alpha tool |\r\n",
            "| `tower_zeta` | path\\\\to \\| first\\rsecond\\nlast |\r\n",
            "<!-- tower:mcp:end -->",
        );

        assert_eq!(rendered, expected);
        assert_eq!(
            rendered
                .lines()
                .filter(|line| line.starts_with("| `"))
                .count(),
            2
        );
        assert_eq!(rendered.matches(START_MARKER).count(), 1);
        assert_eq!(rendered.matches(END_MARKER).count(), 1);
        assert!(!rendered.ends_with(['\r', '\n']));
    }

    #[test]
    fn guidance_update_preserves_unmarked_content_and_newline_style() {
        struct Case {
            current: Option<&'static str>,
            block: &'static str,
            newline: NewlineStyle,
            expected: &'static str,
            action: SyncAction,
        }

        let lf_block = concat!(
            "<!-- tower:mcp:start -->\n",
            "## Tower MCP Usage\n",
            "<!-- tower:mcp:end -->",
        );
        let crlf_block = concat!(
            "<!-- tower:mcp:start -->\r\n",
            "## Tower MCP Usage\r\n",
            "<!-- tower:mcp:end -->",
        );
        let cases = [
            Case {
                current: None,
                block: lf_block,
                newline: NewlineStyle::Lf,
                expected: concat!(
                    "<!-- tower:mcp:start -->\n",
                    "## Tower MCP Usage\n",
                    "<!-- tower:mcp:end -->\n",
                ),
                action: SyncAction::Created,
            },
            Case {
                current: Some(""),
                block: lf_block,
                newline: NewlineStyle::Lf,
                expected: concat!(
                    "<!-- tower:mcp:start -->\n",
                    "## Tower MCP Usage\n",
                    "<!-- tower:mcp:end -->\n",
                ),
                action: SyncAction::Updated,
            },
            Case {
                current: Some(
                    "# Handwritten Tower prose\n\n<!-- zpm:mcp:start -->\nkeep me\n<!-- zpm:mcp:end -->\n",
                ),
                block: lf_block,
                newline: NewlineStyle::Lf,
                expected: concat!(
                    "# Handwritten Tower prose\n\n",
                    "<!-- zpm:mcp:start -->\n",
                    "keep me\n",
                    "<!-- zpm:mcp:end -->\n",
                    "<!-- tower:mcp:start -->\n",
                    "## Tower MCP Usage\n",
                    "<!-- tower:mcp:end -->\n",
                ),
                action: SyncAction::Updated,
            },
            Case {
                current: Some("handwritten Tower prose\r\nwithout trailing newline"),
                block: crlf_block,
                newline: NewlineStyle::CrLf,
                expected: concat!(
                    "handwritten Tower prose\r\n",
                    "without trailing newline\r\n",
                    "<!-- tower:mcp:start -->\r\n",
                    "## Tower MCP Usage\r\n",
                    "<!-- tower:mcp:end -->\r\n",
                ),
                action: SyncAction::Updated,
            },
            Case {
                current: Some(concat!(
                    "prefix bytes\n",
                    "<!-- tower:mcp:start -->\n",
                    "stale\n",
                    "<!-- tower:mcp:end -->",
                    "suffix bytes without final newline",
                )),
                block: lf_block,
                newline: NewlineStyle::Lf,
                expected: concat!(
                    "prefix bytes\n",
                    "<!-- tower:mcp:start -->\n",
                    "## Tower MCP Usage\n",
                    "<!-- tower:mcp:end -->",
                    "suffix bytes without final newline",
                ),
                action: SyncAction::Updated,
            },
            Case {
                current: Some(concat!(
                    "prefix bytes\r\n",
                    "<!-- tower:mcp:start -->\r\n",
                    "stale\r\n",
                    "<!-- tower:mcp:end -->\r\n",
                    "suffix bytes\r\n",
                )),
                block: crlf_block,
                newline: NewlineStyle::CrLf,
                expected: concat!(
                    "prefix bytes\r\n",
                    "<!-- tower:mcp:start -->\r\n",
                    "## Tower MCP Usage\r\n",
                    "<!-- tower:mcp:end -->\r\n",
                    "suffix bytes\r\n",
                ),
                action: SyncAction::Updated,
            },
        ];

        for case in cases {
            let update = update_instruction_document(case.current, case.block, case.newline)
                .expect("valid document layout");
            assert_eq!(update.action, case.action);
            assert_eq!(update.bytes, case.expected.as_bytes());

            let updated_text = str::from_utf8(&update.bytes).expect("test output is UTF-8");
            let rerun = update_instruction_document(Some(updated_text), case.block, case.newline)
                .expect("generated document remains valid");
            assert_eq!(rerun.action, SyncAction::Unchanged);
            assert_eq!(rerun.bytes, update.bytes);
        }
    }

    #[test]
    fn guidance_update_rejects_every_ambiguous_marker_layout() {
        let sentinel = "PRIVATE_DOCUMENT_SENTINEL";
        let cases = [
            (
                format!("{sentinel}\n{START_MARKER}\nunterminated"),
                InstructionDocumentError::MissingMarker {
                    missing: MarkerKind::End,
                },
            ),
            (
                format!("{sentinel}\n{END_MARKER}"),
                InstructionDocumentError::MissingMarker {
                    missing: MarkerKind::Start,
                },
            ),
            (
                format!("{sentinel}\n{END_MARKER}\n{START_MARKER}"),
                InstructionDocumentError::ReversedMarkers,
            ),
            (
                format!("{sentinel}\n{START_MARKER}\n{START_MARKER}\n{END_MARKER}"),
                InstructionDocumentError::NestedMarkers,
            ),
            (
                format!("{sentinel}\n{START_MARKER}\n{END_MARKER}\n{START_MARKER}"),
                InstructionDocumentError::RepeatedMarker {
                    marker: MarkerKind::Start,
                },
            ),
            (
                format!("{sentinel}\n{START_MARKER}\n{END_MARKER}\n{START_MARKER}\n{START_MARKER}"),
                InstructionDocumentError::RepeatedMarker {
                    marker: MarkerKind::Start,
                },
            ),
            (
                format!("{sentinel}\n{START_MARKER}\n{END_MARKER}\n{END_MARKER}"),
                InstructionDocumentError::RepeatedMarker {
                    marker: MarkerKind::End,
                },
            ),
        ];

        for (current, expected_error) in cases {
            let original = current.clone();
            let error =
                update_instruction_document(Some(&current), "replacement", NewlineStyle::Lf)
                    .expect_err("ambiguous markers must be rejected");
            assert_eq!(error, expected_error);
            assert_eq!(current, original);
            assert!(!format!("{error:?}").contains(sentinel));
        }
    }

    #[test]
    fn guidance_update_returns_unchanged_for_identical_bytes() {
        let block = concat!(
            "<!-- tower:mcp:start -->\n",
            "## Tower MCP Usage\n",
            "<!-- tower:mcp:end -->",
        );
        let current = format!("prefix\n{block}\nsuffix");

        let update = update_instruction_document(Some(&current), block, NewlineStyle::Lf)
            .expect("one canonical marker pair is valid");

        assert_eq!(update.action, SyncAction::Unchanged);
        assert_eq!(update.bytes, current.as_bytes());
    }
}
