#![forbid(unsafe_code)]

use extension_sdk::{Event, HostContext, InitParams, Plugin, PluginError, ProtocolError, Value};
use serde_json::{Map, json};

const FORMAT_TOOL: &str = "format";
const INVALID_PARAMS: i32 = -32_602;
const METHOD_NOT_FOUND: i32 = -32_601;
const INTERNAL_ERROR: i32 = -32_000;

#[derive(Default)]
pub struct FormatterPlugin;

impl Plugin for FormatterPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        &[FORMAT_TOOL]
    }

    fn initialize(
        &mut self,
        _params: &InitParams,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if name != FORMAT_TOOL {
            return Err(protocol_error(
                METHOD_NOT_FOUND,
                "unknown formatter tool",
                None,
            ));
        }

        let paths = match validate_format_params(params)? {
            Some(path) => vec![path],
            None => host.list_files().map_err(|_| internal_error())?,
        };

        let requested = paths.len() as u64;
        let mut accepted = 0_u64;
        let mut dropped = 0_u64;
        for path in paths {
            reject_dependency_locator(&path)?;
            match host.request_format(&path) {
                Ok(result) if result == "accepted" => accepted += 1,
                Ok(_) => dropped += 1,
                Err(_) => return Err(internal_error()),
            }
        }

        Ok(json!({
            "requested": requested,
            "accepted": accepted,
            "dropped": dropped,
        }))
    }

    fn deliver_event(
        &mut self,
        event: Event,
        host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        let Event::FileChanged { path, .. } = event else {
            return Ok(());
        };
        if is_formatter_temporary_path(&path) {
            return Ok(());
        }

        if host.request_format(&path).is_err() {
            let _ = host.log("warn", "formatter request could not be enqueued");
        }
        Ok(())
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        Ok(())
    }
}

fn validate_format_params(params: Value) -> Result<Option<String>, PluginError> {
    let Value::Object(object) = params else {
        return Err(invalid_params("formatter arguments must be an object"));
    };

    match object.len() {
        0 => Ok(None),
        1 => parse_path(object),
        _ => Err(invalid_params("formatter arguments contain unknown fields")),
    }
}

fn parse_path(mut object: Map<String, Value>) -> Result<Option<String>, PluginError> {
    let Some(value) = object.remove("path") else {
        return Err(invalid_params("formatter arguments contain unknown fields"));
    };
    let Value::String(path) = value else {
        return Err(invalid_params("formatter path must be a string"));
    };
    if path.is_empty() {
        return Err(invalid_params("formatter path must not be empty"));
    }
    Ok(Some(path))
}

fn reject_dependency_locator(path: &str) -> Result<(), PluginError> {
    let Some(reserved) = path.get(.."dependency:".len()) else {
        return Ok(());
    };
    if !reserved.eq_ignore_ascii_case("dependency:") {
        return Ok(());
    }

    let message = if path
        .strip_prefix("dependency://")
        .is_some_and(dependency_locator_is_canonical)
    {
        "dependency locator is not a workspace path"
    } else {
        "invalid dependency locator"
    };
    Err(protocol_error(
        INVALID_PARAMS,
        message,
        Some(json!({"kind": "validation_data_sentinel"})),
    ))
}

// HostCallError deliberately redacts rejected response details, so the plugin must
// classify this one public validation contract before calling request_format.
// Keep this grammar aligned with core_engine's canonical search-locator parser.
fn dependency_locator_is_canonical(locator: &str) -> bool {
    let Some((encoded_root, encoded_path)) = locator.split_once('/') else {
        return false;
    };
    let Some(root) = decode_locator_component(encoded_root) else {
        return false;
    };
    let Some(relative_path) = decode_locator_component(encoded_path) else {
        return false;
    };

    dependency_root_is_valid(&root)
        && dependency_path_is_valid(&relative_path)
        && format!(
            "{}/{}",
            encode_locator_component(&root, false),
            encode_locator_component(&relative_path, true)
        ) == locator
}

fn decode_locator_component(value: &str) -> Option<String> {
    if value.is_empty() {
        return None;
    }
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = hex_value(*bytes.get(index + 1)?)?;
            let low = hex_value(*bytes.get(index + 2)?)?;
            decoded.push(high << 4 | low);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

fn hex_value(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'A'..=b'F' => Some(value - b'A' + 10),
        b'a'..=b'f' => Some(value - b'a' + 10),
        _ => None,
    }
}

fn encode_locator_component(value: &str, preserve_slashes: bool) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'.' | b'_' | b'~')
            || (preserve_slashes && byte == b'/')
        {
            encoded.push(char::from(byte));
        } else {
            write!(encoded, "%{byte:02X}").expect("writing to a String cannot fail");
        }
    }
    encoded
}

fn dependency_root_is_valid(root: &str) -> bool {
    !root.is_empty()
        && !matches!(root, "." | "..")
        && !root.contains(['/', '\\'])
        && !root.chars().any(char::is_control)
}

fn dependency_path_is_valid(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && path.as_bytes().get(1) != Some(&b':')
        && !path.contains('\\')
        && !path.chars().any(char::is_control)
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && !matches!(segment, "." | ".."))
}

fn is_formatter_temporary_path(path: &str) -> bool {
    let formatter_temp = std::path::Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            name.ends_with(".fmt.tmp")
                || name
                    .rsplit_once('.')
                    .is_some_and(|(stem, ext)| !ext.is_empty() && stem.ends_with(".fmt.tmp"))
        });
    formatter_temp || path.contains(".tmp_write")
}

fn invalid_params(message: &'static str) -> PluginError {
    protocol_error(INVALID_PARAMS, message, None)
}

fn internal_error() -> PluginError {
    protocol_error(INTERNAL_ERROR, "formatter operation failed", None)
}

fn protocol_error(code: i32, message: &'static str, data: Option<Value>) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.to_owned(),
            data,
        },
    }
}

#[cfg(test)]
mod tests {
    use extension_protocol::{Capability, Event, HostCall, InitParams, PROTOCOL_VERSION};
    use extension_sdk::{
        HostCallError, HostOperation, InMemoryHostResult, InMemoryTestHost, Plugin, PluginError,
    };
    use serde_json::{Value, json};

    use super::FormatterPlugin;

    fn init_params() -> InitParams {
        InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "fmt-unit-tests".to_owned(),
            extension_config: None,
        }
    }

    fn host(
        capabilities: impl IntoIterator<Item = Capability>,
    ) -> InMemoryTestHost<FormatterPlugin> {
        let mut host = InMemoryTestHost::new(FormatterPlugin, capabilities, [])
            .expect("formatter plugin descriptor must be valid");
        host.initialize(init_params())
            .expect("formatter initialization must succeed");
        host
    }

    fn protocol_error(error: PluginError) -> extension_protocol::ProtocolError {
        match error {
            PluginError::Protocol { error } => error,
            PluginError::HostCall { source } => {
                panic!("expected a protocol error, got host failure: {source:?}")
            }
        }
    }

    fn assert_sanitized_internal_error(error: PluginError, private: &[&str]) {
        let error = protocol_error(error);
        assert_eq!(error.code, -32_000);
        let rendered = format!("{} {:?}", error.message, error.data);
        for value in private {
            assert!(
                !rendered.contains(value),
                "sanitized formatter error must not expose {value:?}: {rendered:?}"
            );
        }
    }

    #[test]
    fn plugin_dispatch_preserves_formatter_result_accounting() {
        let plugin = FormatterPlugin;
        assert!(
            plugin
                .manifest_toml()
                .lines()
                .any(|line| line.trim() == "protocol_version = 1")
        );
        assert_eq!(plugin.tool_bindings(), &["format"]);

        let mut host = host([
            Capability::ListFiles,
            Capability::RequestFormat,
            Capability::Log,
        ]);
        host.seed_host_result(InMemoryHostResult::RequestFormat("accepted".to_owned()));
        assert_eq!(
            host.invoke_tool("format", json!({"path": "src/main.rs"}))
                .expect("single-file formatting must dispatch"),
            json!({"requested": 1_u64, "accepted": 1_u64, "dropped": 0_u64})
        );

        host.seed_host_result(InMemoryHostResult::ListFiles(vec![
            "src/lib.rs".to_owned(),
            "src/other.rs".to_owned(),
            "README.md".to_owned(),
        ]));
        host.seed_host_result(InMemoryHostResult::RequestFormat("accepted".to_owned()));
        host.seed_host_result(InMemoryHostResult::RequestFormat("dropped".to_owned()));
        host.seed_host_result(InMemoryHostResult::RequestFormat("unexpected".to_owned()));
        assert_eq!(
            host.invoke_tool("format", json!({}))
                .expect("workspace formatting must dispatch"),
            json!({"requested": 3_u64, "accepted": 1_u64, "dropped": 2_u64})
        );
        assert_eq!(
            host.recorded_host_calls()
                .iter()
                .map(|record| &record.call)
                .collect::<Vec<_>>(),
            vec![
                &HostCall::RequestFormat {
                    path: "src/main.rs".to_owned(),
                },
                &HostCall::ListFiles,
                &HostCall::RequestFormat {
                    path: "src/lib.rs".to_owned(),
                },
                &HostCall::RequestFormat {
                    path: "src/other.rs".to_owned(),
                },
                &HostCall::RequestFormat {
                    path: "README.md".to_owned(),
                },
            ]
        );

        host.shutdown().expect("formatter shutdown must succeed");
    }

    #[test]
    fn plugin_dispatch_maps_formatter_errors_exactly() {
        let mut host = host([
            Capability::ListFiles,
            Capability::RequestFormat,
            Capability::Log,
        ]);

        for params in [
            Value::Null,
            json!([]),
            json!({"path": 17}),
            json!({"path": ""}),
            json!({"unknown": true}),
            json!({"path": "src/lib.rs", "unknown": true}),
        ] {
            let calls_before = host.recorded_host_calls().len();
            let error = protocol_error(
                host.invoke_tool("format", params)
                    .expect_err("malformed formatter arguments must be rejected"),
            );
            assert_eq!(error.code, -32_602);
            assert_eq!(host.recorded_host_calls().len(), calls_before);
        }

        let unknown = protocol_error(
            host.invoke_tool("unknown_formatter_tool", json!({}))
                .expect_err("unknown formatter tools must be rejected"),
        );
        assert_eq!(unknown.code, -32_601);

        let dependency = protocol_error(
            host.invoke_tool("format", json!({"path": "dependency://library/src/lib.rs"}))
                .expect_err("dependency locators must retain invalid-params semantics"),
        );
        assert_eq!(dependency.code, -32_602);
        assert_eq!(
            dependency.message,
            "dependency locator is not a workspace path"
        );
        assert_eq!(
            dependency.data,
            Some(json!({"kind": "validation_data_sentinel"}))
        );

        let malformed_dependency = protocol_error(
            host.invoke_tool(
                "format",
                json!({"path": "dependency://library/%2E%2E/a.rs"}),
            )
            .expect_err("encoded traversal must be rejected as a malformed dependency locator"),
        );
        assert_eq!(malformed_dependency.code, -32_602);
        assert_eq!(malformed_dependency.message, "invalid dependency locator");
        assert_eq!(
            malformed_dependency.data,
            Some(json!({"kind": "validation_data_sentinel"}))
        );

        let private_path = "src/private-workspace-path-sentinel/private-formatter-command-private formatter stderr.rs";
        host.inject_host_failure(HostOperation::RequestFormat, HostCallError::Transport);
        assert_sanitized_internal_error(
            host.invoke_tool("format", json!({"path": private_path}))
                .expect_err("request-format transport failures must be sanitized"),
            &[
                private_path,
                "private-formatter-command",
                "private formatter stderr",
            ],
        );

        host.inject_host_failure(HostOperation::ListFiles, HostCallError::Transport);
        assert_sanitized_internal_error(
            host.invoke_tool("format", json!({}))
                .expect_err("list-files transport failures must be sanitized"),
            &[
                "dependency://library/src/lib.rs",
                "private-formatter-command",
                "private formatter stderr",
            ],
        );

        for failure in [
            HostCallError::Rejected,
            HostCallError::MalformedResponse,
            HostCallError::InvalidResult,
        ] {
            host.inject_host_failure(HostOperation::RequestFormat, failure.clone());
            assert_sanitized_internal_error(
                host.invoke_tool("format", json!({"path": private_path}))
                    .expect_err("request-format host failures must be sanitized"),
                &[private_path],
            );
        }
    }

    #[test]
    fn ordinary_names_containing_formatter_markers_are_formatted() {
        let mut host = host([Capability::RequestFormat, Capability::Log]);
        for path in ["src/report.fmt.tmpnotes.rs", "src/report.fmt.tmp.notes.rs"] {
            host.seed_host_result(InMemoryHostResult::RequestFormat("accepted".to_owned()));
            host.deliver_event(Event::FileChanged {
                file_id: 7,
                path: path.to_owned(),
            })
            .unwrap();
            assert!(
                matches!(host.recorded_host_calls().last().map(|record| &record.call),
                Some(HostCall::RequestFormat { path: requested }) if requested == path)
            );
        }
    }

    #[test]
    fn formatter_owned_temporary_events_are_suppressed() {
        let mut host = host([Capability::RequestFormat, Capability::Log]);

        for path in [
            "src/lib.fmt.tmp",
            "src/lib.fmt.tmp.rs",
            "src/lib.rs.tmp_write",
        ] {
            host.deliver_event(Event::FileChanged {
                file_id: 7,
                path: path.to_owned(),
            })
            .expect("formatter-owned temporary events must be acknowledged");
        }
        assert!(host.recorded_host_calls().is_empty());
        assert!(host.requested_paths().is_empty());

        host.inject_host_failure(HostOperation::RequestFormat, HostCallError::Rejected);
        host.inject_host_failure(HostOperation::Log, HostCallError::Rejected);
        host.deliver_event(Event::FileChanged {
            file_id: 8,
            path: "src/lib.rs".to_owned(),
        })
        .expect("ordinary file-change failures and log failures must remain acknowledged");
        assert!(
            host.recorded_host_calls().is_empty(),
            "failed request-format and log calls must not fabricate adapter records"
        );

        host.seed_host_result(InMemoryHostResult::RequestFormat("accepted".to_owned()));
        host.deliver_event(Event::FileChanged {
            file_id: 9,
            path: "src/lib.rs".to_owned(),
        })
        .expect("ordinary file changes must request formatting");
        assert!(matches!(
            host.recorded_host_calls().last().map(|record| &record.call),
            Some(HostCall::RequestFormat { path }) if path == "src/lib.rs"
        ));
    }
}
