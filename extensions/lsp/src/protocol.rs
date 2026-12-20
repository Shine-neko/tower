//! LSP-specific protocol error construction.
//!
//! JSON-RPC framing, correlation, and queued inbound requests are owned by
//! `extension_sdk::run`.

#![forbid(unsafe_code)]

use extension_protocol::{LspOperation, LspOutcome, ProtocolError};
use serde_json::Value;

pub(crate) fn read_only_outcome_error(
    outcome: LspOutcome,
    diagnostics: Vec<Value>,
) -> ProtocolError {
    let is_diagnostics = outcome.operation == Some(LspOperation::Diagnostics);
    let message = outcome.message.clone();
    let mut data = serde_json::json!({ "outcome": outcome });
    if is_diagnostics {
        data["diagnostics"] = Value::Array(diagnostics);
    }
    ProtocolError {
        code: -32_000,
        message,
        data: Some(data),
    }
}
