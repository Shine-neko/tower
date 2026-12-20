use std::collections::VecDeque;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use extension_protocol::{
    HostCall, Response, WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::session::LspSessionPool;
use crate::tools::{ToolDispatchError, ToolHost, dispatch_with_facade};

#[derive(Debug)]
enum HarnessError {
    Io(std::io::Error),
    Parse(serde_json::Error),
    HostError(Value),
    MalformedResponse,
}

impl std::fmt::Display for HarnessError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "io error: {error}"),
            Self::Parse(error) => write!(formatter, "parse error: {error}"),
            Self::HostError(error) => write!(formatter, "host error: {error}"),
            Self::MalformedResponse => formatter.write_str("malformed host response"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "type")]
pub enum QueuedFrame {
    Request {
        id: Option<Value>,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    InvalidRequest {
        envelope: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostCallIdAllocator {
    next: u64,
}

impl HostCallIdAllocator {
    pub fn new(start: u64) -> Self {
        Self { next: start }
    }

    pub fn next_id(&mut self) -> u64 {
        let id = self.next;
        self.next += 1;
        id
    }
}

pub fn frame_from_envelope(envelope: Value) -> Option<QueuedFrame> {
    let Some(method) = envelope.get("method") else {
        return if envelope.get("result").is_some() || envelope.get("error").is_some() {
            None
        } else {
            Some(QueuedFrame::InvalidRequest { envelope })
        };
    };
    if envelope.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || !method.is_string()
        || envelope.get("result").is_some()
        || envelope.get("error").is_some()
        || envelope
            .get("id")
            .is_some_and(|id| !matches!(id, Value::String(_) | Value::Number(_) | Value::Null))
    {
        return Some(QueuedFrame::InvalidRequest { envelope });
    }

    let method = method.as_str()?;
    let params = envelope.get("params").cloned().unwrap_or(Value::Null);
    let id = envelope.get("id").cloned();
    if id.is_some() {
        Some(QueuedFrame::Request {
            id,
            method: method.to_owned(),
            params,
        })
    } else {
        Some(QueuedFrame::Notification {
            method: method.to_owned(),
            params,
        })
    }
}

fn write_envelope(out: &Arc<Mutex<impl Write>>, envelope: Value) -> Result<(), HarnessError> {
    let line = serde_json::to_string(&envelope).map_err(HarnessError::Parse)?;
    let mut out = out
        .lock()
        .map_err(|_| HarnessError::Io(std::io::Error::other("output lock poisoned")))?;
    writeln!(out, "{line}").map_err(HarnessError::Io)?;
    out.flush().map_err(HarnessError::Io)
}

fn read_host_response<R>(
    lines: &mut R,
    expected_id: u64,
    queued: &mut VecDeque<QueuedFrame>,
) -> Result<Value, HarnessError>
where
    R: Iterator<Item = Result<String, std::io::Error>>,
{
    let expected = serde_json::json!(expected_id);
    loop {
        let line = match lines.next() {
            Some(Ok(line)) => line,
            Some(Err(error)) => return Err(HarnessError::Io(error)),
            None => return Err(HarnessError::MalformedResponse),
        };
        if line.trim().is_empty() {
            continue;
        }
        let envelope: Value = serde_json::from_str(line.trim()).map_err(HarnessError::Parse)?;
        if envelope.get("method").is_none()
            && envelope.get("id") == Some(&expected)
            && envelope.get("result").is_none()
            && envelope.get("error").is_none()
        {
            return Err(HarnessError::MalformedResponse);
        }
        if let Some(frame) = frame_from_envelope(envelope.clone()) {
            queued.push_back(frame);
            continue;
        }
        let result = envelope.get("result");
        let error = envelope.get("error");
        if result.is_none() && error.is_none() {
            continue;
        }
        if envelope.get("id") == Some(&expected) {
            if envelope.get("jsonrpc") != Some(&Value::String("2.0".to_owned()))
                || result.is_some() == error.is_some()
            {
                return Err(HarnessError::MalformedResponse);
            }
            return match (result, error) {
                (Some(result), None) => Ok(result.clone()),
                (None, Some(error)) => Err(HarnessError::HostError(error.clone())),
                _ => Err(HarnessError::MalformedResponse),
            };
        }
    }
}

pub fn send_response(out: &Arc<Mutex<impl Write>>, id: &Option<Value>, response: &Response) {
    if let Ok(result) = serde_json::to_value(response) {
        let _ = write_envelope(
            out,
            serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}),
        );
    }
}

pub fn send_error(out: &Arc<Mutex<impl Write>>, id: &Option<Value>, code: i32, message: &str) {
    let _ = write_envelope(
        out,
        serde_json::json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}),
    );
}

fn host_call<R>(
    out: &Arc<Mutex<impl Write>>,
    lines: &mut R,
    ids: &mut HostCallIdAllocator,
    method: &str,
    call: &HostCall,
    queued: &mut VecDeque<QueuedFrame>,
) -> Result<Value, String>
where
    R: Iterator<Item = Result<String, std::io::Error>>,
{
    let id = ids.next_id();
    write_envelope(
        out,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": serde_json::to_value(call)
                .map_err(HarnessError::Parse)
                .map_err(harness_error_message)?,
        }),
    )
    .map_err(harness_error_message)?;
    read_host_response(lines, id, queued).map_err(harness_error_message)
}

fn host_call_value<R>(
    out: &Arc<Mutex<impl Write>>,
    lines: &mut R,
    ids: &mut HostCallIdAllocator,
    method: &str,
    params: Value,
    queued: &mut VecDeque<QueuedFrame>,
) -> Result<Value, String>
where
    R: Iterator<Item = Result<String, std::io::Error>>,
{
    let id = ids.next_id();
    write_envelope(
        out,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }),
    )
    .map_err(harness_error_message)?;
    read_host_response(lines, id, queued).map_err(harness_error_message)
}

fn send_log(
    out: &Arc<Mutex<impl Write>>,
    ids: &mut HostCallIdAllocator,
    level: &str,
    message: &str,
) {
    let id = ids.next_id();
    let _ = write_envelope(
        out,
        serde_json::json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "log",
            "params": HostCall::Log {
                level: level.to_owned(),
                msg: message.to_owned(),
            },
        }),
    );
}

fn harness_error_message(error: HarnessError) -> String {
    match error {
        HarnessError::HostError(value) => value
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string()),
        other => other.to_string(),
    }
}

struct WireHost<'a, W, R> {
    out: &'a Arc<Mutex<W>>,
    lines: &'a mut R,
    next_id: &'a mut HostCallIdAllocator,
    deferred: &'a mut VecDeque<QueuedFrame>,
}

impl<W, R> ToolHost for WireHost<'_, W, R>
where
    W: Write,
    R: Iterator<Item = Result<String, std::io::Error>>,
{
    fn read_file(&mut self, path: &str) -> Result<String, String> {
        let call = HostCall::ReadFile {
            path: path.to_owned(),
            strict: None,
        };
        let raw = host_call(
            self.out,
            self.lines,
            self.next_id,
            "workspace/readFile",
            &call,
            self.deferred,
        )?;
        raw.as_str()
            .map(str::to_owned)
            .ok_or_else(|| "workspace/readFile returned unexpected value".to_owned())
    }

    fn request_apply_edits(
        &mut self,
        request: WorkspaceApplyEditsRequest,
    ) -> Result<WorkspaceApplyEditsResult, String> {
        let value = host_call_value(
            self.out,
            self.lines,
            self.next_id,
            "workspace/applyEdits",
            serde_json::to_value(request)
                .map_err(|_| "serialize WorkspaceApplyEditsRequest failed".to_owned())?,
            self.deferred,
        )?;
        serde_json::from_value(value)
            .map_err(|_| "malformed workspace/applyEdits response".to_owned())
    }

    fn log(&mut self, level: &str, message: &str) {
        send_log(self.out, self.next_id, level, message);
    }
}

#[allow(clippy::too_many_arguments)]
pub fn dispatch<W, R>(
    name: &str,
    params: Value,
    pool: &mut LspSessionPool,
    workspace_root: &PathBuf,
    out: &Arc<Mutex<W>>,
    lines: &mut R,
    next_id: &mut HostCallIdAllocator,
    deferred: &mut VecDeque<QueuedFrame>,
) -> Result<Value, ToolDispatchError>
where
    W: Write,
    R: Iterator<Item = Result<String, std::io::Error>>,
{
    let mut host = WireHost {
        out,
        lines,
        next_id,
        deferred,
    };
    dispatch_with_facade(name, params, pool, workspace_root, &mut host)
}

#[cfg(test)]
pub(crate) fn read_file<W, R>(
    path: &str,
    out: &Arc<Mutex<W>>,
    lines: &mut R,
    next_id: &mut HostCallIdAllocator,
    deferred: &mut VecDeque<QueuedFrame>,
) -> Result<String, String>
where
    W: Write,
    R: Iterator<Item = Result<String, std::io::Error>>,
{
    WireHost {
        out,
        lines,
        next_id,
        deferred,
    }
    .read_file(path)
}
