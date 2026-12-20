//! AST-specific normalization for typed SDK host calls.
//!
//! JSON-RPC framing, response matching, and inbound-frame queuing are owned by
//! `extension_sdk::run`. The AST implementation only translates typed host
//! results into the byte-oriented values consumed by its parser and tools.

use extension_protocol::{
    WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult, WorkspaceReadResult,
};
use extension_sdk::HostContext;

pub fn read_file(host: &mut dyn HostContext, path: &str) -> Result<Vec<u8>, String> {
    match host
        .read_file(path)
        .map_err(|_| "host read failed".to_owned())?
    {
        WorkspaceReadResult::Ok { content } => Ok(content.into_bytes()),
        WorkspaceReadResult::Error { .. } => Err("host read failed".to_owned()),
    }
}

pub fn list_files(host: &mut dyn HostContext) -> Result<Vec<String>, String> {
    host.list_files().map_err(|_| "host list failed".to_owned())
}

pub fn put_index(host: &mut dyn HostContext, key: &str, bytes: Vec<u8>) -> Result<(), String> {
    host.index_put(key, bytes)
        .map_err(|_| "host index write failed".to_owned())
}

pub fn apply_edits(
    host: &mut dyn HostContext,
    request: WorkspaceApplyEditsRequest,
) -> Result<WorkspaceApplyEditsResult, String> {
    host.request_apply_edits(request)
        .map_err(|_| "host edit request failed".to_owned())
}

pub fn log(host: &mut dyn HostContext, level: &str, message: &str) -> Result<(), String> {
    host.log(level, message)
        .map_err(|_| "host log failed".to_owned())
}
