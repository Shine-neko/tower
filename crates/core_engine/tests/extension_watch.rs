#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Instant;

use core_engine::adapters::daemon::wire::{read_line_capped, write_line};
use serde_json::{Value, json};
use tokio::net::UnixStream;

#[path = "support/process_binary.rs"]
mod process_binary;

#[allow(
    dead_code,
    reason = "only the daemon startup barriers and process controls are used here"
)]
#[path = "support/reconciliation_process.rs"]
mod reconciliation_process;

#[path = "support/extension_watch_process.rs"]
mod extension_watch_process;

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("core_engine belongs to the Tower workspace")
        .to_path_buf()
}

fn selected_production_binary() -> PathBuf {
    process_binary::selected_binary("TOWER_PRODUCTION_BIN")
}

fn slow_start_extension_bin() -> PathBuf {
    workspace_root().join("target/debug/slow_start_extension")
}

fn install_slow_start_extension(workspace: &Path) {
    let extension_dir = workspace.join(".tower/extensions/slow_start");
    fs::create_dir_all(&extension_dir).expect("create slow-start extension directory");
    let binary = slow_start_extension_bin()
        .to_string_lossy()
        .replace('\\', "\\\\");
    let manifest =
        fs::read_to_string(workspace_root().join("extensions/fixtures/slow_start/extension.toml"))
            .expect("read slow-start manifest")
            .lines()
            .map(|line| {
                if line.trim_start().starts_with("command") {
                    format!("command = [\"{binary}\"]")
                } else {
                    line.to_owned()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
    fs::write(extension_dir.join("extension.toml"), manifest).expect("write slow-start manifest");
}

fn slow_start_process_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

async fn await_watcher_path(
    connection: &mut UnixStream,
    id: u64,
    path: &str,
    present: bool,
    deadline: Instant,
) {
    loop {
        write_line(
            connection,
            &json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": {"name": "tower_find_file", "arguments": {"query": path}}
            })
            .to_string(),
        )
        .await
        .expect("observe watcher index through MCP");
        let response: Value = serde_json::from_str(
            &read_line_capped(connection, 1 << 20)
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let data: Value = serde_json::from_str(
            response["result"]["content"][0]["text"]
                .as_str()
                .expect("indexed path response"),
        )
        .unwrap();
        let indexed = data["paths"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry == path);
        if indexed == present {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "watcher did not publish expected indexed state for {path}: {response}"
        );
        tokio::task::yield_now().await;
    }
}

#[test]
fn watch_extension_groups_changes_rejects_stale_results_and_recovers_after_a_build_failure() {
    extension_watch_process::run_watch_extension_scenario().assert_contract();
}

#[test]
fn watch_extension_defers_activation_when_a_client_connects_before_shutdown() {
    extension_watch_process::run_watch_extension_client_arrival_deferral_scenario()
        .assert_contract();
}

#[test]
fn watch_extension_defers_activation_while_a_tool_dispatch_is_active() {
    extension_watch_process::run_watch_extension_active_dispatch_deferral_scenario()
        .assert_contract();
}

#[test]
fn watch_extension_rolls_back_failed_restart_and_stops_cleanly_during_staging() {
    extension_watch_process::run_watch_extension_rollback_and_cancellation_scenario()
        .assert_contract();
}

#[test]
fn watch_extension_stops_at_the_shared_restart_limit() {
    extension_watch_process::run_watch_extension_shared_restart_limit_scenario().assert_contract();
}

#[test]
fn watch_extension_cancellation_preserves_verified_installation_and_daemon() {
    extension_watch_process::run_watch_extension_cancellation_preserves_verified_installation_and_daemon_scenario()
        .assert_contract();
}

#[test]
fn watch_extension_redacts_sensitive_build_diagnostics() {
    extension_watch_process::run_watch_extension_redacts_sensitive_build_diagnostics_scenario()
        .assert_contract();
}
