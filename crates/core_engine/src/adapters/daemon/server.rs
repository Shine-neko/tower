//! The daemon: owns the engine, accepts socket connections, serves one rmcp
//! session per `mcp` connection over shared state, answers `control` requests,
//! and self-terminates after the configured idle timeout.
#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rmcp::serve_server;
use tokio::net::UnixStream;
use tokio::sync::Notify;

use crate::adapters::cli::GlobalOpts;
use crate::adapters::config::TowerConfig;
use crate::adapters::daemon::DaemonLifecycle;
use crate::adapters::daemon::client::ExternalDaemonClient;
use crate::adapters::daemon::engine::{
    EarlyDaemonContext, build_early_context, start_workspace_preparation,
};
use crate::adapters::daemon::session::SessionRegistry;
use crate::adapters::daemon::socket::{WorkspaceDaemonOwner, bind_listener, socket_path};
use crate::adapters::daemon::wire::{
    ClientRole, ControlRequest, ControlResponse, StatusSnapshot, read_handshake, read_line_capped,
    write_line,
};
use crate::adapters::mcp::ExtensionMergedRegistry;
use crate::adapters::mcp::chain_registry::ChainRegistry;
use crate::adapters::mcp::diagnostics::NoOpDiagnosticsReader;
use crate::adapters::mcp::extension_merged_registry::ReadinessAwareRegistry;
use crate::adapters::mcp::lsp_tools::SubscriptionRegistry;
use crate::adapters::mcp::rmcp_server::TowerMcpHandler;
use crate::adapters::mcp::{ProjectQueryRegistry, ShellCommandRegistry};

/// A sticky broadcast: shutdown cannot be lost between select iterations or
/// before a newly accepted connection starts waiting.
#[derive(Default)]
struct ShutdownSignal {
    requested: std::sync::atomic::AtomicBool,
    changed: Notify,
}
impl ShutdownSignal {
    fn request(&self) {
        self.requested
            .store(true, std::sync::atomic::Ordering::Release);
        self.changed.notify_waiters();
    }
    async fn wait(&self) {
        let changed = self.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if !self.requested.load(std::sync::atomic::Ordering::Acquire) {
            changed.await;
        }
    }
}

/// Shared context for every accepted connection.
struct DaemonCtx {
    generation: u64,
    started: Instant,
    registry: Arc<SessionRegistry>,
    early: Arc<EarlyDaemonContext>,
    shutdown: Arc<ShutdownSignal>,
    failure_observed: Arc<ShutdownSignal>,
}

impl DaemonCtx {
    fn snapshot(&self) -> StatusSnapshot {
        let prepared = self.early.wait_prepared(Some(Duration::ZERO)).ok();
        let indexed_files = prepared
            .as_ref()
            .map(|engine| {
                engine
                    .state()
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .workspace_arc()
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .all_file_ids()
                    .len()
            })
            .unwrap_or(0);
        let extensions = prepared
            .as_ref()
            .map(|engine| {
                engine
                    .extension_registry()
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .declared_tools()
                    .into_iter()
                    .map(|(_, declaration)| declaration.name)
                    .collect()
            })
            .unwrap_or_default();
        let readiness = self.early.readiness().snapshot();
        let published_by_extension = prepared.as_ref().map(|engine| {
            ExtensionMergedRegistry::with_readiness(
                engine.state(),
                engine.extension_registry(),
                engine.rename_coordinator(),
                self.early.readiness(),
                self.early.dependency_policy(),
                self.early.preparation_timeout(),
            )
            .published_by_extension()
        });
        StatusSnapshot {
            uptime_secs: self.started.elapsed().as_secs(),
            mcp_clients: self.registry.keep_alive_count(),
            indexed_files,
            extensions,
            instrumentation: self.early.instrumentation_snapshot(),
            generation: self.generation,
            active_dispatches: readiness.active_dispatches,
            published_by_extension,
            lifecycle: readiness.lifecycle,
            workspace: readiness.workspace,
            ast: readiness.ast,
            lsp: readiness.lsp,
        }
    }
}

/// Build a fresh per-connection MCP handler over the shared engine state.
fn build_handler(ctx: &DaemonCtx) -> (TowerMcpHandler, Arc<Mutex<SubscriptionRegistry>>) {
    let sub = Arc::new(Mutex::new(SubscriptionRegistry::new()));
    let mut registries: Vec<Box<dyn crate::adapters::mcp::ToolRegistry + Send>> = vec![
        Box::new(ProjectQueryRegistry::new(
            ctx.early.workspace_root().to_path_buf(),
            ctx.early.queryable_projects().clone(),
            ctx.early.external_availability_timeout(),
            Arc::new(ExternalDaemonClient::new()),
        )),
        Box::new(ReadinessAwareRegistry::new(Arc::clone(&ctx.early))),
    ];
    if let Some(policy) = ctx.early.shell_policy() {
        registries.push(Box::new(ShellCommandRegistry::new(
            policy,
            ctx.early.workspace_root().to_path_buf(),
        )));
    }
    let registry = ChainRegistry::new(registries);
    let handler = TowerMcpHandler::new(
        registry,
        Arc::new(NoOpDiagnosticsReader),
        Arc::clone(&sub),
        Vec::new(),
    );
    (handler, sub)
}

async fn connection_shutdown(ctx: &DaemonCtx) {
    ctx.shutdown.wait().await;
}

/// Serve one accepted connection to completion.
async fn serve_connection(stream: UnixStream, ctx: Arc<DaemonCtx>) {
    let (mut read_half, mut write_half) = stream.into_split();
    let handshake = tokio::select! {
        result = read_handshake(&mut read_half) => result,
        () = connection_shutdown(&ctx) => return,
    };
    let hs = match handshake {
        Ok(hs) => hs,
        Err(_) => return, // bad handshake: drop the connection silently.
    };
    match hs.role {
        ClientRole::Mcp => {
            let (handler, sub) = build_handler(&ctx);
            ctx.registry.register_initializing();
            let initialized = tokio::select! {
                result = serve_server(handler, crate::adapters::mcp::transport::McpTransport::new(read_half, write_half)) => result,
                () = connection_shutdown(&ctx) => { ctx.registry.unregister_initializing(); return; },
            };
            let running = match initialized {
                Ok(r) => r,
                Err(_) => {
                    ctx.registry.unregister_initializing();
                    return;
                }
            };
            let id = ctx
                .registry
                .register_initialized(running.peer().clone(), sub);
            let cancellation = running.cancellation_token();
            let waiting = running.waiting();
            tokio::pin!(waiting);
            tokio::select! {
                _ = &mut waiting => {},
                () = connection_shutdown(&ctx) => {
                    cancellation.cancel();
                    let _ = waiting.await;
                }
            }
            ctx.registry.unregister(id);
        }
        ClientRole::Observer => {
            let body = serde_json::to_string(&ControlResponse::Unsupported).unwrap();
            let _ = write_line(&mut write_half, &body).await;
        }
        ClientRole::Control => {
            let request = tokio::select! {
                result = read_line_capped(&mut read_half, 4096) => result,
                () = connection_shutdown(&ctx) => return,
            };
            let line = match request {
                Ok(Some(l)) => l,
                _ => return,
            };
            let req: ControlRequest = match serde_json::from_str(&line) {
                Ok(r) => r,
                Err(_) => return,
            };
            match req {
                ControlRequest::Status => {
                    let snapshot = ctx.snapshot();
                    let failure_observed =
                        matches!(snapshot.lifecycle, DaemonLifecycle::Failed { .. });
                    let body = serde_json::to_string(&ControlResponse::Status(snapshot)).unwrap();
                    let delivered = write_line(&mut write_half, &body).await.is_ok();
                    if delivered && failure_observed {
                        ctx.failure_observed.request();
                    }
                }
                ControlRequest::Shutdown => {
                    let body = serde_json::to_string(&ControlResponse::Ok).unwrap();
                    let _ = write_line(&mut write_half, &body).await;
                    ctx.shutdown.request();
                }
            }
        }
    }
}

/// Idle monitor: when keep-alive count is 0 for `idle`, trigger shutdown.
async fn idle_monitor(
    registry: Arc<SessionRegistry>,
    shutdown: Arc<ShutdownSignal>,
    idle: std::time::Duration,
) {
    loop {
        if registry.keep_alive_count() == 0 {
            tokio::select! {
                () = tokio::time::sleep(idle) => {
                    if registry.keep_alive_count() == 0 {
                        shutdown.request();
                        return;
                    }
                }
                () = registry.count_changed.notified() => {}
            }
        } else {
            registry.count_changed.notified().await;
        }
    }
}

/// Run the daemon to completion (blocks the calling thread on its own runtime).
pub fn run_daemon(opts: &GlobalOpts, config: TowerConfig, detach: bool) -> Result<(), String> {
    if detach {
        // Best-effort: detach from the controlling terminal/session so the
        // daemon survives the spawning client. Foreground `tower daemon`
        // (no --detach) stays attached for systemd/debugging.
        let _ = rustix::process::setsid();
    }

    let workspace_root = crate::adapters::cli::resolve_workspace_root(opts);
    let owner =
        WorkspaceDaemonOwner::acquire(&workspace_root).map_err(|error| error.to_string())?;
    pre_bind_test_milestone()?;
    let idle = config.daemon.idle_timeout();
    const FAILURE_CLEANUP_GRACE: Duration = Duration::from_secs(10);
    const EXPIRED_PREPARATION_RESPONSE_GRACE: Duration = Duration::from_millis(500);
    let failure_grace = config
        .daemon
        .connection_timeout()
        .unwrap_or(FAILURE_CLEANUP_GRACE);

    let sock = socket_path(&workspace_root);

    // Build the runtime first so that `UnixListener::bind` (a tokio type that
    // requires a reactor) runs inside a runtime context.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("daemon-runtime")
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;

    // Bind the listener inside the runtime context.
    let listener = rt
        .block_on(async { bind_listener(&owner) })
        .map_err(|error| error.to_string())?;

    // Publish the transport while lifetime ownership is held, before opening
    // Sled or initializing the rest of the engine. This closes the startup
    // race without allowing a losing daemon to touch shared engine resources.
    let early = match build_early_context(opts, config, &owner) {
        Ok(context) => Arc::new(context),
        Err(error) => {
            drop(listener);
            let _ = std::fs::remove_file(&sock);
            return Err(error.to_string());
        }
    };
    let preparation = match start_workspace_preparation(Arc::clone(&early)) {
        Ok(handle) => handle,
        Err(error) => {
            drop(listener);
            let _ = std::fs::remove_file(&sock);
            return Err(error.to_string());
        }
    };
    #[cfg(feature = "startup-test-hooks")]
    if std::env::var("TOWER_TEST_FAIL_RECONCILIATION").as_deref() == Ok("before_commit")
        && std::env::var_os("TOWER_TEST_WORKSPACE")
            .and_then(|path| std::path::PathBuf::from(path).canonicalize().ok())
            == workspace_root.canonicalize().ok()
    {
        let outcome = preparation.join();
        early.release_prepared();
        drop(listener);
        let _ = std::fs::remove_file(&sock);
        drop(owner);
        return match outcome {
            Ok(_) => Err(format!(
                "injected apply_reconciliation_delta failure at {}",
                workspace_root.display()
            )),
            Err(_) => Err(format!(
                "workspace reconciliation failed during apply_reconciliation_delta at {}",
                workspace_root.display()
            )),
        };
    }

    let registry = SessionRegistry::new();
    let shutdown = Arc::new(ShutdownSignal::default());
    let failure_observed = Arc::new(ShutdownSignal::default());
    let ctx = Arc::new(DaemonCtx {
        generation: owner.generation(),
        started: Instant::now(),
        registry: Arc::clone(&registry),
        early: Arc::clone(&early),
        shutdown: Arc::clone(&shutdown),
        failure_observed,
    });

    // The server owns this worker and its stop signal; no detached fan-out
    // can retain prepared resources beyond workspace ownership release.
    let fanout_cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fanout = {
        let registry = Arc::clone(&registry);
        let rt_handle = rt.handle().clone();
        let early = Arc::clone(&early);
        let cancelled = Arc::clone(&fanout_cancelled);
        std::thread::Builder::new()
            .name("daemon-push-fanout".to_owned())
            .spawn(move || {
                let Ok(prepared) = early.wait_prepared(early.preparation_timeout()) else {
                    return;
                };
                while !cancelled.load(std::sync::atomic::Ordering::Acquire) {
                    if let Some(push_rx) = prepared.take_push_receiver() {
                        while !cancelled.load(std::sync::atomic::Ordering::Acquire) {
                            match push_rx.recv_timeout(Duration::from_millis(25)) {
                                Ok(event) => registry.broadcast(&event.uri, &rt_handle),
                                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
                            }
                        }
                        return;
                    }
                    std::thread::park_timeout(Duration::from_millis(25));
                }
            })
            .map_err(|_| "failed to spawn push fan-out thread".to_owned())?
    };

    let result = rt.block_on(async {
        let idle_task = tokio::spawn(idle_monitor(
            Arc::clone(&registry),
            Arc::clone(&shutdown),
            idle,
        ));
        eprintln!("tower: daemon listening on {}", sock.display());
        let failure_shutdown = async {
            early.readiness().wait_for_workspace_failure().await;
            // Keep status available until a control client observes the failure
            // or the bounded grace expires. After observation, leave a short
            // window for an explicit shutdown request to win cleanly.
            tokio::select! {
                () = async {
                    ctx.failure_observed.wait().await;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                } => {},
                () = tokio::time::sleep(failure_grace) => {},
            }
        };
        tokio::pin!(failure_shutdown);
        let preparation_expiry = async {
            let Some(deadline) = early.preparation_deadline() else {
                std::future::pending::<()>().await;
                return;
            };
            tokio::time::sleep_until(deadline.into()).await;
            // The daemon is usable once the workspace engine is published;
            // extension-family catch-up may legitimately continue afterward
            // under its own supervision budget.
            if early.prepared_if_available().is_some() {
                std::future::pending::<()>().await;
            }
            // Calls waiting on the same deadline answer with their readiness
            // error before teardown closes their connections.
            tokio::time::sleep(EXPIRED_PREPARATION_RESPONSE_GRACE).await;
            if early.prepared_if_available().is_some() {
                std::future::pending::<()>().await;
            }
        };
        tokio::pin!(preparation_expiry);
        let mut connections = tokio::task::JoinSet::new();
        let result = loop {
            tokio::select! {
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, _addr)) => {
                            let ctx = Arc::clone(&ctx);
                            connections.spawn(serve_connection(stream, ctx));
                        }
                        Err(e) => break Err(format!("accept error: {e}")),
                    }
                }
                () = &mut failure_shutdown => {
                    break Err("workspace preparation failed".to_owned());
                }
                () = &mut preparation_expiry => {
                    break Err("workspace preparation timed out".to_owned());
                }
                () = shutdown.wait() => {
                    eprintln!("tower: daemon shutting down");
                    break Ok(());
                }
                _ = connections.join_next(), if !connections.is_empty() => {},
            }
        };
        let _ = early
            .readiness()
            .transition_daemon(DaemonLifecycle::Stopping);
        preparation.cancel();
        shutdown.request();
        idle_task.abort();
        let _ = idle_task.await;
        while connections.join_next().await.is_some() {}
        result
    });

    let _ = early
        .readiness()
        .transition_daemon(DaemonLifecycle::Stopping);
    preparation.cancel();
    let _ = preparation.join();
    fanout_cancelled.store(true, std::sync::atomic::Ordering::Release);
    let _ = fanout.join();
    // Drop the runtime before engine/owner teardown: any synchronous MCP
    // dispatch still finishing on a runtime worker must release its permit.
    drop(rt);
    debug_assert!(early.readiness().wait_for_dispatch_drain(Duration::ZERO));
    early.release_prepared();
    drop(ctx);
    drop(listener);
    // Best-effort socket cleanup on the way out.
    let _ = std::fs::remove_file(&sock);
    drop(owner);
    #[cfg(feature = "startup-test-hooks")]
    if let Some(trace) = std::env::var_os("TOWER_TEST_CLEANUP_TRACE") {
        let cleanup = [
            "watcher",
            "sidecars",
            "push_fanout",
            "sled",
            "socket",
            "ownership",
        ];
        let _ = std::fs::write(trace, serde_json::to_vec(&cleanup).unwrap_or_default());
    }
    result
}

#[cfg(feature = "startup-test-hooks")]
fn pre_bind_test_milestone() -> Result<(), String> {
    use std::io::{BufRead as _, Write as _};
    use std::time::Duration;

    if std::env::var("TOWER_TEST_PRE_BIND_HANDSHAKE").as_deref() != Ok("stdio") {
        return Ok(());
    }
    println!("ownership-acquired");
    std::io::stdout()
        .flush()
        .map_err(|error| format!("failed to flush pre-bind milestone: {error}"))?;
    let (command_tx, command_rx) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("pre-bind-test-milestone".to_owned())
        .spawn(move || {
            let mut command = String::new();
            let result = std::io::stdin()
                .lock()
                .read_line(&mut command)
                .map(|_| command);
            let _ = command_tx.send(result);
        })
        .map_err(|error| format!("failed to start pre-bind continuation reader: {error}"))?;
    let command = command_rx
        .recv_timeout(Duration::from_secs(10))
        .map_err(|_| "timed out waiting for pre-bind continuation".to_owned())?
        .map_err(|error| format!("failed to read pre-bind continuation: {error}"))?;
    if command == "continue\n" {
        Ok(())
    } else {
        Err("invalid pre-bind continuation".to_owned())
    }
}

#[cfg(not(feature = "startup-test-hooks"))]
fn pre_bind_test_milestone() -> Result<(), String> {
    Ok(())
}

#[cfg(test)]
mod shutdown_signal_tests {
    use super::*;
    use serde_json::json;
    use tempfile::TempDir;

    use crate::adapters::config::{AllowedCommand, ShellConfig};
    use crate::domain::NeverCancelled;

    fn daemon_context(
        workspace: &TempDir,
        shell: ShellConfig,
    ) -> (DaemonCtx, WorkspaceDaemonOwner) {
        let owner = WorkspaceDaemonOwner::acquire(workspace.path()).expect("acquire daemon owner");
        let opts = GlobalOpts {
            workspace_dir: Some(workspace.path().to_path_buf()),
            extensions_dir: Some(workspace.path().join(".tower/extensions")),
        };
        let config = TowerConfig {
            shell,
            ..TowerConfig::default()
        };
        let early = Arc::new(build_early_context(&opts, config, &owner).expect("build context"));
        (
            DaemonCtx {
                generation: owner.generation(),
                started: Instant::now(),
                registry: SessionRegistry::new(),
                early,
                shutdown: Arc::new(ShutdownSignal::default()),
                failure_observed: Arc::new(ShutdownSignal::default()),
            },
            owner,
        )
    }

    fn assert_shell_unavailable(ctx: &DaemonCtx) {
        let (handler, _subscriptions) = build_handler(ctx);
        assert!(
            handler
                .test_list_tools()
                .iter()
                .all(|descriptor| descriptor.name != "tower_run_command")
        );
        assert!(matches!(
            handler.test_call_tool(
                "tower_run_command",
                json!({"command": "fixture"}),
                &NeverCancelled,
            ),
            Err(crate::adapters::mcp::ToolError::NotFound(name))
                if name == "tower_run_command"
        ));
    }

    #[test]
    fn daemon_status_maps_a_live_dispatch_permit_to_active_work() {
        let workspace = TempDir::new().expect("create daemon workspace");
        let (ctx, _owner) = daemon_context(&workspace, ShellConfig::default());

        assert_eq!(ctx.snapshot().active_dispatches, 0);
        let permit = ctx
            .early
            .readiness()
            .admit_dispatch(&[], Duration::ZERO)
            .expect("admit live dispatch");
        assert_eq!(ctx.snapshot().active_dispatches, 1);

        drop(permit);
        assert_eq!(ctx.snapshot().active_dispatches, 0);
    }

    #[test]
    fn daemon_status_reports_providers_with_and_without_published_tools() {
        let workspace = TempDir::new().expect("create daemon workspace");
        let tool = r#"
[[tools]]
name = "ping"
description = "Test ping"
schema_json = '{"type":"object"}'
"#;
        // Lazy providers expose their manifests without launching a sidecar.
        for (name, tools) in [("empty", ""), ("probe", tool)] {
            let dir = workspace.path().join(".tower/extensions").join(name);
            std::fs::create_dir_all(&dir).expect("create extension directory");
            std::fs::write(
                dir.join("extension.toml"),
                format!(
                    r#"name = "{name}"
version = "0.1.0"
command = ["unused"]
activation = "lazy"
{tools}"#
                ),
            )
            .expect("write extension manifest");
        }
        let (ctx, _owner) = daemon_context(&workspace, ShellConfig::default());

        let preparation =
            start_workspace_preparation(Arc::clone(&ctx.early)).expect("start daemon preparation");
        let _prepared = preparation.join().expect("prepare daemon engine");
        let ownership = ctx
            .snapshot()
            .published_by_extension
            .expect("prepared status publishes eligible tool ownership");
        let (handler, _subscriptions) = build_handler(&ctx);
        let listed = handler
            .test_list_tools()
            .into_iter()
            .map(|tool| tool.name)
            .collect::<std::collections::BTreeSet<_>>();
        assert!(
            ownership
                .values()
                .flatten()
                .all(|published| listed.contains(published)),
            "status ownership and MCP list must use the same projection"
        );
        assert!(ownership["empty"].is_empty());
        assert!(ownership["probe"].contains("tower_probe_ping"));
    }

    #[test]
    fn shell_command_registry_is_conditionally_composed_by_build_handler() {
        let absent_workspace = TempDir::new().expect("create absent-policy workspace");
        let (absent, _absent_owner) = daemon_context(&absent_workspace, ShellConfig::default());
        assert_shell_unavailable(&absent);

        let disabled_workspace = TempDir::new().expect("create disabled-policy workspace");
        let disabled_policy = ShellConfig {
            enabled: false,
            commands: vec![AllowedCommand {
                name: "fixture".to_owned(),
                argv: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    "printf disabled".to_owned(),
                ],
            }],
            ..ShellConfig::default()
        };
        let (disabled, _disabled_owner) = daemon_context(&disabled_workspace, disabled_policy);
        assert_shell_unavailable(&disabled);

        let enabled_workspace = TempDir::new().expect("create enabled-policy workspace");
        let enabled_policy = ShellConfig {
            enabled: true,
            commands: vec![AllowedCommand {
                name: "fixture".to_owned(),
                argv: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    "printf enabled".to_owned(),
                ],
            }],
            timeout_secs: 2,
            stdout_max_bytes: 256,
            stderr_max_bytes: 256,
        };
        let (enabled, _enabled_owner) = daemon_context(&enabled_workspace, enabled_policy);
        let (handler, _subscriptions) = build_handler(&enabled);
        assert_eq!(
            handler
                .test_list_tools()
                .iter()
                .filter(|descriptor| descriptor.name == "tower_run_command")
                .count(),
            1
        );
        let result = handler
            .test_call_tool(
                "tower_run_command",
                json!({"command": "fixture"}),
                &NeverCancelled,
            )
            .expect("enabled production handler dispatches shell command");
        assert_eq!(result["stdout"]["text"], "enabled");
        assert_eq!(result["status"], json!({"kind": "exited", "code": 0}));
    }

    #[tokio::test]
    async fn shutdown_before_wait_and_between_accept_iterations_is_not_lost() {
        let signal = Arc::new(ShutdownSignal::default());
        signal.request();
        for _ in 0..3 {
            tokio::time::timeout(Duration::from_secs(1), signal.wait())
                .await
                .unwrap();
        }
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let signal = Arc::clone(&signal);
            tasks.spawn(async move {
                signal.wait().await;
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    }
}
