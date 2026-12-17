//! Thin client: connect-or-spawn the daemon, then relay stdio over the socket.
//! Also the `status`/`shutdown` control callers.
#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use rmcp::ServiceExt;
use rmcp::model::{CallToolRequestParams, CallToolResult};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;

use crate::adapters::cli::{GlobalOpts, resolve_workspace_root};
use crate::adapters::config;
use crate::adapters::config::{ProjectId, ProjectIdentity, QueryableProject};
use crate::adapters::daemon::socket::{
    OwnerLiveness, OwnershipError, lock_path, log_path, probe_owner, socket_path, try_connect,
};
use crate::adapters::daemon::wire::{
    ClientRole, ControlRequest, ControlResponse, Handshake, StatusSnapshot, read_line_capped,
    write_line,
};
use crate::adapters::daemon::{CapabilityReadiness, DaemonLifecycle};
use crate::domain::{CancellationSignal, ExtensionId, NeverCancelled};

pub(crate) struct WorkspaceDaemonClient {
    workspace_root: PathBuf,
    extensions_dir: Option<PathBuf>,
}

#[allow(dead_code, reason = "retained direct restart-verification contract")]
pub(crate) struct RestartExpectation {
    pub project: ProjectIdentity,
    pub extension: ExtensionId,
    pub tools: BTreeSet<String>,
    pub deadline: Option<tokio::time::Instant>,
}

#[allow(dead_code, reason = "retained direct restart-verification contract")]
pub(crate) struct RestartEvidence {
    pub status: StatusSnapshot,
    pub launch_attempt: bool,
    pub generation: u64,
}

pub(crate) struct DaemonProcess {
    child: Option<std::process::Child>,
}

pub(crate) enum WorkspaceDaemonClientError {
    Connect {
        project: ProjectIdentity,
        #[allow(dead_code, reason = "preserved as the typed connection failure source")]
        source: std::io::Error,
    },
    Protocol {
        project: ProjectIdentity,
        operation: String,
    },
    ProcessStart {
        project: ProjectIdentity,
        #[allow(
            dead_code,
            reason = "preserved as the typed process-start failure source"
        )]
        source: std::io::Error,
    },
    Wait {
        project: ProjectIdentity,
        #[allow(
            dead_code,
            reason = "preserved as the typed process-wait failure source"
        )]
        source: std::io::Error,
    },
    Status {
        project: ProjectIdentity,
        #[allow(dead_code, reason = "preserved as typed readiness failure evidence")]
        reason: String,
    },
    #[allow(dead_code, reason = "retained direct restart-verification contract")]
    ToolMismatch {
        project: ProjectIdentity,
        expected: BTreeSet<String>,
        actual: BTreeSet<String>,
    },
    Cancelled {
        project: ProjectIdentity,
        operation: String,
    },
}

impl std::fmt::Display for WorkspaceDaemonClientError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let project = match self {
            Self::Connect { project, .. }
            | Self::Protocol { project, .. }
            | Self::ProcessStart { project, .. }
            | Self::Wait { project, .. }
            | Self::Status { project, .. }
            | Self::ToolMismatch { project, .. }
            | Self::Cancelled { project, .. } => project,
        };
        write!(
            formatter,
            "workspace daemon operation failed for project {} ({})",
            project.id.as_str(),
            project.name
        )?;
        match self {
            Self::Connect { .. } => formatter.write_str(" during connect"),
            Self::Protocol { operation, .. } | Self::Cancelled { operation, .. } => {
                write!(formatter, " during {operation}")
            }
            Self::ProcessStart { .. } => formatter.write_str(" during process start"),
            Self::Wait { .. } => formatter.write_str(" during wait"),
            Self::Status { .. } => formatter.write_str(" during status"),
            Self::ToolMismatch {
                expected, actual, ..
            } => write!(
                formatter,
                ": expected {} tools {:?}, observed {} tools {:?}",
                expected.len(),
                expected,
                actual.len(),
                actual
            ),
        }
    }
}

impl std::fmt::Debug for WorkspaceDaemonClientError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, formatter)
    }
}

impl std::error::Error for WorkspaceDaemonClientError {}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        self.terminate_and_reap();
    }
}

impl DaemonProcess {
    fn new(child: std::process::Child) -> Self {
        Self { child: Some(child) }
    }

    fn child_mut(&mut self) -> &mut std::process::Child {
        self.child.as_mut().expect("daemon process remains owned")
    }

    pub(crate) fn terminate_and_reap(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if child.try_wait().ok().flatten().is_none() {
            let _ = child.kill();
        }
        let _ = child.wait();
    }

    pub(crate) fn verified_handoff(mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
    }
}

impl WorkspaceDaemonClient {
    pub(crate) fn new(workspace_root: PathBuf, extensions_dir: Option<PathBuf>) -> Self {
        Self {
            workspace_root,
            extensions_dir,
        }
    }

    pub(crate) async fn status(&self) -> Result<StatusSnapshot, WorkspaceDaemonClientError> {
        match self
            .send_control_request(ControlRequest::Status, "status")
            .await?
        {
            ControlResponse::Status(status) => Ok(status),
            ControlResponse::Ok | ControlResponse::Unsupported => {
                Err(WorkspaceDaemonClientError::Status {
                    project: self.project_identity(),
                    reason: "status response was unavailable".to_owned(),
                })
            }
        }
    }

    pub(crate) async fn shutdown(&self) -> Result<(), WorkspaceDaemonClientError> {
        match self
            .send_control_request(ControlRequest::Shutdown, "shutdown")
            .await?
        {
            ControlResponse::Ok => Ok(()),
            ControlResponse::Status(_) | ControlResponse::Unsupported => {
                Err(WorkspaceDaemonClientError::Status {
                    project: self.project_identity(),
                    reason: "shutdown was not acknowledged".to_owned(),
                })
            }
        }
    }

    pub(crate) async fn wait_for_predecessor_release(
        &self,
        cancellation: &dyn CancellationSignal,
    ) -> Result<(), WorkspaceDaemonClientError> {
        loop {
            if cancellation.is_cancelled() {
                return Err(WorkspaceDaemonClientError::Cancelled {
                    project: self.project_identity(),
                    operation: "restart_and_verify".to_owned(),
                });
            }
            match probe_owner(&self.workspace_root) {
                Ok(OwnerLiveness::Dead | OwnerLiveness::Absent) => return Ok(()),
                Ok(OwnerLiveness::Live) => tokio::time::sleep(Duration::from_millis(25)).await,
                Err(error) => {
                    return Err(WorkspaceDaemonClientError::Wait {
                        project: self.project_identity(),
                        source: std::io::Error::other(error),
                    });
                }
            }
        }
    }

    pub(crate) async fn spawn(&self) -> Result<DaemonProcess, WorkspaceDaemonClientError> {
        spawn_daemon(&self.workspace_root, self.extensions_dir.as_deref())
            .map(DaemonProcess::new)
            .map_err(|source| WorkspaceDaemonClientError::ProcessStart {
                project: self.project_identity(),
                source,
            })
    }

    pub(crate) async fn wait_ready(
        &self,
        process: &mut DaemonProcess,
        cancellation: &dyn CancellationSignal,
    ) -> Result<StatusSnapshot, WorkspaceDaemonClientError> {
        self.wait_ready_after_generation(process, cancellation, None)
            .await
    }

    async fn wait_ready_after_generation(
        &self,
        process: &mut DaemonProcess,
        cancellation: &dyn CancellationSignal,
        predecessor_generation: Option<u64>,
    ) -> Result<StatusSnapshot, WorkspaceDaemonClientError> {
        let deadline = config::load(&self.workspace_root)
            .map_err(|_| WorkspaceDaemonClientError::Status {
                project: self.project_identity(),
                reason: "daemon configuration is invalid".to_owned(),
            })?
            .daemon
            .connection_timeout()
            .map(|timeout| tokio::time::Instant::now() + timeout);
        loop {
            if cancellation.is_cancelled() {
                process.terminate_and_reap();
                return Err(WorkspaceDaemonClientError::Cancelled {
                    project: self.project_identity(),
                    operation: "wait_ready".to_owned(),
                });
            }
            if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                process.terminate_and_reap();
                return Err(WorkspaceDaemonClientError::Status {
                    project: self.project_identity(),
                    reason: "daemon readiness timed out".to_owned(),
                });
            }
            match process.child_mut().try_wait() {
                Ok(Some(_)) => {
                    process.terminate_and_reap();
                    return Err(WorkspaceDaemonClientError::Wait {
                        project: self.project_identity(),
                        source: std::io::Error::other(
                            "daemon process exited before readiness was observed",
                        ),
                    });
                }
                Err(source) => {
                    process.terminate_and_reap();
                    return Err(WorkspaceDaemonClientError::Wait {
                        project: self.project_identity(),
                        source,
                    });
                }
                Ok(None) => {}
            }
            let status = match await_with_cancellation(cancellation, self.status()).await {
                Some(status) => status,
                None => {
                    process.terminate_and_reap();
                    return Err(self.cancelled_wait_ready());
                }
            };
            match status {
                Ok(status)
                    if status.lifecycle == DaemonLifecycle::Ready
                        && status.workspace == CapabilityReadiness::Ready
                        && predecessor_generation != Some(status.generation) =>
                {
                    return Ok(status);
                }
                Ok(status)
                    if matches!(
                        status.lifecycle,
                        DaemonLifecycle::Failed { .. } | DaemonLifecycle::Stopping
                    ) =>
                {
                    process.terminate_and_reap();
                    return Err(WorkspaceDaemonClientError::Status {
                        project: self.project_identity(),
                        reason: "daemon cannot become ready".to_owned(),
                    });
                }
                Ok(_) | Err(WorkspaceDaemonClientError::Connect { .. }) => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(error) => {
                    process.terminate_and_reap();
                    return Err(error);
                }
            }
        }
    }

    #[allow(dead_code, reason = "retained direct restart-verification contract")]
    pub(crate) async fn restart_and_verify(
        &self,
        expectation: &RestartExpectation,
        cancellation: &dyn CancellationSignal,
    ) -> Result<RestartEvidence, WorkspaceDaemonClientError> {
        let operation = async {
            if cancellation.is_cancelled() {
                return Err(WorkspaceDaemonClientError::Cancelled {
                    project: expectation.project.clone(),
                    operation: "restart_and_verify".to_owned(),
                });
            }
            let predecessor = await_with_cancellation(cancellation, self.status())
                .await
                .ok_or_else(|| self.cancelled_wait_ready())?
                .map_err(|error| error.with_project(expectation.project.clone()))?;
            await_with_cancellation(cancellation, self.shutdown())
                .await
                .ok_or_else(|| self.cancelled_wait_ready())?
                .map_err(|error| error.with_project(expectation.project.clone()))?;
            self.wait_for_predecessor_release(cancellation)
                .await
                .map_err(|error| error.with_project(expectation.project.clone()))?;
            let mut process = self
                .spawn()
                .await
                .map_err(|error| error.with_project(expectation.project.clone()))?;
            let status = self
                .wait_ready_after_generation(
                    &mut process,
                    cancellation,
                    Some(predecessor.generation),
                )
                .await
                .map_err(|error| error.with_project(expectation.project.clone()))?;
            let (advertised_status, actual) = self
                .advertised_tools_snapshot(&expectation.extension, cancellation)
                .await
                .map_err(|error| error.with_project(expectation.project.clone()))?;
            if advertised_status.generation != status.generation {
                return Err(WorkspaceDaemonClientError::Protocol {
                    project: expectation.project.clone(),
                    operation: "wait_ready".to_owned(),
                });
            }
            if actual != expectation.tools {
                return Err(WorkspaceDaemonClientError::ToolMismatch {
                    project: expectation.project.clone(),
                    expected: expectation.tools.clone(),
                    actual,
                });
            }
            let evidence = RestartEvidence {
                generation: status.generation,
                status,
                launch_attempt: true,
            };
            process.verified_handoff();
            Ok(evidence)
        };
        if let Some(deadline) = expectation.deadline {
            tokio::time::timeout_at(deadline, operation)
                .await
                .map_err(|_| WorkspaceDaemonClientError::Status {
                    project: expectation.project.clone(),
                    reason: "restart verification timed out".to_owned(),
                })?
        } else {
            operation.await
        }
    }

    #[allow(
        dead_code,
        reason = "standalone probe for callers without a restart signal"
    )]
    pub(crate) async fn advertised_tools(
        &self,
        extension: &ExtensionId,
    ) -> Result<BTreeSet<String>, WorkspaceDaemonClientError> {
        self.advertised_tools_snapshot(extension, &NeverCancelled)
            .await
            .map(|(_, tools)| tools)
    }

    pub(crate) async fn advertised_tools_snapshot(
        &self,
        extension: &ExtensionId,
        cancellation: &dyn CancellationSignal,
    ) -> Result<(StatusSnapshot, BTreeSet<String>), WorkspaceDaemonClientError> {
        let before = await_with_cancellation(cancellation, self.status())
            .await
            .ok_or_else(|| self.cancelled_wait_ready())??;
        let before_ownership = before
            .published_by_extension
            .as_ref()
            .ok_or_else(|| self.protocol_error("wait_ready"))?;
        let claimed = before_ownership
            .get(extension.as_str())
            .cloned()
            .ok_or_else(|| self.protocol_error("wait_ready"))?;

        let socket = socket_path(&self.workspace_root);
        let mut stream = await_with_cancellation(cancellation, try_connect(&socket))
            .await
            .ok_or_else(|| self.cancelled_wait_ready())?
            .map_err(|source| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source,
            })?
            .ok_or_else(|| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source: std::io::Error::new(
                    std::io::ErrorKind::NotConnected,
                    "workspace daemon is not running",
                ),
            })?;
        await_with_cancellation(
            cancellation,
            stream.write_all(Handshake::new(ClientRole::Mcp).to_line().as_bytes()),
        )
        .await
        .ok_or_else(|| self.cancelled_wait_ready())?
        .map_err(|_| self.protocol_error("wait_ready"))?;
        await_with_cancellation(cancellation, stream.flush())
            .await
            .ok_or_else(|| self.cancelled_wait_ready())?
            .map_err(|_| self.protocol_error("wait_ready"))?;
        let client = await_with_cancellation(
            cancellation,
            <() as ServiceExt<rmcp::RoleClient>>::serve((), stream),
        )
        .await
        .ok_or_else(|| self.cancelled_wait_ready())?
        .map_err(|_| self.protocol_error("wait_ready"))?;
        let listed =
            await_with_cancellation(cancellation, client.peer().list_tools(Default::default()))
                .await;
        let _ = client.cancel().await;
        let listed = listed
            .ok_or_else(|| self.cancelled_wait_ready())?
            .map_err(|_| self.protocol_error("wait_ready"))?
            .tools
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect::<BTreeSet<_>>();
        let after = await_with_cancellation(cancellation, self.status())
            .await
            .ok_or_else(|| self.cancelled_wait_ready())??;
        if after.generation != before.generation
            || after.published_by_extension != before.published_by_extension
            || !claimed.is_subset(&listed)
        {
            return Err(self.protocol_error("wait_ready"));
        }
        Ok((after, claimed))
    }

    async fn send_control_request(
        &self,
        request: ControlRequest,
        operation: &str,
    ) -> Result<ControlResponse, WorkspaceDaemonClientError> {
        let mut connection = try_connect(&socket_path(&self.workspace_root))
            .await
            .map_err(|source| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source,
            })?
            .ok_or_else(|| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source: std::io::Error::new(
                    std::io::ErrorKind::NotConnected,
                    "workspace daemon is not running",
                ),
            })?;
        connection
            .write_all(Handshake::new(ClientRole::Control).to_line().as_bytes())
            .await
            .map_err(|source| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source,
            })?;
        let request =
            serde_json::to_string(&request).map_err(|_| self.protocol_error(operation))?;
        write_line(&mut connection, &request)
            .await
            .map_err(|source| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source,
            })?;
        let response = read_line_capped(&mut connection, 1 << 20)
            .await
            .map_err(|source| {
                if source.kind() == std::io::ErrorKind::InvalidData {
                    self.protocol_error(operation)
                } else {
                    WorkspaceDaemonClientError::Connect {
                        project: self.project_identity(),
                        source,
                    }
                }
            })?
            .ok_or_else(|| WorkspaceDaemonClientError::Connect {
                project: self.project_identity(),
                source: std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "workspace daemon closed the control connection",
                ),
            })?;
        serde_json::from_str(&response).map_err(|_| self.protocol_error(operation))
    }

    fn protocol_error(&self, operation: &str) -> WorkspaceDaemonClientError {
        WorkspaceDaemonClientError::Protocol {
            project: self.project_identity(),
            operation: operation.to_owned(),
        }
    }

    fn cancelled_wait_ready(&self) -> WorkspaceDaemonClientError {
        WorkspaceDaemonClientError::Cancelled {
            project: self.project_identity(),
            operation: "wait_ready".to_owned(),
        }
    }

    fn project_identity(&self) -> ProjectIdentity {
        let name = self
            .workspace_root
            .file_name()
            .and_then(|name| name.to_str())
            .filter(|name| !name.trim().is_empty())
            .unwrap_or("workspace")
            .to_owned();
        ProjectIdentity {
            id: ProjectId::new(name.clone()).expect("non-empty workspace identity"),
            name,
        }
    }
}

impl WorkspaceDaemonClientError {
    #[allow(dead_code, reason = "used by the direct restart-verification contract")]
    fn with_project(self, project: ProjectIdentity) -> Self {
        match self {
            Self::Connect { source, .. } => Self::Connect { project, source },
            Self::Protocol { operation, .. } => Self::Protocol { project, operation },
            Self::ProcessStart { source, .. } => Self::ProcessStart { project, source },
            Self::Wait { source, .. } => Self::Wait { project, source },
            Self::Status { reason, .. } => Self::Status { project, reason },
            Self::ToolMismatch {
                expected, actual, ..
            } => Self::ToolMismatch {
                project,
                expected,
                actual,
            },
            Self::Cancelled { operation, .. } => Self::Cancelled { project, operation },
        }
    }
}

#[derive(Debug)]
pub enum ExternalDaemonError {
    AvailabilityTimeout {
        project: ProjectIdentity,
    },
    Cancelled {
        project: ProjectIdentity,
        operation: String,
    },
    Handshake {
        project: ProjectIdentity,
        source: std::io::Error,
    },
    Initialize {
        project: ProjectIdentity,
        message: String,
    },
    TargetCall {
        project: ProjectIdentity,
        operation: String,
        message: String,
    },
    Decode {
        project: ProjectIdentity,
        operation: String,
        message: String,
    },
}

impl std::fmt::Display for ExternalDaemonError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let project = match self {
            Self::AvailabilityTimeout { project }
            | Self::Cancelled { project, .. }
            | Self::Handshake { project, .. }
            | Self::Initialize { project, .. }
            | Self::TargetCall { project, .. }
            | Self::Decode { project, .. } => project,
        };
        let operation = match self {
            Self::Cancelled { operation, .. }
            | Self::TargetCall { operation, .. }
            | Self::Decode { operation, .. } => Some(operation),
            Self::AvailabilityTimeout { .. } | Self::Handshake { .. } | Self::Initialize { .. } => {
                None
            }
        };
        let failure = match self {
            Self::AvailabilityTimeout { .. } => "availability timed out",
            Self::Cancelled { .. } => "request cancelled",
            Self::Handshake { .. } => "handshake failed",
            Self::Initialize { .. } => "initialization failed",
            Self::TargetCall { .. } => "target call failed",
            Self::Decode { .. } => "target response decoding failed",
        };

        write!(
            formatter,
            "external daemon {failure} for project {} ({})",
            project.id.as_str(),
            project.name
        )?;
        if let Some(operation) = operation {
            write!(formatter, " during {operation}")?;
        }
        Ok(())
    }
}

impl std::error::Error for ExternalDaemonError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Handshake { source, .. } => Some(source),
            Self::AvailabilityTimeout { .. }
            | Self::Cancelled { .. }
            | Self::Initialize { .. }
            | Self::TargetCall { .. }
            | Self::Decode { .. } => None,
        }
    }
}

pub trait ExternalProjectConnector: Send + Sync {
    fn call(
        &self,
        project: &QueryableProject,
        operation: &str,
        arguments: Value,
        availability_timeout: Duration,
        cancellation: &dyn CancellationSignal,
    ) -> Result<Value, ExternalDaemonError>;
}

pub struct ExternalDaemonClient;

impl ExternalDaemonClient {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl Default for ExternalDaemonClient {
    fn default() -> Self {
        Self::new()
    }
}

impl ExternalProjectConnector for ExternalDaemonClient {
    fn call(
        &self,
        project: &QueryableProject,
        operation: &str,
        arguments: Value,
        availability_timeout: Duration,
        cancellation: &dyn CancellationSignal,
    ) -> Result<Value, ExternalDaemonError> {
        let identity = ProjectIdentity {
            id: project.id.clone(),
            name: project.name.clone(),
        };
        let Some(workspace_root) = project.canonical_path.as_deref() else {
            return Err(ExternalDaemonError::AvailabilityTimeout { project: identity });
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_error| ExternalDaemonError::Initialize {
                project: identity.clone(),
                message: "client runtime initialization failed".to_owned(),
            })?;
        runtime.block_on(call_external_daemon(
            workspace_root,
            &identity,
            operation,
            arguments,
            availability_timeout,
            cancellation,
        ))
    }
}

async fn call_external_daemon(
    workspace_root: &Path,
    project: &ProjectIdentity,
    operation: &str,
    arguments: Value,
    availability_timeout: Duration,
    cancellation: &dyn CancellationSignal,
) -> Result<Value, ExternalDaemonError> {
    let deadline = tokio::time::Instant::now()
        .checked_add(availability_timeout)
        .ok_or_else(|| ExternalDaemonError::AvailabilityTimeout {
            project: project.clone(),
        })?;
    let client =
        initialize_external_daemon(workspace_root, project, operation, deadline, cancellation)
            .await?;
    let result = invoke_external_tool(client, project, operation, arguments, cancellation).await?;
    decode_external_result(result, project, operation)
}

async fn initialize_external_daemon(
    workspace_root: &Path,
    project: &ProjectIdentity,
    operation: &str,
    deadline: tokio::time::Instant,
    cancellation: &dyn CancellationSignal,
) -> Result<rmcp::service::RunningService<rmcp::RoleClient, ()>, ExternalDaemonError> {
    let mut stream =
        connect_or_spawn_with_deadline(workspace_root, project, operation, deadline, cancellation)
            .await?;

    run_during_availability(deadline, cancellation, async {
        #[cfg(test)]
        test_stage_pause(workspace_root, "handshake").await;
        #[cfg(test)]
        if workspace_root.join(".tower/fail-handshake").exists() {
            return Err(std::io::Error::other("RAW_HANDSHAKE_SECRET"));
        }
        stream
            .write_all(Handshake::new(ClientRole::Mcp).to_line().as_bytes())
            .await?;
        stream.flush().await
    })
    .await
    .map_err(|error| match error {
        AvailabilityWaitError::Timeout => ExternalDaemonError::AvailabilityTimeout {
            project: project.clone(),
        },
        AvailabilityWaitError::Cancelled => ExternalDaemonError::Cancelled {
            project: project.clone(),
            operation: operation.to_owned(),
        },
        AvailabilityWaitError::Inner(source) => ExternalDaemonError::Handshake {
            project: project.clone(),
            source,
        },
    })?;

    let initialize = async {
        #[cfg(test)]
        test_stage_pause(workspace_root, "initialize").await;
        <() as ServiceExt<rmcp::RoleClient>>::serve((), stream).await
    };
    run_during_availability(deadline, cancellation, initialize)
        .await
        .map_err(|error| match error {
            AvailabilityWaitError::Timeout => ExternalDaemonError::AvailabilityTimeout {
                project: project.clone(),
            },
            AvailabilityWaitError::Cancelled => ExternalDaemonError::Cancelled {
                project: project.clone(),
                operation: operation.to_owned(),
            },
            AvailabilityWaitError::Inner(_source) => ExternalDaemonError::Initialize {
                project: project.clone(),
                message: "rmcp client initialization failed".to_owned(),
            },
        })
}

async fn invoke_external_tool(
    client: rmcp::service::RunningService<rmcp::RoleClient, ()>,
    project: &ProjectIdentity,
    operation: &str,
    arguments: Value,
    cancellation: &dyn CancellationSignal,
) -> Result<CallToolResult, ExternalDaemonError> {
    let arguments = arguments
        .as_object()
        .cloned()
        .ok_or_else(|| ExternalDaemonError::Decode {
            project: project.clone(),
            operation: operation.to_owned(),
            message: "tool arguments must be an object".to_owned(),
        })?;
    let result = {
        let call = client
            .peer()
            .call_tool(CallToolRequestParams::new(operation.to_owned()).with_arguments(arguments));
        tokio::pin!(call);
        loop {
            tokio::select! {
                result = &mut call => break Some(result),
                () = cancellation_tick() => {
                    if cancellation.is_cancelled() {
                        break None;
                    }
                }
            }
        }
    };
    let Some(result) = result else {
        let _ = client.cancel().await;
        return Err(ExternalDaemonError::Cancelled {
            project: project.clone(),
            operation: operation.to_owned(),
        });
    };
    result.map_err(|error| match error {
        rmcp::service::ServiceError::UnexpectedResponse => ExternalDaemonError::Decode {
            project: project.clone(),
            operation: operation.to_owned(),
            message: "target returned an unexpected response".to_owned(),
        },
        _other => ExternalDaemonError::TargetCall {
            project: project.clone(),
            operation: operation.to_owned(),
            message: "target request failed".to_owned(),
        },
    })
}

fn decode_external_result(
    result: CallToolResult,
    project: &ProjectIdentity,
    operation: &str,
) -> Result<Value, ExternalDaemonError> {
    if result.is_error == Some(true) {
        return Err(ExternalDaemonError::TargetCall {
            project: project.clone(),
            operation: operation.to_owned(),
            message: "target returned an error result".to_owned(),
        });
    }
    let text = result
        .content
        .first()
        .and_then(|content| content.as_text())
        .map(|content| content.text.as_str())
        .ok_or_else(|| ExternalDaemonError::Decode {
            project: project.clone(),
            operation: operation.to_owned(),
            message: "target result did not contain text content".to_owned(),
        })?;
    serde_json::from_str(text).map_err(|_error| ExternalDaemonError::Decode {
        project: project.clone(),
        operation: operation.to_owned(),
        message: "target result was not valid JSON".to_owned(),
    })
}

enum AvailabilityWaitError<E> {
    Timeout,
    Cancelled,
    Inner(E),
}

async fn run_during_availability<T, E>(
    deadline: tokio::time::Instant,
    cancellation: &dyn CancellationSignal,
    future: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, AvailabilityWaitError<E>> {
    tokio::pin!(future);
    loop {
        tokio::select! {
            result = &mut future => return result.map_err(AvailabilityWaitError::Inner),
            () = tokio::time::sleep_until(deadline) => return Err(AvailabilityWaitError::Timeout),
            () = cancellation_tick() => {
                if cancellation.is_cancelled() {
                    return Err(AvailabilityWaitError::Cancelled);
                }
            }
        }
    }
}

async fn cancellation_tick() {
    tokio::time::sleep(Duration::from_millis(5)).await;
}

async fn await_with_cancellation<T>(
    cancellation: &dyn CancellationSignal,
    future: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::pin!(future);
    loop {
        if cancellation.is_cancelled() {
            return None;
        }
        tokio::select! {
            result = &mut future => return Some(result),
            () = cancellation_tick() => {}
        }
    }
}

/// Override storage for the daemon executable path, used only in tests.
/// Production code never sets this; `daemon_exe()` falls through to `current_exe()`.
static TEST_DAEMON_EXE: std::sync::OnceLock<std::path::PathBuf> = std::sync::OnceLock::new();

#[derive(Debug)]
pub struct SpawnAttemptGuard {
    _lock: std::fs::File,
}

impl SpawnAttemptGuard {
    pub fn acquire(workspace_root: &Path) -> Result<Self, OwnershipError> {
        let path = lock_path(workspace_root);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(OwnershipError::Lock)?;
        }
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(path)
            .map_err(OwnershipError::Lock)?;
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive).map_err(
            |error| OwnershipError::Lock(std::io::Error::from_raw_os_error(error.raw_os_error())),
        )?;
        Ok(Self { _lock: lock })
    }
}

impl Drop for SpawnAttemptGuard {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self._lock, rustix::fs::FlockOperation::Unlock);
    }
}

/// Allow tests to register the `tower` binary path without touching the process
/// environment (avoids the `unsafe` `set_var` requirement in `#![forbid(unsafe_code)]`
/// test files). Only the first call takes effect; subsequent calls are ignored.
pub fn register_test_daemon_exe(path: &std::path::Path) {
    let _ = TEST_DAEMON_EXE.set(path.to_path_buf());
}

/// The `tower` executable to (re)spawn as a daemon.
///
/// Resolution order:
/// 1. [`TEST_DAEMON_EXE`] — set by integration tests via [`register_test_daemon_exe`]
///    so the test binary can distinguish itself from the real `tower` binary.
/// 2. `TOWER_TEST_BIN` env var — legacy test override via environment.
/// 3. `current_exe()` — production path: the running binary IS `tower`.
fn daemon_exe(_workspace_root: &Path) -> std::io::Result<std::path::PathBuf> {
    #[cfg(test)]
    {
        let workspace_override = _workspace_root.join(".tower/test-daemon-exe");
        if let Ok(path) = std::fs::read_to_string(workspace_override) {
            return Ok(PathBuf::from(path));
        }
    }
    if let Some(p) = TEST_DAEMON_EXE.get() {
        return Ok(p.clone());
    }
    if let Ok(p) = std::env::var("TOWER_TEST_BIN")
        && !p.is_empty()
    {
        return Ok(std::path::PathBuf::from(p));
    }
    std::env::current_exe()
}

/// Spawn a detached `tower daemon --detach` for `workspace_root`.
fn spawn_daemon(
    workspace_root: &Path,
    extensions_dir: Option<&Path>,
) -> std::io::Result<std::process::Child> {
    let exe = daemon_exe(workspace_root)?;
    let log_path = log_path(workspace_root);
    if let Some(parent) = log_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)?;
    let log2 = log.try_clone()?;
    let mut command = std::process::Command::new(exe);
    command
        .arg("daemon")
        .arg("--detach")
        .arg("--workspace-dir")
        .arg(workspace_root);
    if let Some(extensions_dir) = extensions_dir {
        command.arg("--extensions-dir").arg(extensions_dir);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log2))
        .spawn()
}

pub(crate) async fn connect_or_spawn_with_deadline(
    workspace_root: &Path,
    project: &ProjectIdentity,
    operation: &str,
    deadline: tokio::time::Instant,
    cancellation: &dyn CancellationSignal,
) -> Result<UnixStream, ExternalDaemonError> {
    if cancellation.is_cancelled() {
        return Err(map_availability_io_error(
            AvailabilityWaitError::Cancelled,
            project,
            operation,
        ));
    }
    if tokio::time::Instant::now() >= deadline {
        return Err(map_availability_io_error(
            AvailabilityWaitError::Timeout,
            project,
            operation,
        ));
    }
    acquire_daemon_socket(
        workspace_root,
        ConnectionWait::External {
            deadline,
            cancellation,
        },
    )
    .await
    .map_err(|error| map_availability_io_error(error, project, operation))
}

/// Ordinary connections retain their optional local budget and I/O error contract.
pub async fn connect_or_spawn(workspace_root: &Path) -> std::io::Result<UnixStream> {
    connect_or_spawn_with_extensions_dir(workspace_root, None).await
}

/// [`connect_or_spawn`], forwarding `--extensions-dir` to a daemon this call spawns.
/// A daemon already running keeps the extension dirs it was started with.
pub async fn connect_or_spawn_with_extensions_dir(
    workspace_root: &Path,
    extensions_dir: Option<&Path>,
) -> std::io::Result<UnixStream> {
    let timeout = config::load(workspace_root)
        .map_err(|error| std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string()))?
        .daemon
        .connection_timeout();
    let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    acquire_daemon_socket(
        workspace_root,
        ConnectionWait::Local {
            deadline,
            extensions_dir,
        },
    )
    .await
    .map_err(|error| match error {
        AvailabilityWaitError::Inner(source) => source,
        AvailabilityWaitError::Timeout => connection_timeout_error(),
        AvailabilityWaitError::Cancelled => std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "local daemon connection was cancelled",
        ),
    })
}

/// Only the external path bounds each I/O stage; local retry timing stays compatible.
#[derive(Clone, Copy)]
enum ConnectionWait<'a> {
    Local {
        deadline: Option<tokio::time::Instant>,
        extensions_dir: Option<&'a Path>,
    },
    External {
        deadline: tokio::time::Instant,
        cancellation: &'a dyn CancellationSignal,
    },
}

impl ConnectionWait<'_> {
    async fn io<T>(
        self,
        future: impl std::future::Future<Output = std::io::Result<T>>,
    ) -> Result<T, AvailabilityWaitError<std::io::Error>> {
        match self {
            Self::Local { .. } => future.await.map_err(AvailabilityWaitError::Inner),
            Self::External {
                deadline,
                cancellation,
            } => run_during_availability(deadline, cancellation, future).await,
        }
    }

    async fn retry(self) -> Result<(), AvailabilityWaitError<std::io::Error>> {
        match self {
            Self::Local { deadline, .. } => {
                if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                    return Err(AvailabilityWaitError::Timeout);
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
                Ok(())
            }
            Self::External { .. } => {
                self.io(async {
                    cancellation_tick().await;
                    Ok(())
                })
                .await
            }
        }
    }

    async fn probe(
        self,
        workspace_root: &Path,
    ) -> Result<Option<UnixStream>, AvailabilityWaitError<std::io::Error>> {
        self.io(async {
            #[cfg(test)]
            if matches!(self, Self::External { .. }) {
                test_stage_pause(workspace_root, "socket").await;
            }
            try_connect(&socket_path(workspace_root)).await
        })
        .await
    }

    async fn spawn(
        self,
        workspace_root: &Path,
    ) -> Result<std::process::Child, AvailabilityWaitError<std::io::Error>> {
        self.io(async {
            match self {
                Self::Local { extensions_dir, .. } => spawn_daemon(workspace_root, extensions_dir),
                Self::External { .. } => {
                    #[cfg(test)]
                    test_stage_pause(workspace_root, "spawn").await;
                    let root = workspace_root.to_path_buf();
                    tokio::task::spawn_blocking(move || spawn_daemon(&root, None))
                        .await
                        .map_err(std::io::Error::other)?
                }
            }
        })
        .await
    }
}

async fn acquire_daemon_socket(
    workspace_root: &Path,
    wait: ConnectionWait<'_>,
) -> Result<UnixStream, AvailabilityWaitError<std::io::Error>> {
    if let Some(stream) = wait.probe(workspace_root).await? {
        return Ok(stream);
    }
    let guard = loop {
        match SpawnAttemptGuard::acquire(workspace_root) {
            Ok(guard) => break guard,
            Err(OwnershipError::Lock(error))
                if error.raw_os_error() == Some(rustix::io::Errno::WOULDBLOCK.raw_os_error()) => {}
            Err(error) => return Err(AvailabilityWaitError::Inner(std::io::Error::other(error))),
        }
        #[cfg(test)]
        wait.io(async {
            test_stage_pause(workspace_root, "contention").await;
            Ok(())
        })
        .await?;
        wait.retry().await?;
    };
    // Another client may have published its socket while we waited for ownership.
    let stream = if let Some(stream) = wait.probe(workspace_root).await? {
        stream
    } else {
        let mut child = wait.spawn(workspace_root).await?;
        let mut child_exit = None;
        loop {
            if let Some(stream) = wait.probe(workspace_root).await? {
                break stream;
            }
            if child_exit.is_none() {
                child_exit = child.try_wait().map_err(AvailabilityWaitError::Inner)?;
            }
            if let Some(status) = child_exit
                && probe_owner(workspace_root)
                    .map_err(|error| AvailabilityWaitError::Inner(std::io::Error::other(error)))?
                    == OwnerLiveness::Dead
            {
                return Err(AvailabilityWaitError::Inner(std::io::Error::other(
                    format!("workspace daemon exited before publishing its socket ({status})"),
                )));
            }
            wait.retry().await?;
        }
    };
    drop(guard);
    Ok(stream)
}

#[cfg(test)]
async fn test_stage_pause(workspace_root: &Path, stage: &str) {
    let marker = workspace_root.join(".tower").join(format!("hold-{stage}"));
    if marker.exists() {
        std::fs::write(marker.with_extension("entered"), "entered")
            .expect("report entered acquisition stage");
        while marker.exists() {
            tokio::task::yield_now().await;
        }
    }
}

fn map_availability_io_error(
    error: AvailabilityWaitError<std::io::Error>,
    project: &ProjectIdentity,
    operation: &str,
) -> ExternalDaemonError {
    match error {
        AvailabilityWaitError::Timeout => ExternalDaemonError::AvailabilityTimeout {
            project: project.clone(),
        },
        AvailabilityWaitError::Cancelled => ExternalDaemonError::Cancelled {
            project: project.clone(),
            operation: operation.to_owned(),
        },
        AvailabilityWaitError::Inner(source) => ExternalDaemonError::Handshake {
            project: project.clone(),
            source,
        },
    }
}

fn connection_timeout_error() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "timed out connecting to workspace daemon",
    )
}

/// Relay this process's stdin/stdout to the connected socket, after sending the
/// `mcp` handshake. Returns when either side reaches EOF.
async fn relay_mcp(stream: UnixStream) -> std::io::Result<()> {
    let (mut sr, mut sw) = stream.into_split();
    sw.write_all(Handshake::new(ClientRole::Mcp).to_line().as_bytes())
        .await?;
    sw.flush().await?;

    let mut stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let up = async {
        tokio::io::copy(&mut stdin, &mut sw).await?;
        sw.shutdown().await
    };
    let down = async {
        tokio::io::copy(&mut sr, &mut stdout).await?;
        stdout.flush().await
    };

    tokio::pin!(up);
    tokio::pin!(down);
    tokio::select! {
        r = &mut up => {
            r?;
            down.await
        }
        r = &mut down => r,
    }
}

/// Blocking entrypoint for `tower mcp`.
pub fn run_mcp_client(opts: &GlobalOpts) -> Result<(), String> {
    let workspace_root = resolve_workspace_root(opts);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("mcp-client")
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;
    rt.block_on(async {
        let stream =
            connect_or_spawn_with_extensions_dir(&workspace_root, opts.extensions_dir.as_deref())
                .await
                .map_err(|e| format!("failed to reach tower daemon: {e}"))?;
        relay_mcp(stream)
            .await
            .map_err(|e| format!("relay error: {e}"))
    })
}

/// Async core of [`send_control`]: send one control request and return the response.
pub async fn send_control_async(
    opts: &GlobalOpts,
    req: ControlRequest,
) -> Result<ControlResponse, String> {
    let workspace_root = resolve_workspace_root(opts);
    let sock = socket_path(&workspace_root);
    let mut conn = try_connect(&sock)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "no running tower daemon for this workspace".to_string())?;
    conn.write_all(Handshake::new(ClientRole::Control).to_line().as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    write_line(&mut conn, &serde_json::to_string(&req).unwrap())
        .await
        .map_err(|e| e.to_string())?;
    let line = read_line_capped(&mut conn, 1 << 20)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "daemon closed without responding".to_string())?;
    serde_json::from_str::<ControlResponse>(&line).map_err(|e| e.to_string())
}

/// Send a one-shot control request to the daemon (no spawn). Blocking wrapper
/// for use from synchronous contexts (CLI `tower status` / `tower shutdown`).
///
/// For async callers (e.g. integration tests), use [`send_control_async`] instead
/// to avoid creating a nested runtime.
pub fn send_control(opts: &GlobalOpts, req: ControlRequest) -> Result<ControlResponse, String> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build tokio runtime: {e}"))?;
    rt.block_on(send_control_async(opts, req))
}

#[cfg(test)]
mod connection_error_tests {
    #[test]
    fn connection_timeout_has_stable_kind_and_message() {
        let error = super::connection_timeout_error();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(
            error.to_string(),
            "timed out connecting to workspace daemon"
        );
    }

    #[tokio::test]
    async fn invalid_socket_probe_does_not_spawn_a_daemon() {
        // A socket path that loops (ELOOP) is neither an absent nor a refused
        // Unix socket. A spawn attempt would create .tower/daemon.log under
        // this workspace. (An over-long path no longer works here: it moves
        // to $XDG_RUNTIME_DIR, see `socket_path`.)
        let workspace = tempfile::tempdir().unwrap();
        let tower = workspace.path().join(".tower");
        std::fs::create_dir(&tower).unwrap();
        std::os::unix::fs::symlink("daemon.sock", tower.join("daemon.sock")).unwrap();
        assert!(super::connect_or_spawn(workspace.path()).await.is_err());
        assert!(!tower.join("daemon.log").exists());
        assert!(!tower.join("daemon.lock").exists());
        assert!(tower.join("daemon.sock").symlink_metadata().is_ok());
    }
}

#[cfg(test)]
mod external_query_tests {
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::thread;
    use std::time::Duration;

    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};

    use super::{
        ExternalDaemonClient, ExternalDaemonError, ExternalProjectConnector, SpawnAttemptGuard,
        connect_or_spawn_with_deadline,
    };
    use crate::adapters::config::{ProjectId, ProjectIdentity, QueryableProject};
    use crate::domain::{CancellationSignal, NeverCancelled};

    #[derive(Clone)]
    struct ToggleCancellation(Arc<AtomicBool>);

    impl CancellationSignal for ToggleCancellation {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }

    enum FixtureReply {
        Result(Value),
        InitializeError,
        TargetError,
        TargetTimeout,
        MalformedResult,
        HoldUntilReleased,
    }

    /// A real daemon-socket fixture.  It deliberately speaks the daemon
    /// handshake plus JSON-RPC over Unix sockets instead of replacing the
    /// connector: GREEN must exercise the same wire boundary as production.
    struct ExternalDaemonFixture {
        _workspace: tempfile::TempDir,
        call_started: Receiver<()>,
        release: Option<Sender<()>>,
        worker: thread::JoinHandle<()>,
    }

    impl ExternalDaemonFixture {
        fn start(reply: FixtureReply) -> Self {
            let workspace = tempfile::tempdir().expect("temporary daemon fixture workspace");
            let tower_dir = workspace.path().join(".tower");
            std::fs::create_dir(&tower_dir).expect("create fixture .tower directory");
            std::fs::write(tower_dir.join("daemon.log"), "fixture log capture\n")
                .expect("initialize captured daemon log");
            let listener = UnixListener::bind(tower_dir.join("daemon.sock"))
                .expect("bind fixture daemon socket");
            let (call_started_tx, call_started) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let release = matches!(reply, FixtureReply::HoldUntilReleased).then_some(release_tx);
            let worker = thread::spawn(move || {
                let (stream, _) = listener.accept().expect("accept external daemon client");
                let mut reader = BufReader::new(stream.try_clone().expect("clone fixture stream"));
                let mut writer = stream;
                let mut line = String::new();
                if reader.read_line(&mut line).expect("read daemon handshake") == 0 {
                    return;
                }
                assert!(
                    line.contains("\"role\":\"mcp\""),
                    "expected MCP daemon handshake"
                );

                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) => return,
                        Ok(_) => {}
                        // A client cancelling or rejecting initialization may
                        // reset the socket. Only an empty frame is clean EOF;
                        // truncated requests and all other failures still fail.
                        Err(error)
                            if error.kind() == std::io::ErrorKind::ConnectionReset
                                && line.is_empty() =>
                        {
                            return;
                        }
                        Err(error) => {
                            panic!("read JSON-RPC frame: {error}; partial frame: {line:?}")
                        }
                    }
                    let frame: Value = serde_json::from_str(&line).expect("valid JSON-RPC request");
                    let Some(method) = frame.get("method").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(id) = frame.get("id").cloned() else {
                        continue;
                    };
                    let response = match method {
                        "initialize" if matches!(reply, FixtureReply::InitializeError) => json!({
                            "jsonrpc": "2.0", "id": id,
                            "error": {"code": -32603, "message": "RAW_INITIALIZATION_SECRET"}
                        }),
                        "initialize" => json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {
                                "protocolVersion": "2024-11-05",
                                "capabilities": {"tools": {}},
                                "serverInfo": {"name": "external-fixture", "version": "1"}
                            }
                        }),
                        "tools/call" => {
                            call_started_tx
                                .send(())
                                .expect("report admitted target call");
                            match &reply {
                                FixtureReply::Result(value) => json!({
                                    "jsonrpc": "2.0", "id": id,
                                    "result": {"content": [{"type": "text", "text": value.to_string()}]}
                                }),
                                FixtureReply::TargetTimeout => json!({
                                    "jsonrpc": "2.0", "id": id,
                                    "result": {"content": [{"type": "text", "text": json!({"code": "operation_timeout", "detail": "RAW_TARGET_SECRET"}).to_string()}], "isError": true}
                                }),
                                FixtureReply::TargetError => json!({
                                    "jsonrpc": "2.0", "id": id,
                                    "error": {"code": -32603, "message": "RAW_TARGET_CALL_SECRET"}
                                }),
                                FixtureReply::MalformedResult => json!({
                                    "jsonrpc": "2.0", "id": id,
                                    "result": {"content": [{"type": "text", "text": "RAW_DECODE_SECRET:not-json"}]}
                                }),
                                FixtureReply::HoldUntilReleased => {
                                    release_rx.recv().expect("release held target call");
                                    json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "result": {"content": [{"type": "text", "text": json!({"content": "released after acquisition deadline"}).to_string()}]}
                                    })
                                }
                                FixtureReply::InitializeError => {
                                    json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "error": {"code": -32603, "message": "fixture admitted a call after failed initialization"}
                                    })
                                }
                            }
                        }
                        _ => continue,
                    };
                    if writeln!(writer, "{response}").is_err() || writer.flush().is_err() {
                        return;
                    }
                }
            });
            Self {
                _workspace: workspace,
                call_started,
                release,
                worker,
            }
        }

        fn target(&self) -> QueryableProject {
            project(Some(self._workspace.path().to_path_buf()))
        }

        fn captured_logs(&self) -> String {
            std::fs::read_to_string(self._workspace.path().join(".tower/daemon.log"))
                .expect("read captured daemon log")
        }

        fn wait_for_call(&self) {
            self.call_started
                .recv_timeout(Duration::from_secs(2))
                .expect("fixture must observe exactly one admitted tools/call");
        }

        fn release(&mut self) {
            self.release
                .take()
                .expect("fixture has a releasable call")
                .send(())
                .expect("release held target call");
        }

        fn join(self) {
            self.worker
                .join()
                .expect("fixture worker must finish cleanly");
        }
    }

    fn identity() -> ProjectIdentity {
        ProjectIdentity {
            id: ProjectId::new("external".to_owned()).expect("valid fixture project id"),
            name: "External fixture".to_owned(),
        }
    }

    fn project(canonical_path: Option<PathBuf>) -> QueryableProject {
        let configured_path = PathBuf::from("configured-relative-path");
        QueryableProject {
            id: identity().id,
            name: identity().name,
            resolved_path: PathBuf::from("/resolved/path/must/not/be/probed"),
            configured_path,
            canonical_path,
        }
    }

    fn assert_availability_timeout(error: ExternalDaemonError) {
        assert!(
            matches!(
                error,
                ExternalDaemonError::AvailabilityTimeout { ref project }
                    if *project == identity()
            ),
            "expected the configured project identity on availability timeout, got {error:?}"
        );
    }

    fn hold_stage(workspace: &Path, stage: &str) -> PathBuf {
        let marker = workspace.join(".tower").join(format!("hold-{stage}"));
        std::fs::create_dir_all(marker.parent().expect("stage marker parent"))
            .expect("create stage marker parent");
        std::fs::write(&marker, "held").expect("create stage marker");
        marker
    }

    async fn poll_once<F: std::future::Future>(
        mut future: std::pin::Pin<&mut F>,
    ) -> std::task::Poll<F::Output> {
        std::future::poll_fn(|cx| std::task::Poll::Ready(future.as_mut().poll(cx))).await
    }

    // Yield to the real Unix-socket fixture while keeping virtual time fixed.
    // The wall-clock guard detects deadlocks without becoming a query budget.
    async fn drive_until<F: std::future::Future>(
        mut future: std::pin::Pin<&mut F>,
        mut observed: impl FnMut() -> bool,
    ) where
        F::Output: std::fmt::Debug,
    {
        let guard = std::time::Instant::now();
        loop {
            assert!(
                guard.elapsed() < Duration::from_secs(5),
                "fixture stage was not observed"
            );
            let outcome = poll_once(future.as_mut()).await;
            assert!(
                outcome.is_pending(),
                "operation completed before fixture stage: {outcome:?}"
            );
            if observed() {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn finish<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) -> F::Output {
        let guard = std::time::Instant::now();
        loop {
            assert!(
                guard.elapsed() < Duration::from_secs(5),
                "operation did not finish after fixture release"
            );
            if let std::task::Poll::Ready(result) = poll_once(future.as_mut()).await {
                return result;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn assert_stage_times_out(workspace: &Path, stage: &str) {
        let marker = hold_stage(workspace, stage);
        let identity = identity();
        let call = super::call_external_daemon(
            workspace,
            &identity,
            "tower_read_file",
            json!({"path": "README.md"}),
            Duration::from_secs(10),
            &NeverCancelled,
        );
        tokio::pin!(call);
        drive_until(call.as_mut(), || marker.with_extension("entered").exists()).await;
        tokio::time::advance(Duration::from_secs(11)).await;
        let error = finish(call.as_mut()).await.expect_err(
            "held stage must exhaust 10-second acquisition budget after advancing 11 seconds",
        );
        std::fs::remove_file(marker).expect("release stage marker");
        assert_availability_timeout(error);
    }

    #[tokio::test(start_paused = true)]
    async fn external_daemon_client_bounds_target_initialization() {
        let workspace = tempfile::tempdir().expect("temporary external workspace");
        let error = connect_or_spawn_with_deadline(
            workspace.path(),
            &identity(),
            "tower_read_file",
            tokio::time::Instant::now(),
            &NeverCancelled,
        )
        .await
        .expect_err("an expired acquisition deadline must not probe, contend, or spawn");
        assert_availability_timeout(error);

        let stalled_socket = tempfile::tempdir().expect("stalled socket workspace");
        assert_stage_times_out(stalled_socket.path(), "socket").await;

        // A missing daemon timeout must not quietly acquire a finite default in
        // the legacy, otherwise-unbounded connect-or-spawn API.
        assert!(
            crate::adapters::config::load_with_user(workspace.path(), None)
                .expect("default configuration loads")
                .daemon
                .connection_timeout()
                .is_none()
        );

        // Spawn-owner contention is an acquisition stage.  The eventual GREEN
        // implementation must observe this held lock under the same deadline.
        let guarded = tempfile::tempdir().expect("workspace with held spawn lock");
        let guard = SpawnAttemptGuard::acquire(guarded.path()).expect("hold spawn ownership");
        let contention = connect_or_spawn_with_deadline(
            guarded.path(),
            &identity(),
            "tower_read_file",
            tokio::time::Instant::now() + Duration::from_millis(25),
            &NeverCancelled,
        )
        .await
        .expect_err("held spawn ownership must consume the shared deadline");
        drop(guard);
        assert_availability_timeout(contention);

        let stalled_spawn = tempfile::tempdir().expect("stalled spawn workspace");
        assert_stage_times_out(stalled_spawn.path(), "spawn").await;

        let unavailable = project(None);
        let error = ExternalDaemonClient::new()
            .call(
                &unavailable,
                "tower_read_file",
                json!({"path": "README.md"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("a snapshot without a canonical path is immediately unavailable");
        assert_availability_timeout(error);
        assert!(
            !unavailable.configured_path.exists(),
            "unavailable snapshot must not probe configured path"
        );
        assert!(
            !unavailable.resolved_path.exists(),
            "unavailable snapshot must not probe resolved path"
        );
        std::fs::create_dir_all(&unavailable.configured_path)
            .expect("a later directory appearance must not alter the snapshot");
        let stale_error = ExternalDaemonClient::new()
            .call(
                &unavailable,
                "tower_read_file",
                json!({"path": "README.md"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("stale snapshot without canonical path remains unavailable");
        assert_availability_timeout(stale_error);
        assert!(
            !unavailable
                .configured_path
                .join(".tower/daemon.log")
                .exists(),
            "stale snapshot must not spawn"
        );
        std::fs::remove_dir(&unavailable.configured_path)
            .expect("remove configured-path appearance created by this test");

        for stage in ["handshake", "initialize"] {
            let fixture =
                ExternalDaemonFixture::start(FixtureReply::Result(json!({"unused": true})));
            assert_stage_times_out(fixture._workspace.path(), stage).await;
            fixture.join();
        }

        // A live target proves socket acquisition, handshake, and RMCP
        // initialization all complete within the same availability budget.
        let fixture =
            ExternalDaemonFixture::start(FixtureReply::Result(json!({"content": "ready"})));
        let target = fixture.target();
        let response = tokio::task::spawn_blocking(move || {
            ExternalDaemonClient::new().call(
                &target,
                "tower_read_file",
                json!({"path": "README.md"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
        })
        .await
        .expect("external connector worker must not panic")
        .expect("available target must initialize and answer within the shared deadline");
        fixture.join();
        assert_eq!(response, json!({"content": "ready"}));
    }

    #[tokio::test(start_paused = true)]
    async fn external_read_operation_preserves_absent_budget() {
        let mut fixture = ExternalDaemonFixture::start(FixtureReply::HoldUntilReleased);
        let root = fixture._workspace.path().to_path_buf();
        let identity = identity();
        let call = super::call_external_daemon(
            &root,
            &identity,
            "tower_read_file",
            json!({"path": "held-until-released.txt"}),
            Duration::from_secs(10),
            &NeverCancelled,
        );
        tokio::pin!(call);
        drive_until(call.as_mut(), || fixture.call_started.try_recv().is_ok()).await;
        // Admission proves initialization completed. Advance from this barrier,
        // so even a wrongly reset 10-second execution budget must expire.
        tokio::time::advance(Duration::from_secs(11)).await;
        assert!(
            poll_once(call.as_mut()).await.is_pending(),
            "admitted call must remain pending after advancing 11 seconds beyond a 10-second acquisition budget"
        );
        fixture.release();
        let result = finish(call.as_mut())
            .await
            .expect("released unlimited target call succeeds");
        assert_eq!(
            result,
            json!({"content": "released after acquisition deadline"})
        );
        tokio::task::spawn_blocking(move || fixture.join())
            .await
            .expect("join fixture without blocking asynchronous RMCP cleanup");
    }

    #[tokio::test(start_paused = true)]
    async fn external_acquisition_shares_deadline_across_socket_handshake_and_initialize() {
        for final_stage in ["handshake", "initialize"] {
            let fixture =
                ExternalDaemonFixture::start(FixtureReply::Result(json!({"unused": true})));
            let root = fixture._workspace.path().to_path_buf();
            let socket = hold_stage(&root, "socket");
            let handshake = hold_stage(&root, "handshake");
            let initialize = hold_stage(&root, "initialize");
            let identity = identity();
            let call = super::call_external_daemon(
                &root,
                &identity,
                "tower_read_file",
                json!({"path": "README.md"}),
                Duration::from_secs(10),
                &NeverCancelled,
            );
            tokio::pin!(call);
            drive_until(call.as_mut(), || socket.with_extension("entered").exists()).await;
            tokio::time::advance(Duration::from_secs(6)).await;
            std::fs::remove_file(socket).unwrap();
            drive_until(call.as_mut(), || {
                handshake.with_extension("entered").exists()
            })
            .await;
            if final_stage == "initialize" {
                tokio::time::advance(Duration::from_secs(2)).await;
                std::fs::remove_file(handshake).unwrap();
                drive_until(call.as_mut(), || {
                    initialize.with_extension("entered").exists()
                })
                .await;
                tokio::time::advance(Duration::from_secs(3)).await;
            } else {
                tokio::time::advance(Duration::from_secs(5)).await;
            }
            // The total is 11 seconds; the final phase alone consumed only 3/5.
            // A per-phase reset would leave the future pending here.
            let outcome = poll_once(call.as_mut()).await.map(|result| {
                assert_availability_timeout(result.unwrap_err());
            });
            assert!(
                outcome.is_ready(),
                "shared 10-second budget reset at {final_stage} after advancing 11 seconds: {outcome:?}"
            );
            fixture.join();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ordinary_connection_without_budget_waits_for_spawn_ownership() {
        let workspace = tempfile::tempdir().unwrap();
        let guard = SpawnAttemptGuard::acquire(workspace.path()).unwrap();
        let marker = hold_stage(workspace.path(), "contention");
        let call = super::connect_or_spawn(workspace.path());
        tokio::pin!(call);
        // Complete the absent-socket probe and reach the ownership retry loop.
        drive_until(call.as_mut(), || marker.with_extension("entered").exists()).await;
        std::fs::remove_file(marker).unwrap();
        assert!(
            poll_once(call.as_mut()).await.is_pending(),
            "ownership retry must begin before advancing virtual time"
        );
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(
            poll_once(call.as_mut()).await.is_pending(),
            "ordinary acquisition must remain unlimited after 60 virtual seconds"
        );
        let listener =
            tokio::net::UnixListener::bind(workspace.path().join(".tower/daemon.sock")).unwrap();
        drop(guard);
        tokio::time::advance(Duration::from_millis(25)).await;
        let stream = finish(call.as_mut())
            .await
            .expect("ordinary connection recovers after ownership release");
        drop(stream);
        drop(listener);
    }

    #[test]
    fn external_daemon_client_preserves_target_errors_and_cancellation() {
        let cancelled = ToggleCancellation(Arc::new(AtomicBool::new(true)));
        let error = ExternalDaemonClient::new()
            .call(
                &project(Some(PathBuf::from("/must/not/be/probed/when/cancelled"))),
                "tower_read_file",
                json!({"path": "cancelled.txt"}),
                Duration::from_secs(1),
                &cancelled,
            )
            .expect_err("caller cancellation must interrupt external acquisition or execution");

        assert!(matches!(
            error,
            ExternalDaemonError::Cancelled { project, operation }
                if project == identity() && operation == "tower_read_file"
        ));

        // Closing immediately after accept deterministically forces the
        // daemon-wire handshake producer (rather than an RMCP response) to
        // fail.  The source error may contain the sentinel path; Display may
        // not expose it to the routing layer.
        let broken_workspace = tempfile::tempdir().expect("broken handshake workspace");
        let tower_dir = broken_workspace.path().join(".tower");
        std::fs::create_dir(&tower_dir).expect("create broken fixture directory");
        let listener = UnixListener::bind(tower_dir.join("daemon.sock"))
            .expect("bind broken handshake socket");
        std::fs::write(tower_dir.join("fail-handshake"), "fail")
            .expect("install deterministic handshake failure");
        std::fs::write(tower_dir.join("daemon.log"), "fixture log capture\n")
            .expect("initialize captured handshake log");
        let peer = thread::spawn(move || {
            let (stream, _) = listener.accept().expect("accept broken handshake client");
            stream
                .shutdown(std::net::Shutdown::Both)
                .expect("close broken handshake socket");
        });
        let error = ExternalDaemonClient::new()
            .call(
                &project(Some(broken_workspace.path().to_path_buf())),
                "tower_read_file",
                json!({"path": "RAW_PATH_SECRET"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("closed daemon socket must be a typed handshake failure");
        peer.join().expect("broken handshake peer must finish");
        assert!(
            matches!(error, ExternalDaemonError::Handshake { ref project, .. } if *project == identity())
        );
        let logs = std::fs::read_to_string(tower_dir.join("daemon.log"))
            .expect("read captured handshake log");
        assert!(!error.to_string().contains("RAW_HANDSHAKE_SECRET"));
        assert!(!error.to_string().contains("RAW_PATH_SECRET"));
        assert!(!logs.contains("RAW_HANDSHAKE_SECRET"));
        assert!(!logs.contains("RAW_PATH_SECRET"));

        let fixture = ExternalDaemonFixture::start(FixtureReply::TargetTimeout);
        let target = fixture.target();
        let error = ExternalDaemonClient::new()
            .call(
                &target,
                "tower_read_file",
                json!({"path": "RAW_PATH_SECRET"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("target is_error response must retain typed target failure");
        let logs = fixture.captured_logs();
        fixture.join();
        assert!(
            matches!(error, ExternalDaemonError::TargetCall { ref project, ref operation, ref message }
            if *project == identity()
                && operation == "tower_read_file"
                && !message.contains("RAW_TARGET_SECRET")
                && !message.contains("RAW_PATH_SECRET"))
        );
        assert!(!error.to_string().contains("RAW_TARGET_SECRET"));
        assert!(!error.to_string().contains("RAW_PATH_SECRET"));
        assert!(!format!("{error:?}").contains("RAW_TARGET_SECRET"));
        assert!(!format!("{error:?}").contains("RAW_PATH_SECRET"));
        assert!(!logs.contains("RAW_TARGET_SECRET"));
        assert!(!logs.contains("RAW_PATH_SECRET"));

        let fixture = ExternalDaemonFixture::start(FixtureReply::TargetError);
        let target = fixture.target();
        let error = ExternalDaemonClient::new()
            .call(
                &target,
                "tower_read_file",
                json!({"path": "RAW_PATH_SECRET"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("target JSON-RPC failure must retain a typed target-call failure");
        let logs = fixture.captured_logs();
        fixture.join();
        assert!(
            matches!(error, ExternalDaemonError::TargetCall { ref project, ref operation, ref message }
                if *project == identity()
                    && operation == "tower_read_file"
                    && !message.contains("RAW_TARGET_CALL_SECRET")
                    && !message.contains("RAW_PATH_SECRET"))
        );
        assert!(!error.to_string().contains("RAW_TARGET_CALL_SECRET"));
        assert!(!format!("{error:?}").contains("RAW_TARGET_CALL_SECRET"));
        assert!(!logs.contains("RAW_TARGET_CALL_SECRET"));

        let fixture = ExternalDaemonFixture::start(FixtureReply::InitializeError);
        let target = fixture.target();
        let error = ExternalDaemonClient::new()
            .call(
                &target,
                "tower_read_file",
                json!({"path": "RAW_PATH_SECRET"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("initialization JSON-RPC error must retain typed initialization failure");
        let logs = fixture.captured_logs();
        fixture.join();
        assert!(
            matches!(error, ExternalDaemonError::Initialize { ref project, ref message }
                if *project == identity()
                    && !message.contains("RAW_INITIALIZATION_SECRET")
                    && !message.contains("RAW_PATH_SECRET"))
        );
        assert!(!error.to_string().contains("RAW_INITIALIZATION_SECRET"));
        assert!(!error.to_string().contains("RAW_PATH_SECRET"));
        assert!(!format!("{error:?}").contains("RAW_INITIALIZATION_SECRET"));
        assert!(!format!("{error:?}").contains("RAW_PATH_SECRET"));
        assert!(!logs.contains("RAW_INITIALIZATION_SECRET"));
        assert!(!logs.contains("RAW_PATH_SECRET"));

        let fixture = ExternalDaemonFixture::start(FixtureReply::MalformedResult);
        let target = fixture.target();
        let error = ExternalDaemonClient::new()
            .call(
                &target,
                "tower_read_file",
                json!({"path": "RAW_PATH_SECRET"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect_err("malformed target response must retain typed decode failure");
        let logs = fixture.captured_logs();
        fixture.join();
        assert!(
            matches!(error, ExternalDaemonError::Decode { ref project, ref operation, .. }
            if *project == identity() && operation == "tower_read_file"),
            "expected decode error, got {error:?}"
        );
        assert!(!error.to_string().contains("RAW_PATH_SECRET"));
        assert!(!error.to_string().contains("RAW_DECODE_SECRET"));
        assert!(!logs.contains("RAW_DECODE_SECRET"));
        assert!(!logs.contains("RAW_PATH_SECRET"));

        // Cancellation after tools/call admission must stop the source wait,
        // and a later connection must remain usable rather than inheriting
        // cancellation or poisoned transport state.
        let mut held = ExternalDaemonFixture::start(FixtureReply::HoldUntilReleased);
        let target = held.target();
        let cancellation = ToggleCancellation(Arc::new(AtomicBool::new(false)));
        let cancel_from_test = cancellation.clone();
        let (outcome_tx, outcome_rx) = mpsc::channel();
        thread::spawn(move || {
            outcome_tx
                .send(ExternalDaemonClient::new().call(
                    &target,
                    "tower_read_file",
                    json!({"path": "RAW_CANCELLED_PATH_SECRET"}),
                    Duration::from_secs(1),
                    &cancellation,
                ))
                .expect("report admitted cancellation outcome");
        });
        held.wait_for_call();
        cancel_from_test.0.store(true, Ordering::SeqCst);
        let error = outcome_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("admitted call must observe cancellation")
            .expect_err("admitted call must return Cancelled");
        assert!(matches!(
            error,
            ExternalDaemonError::Cancelled { ref project, ref operation }
                if *project == identity() && operation == "tower_read_file"
        ));
        assert!(!error.to_string().contains("RAW_CANCELLED_PATH_SECRET"));
        held.release();
        held.join();

        let recovered =
            ExternalDaemonFixture::start(FixtureReply::Result(json!({"recovered": true})));
        let target = recovered.target();
        let response = ExternalDaemonClient::new()
            .call(
                &target,
                "tower_read_file",
                json!({"path": "recovery.txt"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect("a subsequent external call must recover after cancellation");
        recovered.join();
        assert_eq!(response, json!({"recovered": true}));
    }

    #[test]
    fn external_daemon_client_does_not_cap_target_response() {
        let payload = "external-response".repeat(128 * 1024);
        let expected = json!({"content": payload});
        let fixture = ExternalDaemonFixture::start(FixtureReply::Result(expected.clone()));
        let target = fixture.target();
        let response = ExternalDaemonClient::new()
            .call(
                &target,
                "tower_read_file",
                json!({"path": "large.txt"}),
                Duration::from_secs(1),
                &NeverCancelled,
            )
            .expect("a valid large target response must be forwarded unchanged");
        fixture.join();

        assert_eq!(response, expected);
        assert!(matches!(response, Value::Object(_)));
        let encoded =
            serde_json::to_vec(&response).expect("response serializes for exact comparison");
        assert_eq!(
            encoded.len(),
            serde_json::to_vec(&expected)
                .expect("expected serializes")
                .len()
        );
        assert_eq!(
            Sha256::digest(&encoded),
            Sha256::digest(serde_json::to_vec(&expected).expect("expected serializes"))
        );
    }
}

#[cfg(test)]
mod watch_control_tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::{UnixListener, UnixStream as StdUnixStream};
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};

    use super::{
        DaemonProcess, RestartExpectation, WorkspaceDaemonClient, WorkspaceDaemonClientError,
    };
    use crate::adapters::config::{ProjectId, ProjectIdentity};
    use crate::adapters::daemon::socket::{WorkspaceDaemonOwner, socket_path};
    use crate::adapters::daemon::wire::{ControlRequest, ControlResponse, StatusSnapshot};
    use crate::adapters::daemon::{CapabilityReadiness, DaemonLifecycle};
    use crate::domain::{CancellationSignal, ExtensionId, NeverCancelled};

    #[derive(Clone, Copy)]
    enum FixtureResponse {
        Valid,
        Unsupported,
        Malformed,
    }

    struct FixtureState {
        status: StatusSnapshot,
        status_response: FixtureResponse,
        tools_response: FixtureResponse,
        tools: BTreeSet<String>,
        advance_generation_on_status: bool,
        replacement_generation_after_statuses: Option<usize>,
        pending_replacement_statuses: Option<usize>,
        workspace_ready_after_statuses: Option<usize>,
        published_by_extension_on_second_status: Option<BTreeMap<String, BTreeSet<String>>>,
        status_reads: usize,
    }

    struct WatchDaemonFixture {
        _workspace: tempfile::TempDir,
        workspace_root: PathBuf,
        stop: Arc<AtomicBool>,
        events: Arc<Mutex<Vec<String>>>,
        worker: Option<thread::JoinHandle<()>>,
    }

    impl WatchDaemonFixture {
        fn start(state: FixtureState) -> Self {
            let workspace = tempfile::tempdir().expect("create daemon fixture workspace");
            let workspace_root = workspace.path().join("watch-fixture");
            std::fs::create_dir_all(workspace_root.join(".tower"))
                .expect("create daemon fixture directory");
            let daemon = workspace_root.join("fixture-daemon.sh");
            std::fs::write(
                &daemon,
                format!(
                    "#!/bin/sh\necho $$ > '{}'\nsleep 30\n",
                    workspace_root.join(".tower/fixture-daemon-pid").display()
                ),
            )
            .expect("write daemon process fixture");
            use std::os::unix::fs::PermissionsExt as _;
            let mut permissions = std::fs::metadata(&daemon)
                .expect("read daemon process fixture permissions")
                .permissions();
            permissions.set_mode(0o700);
            std::fs::set_permissions(&daemon, permissions)
                .expect("make daemon process fixture executable");
            std::fs::write(
                workspace_root.join(".tower/test-daemon-exe"),
                daemon.as_os_str().as_encoded_bytes(),
            )
            .expect("select workspace daemon fixture executable");
            let listener = UnixListener::bind(socket_path(&workspace_root))
                .expect("bind daemon fixture socket");
            listener
                .set_nonblocking(true)
                .expect("make daemon fixture listener nonblocking");
            let stop = Arc::new(AtomicBool::new(false));
            let events = Arc::new(Mutex::new(Vec::new()));
            let worker_stop = Arc::clone(&stop);
            let worker_events = Arc::clone(&events);
            let worker = thread::spawn(move || {
                let state = Mutex::new(state);
                while !worker_stop.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            handle_connection(stream, &state, &worker_events);
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("accept daemon fixture connection: {error}"),
                    }
                }
            });
            Self {
                _workspace: workspace,
                workspace_root,
                stop,
                events,
                worker: Some(worker),
            }
        }

        fn valid() -> Self {
            Self::start(FixtureState {
                status: status_snapshot(),
                status_response: FixtureResponse::Valid,
                tools_response: FixtureResponse::Valid,
                tools: BTreeSet::from([
                    "tower_status".to_owned(),
                    "tower_ast_outline".to_owned(),
                    "tower_ast_extra".to_owned(),
                    "tower_foreign_ping".to_owned(),
                    "tower_collision".to_owned(),
                ]),
                advance_generation_on_status: false,
                replacement_generation_after_statuses: Some(1),
                pending_replacement_statuses: None,
                workspace_ready_after_statuses: None,
                published_by_extension_on_second_status: None,
                status_reads: 0,
            })
        }

        fn path(&self) -> &Path {
            &self.workspace_root
        }

        fn events(&self) -> Vec<String> {
            self.events.lock().unwrap().clone()
        }
    }

    impl Drop for WatchDaemonFixture {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            let _ = StdUnixStream::connect(socket_path(&self.workspace_root));
            if let Some(worker) = self.worker.take() {
                worker.join().expect("daemon fixture worker exits cleanly");
            }
            if let Ok(pid) =
                std::fs::read_to_string(self.workspace_root.join(".tower/fixture-daemon-pid"))
            {
                let _ = Command::new("kill").args(["-KILL", pid.trim()]).status();
            }
        }
    }

    fn handle_connection(
        stream: StdUnixStream,
        state: &Mutex<FixtureState>,
        events: &Mutex<Vec<String>>,
    ) {
        let mut reader = BufReader::new(stream.try_clone().expect("clone daemon fixture stream"));
        let mut writer = stream;
        let mut line = String::new();
        if reader.read_line(&mut line).expect("read daemon handshake") == 0 {
            return;
        }
        if line.contains("\"role\":\"control\"") {
            handle_control(&mut reader, &mut writer, state, events);
        } else if line.contains("\"role\":\"mcp\"") {
            handle_mcp(&mut reader, &mut writer, state, events);
        } else {
            panic!("unexpected daemon handshake: {line}");
        }
    }

    fn handle_control(
        reader: &mut BufReader<StdUnixStream>,
        writer: &mut StdUnixStream,
        state: &Mutex<FixtureState>,
        events: &Mutex<Vec<String>>,
    ) {
        let mut line = String::new();
        reader.read_line(&mut line).expect("read control request");
        let request: ControlRequest = serde_json::from_str(&line).expect("valid control request");
        let mut state = state.lock().unwrap();
        let (event, response) = match request {
            ControlRequest::Status => {
                events.lock().unwrap().push("status".to_owned());
                if let Some(remaining) = state.pending_replacement_statuses {
                    if remaining == 0 {
                        state.status.generation += 1;
                        state.pending_replacement_statuses = None;
                    } else {
                        state.pending_replacement_statuses = Some(remaining - 1);
                    }
                    events
                        .lock()
                        .unwrap()
                        .push(format!("status_generation:{}", state.status.generation));
                }
                if let Some(remaining) = state.workspace_ready_after_statuses {
                    if remaining == 0 {
                        state.status.workspace = CapabilityReadiness::Ready;
                        state.workspace_ready_after_statuses = None;
                    } else {
                        state.workspace_ready_after_statuses = Some(remaining - 1);
                    }
                }
                if state.status_reads == 1
                    && let Some(published_by_extension) =
                        state.published_by_extension_on_second_status.take()
                {
                    state.status.published_by_extension = Some(published_by_extension);
                }
                state.status_reads += 1;
                if state.advance_generation_on_status {
                    state.status.generation += 1;
                }
                (
                    "status",
                    match state.status_response {
                        FixtureResponse::Valid => {
                            serde_json::to_string(&ControlResponse::Status(state.status.clone()))
                                .unwrap()
                        }
                        FixtureResponse::Unsupported => {
                            serde_json::to_string(&ControlResponse::Unsupported).unwrap()
                        }
                        FixtureResponse::Malformed => "not-json".to_owned(),
                    },
                )
            }
            ControlRequest::Shutdown => {
                events.lock().unwrap().push("shutdown".to_owned());
                state.pending_replacement_statuses = state.replacement_generation_after_statuses;
                (
                    "shutdown",
                    match state.status_response {
                        FixtureResponse::Valid => {
                            serde_json::to_string(&ControlResponse::Ok).unwrap()
                        }
                        FixtureResponse::Unsupported => {
                            serde_json::to_string(&ControlResponse::Unsupported).unwrap()
                        }
                        FixtureResponse::Malformed => "not-json".to_owned(),
                    },
                )
            }
        };
        writeln!(writer, "{response}").unwrap_or_else(|error| panic!("write {event}: {error}"));
        writer.flush().expect("flush control response");
    }

    fn handle_mcp(
        reader: &mut BufReader<StdUnixStream>,
        writer: &mut StdUnixStream,
        state: &Mutex<FixtureState>,
        events: &Mutex<Vec<String>>,
    ) {
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) => {
                    events.lock().unwrap().push("mcp_released".to_owned());
                    return;
                }
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                    events.lock().unwrap().push("mcp_released".to_owned());
                    return;
                }
                Err(error) => panic!("read MCP request: {error}"),
            }
            let frame: Value = serde_json::from_str(&line).expect("valid MCP request");
            let Some(method) = frame.get("method").and_then(Value::as_str) else {
                continue;
            };
            let Some(id) = frame.get("id").cloned() else {
                continue;
            };
            let response = match method {
                "initialize" => json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": "2024-11-05",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "watch-fixture", "version": "1"}
                    }
                }),
                "tools/list" => {
                    events.lock().unwrap().push("tools/list".to_owned());
                    let state = state.lock().unwrap();
                    match state.tools_response {
                        FixtureResponse::Valid => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "tools": state.tools.iter().map(|name| json!({
                                    "name": name,
                                    "description": "fixture tool",
                                    "inputSchema": {"type": "object"}
                                })).collect::<Vec<_>>()
                            }
                        }),
                        FixtureResponse::Unsupported => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {"code": -32601, "message": "unsupported"}
                        }),
                        FixtureResponse::Malformed => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {"tools": "not-a-list"}
                        }),
                    }
                }
                _ => continue,
            };
            writeln!(writer, "{response}").expect("write MCP response");
            writer.flush().expect("flush MCP response");
        }
    }

    fn status_snapshot() -> StatusSnapshot {
        StatusSnapshot {
            uptime_secs: 9,
            mcp_clients: 0,
            indexed_files: 4,
            extensions: vec!["ast".to_owned(), "foreign".to_owned(), "empty".to_owned()],
            instrumentation: Default::default(),
            generation: 41,
            active_dispatches: 2,
            published_by_extension: Some(BTreeMap::from([
                (
                    "ast".to_owned(),
                    BTreeSet::from(["tower_ast_extra".to_owned(), "tower_ast_outline".to_owned()]),
                ),
                (
                    "foreign".to_owned(),
                    BTreeSet::from([
                        "tower_collision".to_owned(),
                        "tower_foreign_ping".to_owned(),
                    ]),
                ),
                ("empty".to_owned(), BTreeSet::new()),
            ])),
            lifecycle: DaemonLifecycle::Ready,
            workspace: CapabilityReadiness::Ready,
            ast: CapabilityReadiness::Ready,
            lsp: CapabilityReadiness::Unavailable,
            extension_states: Vec::new(),
        }
    }

    fn project() -> ProjectIdentity {
        ProjectIdentity {
            id: ProjectId::new("watch-fixture".to_owned()).expect("valid project id"),
            name: "Watch fixture".to_owned(),
        }
    }

    struct Cancelled;

    impl CancellationSignal for Cancelled {
        fn is_cancelled(&self) -> bool {
            true
        }
    }

    struct ProcessCleanup(u32);

    impl Drop for ProcessCleanup {
        fn drop(&mut self) {
            let _ = Command::new("kill")
                .args(["-KILL", &self.0.to_string()])
                .status();
        }
    }

    fn process_is_alive(pid: u32) -> bool {
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .is_ok_and(|status| status.success())
    }

    fn stop_process(process: &mut DaemonProcess) {
        process.terminate_and_reap();
    }

    fn assert_protocol(error: WorkspaceDaemonClientError, operation: &str) {
        assert!(matches!(
            error,
            WorkspaceDaemonClientError::Protocol {
                project: ref actual,
                operation: ref actual_operation,
            } if actual.id == project().id && actual_operation == operation
        ));
    }

    #[tokio::test]
    async fn workspace_daemon_client_status_reports_connection_protocol_and_status_failures() {
        let fixture = WatchDaemonFixture::valid();
        let status = WorkspaceDaemonClient::new(fixture.path().to_path_buf(), None)
            .status()
            .await
            .expect("read selected workspace status");
        assert_eq!(status.generation, 41);
        assert_eq!(status.active_dispatches, 2);
        assert_eq!(fixture.events(), ["status"]);

        let absent = tempfile::tempdir().unwrap();
        let error = WorkspaceDaemonClient::new(absent.path().to_path_buf(), None)
            .status()
            .await
            .unwrap_err();
        assert!(matches!(error, WorkspaceDaemonClientError::Connect { .. }));

        let malformed = WatchDaemonFixture::start(FixtureState {
            status_response: FixtureResponse::Malformed,
            ..fixture_state()
        });
        let error = WorkspaceDaemonClient::new(malformed.path().to_path_buf(), None)
            .status()
            .await
            .unwrap_err();
        assert_protocol(error, "status");

        let unsupported = WatchDaemonFixture::start(FixtureState {
            status_response: FixtureResponse::Unsupported,
            ..fixture_state()
        });
        let error = WorkspaceDaemonClient::new(unsupported.path().to_path_buf(), None)
            .status()
            .await
            .unwrap_err();
        assert!(matches!(error, WorkspaceDaemonClientError::Status { .. }));

        let sensitive_errors = [
            WorkspaceDaemonClientError::Connect {
                project: project(),
                source: std::io::Error::other("RAW_CONNECT_DETAIL"),
            },
            WorkspaceDaemonClientError::ProcessStart {
                project: project(),
                source: std::io::Error::other("RAW_PROCESS_DETAIL"),
            },
            WorkspaceDaemonClientError::Wait {
                project: project(),
                source: std::io::Error::other("RAW_WAIT_DETAIL"),
            },
            WorkspaceDaemonClientError::Status {
                project: project(),
                reason: "RAW_STATUS_DETAIL".to_owned(),
            },
        ];
        for error in sensitive_errors {
            let rendered = format!("{error} {error:?}");
            assert!(rendered.contains(project().id.as_str()));
            assert!(!rendered.contains("RAW_"));
        }
        let mismatch = WorkspaceDaemonClientError::ToolMismatch {
            project: project(),
            expected: BTreeSet::from(["tower_expected".to_owned()]),
            actual: BTreeSet::from(["tower_actual".to_owned()]),
        };
        let rendered = mismatch.to_string();
        assert!(rendered.contains("expected 1 tools"));
        assert!(rendered.contains("tower_expected"));
        assert!(rendered.contains("actual"));
    }

    #[tokio::test]
    async fn workspace_daemon_client_shutdown_preserves_control_failures() {
        let fixture = WatchDaemonFixture::valid();
        WorkspaceDaemonClient::new(fixture.path().to_path_buf(), None)
            .shutdown()
            .await
            .expect("shutdown selected workspace daemon");
        assert_eq!(fixture.events(), ["shutdown"]);

        let absent = tempfile::tempdir().unwrap();
        assert!(matches!(
            WorkspaceDaemonClient::new(absent.path().to_path_buf(), None)
                .shutdown()
                .await,
            Err(WorkspaceDaemonClientError::Connect { .. })
        ));

        let malformed = WatchDaemonFixture::start(FixtureState {
            status_response: FixtureResponse::Malformed,
            ..fixture_state()
        });
        assert_protocol(
            WorkspaceDaemonClient::new(malformed.path().to_path_buf(), None)
                .shutdown()
                .await
                .unwrap_err(),
            "shutdown",
        );
    }

    #[tokio::test]
    async fn workspace_daemon_client_spawn_reports_process_start_failures() {
        let workspace = tempfile::tempdir().unwrap();
        let extensions = tempfile::tempdir().unwrap();
        let arguments = workspace.path().join("daemon-arguments");
        let daemon = write_argument_capturing_daemon(&workspace, &arguments);
        super::register_test_daemon_exe(&daemon);
        let mut spawned = WorkspaceDaemonClient::new(
            workspace.path().to_path_buf(),
            Some(extensions.path().to_path_buf()),
        )
        .spawn()
        .await
        .expect("spawn selected workspace daemon process");
        assert_ne!(spawned.child_mut().id(), 0);
        let captured = wait_for_arguments(&arguments);
        assert_eq!(
            captured,
            vec![
                "daemon".to_owned(),
                "--detach".to_owned(),
                "--workspace-dir".to_owned(),
                workspace.path().display().to_string(),
                "--extensions-dir".to_owned(),
                extensions.path().display().to_string(),
            ]
        );
        stop_process(&mut spawned);

        let invalid_root = workspace.path().join("not-a-directory");
        std::fs::write(&invalid_root, "fixture").unwrap();
        let result = WorkspaceDaemonClient::new(invalid_root, None).spawn().await;
        assert!(matches!(
            result,
            Err(WorkspaceDaemonClientError::ProcessStart { .. })
        ));

        let child = Command::new("sh")
            .args(["-c", "sleep 30"])
            .spawn()
            .expect("spawn owned child fixture");
        let pid = child.id();
        let cleanup = ProcessCleanup(pid);
        drop(DaemonProcess::new(child));
        for _ in 0..50 {
            if !process_is_alive(pid) {
                break;
            }
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            !process_is_alive(pid),
            "dropping ownership must reap the child"
        );
        std::mem::forget(cleanup);
    }

    #[tokio::test]
    async fn workspace_daemon_client_wait_reports_wait_status_and_cancellation_failures() {
        let fixture = WatchDaemonFixture::valid();
        let mut live = short_lived_process();
        let status = WorkspaceDaemonClient::new(fixture.path().to_path_buf(), None)
            .wait_ready(&mut live, &NeverCancelled)
            .await
            .expect("observe ready selected daemon");
        assert_eq!(status.generation, 41);
        stop_process(&mut live);

        let preparing = WatchDaemonFixture::start(FixtureState {
            status: StatusSnapshot {
                workspace: CapabilityReadiness::Preparing {
                    phase: crate::adapters::daemon::StartupPhase::OwnershipAcquired,
                },
                ..status_snapshot()
            },
            workspace_ready_after_statuses: Some(1),
            ..fixture_state()
        });
        let mut live = short_lived_process();
        let status = WorkspaceDaemonClient::new(preparing.path().to_path_buf(), None)
            .wait_ready(&mut live, &NeverCancelled)
            .await
            .expect("wait for workspace readiness after daemon lifecycle readiness");
        assert_eq!(status.workspace, CapabilityReadiness::Ready);
        assert!(
            preparing
                .events()
                .iter()
                .filter(|event| event.as_str() == "status")
                .count()
                >= 2,
            "workspace preparation must be sampled until it is ready"
        );
        stop_process(&mut live);

        let workspace = tempfile::tempdir().unwrap();
        let mut exited = DaemonProcess::new(Command::new("false").spawn().unwrap());
        thread::sleep(Duration::from_millis(20));
        assert!(matches!(
            WorkspaceDaemonClient::new(workspace.path().to_path_buf(), None)
                .wait_ready(&mut exited, &NeverCancelled)
                .await,
            Err(WorkspaceDaemonClientError::Wait { .. })
        ));

        let unsupported = WatchDaemonFixture::start(FixtureState {
            status_response: FixtureResponse::Unsupported,
            ..fixture_state()
        });
        let mut live = short_lived_process();
        assert!(matches!(
            WorkspaceDaemonClient::new(unsupported.path().to_path_buf(), None)
                .wait_ready(&mut live, &NeverCancelled)
                .await,
            Err(WorkspaceDaemonClientError::Status { .. })
        ));
        stop_process(&mut live);

        let malformed = WatchDaemonFixture::start(FixtureState {
            status_response: FixtureResponse::Malformed,
            ..fixture_state()
        });
        let mut live = short_lived_process();
        let malformed_result = tokio::time::timeout(
            Duration::from_millis(250),
            WorkspaceDaemonClient::new(malformed.path().to_path_buf(), None)
                .wait_ready(&mut live, &NeverCancelled),
        )
        .await
        .expect("malformed status must fail without readiness retries");
        assert_protocol(malformed_result.unwrap_err(), "status");
        stop_process(&mut live);

        let mut live = short_lived_process();
        assert!(matches!(
            WorkspaceDaemonClient::new(fixture.path().to_path_buf(), None)
                .wait_ready(&mut live, &Cancelled)
                .await,
            Err(WorkspaceDaemonClientError::Cancelled { .. })
        ));
        stop_process(&mut live);
    }

    #[tokio::test]
    async fn restart_waits_for_predecessor_ownership_release() {
        let workspace = tempfile::tempdir().expect("create owned daemon workspace");
        let owner = WorkspaceDaemonOwner::acquire(workspace.path())
            .expect("acquire predecessor daemon ownership");
        let client = WorkspaceDaemonClient::new(workspace.path().to_path_buf(), None);

        let release = client.wait_for_predecessor_release(&NeverCancelled);
        tokio::pin!(release);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), release.as_mut())
                .await
                .is_err(),
            "restart must not spawn while predecessor ownership remains live"
        );
        drop(owner);
        tokio::time::timeout(Duration::from_secs(1), release.as_mut())
            .await
            .expect("ownership release is observed")
            .expect("released predecessor permits restart");

        let owner = WorkspaceDaemonOwner::acquire(workspace.path())
            .expect("reacquire predecessor daemon ownership");
        let error = client
            .wait_for_predecessor_release(&Cancelled)
            .await
            .expect_err("cancellation interrupts ownership wait");
        assert!(matches!(
            error,
            WorkspaceDaemonClientError::Cancelled { operation, .. }
                if operation == "restart_and_verify"
        ));
        drop(owner);
    }

    #[tokio::test]
    async fn workspace_daemon_client_restart_verification_reports_tool_mismatch() {
        let fixture = WatchDaemonFixture::valid();
        let client = WorkspaceDaemonClient::new(fixture.path().to_path_buf(), None);
        let advertised = client
            .advertised_tools(&ExtensionId::new("ast"))
            .await
            .expect("read selected provider's advertised tools");
        assert_eq!(
            advertised,
            BTreeSet::from(["tower_ast_extra".to_owned(), "tower_ast_outline".to_owned(),])
        );
        assert!(!advertised.contains("tower_status"));
        assert!(!advertised.contains("tower_foreign_ping"));

        let non_prefix = WatchDaemonFixture::start(FixtureState {
            status: StatusSnapshot {
                published_by_extension: Some(BTreeMap::from([
                    (
                        "ast".to_owned(),
                        BTreeSet::from([
                            "tower_ast_outline".to_owned(),
                            "tower_collision".to_owned(),
                        ]),
                    ),
                    (
                        "foreign".to_owned(),
                        BTreeSet::from(["tower_foreign_ping".to_owned()]),
                    ),
                    ("empty".to_owned(), BTreeSet::new()),
                ])),
                ..status_snapshot()
            },
            ..fixture_state()
        });
        assert_eq!(
            WorkspaceDaemonClient::new(non_prefix.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await
                .expect("ownership map, rather than a name prefix, selects tools"),
            BTreeSet::from(["tower_ast_outline".to_owned(), "tower_collision".to_owned(),])
        );

        let empty = client
            .advertised_tools(&ExtensionId::new("empty"))
            .await
            .expect("loaded provider with zero tools remains attributable");
        assert!(empty.is_empty());

        let absent_workspace = tempfile::tempdir().unwrap();
        assert!(matches!(
            WorkspaceDaemonClient::new(absent_workspace.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await,
            Err(WorkspaceDaemonClientError::Connect { .. })
        ));

        let malformed = WatchDaemonFixture::start(FixtureState {
            tools_response: FixtureResponse::Malformed,
            ..fixture_state()
        });
        assert_protocol(
            WorkspaceDaemonClient::new(malformed.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await
                .unwrap_err(),
            "wait_ready",
        );

        let ownership_drift = WatchDaemonFixture::start(FixtureState {
            published_by_extension_on_second_status: Some(BTreeMap::from([
                (
                    "ast".to_owned(),
                    BTreeSet::from(["tower_ast_outline".to_owned()]),
                ),
                (
                    "foreign".to_owned(),
                    BTreeSet::from([
                        "tower_ast_extra".to_owned(),
                        "tower_collision".to_owned(),
                        "tower_foreign_ping".to_owned(),
                    ]),
                ),
                ("empty".to_owned(), BTreeSet::new()),
            ])),
            ..fixture_state()
        });
        assert_protocol(
            WorkspaceDaemonClient::new(ownership_drift.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await
                .unwrap_err(),
            "wait_ready",
        );

        let missing_provider = WatchDaemonFixture::start(FixtureState {
            status: StatusSnapshot {
                published_by_extension: Some(BTreeMap::new()),
                ..status_snapshot()
            },
            ..fixture_state()
        });
        assert_protocol(
            WorkspaceDaemonClient::new(missing_provider.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await
                .unwrap_err(),
            "wait_ready",
        );

        let unstable = WatchDaemonFixture::start(FixtureState {
            advance_generation_on_status: true,
            ..fixture_state()
        });
        assert_protocol(
            WorkspaceDaemonClient::new(unstable.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await
                .unwrap_err(),
            "wait_ready",
        );

        let missing_claim = WatchDaemonFixture::start(FixtureState {
            tools: BTreeSet::from(["tower_ast_outline".to_owned()]),
            ..fixture_state()
        });
        assert_protocol(
            WorkspaceDaemonClient::new(missing_claim.path().to_path_buf(), None)
                .advertised_tools(&ExtensionId::new("ast"))
                .await
                .unwrap_err(),
            "wait_ready",
        );

        let success_expectation = RestartExpectation {
            project: project(),
            extension: ExtensionId::new("ast"),
            tools: ["tower_ast_outline", "tower_ast_extra"]
                .into_iter()
                .rev()
                .map(str::to_owned)
                .collect(),
            deadline: None,
        };
        let evidence = client
            .restart_and_verify(&success_expectation, &NeverCancelled)
            .await
            .expect("restart verification accepts the exact tool set in either input order");
        assert_eq!(evidence.status.generation, 42);
        assert_eq!(evidence.generation, 42);
        assert!(evidence.launch_attempt);
        let launched_pid = wait_for_pid(&fixture.workspace_root.join(".tower/fixture-daemon-pid"));
        let _launched_cleanup = ProcessCleanup(launched_pid);
        assert!(
            process_is_alive(launched_pid),
            "verified handoff must not terminate the new daemon"
        );

        let expectation = RestartExpectation {
            project: project(),
            extension: ExtensionId::new("ast"),
            tools: BTreeSet::from(["tower_ast_outline".to_owned()]),
            deadline: None,
        };
        let error = match client
            .restart_and_verify(&expectation, &NeverCancelled)
            .await
        {
            Ok(_) => panic!("mismatched tool set must reject restart verification"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            WorkspaceDaemonClientError::ToolMismatch {
                expected,
                actual,
                ..
            } if expected == expectation.tools
                && actual == BTreeSet::from([
                    "tower_ast_extra".to_owned(),
                    "tower_ast_outline".to_owned(),
                ])
        ));

        let events = fixture.events();
        let restart_shutdown = events
            .iter()
            .position(|event| event == "shutdown")
            .expect("restart shutdown was observed");
        let predecessor_after_shutdown = events[restart_shutdown + 1..]
            .iter()
            .position(|event| event == "status_generation:41")
            .expect("the acknowledged predecessor remained briefly reachable");
        let replacement_after_shutdown = events[restart_shutdown + 1..]
            .iter()
            .position(|event| event == "status_generation:42")
            .expect("replacement generation was sampled");
        assert!(predecessor_after_shutdown < replacement_after_shutdown);
        let tools = events
            .iter()
            .position(|event| event == "tools/list")
            .expect("tools/list was observed");
        let released = events
            .iter()
            .position(|event| event == "mcp_released")
            .expect("MCP probe was released");
        let trailing_status = events
            .iter()
            .rposition(|event| event == "status")
            .expect("trailing status was observed");
        assert!(tools < released && released < trailing_status);
    }

    fn fixture_state() -> FixtureState {
        FixtureState {
            status: status_snapshot(),
            status_response: FixtureResponse::Valid,
            tools_response: FixtureResponse::Valid,
            tools: BTreeSet::from([
                "tower_status".to_owned(),
                "tower_ast_outline".to_owned(),
                "tower_ast_extra".to_owned(),
                "tower_foreign_ping".to_owned(),
                "tower_collision".to_owned(),
            ]),
            advance_generation_on_status: false,
            replacement_generation_after_statuses: Some(1),
            pending_replacement_statuses: None,
            workspace_ready_after_statuses: None,
            published_by_extension_on_second_status: None,
            status_reads: 0,
        }
    }

    fn write_argument_capturing_daemon(workspace: &tempfile::TempDir, arguments: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let daemon = workspace.path().join("capture-daemon-arguments.sh");
        std::fs::write(
            &daemon,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nsleep 30\n",
                arguments.display()
            ),
        )
        .expect("write argument-capturing daemon");
        let mut permissions = std::fs::metadata(&daemon)
            .expect("read daemon permissions")
            .permissions();
        permissions.set_mode(0o700);
        std::fs::set_permissions(&daemon, permissions).expect("make daemon executable");
        daemon
    }

    fn wait_for_arguments(arguments: &Path) -> Vec<String> {
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            if let Ok(captured) = std::fs::read_to_string(arguments) {
                return captured.lines().map(str::to_owned).collect();
            }
            assert!(
                Instant::now() < deadline,
                "daemon did not record its arguments"
            );
            thread::sleep(Duration::from_millis(2));
        }
    }

    fn wait_for_pid(path: &Path) -> u32 {
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            if let Ok(pid) = std::fs::read_to_string(path) {
                return pid.trim().parse().expect("daemon fixture pid is numeric");
            }
            assert!(Instant::now() < deadline, "daemon did not record its pid");
            thread::sleep(Duration::from_millis(2));
        }
    }

    fn short_lived_process() -> DaemonProcess {
        DaemonProcess::new(
            Command::new("sh")
                .args(["-c", "sleep 2"])
                .spawn()
                .expect("spawn short-lived process fixture"),
        )
    }
}
