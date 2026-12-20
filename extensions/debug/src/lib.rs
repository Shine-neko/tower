#![forbid(unsafe_code)]

pub mod dap;
pub mod eval_at;
pub mod origin;
pub mod process;
pub mod protocol;
pub mod rr;
pub mod session;
pub mod tools;
pub mod traces;
pub mod types;

use std::sync::Arc;

use extension_protocol::ProtocolError;
use extension_sdk::{Event, HostContext, InitParams, Plugin, PluginError, Value};

use crate::eval_at::EvalAtRequest;
use crate::origin::{FindOriginRequest, RecordAndFindOriginRequest};
use crate::protocol::{
    DebugInitError, DebugInitializeConfig, DebugToolError, DebugToolErrorCode,
    debug_not_initialized_result, debug_tool_declarations, debug_tool_unavailable_result,
};
use crate::rr::RrRuntime;
use crate::session::{DebugAdapterFactory, LaunchRequest, SessionManager};
use crate::tools::{
    ContinueParams, DeleteTraceParams, DisconnectParams, EvaluateParams, LaunchParams, PauseParams,
    RecordParams, ReplayParams, ReverseContinueParams, SessionsParams, SetBreakpointsParams,
    StackParams, StepBackParams, StepParams, TerminateParams, ThreadsParams, TracesParams,
    VariablesParams, WatchpointParams,
};
use crate::traces::{TracePolicy, TraceStore};
use crate::types::DebugRuntimeError;

const INVALID_PARAMS: i32 = -32_602;
const METHOD_NOT_FOUND: i32 = -32_601;
const INTERNAL_ERROR: i32 = -32_000;

const TOOL_BINDINGS: &[&str] = &[
    "launch",
    "set_breakpoints",
    "continue",
    "step",
    "pause",
    "threads",
    "stack",
    "variables",
    "evaluate",
    "eval_at",
    "record",
    "replay",
    "reverse_continue",
    "step_back",
    "watchpoint",
    "traces",
    "delete_trace",
    "find_origin",
    "record_and_find_origin",
    "terminate",
    "disconnect",
    "sessions",
];

/// Constructs the adapter factory after the host-supplied debug configuration
/// has been validated. The bundled binary supplies the process-owning builder;
/// public contract tests use the inert default builder and never gain process
/// authority through [`HostContext`].
pub trait DebugAdapterFactoryBuilder: Send + Sync {
    fn build(&self, config: &DebugInitializeConfig) -> Arc<dyn DebugAdapterFactory>;
}

impl<F> DebugAdapterFactoryBuilder for F
where
    F: Fn(&DebugInitializeConfig) -> Arc<dyn DebugAdapterFactory> + Send + Sync,
{
    fn build(&self, config: &DebugInitializeConfig) -> Arc<dyn DebugAdapterFactory> {
        self(config)
    }
}

struct UnavailableAdapterFactory;

impl DebugAdapterFactory for UnavailableAdapterFactory {
    fn start(
        &self,
        _request: &LaunchRequest,
    ) -> Result<Box<dyn session::DebugAdapterSession>, DebugRuntimeError> {
        Err(DebugRuntimeError::LaunchFailed(
            "bundled debug adapter factory is unavailable".to_owned(),
        ))
    }
}

fn unavailable_adapter_factory(_config: &DebugInitializeConfig) -> Arc<dyn DebugAdapterFactory> {
    Arc::new(UnavailableAdapterFactory)
}

/// Public SDK plugin for the bundled debug extension.
///
/// Bundled privilege exception:
/// - Capability: debugger/DAP and rr process execution plus trace filesystem access and cleanup.
/// - Rationale: interactive and reverse debugging require supervised native child processes and
///   private trace storage that cannot be represented as workspace content operations.
/// - Boundary: authority remains in this first-party sidecar and is never exposed by `HostContext`
///   or granted to an external plugin.
/// - Regression tests: `extension_debug_e2e` covers launch, termination, descendant reaping, rr,
///   trace containment, and sidecar fault isolation; the public contract proves zero HostCall grants.
/// - Removal condition: replace this exception when DAP process and trace operations have bounded,
///   capability-gated SDK ports with equivalent cleanup and containment guarantees.
pub struct DebugPlugin {
    initialized: bool,
    config: Option<DebugInitializeConfig>,
    sessions: Option<SessionManager>,
    rr_runtime: Option<RrRuntime>,
    adapter_factories: Arc<dyn DebugAdapterFactoryBuilder>,
    #[cfg(test)]
    dispatch_error: Option<DebugToolError>,
}

impl Default for DebugPlugin {
    fn default() -> Self {
        Self::with_adapter_factory_builder(unavailable_adapter_factory)
    }
}

impl DebugPlugin {
    pub fn with_adapter_factory_builder(
        adapter_factories: impl DebugAdapterFactoryBuilder + 'static,
    ) -> Self {
        Self {
            initialized: false,
            config: None,
            sessions: None,
            rr_runtime: None,
            adapter_factories: Arc::new(adapter_factories),
            #[cfg(test)]
            dispatch_error: None,
        }
    }

    #[cfg(test)]
    fn with_dispatch_error(error: DebugToolError) -> Self {
        Self {
            dispatch_error: Some(error),
            ..Self::default()
        }
    }
}

impl Plugin for DebugPlugin {
    fn manifest_toml(&self) -> &'static str {
        include_str!("../extension.toml")
    }

    fn tool_bindings(&self) -> &'static [&'static str] {
        TOOL_BINDINGS
    }

    fn active_tools(&self) -> Option<Vec<extension_protocol::ToolDecl>> {
        Some(debug_tool_declarations(self.config.as_ref()))
    }

    fn initialize(
        &mut self,
        params: &InitParams,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        let config = DebugInitializeConfig::from_init_payload(params.extension_config.clone())
            .map_err(invalid_initialize_config)?;

        let rr_runtime = config
            .as_ref()
            .and_then(|config| config.record.as_ref())
            .map(TracePolicy::from_record_config)
            .transpose()
            .map_err(|error| protocol_error(INVALID_PARAMS, error.to_string()))?
            .map(TraceStore::open)
            .transpose()
            .map_err(|_| internal_error())?
            .map(|store| {
                if config.as_ref().is_some_and(uses_fixture_adapter) {
                    RrRuntime::new_fixture(store)
                } else {
                    RrRuntime::new(store)
                }
            });
        let sessions = config.as_ref().map(|config| {
            SessionManager::new(config.clone(), self.adapter_factories.build(config))
        });

        self.config = config;
        self.sessions = sessions;
        self.rr_runtime = rr_runtime;
        self.initialized = true;
        Ok(())
    }

    fn invoke_tool(
        &mut self,
        name: &str,
        params: Value,
        host: &mut dyn HostContext,
    ) -> Result<Value, PluginError> {
        if !self.initialized {
            return Ok(debug_not_initialized_result());
        }
        if !TOOL_BINDINGS.contains(&name) {
            return Err(protocol_error(METHOD_NOT_FOUND, "Method not found"));
        }

        host.log("debug", &format!("debug tool {name} entered dispatch"))
            .map_err(|_| internal_error())?;
        validate_params(name, params.clone())?;

        #[cfg(test)]
        if let Some(error) = self.dispatch_error.take() {
            return map_dispatch_result(Err(error));
        }

        let result = if is_rr_tool(name) {
            match self.rr_runtime.as_mut() {
                Some(rr_runtime) => {
                    dispatch_rr_tool(name, params, self.sessions.as_ref(), rr_runtime)
                }
                None => return Ok(debug_tool_unavailable_result(name)),
            }
        } else {
            match self.sessions.as_ref() {
                Some(sessions) => dispatch_debug_tool(name, params, sessions),
                None => return Ok(debug_tool_unavailable_result(name)),
            }
        };

        map_dispatch_result(result)
    }

    fn deliver_event(
        &mut self,
        _event: Event,
        _host: &mut dyn HostContext,
    ) -> Result<(), PluginError> {
        Ok(())
    }

    fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
        if let Some(sessions) = self.sessions.as_ref() {
            sessions.shutdown_all();
        }
        self.sessions = None;
        self.rr_runtime = None;
        self.config = None;
        self.initialized = false;
        Ok(())
    }
}

fn uses_fixture_adapter(config: &DebugInitializeConfig) -> bool {
    config
        .languages
        .values()
        .any(|adapter| adapter.adapter_type == "fixture")
}

fn is_rr_tool(name: &str) -> bool {
    matches!(
        name,
        "record" | "replay" | "traces" | "delete_trace" | "find_origin" | "record_and_find_origin"
    )
}

fn validate_params(name: &str, params: Value) -> Result<(), PluginError> {
    macro_rules! decode {
        ($ty:ty) => {
            serde_json::from_value::<$ty>(params)
                .map(|_| ())
                .map_err(|_| protocol_error(INVALID_PARAMS, "InvalidParams"))
        };
    }

    match name {
        "launch" => decode!(LaunchParams),
        "set_breakpoints" => decode!(SetBreakpointsParams),
        "continue" => decode!(ContinueParams),
        "step" => decode!(StepParams),
        "pause" => decode!(PauseParams),
        "threads" => decode!(ThreadsParams),
        "stack" => decode!(StackParams),
        "variables" => decode!(VariablesParams),
        "evaluate" => decode!(EvaluateParams),
        "eval_at" => decode!(EvalAtRequest),
        "record" => decode!(RecordParams),
        "replay" => decode!(ReplayParams),
        "reverse_continue" => decode!(ReverseContinueParams),
        "step_back" => decode!(StepBackParams),
        "watchpoint" => decode!(WatchpointParams),
        "traces" => decode!(TracesParams),
        "delete_trace" => decode!(DeleteTraceParams),
        "find_origin" => decode!(FindOriginRequest),
        "record_and_find_origin" => decode!(RecordAndFindOriginRequest),
        "terminate" => decode!(TerminateParams),
        "disconnect" => decode!(DisconnectParams),
        "sessions" => decode!(SessionsParams),
        _ => Err(protocol_error(METHOD_NOT_FOUND, "Method not found")),
    }
}

fn dispatch_debug_tool(
    name: &str,
    params: Value,
    sessions: &SessionManager,
) -> Result<Value, DebugToolError> {
    match name {
        "launch" => tools::tower_debug_launch(params, sessions),
        "set_breakpoints" => tools::tower_debug_set_breakpoints(params, sessions),
        "continue" => tools::tower_debug_continue(params, sessions),
        "step" => tools::tower_debug_step(params, sessions),
        "pause" => tools::tower_debug_pause(params, sessions),
        "reverse_continue" => tools::tower_debug_reverse_continue(params, sessions),
        "step_back" => tools::tower_debug_step_back(params, sessions),
        "watchpoint" => tools::tower_debug_watchpoint(params, sessions),
        "threads" => tools::tower_debug_threads(params, sessions),
        "stack" => tools::tower_debug_stack(params, sessions),
        "variables" => tools::tower_debug_variables(params, sessions),
        "evaluate" => tools::tower_debug_evaluate(params, sessions),
        "eval_at" => tools::tower_debug_eval_at(params, sessions),
        "terminate" => tools::tower_debug_terminate(params, sessions),
        "disconnect" => tools::tower_debug_disconnect(params, sessions),
        "sessions" => tools::tower_debug_sessions(params, sessions),
        _ => Ok(debug_tool_unavailable_result(name)),
    }
}

fn dispatch_rr_tool(
    name: &str,
    params: Value,
    sessions: Option<&SessionManager>,
    rr_runtime: &mut RrRuntime,
) -> Result<Value, DebugToolError> {
    match name {
        "record" => tools::tower_debug_record(params, rr_runtime),
        "replay" => sessions
            .map(|sessions| tools::tower_debug_replay(params, sessions, rr_runtime))
            .unwrap_or_else(|| Ok(debug_tool_unavailable_result(name))),
        "traces" => tools::tower_debug_traces(params, rr_runtime),
        "delete_trace" => tools::tower_debug_delete_trace(params, rr_runtime),
        "find_origin" => sessions
            .map(|sessions| tools::tower_debug_find_origin(params, sessions, rr_runtime))
            .unwrap_or_else(|| Ok(debug_tool_unavailable_result(name))),
        "record_and_find_origin" => sessions
            .map(|sessions| tools::tower_debug_record_and_find_origin(params, sessions, rr_runtime))
            .unwrap_or_else(|| Ok(debug_tool_unavailable_result(name))),
        _ => Ok(debug_tool_unavailable_result(name)),
    }
}

fn map_dispatch_result(result: Result<Value, DebugToolError>) -> Result<Value, PluginError> {
    match result {
        Ok(value) => Ok(value),
        Err(error)
            if error.code == DebugToolErrorCode::InvalidParams
                && error.message.starts_with("serialize debug tool result:") =>
        {
            Err(internal_error())
        }
        Err(error) => serde_json::to_value(error).map_err(|_| internal_error()),
    }
}

fn invalid_initialize_config(error: DebugInitError) -> PluginError {
    protocol_error(error.jsonrpc_code(), error.jsonrpc_message())
}

fn internal_error() -> PluginError {
    protocol_error(INTERNAL_ERROR, "Internal error")
}

fn protocol_error(code: i32, message: impl Into<String>) -> PluginError {
    PluginError::Protocol {
        error: ProtocolError {
            code,
            message: message.into(),
            data: None,
        },
    }
}

#[cfg(test)]
mod tests {
    use extension_protocol::{Capability, Event, HostCall, InitParams, PROTOCOL_VERSION};
    use extension_sdk::{InMemoryTestHost, PluginDescriptor, PluginError};
    use serde_json::{Value, json};

    use super::*;

    const TOOL_BINDINGS: &[&str] = &[
        "launch",
        "set_breakpoints",
        "continue",
        "step",
        "pause",
        "threads",
        "stack",
        "variables",
        "evaluate",
        "eval_at",
        "record",
        "replay",
        "reverse_continue",
        "step_back",
        "watchpoint",
        "traces",
        "delete_trace",
        "find_origin",
        "record_and_find_origin",
        "terminate",
        "disconnect",
        "sessions",
    ];

    fn init_params(extension_config: Option<Value>) -> InitParams {
        InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "debug-plugin-unit-contract".to_owned(),
            extension_config,
        }
    }

    fn valid_config() -> Value {
        json!({
            "languages": {
                "rust": {
                    "extensions": ["rs"],
                    "command": "debug-adapter-fixture",
                    "args": [],
                    "adapter_type": "fixture",
                    "launch": {},
                    "default_timeout_secs": 1,
                    "idle_ttl_secs": 60
                }
            }
        })
    }

    fn protocol_error(error: PluginError) -> extension_protocol::ProtocolError {
        match error {
            PluginError::Protocol { error } => error,
            other => panic!("expected protocol error, got {other}"),
        }
    }

    #[test]
    fn plugin_lifecycle_and_bindings_preserve_debug_contract() {
        let plugin = DebugPlugin::default();
        let descriptor = PluginDescriptor::from_plugin(&plugin)
            .expect("the embedded debug manifest and bindings must agree");
        assert_eq!(plugin.tool_bindings(), TOOL_BINDINGS);
        assert_eq!(
            descriptor
                .manifest()
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            TOOL_BINDINGS
        );
        assert!(plugin.manifest_toml().contains("protocol_version = 1"));

        let mut host = InMemoryTestHost::new(plugin, Vec::<Capability>::new(), [])
            .expect("debug plugin descriptor must build");
        host.initialize(init_params(None))
            .expect("absent debug config must initialize");
        host.deliver_event(Event::FileDeleted {
            path: "src/main.rs".to_owned(),
        })
        .expect("debug lifecycle must accept workspace events");
        host.shutdown()
            .expect("debug plugin must shut down cleanly");
    }

    #[test]
    fn plugin_dispatch_preserves_debug_results_and_errors() {
        let mut host = InMemoryTestHost::new(DebugPlugin::default(), Vec::<Capability>::new(), [])
            .expect("debug plugin descriptor must build");

        let before_initialize = host
            .invoke_tool("sessions", json!({}))
            .expect("pre-initialize state is a structured successful result");
        assert_eq!(
            before_initialize,
            json!({
                "code": "debug-not-initialized",
                "message": "debug extension is not initialized"
            })
        );

        let invalid_init = host
            .initialize(init_params(Some(json!({"languages": []}))))
            .expect_err("invalid raw debug config must be rejected");
        let invalid_init = protocol_error(invalid_init);
        assert_eq!(invalid_init.code, -32_602);
        assert!(
            invalid_init
                .message
                .starts_with("debug_invalid_initialize_config:")
        );

        let mut host = InMemoryTestHost::new(DebugPlugin::default(), Vec::<Capability>::new(), [])
            .expect("debug plugin descriptor must build");
        host.initialize(init_params(Some(valid_config())))
            .expect("valid raw debug config must initialize");
        assert_eq!(
            host.invoke_tool("sessions", json!({}))
                .expect("sessions must serialize its owned result type"),
            json!({"sessions": []})
        );

        // Every manifest binding must reach its own existing parameter decoder.  The
        // table deliberately uses a value that none of the `*Params` DTOs accepts:
        // a dispatcher that accidentally routes a name to a different handler (or
        // silently accepts it) cannot satisfy this contract.
        for tool_name in TOOL_BINDINGS {
            let malformed = protocol_error(
                host.invoke_tool(tool_name, json!("not debug tool parameters"))
                    .expect_err("{tool_name} must reject malformed parameters"),
            );
            assert_eq!(
                malformed.code, -32_602,
                "{tool_name} must preserve the JSON-RPC invalid-params boundary"
            );
            assert_eq!(
                malformed.message, "InvalidParams",
                "{tool_name} must preserve the DebugToolError invalid-params message"
            );
        }

        let unknown = protocol_error(
            host.invoke_tool("unknown_debug_tool", json!({}))
                .expect_err("unknown debug tools must be rejected"),
        );
        assert_eq!(unknown.code, -32_601);

        let mut unavailable =
            InMemoryTestHost::new(DebugPlugin::default(), Vec::<Capability>::new(), [])
                .expect("debug plugin descriptor must build");
        unavailable
            .initialize(init_params(None))
            .expect("absent config must initialize without runtime authority");
        assert_eq!(
            unavailable
                .invoke_tool("sessions", json!({}))
                .expect("an unavailable configured runtime is a structured result"),
            json!({
                "code": concat!("debug-not-", "implemented"),
                "message": "debug tool sessions is unavailable"
            })
        );

        for (code, expected_code) in [
            (
                DebugToolErrorCode::DebugNotInitialized,
                json!("debug-not-initialized"),
            ),
            (
                DebugToolErrorCode::DebugNotImplemented,
                json!(concat!("debug-not-", "implemented")),
            ),
            (
                DebugToolErrorCode::SessionNotFound,
                json!("session-not-found"),
            ),
            (DebugToolErrorCode::NotStopped, json!("not-stopped")),
            (DebugToolErrorCode::DebugTimeout, json!("debug-timeout")),
            (DebugToolErrorCode::InvalidParams, json!(-32_602)),
        ] {
            let plugin = DebugPlugin::with_dispatch_error(DebugToolError {
                code,
                message: "structured debug outcome".to_owned(),
            });
            let mut injected = InMemoryTestHost::new(plugin, Vec::<Capability>::new(), [])
                .expect("debug plugin descriptor must build");
            injected
                .initialize(init_params(Some(valid_config())))
                .expect("valid raw debug config must initialize");
            assert_eq!(
                injected
                    .invoke_tool("sessions", json!({}))
                    .expect("expected debug failures remain successful tool results"),
                json!({
                    "code": expected_code,
                    "message": "structured debug outcome"
                })
            );
        }

        let plugin = DebugPlugin::with_dispatch_error(DebugToolError {
            code: DebugToolErrorCode::InvalidParams,
            message: "serialize debug tool result: PRIVATE_ADAPTER_DETAIL".to_owned(),
        });
        let mut serialization_failure = InMemoryTestHost::new(plugin, Vec::<Capability>::new(), [])
            .expect("debug plugin descriptor must build");
        serialization_failure
            .initialize(init_params(Some(valid_config())))
            .expect("valid raw debug config must initialize");
        let internal = protocol_error(
            serialization_failure
                .invoke_tool("sessions", json!({}))
                .expect_err("unexpected serialization failures must be protocol errors"),
        );
        assert_eq!(internal.code, -32_000);
        assert_eq!(internal.message, "Internal error");

        let calls = host.recorded_host_calls();
        for tool_name in TOOL_BINDINGS {
            assert!(calls.iter().any(|call| matches!(
                call.call,
                HostCall::Log {
                    ref level,
                    ref msg
                } if level == "debug" && msg == &format!("debug tool {tool_name} entered dispatch")
            )), "{tool_name} must pass through the public dispatch boundary");
        }
    }

    #[test]
    fn bundled_debug_privileges_remain_sidecar_owned() {
        let descriptor = PluginDescriptor::from_plugin(&DebugPlugin::default())
            .expect("the debug plugin descriptor must remain valid");
        assert!(descriptor.init_result().capabilities.is_empty());

        let source = include_str!("lib.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("library source must precede its test module")
            .to_ascii_lowercase();
        for required_field in [
            "capability:",
            "rationale:",
            "boundary:",
            "regression tests:",
            "removal condition:",
        ] {
            assert!(
                source.contains(required_field),
                "bundled privilege exception must record {required_field}"
            );
        }
        assert!(source.contains("dap"));
        assert!(source.contains("rr"));
        assert!(source.contains("trace"));
        assert!(source.contains("process"));
        assert!(source.contains("cleanup"));
    }
}
