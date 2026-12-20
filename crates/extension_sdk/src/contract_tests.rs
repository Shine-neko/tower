use extension_protocol::{Capability, Event, HostCall, InitParams};
use serde_json::Value;
use thiserror::Error;

use crate::{
    DescriptorError, HostCallError, HostOperation, InMemoryHostResult, InMemoryTestHost,
    InMemoryTestHostBuildError, LifecycleObservation, Plugin, PluginDescriptor, PluginError,
};

pub struct ContractScenario {
    pub name: String,
    pub action: ContractAction,
    pub expected: ContractExpectation,
    pub calls: Vec<HostCall>,
}

pub enum ContractAction {
    Initialize {
        capabilities: Vec<Capability>,
        files: Vec<(String, String)>,
        params: InitParams,
        tools: Vec<String>,
    },
    Seed(InMemoryHostResult),
    Fail(HostOperation, HostCallError),
    Invoke {
        name: String,
        params: Value,
    },
    Deliver(Event),
    Shutdown,
}

pub enum ContractExpectation {
    Done,
    Returned(Value),
    ProtocolCode(i32),
    HostFailure(HostCallError),
}

pub struct ContractReport {
    pub passed: usize,
    pub host_calls: usize,
    pub lifecycle: Vec<LifecycleObservation>,
}

#[derive(Debug, Error)]
pub enum ContractTestError {
    #[error("contract host build failed")]
    Build(#[source] InMemoryTestHostBuildError),
    #[error("contract plugin failed")]
    Plugin(#[source] PluginError),
    #[error("contract expectation failed")]
    Expectation { scenario: String, message: String },
}

pub fn run_contract_scenarios<P: Plugin>(
    plugin: P,
    scenarios: &[ContractScenario],
) -> Result<ContractReport, ContractTestError> {
    let Some(ContractScenario {
        action:
            ContractAction::Initialize {
                capabilities,
                files,
                params,
                tools,
            },
        ..
    }) = scenarios.first()
    else {
        return Err(expectation_error(0, "initial action must initialize"));
    };

    let descriptor = match PluginDescriptor::from_plugin(&plugin) {
        Ok(descriptor) => descriptor,
        Err(
            DescriptorError::UnknownToolBinding { .. }
            | DescriptorError::DuplicateToolBinding { .. }
            | DescriptorError::MissingToolBinding { .. },
        ) => {
            return Err(expectation_error(
                0,
                "tool declarations and bindings differ",
            ));
        }
        Err(source) => {
            return Err(ContractTestError::Build(
                InMemoryTestHostBuildError::Descriptor { source },
            ));
        }
    };
    let declared_tools = descriptor
        .manifest()
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect::<Vec<_>>();
    if declared_tools != tools.iter().map(String::as_str).collect::<Vec<_>>() {
        return Err(expectation_error(
            0,
            "declared tools differ from expectation",
        ));
    }

    let mut host = InMemoryTestHost::new(plugin, capabilities.clone(), files.clone())
        .map_err(ContractTestError::Build)?;
    host.synchronize_host_calls();
    let calls_before = host.recorded_host_calls().len();
    host.initialize(params.clone())
        .map_err(ContractTestError::Plugin)?;
    let mut initialized = true;
    if !matches!(scenarios[0].expected, ContractExpectation::Done) {
        cleanup(&mut host, &mut initialized);
        return Err(expectation_error(0, "initialize expectation must be done"));
    }
    if !calls_match(&mut host, calls_before, &scenarios[0].calls) {
        cleanup(&mut host, &mut initialized);
        return Err(expectation_error(0, "recorded host calls differ"));
    }
    let mut validated_call_count = host.recorded_host_calls().len();

    if scenarios.len() < 2
        || !matches!(
            scenarios.last().map(|item| &item.action),
            Some(ContractAction::Shutdown)
        )
    {
        cleanup(&mut host, &mut initialized);
        return Err(expectation_error(
            scenarios.len().saturating_sub(1),
            "final action must shut down",
        ));
    }
    if scenarios[1..scenarios.len() - 1].iter().any(|scenario| {
        matches!(
            scenario.action,
            ContractAction::Initialize { .. } | ContractAction::Shutdown
        )
    }) {
        cleanup(&mut host, &mut initialized);
        return Err(expectation_error(1, "lifecycle action is misordered"));
    }

    let mut passed = 1;
    for (index, scenario) in scenarios.iter().enumerate().skip(1) {
        let calls_before = validated_call_count;
        let actual = match &scenario.action {
            ContractAction::Initialize { .. } => {
                cleanup(&mut host, &mut initialized);
                return Err(expectation_error(index, "lifecycle action is misordered"));
            }
            ContractAction::Seed(result) => {
                host.seed_host_result(result.clone());
                Actual::Done
            }
            ContractAction::Fail(operation, error) => {
                host.inject_host_failure(operation.clone(), error.clone());
                Actual::Done
            }
            ContractAction::Invoke { name, params } => {
                Actual::PluginResult(host.invoke_tool(name, params.clone()))
            }
            ContractAction::Deliver(event) => Actual::UnitResult(host.deliver_event(event.clone())),
            ContractAction::Shutdown => {
                let result = host.shutdown();
                initialized = false;
                Actual::UnitResult(result)
            }
        };

        if !calls_match(&mut host, calls_before, &scenario.calls) {
            cleanup(&mut host, &mut initialized);
            return Err(expectation_error(index, "recorded host calls differ"));
        }
        validated_call_count = host.recorded_host_calls().len();
        match compare_outcome(actual, &scenario.expected) {
            Ok(()) => passed += 1,
            Err(OutcomeMismatch::Plugin(error)) => {
                cleanup(&mut host, &mut initialized);
                return Err(ContractTestError::Plugin(error));
            }
            Err(OutcomeMismatch::Expectation(message)) => {
                cleanup(&mut host, &mut initialized);
                return Err(expectation_error(index, message));
            }
        }
    }

    host.synchronize_host_calls();
    if host.recorded_host_calls().len() != validated_call_count {
        return Err(expectation_error(
            scenarios.len() - 1,
            "recorded host calls completed outside an action",
        ));
    }
    Ok(ContractReport {
        passed,
        host_calls: host.recorded_host_calls().len(),
        lifecycle: host.lifecycle_observations().to_vec(),
    })
}

enum Actual {
    Done,
    PluginResult(Result<Value, PluginError>),
    UnitResult(Result<(), PluginError>),
}

enum OutcomeMismatch {
    Plugin(PluginError),
    Expectation(&'static str),
}

fn compare_outcome(actual: Actual, expected: &ContractExpectation) -> Result<(), OutcomeMismatch> {
    match (actual, expected) {
        (Actual::Done, ContractExpectation::Done)
        | (Actual::UnitResult(Ok(())), ContractExpectation::Done) => Ok(()),
        (Actual::PluginResult(Ok(actual)), ContractExpectation::Returned(expected))
            if actual == *expected =>
        {
            Ok(())
        }
        (
            Actual::PluginResult(Err(PluginError::Protocol { error }))
            | Actual::UnitResult(Err(PluginError::Protocol { error })),
            ContractExpectation::ProtocolCode(expected),
        ) if error.code == *expected => Ok(()),
        (
            Actual::PluginResult(Err(PluginError::HostCall { source }))
            | Actual::UnitResult(Err(PluginError::HostCall { source })),
            ContractExpectation::HostFailure(expected),
        ) if source == *expected => Ok(()),
        (Actual::PluginResult(Err(error)) | Actual::UnitResult(Err(error)), _) => {
            Err(OutcomeMismatch::Plugin(error))
        }
        _ => Err(OutcomeMismatch::Expectation("action outcome differs")),
    }
}

fn calls_match<P: Plugin>(
    host: &mut InMemoryTestHost<P>,
    start: usize,
    expected: &[HostCall],
) -> bool {
    host.synchronize_host_calls();
    host.recorded_host_calls()[start..]
        .iter()
        .map(|record| &record.call)
        .eq(expected.iter())
}

fn cleanup<P: Plugin>(host: &mut InMemoryTestHost<P>, initialized: &mut bool) {
    if *initialized {
        let _ = host.shutdown();
        *initialized = false;
    }
}

fn expectation_error(index: usize, message: &'static str) -> ContractTestError {
    ContractTestError::Expectation {
        scenario: format!("scenario {index}"),
        message: message.to_owned(),
    }
}
