//! SDK for authoring native Tower extensions.
//!
//! An extension declares metadata once in its embedded `extension.toml` and
//! implements [`Plugin`] only for behavior:
//!
//! ```rust
//! use extension_sdk::{HostContext, Plugin, PluginDescriptor, PluginError, Value};
//!
//! struct Greeting;
//!
//! impl Plugin for Greeting {
//!     fn manifest_toml(&self) -> &'static str {
//!         r#"
//! name = "greeting"
//! version = "0.1.0"
//! command = ["greeting_extension"]
//!
//! [[tools]]
//! name = "greet"
//! description = "Return a greeting"
//! schema_json = '{"type":"object","properties":{}}'
//! "#
//!     }
//!
//!     fn tool_bindings(&self) -> &'static [&'static str] {
//!         &["greet"]
//!     }
//!
//!     fn invoke_tool(
//!         &mut self,
//!         _name: &str,
//!         params: Value,
//!         _host: &mut dyn HostContext,
//!     ) -> Result<Value, PluginError> {
//!         Ok(params)
//!     }
//! }
//!
//! let descriptor = PluginDescriptor::from_plugin(&Greeting)?;
//! let init = descriptor.init_result();
//! assert_eq!(init.tools, descriptor.manifest().tools);
//! assert_eq!(init.tools[0].name, "greet");
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

#![forbid(unsafe_code)]

mod context;
pub mod contract_tests;
pub mod plugin;
mod runtime;
mod test_host;
pub mod tool;

pub use extension_protocol::{
    AgentMemoryCondition, AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryKeyValue,
    AgentMemoryMutation, AgentMemoryScanRequest, AgentMemoryScanResult, AgentMemoryStorageFailure,
    AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest, Capability, Event, HostCall,
    InitParams, PROTOCOL_VERSION, PerFileEditResult, ProtocolError, WorkspaceApplyEditsError,
    WorkspaceApplyEditsErrorCode, WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult,
    WorkspaceEditSpan, WorkspaceReadFailure, WorkspaceReadResult,
};
pub use plugin::{HostCallError, HostContext, NotificationSink, Plugin, PluginError};
pub use runtime::{RunError, run};
pub use serde_json::Value;
pub use test_host::{
    HostOperation, InMemoryHostResult, InMemoryTestHost, InMemoryTestHostBuildError,
    LifecycleObservation, RecordedHostCall,
};
pub use tool::{DescriptorError, PluginDescriptor};
