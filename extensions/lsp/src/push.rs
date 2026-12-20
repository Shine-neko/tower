//! Push forwarder thread (spec 27 O1).
//!
//! Watches the diagnostics channel from `SessionPool` and publishes each URI
//! through the SDK's write-only notification sink. The host re-emits successful
//! calls as MCP `notifications/resources/updated`.
//!
//! # Thread safety
//!
//! This module runs in a background thread and never reads protocol stdin. The
//! SDK owns request serialization and acknowledgement correlation.
//!
//! A failed acknowledgement is best-effort: it is ignored so later diagnostics
//! continue through the channel. The SDK reader still consumes the matching
//! response and preserves unrelated inbound frames for the main request loop.

#![forbid(unsafe_code)]

use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use crate::lsp_adapter::DiagnosticsEvent;

use extension_sdk::NotificationSink;

#[derive(Default)]
#[allow(dead_code)] // Used by the legacy binary target, not the library target.
pub(crate) struct PendingNotificationAcks {
    ids: Mutex<std::collections::HashSet<u64>>,
}

#[allow(dead_code)] // Used by the legacy binary target, not the library target.
impl PendingNotificationAcks {
    fn register(&self, id: u64) {
        self.ids.lock().unwrap().insert(id);
    }

    pub(crate) fn acknowledge(&self, envelope: &serde_json::Value) -> bool {
        if envelope.get("method").is_some()
            || (envelope.get("result").is_none() && envelope.get("error").is_none())
        {
            return false;
        }
        let Some(id) = envelope.get("id").and_then(serde_json::Value::as_u64) else {
            return false;
        };
        self.ids.lock().unwrap().remove(&id)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ids.lock().unwrap().is_empty()
    }
}

#[allow(dead_code)] // Used by the library target, not the legacy binary target.
pub(crate) struct DiagnosticsForwarder {
    join_handle: JoinHandle<()>,
}

#[allow(dead_code)] // Used by the library target, not the legacy binary target.
impl DiagnosticsForwarder {
    pub(crate) fn start(receiver: Receiver<DiagnosticsEvent>, sink: NotificationSink) -> Self {
        let join_handle = std::thread::spawn(move || {
            while let Ok(event) = receiver.recv() {
                // Resource updates are advisory. A rejected acknowledgement
                // must not prevent later diagnostics from being published.
                let _ = sink.notify_resource_updated(&event.uri);
            }
        });
        Self { join_handle }
    }

    pub(crate) fn join(self) {
        let _ = self.join_handle.join();
    }
}

/// Legacy binary bridge retained until its tool dispatch migrates to the SDK.
/// Stdin remains exclusively owned by the main loop, which correlates response
/// ids through `PendingNotificationAcks`.
#[allow(dead_code)] // Used by the legacy binary target, not the library target.
pub(crate) fn run_push_forwarder<W: std::io::Write + Send + 'static>(
    receiver: Receiver<DiagnosticsEvent>,
    out: Arc<Mutex<W>>,
    pending: Arc<PendingNotificationAcks>,
) {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(20_000);

    while let Ok(event) = receiver.recv() {
        let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        pending.register(id);
        if let Ok(mut out) = out.lock() {
            let envelope = serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "notify/resourceUpdated",
                "params": extension_protocol::HostCall::NotifyResourceUpdated {
                    uri: event.uri,
                },
            });
            let _ = serde_json::to_writer(&mut *out, &envelope);
            let _ = std::io::Write::write_all(&mut *out, b"\n");
            let _ = std::io::Write::flush(&mut *out);
        }
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod tests {
    use super::*;
    use extension_protocol::{Capability, HostCall, InitParams, PROTOCOL_VERSION};
    use extension_sdk::{
        HostCallError, HostContext, HostOperation, InMemoryTestHost, Plugin, PluginError,
    };
    use std::sync::mpsc::{self, Sender};
    use std::time::{Duration, Instant};

    struct ForwarderPlugin {
        receiver: Option<Receiver<DiagnosticsEvent>>,
        forwarder: Option<DiagnosticsForwarder>,
    }

    impl Plugin for ForwarderPlugin {
        fn manifest_toml(&self) -> &'static str {
            r#"
name = "diagnostics-forwarder-test"
version = "0.1.0"
command = ["diagnostics-forwarder-test"]

[capabilities]
required = ["notify"]
"#
        }

        fn tool_bindings(&self) -> &'static [&'static str] {
            &[]
        }

        fn invoke_tool(
            &mut self,
            _name: &str,
            params: serde_json::Value,
            _host: &mut dyn HostContext,
        ) -> Result<serde_json::Value, PluginError> {
            Ok(params)
        }

        fn initialize(
            &mut self,
            _params: &InitParams,
            host: &mut dyn HostContext,
        ) -> Result<(), PluginError> {
            let sink = host.notification_sink()?;
            let receiver = self.receiver.take().expect("initialize exactly once");
            self.forwarder = Some(DiagnosticsForwarder::start(receiver, sink));
            Ok(())
        }

        fn shutdown(&mut self, _host: &mut dyn HostContext) -> Result<(), PluginError> {
            self.forwarder.take().expect("initialized forwarder").join();
            Ok(())
        }
    }

    fn event(uri: impl Into<String>) -> DiagnosticsEvent {
        DiagnosticsEvent {
            uri: uri.into(),
            diagnostics: Vec::new(),
            generation: 1,
        }
    }

    fn wait_for_recorded_call(host: &mut InMemoryTestHost<ForwarderPlugin>, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while host.recorded_host_calls().len() < expected && Instant::now() < deadline {
            host.synchronize_host_calls();
            std::thread::yield_now();
        }
        host.synchronize_host_calls();
        assert_eq!(host.recorded_host_calls().len(), expected);
    }

    pub(crate) fn diagnostics_forwarder_is_best_effort_and_stops_on_channel_close() {
        let (sender, receiver): (Sender<DiagnosticsEvent>, Receiver<DiagnosticsEvent>) =
            mpsc::channel();
        let plugin = ForwarderPlugin {
            receiver: Some(receiver),
            forwarder: None,
        };
        let mut host = InMemoryTestHost::new(plugin, [Capability::Notify], [])
            .expect("valid forwarder test plugin");
        host.initialize(InitParams {
            protocol_version: PROTOCOL_VERSION,
            client_info: "lsp-forwarder-unit".to_owned(),
            extension_config: None,
        })
        .expect("initialize forwarder");

        let failures = [
            HostCallError::CapabilityDenied {
                capability: Capability::Notify,
            },
            HostCallError::Rejected,
            HostCallError::MalformedResponse,
            HostCallError::InvalidResult,
            HostCallError::Transport,
        ];
        for (index, failure) in failures.into_iter().enumerate() {
            host.inject_host_failure(HostOperation::NotifyResourceUpdated, failure);
            sender
                .send(event(format!("file:///failed-{index}.rs")))
                .unwrap();
            let success_uri = format!("file:///after-failure-{index}.rs");
            sender.send(event(success_uri.clone())).unwrap();
            wait_for_recorded_call(&mut host, index + 1);
            assert!(matches!(
                &host.recorded_host_calls()[index].call,
                HostCall::NotifyResourceUpdated { uri } if uri == &success_uri
            ));
        }

        drop(sender);
        host.shutdown()
            .expect("channel closure must let the forwarder join");
    }
}
