use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use extension_protocol::{
    AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryScanRequest, AgentMemoryScanResult,
    AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest, Capability, HostCall,
    WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult, WorkspaceReadResult,
};
use extension_sidecar_harness::jsonrpc::HarnessError;
use extension_sidecar_harness::{HostCallIdAllocator, write_envelope};
#[cfg(test)]
use extension_sidecar_harness::{QueuedFrame, frame_from_envelope};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::{HostCallError, HostContext, NotificationSink};

const HOST_CALL_REPLY_TIMEOUT: Duration = Duration::from_secs(5);

type PendingReply = Result<Value, HostCallError>;

struct PendingWaiter {
    reply: SyncSender<PendingReply>,
    capability: Capability,
}

struct SharedHostSender<W> {
    out: Arc<Mutex<W>>,
    ids: Mutex<HostCallIdAllocator>,
    reply_timeout: Duration,
    send_lock: Mutex<()>,
    state: Mutex<SenderState>,
    reader_ready: Condvar,
}

struct SenderState {
    pending: HashMap<u64, PendingWaiter>,
    read_demand: usize,
    closed: bool,
}

impl<W: Write> SharedHostSender<W> {
    fn new(out: Arc<Mutex<W>>, ids: HostCallIdAllocator) -> Self {
        Self {
            out,
            ids: Mutex::new(ids),
            reply_timeout: HOST_CALL_REPLY_TIMEOUT,
            send_lock: Mutex::new(()),
            state: Mutex::new(SenderState {
                pending: HashMap::new(),
                read_demand: 0,
                closed: false,
            }),
            reader_ready: Condvar::new(),
        }
    }

    fn send_request<P: Serialize + ?Sized>(
        &self,
        method: &str,
        params: &P,
        capability: Capability,
    ) -> Result<(u64, Receiver<PendingReply>), HostCallError> {
        let _send = self
            .send_lock
            .lock()
            .map_err(|_| HostCallError::Transport)?;
        let mut state = self.state.lock().map_err(|_| HostCallError::Transport)?;
        if state.closed {
            return Err(HostCallError::Transport);
        }
        let id = self
            .ids
            .lock()
            .map_err(|_| HostCallError::Transport)?
            .next_id();
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        state.pending.insert(
            id,
            PendingWaiter {
                reply: reply_tx,
                capability: capability.clone(),
            },
        );
        self.reader_ready.notify_one();
        drop(state);
        let result = write_envelope(
            &self.out,
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }),
        )
        .map_err(|error| map_host_error(error, capability));
        if result.is_err() {
            self.remove_waiter(id);
        }
        result.map(|()| (id, reply_rx))
    }

    fn send_notification(&self, uri: &str) -> Result<(), HostCallError> {
        let (id, reply_rx) = self.send_request(
            "notify/resourceUpdated",
            &HostCall::NotifyResourceUpdated {
                uri: uri.to_owned(),
            },
            Capability::Notify,
        )?;
        let result = reply_rx
            .recv_timeout(self.reply_timeout)
            .map_err(|_| HostCallError::Transport);
        if result.is_err() {
            self.remove_waiter(id);
        }
        match result? {
            Ok(Value::Bool(true)) => Ok(()),
            Ok(_) => Err(HostCallError::InvalidResult),
            Err(error) => Err(error),
        }
    }

    fn route_pending_response(&self, envelope: &Value) -> bool {
        if envelope.get("method").is_some() {
            return false;
        }
        let Some(id) = envelope.get("id").and_then(Value::as_u64) else {
            return (envelope.get("result").is_some() || envelope.get("error").is_some())
                && self.fail_pending(HostCallError::MalformedResponse);
        };
        let waiter = self
            .state
            .lock()
            .ok()
            .and_then(|mut state| state.pending.remove(&id));
        let Some(waiter) = waiter else {
            return false;
        };
        let result = decode_response_envelope(envelope, waiter.capability);
        let _ = waiter.reply.send(result);
        true
    }

    fn remove_waiter(&self, id: u64) {
        if let Ok(mut state) = self.state.lock() {
            state.pending.remove(&id);
        }
    }

    fn request_input(&self) -> Result<(), HostCallError> {
        let mut state = self.state.lock().map_err(|_| HostCallError::Transport)?;
        if state.closed {
            return Err(HostCallError::Transport);
        }
        state.read_demand = state.read_demand.saturating_add(1);
        self.reader_ready.notify_one();
        Ok(())
    }

    fn wait_for_read_permission(&self) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        while !state.closed && state.pending.is_empty() && state.read_demand == 0 {
            let Ok(next) = self.reader_ready.wait(state) else {
                return false;
            };
            state = next;
        }
        !state.closed
    }

    fn consume_read_demand(&self) {
        if let Ok(mut state) = self.state.lock()
            && state.read_demand > 0
        {
            state.read_demand -= 1;
        }
    }

    fn fail_pending(&self, error: HostCallError) -> bool {
        let waiters = match self.state.lock() {
            Ok(mut state) if !state.pending.is_empty() => state
                .pending
                .drain()
                .map(|(_, waiter)| waiter.reply)
                .collect::<Vec<_>>(),
            _ => return false,
        };
        for waiter in waiters {
            let _ = waiter.send(Err(error.clone()));
        }
        true
    }

    fn close(&self) {
        let Ok(_send) = self.send_lock.lock() else {
            return;
        };
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        if state.closed {
            return;
        }
        state.closed = true;
        let waiters = state
            .pending
            .drain()
            .map(|(_, waiter)| waiter.reply)
            .collect::<Vec<_>>();
        self.reader_ready.notify_all();
        drop(state);
        for waiter in waiters {
            let _ = waiter.send(Err(HostCallError::Transport));
        }
    }
}

pub(crate) enum RuntimeInput {
    Envelope(Value),
    ParseError,
    Input(io::Error),
    End,
}

pub(crate) struct RuntimeContext<W: Write> {
    sender: Arc<SharedHostSender<W>>,
    input: Receiver<RuntimeInput>,
}

impl<W: Write + Send + 'static> RuntimeContext<W> {
    pub(crate) fn new<R>(lines: R, out: Arc<Mutex<W>>, ids: HostCallIdAllocator) -> Self
    where
        R: Iterator<Item = Result<String, io::Error>> + Send + 'static,
    {
        Self::new_with_reply_timeout(lines, out, ids, HOST_CALL_REPLY_TIMEOUT)
    }

    fn new_with_reply_timeout<R>(
        lines: R,
        out: Arc<Mutex<W>>,
        ids: HostCallIdAllocator,
        reply_timeout: Duration,
    ) -> Self
    where
        R: Iterator<Item = Result<String, io::Error>> + Send + 'static,
    {
        let sender = Arc::new(SharedHostSender {
            reply_timeout,
            ..SharedHostSender::new(out, ids)
        });
        let (input_tx, input_rx) = mpsc::channel();
        let reader_sender = Arc::clone(&sender);
        let _reader = std::thread::spawn(move || {
            let mut lines = lines;
            loop {
                if !reader_sender.wait_for_read_permission() {
                    break;
                }
                match lines.next() {
                    Some(Ok(line)) if line.trim().is_empty() => {}
                    Some(Ok(line)) => match serde_json::from_str::<Value>(&line) {
                        Ok(envelope) if reader_sender.route_pending_response(&envelope) => {}
                        Ok(envelope) => {
                            reader_sender.consume_read_demand();
                            if input_tx.send(RuntimeInput::Envelope(envelope)).is_err() {
                                reader_sender.close();
                                break;
                            }
                        }
                        Err(_) if reader_sender.fail_pending(HostCallError::Transport) => {}
                        Err(_) => {
                            reader_sender.consume_read_demand();
                            if input_tx.send(RuntimeInput::ParseError).is_err() {
                                reader_sender.close();
                                break;
                            }
                        }
                    },
                    Some(Err(error)) => {
                        reader_sender.consume_read_demand();
                        reader_sender.close();
                        let _ = input_tx.send(RuntimeInput::Input(error));
                        break;
                    }
                    None => {
                        reader_sender.consume_read_demand();
                        reader_sender.close();
                        let _ = input_tx.send(RuntimeInput::End);
                        break;
                    }
                }
            }
        });
        Self {
            sender,
            input: input_rx,
        }
    }

    #[cfg(test)]
    pub(crate) fn pop_queued(&mut self) -> Option<QueuedFrame> {
        while let Ok(input) = self.input.try_recv() {
            if let RuntimeInput::Envelope(envelope) = input
                && let Some(frame) = frame_from_envelope(envelope)
            {
                return Some(frame);
            }
        }
        None
    }

    pub(crate) fn next_input(&self) -> RuntimeInput {
        if let Ok(input) = self.input.try_recv() {
            return input;
        }
        if self.sender.request_input().is_err() {
            return self.input.recv().unwrap_or(RuntimeInput::End);
        }
        self.input.recv().unwrap_or(RuntimeInput::End)
    }

    pub(crate) fn close(&self) {
        self.sender.close();
    }
}

impl<W: Write> Drop for RuntimeContext<W> {
    fn drop(&mut self) {
        self.sender.close();
    }
}

impl<W> HostContext for RuntimeContext<W>
where
    W: Write + Send + 'static,
{
    fn read_file(&mut self, path: &str) -> Result<WorkspaceReadResult, HostCallError> {
        let result = self.call(
            "workspace/readFile",
            &HostCall::ReadFile {
                path: path.to_owned(),
                strict: Some(true),
            },
            Capability::ReadFile,
        )?;
        // Older hosts returned the file contents directly. Keep accepting that
        // successful shape while SDK-aware hosts use the strict typed result.
        if let Value::String(content) = result {
            return Ok(WorkspaceReadResult::Ok { content });
        }
        serde_json::from_value(result).map_err(|_| HostCallError::InvalidResult)
    }

    fn list_files(&mut self) -> Result<Vec<String>, HostCallError> {
        self.call_typed(
            "workspace/listFiles",
            &HostCall::ListFiles,
            Capability::ListFiles,
        )
    }

    fn index_get(&mut self, key: &str) -> Result<Option<Vec<u8>>, HostCallError> {
        self.call_typed(
            "index/get",
            &HostCall::IndexGet {
                key: key.to_owned(),
            },
            Capability::IndexGet,
        )
    }

    fn index_put(&mut self, key: &str, bytes: Vec<u8>) -> Result<(), HostCallError> {
        let result = self.call(
            "index/put",
            &HostCall::IndexPut {
                key: key.to_owned(),
                bytes,
            },
            Capability::IndexPut,
        )?;
        decode_true(result)
    }

    fn request_format(&mut self, path: &str) -> Result<String, HostCallError> {
        self.call_typed(
            "workspace/requestFormat",
            &HostCall::RequestFormat {
                path: path.to_owned(),
            },
            Capability::RequestFormat,
        )
    }

    fn log(&mut self, level: &str, msg: &str) -> Result<(), HostCallError> {
        let result = self.call(
            "host/log",
            &HostCall::Log {
                level: level.to_owned(),
                msg: msg.to_owned(),
            },
            Capability::Log,
        )?;
        decode_true(result)
    }

    fn notification_sink(&mut self) -> Result<NotificationSink, HostCallError> {
        let sender = Arc::clone(&self.sender);
        Ok(NotificationSink::new(Arc::new(move |uri| {
            sender.send_notification(uri)
        })))
    }

    fn request_apply_edits(
        &mut self,
        request: WorkspaceApplyEditsRequest,
    ) -> Result<WorkspaceApplyEditsResult, HostCallError> {
        self.call_typed(
            "workspace/applyEdits",
            &request,
            Capability::RequestApplyEdits,
        )
    }

    fn agent_memory_get(
        &mut self,
        request: AgentMemoryGetRequest,
    ) -> Result<AgentMemoryGetResult, HostCallError> {
        self.call_typed(
            "agent_memory/storage/get",
            &HostCall::AgentMemoryStorageGet { request },
            Capability::AgentMemoryStorage,
        )
    }

    fn agent_memory_scan(
        &mut self,
        request: AgentMemoryScanRequest,
    ) -> Result<AgentMemoryScanResult, HostCallError> {
        self.call_typed(
            "agent_memory/storage/scan",
            &HostCall::AgentMemoryStorageScan { request },
            Capability::AgentMemoryStorage,
        )
    }

    fn agent_memory_transact(
        &mut self,
        request: AgentMemoryTransactionRequest,
    ) -> Result<AgentMemoryTransactionOutcome, HostCallError> {
        self.call_typed(
            "agent_memory/storage/transact",
            &HostCall::AgentMemoryStorageTransact { request },
            Capability::AgentMemoryStorage,
        )
    }
}

impl<W> RuntimeContext<W>
where
    W: Write + Send + 'static,
{
    fn call<P: Serialize + ?Sized>(
        &mut self,
        method: &str,
        params: &P,
        capability: Capability,
    ) -> Result<Value, HostCallError> {
        let (id, reply) = self.sender.send_request(method, params, capability)?;
        let result = reply
            .recv_timeout(self.sender.reply_timeout)
            .map_err(|_| HostCallError::Transport);
        if result.is_err() {
            self.sender.remove_waiter(id);
        }
        result?
    }

    fn call_typed<T: DeserializeOwned, P: Serialize + ?Sized>(
        &mut self,
        method: &str,
        params: &P,
        capability: Capability,
    ) -> Result<T, HostCallError> {
        let result = self.call(method, params, capability)?;
        serde_json::from_value(result).map_err(|_| HostCallError::InvalidResult)
    }
}

fn decode_response_envelope(
    envelope: &Value,
    capability: Capability,
) -> Result<Value, HostCallError> {
    let result = envelope.get("result");
    let error = envelope.get("error");
    if envelope.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || result.is_some() == error.is_some()
    {
        return Err(HostCallError::MalformedResponse);
    }
    match (result, error) {
        (Some(result), None) => Ok(result.clone()),
        (None, Some(error)) => Err(map_host_error(
            HarnessError::HostError(error.clone()),
            capability,
        )),
        _ => Err(HostCallError::MalformedResponse),
    }
}

fn decode_true(result: Value) -> Result<(), HostCallError> {
    if result == Value::Bool(true) {
        Ok(())
    } else {
        Err(HostCallError::InvalidResult)
    }
}

fn map_host_error(error: HarnessError, capability: Capability) -> HostCallError {
    match error {
        HarnessError::Io(_) => HostCallError::Transport,
        HarnessError::HostError(error)
            if error.get("message").and_then(serde_json::Value::as_str)
                == Some(capability_denied_message(&capability)) =>
        {
            HostCallError::CapabilityDenied { capability }
        }
        HarnessError::HostError(_) => HostCallError::Rejected,
        HarnessError::Parse(_) | HarnessError::MalformedResponse => {
            HostCallError::MalformedResponse
        }
    }
}

fn capability_denied_message(capability: &Capability) -> &'static str {
    match capability {
        Capability::ReadFile => "capability 'read_file' not declared",
        Capability::ListFiles => "capability 'list_files' not declared",
        Capability::IndexGet => "capability 'index_get' not declared",
        Capability::IndexPut => "capability 'index_put' not declared",
        Capability::RequestFormat => "capability 'request_format' not declared",
        Capability::RequestApplyEdits => "capability 'request_apply_edits' not declared",
        Capability::Log => "capability 'log' not declared",
        Capability::Notify => "capability 'notify' not declared",
        Capability::AgentMemoryStorage => "capability 'agent_memory_storage' not declared",
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    use extension_protocol::{
        AgentMemoryGetRequest, AgentMemoryGetResult, AgentMemoryScanRequest, AgentMemoryScanResult,
        AgentMemoryTransactionOutcome, AgentMemoryTransactionRequest, Capability,
        PerFileEditResult, WorkspaceApplyEditsRequest, WorkspaceApplyEditsResult,
        WorkspaceEditSpan, WorkspaceReadResult,
    };
    use extension_sidecar_harness::{HostCallIdAllocator, QueuedFrame};
    use serde_json::Value;

    use super::{RuntimeContext, RuntimeInput};
    use crate::{HostCallError, HostContext};

    type TestRuntime = RuntimeContext<Vec<u8>>;
    type SharedOutput = Arc<Mutex<Vec<u8>>>;

    fn runtime(
        start_id: u64,
        lines: Vec<Result<String, io::Error>>,
    ) -> (TestRuntime, SharedOutput) {
        let out = Arc::new(Mutex::new(Vec::new()));
        (
            RuntimeContext::new(
                lines.into_iter(),
                Arc::clone(&out),
                HostCallIdAllocator::new(start_id),
            ),
            out,
        )
    }

    fn written_envelope(out: &SharedOutput) -> Value {
        let bytes = out.lock().unwrap().clone();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn written_envelopes(out: &SharedOutput) -> Vec<Value> {
        let bytes = out.lock().unwrap().clone();
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn wait_for_envelope_count(out: &SharedOutput, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(1);
        while written_envelopes(out).len() < expected {
            assert!(
                Instant::now() < deadline,
                "runtime did not emit the expected host call before the deadline"
            );
            thread::yield_now();
        }
    }

    #[test]
    fn runtime_context_maps_every_typed_host_operation() {
        let get_result = AgentMemoryGetResult {
            value: Some(vec![7]),
            generation: 8,
        };
        let scan_result = AgentMemoryScanResult {
            entries: Vec::new(),
            next_cursor: Some(vec![9]),
            generation: 10,
        };
        let transaction_result = AgentMemoryTransactionOutcome::Committed {
            generation: 11,
            durable: true,
        };
        let replies = vec![
            serde_json::json!(["src/lib.rs"]),
            Value::Null,
            Value::Bool(true),
            Value::String("dropped".to_owned()),
            Value::Bool(true),
            serde_json::to_value(&get_result).unwrap(),
            serde_json::to_value(&scan_result).unwrap(),
            serde_json::to_value(&transaction_result).unwrap(),
        ]
        .into_iter()
        .enumerate()
        .map(|(offset, result)| {
            Ok(serde_json::json!({
                "jsonrpc": "2.0",
                "id": 200 + offset,
                "result": result,
            })
            .to_string())
        })
        .collect();
        let (mut context, out) = runtime(200, replies);
        let get_request = AgentMemoryGetRequest { key: vec![3] };
        let scan_request = AgentMemoryScanRequest {
            prefix: vec![4],
            cursor: Some(vec![5]),
            limit: 6,
        };
        let transaction_request = AgentMemoryTransactionRequest {
            conditions: Vec::new(),
            mutations: Vec::new(),
        };

        assert_eq!(context.list_files().unwrap(), ["src/lib.rs"]);
        assert_eq!(context.index_get("ast/src/lib.rs").unwrap(), None);
        assert_eq!(context.index_put("ast/src/lib.rs", vec![1, 2]), Ok(()));
        assert_eq!(context.request_format("src/lib.rs").unwrap(), "dropped");
        assert_eq!(context.log("info", "indexed"), Ok(()));
        assert_eq!(
            context.agent_memory_get(get_request.clone()).unwrap(),
            get_result
        );
        assert_eq!(
            context.agent_memory_scan(scan_request.clone()).unwrap(),
            scan_result
        );
        assert_eq!(
            context
                .agent_memory_transact(transaction_request.clone())
                .unwrap(),
            transaction_result
        );

        assert_eq!(
            written_envelopes(&out),
            [
                serde_json::json!({"jsonrpc":"2.0","id":200,"method":"workspace/listFiles","params":{"type":"ListFiles"}}),
                serde_json::json!({"jsonrpc":"2.0","id":201,"method":"index/get","params":{"type":"IndexGet","key":"ast/src/lib.rs"}}),
                serde_json::json!({"jsonrpc":"2.0","id":202,"method":"index/put","params":{"type":"IndexPut","key":"ast/src/lib.rs","bytes":[1,2]}}),
                serde_json::json!({"jsonrpc":"2.0","id":203,"method":"workspace/requestFormat","params":{"type":"RequestFormat","path":"src/lib.rs"}}),
                serde_json::json!({"jsonrpc":"2.0","id":204,"method":"host/log","params":{"type":"Log","level":"info","msg":"indexed"}}),
                serde_json::json!({"jsonrpc":"2.0","id":205,"method":"agent_memory/storage/get","params":{"type":"AgentMemoryStorageGet","request":get_request}}),
                serde_json::json!({"jsonrpc":"2.0","id":206,"method":"agent_memory/storage/scan","params":{"type":"AgentMemoryStorageScan","request":scan_request}}),
                serde_json::json!({"jsonrpc":"2.0","id":207,"method":"agent_memory/storage/transact","params":{"type":"AgentMemoryStorageTransact","request":transaction_request}}),
            ]
        );
    }

    #[test]
    fn runtime_context_enforces_typed_results_and_sanitized_failures() {
        let (mut context, _) = runtime(
            300,
            vec![
                Ok(r#"{"jsonrpc":"2.0","id":300,"result":false}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":301,"result":"true"}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":302,"error":{"code":-32603,"message":"capability 'list_files' not declared"}}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":303,"error":{"code":-32000,"message":"private path and storage key sentinel"}}"#.to_owned()),
                Ok(r#"{"jsonrpc":"1.0","id":304,"result":{"value":null,"generation":1}}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":305,"result":{"value":"private bytes","generation":"invalid"}}"#.to_owned()),
            ],
        );

        assert_eq!(
            context.index_put("private-key", vec![1]),
            Err(HostCallError::InvalidResult)
        );
        assert_eq!(
            context.log("info", "private message"),
            Err(HostCallError::InvalidResult)
        );
        assert_eq!(
            context.list_files(),
            Err(HostCallError::CapabilityDenied {
                capability: Capability::ListFiles,
            })
        );
        let rejected = context.request_format("private/path").unwrap_err();
        assert_eq!(rejected, HostCallError::Rejected);
        assert_eq!(rejected.to_string(), "host call failed");
        assert!(!rejected.to_string().contains("private"));
        assert_eq!(
            context.agent_memory_get(AgentMemoryGetRequest { key: vec![4] }),
            Err(HostCallError::MalformedResponse)
        );
        let invalid = context
            .agent_memory_get(AgentMemoryGetRequest { key: vec![5] })
            .unwrap_err();
        assert_eq!(invalid, HostCallError::InvalidResult);
        assert_eq!(invalid.to_string(), "invalid host response");
        assert!(!invalid.to_string().contains("private bytes"));
    }

    #[test]
    fn notification_sink_uses_the_shared_runtime_sender_and_true_only_acknowledgements() {
        let (mut context, out) = runtime(
            400,
            vec![
                Ok(r#"{"jsonrpc":"2.0","id":400,"result":true}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":401,"result":"true"}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":402,"result":false}"#.to_owned()),
            ],
        );
        let sink = context.notification_sink().unwrap();
        let expected = [
            ("file:///src/lib.rs", Ok(())),
            ("file:///string-result", Err(HostCallError::InvalidResult)),
            ("file:///false-result", Err(HostCallError::InvalidResult)),
        ];

        for (offset, (uri, expected_result)) in expected.into_iter().enumerate() {
            let worker_sink = sink.clone();
            let worker = thread::spawn(move || worker_sink.notify_resource_updated(uri));
            wait_for_envelope_count(&out, offset + 1);
            assert_eq!(worker.join().unwrap(), expected_result);
        }

        assert_eq!(
            written_envelopes(&out),
            [
                serde_json::json!({"jsonrpc":"2.0","id":400,"method":"notify/resourceUpdated","params":{"type":"NotifyResourceUpdated","uri":"file:///src/lib.rs"}}),
                serde_json::json!({"jsonrpc":"2.0","id":401,"method":"notify/resourceUpdated","params":{"type":"NotifyResourceUpdated","uri":"file:///string-result"}}),
                serde_json::json!({"jsonrpc":"2.0","id":402,"method":"notify/resourceUpdated","params":{"type":"NotifyResourceUpdated","uri":"file:///false-result"}}),
            ]
        );
    }

    #[derive(Default)]
    struct FailingWriter;

    impl Write for FailingWriter {
        fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "test output closed",
            ))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn notification_write_failure_removes_its_waiter_before_a_late_response() {
        let (input_tx, input_rx) = mpsc::channel();
        let out = Arc::new(Mutex::new(FailingWriter));
        let mut context =
            RuntimeContext::new(input_rx.into_iter(), out, HostCallIdAllocator::new(500));
        let sink = context
            .notification_sink()
            .expect("create notification sink");

        let error = sink
            .notify_resource_updated("file:///write-failure")
            .expect_err("failed output must reject the notification");

        assert_eq!(error, HostCallError::Transport);
        assert_eq!(error.to_string(), "host call transport failed");
        input_tx
            .send(Ok(
                serde_json::json!({"jsonrpc":"2.0","id":500,"result":true}).to_string(),
            ))
            .expect("send late response");
        assert!(matches!(
            context.next_input(),
            RuntimeInput::Envelope(envelope)
                if envelope == serde_json::json!({"jsonrpc":"2.0","id":500,"result":true})
        ));
    }

    #[test]
    fn notification_deadline_removes_its_waiter_before_a_late_response() {
        let (input_tx, input_rx) = mpsc::channel();
        let out = Arc::new(Mutex::new(Vec::new()));
        let mut context = RuntimeContext::new_with_reply_timeout(
            input_rx.into_iter(),
            Arc::clone(&out),
            HostCallIdAllocator::new(600),
            Duration::from_millis(20),
        );
        let sink = context
            .notification_sink()
            .expect("create notification sink");
        let started = Instant::now();

        let error = sink
            .notify_resource_updated("file:///deadline")
            .expect_err("missing acknowledgement must time out");

        assert_eq!(error, HostCallError::Transport);
        assert_eq!(error.to_string(), "host call transport failed");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "notification acknowledgement wait must be bounded"
        );
        assert_eq!(
            written_envelope(&out),
            serde_json::json!({"jsonrpc":"2.0","id":600,"method":"notify/resourceUpdated","params":{"type":"NotifyResourceUpdated","uri":"file:///deadline"}})
        );
        input_tx
            .send(Ok(
                serde_json::json!({"jsonrpc":"2.0","id":600,"result":true}).to_string(),
            ))
            .expect("send late response");
        assert!(matches!(
            context.next_input(),
            RuntimeInput::Envelope(envelope)
                if envelope == serde_json::json!({"jsonrpc":"2.0","id":600,"result":true})
        ));
    }

    #[test]
    fn foreground_deadline_removes_its_waiter_before_a_late_response() {
        let (input_tx, input_rx) = mpsc::channel();
        let out = Arc::new(Mutex::new(Vec::new()));
        let mut context = RuntimeContext::new_with_reply_timeout(
            input_rx.into_iter(),
            Arc::clone(&out),
            HostCallIdAllocator::new(700),
            Duration::from_millis(20),
        );
        let started = Instant::now();

        let error = context
            .list_files()
            .expect_err("missing foreground reply must time out");

        assert_eq!(error, HostCallError::Transport);
        assert_eq!(error.to_string(), "host call transport failed");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "foreground host-call wait must be bounded"
        );
        assert_eq!(
            written_envelope(&out),
            serde_json::json!({"jsonrpc":"2.0","id":700,"method":"workspace/listFiles","params":{"type":"ListFiles"}})
        );
        input_tx
            .send(Ok(
                serde_json::json!({"jsonrpc":"2.0","id":700,"result":[]}).to_string(),
            ))
            .expect("send late response");
        assert!(matches!(
            context.next_input(),
            RuntimeInput::Envelope(envelope)
                if envelope == serde_json::json!({"jsonrpc":"2.0","id":700,"result":[]})
        ));
    }

    #[test]
    fn strict_workspace_read_uses_canonical_host_call() {
        let (mut context, out) = runtime(
            17,
            vec![Ok(
                r#"{"jsonrpc":"2.0","id":17,"result":{"status":"ok","content":"hello"}}"#
                    .to_owned(),
            )],
        );

        let result = context.read_file("src/lib.rs").unwrap();

        assert_eq!(
            result,
            WorkspaceReadResult::Ok {
                content: "hello".to_owned(),
            }
        );
        let expected: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":17,"method":"workspace/readFile","params":{"type":"ReadFile","path":"src/lib.rs","strict":true}}"#,
        )
        .unwrap();
        assert_eq!(written_envelope(&out), expected);
    }

    #[test]
    fn host_call_context_matches_response_id_and_preserves_unrelated_frames() {
        let (mut context, out) = runtime(
            9,
            vec![
                Ok(r#"{"jsonrpc":"2.0","id":8,"result":{"status":"ok","content":"stale"}}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":"request-1","method":"invokeTool","params":{"name":"check"}}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","method":"deliverEvent","params":{"event":"changed"}}"#.to_owned()),
                Ok(r#"{"jsonrpc":"2.0","id":9,"result":{"status":"ok","content":"current"}}"#.to_owned()),
            ],
        );

        let result = context.read_file("src/current.rs").unwrap();

        assert_eq!(
            result,
            WorkspaceReadResult::Ok {
                content: "current".to_owned(),
            }
        );
        assert_eq!(
            context.pop_queued(),
            Some(QueuedFrame::Request {
                id: Some(Value::String("request-1".to_owned())),
                method: "invokeTool".to_owned(),
                params: serde_json::from_str(r#"{"name":"check"}"#).unwrap(),
            })
        );
        assert_eq!(
            context.pop_queued(),
            Some(QueuedFrame::Notification {
                method: "deliverEvent".to_owned(),
                params: serde_json::from_str(r#"{"event":"changed"}"#).unwrap(),
            })
        );
        assert_eq!(context.pop_queued(), None);

        let expected: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":9,"method":"workspace/readFile","params":{"type":"ReadFile","path":"src/current.rs","strict":true}}"#,
        )
        .unwrap();
        assert_eq!(written_envelope(&out), expected);
    }

    #[test]
    fn host_call_io_failure_maps_to_transport() {
        let (mut context, out) = runtime(
            31,
            vec![Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "private transport detail",
            ))],
        );

        let error = context.read_file("src/lib.rs").unwrap_err();

        assert_eq!(error, HostCallError::Transport);
        assert_eq!(error.to_string(), "host call transport failed");
        assert!(!error.to_string().contains("private transport detail"));
        let expected: Value = serde_json::from_str(
            r#"{"jsonrpc":"2.0","id":31,"method":"workspace/readFile","params":{"type":"ReadFile","path":"src/lib.rs","strict":true}}"#,
        )
        .unwrap();
        assert_eq!(written_envelope(&out), expected);
    }

    #[test]
    fn host_call_parse_failure_maps_to_transport() {
        let (mut context, _) = runtime(41, vec![Ok("{private parse detail".to_owned())]);

        let error = context.read_file("src/lib.rs").unwrap_err();

        assert_eq!(error, HostCallError::Transport);
        assert_eq!(error.to_string(), "host call transport failed");
        assert!(!error.to_string().contains("private parse detail"));
    }

    #[test]
    fn host_call_malformed_envelope_maps_to_malformed_response() {
        let (mut context, _) = runtime(51, vec![Ok(r#"{"jsonrpc":"2.0","id":51}"#.to_owned())]);

        let error = context.read_file("src/lib.rs").unwrap_err();

        assert_eq!(error, HostCallError::MalformedResponse);
        assert_eq!(error.to_string(), "malformed host response");
    }

    #[test]
    fn host_call_error_payload_is_discarded_at_public_boundary() {
        let (mut context, _) = runtime(
            61,
            vec![Ok(
                r#"{"jsonrpc":"2.0","id":61,"error":{"code":-32000,"message":"private host payload","data":{"secret":"sentinel"}}}"#
                    .to_owned(),
            )],
        );

        let error = context.read_file("src/lib.rs").unwrap_err();

        assert_eq!(error, HostCallError::Rejected);
        assert_eq!(error.to_string(), "host call failed");
        assert!(!error.to_string().contains("private host payload"));
        assert!(!error.to_string().contains("sentinel"));
    }

    #[test]
    fn invalid_workspace_read_result_is_rejected() {
        let (mut context, _) = runtime(
            71,
            vec![Ok(
                r#"{"jsonrpc":"2.0","id":71,"result":{"status":"ok","content":17,"private":"sentinel"}}"#
                    .to_owned(),
            )],
        );

        let error = context.read_file("src/lib.rs").unwrap_err();

        assert_eq!(error, HostCallError::InvalidResult);
        assert_eq!(error.to_string(), "invalid host response");
        assert!(!error.to_string().contains("sentinel"));
    }

    #[test]
    fn capability_denial_preserves_the_requested_read_capability() {
        let (mut context, _) = runtime(
            81,
            vec![Ok(
                r#"{"jsonrpc":"2.0","id":81,"error":{"code":-32603,"message":"capability 'read_file' not declared"}}"#
                    .to_owned(),
            )],
        );

        let error = context.read_file("src/private.rs").unwrap_err();

        assert_eq!(
            error,
            HostCallError::CapabilityDenied {
                capability: Capability::ReadFile,
            }
        );
        assert_eq!(error.to_string(), "host capability denied");
        assert!(!error.to_string().contains("src/private.rs"));
    }

    #[test]
    fn apply_edits_uses_the_canonical_batch_and_result() {
        let response = WorkspaceApplyEditsResult {
            files_changed: 0,
            per_file: vec![PerFileEditResult {
                path: "src/lib.rs".to_owned(),
                applied: false,
                edits_applied: 0,
                edits_skipped: 1,
                new_version: None,
                preview: None,
                error: None,
            }],
        };
        let response_json = serde_json::to_string(&serde_json::json!({
            "jsonrpc": "2.0",
            "id": 91,
            "result": response,
        }))
        .unwrap();
        let (mut context, out) = runtime(91, vec![Ok(response_json)]);
        let request = WorkspaceApplyEditsRequest {
            edits: vec![WorkspaceEditSpan {
                path: "src/lib.rs".to_owned(),
                start_byte: 1,
                end_byte: 2,
                replacement: "replacement-private-sentinel".to_owned(),
                base_hash: Some(
                    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                ),
            }],
            dry_run: Some(true),
        };

        let result = context.request_apply_edits(request.clone()).unwrap();

        assert_eq!(result, response);
        assert_eq!(
            written_envelope(&out),
            serde_json::json!({
                "jsonrpc": "2.0",
                "id": 91,
                "method": "workspace/applyEdits",
                "params": request,
            })
        );
    }

    #[test]
    fn apply_edits_capability_denial_preserves_the_requested_capability() {
        let (mut context, _) = runtime(
            101,
            vec![Ok(
                r#"{"jsonrpc":"2.0","id":101,"error":{"code":-32603,"message":"capability 'request_apply_edits' not declared"}}"#
                    .to_owned(),
            )],
        );

        let error = context
            .request_apply_edits(WorkspaceApplyEditsRequest {
                edits: Vec::new(),
                dry_run: None,
            })
            .unwrap_err();

        assert_eq!(
            error,
            HostCallError::CapabilityDenied {
                capability: Capability::RequestApplyEdits,
            }
        );
    }
}
