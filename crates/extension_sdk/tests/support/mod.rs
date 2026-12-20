#![allow(dead_code)]

use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const FRAME_TIMEOUT: Duration = Duration::from_secs(5);
const EXIT_TIMEOUT: Duration = Duration::from_secs(5);
pub const POST_ERROR_WINDOW: Duration = Duration::from_millis(150);

pub struct FixtureProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    incoming: mpsc::Receiver<Value>,
    frames: Arc<Mutex<Vec<Value>>>,
    stdout_thread: Option<JoinHandle<()>>,
    stderr_thread: Option<JoinHandle<String>>,
    exited: bool,
}

pub struct FixtureOutput {
    pub status: ExitStatus,
    pub frames: Vec<Value>,
    pub stderr: String,
}

impl FixtureProcess {
    pub fn spawn() -> Self {
        let mut child = Command::new(fixture_binary())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn sdk protocol fixture");
        let stdin = child.stdin.take().expect("fixture stdin");
        let stdout = child.stdout.take().expect("fixture stdout");
        let stderr = child.stderr.take().expect("fixture stderr");
        let frames = Arc::new(Mutex::new(Vec::new()));
        let thread_frames = Arc::clone(&frames);
        let (frame_tx, incoming) = mpsc::channel();
        let stdout_thread = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.expect("read fixture stdout");
                let frame: Value =
                    serde_json::from_str(&line).expect("fixture stdout line must be JSON");
                thread_frames
                    .lock()
                    .expect("lock frame capture")
                    .push(frame.clone());
                if frame_tx.send(frame).is_err() {
                    break;
                }
            }
        });
        let stderr_thread = thread::spawn(move || {
            let mut reader = BufReader::new(stderr);
            let mut captured = String::new();
            reader
                .read_to_string(&mut captured)
                .expect("read fixture stderr");
            captured
        });

        Self {
            child,
            stdin: Some(stdin),
            incoming,
            frames,
            stdout_thread: Some(stdout_thread),
            stderr_thread: Some(stderr_thread),
            exited: false,
        }
    }

    pub fn send(&mut self, frame: &Value) {
        let stdin = self.stdin.as_mut().expect("fixture stdin remains open");
        writeln!(stdin, "{frame}").expect("write fixture frame");
        stdin.flush().expect("flush fixture frame");
    }

    pub fn send_raw(&mut self, bytes: &[u8]) {
        let stdin = self.stdin.as_mut().expect("fixture stdin remains open");
        stdin.write_all(bytes).expect("write fixture input");
        stdin.flush().expect("flush fixture input");
    }

    pub fn close_input(&mut self) {
        self.stdin.take();
    }

    pub fn recv(&self) -> Value {
        self.recv_with_timeout(FRAME_TIMEOUT)
    }

    pub fn recv_with_timeout(&self, timeout: Duration) -> Value {
        self.incoming
            .recv_timeout(timeout)
            .expect("fixture must emit a frame before the requested deadline")
    }

    pub fn assert_no_frame(&self, timeout: Duration) {
        assert!(
            self.incoming.recv_timeout(timeout).is_err(),
            "fixture emitted an unexpected late frame"
        );
    }

    pub fn finish(&mut self) -> FixtureOutput {
        self.stdin.take();
        let deadline = Instant::now() + EXIT_TIMEOUT;
        let status = loop {
            if let Some(status) = self.child.try_wait().expect("poll fixture exit") {
                break status;
            }
            if Instant::now() >= deadline {
                self.child.kill().expect("kill timed-out fixture");
                let _ = self.child.wait();
                panic!("fixture must exit before EXIT_TIMEOUT");
            }
            thread::yield_now();
        };
        self.exited = true;
        self.stdout_thread
            .take()
            .expect("stdout reader thread")
            .join()
            .expect("join stdout reader");
        let stderr = self
            .stderr_thread
            .take()
            .expect("stderr reader thread")
            .join()
            .expect("join stderr reader");
        let frames = self.frames.lock().expect("lock frame capture").clone();

        FixtureOutput {
            status,
            frames,
            stderr,
        }
    }
}

impl Drop for FixtureProcess {
    fn drop(&mut self) {
        self.stdin.take();
        if !self.exited {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn fixture_binary() -> PathBuf {
    if let Some(path) = option_env!("CARGO_BIN_EXE_sdk_protocol_fixture") {
        return PathBuf::from(path);
    }

    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("extension_sdk belongs to the Cargo workspace");
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| workspace.join("target"));
    let target_dir = if target_dir.is_absolute() {
        target_dir
    } else {
        workspace.join(target_dir)
    };
    let binary = target_dir.join("debug").join(format!(
        "sdk_protocol_fixture{}",
        std::env::consts::EXE_SUFFIX
    ));
    assert!(
        binary.is_file(),
        "build sdk_protocol_fixture before running these tests: {}",
        binary.display()
    );
    binary
}

pub fn initialize(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "initialize",
        "params": {
            "protocol_version": 1,
            "client_info": "extension-sdk-process-test"
        }
    })
}

pub fn observe(id: impl Into<Value>, params: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id.into(),
        "method": "invokeTool",
        "params": {"name": "observe", "params": params}
    })
}

pub fn file_changed(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "deliverEvent",
        "params": {"type": "FileChanged", "file_id": 7, "path": "src/lib.rs"}
    })
}

pub fn shutdown(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "shutdown"})
}

pub fn expected_host_call() -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 10_000,
        "method": "workspace/readFile",
        "params": {"type": "ReadFile", "path": "fixture.txt", "strict": true}
    })
}

pub fn host_read_ok(content: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 10_000,
        "result": {"status": "ok", "content": content}
    })
}

pub fn expected_observation(id: impl Into<Value>, event_seen: bool) -> Value {
    let (event_count, last_event) = if event_seen {
        (
            1,
            json!({"kind": "fileChanged", "file_id": 7, "path": "src/lib.rs"}),
        )
    } else {
        (0, Value::Null)
    };
    json!({
        "jsonrpc": "2.0",
        "id": id.into(),
        "result": {
            "type": "ToolResult",
            "data": {
                "initialized": true,
                "event_count": event_count,
                "last_event": last_event
            }
        }
    })
}

pub fn expected_ack(id: u64) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": {"type": "Ack"}})
}

pub fn assert_frame_matches(actual: &Value, expected: &Value, invariant: &str) {
    assert!(actual == expected, "{invariant}");
}

pub fn assert_frame_sequence_matches(actual: &[Value], expected: &[Value], invariant: &str) {
    assert!(actual == expected, "{invariant}");
}

pub fn host_call_failed_error() -> Value {
    serde_json::from_str(
        r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"Host call failed"}}"#,
    )
    .expect("literal HostCall error envelope")
}

pub fn invalid_params_error() -> Value {
    serde_json::from_str(
        r#"{"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"Invalid params"}}"#,
    )
    .expect("literal invalid-params envelope")
}

pub fn assert_no_initialized_frame(output: &FixtureOutput) {
    assert!(
        output
            .frames
            .iter()
            .all(|frame| frame.pointer("/result/type") != Some(&json!("Initialized"))),
        "failed initialization must not emit Response::Initialized"
    );
}

pub fn assert_private_values_absent(output: &FixtureOutput, forbidden: &[Value]) {
    for value in forbidden {
        for marker in private_scalar_markers(value) {
            for line in output.stderr.lines() {
                assert!(
                    !line.contains(&marker),
                    "fixture stderr leaked a private input"
                );
            }
        }

        for frame in &output.frames {
            if is_public_error_or_ack(frame) {
                assert!(
                    !contains_value(frame, value),
                    "public error or Ack frame leaked a private input"
                );
            }
        }
    }
}

pub fn assert_private_values_absent_from_all_frames(output: &FixtureOutput, forbidden: &[Value]) {
    assert_private_values_absent(output, forbidden);
    for frame in &output.frames {
        for value in forbidden {
            assert!(
                !contains_value(frame, value),
                "fixture stdout frame leaked a private input"
            );
        }
    }
}

fn is_public_error_or_ack(frame: &Value) -> bool {
    frame.get("error").is_some()
        || frame.pointer("/result/type").and_then(Value::as_str) == Some("Ack")
}

fn private_scalar_markers(value: &Value) -> Vec<String> {
    match value {
        Value::Null => vec!["null".to_owned()],
        Value::Bool(value) => vec![value.to_string()],
        Value::Number(value) => vec![value.to_string()],
        Value::String(value) => vec![value.clone()],
        Value::Array(values) => values.iter().flat_map(private_scalar_markers).collect(),
        Value::Object(fields) => fields.values().flat_map(private_scalar_markers).collect(),
    }
}

fn contains_value(haystack: &Value, needle: &Value) -> bool {
    if haystack == needle {
        return true;
    }
    match haystack {
        Value::Array(values) => values.iter().any(|value| contains_value(value, needle)),
        Value::Object(fields) => fields.values().any(|value| contains_value(value, needle)),
        _ => false,
    }
}
