use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};

const HARNESS_TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Default)]
struct Observations {
    entries: Mutex<Vec<String>>,
    changed: Condvar,
}

impl Observations {
    fn record(&self, entry: String) {
        self.entries.lock().unwrap().push(entry);
        self.changed.notify_all();
    }

    fn wait_for(&self, count: usize, kind: &str) {
        let (entries, _) = self
            .changed
            .wait_timeout_while(self.entries.lock().unwrap(), HARNESS_TIMEOUT, |entries| {
                entries.len() < count
            })
            .unwrap();
        assert!(
            entries.len() >= count,
            "provider {kind} {count} was not observed within {HARNESS_TIMEOUT:?}"
        );
    }
}

pub struct EmbeddingFixture {
    endpoint: String,
    requests: Arc<Observations>,
    logs: Arc<Observations>,
    replies: Arc<Mutex<VecDeque<EmbeddingReply>>>,
    stop: Option<mpsc::Sender<()>>,
    worker: Option<thread::JoinHandle<()>>,
}

#[derive(Clone, Debug)]
pub enum EmbeddingReply {
    Embeddings,
    Unavailable,
    Malformed,
    DimensionMismatch,
    Hold(Arc<(Mutex<bool>, Condvar)>),
}

impl EmbeddingFixture {
    pub fn start(response_sentinel: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind embedding fixture");
        listener
            .set_nonblocking(true)
            .expect("make embedding fixture nonblocking");
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let requests = Arc::new(Observations::default());
        let logs = Arc::new(Observations::default());
        let replies = Arc::new(Mutex::new(VecDeque::new()));
        let observed = Arc::clone(&requests);
        let observed_logs = Arc::clone(&logs);
        let configured_replies = Arc::clone(&replies);
        let (stop_tx, stop_rx) = mpsc::channel();
        let sentinel = response_sentinel.to_owned();
        let worker = thread::spawn(move || {
            loop {
                if stop_rx.try_recv().is_ok() {
                    break;
                }
                match listener.accept() {
                    Ok((stream, _)) => serve_embedding(
                        stream,
                        &observed,
                        &observed_logs,
                        &configured_replies,
                        &sentinel,
                    ),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if stop_rx.recv_timeout(Duration::from_millis(2)).is_ok() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            endpoint,
            requests,
            logs,
            replies,
            stop: Some(stop_tx),
            worker: Some(worker),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn requests(&self) -> Vec<String> {
        self.requests.entries.lock().unwrap().clone()
    }

    pub fn logs(&self) -> Vec<String> {
        self.logs.entries.lock().unwrap().clone()
    }

    pub fn wait_for_logs(&self, count: usize) {
        self.logs.wait_for(count, "log");
    }

    pub fn enqueue(&self, replies: impl IntoIterator<Item = EmbeddingReply>) {
        self.replies.lock().unwrap().extend(replies);
    }

    pub fn held_reply() -> (EmbeddingReply, Arc<(Mutex<bool>, Condvar)>) {
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        (EmbeddingReply::Hold(Arc::clone(&release)), release)
    }

    pub fn release(release: &Arc<(Mutex<bool>, Condvar)>) {
        let (ready, wake) = &**release;
        *ready.lock().unwrap() = true;
        wake.notify_all();
    }
}

impl Drop for EmbeddingFixture {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve_embedding(
    mut stream: TcpStream,
    requests: &Observations,
    logs: &Observations,
    replies: &Arc<Mutex<VecDeque<EmbeddingReply>>>,
    sentinel: &str,
) {
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("bound fixture reads");
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 4096];
    while let Ok(read) = stream.read(&mut chunk) {
        if read == 0 {
            break;
        }
        bytes.extend_from_slice(&chunk[..read]);
        if let Some(header_end) = bytes.windows(4).position(|part| part == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(&bytes[..header_end + 4]);
            let length = headers
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .map(str::trim)
                        .and_then(|value| value.parse::<usize>().ok())
                })
                .unwrap_or(0);
            if bytes.len() >= header_end + 4 + length {
                break;
            }
        }
    }
    let request = String::from_utf8_lossy(&bytes).into_owned();
    requests.record(request);
    logs.record(format!("provider request bytes={}", bytes.len()));
    let body = bytes
        .windows(4)
        .position(|part| part == b"\r\n\r\n")
        .map(|position| &bytes[position + 4..])
        .unwrap_or_default();
    let inputs = serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|body| body["input"].as_array().cloned())
        .unwrap_or_else(|| vec![Value::String(String::new())]);
    let reply = replies
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or(EmbeddingReply::Embeddings);
    if let EmbeddingReply::Hold(release) = &reply {
        let (ready, wake) = &**release;
        let _ = wake
            .wait_timeout_while(ready.lock().unwrap(), Duration::from_secs(5), |ready| {
                !*ready
            })
            .unwrap();
    }
    let _ = match reply {
        EmbeddingReply::Unavailable => write_response(
            &mut stream,
            "503 Service Unavailable",
            "{\"error\":\"unavailable\"}",
        ),
        EmbeddingReply::Malformed => write_response(&mut stream, "200 OK", "not-json"),
        EmbeddingReply::DimensionMismatch => write_response(
            &mut stream,
            "200 OK",
            "{\"data\":[{\"index\":0,\"embedding\":[1.0,0.0]}]}",
        ),
        EmbeddingReply::Embeddings | EmbeddingReply::Hold(_) => {
            let data: Vec<_> = inputs
                .iter()
                .enumerate()
                .map(|(index, input)| {
                    json!({"index":index,"embedding":fixture_embedding(input.as_str().unwrap_or_default())})
                })
                .collect();
            let body = json!({"data":data,"model":"fixture","sentinel":sentinel}).to_string();
            write_response(&mut stream, "200 OK", &body)
        }
    };
    logs.record("provider response complete".to_owned());
}

fn fixture_embedding(input: &str) -> [f64; 3] {
    if input.contains("alpha") || input.contains("src") {
        [1.0, 0.0, 0.0]
    } else if input.contains("watcher") || input.contains("delete") {
        [0.0, 1.0, 0.0]
    } else {
        [0.0, 0.0, 1.0]
    }
}

fn write_response(stream: &mut TcpStream, status: &str, body: &str) -> std::io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}
