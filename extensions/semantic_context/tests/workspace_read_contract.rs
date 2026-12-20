use std::{
    collections::BTreeMap,
    future::Future,
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use extension_protocol::{HostCall, WorkspaceReadFailure, WorkspaceReadResult};
use semantic_context_extension::{
    WorkspacePath, WorkspaceReadError, WorkspaceReadPort,
    adapters::workspace::{HostCallWorkspaceReadAdapter, InMemoryWorkspaceReader},
};
use serde_json::Value;

const VALID_PATH: &str = "src/lib.RS";
const INVALID_UTF8_PATH: &str = "src/invalid.rs";
const NUL_PATH: &str = "src/nul.rs";
const IO_PATH: &str = "src/io.rs";
const ESCAPE_PATH: &str = "src/link.rs";

async fn verify_workspace_read_contract(reader: &dyn WorkspaceReadPort) {
    let files = reader.list_files().await.expect("list supported files");
    assert!(files.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(files.iter().any(|path| path.as_str() == VALID_PATH));

    let valid = path(VALID_PATH);
    let document = reader.read_file(&valid).await.expect("read valid UTF-8");
    assert_eq!(document.path, valid);
    assert_eq!(document.source, "fn main() {}\n");
    assert_eq!(document.language, "rust");

    assert_eq!(
        reader.read_file(&path("src/missing.rs")).await,
        Err(WorkspaceReadError::NotFound)
    );
    assert_eq!(
        reader.read_file(&path("src/image.bin")).await,
        Err(WorkspaceReadError::UnsupportedFileType)
    );
    assert_eq!(
        reader.read_file(&path(INVALID_UTF8_PATH)).await,
        Err(WorkspaceReadError::InvalidUtf8)
    );
    assert_eq!(
        reader.read_file(&path(NUL_PATH)).await,
        Err(WorkspaceReadError::UnsupportedFileType)
    );
    assert_eq!(
        reader.read_file(&path(IO_PATH)).await,
        Err(WorkspaceReadError::HostUnavailable)
    );
    let public_message = WorkspaceReadError::HostUnavailable.public_message();
    for private in ["legacy read failed", IO_PATH, "private source sentinel"] {
        assert!(!public_message.contains(private));
    }
    assert_eq!(
        reader.read_file(&path(ESCAPE_PATH)).await,
        Err(WorkspaceReadError::InvalidPath)
    );

    let oversized = reader
        .read_file(&path("src/oversized.txt"))
        .await
        .expect("workspace readers do not impose the chunking size limit");
    assert_eq!(oversized.source.len(), 2_000_000);

    for invalid in [
        "",
        "/absolute.rs",
        "src/../escape.rs",
        "src//main.rs",
        "C:",
        "C:secret.rs",
        "C:/secret.rs",
        "z:secret.rs",
    ] {
        assert_eq!(
            WorkspacePath::new(invalid.to_owned()),
            Err(semantic_context_extension::SemanticDomainError::InvalidWorkspacePath)
        );
    }
}

fn memory_reader() -> InMemoryWorkspaceReader {
    InMemoryWorkspaceReader::new()
        .with_file(VALID_PATH, b"fn main() {}\n".to_vec())
        .with_file(INVALID_UTF8_PATH, vec![0xff])
        .with_file(NUL_PATH, b"hello\0world".to_vec())
        .with_failure(IO_PATH, WorkspaceReadFailure::HostUnavailable)
        .with_failure(ESCAPE_PATH, WorkspaceReadFailure::InvalidPath)
        .with_file("src/oversized.txt", vec![b'x'; 2_000_000])
        .with_file("src/image.bin", b"ignored".to_vec())
}

fn host_reader() -> (
    HostCallWorkspaceReadAdapter,
    Arc<std::sync::Mutex<Vec<HostCall>>>,
) {
    let files = memory_reader_files();
    let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = Arc::clone(&calls);
    let transport = move |method: &str, params: Value| {
        let call: HostCall = serde_json::from_value(params).map_err(|_| "malformed HostCall")?;
        recorded
            .lock()
            .map_err(|_| "call log poisoned")?
            .push(call.clone());
        match (method, call) {
            ("workspace/listFiles", HostCall::ListFiles) => {
                serde_json::to_value(files.keys().collect::<Vec<_>>()).map_err(|_| "serialize list")
            }
            (
                "workspace/readFile",
                HostCall::ReadFile {
                    path,
                    strict: Some(true),
                },
            ) => {
                let result = match files
                    .get(&path)
                    .cloned()
                    .unwrap_or(Err(WorkspaceReadFailure::NotFound))
                {
                    Ok(bytes) => match String::from_utf8(bytes) {
                        Ok(content) => WorkspaceReadResult::Ok { content },
                        Err(_) => WorkspaceReadResult::Error {
                            kind: WorkspaceReadFailure::InvalidUtf8,
                        },
                    },
                    Err(kind) => WorkspaceReadResult::Error { kind },
                };
                serde_json::to_value(result).map_err(|_| "serialize read result")
            }
            _ => Err("unexpected public workspace HostCall"),
        }
        .map_err(str::to_owned)
    };
    (
        HostCallWorkspaceReadAdapter::new(Arc::new(transport)),
        calls,
    )
}

fn memory_reader_files() -> BTreeMap<String, Result<Vec<u8>, WorkspaceReadFailure>> {
    BTreeMap::from([
        (VALID_PATH.to_owned(), Ok(b"fn main() {}\n".to_vec())),
        (INVALID_UTF8_PATH.to_owned(), Ok(vec![0xff])),
        (NUL_PATH.to_owned(), Ok(b"hello\0world".to_vec())),
        (
            IO_PATH.to_owned(),
            Err(WorkspaceReadFailure::HostUnavailable),
        ),
        (
            ESCAPE_PATH.to_owned(),
            Err(WorkspaceReadFailure::InvalidPath),
        ),
        ("src/oversized.txt".to_owned(), Ok(vec![b'x'; 2_000_000])),
        ("src/image.bin".to_owned(), Ok(b"ignored".to_vec())),
    ])
}

#[test]
fn in_memory_workspace_reader_satisfies_shared_contract() {
    block_on(verify_workspace_read_contract(&memory_reader()));
}

#[test]
fn host_call_workspace_reader_satisfies_shared_contract() {
    let (reader, calls) = host_reader();
    block_on(verify_workspace_read_contract(&reader));
    assert!(calls.lock().unwrap().iter().any(|call| matches!(
        call,
        HostCall::ReadFile {
            path,
            strict: Some(true)
        } if path == ESCAPE_PATH
    )));
}

fn path(value: &str) -> WorkspacePath {
    WorkspacePath::new(value.to_owned()).unwrap()
}

fn block_on<T>(future: impl Future<Output = T>) -> T {
    let waker = Waker::noop();
    let mut context = Context::from_waker(waker);
    let mut future = pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}
