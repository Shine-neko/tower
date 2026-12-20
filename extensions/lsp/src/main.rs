#![forbid(unsafe_code)]

use lsp_extension::LspPlugin;

fn main() {
    if extension_sdk::run(LspPlugin::default()).is_err() {
        eprintln!("lsp extension failed");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::path::PathBuf;
    use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

    struct LspExtensionProcess {
        child: Child,
        stdin: ChildStdin,
        stdout: BufReader<ChildStdout>,
    }

    impl LspExtensionProcess {
        fn spawn() -> Self {
            let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
            let workspace_root = manifest_dir
                .parent()
                .and_then(std::path::Path::parent)
                .expect("lsp extension must reside below the workspace root");
            let binary = workspace_root
                .join("target")
                .join("debug")
                .join("lsp_extension");
            let mut child = Command::new(&binary)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap_or_else(|error| panic!("failed to launch {}: {error}", binary.display()));
            let stdin = child.stdin.take().expect("child stdin must be piped");
            let stdout = child.stdout.take().expect("child stdout must be piped");

            Self {
                child,
                stdin,
                stdout: BufReader::new(stdout),
            }
        }

        fn exchange(&mut self, request: serde_json::Value) -> serde_json::Value {
            writeln!(self.stdin, "{request}").expect("initialize request must be writable");
            self.stdin.flush().expect("initialize request must flush");
            let mut response = String::new();
            self.stdout
                .read_line(&mut response)
                .expect("initialize response must be readable");
            serde_json::from_str(&response).expect("initialize response must be JSON")
        }
    }

    impl Drop for LspExtensionProcess {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    #[test]
    fn initialize_rejects_invalid_diagnostics_timeout_before_session_construction() {
        let mut extension = LspExtensionProcess::spawn();
        let invalid = [
            serde_json::json!({"servers": {}, "idle_timeout_secs": null, "diagnostics_timeout_secs": 0}),
            serde_json::json!({"servers": {}, "idle_timeout_secs": null, "diagnostics_timeout_secs": -1}),
            serde_json::json!({"servers": {}, "idle_timeout_secs": null, "diagnostics_timeout_secs": 1.5}),
            serde_json::json!({"servers": {}, "idle_timeout_secs": null, "diagnostics_timeout_secs": "2"}),
        ];

        for (id, payload) in (1_u64..).zip(invalid) {
            assert_eq!(
                extension.exchange(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "initialize",
                    "params": {
                        "protocol_version": extension_protocol::PROTOCOL_VERSION,
                        "client_info": "lsp-unit-test/0.1.0",
                        "extension_config": payload,
                    },
                })),
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "error": {
                        "code": -32602,
                        "message": "invalid LSP initialization configuration",
                        "data": {
                            "kind": "invalid_lsp_initialize_config",
                            "reason": "invalid_configuration",
                        },
                    },
                }),
            );
            assert_eq!(
                extension.exchange(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 100 + id,
                    "method": "invokeTool",
                    "params": {"name": "diagnostics", "params": {"path": "src/lib.rs"}},
                })),
                serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": 100 + id,
                    "error": {
                        "code": -32000,
                        "message": "language server operation failed",
                    },
                }),
                "an invalid initialize request must not install a session pool",
            );
        }
    }
}
