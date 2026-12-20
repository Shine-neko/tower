mod support;

use extension_protocol::envelope::JsonRpcResponse;
use extension_protocol::{Capability, ExtensionManifest, Response};
use serde_json::{Value, json};
use std::time::Duration;
use support::{
    FixtureProcess, assert_no_initialized_frame, assert_private_values_absent,
    assert_private_values_absent_from_all_frames, expected_ack, expected_host_call,
    host_call_failed_error, host_read_ok, initialize, shutdown,
};

const FIXTURE_CONTENT: &str = "fixture-content";
const SENSITIVE_HOST_PAYLOAD: &str = "sensitive-host-payload:/workspace/private.txt";
const FIXTURE_MANIFEST: &str = include_str!("../../../extensions/test_helper/sdk_extension.toml");

fn initialize_with_config(id: u64, config: Value) -> Value {
    let mut request = initialize(id);
    request["params"]["extension_config"] = config;
    request
}

#[test]
fn runtime_context_maps_every_typed_host_operation() {
    let mut process = FixtureProcess::spawn();
    process.send(&initialize_with_config(
        1,
        json!({"probe": "typed-host-operations"}),
    ));

    let expected_calls = [
        expected_host_call(),
        json!({"jsonrpc":"2.0","id":10001,"method":"workspace/listFiles","params":{"type":"ListFiles"}}),
        json!({"jsonrpc":"2.0","id":10002,"method":"index/get","params":{"type":"IndexGet","key":"ast/src/lib.rs"}}),
        json!({"jsonrpc":"2.0","id":10003,"method":"index/put","params":{"type":"IndexPut","key":"ast/src/lib.rs","bytes":[1,2]}}),
        json!({"jsonrpc":"2.0","id":10004,"method":"workspace/requestFormat","params":{"type":"RequestFormat","path":"src/lib.rs"}}),
        json!({"jsonrpc":"2.0","id":10005,"method":"host/log","params":{"type":"Log","level":"info","msg":"indexed"}}),
        json!({"jsonrpc":"2.0","id":10006,"method":"workspace/applyEdits","params":{"edits":[{"path":"src/lib.rs","start_byte":1,"end_byte":2,"replacement":"x"}],"dry_run":true}}),
        json!({"jsonrpc":"2.0","id":10007,"method":"agent_memory/storage/get","params":{"type":"AgentMemoryStorageGet","request":{"key":[3]}}}),
        json!({"jsonrpc":"2.0","id":10008,"method":"agent_memory/storage/scan","params":{"type":"AgentMemoryStorageScan","request":{"prefix":[4],"cursor":[5],"limit":6}}}),
        json!({"jsonrpc":"2.0","id":10009,"method":"agent_memory/storage/transact","params":{"type":"AgentMemoryStorageTransact","request":{"conditions":[],"mutations":[]}}}),
    ];
    let results = [
        json!({"status":"ok","content":FIXTURE_CONTENT}),
        json!(["src/lib.rs"]),
        json!([7, 8]),
        json!(true),
        json!("accepted"),
        json!(true),
        json!({"files_changed":1,"per_file":[]}),
        json!({"value":[7],"generation":8}),
        json!({"entries":[],"next_cursor":[9],"generation":10}),
        json!({"type":"Committed","generation":11,"durable":true}),
    ];

    for (expected, result) in expected_calls.iter().zip(results) {
        assert_eq!(process.recv(), *expected);
        process.send(&json!({"jsonrpc":"2.0","id":expected["id"],"result":result}));
    }
    assert_eq!(process.recv()["result"]["type"], json!("Initialized"));
    process.send(&shutdown(2));
    assert_eq!(process.recv(), expected_ack(2));
    assert!(process.finish().status.success());
}

#[test]
fn runtime_context_classifies_sanitized_host_failures() {
    let cases = [
        (
            "Rejected",
            Some(
                json!({"jsonrpc":"2.0","id":10001,"error":{"code":-32001,"message":SENSITIVE_HOST_PAYLOAD,"data":{"path":"/workspace/private.txt"}}}),
            ),
        ),
        (
            "MalformedResponse",
            Some(json!({"jsonrpc":"1.0","id":10001,"result":[]})),
        ),
        (
            "InvalidResult",
            Some(json!({"jsonrpc":"2.0","id":10001,"result":{"not":"a file list"}})),
        ),
        ("Transport", None),
    ];

    for (expected, reply) in cases {
        let mut process = FixtureProcess::spawn();
        process.send(&initialize_with_config(1, json!({"classify": expected})));
        assert_eq!(process.recv(), expected_host_call());
        process.send(&host_read_ok(FIXTURE_CONTENT));
        assert_eq!(
            process.recv(),
            json!({"jsonrpc":"2.0","id":10001,"method":"workspace/listFiles","params":{"type":"ListFiles"}})
        );
        if let Some(reply) = reply {
            process.send(&reply);
            assert_eq!(process.recv()["result"]["type"], json!("Initialized"));
            process.send(&shutdown(2));
            assert_eq!(process.recv(), expected_ack(2));
        } else {
            process.close_input();
            assert_eq!(process.recv()["result"]["type"], json!("Initialized"));
        }
        let output = process.finish();
        assert!(
            output.status.success(),
            "classification case {expected} failed"
        );
        assert!(!output.stderr.contains(SENSITIVE_HOST_PAYLOAD));
        assert!(
            output
                .frames
                .iter()
                .all(|frame| !frame.to_string().contains(SENSITIVE_HOST_PAYLOAD))
        );
    }
}

#[test]
fn runtime_context_rejects_an_invalid_response_id_before_the_deadline() {
    let mut process = FixtureProcess::spawn();
    process.send(&initialize_with_config(
        1,
        json!({"classify": "MalformedResponse"}),
    ));
    assert_eq!(process.recv(), expected_host_call());
    process.send(&host_read_ok(FIXTURE_CONTENT));
    assert_eq!(
        process.recv(),
        json!({"jsonrpc":"2.0","id":10001,"method":"workspace/listFiles","params":{"type":"ListFiles"}})
    );

    process.send(&json!({"jsonrpc":"2.0","id":"not-a-numeric-id","result":[]}));

    assert_eq!(
        process.recv_with_timeout(Duration::from_secs(6))["result"]["type"],
        json!("Initialized"),
        "an invalid response ID must be delivered as HostCallError::MalformedResponse before the deadline"
    );
    process.send(&shutdown(2));
    assert_eq!(process.recv(), expected_ack(2));
    assert!(process.finish().status.success());
}

#[test]
fn lifecycle_hooks_complete_before_acknowledgement() {
    let mut process = FixtureProcess::spawn();
    process.send(&initialize_with_config(1, json!({"probe": "lifecycle"})));
    assert_eq!(process.recv(), expected_host_call());
    process.send(&host_read_ok(FIXTURE_CONTENT));
    assert_eq!(process.recv()["result"]["type"], json!("Initialized"));

    process.send(&shutdown(2));
    assert_eq!(
        process.recv(),
        json!({"jsonrpc":"2.0","id":10001,"method":"host/log","params":{"type":"Log","level":"info","msg":"shutdown-hook-complete"}})
    );
    process.assert_no_frame(Duration::from_millis(100));
    process.send(&json!({"jsonrpc":"2.0","id":10001,"result":true}));
    assert_eq!(process.recv(), expected_ack(2));
    assert!(process.finish().status.success());
}

#[test]
fn fixture_input_failure_exits_with_fixed_stderr() {
    let mut process = FixtureProcess::spawn();
    process.send_raw(&[0xff, b'\n']);
    let output = process.finish();
    assert!(!output.status.success());
    assert!(output.frames.is_empty());
    assert_eq!(output.stderr, "sdk protocol fixture failed\n");
}

#[test]
fn initialization_host_calls_complete_before_acknowledgement() {
    let manifest: ExtensionManifest =
        toml::from_str(FIXTURE_MANIFEST).expect("parse sdk fixture manifest");
    let mut process = FixtureProcess::spawn();
    let initialize_request = initialize(1);

    process.send(&initialize_request);
    assert_eq!(process.recv(), expected_host_call());
    process.send(&host_read_ok(FIXTURE_CONTENT));

    let initialized_frame = process.recv();
    let envelope: JsonRpcResponse =
        serde_json::from_value(initialized_frame).expect("parse initialize response envelope");
    assert_eq!(envelope.jsonrpc, "2.0");
    assert_eq!(envelope.id, json!(1));
    assert!(envelope.error.is_none());
    let response: Response = serde_json::from_value(
        envelope
            .result
            .expect("initialize response must contain a result"),
    )
    .expect("parse typed initialize response");
    let Response::Initialized(metadata) = response else {
        panic!("initialize must return Response::Initialized");
    };
    let expected_capabilities: Vec<Capability> = manifest
        .capabilities
        .required
        .iter()
        .map(|name| {
            serde_json::from_value(Value::String(name.clone()))
                .expect("manifest capability must use its protocol wire name")
        })
        .collect();
    assert_eq!(metadata.tools, manifest.tools);
    assert_eq!(metadata.events, manifest.events.subscribe);
    assert_eq!(metadata.capabilities, expected_capabilities);

    process.send(&shutdown(2));
    assert_eq!(process.recv(), expected_ack(2));
    let output = process.finish();

    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_private_values_absent(
        &output,
        &[
            json!(FIXTURE_CONTENT),
            host_read_ok(FIXTURE_CONTENT)["result"].clone(),
            initialize_request["params"].clone(),
        ],
    );
}

#[test]
fn initialization_host_call_failure_prevents_acknowledgement() {
    let host_error = json!({
        "jsonrpc": "2.0",
        "id": 10_000,
        "error": {
            "code": -32_001,
            "message": "workspace read rejected",
            "data": {"detail": SENSITIVE_HOST_PAYLOAD}
        }
    });
    let unexpected_result = host_read_ok("unexpected-fixture-value");

    for (reply, private_values) in [
        (
            host_error.clone(),
            vec![json!(SENSITIVE_HOST_PAYLOAD), host_error["error"].clone()],
        ),
        (
            unexpected_result.clone(),
            vec![
                json!("unexpected-fixture-value"),
                unexpected_result["result"].clone(),
            ],
        ),
    ] {
        let mut process = FixtureProcess::spawn();
        let initialize_request = initialize(1);
        process.send(&initialize_request);
        assert_eq!(process.recv(), expected_host_call());
        process.send(&reply);
        assert_eq!(process.recv(), host_call_failed_error());

        process.send(&shutdown(2));
        assert_eq!(process.recv(), expected_ack(2));
        let output = process.finish();

        assert!(output.status.success());
        assert_no_initialized_frame(&output);
        let mut forbidden = private_values;
        forbidden.push(json!(FIXTURE_CONTENT));
        forbidden.push(initialize_request["params"].clone());
        assert_private_values_absent_from_all_frames(&output, &forbidden);
        for line in output.stderr.lines() {
            assert!(!line.contains(SENSITIVE_HOST_PAYLOAD));
            assert!(!line.contains("unexpected-fixture-value"));
            assert!(!line.contains(FIXTURE_CONTENT));
        }
    }
}
