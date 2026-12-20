mod support;

use serde_json::{Value, json};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;
use support::{
    FixtureProcess, assert_frame_matches, assert_frame_sequence_matches,
    assert_private_values_absent_from_all_frames, expected_ack, expected_host_call,
    expected_observation, file_changed, host_call_failed_error, host_read_ok, initialize, observe,
    shutdown,
};

const FIXTURE_CONTENT: &str = "fixture-content";
const SENSITIVE_HOST_PAYLOAD: &str = "t010-private-host-error:/workspace/secret.txt";
const PARALLEL_SIDECARS: usize = 20;
const LATE_FRAME_WINDOW: Duration = Duration::from_millis(150);

#[derive(Debug, Default, PartialEq, Eq)]
struct ParallelAggregate {
    started: usize,
    completed: usize,
    deadlocks: usize,
    timeouts: usize,
    wrong_ids: usize,
    duplicates: usize,
    late_frames: usize,
    unreaped_children: usize,
}

#[derive(Debug, Default)]
struct WorkerOutcome {
    _worker: usize,
    aggregate: ParallelAggregate,
    diagnostic: Option<&'static str>,
}

#[test]
fn inbound_request_is_preserved_while_waiting_for_host_call_reply() {
    let mut process = FixtureProcess::spawn();
    let host_call = expected_host_call();
    let initialized = expected_initialized(1);
    let observation = expected_observation(2, false);
    let shutdown_ack = expected_ack(3);

    process.send(&initialize(1));
    assert_frame_matches(
        &process.recv(),
        &host_call,
        "fixture must request the strict HostCall before queued traffic",
    );
    process.send(&observe(2, json!({})));
    process.send(&host_read_ok(FIXTURE_CONTENT));

    assert_frame_matches(
        &process.recv(),
        &initialized,
        "initialize response must follow the matching HostCall reply",
    );
    assert_frame_matches(
        &process.recv(),
        &observation,
        "queued invoke response must follow initialization",
    );
    process.send(&shutdown(3));
    assert_frame_matches(
        &process.recv(),
        &shutdown_ack,
        "shutdown acknowledgement must use the shutdown request ID",
    );
    process.assert_no_frame(LATE_FRAME_WINDOW);

    let output = process.finish();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_frame_sequence_matches(
        &output.frames,
        &[host_call, initialized, observation, shutdown_ack],
        "fixture must emit the expected HostCall and response sequence exactly once",
    );
}

#[test]
fn multiple_inbound_requests_replay_fifo_exactly_once() {
    let mut process = FixtureProcess::spawn();
    let expected_frames = [
        expected_host_call(),
        expected_initialized(1),
        expected_observation(2, false),
        expected_observation(3, false),
        expected_ack(4),
        expected_observation(5, true),
        expected_ack(6),
    ];

    process.send(&initialize(1));
    assert_frame_matches(
        &process.recv(),
        &expected_frames[0],
        "fixture must request the strict HostCall before queued traffic",
    );
    process.send(&observe(2, json!({})));
    process.send(&observe(3, json!({})));
    process.send(&file_changed(4));
    process.send(&host_read_ok(FIXTURE_CONTENT));

    for frame in &expected_frames[1..5] {
        assert_frame_matches(
            &process.recv(),
            frame,
            "queued requests must replay in FIFO order after initialization",
        );
    }
    process.send(&observe(5, json!({})));
    assert_frame_matches(
        &process.recv(),
        &expected_frames[5],
        "event delivery must be observed exactly once by the next invocation",
    );
    process.send(&shutdown(6));
    assert_frame_matches(
        &process.recv(),
        &expected_frames[6],
        "shutdown acknowledgement must use the shutdown request ID",
    );
    process.assert_no_frame(LATE_FRAME_WINDOW);

    let output = process.finish();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_frame_sequence_matches(
        &output.frames,
        &expected_frames,
        "fixture must replay every queued request exactly once",
    );
    assert_eq!(
        output.frames[5].pointer("/result/data/event_count"),
        Some(&json!(1)),
        "event count must be exactly one after one delivered event",
    );
}

#[test]
fn invalid_requests_replay_in_order_after_the_host_call_reply() {
    let mut process = FixtureProcess::spawn();
    process.send(&initialize(1));
    assert_eq!(process.recv(), expected_host_call());

    process.send(&json!({"jsonrpc": "2.0", "id": 2}));
    process.send(&observe("queued-observe", json!({})));
    process.send(&json!([]));
    process.send(&host_read_ok(FIXTURE_CONTENT));

    let replay = [
        expected_initialized(1),
        json!({"jsonrpc":"2.0","id":2,"error":{"code":-32600,"message":"Invalid Request"}}),
        expected_observation("queued-observe", false),
        json!({"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"Invalid Request"}}),
    ];
    for frame in &replay {
        assert_eq!(process.recv(), *frame);
    }
    process.send(&shutdown(4));
    assert_eq!(process.recv(), expected_ack(4));
    let output = process.finish();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_eq!(output.frames.len(), replay.len() + 2);
}

#[test]
fn shutdown_is_preserved_while_a_host_call_is_pending() {
    let mut process = FixtureProcess::spawn();
    let expected_frames = [
        expected_host_call(),
        expected_initialized(1),
        expected_ack(2),
    ];

    process.send(&initialize(1));
    assert_frame_matches(
        &process.recv(),
        &expected_frames[0],
        "fixture must request the strict HostCall before queued shutdown",
    );
    process.send(&shutdown(2));
    process.send(&host_read_ok(FIXTURE_CONTENT));

    assert_frame_matches(
        &process.recv(),
        &expected_frames[1],
        "initialized response must precede the queued shutdown acknowledgement",
    );
    assert_frame_matches(
        &process.recv(),
        &expected_frames[2],
        "shutdown acknowledgement must follow initialization",
    );
    process.assert_no_frame(LATE_FRAME_WINDOW);
    let output = process.finish();

    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_frame_sequence_matches(
        &output.frames,
        &expected_frames,
        "fixture must emit initialization and shutdown responses exactly once",
    );
}

#[test]
fn host_call_failure_does_not_expose_sensitive_payload() {
    let mut process = FixtureProcess::spawn();
    let raw_error = json!({
        "code": -32_001,
        "message": SENSITIVE_HOST_PAYLOAD,
        "data": {"detail": SENSITIVE_HOST_PAYLOAD}
    });
    let host_reply = json!({
        "jsonrpc": "2.0",
        "id": 10_000,
        "error": raw_error
    });
    let public_error = host_call_failed_error();

    process.send(&initialize(1));
    assert_frame_matches(
        &process.recv(),
        &expected_host_call(),
        "fixture must request the strict HostCall before receiving its failure reply",
    );
    process.send(&host_reply);
    assert_frame_matches(
        &process.recv(),
        &public_error,
        "HostCall failure must produce the public initialize error",
    );
    process.send(&shutdown(2));
    assert_frame_matches(
        &process.recv(),
        &expected_ack(2),
        "shutdown acknowledgement must use the shutdown request ID",
    );
    process.assert_no_frame(LATE_FRAME_WINDOW);
    let output = process.finish();

    assert!(output.status.success());
    assert_frame_sequence_matches(
        &output.frames,
        &[expected_host_call(), public_error, expected_ack(2)],
        "HostCall failure must emit only the public protocol frames",
    );
    assert_private_values_absent_from_all_frames(
        &output,
        &[
            json!(SENSITIVE_HOST_PAYLOAD),
            host_reply["error"].clone(),
            json!(FIXTURE_CONTENT),
        ],
    );
    let serialized_error = host_reply["error"].to_string();
    for private_value in [
        SENSITIVE_HOST_PAYLOAD,
        serialized_error.as_str(),
        FIXTURE_CONTENT,
    ] {
        assert!(
            !output.stderr.contains(private_value),
            "fixture stderr leaked a private input"
        );
    }
}

#[test]
fn notification_acknowledgement_preserves_unrelated_frames_fifo() {
    let mut process = FixtureProcess::spawn();
    process.send(&initialize(1));
    assert_eq!(process.recv(), expected_host_call());
    process.send(&host_read_ok(FIXTURE_CONTENT));
    assert_eq!(process.recv(), expected_initialized(1));

    let colliding_id = 10_001;
    let uri = "tower://workspace/src/lib.rs";
    process.send(&observe(
        colliding_id,
        json!({"notify_resource_updated": uri}),
    ));
    assert_eq!(
        process.recv(),
        json!({
            "jsonrpc":"2.0",
            "id":colliding_id,
            "method":"notify/resourceUpdated",
            "params":{"type":"NotifyResourceUpdated","uri":uri}
        })
    );

    process.send(&observe(colliding_id, json!({})));
    process.send(&shutdown(3));
    process.send(&json!({"jsonrpc":"2.0","id":colliding_id,"result":true}));

    assert_eq!(
        process.recv(),
        json!({
            "jsonrpc":"2.0",
            "id":colliding_id,
            "result":{"type":"ToolResult","data":{"notified":uri}}
        })
    );
    assert_eq!(process.recv(), expected_observation(colliding_id, false));
    assert_eq!(process.recv(), expected_ack(3));
    process.assert_no_frame(LATE_FRAME_WINDOW);

    let output = process.finish();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert_eq!(output.frames.len(), 6);
}

#[test]
fn inbound_request_is_preserved_across_20_parallel_sidecars() {
    let barrier = Arc::new(Barrier::new(PARALLEL_SIDECARS + 1));
    let workers: Vec<_> = (0..PARALLEL_SIDECARS)
        .map(|worker| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                run_parallel_worker(worker)
            })
        })
        .collect();

    barrier.wait();
    let outcomes: Vec<_> = workers
        .into_iter()
        .map(|worker| {
            worker
                .join()
                .expect("parallel worker must return a typed result")
        })
        .collect();
    let aggregate = outcomes
        .iter()
        .fold(ParallelAggregate::default(), |mut aggregate, outcome| {
            aggregate.started += outcome.aggregate.started;
            aggregate.completed += outcome.aggregate.completed;
            aggregate.deadlocks += outcome.aggregate.deadlocks;
            aggregate.timeouts += outcome.aggregate.timeouts;
            aggregate.wrong_ids += outcome.aggregate.wrong_ids;
            aggregate.duplicates += outcome.aggregate.duplicates;
            aggregate.late_frames += outcome.aggregate.late_frames;
            aggregate.unreaped_children += outcome.aggregate.unreaped_children;
            aggregate
        });

    assert_eq!(
        aggregate,
        ParallelAggregate {
            started: 20,
            completed: 20,
            deadlocks: 0,
            timeouts: 0,
            wrong_ids: 0,
            duplicates: 0,
            late_frames: 0,
            unreaped_children: 0,
        },
        "parallel sidecar outcomes: {outcomes:#?}"
    );
}

fn run_parallel_worker(worker: usize) -> WorkerOutcome {
    let mut outcome = WorkerOutcome {
        _worker: worker,
        aggregate: ParallelAggregate {
            started: 1,
            ..ParallelAggregate::default()
        },
        diagnostic: None,
    };
    let result = catch_unwind(AssertUnwindSafe(|| run_parallel_protocol(&mut outcome)));
    if result.is_err() {
        outcome.aggregate.deadlocks += 1;
        outcome.diagnostic = Some("worker panicked before completing bounded protocol evidence");
    }
    outcome
}

fn run_parallel_protocol(outcome: &mut WorkerOutcome) {
    let mut process = FixtureProcess::spawn();
    let expected = [
        expected_host_call(),
        expected_initialized(1),
        expected_observation(2, false),
        expected_ack(3),
    ];
    let mut seen = Vec::with_capacity(expected.len());

    process.send(&initialize(1));
    let Some(host_call) = receive_worker_frame(&process, outcome) else {
        return;
    };
    verify_worker_frame(host_call, &expected[0], &mut seen, outcome);

    process.send(&observe(2, json!({})));
    process.send(&host_read_ok(FIXTURE_CONTENT));
    for frame in &expected[1..3] {
        let Some(actual) = receive_worker_frame(&process, outcome) else {
            return;
        };
        verify_worker_frame(actual, frame, &mut seen, outcome);
    }

    process.send(&shutdown(3));
    let Some(shutdown_ack) = receive_worker_frame(&process, outcome) else {
        return;
    };
    verify_worker_frame(shutdown_ack, &expected[3], &mut seen, outcome);

    if catch_unwind(AssertUnwindSafe(|| {
        process.assert_no_frame(LATE_FRAME_WINDOW)
    }))
    .is_err()
    {
        outcome.diagnostic = Some("fixture emitted a frame after shutdown acknowledgement");
    }

    match catch_unwind(AssertUnwindSafe(|| process.finish())) {
        Ok(output) if output.status.success() && output.stderr.is_empty() => {
            validate_worker_output(&output.frames, &expected, outcome);
            outcome.aggregate.completed = 1;
        }
        Ok(_) | Err(_) => {
            outcome.aggregate.unreaped_children += 1;
            outcome.diagnostic = Some("fixture did not exit cleanly before the child-exit bound");
        }
    }
}

fn validate_worker_output(frames: &[Value], expected: &[Value], outcome: &mut WorkerOutcome) {
    for (index, frame) in frames.iter().enumerate() {
        let Some(expected_frame) = expected.get(index) else {
            outcome.aggregate.late_frames += 1;
            if frames[..index].contains(frame) {
                outcome.aggregate.duplicates += 1;
                outcome.diagnostic =
                    Some("fixture emitted a duplicate protocol frame after completion");
            } else {
                outcome.diagnostic =
                    Some("fixture emitted an unexpected protocol frame after completion");
            }
            continue;
        };

        if frame != expected_frame {
            outcome.aggregate.wrong_ids += 1;
            outcome.diagnostic =
                Some("fixture response ID or wire payload violated protocol order");
        }
    }

    if frames.len() < expected.len() {
        outcome.aggregate.wrong_ids += expected.len() - frames.len();
        outcome.diagnostic = Some("fixture exited before emitting every required protocol frame");
    }
}

fn receive_worker_frame(process: &FixtureProcess, outcome: &mut WorkerOutcome) -> Option<Value> {
    match catch_unwind(AssertUnwindSafe(|| process.recv())) {
        Ok(frame) => Some(frame),
        Err(_) => {
            outcome.aggregate.timeouts += 1;
            outcome.diagnostic = Some("fixture did not emit the next frame before the frame bound");
            None
        }
    }
}

fn verify_worker_frame(
    actual: Value,
    expected: &Value,
    seen: &mut Vec<Value>,
    outcome: &mut WorkerOutcome,
) {
    if seen.contains(&actual) {
        outcome.aggregate.duplicates += 1;
        outcome.diagnostic = Some("fixture emitted a duplicate protocol frame");
    }
    if actual != *expected {
        outcome.aggregate.wrong_ids += 1;
        outcome.diagnostic = Some("fixture response ID or wire payload violated protocol order");
    }
    seen.push(actual);
}

fn expected_initialized(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "type": "Initialized",
            "data": {
                "tools": [{
                    "name": "observe",
                    "description": "Return deterministic SDK fixture lifecycle observations.",
                    "schema_json": "{\"type\":\"object\",\"properties\":{},\"additionalProperties\":false}"
                }],
                "events": ["event/fileChanged"],
                "capabilities": ["read_file"]
            }
        }
    })
}
