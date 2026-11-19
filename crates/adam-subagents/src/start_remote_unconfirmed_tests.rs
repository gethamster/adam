//! B0 owner controls reuse the actual authored-start fixture, not just its HTTP parser.
use super::*;
use crate::child_binding::{NamedUnconfirmedStart, StartState};
use crate::remote_dispatch::{
    RemoteCreateReportedContract as Reported, RemoteCreateRequestContract as Requested,
    RemoteCreateUnconfirmedReason as Reason,
};

fn reserved_operation(result: &AgentInvocationDispatchResult) -> String {
    let handles = read_agent_handles(state(result).state.as_ref());
    let [AgentHandle::Reserved { operation_id, .. }] = handles.as_slice() else {
        panic!("an unconfirmed create must retain only its reservation: {handles:?}");
    };
    operation_id.clone()
}

async fn named_outcome(bindings: &ChildBindingLog, operation: &str) -> NamedUnconfirmedStart {
    let StartState::Unconfirmed(outcome) = bindings.start_state(operation).await.unwrap() else {
        panic!("expected a distinct named-unconfirmed outcome");
    };
    assert_eq!(outcome.child_session_id, "known-child");
    assert_eq!(outcome.requested_contract, Requested::NativeUnversioned);
    assert!(
        bindings.started(operation, "known-child").await.is_err(),
        "a future caller cannot promote a recorded unconfirmed child"
    );
    assert!(bindings.request_start(operation).await.is_err());
    outcome
}

#[tokio::test]
async fn versioned_and_malformed_successes_remain_named_unconfirmed_through_the_owner() {
    let cases = [
        (
            json!(3.0),
            Reported::Version { version: 3 },
            Reason::UnimplementedContract,
        ),
        (
            json!(2),
            Reported::Version { version: 2 },
            Reason::UnimplementedContract,
        ),
        (
            json!(3),
            Reported::Version { version: 3 },
            Reason::UnimplementedContract,
        ),
        (
            json!(1),
            Reported::Version { version: 1 },
            Reason::UnimplementedContract,
        ),
        (
            json!(99),
            Reported::Version { version: 99 },
            Reason::UnimplementedContract,
        ),
        (
            json!(-1),
            Reported::Version { version: -1 },
            Reason::UnimplementedContract,
        ),
        (json!(2.5), Reported::Malformed, Reason::MalformedContract),
        (json!("3"), Reported::Malformed, Reason::MalformedContract),
        (json!(true), Reported::Malformed, Reason::MalformedContract),
        (json!(null), Reported::Malformed, Reason::MalformedContract),
        (
            json!({"token":"response-private-canary"}),
            Reported::Malformed,
            Reason::MalformedContract,
        ),
        (
            json!(9_007_199_254_740_992u64),
            Reported::Malformed,
            Reason::MalformedContract,
        ),
    ];
    for (reported, expected, reason) in cases {
        let engine = engine(Arc::new(MemoryStore::new()));
        let run = engine
            .start("static-parent", json!(null), StartOptions::default())
            .await
            .unwrap();
        let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
        let credentials = Arc::new(AtomicUsize::new(0));
        let bundle = bundle(credentials.clone()).await;
        let http = FakeRemoteHttp::constant(
            200,
            json!({
                "ok":true,"sessionId":"known-child","deliveryId":"admission-1",
                "protocolVersion":reported,"token":"response-private-canary",
            })
            .to_string(),
        );
        let first = dispatch_with_confirmation(
            &bundle,
            &bindings,
            fresh(run.run_id()),
            &http,
            "turn-1",
            true,
        )
        .await;
        assert!(
            matches!(first, AgentInvocationDispatchResult::Failed { .. }),
            "unusable accepted work must never reach Called or Confirm"
        );
        let operation = reserved_operation(&first);
        let outcome = named_outcome(&bindings, &operation).await;
        assert_eq!(outcome.reported_contract, expected);
        assert_eq!(outcome.reason, reason);
        let chunks = engine
            .writable(run.run_id(), Some(NAMESPACE))
            .read_chunks(0, 16)
            .await
            .unwrap();
        let private = chunks
            .chunks
            .iter()
            .map(|bytes| String::from_utf8_lossy(bytes))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(!private.contains("response-private-canary"));
        assert!(!private.contains("x-fixture"));
        if let AgentInvocationDispatchResult::Failed { result, .. } = &first {
            let output = result.output.to_string();
            assert!(!output.contains("response-private-canary"));
            assert!(!output.contains("known-child"));
        }
        // Even losing the owner's entire return and changing ambient turn must recover the
        // original operation. A now-usable-looking peer reply cannot auto-promote the record.
        let now_native = FakeRemoteHttp::constant(
            200,
            json!({"ok":true,"sessionId":"other-child","status":"accepted"}).to_string(),
        );
        let retry = dispatch(
            &bundle,
            &bindings,
            fresh(run.run_id()),
            &now_native,
            "turn-2",
        )
        .await;
        assert!(matches!(
            retry,
            AgentInvocationDispatchResult::Failed { .. }
        ));
        assert_eq!(reserved_operation(&retry), operation);
        assert_eq!(named_outcome(&bindings, &operation).await, outcome);
        assert_eq!(http.requests().len(), 1);
        assert!(now_native.requests().is_empty());
        assert_eq!(credentials.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn malformed_receipt_retains_named_absent_contract_without_a_normal_child() {
    let engine = engine(Arc::new(MemoryStore::new()));
    let run = engine
        .start("static-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials.clone()).await;
    let http = FakeRemoteHttp::constant(
        200,
        json!({"ok":true,"sessionId":"known-child","deliveryId":""}).to_string(),
    );
    let first = dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1").await;
    let outcome = named_outcome(&bindings, &reserved_operation(&first)).await;
    assert_eq!(outcome.reported_contract, Reported::Absent);
    assert_eq!(outcome.reason, Reason::InvalidResponse);
    let retry = dispatch(&bundle, &bindings, state(&first), &http, "turn-2").await;
    assert!(matches!(
        retry,
        AgentInvocationDispatchResult::Failed { .. }
    ));
    assert_eq!(http.requests().len(), 1);
    assert_eq!(credentials.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unsafe_or_overflow_child_identity_retains_requested_without_storing_peer_values() {
    for child in [
        "unsafe\nresponse-private-canary".to_string(),
        "x".repeat(1025),
        "😀".repeat(129),
    ] {
        let engine = engine(Arc::new(MemoryStore::new()));
        let run = engine
            .start("static-parent", json!(null), StartOptions::default())
            .await
            .unwrap();
        let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
        let credentials = Arc::new(AtomicUsize::new(0));
        let bundle = bundle(credentials.clone()).await;
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok":true,"sessionId":child,"status":"accepted","protocolVersion":3})
                .to_string(),
        );
        let first = dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1").await;
        let operation = reserved_operation(&first);
        assert_eq!(
            bindings.start_state(&operation).await.unwrap(),
            StartState::Requested
        );
        let retry = dispatch(&bundle, &bindings, state(&first), &http, "turn-2").await;
        assert_eq!(reserved_operation(&retry), operation);
        assert_eq!(http.requests().len(), 1);
        assert_eq!(credentials.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn named_outcome_before_and_after_commit_faults_are_sticky_across_sqlite_reopen() {
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("named-outcome.sqlite");
        let credentials = Arc::new(AtomicUsize::new(0));
        let bundle = bundle(credentials.clone()).await;
        let http = FakeRemoteHttp::constant(
            200,
            json!({"ok":true,"sessionId":"known-child","status":"accepted","protocolVersion":3})
                .to_string(),
        );
        let (parent, operation) = {
            let store = Arc::new(SqliteStore::open(&database).await.unwrap());
            let chaos = Arc::new(
                ChaosStore::new(store, usize::MAX, mode).with_stream_write_failure(NAMESPACE, 3),
            );
            let engine = engine(chaos.clone());
            let run = engine
                .start("static-parent", json!(null), StartOptions::default())
                .await
                .unwrap();
            let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
            let first = dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1").await;
            let operation = reserved_operation(&first);
            match mode {
                ChaosMode::BeforeCommit => assert_eq!(
                    bindings.start_state(&operation).await.unwrap(),
                    StartState::Requested
                ),
                ChaosMode::AfterCommit => {
                    named_outcome(&bindings, &operation).await;
                }
            }
            assert_eq!(chaos.failures(), 1);
            chaos.disarm();
            let warm = dispatch(&bundle, &bindings, state(&first), &http, "turn-2").await;
            assert_eq!(reserved_operation(&warm), operation);
            (run.run_id().to_string(), operation)
        };
        let engine = engine(Arc::new(SqliteStore::open(&database).await.unwrap()));
        let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
        let cold = dispatch(&bundle, &bindings, fresh(&parent), &http, "turn-3").await;
        assert_eq!(reserved_operation(&cold), operation);
        if matches!(mode, ChaosMode::AfterCommit) {
            named_outcome(&bindings, &operation).await;
        }
        assert_eq!(http.requests().len(), 1);
        assert_eq!(credentials.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn overlapping_unusable_successes_keep_one_named_outcome_and_one_physical_create() {
    let directory = tempfile::tempdir().unwrap();
    let engine = engine(Arc::new(
        SqliteStore::open(&directory.path().join("overlap.sqlite"))
            .await
            .unwrap(),
    ));
    let run = engine
        .start("static-parent", json!(null), StartOptions::default())
        .await
        .unwrap();
    let bindings = ChildBindingLog::for_parent(&engine, run.run_id()).unwrap();
    let credentials = Arc::new(AtomicUsize::new(0));
    let bundle = bundle(credentials.clone()).await;
    let http = FakeRemoteHttp::constant(
        200,
        json!({"ok":true,"sessionId":"known-child","status":"accepted","protocolVersion":2})
            .to_string(),
    );
    let (first, second) = tokio::join!(
        dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1"),
        dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-1"),
    );
    let operation = reserved_operation(&first);
    assert_eq!(reserved_operation(&second), operation);
    named_outcome(&bindings, &operation).await;
    let resolved = credentials.load(Ordering::SeqCst);
    let retry = dispatch(&bundle, &bindings, fresh(run.run_id()), &http, "turn-2").await;
    assert_eq!(reserved_operation(&retry), operation);
    assert_eq!(http.requests().len(), 1);
    assert_eq!(credentials.load(Ordering::SeqCst), resolved);
}
