//! The same named-unconfirmed state must preserve an ordinary dynamic opening across reload.
use super::*;
use crate::remote_dispatch::{
    RemoteCreateReportedContract as Reported, RemoteCreateRequestContract as Requested,
};
use adam_workflow::SqliteStore;

fn operation(result: &AgentInvocationDispatchResult) -> String {
    let handles = read_agent_handles(session(result).state.as_ref());
    let [AgentHandle::Reserved { operation_id, .. }] = handles.as_slice() else {
        panic!("dynamic unconfirmed create must not become an addressed handle");
    };
    operation_id.clone()
}

#[tokio::test]
async fn dynamic_named_unconfirmed_contract_survives_commit_faults_and_sqlite_reload() {
    for reported in [
        json!(2),
        json!(3),
        json!(null),
        json!({"token":"response-private-canary"}),
    ] {
        for mode in [
            None,
            Some(ChaosMode::BeforeCommit),
            Some(ChaosMode::AfterCommit),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let database = directory.path().join("dynamic-unconfirmed.sqlite");
            let parent = format!(
                "dynamic-unconfirmed-{}",
                directory.path().file_name().unwrap().to_string_lossy()
            );
            let counts = Arc::new(Counts::default());
            with_bundled_compiled_artifacts(artifacts(counts.clone()), Some(&parent), async {
                let (context, bundle, config) = context(&parent).await;
                let serialized = adam_context::serialize_context(&context).unwrap();
                let http = FakeRemoteHttp::constant(
                    200,
                    json!({
                        "ok":true,"status":"accepted","sessionId":"known-dynamic-child",
                        "protocolVersion":reported,"token":"response-private-canary",
                    })
                    .to_string(),
                );
                let mint = {
                    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
                    let chaos = Arc::new(
                        ChaosStore::new(store, usize::MAX, mode.unwrap_or(ChaosMode::BeforeCommit))
                            .with_stream_write_failure(
                                PRIVATE_NAMESPACE,
                                if mode.is_some() { 3 } else { usize::MAX },
                            ),
                    );
                    let workflows = WorkflowRegistry::new();
                    workflows
                        .register_fn("native-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
                    let engine = Engine::new(chaos.clone(), workflows, Default::default());
                    engine
                        .start(
                            "native-parent",
                            json!(null),
                            StartOptions {
                                run_id: Some(parent.clone()),
                                ..Default::default()
                            },
                        )
                        .await
                        .unwrap();
                    let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
                    let first = dispatch(
                        &context,
                        &bundle,
                        &bindings,
                        &config,
                        HarnessSession {
                            continuation_token: format!("http:{parent}"),
                            session_id: parent.clone(),
                            ..Default::default()
                        },
                        &http,
                        false,
                    )
                    .await;
                    let mint = operation(&first);
                    let current = bindings.start_state(&mint).await.unwrap();
                    if matches!(mode, Some(ChaosMode::BeforeCommit)) {
                        assert_eq!(current, StartState::Requested);
                    } else {
                        let StartState::Unconfirmed(outcome) = current else {
                            panic!("named outcome");
                        };
                        assert_eq!(outcome.child_session_id, "known-dynamic-child");
                        assert_eq!(outcome.requested_contract, Requested::NativeUnversioned);
                        assert_eq!(
                            outcome.reported_contract,
                            if reported == json!(2) {
                                Reported::Version { version: 2 }
                            } else if reported == json!(3) {
                                Reported::Version { version: 3 }
                            } else {
                                Reported::Malformed
                            }
                        );
                        assert!(
                            bindings
                                .started(&mint, "known-dynamic-child")
                                .await
                                .is_err()
                        );
                    }
                    assert!(
                        bindings
                            .opening("known-dynamic-child", None)
                            .await
                            .unwrap()
                            .is_none()
                    );
                    chaos.disarm();
                    let warm = dispatch(
                        &context,
                        &bundle,
                        &bindings,
                        &config,
                        session(&first),
                        &http,
                        false,
                    )
                    .await;
                    assert_eq!(operation(&warm), mint);
                    let chunks = engine
                        .writable(&parent, Some(PRIVATE_NAMESPACE))
                        .read_chunks(0, 16)
                        .await
                        .unwrap();
                    assert!(!chunks.chunks.iter().any(|bytes| {
                        String::from_utf8_lossy(bytes).contains("response-private-canary")
                    }));
                    assert_eq!(chaos.failures(), usize::from(mode.is_some()));
                    mint
                };
                let workflows = WorkflowRegistry::new();
                workflows.register_fn("native-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
                let engine = Engine::new(
                    Arc::new(SqliteStore::open(&database).await.unwrap()),
                    workflows,
                    Default::default(),
                );
                let bindings = ChildBindingLog::for_parent(&engine, &parent).unwrap();
                let restored = adam_context::deserialize_context(serialized).await.unwrap();
                let cold = dispatch(
                    &restored,
                    &bundle,
                    &bindings,
                    &config,
                    HarnessSession {
                        continuation_token: format!("http:{parent}"),
                        session_id: parent.clone(),
                        ..Default::default()
                    },
                    &http,
                    false,
                )
                .await;
                assert_eq!(operation(&cold), mint);
                assert_eq!(http.requests().len(), 1);
                assert_eq!(counts.credentials.load(Ordering::SeqCst), 1);
                assert_eq!(counts.memos.load(Ordering::SeqCst), 1);
            })
            .await;
        }
    }
}
