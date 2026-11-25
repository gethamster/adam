//! Private record/dispatch barriers; full Session producers are integration fixtures.
use super::super::*;
use crate::remote_dispatch::RemoteStartDispatch;
use adam_protocol::RequestCoordinates;
use adam_runtime::types::ResolvedRuntimeRemoteAgentNode;
use serde_json::json;
use std::sync::Arc;

const PARENT: &str = "parent";
const CALLBACK: &str = "https://parent.example";

fn remote() -> ResolvedRuntimeRemoteAgentNode {
    ResolvedRuntimeRemoteAgentNode {
        remote_protocol: adam_definitions::subagent::RemoteAgentProtocol::Current,
        auth: None,
        description: "Current remote fixture".into(),
        forward_principal: true,
        headers: None,
        name: "research".into(),
        node_id: "subagents/research".into(),
        output_schema: None,
        path: "/eve/v1/session".into(),
        tool: None,
        url: "https://remote.example".into(),
        source: adam_definitions::source_ref::ModuleSourceRef::new("src", "subagents/research"),
    }
}
fn position(turn: &str, sequence: u64) -> RequestCoordinates {
    RequestCoordinates {
        turn_id: turn.into(),
        sequence,
        step_index: 2,
    }
}
fn mint(parent: &str) -> crate::tools::receipt_identity::StartOperationMint {
    crate::tools::receipt_identity::mint_start_operation(
        "first-call",
        "research",
        "subagents/research",
        parent,
        "first-turn",
    )
}
fn apply(entries: &mut Entries, parent: &str, record: Record) {
    entries.apply(parent, record).unwrap();
    entries.records += 1;
}
fn requested() -> (Entries, String) {
    let operation = mint(PARENT);
    let opening =
        ChildBindingLog::static_opening(&operation, "owner", &remote(), CALLBACK).unwrap();
    let mut entries = Entries::default();
    apply(&mut entries, PARENT, Record::StaticPrepare { opening });
    apply(
        &mut entries,
        PARENT,
        Record::VersionedStartRequested {
            operation_id: operation.operation_id().into(),
            version: 3,
            parent_position: Some(position("first-turn", 1)),
            forward_principal: true,
        },
    );
    (entries, operation.operation_id().into())
}

#[test]
fn accepted_two_does_not_rewrite_the_physical_requested_marker() {
    let (mut entries, id) = requested();
    apply(
        &mut entries,
        PARENT,
        Record::VersionedStarted {
            operation_id: id.clone(),
            child_session_id: "child".into(),
            protocol_version: Some(2),
        },
    );
    let attempt = entries.attempt(&id).unwrap();
    assert_eq!(attempt.requested_version, Some(3));
    assert_eq!(attempt.accepted_version, Some(2));
    assert!(!attempt.refused_before_admission);
    assert!(attempt.second_requested_index.is_none());
}

#[test]
fn native_opening_serialization_is_unchanged_and_current_is_explicit() {
    let mut native = remote();
    native.remote_protocol = adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned;
    let opening =
        ChildBindingLog::static_opening(&mint(PARENT), "owner", &native, CALLBACK).unwrap();
    let encoded = serde_json::to_value(&opening).unwrap();
    assert!(encoded.get("remoteProtocol").is_none());
    let restored: StaticOpening = serde_json::from_value(encoded).unwrap();
    assert!(restored.remote_protocol.is_native_unversioned());
    let current =
        ChildBindingLog::static_opening(&mint(PARENT), "owner", &remote(), CALLBACK).unwrap();
    assert_eq!(
        serde_json::to_value(current).unwrap()["remoteProtocol"],
        "current"
    );
}

#[test]
fn continuation_parent_is_immutable_and_does_not_replace_original_call() {
    let (mut entries, id) = requested();
    apply(
        &mut entries,
        PARENT,
        Record::VersionedStarted {
            operation_id: id.clone(),
            child_session_id: "child".into(),
            protocol_version: Some(3),
        },
    );
    let newer = position("second-turn", 2);
    let continuation_id = format!(
        "continue:{}",
        adam_harness::handles::operation_id::derive_agent_operation_id(
            "second-call",
            PARENT,
            "second-turn"
        )
    );
    apply(
        &mut entries,
        PARENT,
        Record::CurrentContinuationRequested {
            operation_id: id.clone(),
            continuation_id: continuation_id.clone(),
            call_id: "second-call".into(),
            parent_position: newer.clone(),
            reply: true,
        },
    );
    assert_eq!(
        entries.attempt(&id).unwrap().parent_position,
        Some(position("first-turn", 1))
    );
    assert_eq!(
        entries
            .attempt(&id)
            .unwrap()
            .call_positions
            .get("second-call"),
        Some(&newer)
    );
    assert!(
        entries
            .apply(
                PARENT,
                Record::CurrentContinuationRequested {
                    operation_id: id,
                    continuation_id,
                    call_id: "second-call".into(),
                    parent_position: position("foreign-turn", 3),
                    reply: true
                }
            )
            .is_err()
    );
}

async fn setup(
    store: Arc<dyn adam_workflow::WorldStore>,
) -> (
    Arc<adam_workflow::Engine>,
    ChildBindingLog,
    crate::tools::receipt_identity::StartOperationMint,
) {
    let registry = adam_workflow::WorkflowRegistry::new();
    registry.register_fn("current-parent", |_, _| Box::pin(async { Ok(json!(null)) }));
    let engine = adam_workflow::Engine::new(store, registry, Default::default());
    let parent = engine
        .start(
            "current-parent",
            json!(null),
            adam_workflow::StartOptions::default(),
        )
        .await
        .unwrap();
    let operation = mint(parent.run_id());
    let bindings = ChildBindingLog::for_parent(&engine, parent.run_id()).unwrap();
    bindings
        .prepare_static(&operation, "owner", &remote(), CALLBACK)
        .await
        .unwrap();
    (engine, bindings, operation)
}

async fn create(
    bindings: &ChildBindingLog,
    operation: &crate::tools::receipt_identity::StartOperationMint,
    http: &crate::http::testing::FakeRemoteHttp,
    contract: RemoteCreateRequestContract,
) -> crate::remote_dispatch::RemoteDispatchResult<
    crate::remote_dispatch::RemoteAgentSessionCoordinates,
> {
    let own = bindings.clone();
    let operation_id = operation.operation_id().to_string();
    let before: crate::remote_dispatch::BeforeRemoteStart = Arc::new(move |event| {
        let own = own.clone();
        let id = operation_id.clone();
        Box::pin(async move {
            own.dispatch_versioned_start(&id, event, Some(position("first-turn", 1)), true)
                .await
        })
    });
    let action = adam_protocol::RuntimeAgentDispatchRequest::RemoteAgentCall {
        call_id: "first-call".into(),
        description: "research".into(),
        input: serde_json::Map::from_iter([("message".into(), json!("research"))]),
        name: "research".into(),
        node_id: "subagents/research".into(),
        remote_agent_name: "research".into(),
    };
    let session = adam_harness::types::HarnessSession {
        session_id: bindings.parent_session_id().into(),
        continuation_token: "parent-hook".into(),
        ..Default::default()
    };
    crate::remote_dispatch::start_remote_agent_session_with_contract(
        http,
        crate::remote_dispatch::StartRemoteAgentSession {
            capabilities: None,
            before_dispatch: Some(before),
            action: &action,
            auth: None,
            callback_base_url: Some(CALLBACK),
            origin_audience: None,
            activity_observer: None,
            initiator_auth: None,
            operation_id: Some(operation.operation_id()),
            parent: None,
            remote: &remote(),
            session: &session,
            task_id: Some("not-a-wire-callback-field".into()),
        },
        contract,
    )
    .await
}

fn negotiator() -> crate::http::testing::FakeRemoteHttp {
    crate::http::testing::FakeRemoteHttp::responding(|request| {
        let body: serde_json::Value =
            serde_json::from_str(request.body.as_deref().unwrap()).unwrap();
        let (status, body) = if body["protocolVersion"] == 3 {
            (
                409,
                json!({"ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH","protocolVersion":2}),
            )
        } else {
            (
                200,
                json!({"ok":true,"sessionId":"child","status":"accepted","protocolVersion":2}),
            )
        };
        Ok(crate::http::HttpResponse {
            status,
            body: body.to_string(),
        })
    })
}

#[tokio::test]
async fn physical_refusal_and_request_ack_faults_never_authorize_duplicate_post() {
    use adam_workflow::testing::{ChaosMode, ChaosStore};
    for slot in [2, 3, 4] {
        for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
            let chaos = Arc::new(
                ChaosStore::new(
                    Arc::new(adam_workflow::MemoryStore::new()),
                    usize::MAX,
                    mode,
                )
                .with_stream_write_failure(NAMESPACE, slot),
            );
            let (_engine, bindings, operation) = setup(chaos.clone()).await;
            let http = negotiator();
            let first = create(
                &bindings,
                &operation,
                &http,
                RemoteCreateRequestContract::Protocol3,
            )
            .await;
            let sent = http.requests().len();
            chaos.disarm();
            if first.is_err() {
                let state = bindings
                    .start_state(operation.operation_id())
                    .await
                    .unwrap();
                let contract = if state == StartState::RefusedBeforeAdmission {
                    RemoteCreateRequestContract::Protocol2
                } else {
                    RemoteCreateRequestContract::Protocol3
                };
                let _ = create(&bindings, &operation, &http, contract).await;
            }
            let bodies = http
                .requests()
                .into_iter()
                .map(|request| {
                    serde_json::from_str::<serde_json::Value>(request.body.as_deref().unwrap())
                        .unwrap()
                })
                .collect::<Vec<_>>();
            assert!(
                bodies
                    .iter()
                    .filter(|body| body["protocolVersion"] == 3)
                    .count()
                    <= 1,
                "slot={slot} mode={mode:?}"
            );
            assert!(
                bodies
                    .iter()
                    .filter(|body| body["protocolVersion"] == 2)
                    .count()
                    <= 1,
                "slot={slot} mode={mode:?}"
            );
            if matches!(mode, ChaosMode::AfterCommit) && slot != 3 {
                assert_eq!(
                    http.requests().len(),
                    sent,
                    "uncertain Requested cannot become a new send"
                );
            }
            for body in &bodies {
                assert!(body["callback"].get("taskId").is_none());
                let url = url::Url::parse(body["callback"]["url"].as_str().unwrap()).unwrap();
                assert_eq!(
                    url.query_pairs()
                        .find(|(key, _)| key == "eveRemoteProtocol")
                        .unwrap()
                        .1,
                    body["protocolVersion"].to_string()
                );
                assert_eq!(body["operationId"], operation.operation_id());
            }
            assert_eq!(chaos.failures(), 1);
        }
    }
}

#[tokio::test]
async fn supported_accepted_two_keeps_one_requested_three_and_missing_current_is_unknown() {
    for version in [Some(2), None] {
        let (_engine, bindings, operation) =
            setup(Arc::new(adam_workflow::MemoryStore::new())).await;
        let mut body = json!({"ok":true,"sessionId":"known-child","status":"accepted"});
        if let Some(version) = version {
            body["protocolVersion"] = json!(version);
        }
        let http = crate::http::testing::FakeRemoteHttp::constant(200, body.to_string());
        let result = create(
            &bindings,
            &operation,
            &http,
            RemoteCreateRequestContract::Protocol3,
        )
        .await;
        assert_eq!(http.requests().len(), 1);
        let requested = http.last_body().unwrap();
        assert_eq!(requested["protocolVersion"], 3);
        assert!(
            requested["callback"]["url"]
                .as_str()
                .unwrap()
                .ends_with("eveRemoteProtocol=3")
        );
        if version.is_some() {
            let child = result.unwrap();
            assert_eq!(child.protocol_version, Some(2));
            bindings
                .started_versioned(
                    operation.operation_id(),
                    &child.session_id,
                    child.protocol_version,
                )
                .await
                .unwrap();
            let restored = bindings
                .remote_start(&child.session_id, "first-call")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(restored.protocol_version, Some(2));
        } else {
            let crate::remote_dispatch::RemoteDispatchError::Start(error) = result.unwrap_err()
            else {
                panic!("unknown accepted contract")
            };
            assert_eq!(error.remote_session_id.as_deref(), Some("known-child"));
            assert!(error.message.contains("Do not retry automatically"));
            assert!(
                create(
                    &bindings,
                    &operation,
                    &http,
                    RemoteCreateRequestContract::Protocol3
                )
                .await
                .is_err()
            );
            assert_eq!(http.requests().len(), 1);
        }
    }
}

#[tokio::test]
async fn continuation_request_commit_and_confirm_preserve_original_and_new_parent() {
    let (_engine, bindings, operation) = setup(Arc::new(adam_workflow::MemoryStore::new())).await;
    bindings
        .dispatch_versioned_start(
            operation.operation_id(),
            RemoteStartDispatch::Requested { version: 3 },
            Some(position("first-turn", 1)),
            true,
        )
        .await
        .unwrap();
    bindings
        .started_versioned(operation.operation_id(), "child", Some(3))
        .await
        .unwrap();
    let input = || super::super::continuation::CurrentContinuationRequest {
        child: "child",
        name: "research",
        url: "https://remote.example",
        resolver: "subagents/research",
        call: "second-call",
        parent_position: position("second-turn", 2),
        reply: true,
    };
    let pending = bindings
        .request_current_continuation(input())
        .await
        .unwrap();
    assert!(!pending.confirmed);
    assert!(
        bindings
            .request_current_continuation(input())
            .await
            .is_err(),
        "unknown POST never resends"
    );
    bindings
        .confirm_current_continuation(&pending)
        .await
        .unwrap();
    assert!(
        bindings
            .request_current_continuation(input())
            .await
            .unwrap()
            .confirmed
    );
    assert_eq!(
        bindings
            .remote_start("child", "first-call")
            .await
            .unwrap()
            .unwrap()
            .parent_position,
        Some(position("first-turn", 1))
    );
    assert_eq!(
        bindings
            .remote_start("child", "second-call")
            .await
            .unwrap()
            .unwrap()
            .parent_position,
        Some(position("second-turn", 2))
    );
}

#[tokio::test]
async fn second_explicit_refusal_is_terminal_without_authorizing_a_third_post_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("refused.sqlite");
    let store = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    let (_engine, bindings, operation) = setup(store).await;
    let http = crate::http::testing::FakeRemoteHttp::constant(
        409,
        json!({"ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH","protocolVersion":2}).to_string(),
    );
    let error = create(
        &bindings,
        &operation,
        &http,
        RemoteCreateRequestContract::Protocol3,
    )
    .await
    .unwrap_err();
    assert!(!crate::remote_dispatch::is_ambiguous_remote_agent_start_error(&error));
    assert!(!error.to_string().contains("may have"));
    assert_eq!(http.requests().len(), 2);
    assert_eq!(
        bindings
            .start_state(operation.operation_id())
            .await
            .unwrap(),
        StartState::RefusedTerminal
    );
    let reopened = adam_workflow::Engine::new(
        Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap()),
        adam_workflow::WorkflowRegistry::new(),
        Default::default(),
    );
    let cold = ChildBindingLog::for_parent(&reopened, bindings.parent_session_id()).unwrap();
    assert_eq!(
        cold.start_state(operation.operation_id()).await.unwrap(),
        StartState::RefusedTerminal
    );
    assert!(
        create(
            &cold,
            &operation,
            &http,
            RemoteCreateRequestContract::Protocol2
        )
        .await
        .is_err()
    );
    assert_eq!(
        http.requests().len(),
        2,
        "terminal refusal never reuses downgrade authority"
    );
    assert!(
        cold.started(operation.operation_id(), "impossible-child")
            .await
            .is_err()
    );
}
