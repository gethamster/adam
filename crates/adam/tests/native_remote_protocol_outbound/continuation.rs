//! A second real invocation addresses the retained child without creating it again.
use super::*;
use http::StatusCode;
use std::path::Path;

pub(super) async fn run(root: &Path, peer: &peer::Peer, mode: &str) {
    let fixture = runtime::Fixture::open(root).await;
    let parent = fixture.create("static").await;
    let first = peer.wait_creates("static", 1).await.remove(0);
    let called = fixture.wait_event(&parent, "subagent.called", 0).await;
    let agent_id = called["data"]["agentId"]
        .as_str()
        .expect("a real first dispatch creates a retained native handle");
    let local = "same-local-across-invocations";
    let first_id = journeys::namespace(&first, "static", local);
    let response = fixture
        .callback(
            &first,
            journeys::relay(&first, "static", vec![journeys::opened(local, "question")]),
        )
        .await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    fixture.wait_event(&parent, "input.requested", 0).await;
    let boundary = fixture.events(&parent).await.len();
    assert_eq!(
        fixture
            .callback(
                &first,
                journeys::relay(&first, "static", vec![journeys::settled(local, None)])
            )
            .await
            .status,
        StatusCode::ACCEPTED
    );
    fixture
        .wait_event(&parent, "input.resolved", boundary)
        .await;
    let mut parked = journeys::terminal_body(&first, "static", false);
    parked["outcome"]["kind"] = json!("parked");
    assert_eq!(
        fixture.callback(&first, parked).await.status,
        StatusCode::ACCEPTED
    );
    fixture
        .wait_event(&parent, "message.completed", boundary)
        .await;
    fixture.checkpoint(&parent).await;
    let first_bindings = fixture.bindings(&parent).await;
    let first_records = first_bindings
        .iter()
        .filter(|record| {
            record["kind"] == "versionedStarted" || record["kind"] == "versionedStartRequested"
        })
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        !first_records.is_empty(),
        "actual first binding is durable before continuation"
    );

    let boundary = fixture.events(&parent).await.len();
    let accepted = fixture
        .send(
            &parent,
            json!({
                "deliveryId":"retained-current-followup",
                "message":format!("continue-static {agent_id}"),
            }),
            Some("Bearer owner"),
        )
        .await;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    let next = peer.wait_continuation("static").await;
    assert_eq!(
        peer.creates("static").len(),
        1,
        "agentId must address retained child"
    );
    assert!(next["body"].get("protocolVersion").is_none());
    assert!(next["body"].get("operationId").is_none());
    assert_eq!(next["body"]["callback"].as_object().unwrap().len(), 4);
    assert!(
        next["body"]["callback"]["url"]
            .as_str()
            .unwrap()
            .ends_with("eveRemoteProtocol=3")
    );
    assert_ne!(
        first["body"]["callback"]["callId"],
        next["body"]["callback"]["callId"]
    );
    assert_ne!(
        first["body"]["operationId"], next["body"]["idempotencyKey"],
        "each real call has its own stable operation identity"
    );
    assert!(
        next["body"]["idempotencyKey"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    let continuation_records = fixture.bindings(&parent).await;
    assert!(
        continuation_records.iter().any(|record| {
            record["kind"] == "currentContinuationRequested"
                && record["call_id"] == next["body"]["callback"]["callId"]
                && record["continuation_id"] == next["body"]["idempotencyKey"]
        }),
        "wire idempotency is the actual private per-call continuation identity"
    );
    assert_eq!(next["definition"], "static");
    assert!(
        next["authorization"]
            .as_str()
            .unwrap()
            .starts_with("Bearer fixture-static-")
    );
    if mode == "continuation-unknown" {
        fixture
            .wait_event(&parent, "message.completed", boundary)
            .await;
        fixture.checkpoint(&parent).await;
        let events = fixture.events(&parent).await;
        let bindings = fixture.bindings(&parent).await;
        for original in &first_records {
            assert!(bindings.contains(original));
        }
        fixture.close().await;
        let reopened = runtime::Fixture::open(root).await;
        assert_eq!(reopened.events(&parent).await, events);
        assert_eq!(reopened.bindings(&parent).await, bindings);
        assert_eq!(
            peer.creates("static").len(),
            1,
            "unknown continuation cannot recreate known child"
        );
        assert_eq!(
            peer.continuations("static").len(),
            1,
            "unreadable accepted continuation cannot repeat or renegotiate a physical POST"
        );
        assert!(peer.answers("static").is_empty());
        reopened.close().await;
        return;
    }
    let second_called = fixture
        .wait_event(&parent, "subagent.called", boundary)
        .await;
    assert_eq!(second_called["data"]["agentId"], agent_id);
    assert_eq!(second_called["data"]["childSessionId"], "child-static");
    let second_id = journeys::namespace(&next, "static", local);
    assert_ne!(
        first_id, second_id,
        "child-local ids cannot retarget another invocation"
    );
    assert_eq!(
        fixture
            .callback(
                &next,
                journeys::relay(&next, "static", vec![journeys::opened(local, "approval")])
            )
            .await
            .status,
        StatusCode::ACCEPTED
    );
    let requested = fixture
        .wait_event(&parent, "input.requested", boundary)
        .await;
    assert_eq!(requested["data"]["requests"][0]["requestId"], second_id);
    assert_eq!(requested["data"]["turnId"], second_called["data"]["turnId"]);

    let requests_before = peer.requests().len();
    let bindings = fixture.bindings(&parent).await;
    for original in &first_records {
        assert!(
            bindings.contains(original),
            "first opening/call record remains immutable"
        );
    }
    fixture.close().await;
    let reopened = runtime::Fixture::open(root).await;
    assert_eq!(reopened.bindings(&parent).await, bindings);
    assert!(
        reopened
            .events(&parent)
            .await
            .iter()
            .any(|event| event == &requested)
    );
    assert_eq!(
        peer.requests().len(),
        requests_before,
        "reopen cannot repeat continuation/create"
    );

    // An old reply capability still belongs to the first call. Its terminal/interaction facts
    // cannot close the current request, even when both calls name the same child-local id.
    let mut stale = journeys::settled(local, None);
    stale["data"]["outcome"] = json!("declined");
    let old = reopened
        .callback(&first, journeys::relay(&first, "static", vec![stale]))
        .await;
    assert!(matches!(
        old.status,
        StatusCode::ACCEPTED | StatusCode::NOT_FOUND
    ));
    let boundary = reopened.events(&parent).await.len();
    let routed = reopened.routed_count(&parent).await;
    let accepted = reopened
        .send(
            &parent,
            json!({"deliveryId":"retained-current-approval", "inputResponses":[{
                "requestId":second_id,"optionId":"approve",
            }]}),
            Some("Bearer owner"),
        )
        .await;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    let parent_admission: Value = serde_json::from_slice(&accepted.body_bytes()).unwrap();
    assert_eq!(parent_admission["receipt"]["sessionId"], parent);
    let answer = peer.wait_answer("static", 1).await;
    reopened.wait_routed(&parent, routed).await;
    assert_eq!(
        answer["body"]["answers"],
        json!([{"interactionId":local,"optionId":"approve"}])
    );
    assert_eq!(
        answer["body"]["forwardedPrincipal"]["current"]["attributes"]["acceptedSource"],
        "answer-owner"
    );
    assert!(
        answer["body"]["idempotencyKey"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert_eq!(
        peer.continuations("static").len(),
        1,
        "accepted answer is not another invocation"
    );
    assert!(
        !reopened
            .events(&parent)
            .await
            .iter()
            .skip(boundary)
            .any(|event| event["type"] == "input.resolved"),
        "old callback and answer admission cannot settle the current approval"
    );
    // The continuation itself was physical ordinal one on this child URL; its answer is two.
    assert_eq!(
        reopened
            .callback(
                &next,
                journeys::relay(
                    &next,
                    "static",
                    vec![journeys::settled(local, Some("answer-static-2"))]
                )
            )
            .await
            .status,
        StatusCode::ACCEPTED
    );
    let resolved = reopened
        .wait_event(&parent, "input.resolved", boundary)
        .await;
    assert_eq!(resolved["data"]["resolutions"][0]["requestId"], second_id);
    assert_eq!(resolved["data"]["resolutions"][0]["outcome"], "approved");
    let source = format!(
        "eve:browser:{}",
        adam_channel_eve::request::derive_operation_continuation_token(
            &authored::actor("answer-owner"),
            "retained-current-approval"
        )
    );
    assert_eq!(resolved["meta"]["deliveryIds"], json!([source]));
    assert_eq!(
        reopened
            .callback(&next, journeys::terminal_body(&next, "static", false))
            .await
            .status,
        StatusCode::ACCEPTED
    );
    reopened
        .wait_event(&parent, "message.completed", boundary)
        .await;
    reopened.checkpoint(&parent).await;
    let final_bindings = reopened.bindings(&parent).await;
    reopened.close().await;
    let cold = runtime::Fixture::open(root).await;
    assert_eq!(cold.bindings(&parent).await, final_bindings);
    assert_eq!(peer.creates("static").len(), 1);
    assert_eq!(peer.continuations("static").len(), 1);
    assert_eq!(peer.answers("static").len(), 1);
    cold.close().await;
}
