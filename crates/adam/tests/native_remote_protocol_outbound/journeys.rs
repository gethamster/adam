use super::*;
use http::StatusCode;
use std::path::Path;

pub(super) fn namespace(create: &Value, name: &str, local: &str) -> String {
    serde_json::to_string(&json!([
        "remote-interaction",
        create["body"]["callback"]["callId"],
        format!("child-{name}"),
        local,
    ]))
    .unwrap()
}

pub(super) fn terminal_body(create: &Value, name: &str, failed: bool) -> Value {
    let output = if failed {
        json!({"message":"child-owned failure"})
    } else {
        json!("child-owned success")
    };
    let mut body = json!({
        "kind":if failed {"turn.failed"} else {"turn.completed"},
        "callId":create["body"]["callback"]["callId"], "subagentName":name,
        "sessionId":format!("child-{name}"),
        "outcome":{"kind":"terminal","result":if failed {
            json!({"kind":"failed","error":output})
        } else {json!({"kind":"succeeded","output":output})},
            "usageDelta":{"cacheReadTokens":0,"cacheWriteTokens":0,"inputTokens":0,"outputTokens":0}},
    });
    body[if failed { "error" } else { "output" }] = output;
    body
}

pub(super) fn relay(create: &Value, name: &str, events: Vec<Value>) -> Value {
    json!({
        "kind":"subagent-interaction", "callId":create["body"]["callback"]["callId"],
        "childSessionId":format!("child-{name}"),"subagentName":name,
        "route":{"childContinuationToken":format!("child-token-{name}"),"inputSource":"session",
            "childSessionInbox":{"sessionId":format!("child-{name}")},
            // This sender-supplied authority must never replace the retained authored opening.
            "remote":{"name":"untrusted","url":"http://untrusted.invalid","sessionId":"wrong-child"}},
        "events":events,
    })
}

pub(super) fn opened(local: &str, kind: &str) -> Value {
    let mut request = json!({
        "kind":kind,"prompt":format!("Child {kind}?"),"allowFreeform":false,
        "options":[{"id":"approve","label":"Approve"},{"id":"deny","label":"Deny"}],
    });
    if kind == "sign-in" {
        request["signIn"] = json!({"name":"linear","url":"https://identity.fixture/start",
            "grant":"child-private-grant","waitsOn":"child-private-wait","principal":{"type":"user","id":"child-actor"}});
    }
    json!({"type":"interaction.opened","data":{
        "interactionId":local,"subject":{"callId":"child-tool-call"},"request":request,
    }})
}

pub(super) fn settled(local: &str, delivery: Option<&str>) -> Value {
    let mut data =
        json!({"interactionId":local,"outcome":"accepted","response":{"optionId":"approve"}});
    if let Some(delivery) = delivery {
        data["cause"] = json!({"deliveryId":delivery});
    }
    json!({"type":"interaction.settled","data":data})
}

fn assert_create(request: &Value, mode: &str, expected_version: u64) {
    let body = &request["body"];
    if mode == "native" {
        assert!(body.get("protocolVersion").is_none());
        assert!(
            !body["callback"]["url"]
                .as_str()
                .unwrap()
                .contains("eveRemoteProtocol=")
        );
        return;
    }
    assert_eq!(body["protocolVersion"], expected_version);
    assert!(
        body["callback"].get("taskId").is_none(),
        "strict current callback: {body}"
    );
    let callback = body["callback"].as_object().unwrap();
    assert_eq!(
        callback.len(),
        4,
        "current callback accepts only callId/subagentName/token/url"
    );
    let url = callback["url"].as_str().unwrap();
    assert!(url.contains("/eve/support/"), "owner callback mount {url}");
    assert!(
        url.ends_with(&format!("eveRemoteProtocol={expected_version}")),
        "{url}"
    );
    assert_eq!(
        body["message"],
        format!(
            "You are the subagent \"{}\".\nDescription: A current remote protocol fixture peer\n\nThe caller delegated the following task to you. Complete it and return the result directly. The caller may send follow-up messages after you answer.\n\nCaller message:\nopen-{}",
            request["definition"].as_str().unwrap(),
            request["definition"].as_str().unwrap(),
        )
    );
    assert!(
        request["authorization"]
            .as_str()
            .unwrap()
            .starts_with("Bearer fixture-")
    );
    if mode == "no-principal" {
        assert!(
            body.get("forwardedPrincipal").is_none(),
            "principal forwarding requires authored opt-in"
        );
    } else {
        assert_eq!(
            body["forwardedPrincipal"]["current"]["attributes"]["acceptedSource"], "opening",
            "{mode}: original opening auth"
        );
    }
}

async fn stream_controls(fixture: &runtime::Fixture, parent: &str, create: &Value, name: &str) {
    use adam_protocol::message::EVE_STREAM_VERSION_HEADER;
    let call = create["body"]["callback"]["callId"].as_str().unwrap();
    let child = format!("child-{name}");
    assert_eq!(
        fixture.proxy(parent, call, &child, None).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        fixture
            .proxy(parent, call, &child, Some("Bearer stranger"))
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fixture
            .proxy(parent, "wrong-call", &child, Some("Bearer owner"))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        fixture
            .proxy(parent, call, "wrong-child", Some("Bearer owner"))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    let response = fixture
        .proxy(parent, call, &child, Some("Bearer owner"))
        .await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.headers[EVE_STREAM_VERSION_HEADER], "27");
    assert_eq!(
        response.collect_body().await.unwrap(),
        "{\"type\":\"interaction.opened\",\"data\":{}}\n"
    );
    let native = fixture.native_stream(parent).await;
    assert_eq!(native.status, StatusCode::OK);
    assert_eq!(native.headers[EVE_STREAM_VERSION_HEADER], "25");
}

pub(super) async fn terminal(root: &Path, peer: &peer::Peer, mode: &str) {
    let fixture = runtime::Fixture::open(root).await;
    let mut parents = Vec::new();
    for name in ["static", "dynamic"] {
        let parent = fixture.create(name).await;
        let count = if mode == "downgrade2" { 2 } else { 1 };
        let creates = peer.wait_creates(name, count).await;
        assert_create(&creates[0], mode, 3);
        if count == 2 {
            assert_create(&creates[1], mode, 2);
            assert_eq!(
                creates[0]["body"]["operationId"],
                creates[1]["body"]["operationId"]
            );
            assert_ne!(
                creates[0]["authorization"], creates[1]["authorization"],
                "fresh headers on physical downgrade"
            );
            let mut first = creates[0]["body"].clone();
            let mut second = creates[1]["body"].clone();
            first.as_object_mut().unwrap().remove("callback");
            first.as_object_mut().unwrap().remove("protocolVersion");
            second.as_object_mut().unwrap().remove("callback");
            second.as_object_mut().unwrap().remove("protocolVersion");
            assert_eq!(first, second, "downgrade preserves operation payload");
        }
        fixture.wait_event(&parent, "subagent.called", 0).await;
        if mode == "accepted3" {
            stream_controls(&fixture, &parent, creates.last().unwrap(), name).await;
        }
        let accepted = fixture
            .callback(
                creates.last().unwrap(),
                terminal_body(creates.last().unwrap(), name, name == "dynamic"),
            )
            .await;
        assert_eq!(
            accepted.status,
            StatusCode::ACCEPTED,
            "{}",
            String::from_utf8_lossy(&accepted.body_bytes())
        );
        let result = fixture
            .wait_task_output(&parent, &format!("open-{name}-call"))
            .await;
        fixture.checkpoint(&parent).await;
        let events = fixture.events(&parent).await;
        let expected = if name == "dynamic" {
            "child-owned failure"
        } else {
            "child-owned success"
        };
        assert!(
            serde_json::to_string(&result).unwrap().contains(expected),
            "exact child outcome consumed by its native parent task"
        );
        assert!(
            serde_json::to_string(&events).unwrap().contains(expected),
            "child terminal outcome reaches native parent: {events:?}"
        );
        let bindings = fixture.bindings(&parent).await;
        let admitted_kind = if mode == "native" {
            "started"
        } else {
            "versionedStarted"
        };
        assert!(bindings.iter().any(
            |r| r["kind"] == admitted_kind && r["child_session_id"] == format!("child-{name}")
        ));
        parents.push((name, parent, events, bindings));
    }
    let boundary = peer.requests().len();
    fixture.close().await;
    let reopened = runtime::Fixture::open(root).await;
    for (name, parent, events, bindings) in parents {
        assert_eq!(
            reopened.events(&parent).await,
            events,
            "SQLite public prefix retained for {name}"
        );
        assert_eq!(
            reopened.bindings(&parent).await,
            bindings,
            "actual admitted child mode survives reopen"
        );
        assert_eq!(
            peer.creates(name).len(),
            if mode == "downgrade2" { 2 } else { 1 }
        );
    }
    assert_eq!(
        peer.requests().len(),
        boundary,
        "reopen cannot dispatch a physical create"
    );
    reopened.close().await;
    if mode == "accepted3" {
        reject_child27_with_native_client(peer).await;
    }
}

async fn reject_child27_with_native_client(peer: &peer::Peer) {
    use adam_client::open_stream::{
        OpenStreamError, OpenStreamInput, StreamReconnectPolicy, open_stream_body,
    };
    let result = open_stream_body(
        OpenStreamInput {
            host: peer.origin.clone(),
            route_path: "/static/eve/v1/session/child-static/stream".into(),
            start_index: 0,
            request_tail_index: false,
            keep_alive: false,
            resolve_headers: Arc::new(|| Box::pin(async { Vec::new() })),
            redirect: adam_client::transport::RedirectPolicy::Error,
            signal: None,
            stream_reconnect_policy: Some(StreamReconnectPolicy::Disabled),
        },
        &adam_client::transport::ReqwestTransport::default(),
        &adam_client::clock::FakeSleeper::new(),
    )
    .await;
    assert!(
        matches!(result,Err(OpenStreamError::StreamVersion(adam_protocol::stream_version::StreamVersionError::Unsupported(ref version))) if version == "27")
    );
}

pub(super) async fn uncertain(root: &Path, peer: &peer::Peer, mode: &str) {
    let fixture = runtime::Fixture::open(root).await;
    let mut parents = Vec::new();
    for name in ["static", "dynamic"] {
        let parent = fixture.create(name).await;
        peer.wait_creates(name, if mode == "second409" { 2 } else { 1 })
            .await;
        let result = fixture
            .wait_task_output(&parent, &format!("open-{name}-call"))
            .await;
        fixture.checkpoint(&parent).await;
        let events = fixture.events(&parent).await;
        let rendered = serde_json::to_string(&result).unwrap();
        if matches!(mode, "invalid" | "partial" | "future" | "missing-version") {
            assert!(
                rendered.contains("may have"),
                "unknown commit diagnostic: {events:?}"
            );
        }
        let rows = fixture.engine.store().list_steps(&parent).await.unwrap();
        assert!(!rows.is_empty(), "a real persisted workflow ran");
        let bindings = fixture.bindings(&parent).await;
        if matches!(mode, "partial" | "future" | "missing-version") {
            assert!(
                bindings.iter().any(|r| r["kind"] == "startUnconfirmed"
                    && r["outcome"]["childSessionId"] == format!("child-{name}")),
                "named uncertain child retained: {bindings:?}"
            );
        }
        if mode == "second409" {
            assert!(
                bindings
                    .iter()
                    .any(|r| r["kind"] == "refusedBeforeAdmission")
            );
            assert!(
                !rendered.contains("may have"),
                "clean refusal is not an accepted uncertainty"
            );
        }
        parents.push((name, parent, events, bindings));
    }
    let boundary = peer.requests().len();
    fixture.close().await;
    let reopened = runtime::Fixture::open(root).await;
    for (name, parent, events, bindings) in parents {
        assert_eq!(reopened.events(&parent).await, events);
        assert_eq!(
            reopened.bindings(&parent).await,
            bindings,
            "uncertainty survives real SQLite reopen"
        );
        assert_eq!(
            peer.creates(name).len(),
            if mode == "second409" { 2 } else { 1 }
        );
    }
    assert_eq!(
        peer.requests().len(),
        boundary,
        "unknown create must stay sticky after SQLite reopen"
    );
    reopened.close().await;
}

pub(super) async fn interactions(root: &Path, peer: &peer::Peer, mode: &str) {
    let mut fixture = runtime::Fixture::open(root).await;
    let mut parents = Vec::new();
    let mut seen_requests = std::collections::BTreeSet::new();
    for name in ["static", "dynamic"] {
        let parent = fixture.create(name).await;
        let create = peer.wait_creates(name, 1).await.remove(0);
        assert_create(&create, mode, 3);
        fixture.wait_event(&parent, "subagent.called", 0).await;
        parents.push((name, parent, create));
    }
    let kinds = if mode == "redirect-answer" {
        vec!["approval"]
    } else {
        vec!["question", "approval", "sign-in", "budget"]
    };
    for kind in kinds {
        let local = format!("same-{kind}");
        for (name, parent, create) in &parents {
            let before = fixture.events(parent).await.len();
            let response = fixture
                .callback(create, relay(create, name, vec![opened(&local, kind)]))
                .await;
            assert_eq!(
                response.status,
                StatusCode::ACCEPTED,
                "{kind}: {}",
                String::from_utf8_lossy(&response.body_bytes())
            );
            let requested = fixture.wait_event(parent, "input.requested", before).await;
            let request_id = namespace(create, name, &local);
            assert!(
                seen_requests.insert(request_id.clone()),
                "same child-local ID must remain disjoint across children"
            );
            assert!(
                requested["data"]["requests"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["requestId"] == request_id),
                "{requested}"
            );
            assert_ne!(request_id, local);
            let called = fixture.wait_event(parent, "subagent.called", 0).await;
            assert_eq!(
                requested["data"]["turnId"], called["data"]["turnId"],
                "projection keeps actual parent dispatch position"
            );
            assert_eq!(
                requested["data"]["requests"][0]["action"]["callId"],
                create["body"]["callback"]["callId"]
            );
            if kind == "sign-in" {
                let authorization = fixture
                    .wait_event(parent, "authorization.required", before)
                    .await;
                assert_eq!(authorization["data"]["attemptId"], request_id);
                let public = authorization.to_string();
                assert!(!public.contains("child-private-grant"));
                assert!(!public.contains("child-private-wait"));
            }
            if kind == "approval" && *name == "static" {
                let requests = peer.requests().len();
                fixture.close().await;
                fixture = runtime::Fixture::open(root).await;
                assert!(fixture.events(parent).await.iter().any(|e| e == &requested));
                assert_eq!(
                    peer.requests().len(),
                    requests,
                    "active approval survives SQLite reopen without resend"
                );
            }
            if kind == "approval" && mode == "interactions" {
                refused_approval_candidate(
                    &fixture,
                    peer,
                    parent,
                    create,
                    name,
                    &local,
                    &request_id,
                )
                .await;
            }
            let answers_before = peer.answers(name).len();
            let source_label = format!("source-{name}-{kind}-{}", answers_before + 1);
            let body = json!({"deliveryId":source_label,"inputResponses":[{"requestId":request_id,"optionId":"approve"}]});
            assert_eq!(
                fixture.send(parent, body.clone(), None).await.status,
                StatusCode::UNAUTHORIZED
            );
            assert_eq!(
                fixture
                    .send(parent, body.clone(), Some("Bearer stranger"))
                    .await
                    .status,
                StatusCode::FORBIDDEN
            );
            assert_eq!(
                peer.answers(name).len(),
                answers_before,
                "rejected answers cannot reach child"
            );
            let boundary = fixture.events(parent).await.len();
            let routed_before = fixture.routed_count(parent).await;
            let accepted = fixture.send(parent, body, Some("Bearer owner")).await;
            assert_eq!(
                accepted.status,
                StatusCode::ACCEPTED,
                "{}",
                String::from_utf8_lossy(&accepted.body_bytes())
            );
            let parent_accepted: Value = serde_json::from_slice(&accepted.body_bytes()).unwrap();
            let parent_receipt = parent_accepted["receipt"]["receiptId"]
                .as_str()
                .expect("actual Eve answer route returns a committed native receipt");
            assert!(!parent_receipt.is_empty());
            assert_eq!(parent_accepted["receipt"]["sessionId"], *parent);
            assert_eq!(parent_accepted["deliveryId"], source_label);
            let answer = peer.wait_answer(name, answers_before + 1).await;
            fixture.wait_routed(parent, routed_before).await;
            assert_eq!(
                answer["body"]["answers"],
                json!([{"interactionId":local,"optionId":"approve"}])
            );
            assert!(answer["body"].get("inputResponses").is_none());
            assert!(
                answer["body"]["idempotencyKey"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
            );
            if mode == "no-principal" {
                assert!(
                    answer["body"].get("forwardedPrincipal").is_none(),
                    "accepted answer principal forwarding requires authored opt-in"
                );
            } else {
                assert_eq!(
                    answer["body"]["forwardedPrincipal"]["current"]["attributes"]["acceptedSource"],
                    "answer-owner",
                    "original answer auth rather than opening run auth"
                );
            }
            assert_eq!(answer["definition"], *name, "retained authored destination");
            assert!(
                answer["authorization"]
                    .as_str()
                    .unwrap()
                    .starts_with(&format!("Bearer fixture-{name}-"))
            );
            assert!(
                !fixture
                    .events(parent)
                    .await
                    .iter()
                    .skip(boundary)
                    .any(|e| e["type"] == "input.resolved"),
                "HTTP acceptance cannot settle interaction"
            );
            if matches!(
                mode,
                "wrong-receipt" | "malformed-receipt" | "redirect-answer"
            ) {
                // No accepted child receipt exists to associate with an approval decision.
                assert!(
                    !fixture
                        .events(parent)
                        .await
                        .iter()
                        .any(|e| e["type"] == "approval.settled")
                );
                assert!(
                    !peer
                        .requests()
                        .iter()
                        .any(|r| r["path"] == "/redirect-target")
                );
            }
            if mode == "redirect-answer" {
                fixture.wait_event(parent, "session.failed", boundary).await;
                let retired = fixture.events(parent).await;
                assert!(
                    !retired.iter().skip(boundary).any(|event| {
                        event["type"] == "input.resolved" || event["type"] == "approval.settled"
                    }),
                    "a refused redirect has no accepted deciding receipt"
                );
                let late = fixture
                    .callback(
                        create,
                        relay(
                            create,
                            name,
                            vec![settled(
                                &local,
                                Some(&format!("answer-{name}-{}", answers_before + 1)),
                            )],
                        ),
                    )
                    .await;
                assert_eq!(
                    late.status,
                    StatusCode::NOT_FOUND,
                    "actual terminal owner retires its reply capability"
                );
                assert_eq!(
                    fixture.events(parent).await,
                    retired,
                    "retired callback cannot settle or restart the owner"
                );
                assert_eq!(peer.answers(name).len(), answers_before + 1);
                assert_eq!(peer.creates(name).len(), 1);
                continue;
            }
            callback_negatives(&fixture, peer, parent, create, name, &local).await;
            let delivery = format!("answer-{name}-{}", answers_before + 1);
            let response = fixture
                .callback(
                    create,
                    relay(create, name, vec![settled(&local, Some(&delivery))]),
                )
                .await;
            assert_eq!(response.status, StatusCode::ACCEPTED);
            let resolved = fixture.wait_event(parent, "input.resolved", boundary).await;
            let resolutions = resolved["data"]["resolutions"].as_array().unwrap();
            let resolution = resolutions
                .iter()
                .find(|r| r["requestId"] == request_id)
                .unwrap();
            assert_eq!(
                resolution["outcome"],
                if kind == "approval" {
                    "approved"
                } else {
                    "answered"
                },
                "wrong call, child, or source settlement cannot retire the original request"
            );
            if kind == "approval" {
                if matches!(mode, "interactions" | "no-principal") {
                    let expected_source = format!(
                        "eve:browser:{}",
                        adam_channel_eve::request::derive_operation_continuation_token(
                            &authored::actor("answer-owner"),
                            &source_label
                        )
                    );
                    assert_eq!(
                        resolved["meta"]["deliveryIds"],
                        json!([expected_source]),
                        "only the accepted original native answer gets child settlement credit"
                    );
                } else {
                    assert!(
                        resolved["meta"]
                            .get("deliveryIds")
                            .is_none_or(|ids| ids == &json!([])),
                        "invalid child receipt must never gain original decision credit"
                    );
                }
                assert!(
                    !fixture
                        .events(parent)
                        .await
                        .iter()
                        .skip(boundary)
                        .any(|e| e["type"] == "approval.settled"),
                    "current child has supplied no verified responder identity for a native approval fact"
                );
            }
            assert_eq!(
                peer.answers(name).len(),
                answers_before + 1,
                "settlement cannot resend answer"
            );
        }
    }
    if mode == "redirect-answer" {
        fixture.close().await;
        return;
    }
    let before_reopen = peer.requests().len();
    fixture.close().await;
    let reopened = runtime::Fixture::open(root).await;
    for (name, parent, create) in parents {
        let response = reopened
            .callback(&create, terminal_body(&create, name, false))
            .await;
        assert_eq!(response.status, StatusCode::ACCEPTED);
        reopened.wait_event(&parent, "message.completed", 0).await;
        assert_eq!(peer.creates(name).len(), 1);
    }
    assert_eq!(
        peer.requests().len(),
        before_reopen,
        "SQLite reopen neither resends answer nor creates child"
    );
    reopened.close().await;
}

async fn refused_approval_candidate(
    fixture: &runtime::Fixture,
    peer: &peer::Peer,
    parent: &str,
    create: &Value,
    name: &str,
    local: &str,
    request_id: &str,
) {
    let boundary = fixture.events(parent).await.len();
    let routed = fixture.routed_count(parent).await;
    let ordinal = peer.answers(name).len() + 1;
    let accepted = fixture
        .send(
            parent,
            json!({"inputResponses":[{"requestId":request_id,"optionId":"deny"}]}),
            Some("Bearer owner"),
        )
        .await;
    assert_eq!(accepted.status, StatusCode::ACCEPTED);
    let answer = peer.wait_answer(name, ordinal).await;
    assert_eq!(
        answer["body"]["answers"],
        json!([{"interactionId":local,"optionId":"deny"}])
    );
    fixture.wait_routed(parent, routed).await;
    let response = fixture.callback(create,relay(create,name,vec![
        json!({"type":"response.admitted","data":{"interactionId":local,"deliveryId":"unrelated-admission"}}),
        json!({"type":"response.settled","data":{"interactionId":local,"deliveryId":format!("answer-{name}-{ordinal}"),"outcome":"refused","reason":"Child rejected this candidate"}}),
    ])).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert!(
        !fixture
            .events(parent)
            .await
            .iter()
            .skip(boundary)
            .any(|e| e["type"] == "input.resolved" || e["type"] == "approval.settled"),
        "child refusal of one candidate and unrelated admission leave approval live"
    );
}

async fn callback_negatives(
    fixture: &runtime::Fixture,
    peer: &peer::Peer,
    parent: &str,
    create: &Value,
    name: &str,
    local: &str,
) {
    let before = fixture.events(parent).await;
    let requests = peer.requests().len();
    for field in ["callId", "childSessionId", "subagentName"] {
        let mut body = relay(create, name, vec![settled(local, None)]);
        body["events"][0]["data"]["outcome"] = json!("declined");
        body[field] = json!("wrong-owner");
        let response = fixture.callback(create, body).await;
        assert_eq!(
            response.status,
            StatusCode::ACCEPTED,
            "wire acknowledgement precedes owner filtering"
        );
    }
    for field in ["inputSource", "childContinuationToken"] {
        let mut body = relay(create, name, vec![settled(local, None)]);
        body["events"][0]["data"]["outcome"] = json!("declined");
        body["route"][field] = json!("wrong-source");
        assert_eq!(
            fixture.callback(create, body).await.status,
            StatusCode::ACCEPTED
        );
    }
    let after = fixture.events(parent).await;
    let resolved = |events: &[Value]| {
        events
            .iter()
            .filter(|e| e["type"] == "input.resolved" || e["type"] == "approval.settled")
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        resolved(&after),
        resolved(&before),
        "negative callbacks cannot settle parent interactions"
    );
    assert_eq!(
        peer.requests().len(),
        requests,
        "negative callbacks cannot reach remote"
    );
}
