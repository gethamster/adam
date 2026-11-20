use super::*;
use http::StatusCode;
fn kind<'a>(events: &'a [Value], name: &str) -> Vec<&'a Value> {
    events.iter().filter(|e| e["type"] == name).collect()
}
fn request_id(event: &Value) -> String {
    event["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap()
        .into()
}
async fn send(fixture: &runtime::Fixture, parent: &str, body: Value) -> Value {
    let response = fixture.send(parent, body, Some("Bearer owner")).await;
    assert_eq!(
        response.status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&response.body_bytes())
    );
    let receipt: Value = serde_json::from_slice(&response.body_bytes()).unwrap();
    assert_eq!(receipt["receipt"]["sessionId"], parent);
    assert!(!receipt["receipt"]["receiptId"].as_str().unwrap().is_empty());
    receipt
}
async fn route_result(fixture: &runtime::Fixture, parent: &str, before: usize) -> Value {
    fixture.wait_routed(parent, before).await;
    let step = fixture
        .engine
        .store()
        .list_steps(parent)
        .await
        .unwrap()
        .into_iter()
        .rfind(|s| {
            s.step_name == "routeProxiedDeliver" && s.status == adam_workflow::StepStatus::Completed
        })
        .unwrap();
    assert!(step.attempt > 0);
    let journal = adam_workflow::store::load_all_events(fixture.engine.store().as_ref(), parent)
        .await
        .unwrap();
    assert!(journal.iter().any(|event| event.correlation_id.as_deref() == Some(step.step_id.as_str()) && matches!(event.data, adam_workflow::EventData::StepStarted {attempt:Some(attempt),..} if attempt == step.attempt)), "the actual new route runs in its journaled current StepCtx; production binds and validates its owned writer");
    step.output.unwrap()["ok"].clone()
}
use runtime::assert_subscribers;
async fn cancelled(fixture: &runtime::Fixture, parent: &str, after: usize) -> Vec<Value> {
    // Bare ctx.ask intentionally waits for the existing native cancellation cleanup deadline.
    let settle = adam_session::tools::workflow::cancel::WORKFLOW_CANCELLATION_SETTLE_MS as u64;
    fixture
        .wait_event_with_timeout(
            parent,
            "turn.cancelled",
            after,
            Duration::from_millis(settle + 10_000),
        )
        .await;
    fixture.wait_event(parent, "session.waiting", after).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let steps = fixture.engine.store().list_steps(parent).await.unwrap();
            if steps.iter().any(|step| {
                step.step_name == "settleCancelledTurn"
                    && step.status == adam_workflow::StepStatus::Completed
            }) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual cancellation settlement must commit before retirement assertions");
    let events = fixture.events(parent).await;
    assert!(kind(&events, "turn.failed").is_empty());
    assert!(kind(&events, "session.failed").is_empty());
    events
}
async fn later_input(fixture: &runtime::Fixture, parent: &str, observed: &Observations) {
    let before = fixture.events(parent).await.len();
    send(fixture, parent, json!({"message":"LATER-HUMAN"})).await;
    fixture.wait_event(parent, "turn.completed", before).await;
    fixture
        .wait_event(parent, "session.completed", before)
        .await;
    let events = fixture.events(parent).await;
    assert!(
        serde_json::to_string(&events[before..])
            .unwrap()
            .contains("LATER-NATIVE-REPLY")
    );
    assert!(
        observed
            .models
            .lock()
            .unwrap()
            .iter()
            .any(|m| m["last"] == "LATER-HUMAN")
    );
}

pub(super) async fn ended_conversation_typed_control(
    fixture: &runtime::Fixture,
    observed: &Observations,
) {
    let parent = fixture
        .create_in_mode(
            "open-direct-typed-control",
            adam_protocol::RunMode::Conversation,
        )
        .await;
    let requested = fixture.wait_event(&parent, "input.requested", 0).await;
    fixture.wait_event(&parent, "turn.completed", 0).await;
    fixture.wait_event(&parent, "session.waiting", 0).await;
    let before = fixture.events(&parent).await.len();
    let routed = fixture.routed_count(&parent).await;
    let effects = observed.resumed.load(Ordering::SeqCst);
    observed
        .cancel_answers
        .lock()
        .unwrap()
        .insert(parent.clone());
    send(fixture, &parent, json!({"deliveryId":"ended-conversation-typed-control", "inputResponses":[{"requestId":request_id(&requested),"optionId":"yes"}]})).await;
    let result = route_result(fixture, &parent, routed).await;
    observed.cancel_answers.lock().unwrap().remove(&parent);
    assert_eq!(result["kind"], "remainder");
    assert!(
        result["remainder"].is_null(),
        "actual structured answer was forwarded, not refused"
    );
    tokio::time::timeout(Duration::from_secs(15), async {
        while observed.resumed.load(Ordering::SeqCst) == effects {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual ctx.ask continuation receives its structured answer");
    assert_eq!(observed.resumed.load(Ordering::SeqCst), effects + 1);
    settled_producer(fixture, &parent, "question").await;
    fixture.wait_event(&parent, "turn.completed", before).await;
    fixture.wait_event(&parent, "session.waiting", before).await;
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let steps = fixture.engine.store().list_steps(&parent).await.unwrap();
            if steps
                .iter()
                .filter(|step| {
                    step.step_name == "turnStep"
                        && step.status == adam_workflow::StepStatus::Completed
                })
                .count()
                >= 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("typed-only control's real completion checkpoint");
    eprintln!("CASE_COMPLETED ended-Conversation structured-only control");
    assert!(
        !observed
            .hooks
            .lock()
            .unwrap()
            .iter()
            .any(|hook| hook["session"] == parent && hook["subscriber"] == "cancel")
    );
    assert!(
        !kind(&fixture.events(&parent).await[before..], "turn.cancelled")
            .iter()
            .any(|event| event["data"]["turnId"] == requested["data"]["turnId"]),
        "completed Conversation T0 is not revived by coordinates"
    );
}

pub(super) async fn ended_conversation_plain_control(
    fixture: &runtime::Fixture,
    observed: &Observations,
) {
    let parent = fixture
        .create_in_mode(
            "open-direct-plain-control",
            adam_protocol::RunMode::Conversation,
        )
        .await;
    fixture.wait_event(&parent, "input.requested", 0).await;
    fixture.wait_event(&parent, "turn.completed", 0).await;
    fixture.wait_event(&parent, "session.waiting", 0).await;
    let before = fixture.events(&parent).await.len();
    let routed = fixture.routed_count(&parent).await;
    let effects = observed.resumed.load(Ordering::SeqCst);
    send(fixture, &parent, json!({"message":"Yes"})).await;
    let result = route_result(fixture, &parent, routed).await;
    assert_eq!(
        result["kind"], "remainder",
        "same-owner ordinary text must retain established ended-Conversation forwarding"
    );
    assert!(result["remainder"].is_null());
    settled_producer(fixture, &parent, "question").await;
    fixture.wait_event(&parent, "turn.completed", before).await;
    fixture.wait_event(&parent, "session.waiting", before).await;
    assert_eq!(observed.resumed.load(Ordering::SeqCst), effects + 1);
    let events = fixture.events(&parent).await;
    assert!(
        !events[before..]
            .iter()
            .any(|event| event["type"] == "message.received" && event["data"]["kind"].is_null()),
        "no new ordinary MessageReceived may be invented for ended T0"
    );
    assert!(
        !events[before..]
            .iter()
            .any(|event| event["type"] == "turn.cancelled")
    );
    eprintln!("CASE_COMPLETED ended-Conversation plain-text no-cancel compatibility");
}

pub(super) async fn direct_and_local(fixture: &runtime::Fixture, observed: &Observations) {
    for command in ["open-direct", "open-local"] {
        let parent = fixture.create(command).await;
        let requested = fixture.wait_event(&parent, "input.requested", 0).await;
        let request = request_id(&requested);
        let owner = fixture.assert_held_question(&parent, &request).await;
        if command == "open-local" {
            assert!(
                owner.answer_hook.is_none(),
                "local case must select the descendant question, not a new parent ctx.ask"
            );
            assert!(
                owner.request_owner.is_some() || owner.task_id.is_some(),
                "real private descendant ownership"
            );
            let driver = owner.request_owner.as_ref().expect("real driver owner");
            let journal = adam_workflow::store::load_all_events(
                fixture.engine.store().as_ref(),
                &driver.child_session_id,
            )
            .await
            .unwrap();
            let reply_hooks: Vec<_> = journal
                .iter()
                .filter_map(|event| match &event.data {
                    adam_workflow::EventData::HookCreated { token, .. } => Some(token.as_str()),
                    _ => None,
                })
                .collect();
            let parent_events = fixture.events(&parent).await;
            let called: Vec<_> = kind(&parent_events, "subagent.called")
                .into_iter()
                .filter(|event| {
                    reply_hooks.iter().any(|token| {
                        event["data"]["callId"] == format!("{}:{token}", driver.call_id)
                    })
                })
                .collect();
            assert_eq!(
                called.len(),
                1,
                "native subagent.called matches the actual driver's recorded invocation reply hook"
            );
            let child = called[0]["data"]["childSessionId"].as_str().unwrap();
            assert!(
                !fixture
                    .engine
                    .store()
                    .get_run(child)
                    .await
                    .unwrap()
                    .status
                    .is_terminal()
            );
            assert!(
                owner.child_continuation_token
                    == adam_protocol::inbox::session_command_hook_token(child),
                "actual native child command route, not an invented inbox"
            );
            let child_events = fixture.events(child).await;
            let question = kind(&child_events, "input.requested")
                .into_iter()
                .find(|event| request_id(event) == request)
                .expect("same real question is pending on native child");
            assert!(
                child_events
                    .iter()
                    .any(|event| event["type"] == "turn.completed"
                        && event["data"]["turnId"] == question["data"]["turnId"]),
                "supported local API creates Conversation child; preserve its ended T0 as ineligible"
            );
        } else {
            assert!(
                owner.answer_hook.is_some(),
                "direct case keeps its actual workflow question"
            );
        }
        let before = fixture.events(&parent).await.len();
        let routed = fixture.routed_count(&parent).await;
        let effects = observed.resumed.load(Ordering::SeqCst);
        let event_slots = fixture.event_slots().await;
        let models = observed.models.lock().unwrap().len();
        observed
            .cancel_answers
            .lock()
            .unwrap()
            .insert(parent.clone());
        let receipt = send(
            fixture,
            &parent,
            json!({"deliveryId":format!("plain-{command}"), "message":"Yes"}),
        )
        .await;
        let result = route_result(fixture, &parent, routed).await;
        assert_eq!(
            result["kind"], "cancel-turn",
            "actual answer routing: {command}"
        );
        let events = cancelled(fixture, &parent, before).await;
        assert_eq!(
            observed.resumed.load(Ordering::SeqCst),
            effects,
            "ctx.ask continuation must not run before parent hook cancellation"
        );
        let model_count = observed.models.lock().unwrap().len();
        assert_eq!(
            model_count, models,
            "cancelled answer must not admit another provider call: {command}"
        );
        let resolved = kind(&events[before..], "input.resolved");
        assert!(
            resolved
                .iter()
                .any(|e| serde_json::to_string(e).unwrap().contains(&request)),
            "ordinary cancellation settlement retires the actual question"
        );
        assert_subscribers(observed, &parent, "message.received");
        let runs = fixture
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!runs.has_more);
        for run in runs.data.iter().filter(|run| run.run_id != parent) {
            let journal =
                adam_workflow::store::load_all_events(fixture.engine.store().as_ref(), &run.run_id)
                    .await
                    .unwrap();
            assert!(
                !journal
                    .iter()
                    .filter(|event| event.slot > event_slots.get(&run.run_id).copied().unwrap_or(0))
                    .any(|event| matches!(&event.data,
                adam_workflow::EventData::HookReceived { payload, .. }
                    if payload.to_string().contains("\"optionId\":\"yes\""))),
                "no workflow answer hook or child inbox accepts the cancelled answer"
            );
        }
        let receipt_id = receipt["receipt"]["receiptId"].as_str().unwrap();
        assert!(
            !serde_json::to_string(&events).unwrap().contains(receipt_id),
            "private native acceptance evidence stays off the public stream"
        );
        if command == "open-local" {
            let called = kind(&events, "subagent.called");
            let child = called.first().unwrap()["data"]["childSessionId"]
                .as_str()
                .unwrap();
            let child_events = fixture.events(child).await;
            let question = kind(&child_events, "input.requested")
                .into_iter()
                .find(|event| request_id(event) == request)
                .unwrap();
            assert!(
                !child_events
                    .iter()
                    .any(|event| event["type"] == "turn.cancelled"
                        && event["data"]["turnId"] == question["data"]["turnId"]),
                "parent cancellation must not revive the ended child's T0"
            );
            let workflows: Vec<_> = runs
                .data
                .iter()
                .filter(|run| {
                    run.input["session"]["id"] == child && run.input["toolName"] == "worker"
                })
                .collect();
            assert!(!workflows.is_empty());
            let retired = workflows.iter().all(|run| run.status.is_terminal());
            eprintln!(
                "CASE_SCOPE local child Conversation already ended; workflow_retired={retired}; no child-turn-cancel claim"
            );
            let drivers: Vec<_> = runs
                .data
                .iter()
                .filter(|run| {
                    run.input["session"]["id"] == parent
                        && run.input["toolName"] == "delegate_local"
                })
                .collect();
            assert!(
                !drivers.is_empty() && drivers.iter().all(|run| run.status.is_terminal()),
                "actual blocking driver is retired before parent proceeds"
            );
        }
        later_input(fixture, &parent, observed).await;
        eprintln!("CASE_COMPLETED held Task text {command}: cancellation, retirement, later input");
    }
}

fn remote_opened(local: &str, kind: &str) -> Value {
    json!({"type":"interaction.opened","data":{"interactionId":local,
        "subject":{"callId":"remote-private-tool"},"request":{"kind":kind,
        "prompt":"Remote native interaction?","allowFreeform":false,
        "options":[{"id":"approve","label":"Approve"}]}}})
}
fn relay(create: &Value, name: &str, local: &str, kind: &str) -> Value {
    json!({"kind":"subagent-interaction","callId":create["body"]["callback"]["callId"],
        "childSessionId":format!("child-{name}"),"subagentName":name,
        "route":{"childContinuationToken":format!("child-token-{name}"),"inputSource":"session",
            "childSessionInbox":{"sessionId":format!("child-{name}")},
            "remote":{"name":"forged","url":"http://untrusted.invalid","sessionId":"wrong"}},
        "events":[remote_opened(local,kind)]})
}

pub(super) async fn remote(fixture: &runtime::Fixture, peer: &peer::Peer, observed: &Observations) {
    for (name, version) in [("remote2", 2), ("remote3", 3)] {
        let interactions: &[&str] = if version == 2 {
            &["question", "approval"]
        } else {
            &["question", "approval", "control", "control-approval"]
        };
        for (ordinal, interaction) in interactions.iter().copied().enumerate() {
            let parent = fixture.create(&format!("open-{name}-{interaction}")).await;
            let create = peer.create(name, ordinal).await;
            assert_eq!(
                create["body"]["protocolVersion"],
                if version == 2 { 3 } else { version },
                "current create offers supported version; peer selects retained protocol"
            );
            assert_eq!(create["authorization"], format!("Bearer fixture-{name}"));
            assert_eq!(
                create["body"]["forwardedPrincipal"]["current"]["principalId"],
                "alice"
            );
            let local = format!("native-{interaction}");

            let callback = fixture
                .callback(
                    &create,
                    relay(
                        &create,
                        name,
                        &local,
                        if interaction == "control" {
                            "question"
                        } else if interaction == "control-approval" {
                            "approval"
                        } else {
                            interaction
                        },
                    ),
                )
                .await;
            assert_eq!(callback.status, StatusCode::ACCEPTED);
            if version == 2 {
                tokio::time::timeout(Duration::from_secs(15), async {
                    loop {
                        if fixture
                            .engine
                            .store()
                            .list_steps(&parent)
                            .await
                            .unwrap()
                            .iter()
                            .any(|step| {
                                step.step_name == "runProxyRemoteInteraction"
                                    && step.status == adam_workflow::StepStatus::Completed
                            })
                        {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("actual unsupported-v3 callback decision must commit");
                assert!(
                    kind(&fixture.events(&parent).await, "input.requested").is_empty(),
                    "negotiated2 cannot gain v3 interaction authority"
                );
                assert!(
                    peer.answers(name).is_empty(),
                    "unsupported role sends no HTTP answer"
                );
                assert!(
                    fixture
                        .bindings(&parent)
                        .await
                        .iter()
                        .any(|record| record["kind"] == "versionedStarted"
                            && record["protocol_version"] == 2)
                );
                eprintln!("CASE_COMPLETED Current2 unsupported-v3 {interaction} negative");
                continue;
            }
            let requested = fixture.wait_event(&parent, "input.requested", 0).await;
            let request = request_id(&requested);
            fixture.assert_held_question(&parent, &request).await;
            let before = fixture.events(&parent).await.len();
            let routed = fixture.routed_count(&parent).await;
            let answers = peer.answers(name).len();
            let body = if interaction.starts_with("control") {
                json!({"deliveryId":format!("native-{name}-{interaction}"),
                    "inputResponses":[{"requestId":request,"optionId":"approve"}]})
            } else {
                json!({"deliveryId":format!("native-{name}-{interaction}"), "message":"Approve"})
            };
            assert_eq!(
                fixture
                    .send(&parent, body.clone(), Some("Bearer stranger"))
                    .await
                    .status,
                StatusCode::FORBIDDEN
            );
            assert_eq!(peer.answers(name).len(), answers);
            if !interaction.starts_with("control") {
                observed
                    .cancel_answers
                    .lock()
                    .unwrap()
                    .insert(parent.clone());
            }
            send(fixture, &parent, body).await;
            let result = route_result(fixture, &parent, routed).await;
            if !interaction.starts_with("control") {
                assert_eq!(result["kind"], "cancel-turn");
                let events = cancelled(fixture, &parent, before).await;
                assert_eq!(
                    peer.answers(name).len(),
                    answers,
                    "cancelled {interaction} sends no actual HTTP answer for Current {version}"
                );
                assert!(
                    !result
                        .to_string()
                        .contains("eve.runtime.subagents.answerReceipts"),
                    "cancelled route cannot fabricate a successful-forward association"
                );
                assert!(
                    kind(&events, "approval.settled")
                        .iter()
                        .all(|event| !event.to_string().contains("approved")),
                    "cancelled approval never credits approval"
                );
                assert_subscribers(observed, &parent, "message.received");
                later_input(fixture, &parent, observed).await;
            } else {
                assert_eq!(result["kind"], "remainder");
                let sent = peer.answers(name);
                assert_eq!(sent.len(), answers + 1, "uncancelled answer forwards once");
                let answer = &sent[answers];
                assert_eq!(
                    answer["body"]["answers"],
                    json!([{"interactionId":local,"optionId":"approve"}])
                );
                assert_eq!(answer["authorization"], format!("Bearer fixture-{name}"));
                assert_eq!(answer["definition"], name);
                assert_eq!(
                    answer["body"]["forwardedPrincipal"]["current"]["attributes"]["acceptedSource"],
                    "answer-owner"
                );
                assert!(
                    answer["body"]["idempotencyKey"]
                        .as_str()
                        .is_some_and(|key| !key.is_empty())
                );
                assert!(
                    !kind(&fixture.events(&parent).await, "input.requested").is_empty(),
                    "HTTP acceptance alone cannot invent child settlement"
                );
                if interaction == "control-approval" {
                    assert!(
                        result
                            .to_string()
                            .contains("eve.runtime.subagents.answerReceipts"),
                        "approved relay retains the real native acceptance association"
                    );
                }
            }
            let bindings = fixture.bindings(&parent).await;
            assert!(
                bindings
                    .iter()
                    .any(|binding| binding["kind"] == "versionedStarted"
                        && binding["protocol_version"] == version),
                "actual retained protocol: {bindings:?}"
            );
            eprintln!("CASE_COMPLETED Current{version} {interaction}");
        }
    }
}

async fn settled_producer(fixture: &runtime::Fixture, parent: &str, tool: &str) {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let runs = fixture
                .engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1000,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(!runs.has_more);
            let matching: Vec<_> = runs
                .data
                .iter()
                .filter(|run| run.input["session"]["id"] == parent && run.input["toolName"] == tool)
                .collect();
            if !matching.is_empty() && matching.iter().all(|run| run.status.is_terminal()) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual workflow producer settles at its durable boundary");
}

pub(super) async fn reports(fixture: &runtime::Fixture, observed: &Observations) {
    let parent = fixture.create("open-report").await;
    fixture.wait_event(&parent, "actions.requested", 0).await;
    let before = fixture.events(&parent).await.len();
    let models = observed.models.lock().unwrap().len();
    observed
        .cancel_reports
        .lock()
        .unwrap()
        .insert(parent.clone());
    observed.report_release.add_permits(1);
    fixture.wait_event(&parent, "action.partial", before).await;
    let events = cancelled(fixture, &parent, before).await;
    assert_subscribers(observed, &parent, "action.partial");
    assert_eq!(kind(&events, "action.partial").len(), 1);
    assert_eq!(observed.report_final.load(Ordering::SeqCst), 0);
    assert_eq!(observed.models.lock().unwrap().len(), models);
    assert!(!kind(&events, "action.result").iter().any(|event| {
        event
            .to_string()
            .contains("FINAL-MUST-NOT-REACH-CANCELLED-OWNER")
    }));
    let report = fixture
        .engine
        .store()
        .list_steps(&parent)
        .await
        .unwrap()
        .into_iter()
        .find(|step| step.step_name == "emitWorkflowToolRunReport")
        .unwrap();
    assert_eq!(report.status, adam_workflow::StepStatus::Completed);
    let durable = fixture
        .engine
        .store()
        .stream_chunks(&parent, "default", 0, 1024)
        .await
        .unwrap();
    assert!(
        durable
            .chunks
            .iter()
            .any(|bytes| serde_json::from_slice::<Value>(bytes)
                .is_ok_and(|e| e["type"] == "action.partial"
                    && e["data"]["result"]["output"] == "owner-progress"))
    );
    // Release the actual late producer, rather than proving only that a held gate stays held.
    observed.report_finish.add_permits(1);
    settled_producer(fixture, &parent, "report").await;
    later_input(fixture, &parent, observed).await;
    assert!(
        !observed
            .models
            .lock()
            .unwrap()
            .iter()
            .any(|request| request["results"]
                .to_string()
                .contains("FINAL-MUST-NOT-REACH-CANCELLED-OWNER")),
        "actual late workflow output never reaches a later provider request"
    );

    // A real background producer belongs to the old turn. Its late report has no capability
    // to cancel a later Conversation question whose turn has already settled.
    let background = fixture
        .create_in_mode("open-background", adam_protocol::RunMode::Conversation)
        .await;
    fixture.wait_event(&background, "session.waiting", 0).await;
    let next = fixture.events(&background).await.len();
    send(
        fixture,
        &background,
        json!({"message":"open-direct-after-background"}),
    )
    .await;
    let requested = fixture
        .wait_event(&background, "input.requested", next)
        .await;
    let boundary = fixture.events(&background).await.len();
    observed
        .cancel_reports
        .lock()
        .unwrap()
        .insert(background.clone());
    observed.background_release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let runs = fixture
                .engine
                .store()
                .list_runs(adam_workflow::ListRunsParams {
                    limit: 1000,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(!runs.has_more);
            let producer = runs
                .data
                .iter()
                .find(|run| {
                    run.input["session"]["id"] == background
                        && run.input["toolName"] == "background"
                })
                .unwrap();
            if fixture
                .engine
                .store()
                .list_steps(&producer.run_id)
                .await
                .unwrap()
                .iter()
                .any(|step| {
                    step.step_name == "resumeOwnerHook"
                        && step.status == adam_workflow::StepStatus::Completed
                        && step.input["message"]["kind"] == "report"
                        && step.input["message"]["update"] == "background-progress"
                })
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("actual background progress reaches its recorded task owner");
    let current = fixture.events(&background).await;
    assert!(kind(&current[boundary..], "turn.cancelled").is_empty());
    assert!(
        kind(&current[boundary..], "action.partial").is_empty(),
        "task-owned progress does not borrow Session report publication authority"
    );
    let effects = observed.resumed.load(Ordering::SeqCst);
    send(
        fixture,
        &background,
        json!({"inputResponses":[{"requestId":request_id(&requested),"optionId":"yes"}]}),
    )
    .await;
    fixture
        .wait_event(&background, "turn.completed", boundary)
        .await;
    assert_eq!(
        observed.resumed.load(Ordering::SeqCst),
        effects + 1,
        "the exact later question remains answerable after an ineligible report"
    );
    settled_producer(fixture, &background, "question").await;
    observed.background_finish.add_permits(1);
    settled_producer(fixture, &background, "background").await;
    let completed = fixture.events(&background).await;
    assert!(kind(&completed[boundary..], "turn.cancelled").is_empty());
    assert!(kind(&completed[boundary..], "action.partial").is_empty());
    assert!(
        !observed
            .hooks
            .lock()
            .unwrap()
            .iter()
            .any(|hook| hook["session"] == background
                && hook["subscriber"] == "cancel"
                && hook["accepted"] == true)
    );
    eprintln!(
        "CASE_COMPLETED task-owned background progress remains ineligible for Session cancellation"
    );
}
