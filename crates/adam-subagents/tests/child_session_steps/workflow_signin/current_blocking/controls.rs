use super::*;

pub(super) async fn refuse_copied_reports(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    call: &JsonValue,
    required: &JsonValue,
    nested: bool,
) {
    let runs = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    let run = runs
        .data
        .iter()
        .find(|r| {
            r.input["callId"] == *call
                && r.input["taskId"].is_null()
                && r.input["session"]["id"] == id
        })
        .unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input.clone()).unwrap();
    let from = adam_session::tools::workflow::body::create_workflow_body_ref(&input, &run.run_id);
    let base = if nested {
        engine
            .store()
            .list_steps(id)
            .await
            .unwrap()
            .iter()
            .find(|s| {
                s.step_name == "admitNativeNestedWorkflowAuthorization"
                    && s.output.as_ref().is_some_and(|o| o["kind"] == "admitted")
            })
            .unwrap()
            .output
            .as_ref()
            .unwrap()["hookPayload"]
            .clone()
    } else {
        json!({"callId":from.call_id,"childSessionId":run.run_id,"subagentName":from.tool_name})
    };
    let mut invented = required.clone();
    invented["attemptId"] = json!("copied-blocking-signin");
    invented["description"] = json!("COPIED OPENING");
    let complete = json!({"name":required["name"],"attemptId":required["attemptId"],"turnId":from.turn_id,"sequence":from.sequence,"stepIndex":from.step_index,"outcome":"authorized"});
    let mut missing = complete.clone();
    missing.as_object_mut().unwrap().remove("attemptId");
    let mut wrong = complete.clone();
    wrong["turnId"] = json!("copied-turn");
    let mut reports = Vec::new();
    for (kind, data) in [
        ("authorization.required", invented),
        ("authorization.completed", complete.clone()),
        ("authorization.completed", missing),
        ("authorization.completed", wrong),
    ] {
        let mut event = base.clone();
        event["event"] = json!({"type":kind,"data":data});
        reports.push((event, from.clone()));
    }
    if nested {
        let mut child = base.clone();
        child["childSessionId"] = json!("copied-child-session");
        reports.push((child, from.clone()));
        let mut name = base.clone();
        name["subagentName"] = json!("copied-child-name");
        reports.push((name, from.clone()));
        let mut parent_run = from.clone();
        parent_run.run_id = "copied-parent-run".into();
        reports.push((base.clone(), parent_run));
        let mut parent_call = from.clone();
        parent_call.call_id = "copied-parent-call".into();
        let mut outcome = base.clone();
        outcome["event"] = json!({"type":"authorization.completed","data":complete});
        reports.push((outcome, parent_call));
    }
    let refusal_count = reports.len();
    for (event, from) in reports {
        let event = serde_json::from_value(event).unwrap();
        let message = adam_protocol::WorkflowToolRunMessage::Request(
            adam_protocol::WorkflowToolRunRequestMessage {
                from,
                input_source: None,
                request_owner: None,
                request_coordinates: None,
                reply_to: "copied-private-ack".into(),
                request: adam_protocol::WorkflowToolRequest::Authorization { event },
            },
        );
        engine
            .resume_hook(&input.owner.inbox, serde_json::to_value(message).unwrap())
            .await
            .unwrap();
    }
    let refused = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(|s| {
                    s.step_name
                        == if nested {
                            "admitNativeNestedWorkflowAuthorization"
                        } else {
                            "admitNativeWorkflowAuthorization"
                        }
                        && s.status == adam_workflow::StepStatus::Completed
                        && s.output.as_ref().is_some_and(|o| o["kind"] == "refused")
                })
                .count()
                >= refusal_count
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let notices = events(runtime, id).await;
    assert!(
        refused.is_ok(),
        "copied child coordinates or parent identity bypassed native admission; required={}, completed={}",
        notices
            .iter()
            .filter(|e| e["type"] == "authorization.required")
            .count(),
        notices
            .iter()
            .filter(|e| e["type"] == "authorization.completed")
            .count()
    );
    let current = lines(runtime, id).await;
    assert_eq!(
        facts(&current)
            .iter()
            .filter(|f| f["type"] == "interaction.opened")
            .count(),
        1
    );
    assert!(
        !facts(&current)
            .iter()
            .any(|f| f["type"] == "interaction.settled" || f["type"] == "turn.settled")
    );
    let legacy = events(runtime, id).await;
    assert_eq!(
        legacy
            .iter()
            .filter(|e| e["type"] == "authorization.required")
            .count(),
        1
    );
    assert!(
        !legacy
            .iter()
            .any(|e| e["type"] == "authorization.completed")
    );
    assert_eq!(COMPLETIONS.load(Ordering::SeqCst), 0);
}

pub(super) fn signin_source_summary(value: &JsonValue) -> JsonValue {
    match value {
        JsonValue::Object(object) => JsonValue::Object(
            object
                .iter()
                .filter(|(key, _)| {
                    matches!(
                        key.as_str(),
                        "data"
                            | "message"
                            | "reason"
                            | "interactionId"
                            | "relayRouting"
                            | "relayAdmission"
                            | "answers"
                            | "remaining"
                            | "requests"
                            | "resolutions"
                            | "disposition"
                            | "requestId"
                            | "response"
                            | "text"
                            | "outcome"
                            | "subject"
                            | "scope"
                            | "route"
                            | "type"
                            | "callId"
                            | "childSessionId"
                            | "subagentName"
                            | "turnId"
                            | "sequence"
                            | "stepIndex"
                            | "attemptId"
                            | "name"
                            | "from"
                            | "execution"
                            | "taskId"
                            | "runId"
                            | "kind"
                            | "request"
                            | "inputSource"
                            | "requestOwner"
                            | "requestCoordinates"
                            | "event"
                            | "hookPayload"
                            | "toolName"
                            | "sessionId"
                            | "parentSessionId"
                            | "caller"
                            | "ok"
                            | "owner"
                            | "ownerId"
                            | "parentTurnId"
                            | "agentId"
                            | "turnCaller"
                    )
                })
                .map(|(key, value)| (key.clone(), signin_source_summary(value)))
                .collect(),
        ),
        JsonValue::Array(values) => {
            JsonValue::Array(values.iter().take(32).map(signin_source_summary).collect())
        }
        other => other.clone(),
    }
}

pub(super) async fn refuse_retired_nested_report(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    attempt: &JsonValue,
) {
    let steps = engine.store().list_steps(id).await.unwrap();
    let refused = |s: &&adam_workflow::Step| {
        s.step_name == "admitNativeNestedWorkflowAuthorization"
            && s.output.as_ref().is_some_and(|o| o["kind"] == "refused")
    };
    let count = steps.iter().filter(refused).count();
    let source = steps
        .iter()
        .find(|s| {
            s.step_name == "admitNativeNestedWorkflowAuthorization"
                && s.output.as_ref().is_some_and(|o| {
                    o["kind"] == "admitted"
                        && o["hookPayload"]["event"]["type"] == "authorization.required"
                })
        })
        .unwrap();
    let mut report: adam_protocol::WorkflowToolRunRequestMessage =
        serde_json::from_value(source.input["message"].clone()).unwrap();
    report.reply_to = "copied-retired-ack".into();
    let run = engine.store().get_run(&report.from.run_id).await.unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input).unwrap();
    engine
        .resume_hook(
            &input.owner.inbox,
            serde_json::to_value(adam_protocol::WorkflowToolRunMessage::Request(report)).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(refused)
                .count()
                > count
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let snapshot = lines(runtime, id).await;
    let current = facts(&snapshot);
    assert_eq!(
        current
            .iter()
            .filter(|f| f["type"] == "interaction.opened" && f["data"]["interactionId"] == *attempt)
            .count(),
        1
    );
    assert_eq!(current.iter().filter(|f|f["type"]=="interaction.settled" && f["data"]["interactionId"]==*attempt).count(),1);
    assert_eq!(
        events(runtime, id)
            .await
            .iter()
            .filter(|e| e["type"] == "authorization.required" && e["data"]["attemptId"] == *attempt)
            .count(),
        1
    );
}

pub(super) async fn dump_question_sources(engine: &Arc<Engine>, runtime: &Arc<SessionRuntime>) {
    let runs = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    let mut output = Vec::new();
    for run in runs.data.iter().filter(|r| {
        r.workflow_name == adam_protocol::stable_workflow_names::workflow_entry_workflow_id()
    }) {
        let current = lines(runtime, &run.run_id).await;
        let steps = engine.store().list_steps(&run.run_id).await.unwrap();
        output.push(json!({"run":run.run_id,"facts":facts(&current).iter().filter(|f|f["type"].as_str().is_some_and(|t|t.starts_with("interaction.")||t=="turn.settled")).map(|f|signin_source_summary(f)).collect::<Vec<_>>(),"steps":steps.iter().filter(|s|matches!(s.step_name.as_str(),"routeProxiedDeliver"|"publishRelayedInput"|"runProxySubagentEvent"|"admitNativeWorkflowAuthorization"|"admitNativeNestedWorkflowAuthorization")||s.step_name.contains("Relay")||s.step_name.contains("NestedQuestion")).map(|s|json!({"name":s.step_name,"status":s.status,"error":s.error,"input":signin_source_summary(&s.input),"output":signin_source_summary(s.output.as_ref().unwrap_or(&JsonValue::Null))})).collect::<Vec<_>>()}));
    }
    eprintln!("nested_question_sources={}", json!(output));
}

pub(super) async fn current_answer(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    request: &str,
    text: &str,
) -> adam_channel::delivery::Delivery {
    current_answers(runtime, id, &[(request, text)]).await
}
pub(super) async fn current_answers(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    answers: &[(&str, &str)],
) -> adam_channel::delivery::Delivery {
    let accepted = runtime
        .dispatch_delivery_session(
            id,
            adam_channel::delivery::DeliveryCommand::Respond(adam_protocol::SendCommand {
                auth: Some(Some(actor())),
                payload: adam_protocol::DeliverPayload {
                    input_responses: Some(
                        answers
                            .iter()
                            .map(|(request, text)| {
                                serde_json::from_value(json!({"requestId":request,"text":text}))
                                    .unwrap()
                            })
                            .collect(),
                    ),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    adam_channel::delivery::create_delivery(accepted, runtime.clone()).unwrap()
}
pub(super) async fn refuse_copied_question_answers(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    a: &str,
    b: &str,
) {
    let steps = engine.store().list_steps(id).await.unwrap();
    let request = steps
        .iter()
        .filter_map(|s| {
            s.output
                .as_ref()?
                .get("relayAdmission")?
                .get("requests")?
                .as_array()
        })
        .flatten()
        .find(|r| r["request"]["requestId"] == a)
        .unwrap()
        .clone();
    let request: adam_session::child_session_runtime::NativeRelayRequest =
        serde_json::from_value(request).unwrap();
    let envelope = steps
        .iter()
        .find_map(|s| {
            s.output
                .as_ref()
                .filter(|o| {
                    s.step_name == "admitNativeNestedWorkflowAuthorization"
                        && o["kind"] == "admitted"
                })
                .map(|o| o["hookPayload"].clone())
        })
        .unwrap();
    let run = engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap()
        .data
        .into_iter()
        .find(|r| r.input["session"]["id"] == id && r.input["toolName"] == "nested_person")
        .unwrap();
    let body: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input).unwrap();
    let from = adam_session::tools::workflow::body::create_workflow_body_ref(&body, &run.run_id);
    let data = json!({"turnId":request.event.turn_id,"sequence":request.event.sequence,"stepIndex":request.event.step_index,"resolutions":[{"requestId":a,"kind":"question","outcome":"answered","response":{"requestId":a,"text":"COPIED QUESTION ANSWER"}}]});
    let mut event = envelope;
    // Authorizations arrive before the owner adds its workflow-run namespace.
    let source: JsonValue =
        serde_json::from_str(request.route.input_source.as_ref().unwrap()).unwrap();
    event["inputSource"] = source[2].clone();
    event["event"] = json!({"type":"input.resolved","data":data});
    let mut child = event.clone();
    child["childSessionId"] = json!("copied-child");
    let mut identity = from.clone();
    identity.call_id = "copied-parent-question".into();
    let mut mismatch = event.clone();
    mismatch["event"]["data"]["resolutions"][0]["response"]["requestId"] = json!(b);
    for (event, from) in [
        (event.clone(), from.clone()),
        (child, from.clone()),
        (event, identity),
        (mismatch, from),
    ] {
        let message = adam_protocol::WorkflowToolRunMessage::Request(
            adam_protocol::WorkflowToolRunRequestMessage {
                from,
                input_source: None,
                request_owner: None,
                request_coordinates: None,
                reply_to: "copied-question-ack".into(),
                request: adam_protocol::WorkflowToolRequest::Authorization {
                    event: serde_json::from_value(event).unwrap(),
                },
            },
        );
        engine
            .resume_hook(&body.owner.inbox, serde_json::to_value(message).unwrap())
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(|s| {
                    s.step_name == "admitNativeNestedQuestionAck"
                        && s.output.as_ref().is_some_and(|o| o["kind"] == "refused")
                })
                .count()
                >= 4
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("copied question answer did not refuse");
    let current = lines(runtime, id).await;
    assert!(
        !facts(&current)
            .iter()
            .any(|f| f["type"] == "interaction.settled"
                && (f["data"]["interactionId"] == a || f["data"]["interactionId"] == b))
    );
    assert!(
        !events(runtime, id)
            .await
            .iter()
            .any(|e| e["type"] == "input.resolved")
    );
}

pub(super) async fn assert_child_opened(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
    turn: &JsonValue,
) {
    let steps = engine.store().list_steps(id).await.unwrap();
    let admitted = steps
        .iter()
        .find_map(|s| {
            s.output.as_ref().filter(|v| {
                s.step_name == "admitNativeNestedWorkflowAuthorization" && v["kind"] == "admitted"
            })
        })
        .expect("actual child authorization source");
    let child = admitted["childSessionId"].as_str().unwrap();
    let call = admitted["hookPayload"]["callId"].as_str().unwrap();
    let current = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let current = lines(runtime, id).await;
            if facts(&current)
                .iter()
                .any(|f| f["type"] == "child.opened" && f["data"]["sessionId"] == child)
            {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("actual native child has no current opening");
    let opened = facts(&current)
        .into_iter()
        .filter(|f| f["type"] == "child.opened" && f["data"]["sessionId"] == child)
        .collect::<Vec<_>>();
    assert_eq!(opened.len(), 1);
    assert_eq!(opened[0]["data"]["owner"]["callId"], call);
    assert_eq!(opened[0]["scope"]["turnId"], *turn);
    for kind in ["call.requested", "call.started"] {
        assert_eq!(
            facts(&current)
                .iter()
                .filter(|f| f["type"] == kind && f["data"]["callId"] == call)
                .count(),
            1,
            "{kind}"
        );
    }
    let slot = current
        .iter()
        .find(|line| {
            line["facts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["type"] == "child.opened" && f["data"]["sessionId"] == child)
        })
        .unwrap();
    let proof = adam_protocol::descendant_observation::recorded_child(slot, child).unwrap();
    assert_eq!(proof.call_id.as_deref(), Some(call));
    let position = current.iter().position(|line| line == slot).unwrap() as u64;
    let native = adam_channel::Runtime::get_session_history_record(runtime.as_ref(), id, position)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&native, slot);
    assert_eq!(
        adam_protocol::descendant_observation::recorded_child(&native, child)
            .unwrap()
            .call_id
            .as_deref(),
        Some(call)
    );
    assert!(
        adam_protocol::descendant_observation::recorded_child(&native, "copied-child").is_none()
    );
}

pub(super) async fn assert_child_lifecycle(
    runtime: &Arc<SessionRuntime>,
    id: &str,
    turn: &JsonValue,
    outer: &JsonValue,
    outcome: &str,
) {
    let current = lines(runtime, id).await;
    let current_facts = facts(&current);
    let openings: Vec<_> = current_facts
        .iter()
        .filter(|f| f["type"] == "child.opened")
        .collect();
    let [opening] = openings.as_slice() else {
        panic!("one actual native child opening is required")
    };
    let call = &opening["data"]["owner"]["callId"];
    assert_ne!(call, outer);
    assert_eq!(opening["scope"]["turnId"], *turn);
    for kind in ["call.requested", "call.started", "call.settled"] {
        let matching: Vec<_> = current_facts
            .iter()
            .filter(|f| f["type"] == kind && f["data"]["callId"] == *call)
            .collect();
        assert_eq!(matching.len(), 1, "{kind}");
        assert_eq!(matching[0]["scope"]["turnId"], *turn);
        if kind == "call.settled" {
            assert_eq!(matching[0]["data"]["outcome"], outcome);
        }
    }
}

pub(super) async fn refuse_copied_child_settlements(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
) {
    let steps = engine.store().list_steps(id).await.unwrap();
    let dispatch = steps
        .iter()
        .find(|s| {
            s.step_name == "dispatchTaskAgentInvocation"
                && s.output
                    .as_ref()
                    .is_some_and(|o| o.get("nativeStepId").is_some())
        })
        .unwrap();
    let original: adam_protocol::WorkflowToolRunRequestMessage =
        serde_json::from_value(dispatch.input["message"].clone()).unwrap();
    let current = lines(runtime, id).await;
    let opening = facts(&current)
        .into_iter()
        .find(|f| f["type"] == "child.opened")
        .unwrap();
    let result = adam_protocol::SubagentChildResult {
        background_task: None,
        call_id: opening["data"]["owner"]["callId"].as_str().unwrap().into(),
        is_error: None,
        kind: Default::default(),
        origin: Default::default(),
        outcome: adam_protocol::AgentTurnOutcome::Parked {
            result: adam_protocol::AgentTurnResult::Succeeded {
                output: json!("COPIED RESULT"),
            },
            usage_delta: Default::default(),
        },
        output: json!("COPIED RESULT"),
        subagent_name: opening["data"]["name"].as_str().unwrap().into(),
        usage: None,
    };
    let run = engine.store().get_run(&original.from.run_id).await.unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input).unwrap();
    for control in 0..4 {
        let mut message = original.clone();
        let mut result = result.clone();
        if control == 1 {
            message.from.call_id = "copied-outer-call".into();
        }
        if control == 2 {
            result.subagent_name = "copied-child-name".into();
        }
        if control == 3 {
            message.reply_to = "copied-settlement-ack".into();
        }
        message.request = adam_protocol::WorkflowToolRequest::Agent(
            adam_protocol::WorkflowToolAgentRequest::AgentSettled { result },
        );
        engine
            .resume_hook(
                &input.owner.inbox,
                serde_json::to_value(adam_protocol::WorkflowToolRunMessage::Request(message))
                    .unwrap(),
            )
            .await
            .unwrap();
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let steps = engine.store().list_steps(id).await.unwrap();
            if steps
                .iter()
                .filter(|s| {
                    s.step_name == "settleTaskAgentInvocation"
                        && s.output.as_ref().is_some_and(|o| {
                            o["nativeChildRefused"] == true
                                && o["ok"] == json!({"serializedContext":null,"sessionState":null})
                        })
                })
                .count()
                >= 4
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("copied child results released a live native child");
    assert!(
        !facts(&lines(runtime, id).await)
            .iter()
            .any(|f| f["type"] == "call.settled")
    );
}

pub(super) async fn refuse_repeated_child_settlement(
    engine: &Arc<Engine>,
    runtime: &Arc<SessionRuntime>,
    id: &str,
) {
    let steps = engine.store().list_steps(id).await.unwrap();
    let source = steps
        .iter()
        .find(|s| {
            s.step_name == "settleTaskAgentInvocation"
                && s.output.as_ref().is_some_and(|o| {
                    o.get("nativeStepId").is_some() && o["nativeChildRefused"] != true
                })
        })
        .unwrap();
    let message: adam_protocol::WorkflowToolRunRequestMessage =
        serde_json::from_value(source.input["message"].clone()).unwrap();
    let run = engine.store().get_run(&message.from.run_id).await.unwrap();
    let input: adam_session::tools::workflow::WorkflowToolRunInput =
        serde_json::from_value(run.input).unwrap();
    let before = lines(runtime, id).await;
    let refused = steps
        .iter()
        .filter(|s| {
            s.output
                .as_ref()
                .is_some_and(|o| o["nativeChildRefused"] == true)
        })
        .count();
    engine
        .resume_hook(
            &input.owner.inbox,
            serde_json::to_value(adam_protocol::WorkflowToolRunMessage::Request(message)).unwrap(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if engine
                .store()
                .list_steps(id)
                .await
                .unwrap()
                .iter()
                .filter(|s| {
                    s.output
                        .as_ref()
                        .is_some_and(|o| o["nativeChildRefused"] == true)
                })
                .count()
                > refused
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("repeated child settlement was not refused");
    assert_eq!(lines(runtime, id).await, before);
}
