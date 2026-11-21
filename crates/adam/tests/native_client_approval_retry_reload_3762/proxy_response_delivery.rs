//! A real child approval response must retain ownership on the parent's public stream.
use super::*;
use adam_session::child_session_runtime::RoutedDelivery;
use adam_workflow::WorldStore;

const CHILD: &str = "agent";
const CHILD_REQUEST: &str = "PROXY-CHILD-APPROVED-CHANGE";
const CHILD_DONE: &str = "PROXY-CHILD-DONE";
const PARENT_DONE: &str = "PROXY-PARENT-DONE";

#[derive(Clone, Copy, Debug)]
enum Ownership {
    Background,
    GeneratedProgram,
}

fn proxy_app(app: TestApp, observed: Arc<Observations>, ownership: Ownership) -> TestApp {
    let app = match ownership {
        Ownership::Background => app,
        Ownership::GeneratedProgram => app.with_tool(
            "workflow",
            adam::tools::workflow(adam::tools::WorkflowToolOptions::default())
                .expect("existing generated-program workflow tool"),
        ),
    };
    let model = MockModel::respond(move |request| {
        observed.models.fetch_add(1, Ordering::SeqCst);
        let is_child = request.user_messages.iter().any(|message| {
            message.starts_with("You are the subagent \"agent\".")
                && message.ends_with(CHILD_REQUEST)
        });
        if !is_child {
            if request
                .messages
                .iter()
                .any(|message| message.text.contains(CHILD_DONE))
            {
                return MockModelResponse::from(PARENT_DONE);
            }
            if request.prior_model_calls > 0 {
                return MockModelResponse::from("Waiting for the child's approved change.");
            }
            let (name, input) = match ownership {
                Ownership::Background => (CHILD, json!({"message":CHILD_REQUEST})),
                Ownership::GeneratedProgram => (
                    "workflow",
                    json!({"js":"return await ctx.agent(\"agent\", { message: \"PROXY-CHILD-APPROVED-CHANGE\" });"}),
                ),
            };
            return MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    id: Some("delegate-proxy".into()),
                    name: name.into(),
                    input: Some(input),
                }],
                ..Default::default()
            };
        }
        if request
            .tool_results
            .iter()
            .any(|result| result.name == TOOL)
        {
            return MockModelResponse::from(CHILD_DONE);
        }
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                id: Some(CALL.into()),
                name: TOOL.into(),
                input: Some(json!({"service":"api"})),
            }],
            ..Default::default()
        }
    });
    app.with_model(Arc::new(model) as SharedModel)
}

async fn parent_waiting_for_request(fixture: &Fixture, parent: &str) -> Vec<Value> {
    bounded(async {
        loop {
            let events = fixture.history(parent).await;
            if matching(&events, "input.requested").iter().any(|event| {
                event["data"]["requests"]
                    .as_array()
                    .is_some_and(|requests| {
                        requests
                            .iter()
                            .any(|request| request["action"]["toolName"] == TOOL)
                    })
            }) && events
                .last()
                .is_some_and(|event| event["type"] == "session.waiting")
            {
                return events;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

async fn proxy_journey(fixture: &Fixture, ownership: Ownership) {
    let page = fixture.store(None);
    bounded(page.send(
        UserContent::text("Delegate the approved change exactly once."),
        SendTurnOptions::default(),
    ))
    .await
    .unwrap();
    let parent = page.snapshot().session.unwrap().session_id;
    page.reset();
    let prefix = parent_waiting_for_request(fixture, &parent).await;
    let called = matching(&prefix, "subagent.called");
    assert_eq!(called.len(), 1, "{ownership:?}");
    assert_eq!(called[0]["data"]["name"], CHILD);
    let child = called[0]["data"]["childSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let requested = matching(&prefix, "input.requested");
    let proxy_request = requested
        .iter()
        .flat_map(|event| event["data"]["requests"].as_array().unwrap())
        .find(|request| request["action"]["toolName"] == TOOL)
        .unwrap()["requestId"]
        .as_str()
        .unwrap()
        .to_owned();
    let child_prefix = fixture.history(&child).await;
    let child_requested = matching(&child_prefix, "input.requested");
    assert_eq!(child_requested.len(), 1);
    let child_request = child_requested[0]["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let original_routes = bounded(async {
        loop {
            for step in fixture.database.list_steps(&parent).await.unwrap() {
                if step.status != adam_workflow::StepStatus::Completed {
                    continue;
                }
                let Some(output) = &step.output else {
                    continue;
                };
                for candidate in [
                    output.get("sessionState"),
                    output.get("ok").and_then(|value| value.get("sessionState")),
                ]
                .into_iter()
                .flatten()
                {
                    let Ok(state) = serde_json::from_value::<
                        adam_session::durable_session_store::DurableSessionState,
                    >(candidate.clone()) else {
                        continue;
                    };
                    if state.session_id != parent {
                        continue;
                    }
                    let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(
                        state.session_state(),
                    );
                    if let Some(route) = routes.get(&proxy_request) {
                        assert_eq!(route.kind, adam_protocol::InputRequestKind::ToolApproval);
                        if let Some(original) = &route.child_request_id {
                            assert_eq!(original, &child_request);
                        }
                        return routes;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await;

    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let accepted = bounded(
        http.post(format!("{}/eve/v1/session/{parent}", fixture.host))
            .header(HEADER, "bob")
            .json(&json!({"inputResponses":response(&proxy_request, "approve")}))
            .send(),
    )
    .await
    .unwrap();
    assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
    let accepted: Value = bounded(accepted.json()).await.unwrap();
    assert_eq!(accepted["sessionId"], parent);
    let delivery = accepted["deliveryId"]
        .as_str()
        .expect("the actual proxy response was accepted with its public delivery identity")
        .to_owned();
    assert!(!delivery.is_empty());

    let (parent_events, child_events) = bounded(async {
        loop {
            let child_events = fixture.history(&child).await;
            let parent_events = fixture.history(&parent).await;
            let child_done = matching(&child_events, "message.completed")
                .iter()
                .any(|event| event["data"]["message"] == CHILD_DONE);
            let parent_done = matching(&parent_events, "subagent.completed").len() == 1
                && matching(&parent_events, "message.completed")
                    .iter()
                    .any(|event| event["data"]["message"] == PARENT_DONE)
                && parent_events
                    .last()
                    .is_some_and(|event| event["type"] == "session.waiting");
            if child_done && parent_done {
                return (parent_events, child_events);
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(&parent_events[..prefix.len()], prefix.as_slice());
    assert_eq!(&child_events[..child_prefix.len()], child_prefix.as_slice());
    let child_delta = &child_events[child_prefix.len()..];
    let settled = matching(child_delta, "approval.settled");
    assert_eq!(settled.len(), 1);
    assert_eq!(settled[0]["data"]["requestId"], child_request);
    assert_eq!(settled[0]["data"]["outcome"], "approved");
    assert_eq!(settled[0]["data"]["responderPrincipalId"], "bob");
    let results = matching(child_delta, "action.result");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["data"]["result"]["callId"], CALL);
    assert_eq!(
        results[0]["data"]["result"]["output"],
        json!({"changed":"api"})
    );
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    let policies = fixture.observed.policies.lock().unwrap().clone();
    assert_eq!(policies.len(), 1);
    assert_eq!(policies[0].request, child_request);
    assert_eq!(policies[0].requester.as_deref(), Some("alice"));
    assert_eq!(policies[0].responder, "bob");
    assert_eq!(policies[0].decision, ApprovalResponseKind::Approve);
    for events in [&parent_events, &child_events] {
        assert!(matching(events, "session.failed").is_empty());
        assert!(matching(events, "turn.failed").is_empty());
    }
    let child_resolved = matching(child_delta, "input.resolved");
    assert!(
        child_resolved
            .iter()
            .any(|event| event["data"]["resolutions"]
                .as_array()
                .is_some_and(|items| items.iter().any(|item| item["requestId"] == child_request))),
        "the actual child resolves its own original request"
    );
    // Stream events are visible before the owning turn step commits its output.
    let steps = bounded(async {
        loop {
            let steps = fixture.database.list_steps(&parent).await.unwrap();
            if steps
                .iter()
                .filter_map(|step| step.output.as_ref())
                .any(|output| {
                    output["serializedContext"]["eve.turnDeliveryIds"]
                        .as_array()
                        .is_some_and(|ids| ids.contains(&json!(delivery)))
                })
            {
                return steps;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let routing_step = steps.iter().find(|step| {
        step.step_name == "routeProxiedDeliver"
            && step.input["delivery"]["deliveryMetadata"].as_array().is_some_and(|metadata| {
                metadata.iter().any(|entry| entry["deliveryId"] == delivery)
            })
            && step.input["delivery"]["payloads"].as_array().is_some_and(|payloads| {
                payloads.iter().any(|payload| payload["inputResponses"].as_array().is_some_and(|responses| {
                    responses.iter().any(|response| response["requestId"] == proxy_request)
                }))
            })
    }).expect("the parent's exact accepted delivery and proxy request were routed in a real durable step");
    let routed: RoutedDelivery = serde_json::from_value(
        routing_step
            .output
            .as_ref()
            .expect("committed routing result")["ok"]
            .clone(),
    )
    .expect("typed committed child-routing result");
    let RoutedDelivery::Remainder {
        transition,
        remainder,
    } = routed
    else {
        panic!("the successful approval answer cannot cancel the parent turn");
    };
    assert!(
        remainder.is_none(),
        "this answer belongs wholly to the child"
    );
    // Approval forwarding need not change the parent snapshot. A definitive child settlement
    // owns retirement; a returned snapshot must still retain the original approval here.
    if let Some(routed_state) = &transition.session_state {
        let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(
            routed_state.session_state(),
        );
        assert_eq!(
            routes, original_routes,
            "forwarding retains the native approval routes"
        );
    }
    let mut expected_routes = original_routes;
    expected_routes.shift_remove(&proxy_request);
    let completed_parent = bounded(async {
        loop {
            for step in fixture.database.list_steps(&parent).await.unwrap() {
                if step.step_name != "turnStep"
                    || step.status != adam_workflow::StepStatus::Completed
                {
                    continue;
                }
                let Some(output) = &step.output else {
                    continue;
                };
                if !output["serializedContext"]["eve.turnDeliveryIds"]
                    .as_array()
                    .is_some_and(|ids| ids.contains(&json!(delivery)))
                {
                    continue;
                }
                let state: adam_session::durable_session_store::DurableSessionState =
                    serde_json::from_value(output["sessionState"].clone()).unwrap();
                let current = adam_harness::proxy_input_requests::get_proxy_input_requests(
                    state.session_state(),
                );
                if !current.contains_key(&proxy_request) {
                    assert_eq!(
                        current, expected_routes,
                        "independent routes stay unchanged"
                    );
                    return step;
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let native = super::delivery_outcomes::native(fixture, &parent).await;
    let completed_slot = |id: &str| {
        native
            .iter()
            .find(|event| {
                event.correlation_id.as_deref() == Some(id)
                    && matches!(event.data, adam_workflow::EventData::StepCompleted { .. })
            })
            .unwrap()
            .slot
    };
    assert!(
        completed_slot(&completed_parent.step_id) > completed_slot(&routing_step.step_id),
        "the later actual parent checkpoint owns retirement after forwarding"
    );
    let boundary = parent_events.last().unwrap();
    assert!(
        boundary["meta"]["deliveryIds"]
            .as_array()
            .is_some_and(|ids| ids.contains(&json!(delivery))),
        "{ownership:?}: child completed with real auth, but the parent boundary lost accepted answer {delivery}: {boundary}"
    );
    assert!(
        steps
            .iter()
            .filter_map(|step| step.output.as_ref())
            .any(|output| {
                output["serializedContext"]["eve.turnDeliveryIds"]
                    .as_array()
                    .is_some_and(|ids| ids.contains(&json!(delivery)))
            }),
        "the parent must checkpoint accepted response ownership, not manufacture one event tag"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxied_child_approval_retains_accepted_delivery_in_both_parent_ownership_paths() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("adam_workflow::worker=error")
        .with_ansi(false)
        .with_test_writer()
        .try_init();
    for ownership in [Ownership::Background, Ownership::GeneratedProgram] {
        let fixture =
            Fixture::start_with(move |app, observations| proxy_app(app, observations, ownership))
                .await;
        let checked = AssertUnwindSafe(proxy_journey(&fixture, ownership))
            .catch_unwind()
            .await;
        fixture.close().await;
        if let Err(panic) = checked {
            std::panic::resume_unwind(panic);
        }
    }
}
