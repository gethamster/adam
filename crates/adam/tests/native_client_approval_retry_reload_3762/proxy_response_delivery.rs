//! A real child approval response must retain ownership on the parent's public stream.
use super::*;
use adam_session::child_session_runtime::RoutedDelivery;
use adam_workflow::WorldStore;

const CHILD: &str = "agent";
const CHILD_REQUEST: &str = "PROXY-CHILD-APPROVED-CHANGE";
pub(super) const CHILD_DONE: &str = "PROXY-CHILD-DONE";
pub(super) const PARENT_DONE: &str = "PROXY-PARENT-DONE";

#[derive(Clone, Copy, Debug)]
pub(super) enum Ownership {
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
            }) && events.last().is_some_and(|event| {
                // A parent that owns the call holds its turn on the approval; a background
                // parent has already ended its turn.
                event["type"] == "session.waiting" || event["type"] == "input.requested"
            }) {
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

pub(super) fn independent_source_app(
    app: TestApp,
    observed: Arc<Observations>,
    ownership: Ownership,
) -> TestApp {
    independent_source_app_with_gate(app, observed, ownership, None)
}

pub(super) fn independent_source_app_with_gate(
    mut app: TestApp,
    observed: Arc<Observations>,
    ownership: Ownership,
    gate: Option<Arc<tokio::sync::Notify>>,
) -> TestApp {
    use adam_definitions::agent::{
        AgentDefinition, Experimental, WorkflowConfig, WorkflowRetention,
    };
    if matches!(ownership, Ownership::GeneratedProgram) {
        app = app.with_tool(
            "workflow",
            adam::tools::workflow(adam::tools::WorkflowToolOptions::default()).unwrap(),
        );
    }
    for name in ["ask_alice", "ask_bob"] {
        let effects = observed.clone();
        let execute: adam_definitions::tool::WorkflowToolExecuteFn = Arc::new(move |_, ctx| {
            let effects = effects.clone();
            Box::pin(async move {
                ctx.ask(adam_definitions::tool::ToolInputRequest {
                    allow_freeform: Some(false),
                    display: None,
                    options: Some(vec![adam_protocol::input::InputOption {
                        id: "continue".into(),
                        label: "Continue".into(),
                        description: None,
                        style: None,
                    }]),
                    prompt: format!("Continue {name}?"),
                })
                .await?;
                effects.effects.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!({"source":name,"done":true})))
            })
        });
        app = app.with_tool(
            name,
            adam_test_runtime::workflow_tool(
                &format!("independent-relay/{name}"),
                name,
                json!({"type":"object","properties":{},"additionalProperties":false}),
                false,
                execute,
            ),
        );
    }
    let respond = Arc::new(move |request: adam_model::mock::MockModelRequest| {
        observed.models.fetch_add(1, Ordering::SeqCst);
        let child = request.user_messages.iter().any(|message| {
            message.starts_with("You are the subagent \"agent\".")
                && message.ends_with(CHILD_REQUEST)
        });
        if child {
            if ["ask_alice", "ask_bob"].iter().all(|name| {
                request
                    .tool_results
                    .iter()
                    .any(|result| &result.name == name)
            }) {
                return MockModelResponse::from(CHILD_DONE);
            }
            if request.prior_model_calls > 0 {
                return MockModelResponse::from("The other source is still waiting.");
            }
            return MockModelResponse {
                tool_calls: ["ask_alice", "ask_bob"]
                    .into_iter()
                    .map(|name| MockModelToolCall {
                        id: Some(format!("call-{name}")),
                        name: name.into(),
                        input: Some(json!({})),
                    })
                    .collect(),
                ..Default::default()
            };
        }
        if request
            .messages
            .iter()
            .any(|message| message.text.contains(CHILD_DONE))
        {
            return MockModelResponse::from(PARENT_DONE);
        }
        if request.prior_model_calls > 0 {
            return MockModelResponse::from("Waiting for both child sources.");
        }
        let (name, input) = match ownership {
            Ownership::Background => (CHILD, json!({"message":CHILD_REQUEST})),
            Ownership::GeneratedProgram => (
                "workflow",
                json!({"js":"return await ctx.agent(\"agent\", { message: \"PROXY-CHILD-APPROVED-CHANGE\" });"}),
            ),
        };
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                id: Some("delegate-sources".into()),
                name: name.into(),
                input: Some(input),
            }],
            ..Default::default()
        }
    });
    let model = MockModel::respond_async(move |request| {
        let respond = respond.clone();
        let gate = gate.clone();
        Box::pin(async move {
            let child = request.user_messages.iter().any(|message| {
                message.starts_with("You are the subagent \"agent\".")
                    && message.ends_with(CHILD_REQUEST)
            });
            if child
                && request.prior_model_calls == 0
                && let Some(gate) = gate
            {
                gate.notified().await;
            }
            Ok(respond(request))
        })
    });
    let app = app.with_model(Arc::new(model) as SharedModel);
    let mut agent = AgentDefinition::new(app.model.clone());
    agent.experimental = Some(Experimental {
        workflow: Some(WorkflowConfig {
            retention: Some(WorkflowRetention::Default),
            ..Default::default()
        }),
    });
    app.with_agent(agent)
}

pub(super) fn route_checkpoint_states(output: &Value) -> [Option<&Value>; 3] {
    [
        output.get("sessionState"),
        output.get("ok").and_then(|value| value.get("sessionState")),
        output
            .get("ok")
            .and_then(|value| value.get("transition"))
            .and_then(|value| value.get("sessionState")),
    ]
}

pub(super) async fn retained_source_checkpoint(
    fixture: &Fixture,
    parent: &str,
    a: &str,
    b: &str,
) -> adam_session::durable_session_store::DurableSessionState {
    bounded(async {
        loop {
            for step in fixture
                .database
                .list_steps(parent)
                .await
                .unwrap()
                .into_iter()
                .rev()
            {
                if step.status != adam_workflow::StepStatus::Completed {
                    continue;
                }
                let Some(output) = step.output else {
                    continue;
                };
                for candidate in route_checkpoint_states(&output).into_iter().flatten() {
                    let Ok(state) = serde_json::from_value::<
                        adam_session::durable_session_store::DurableSessionState,
                    >(candidate.clone()) else {
                        continue;
                    };
                    let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(
                        state.session_state(),
                    );
                    if state.session_id == parent
                        && routes.contains_key(a)
                        && routes.contains_key(b)
                    {
                        return state;
                    }
                }
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

pub(super) async fn child_question_sources(
    fixture: &Fixture,
    parent: &str,
) -> (String, String, String) {
    bounded(async {
        loop {
            let events = fixture.history(parent).await;
            let requested = matching(&events, "input.requested");
            let requests = requested
                .iter()
                .flat_map(|event| event["data"]["requests"].as_array().unwrap())
                .collect::<Vec<_>>();
            let find = |name: &str| {
                requests
                    .iter()
                    .find(|request| request["action"]["toolName"] == name)
                    .and_then(|request| request["requestId"].as_str())
                    .map(str::to_owned)
            };
            let called = matching(&events, "subagent.called");
            if let (Some(a), Some(b), Some(called)) =
                (find("ask_alice"), find("ask_bob"), called.first())
            {
                break (
                    called["data"]["childSessionId"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    a,
                    b,
                );
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_child_question_sources_survive_cold_reentry_in_both_owner_paths() {
    independent_child_question_sources(false).await;
}

/// After the cold restart, the child's relayed-input step loses its completion once after its
/// publication committed, so it runs again. The re-run adopts its own publication.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_child_question_sources_survive_a_relayed_input_step_running_again() {
    independent_child_question_sources(true).await;
}

async fn independent_child_question_sources(replay: bool) {
    for ownership in [Ownership::Background, Ownership::GeneratedProgram] {
        let directory = std::env::var_os("ADAM_3762_DIAGNOSTIC_OUTPUT")
            .map_or_else(tempfile::tempdir, tempfile::tempdir_in)
            .unwrap();
        let replayed = Arc::new(std::sync::Mutex::new(None));
        let armed = replayed.clone();
        let mut active = Some(
            Fixture::start_with_routes(
                move |app, observed| {
                    let mut app = independent_source_app(app, observed, ownership);
                    if !replay {
                        return app;
                    }
                    let original = app.store_wrapper.take().expect("actual SQLite wrapper");
                    app.with_store(move |inner| {
                        let store = Arc::new(adam_workflow::testing::ChaosStore::new(
                            original(inner),
                            usize::MAX,
                            adam_workflow::testing::ChaosMode::AfterCommit,
                        ));
                        store.arm_any_step_completion_failure("publishRelayedInput", 1);
                        *armed.lock().unwrap() = Some(store.clone());
                        store
                    })
                },
                false,
                Some(directory),
            )
            .await,
        );
        let checked = AssertUnwindSafe(async {
            let fixture = active.as_mut().expect("active native fixture");
            let client = super::end_control::client(fixture, Some("alice"));
            let created = bounded(client.sessions.create(
                UserContent::text("Delegate two independently owned questions."),
                SendTurnOptions::default(),
            ))
            .await
            .unwrap();
            let parent = created.session.session_id().to_owned();
            let (child, alice, bob) = child_question_sources(fixture, &parent).await;
            let original = retained_source_checkpoint(fixture, &parent, &alice, &bob).await;
            let owner_turn = original.emission_state.turn_id.clone();
            if matches!(ownership, Ownership::GeneratedProgram) {
                assert!(
                    !owner_turn.is_empty(),
                    "partial response requires an actual live parent turn"
                );
            }
            let before = adam_harness::proxy_input_requests::get_proxy_input_requests(
                original.session_state(),
            );
            assert_ne!(before[&alice].input_source, before[&bob].input_source);
            for id in [&alice, &bob] {
                assert!(
                    before[id]
                        .input_source
                        .as_ref()
                        .is_some_and(|source| !source.is_empty())
                );
                assert_eq!(
                    before[id].request_owner.as_ref().unwrap().child_session_id,
                    child
                );
            }
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
            let directory = fixture._directory.take().expect("retained SQLite fixture");
            active.take().expect("active native fixture").close().await;
            active = Some(
                Fixture::start_with_routes(
                    move |app, observed| independent_source_app(app, observed, ownership),
                    false,
                    Some(directory),
                )
                .await,
            );
            let fixture = active.as_ref().expect("cold native fixture");
            let cold_state = retained_source_checkpoint(fixture, &parent, &alice, &bob).await;
            assert_eq!(cold_state.emission_state.turn_id, owner_turn);
            let cold = adam_harness::proxy_input_requests::get_proxy_input_requests(
                cold_state.session_state(),
            );
            assert_eq!(cold[&alice], before[&alice]);
            assert_eq!(cold[&bob], before[&bob]);
            let http = reqwest::Client::builder().no_proxy().build().unwrap();
            let answer =
                |id: String| {
                    let http = http.clone();
                    let url = format!("{}/eve/v1/session/{parent}", fixture.host);
                    async move {
                        let accepted = bounded(
                    http.post(url)
                        .header(HEADER, "alice")
                        .json(&json!({"inputResponses":[{"requestId":id,"optionId":"continue"}]}))
                        .send(),
                )
                .await
                .unwrap();
                        assert_eq!(accepted.status(), reqwest::StatusCode::ACCEPTED);
                    }
                };
            let prior_steps = fixture
                .database
                .list_steps(&parent)
                .await
                .unwrap()
                .into_iter()
                .filter(|step| step.status == adam_workflow::StepStatus::Completed)
                .map(|step| step.step_id)
                .collect::<std::collections::BTreeSet<_>>();
            if matches!(ownership, Ownership::GeneratedProgram) {
                let client = super::end_control::client(fixture, Some("alice"));
                let session = client.sessions.attach(parent.clone(), None).unwrap();
                let accepted = bounded(session.respond(
                    vec![InputResponse {
                        request_id: alice.clone(),
                        option_id: Some("continue".into()),
                        text: None,
                    }],
                    RespondTurnOptions::default(),
                ))
                .await
                .unwrap();
                let delivery_id = accepted
                    .delivery_id
                    .clone()
                    .expect("actual accepted answer receipt");
                let answered: Vec<_> = bounded(accepted.events().collect::<Vec<_>>())
                    .await
                    .into_iter()
                    .collect::<Result<_, _>>()
                    .unwrap();
                // The turn stays held on B, so A's response ends at its own resolution
                // rather than at a new session boundary.
                assert!(
                    matches!(
                        answered.last().map(|event| &event.body),
                        Some(adam_protocol::StreamEventBody::InputResolved(_))
                    ),
                    "A's actual client response ends at its own resolution before B is answered"
                );
                let resolutions = answered
                    .iter()
                    .filter_map(|event| match &event.body {
                        adam_protocol::StreamEventBody::InputResolved(data) => Some((event, data)),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    resolutions
                        .iter()
                        .flat_map(|(_, data)| &data.resolutions)
                        .filter(|resolution| resolution.request_id == alice)
                        .count(),
                    1
                );
                assert!(
                    !resolutions
                        .iter()
                        .flat_map(|(_, data)| &data.resolutions)
                        .any(|resolution| resolution.request_id == bob)
                );
                for event in answered.iter().filter(|event| {
                    matches!(
                        event.body,
                        adam_protocol::StreamEventBody::InputResolved(_)
                            | adam_protocol::StreamEventBody::SessionWaiting(_)
                    )
                }) {
                    assert!(
                        event
                            .meta
                            .as_ref()
                            .and_then(|meta| meta.delivery_ids.as_ref())
                            .is_some_and(|ids| ids.contains(&delivery_id)),
                        "rest/resolution belongs to A's actual accepted delivery"
                    );
                }
                assert!(!answered.iter().any(|event| matches!(
                    event.body,
                    adam_protocol::StreamEventBody::TurnCompleted(_)
                        | adam_protocol::StreamEventBody::TurnFailed(_)
                )));
            } else {
                // A completed Background parent has no same-turn legacy rest boundary.
                // Preserve its native routing/cold proof; modern no-live Applied is separate.
                answer(alice.clone()).await;
            }
            bounded(async {
                loop {
                    if fixture.observed.effects.load(Ordering::SeqCst) == 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
            if matches!(ownership, Ownership::GeneratedProgram) {
                assert!(
                    !fixture
                        .history(&parent)
                        .await
                        .iter()
                        .any(|event| event["type"] == "turn.completed"
                            && event["data"]["turnId"] == owner_turn),
                    "A cannot finish the original held parent turn"
                );
            }
            bounded(async {
                loop {
                    for step in fixture.database.list_steps(&parent).await.unwrap() {
                        if step.status != adam_workflow::StepStatus::Completed
                            || prior_steps.contains(&step.step_id)
                        {
                            continue;
                        }
                        let Some(output) = step.output else {
                            continue;
                        };
                        for candidate in route_checkpoint_states(&output).into_iter().flatten() {
                            let Ok(state) = serde_json::from_value::<
                                adam_session::durable_session_store::DurableSessionState,
                            >(candidate.clone()) else {
                                continue;
                            };
                            let routes =
                                adam_harness::proxy_input_requests::get_proxy_input_requests(
                                    state.session_state(),
                                );
                            if state.session_id == parent
                                && !routes.contains_key(&alice)
                                && routes.get(&bob) == before.get(&bob)
                            {
                                assert_eq!(
                                    state.emission_state.turn_id, owner_turn,
                                    "A leaves the original parent turn held on B"
                                );
                                return;
                            }
                        }
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;

            assert!(
                !matching(&fixture.history(&child).await, "message.completed")
                    .iter()
                    .any(|event| event["data"]["message"] == CHILD_DONE)
            );
            answer(alice.clone()).await; // A stale answer cannot execute either source again.
            answer(bob.clone()).await;
            bounded(async {
                loop {
                    let events = fixture.history(&parent).await;
                    if matching(&events, "message.completed")
                        .iter()
                        .any(|event| event["data"]["message"] == PARENT_DONE)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 2);
            let child_events = fixture.history(&child).await;
            for name in ["ask_alice", "ask_bob"] {
                let id = format!("call-{name}");
                assert_eq!(
                    matching(&child_events, "actions.requested")
                        .iter()
                        .flat_map(|event| event["data"]["actions"].as_array().unwrap())
                        .filter(|action| action["callId"] == id)
                        .count(),
                    1
                );
                assert_eq!(
                    matching(&child_events, "action.result")
                        .iter()
                        .filter(|event| event["data"]["result"]["callId"] == id)
                        .count(),
                    1
                );
            }
            let events = fixture.history(&parent).await;
            for id in [&alice, &bob] {
                assert_eq!(
                    matching(&events, "input.requested")
                        .iter()
                        .flat_map(|event| event["data"]["requests"].as_array().unwrap())
                        .filter(|request| request["requestId"] == *id)
                        .count(),
                    1
                );
            }
            if replay {
                let store = replayed
                    .lock()
                    .unwrap()
                    .clone()
                    .expect("armed replay store");
                assert_eq!(
                    store.failures(),
                    1,
                    "the relayed-input completion was lost once"
                );
            }
        })
        .catch_unwind()
        .await;
        if let Some(fixture) = active.take() {
            fixture.close().await;
        }
        if let Err(panic) = checked {
            std::panic::resume_unwind(panic);
        }
    }
}
