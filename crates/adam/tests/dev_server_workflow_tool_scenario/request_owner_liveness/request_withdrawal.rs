use super::*;

#[derive(Clone, Copy, Debug)]
enum End {
    Success,
    Failure,
    Cancel,
    Clear,
    Reset,
    DescendantSuccess,
    DescendantCancel,
}

fn ending_question(
    name: &str,
    observed: Arc<Observed>,
    failure: bool,
) -> adam_definitions::tool::ToolDefinition {
    workflow_tool(
        &format!("native-request-withdrawal/{name}"),
        "Publish a real question before the producer ends.",
        json!({"type":"object","properties":{},"additionalProperties":false}),
        false,
        Arc::new(move |_, ctx| {
            let observed = observed.clone();
            Box::pin(async move {
                let finish = ctx.create_webhook(Default::default())?;
                finish.get_conflict().await?;
                {
                    let mut gates = observed.gates.lock().unwrap();
                    if !gates.iter().any(|gate| gate.token == finish.token()) {
                        gates.push(Gate {
                            phase: 1,
                            session: ctx.session().id.clone(),
                            turn: ctx.session().turn.id.clone(),
                            token: finish.token().into(),
                        });
                    }
                }
                let question = ctx.ask(adam_definitions::tool::ToolInputRequest {
                    prompt: "This question must close when its producer ends.".into(),
                    allow_freeform: Some(true),
                    display: None,
                    options: None,
                });
                let abort = ctx.abort();
                tokio::select! {
                    answer = question => {
                        assert_eq!(answer?.text.as_deref(), Some("continue"));
                        return Ok(ToolOutcome::Value(json!({"answered":true})));
                    },
                    result = finish.next() => { result?; },
                    _ = abort.cancelled() => return Err(adam_definitions::tool::ToolError::Cancelled),
                }
                if failure {
                    Err(adam_definitions::tool::ToolError::message(
                        "native producer failed after question publication",
                    ))
                } else {
                    Ok(ToolOutcome::Value(json!({"answered":true})))
                }
            })
        }),
    )
}

fn resolutions(events: &[Value], id: &str) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event["type"] == "input.resolved")
        .flat_map(|event| {
            event["data"]["resolutions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|resolution| resolution["requestId"] == id)
                .map(|resolution| json!({"resolution":resolution,"event":event["data"]}))
        })
        .collect()
}

async fn ended_question_is_settled(end: End) {
    let directory = directory();
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("withdrawal.sqlite"))
            .await
            .unwrap(),
    );
    let observed = Arc::new(Observed::default());
    let app = TestApp {
        name: "native-question-withdrawal".into(),
        tools: vec![(
            "question".into(),
            Arc::new(ending_question(
                "question",
                observed.clone(),
                matches!(end, End::Failure),
            )),
        )],
        ..owner_app(observed.clone())
    };
    let runtime = TestRuntime::start(app.with_store({
        let store = store.clone();
        move |_| store
    }))
    .await;
    let descendant = matches!(end, End::DescendantSuccess | End::DescendantCancel);
    let source = start(
        &runtime,
        if descendant {
            "OWNER start"
        } else {
            "OWNER block"
        },
    )
    .await;
    let gate = wait_gate(&observed, 1, 0).await;
    let question = wait_event(&runtime, &source, 0, "input.requested").await;
    let id = question["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(question["data"]["requests"][0]["kind"], "question");
    match end {
        End::Success | End::Failure | End::DescendantSuccess => {
            release(&runtime, &gate).await.unwrap();
        }
        End::Cancel => {
            runtime
                .runtime
                .dispatch_session(
                    &source,
                    adam_protocol::SessionCommand::Cancel(adam_protocol::CancelCommand {
                        turn_id: Some(gate.turn.clone()),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
        }
        End::DescendantCancel => {
            runtime
                .runtime
                .dispatch_session(
                    &source,
                    adam_protocol::SessionCommand::Cancel(adam_protocol::CancelCommand {
                        // `task_id` discards queued notifications; `tasks` stops owned work.
                        tasks: Some(true),
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
        }
        End::Clear => {
            runtime
                .runtime
                .dispatch_session(&source, adam_protocol::SessionCommand::Clear)
                .await
                .unwrap();
        }
        End::Reset => {
            runtime
                .runtime
                .dispatch_session(
                    &source,
                    adam_protocol::SessionCommand::Reset(Default::default()),
                )
                .await
                .unwrap();
        }
    }
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if !resolutions(&events(&runtime, &source).await, &id).is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{end:?} left the visible question without a terminal settlement"));
    let settled = resolutions(&events(&runtime, &source).await, &id);
    assert_eq!(settled.len(), 1, "{end:?}");
    assert_eq!(settled[0]["resolution"]["outcome"], "ignored");
    for field in ["sequence", "stepIndex", "turnId"] {
        assert_eq!(
            settled[0]["event"][field], question["data"][field],
            "exact shown question coordinates for {end:?}"
        );
    }
    wait_terminal_producer(&runtime, &gate).await;
    assert!(
        release(&runtime, &gate).await.is_err(),
        "ended producer callback must stay closed"
    );
    if !matches!(end, End::Reset) {
        answer(&runtime, &source, &question).await;
        let before = events(&runtime, &source).await.len();
        send(&runtime, &source, "OWNER after withdrawal").await;
        let ready = wait_event(&runtime, &source, before, "message.completed").await;
        assert!(ready.to_string().contains("OWNER_PARENT_READY"));
    }
    let final_events = events(&runtime, &source).await;
    assert_eq!(
        resolutions(&final_events, &id).len(),
        1,
        "late answer cannot resettle {end:?}"
    );
    assert_eq!(
        final_events
            .iter()
            .filter(|event| event["type"] == "input.requested")
            .count(),
        1,
        "late answer cannot reopen {end:?}"
    );
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn success_withdraws_own_question_once() {
    ended_question_is_settled(End::Success).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failure_withdraws_own_question_once() {
    ended_question_is_settled(End::Failure).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_withdraws_own_question_once() {
    ended_question_is_settled(End::Cancel).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clear_withdraws_own_question_once() {
    ended_question_is_settled(End::Clear).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reset_withdraws_own_question_once() {
    ended_question_is_settled(End::Reset).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn success_withdraws_descendant_question_once() {
    ended_question_is_settled(End::DescendantSuccess).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_withdraws_descendant_question_once() {
    ended_question_is_settled(End::DescendantCancel).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ending_one_run_keeps_the_other_runs_question_answerable() {
    let directory = directory();
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("withdrawal-scope.sqlite"))
            .await
            .unwrap(),
    );
    let ending = Arc::new(Observed::default());
    let survivor = Arc::new(Observed::default());
    let model = MockModel::respond(|request| {
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![
                    MockModelToolCall {
                        name: "ending".into(),
                        input: Some(json!({})),
                        id: Some("ending-call".into()),
                    },
                    MockModelToolCall {
                        name: "survivor".into(),
                        input: Some(json!({})),
                        id: Some("survivor-call".into()),
                    },
                ],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("BOTH_NATIVE_CALLS_SETTLED")
        }
    });
    let runtime = TestRuntime::start(
        TestApp::named("native-withdrawal-scope")
            .with_model(Arc::new(model))
            .with_tool("ending", ending_question("ending", ending.clone(), false))
            .with_tool(
                "survivor",
                ending_question("survivor", survivor.clone(), false),
            )
            .with_store({
                let store = store.clone();
                move |_| store
            }),
    )
    .await;
    let source = start(&runtime, "two independent workflow owners").await;
    let ending_gate = wait_gate(&ending, 1, 0).await;
    let survivor_gate = wait_gate(&survivor, 1, 0).await;
    let questions = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let questions: Vec<_> = events(&runtime, &source)
                .await
                .into_iter()
                .filter(|event| event["type"] == "input.requested")
                .collect();
            if questions.len() == 2 {
                return questions;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("both actual workflow owners publish their questions");
    let ending_question = questions
        .iter()
        .find(|event| event["data"]["requests"][0]["action"]["callId"] == "ending-call")
        .unwrap();
    let survivor_question = questions
        .iter()
        .find(|event| event["data"]["requests"][0]["action"]["callId"] == "survivor-call")
        .unwrap();
    let ended_id = ending_question["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap();
    let live_id = survivor_question["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap();
    release(&runtime, &ending_gate).await.unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while resolutions(&events(&runtime, &source).await, ended_id).is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("ended owner withdraws its own question");
    let current = events(&runtime, &source).await;
    assert_eq!(resolutions(&current, ended_id).len(), 1);
    assert!(
        resolutions(&current, live_id).is_empty(),
        "another owner in the same turn remains live"
    );
    answer(&runtime, &source, survivor_question).await;
    let completed = wait_event(&runtime, &source, current.len(), "message.completed").await;
    assert!(completed.to_string().contains("BOTH_NATIVE_CALLS_SETTLED"));
    let final_events = events(&runtime, &source).await;
    let ended = resolutions(&final_events, ended_id);
    let answered = resolutions(&final_events, live_id);
    assert_eq!(ended.len(), 1);
    assert_eq!(ended[0]["resolution"]["outcome"], "ignored");
    assert_eq!(answered.len(), 1);
    assert_eq!(answered[0]["resolution"]["outcome"], "answered");
    assert!(release(&runtime, &ending_gate).await.is_err());
    assert!(release(&runtime, &survivor_gate).await.is_err());
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ending_a_blocking_workflow_withdraws_its_claimed_child_question() {
    let directory = directory();
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("claimed-child.sqlite"))
            .await
            .unwrap(),
    );
    let outer = Arc::new(Observed::default());
    let child = Arc::new(Observed::default());
    let observation = outer.clone();
    let tool = workflow_tool(
        "native-request-withdrawal/outer",
        "Own a child until the workflow ends.",
        json!({"type":"object","properties":{},"additionalProperties":false}),
        false,
        Arc::new(move |_, ctx| {
            let observed = observation.clone();
            Box::pin(async move {
                let finish = ctx.create_webhook(Default::default())?;
                finish.get_conflict().await?;
                {
                    let mut gates = observed.gates.lock().unwrap();
                    if !gates.iter().any(|gate| gate.token == finish.token()) {
                        gates.push(Gate {
                            phase: 1,
                            session: ctx.session().id.clone(),
                            turn: ctx.session().turn.id.clone(),
                            token: finish.token().into(),
                        });
                    }
                }
                let invocation = ctx.agent(
                    "agent",
                    adam_definitions::tool::AgentInput {
                        message: "Ask the human before completing the child.".into(),
                        agent_id: None,
                        output_schema: None,
                    },
                );
                let abort = ctx.abort();
                tokio::select! {
                    result = invocation => { panic!("the unanswered child must remain claimed: {result:?}"); },
                    result = finish.next() => { result?; },
                    _ = abort.cancelled() => return Err(adam_definitions::tool::ToolError::Cancelled),
                }
                Ok(ToolOutcome::Value(json!({"outerEnded":true})))
            })
        }),
    );
    let model = MockModel::respond(|request| {
        use adam_context::ContextReaderExt;
        let child = adam_context::current_context().is_some_and(|ctx| {
            ctx.lock()
                .get(&adam_context::keys::PARENT_SESSION_KEY)
                .is_some()
        });
        let action = if child {
            Some(("question", "claimed-child-question"))
        } else if request.last_user_message.as_deref() == Some("START_CLAIMED")
            && request.tool_results.is_empty()
        {
            Some(("outer", "outer-call"))
        } else {
            None
        };
        if let Some((name, id)) = action {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall {
                    name: name.into(),
                    input: Some(json!({})),
                    id: Some(id.into()),
                }],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("CLAIM_ROOT_READY")
        }
    });
    let app = TestApp {
        name: "native-withdrawal-claimed-child".into(),
        tools: vec![
            ("outer".into(), Arc::new(tool)),
            (
                "question".into(),
                Arc::new(ending_question("question", child.clone(), false)),
            ),
        ],
        model_override: Some(Arc::new(model)),
        ..owner_app(outer.clone())
    };
    let runtime = TestRuntime::start(app.with_store({
        let store = store.clone();
        move |_| store
    }))
    .await;
    let source = start(&runtime, "START_CLAIMED").await;
    let outer_gate = wait_gate(&outer, 1, 0).await;
    let child_gate = wait_gate(&child, 1, 0).await;
    let question = wait_event(&runtime, &source, 0, "input.requested").await;
    let id = question["data"]["requests"][0]["requestId"]
        .as_str()
        .unwrap();
    assert_ne!(
        child_gate.session, source,
        "actual child session owns the unanswered work"
    );
    release(&runtime, &outer_gate).await.unwrap();
    let completed = wait_event(&runtime, &source, 0, "message.completed").await;
    assert!(completed.to_string().contains("CLAIM_ROOT_READY"));
    wait_terminal_producer(&runtime, &child_gate).await;
    let settled = resolutions(&events(&runtime, &source).await, id);
    assert_eq!(
        settled.len(),
        1,
        "ending the exact workflow withdraws its claimed child's question once"
    );
    assert_eq!(settled[0]["resolution"]["outcome"], "ignored");
    for field in ["sequence", "stepIndex", "turnId"] {
        assert_eq!(settled[0]["event"][field], question["data"][field]);
    }
    assert!(release(&runtime, &child_gate).await.is_err());
    answer(&runtime, &source, &question).await;
    let before = events(&runtime, &source).await.len();
    send(&runtime, &source, "after claimed child withdrawal").await;
    let ready = wait_event(&runtime, &source, before, "message.completed").await;
    assert!(ready.to_string().contains("CLAIM_ROOT_READY"));
    assert_eq!(resolutions(&events(&runtime, &source).await, id).len(), 1);
    runtime.shutdown().await;
}
