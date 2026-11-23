//! Exercises the actual admitted Task owner and authored-body routing on one native engine.
//! The host supplies owner messages between activations; no channel/model/provider is mocked.

mod support;

use std::sync::{Arc, Mutex};

use adam_definitions::tool::{ToolOutcome, WebhookOptions};
use adam_protocol::{JsonValue, WorkflowToolRunRef};
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::body::create_workflow_body_ref;
use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;
use adam_session::tools::workflow::{WorkflowToolRunInput, workflow_tool_run_workflow};
use adam_workflow::{HookOptions, StartOptions};
use futures::StreamExt as _;
use serde_json::json;
use support::World;

const RUN: &str = "task-ask-order";
const CONTROL: &str = "task-ask-control";

fn withdrawal(from: &WorkflowToolRunRef, token: &str) -> JsonValue {
    json!({"kind":"request","from":from,"replyTo":token,"request":{
        "kind":"authorization-request","event":{
            "kind":"subagent-authorization-event","callId":from.call_id,
            "childSessionId":from.run_id,"subagentName":from.tool_name,
            "event":{"type":"input.resolved","data":{
                "sequence":from.sequence,"stepIndex":from.step_index,"turnId":from.turn_id,
                "resolutions":[{"kind":"question","outcome":"ignored","requestId":token}]
            }}
        }
    }})
}

async fn scenario(answer_first: bool, retained_question: bool) {
    let world = World::new();
    let token = Arc::new(Mutex::new(None));
    let saved = token.clone();
    let workflow = "workflow//tests//taskAskOrderBody";
    register_workflow(
        workflow,
        Arc::new(move |_, ctx| {
            let token = saved.clone();
            Box::pin(async move {
                let reply = ctx.create_webhook(WebhookOptions::default())?;
                reply.get_conflict().await?;
                *token.lock().unwrap() = Some(reply.token().to_owned());
                // Keep the real body live; its first actual report reveals its installed owner route.
                let stream = futures::stream::once(async { Ok(json!("body marker")) })
                    .chain(futures::stream::pending());
                Ok(ToolOutcome::Stream(Box::pin(stream)))
            })
        }),
    );
    let parent_token = adam_protocol::inbox::session_command_hook_token("parent-session");
    let parent_hook = adam_protocol::inbox::session_inbox_hook_token(&parent_token);
    let sink_hook = parent_hook.clone();
    world
        .engine
        .registry()
        .register_fn("workflow//tests//taskAskParent", move |ctx, _| {
            let token = sink_hook.clone();
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some(token),
                    metadata: Some(json!({"sessionId":"parent-session"})),
                    is_system: true,
                    ..Default::default()
                });
                loop {
                    hook.next().await?;
                }
            })
        });
    world
        .engine
        .registry()
        .register_fn(workflow_tool_run_workflow_id(), |ctx, input| {
            Box::pin(workflow_tool_run_workflow(ctx, input))
        });
    world
        .engine
        .start(
            "workflow//tests//taskAskParent",
            JsonValue::Null,
            StartOptions {
                run_id: Some("parent-session".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let input: WorkflowToolRunInput = serde_json::from_value(json!({
        "callId":"call-1","hookToken":CONTROL,"input":{},"owner":{"inbox":"unused"},
        "session":{"auth":{"current":null,"initiator":null},"id":"parent-session",
            "turn":{"id":"turn-1","sequence":0}},
        "stepIndex":0,"toolName":"worker","workflowId":workflow,"execution":"background",
        "taskId":"task-1","initialView":{"taskId":"task-1",
            "metadata":{"kind":"tool","name":"worker"},"status":"working"}
    }))
    .unwrap();
    let from = create_workflow_body_ref(&input, RUN);
    world
        .engine
        .start(
            &workflow_tool_run_workflow_id(),
            serde_json::to_value(&input).unwrap(),
            StartOptions {
                run_id: Some(RUN.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    world.drive_frozen(RUN, 100).await;
    assert!(token.lock().unwrap().is_none(), "no body before Ready");
    world
        .engine
        .resume_hook(
            CONTROL,
            json!({"kind":"task-command","command":{"kind":"ready"}}),
        )
        .await
        .unwrap();
    world.drive_frozen(RUN, 100).await;
    let reply = token.lock().unwrap().clone().unwrap();
    let report = world
        .store
        .log()
        .into_iter()
        .find(|entry| {
            entry
                .payload
                .as_ref()
                .is_some_and(|p| p["kind"] == "report" && p["from"]["runId"] == RUN)
        })
        .expect("the real body sent a report");
    assert_eq!(
        report.token.as_deref(),
        Some(CONTROL),
        "body and answers share one committed inbox"
    );
    assert_eq!(
        report.payload.as_ref().unwrap()["from"],
        serde_json::to_value(&from).unwrap()
    );
    let question = json!({"kind":"request","from":from,"replyTo":reply,
        "request":{"kind":"ask","request":{"prompt":"Continue?","allowFreeform":true}}});
    // A copied envelope with a different admitted call cannot report or create a question.
    let notifications = world.store.resumes_of(&parent_hook).len();
    let mut foreign = question.clone();
    foreign["from"]["callId"] = json!("foreign-call");
    world.engine.resume_hook(CONTROL, foreign).await.unwrap();
    world.drive_frozen(RUN, 100).await;
    assert_eq!(world.store.resumes_of(&parent_hook).len(), notifications);
    let question_inbox = if retained_question {
        adam_session::tools::workflow::workflow::background_owner_channel_token(CONTROL)
    } else {
        CONTROL.to_owned()
    };
    world
        .engine
        .resume_hook(&question_inbox, question)
        .await
        .unwrap();
    world.drive_frozen(RUN, 100).await;
    assert!(world.store.resumes_of(&parent_hook).len() > notifications);
    let answer = json!({"kind":"input-response","taskId":"task-1",
        "childContinuationToken":reply,"inputResponses":[{"requestId":reply,"text":"answer"}],
        "workflowResponder":{"authenticator":"test","principalId":"human","principalType":"user"}});
    let withdraw = withdrawal(&from, &reply);
    for field in ["request", "coordinates", "source"] {
        let mut invalid = withdraw.clone();
        match field {
            "request" => {
                invalid["request"]["event"]["event"]["data"]["resolutions"][0]["requestId"] =
                    json!("another-ask")
            }
            "coordinates" => invalid["request"]["event"]["event"]["data"]["stepIndex"] = json!(99),
            _ => invalid["request"]["event"]["inputSource"] = json!("foreign-source"),
        }
        let before = world.store.resumes_of(&parent_hook).len();
        world.engine.resume_hook(CONTROL, invalid).await.unwrap();
        world.drive_frozen(RUN, 100).await;
        assert!(world.store.resumes_of(&reply).is_empty());
        assert_eq!(world.store.resumes_of(&parent_hook).len(), before);
    }
    // A Session's call-only interruption cannot cancel an admitted independent Task.
    let before_interrupt = world.store.resumes_of(&parent_hook).len();
    world
        .engine
        .resume_hook(CONTROL, json!({"kind":"interrupt"}))
        .await
        .unwrap();
    world.drive_frozen(RUN, 100).await;
    assert!(
        !world
            .engine
            .get_run(RUN)
            .status()
            .await
            .unwrap()
            .is_terminal()
    );
    assert_eq!(world.store.resumes_of(&parent_hook).len(), before_interrupt);
    assert!(world.store.resumes_of(&reply).is_empty());
    let messages = if answer_first {
        [answer, withdraw]
    } else {
        [withdraw, answer]
    };
    // Commit both before the next activation so scheduling cannot choose the winner.
    for message in messages {
        world.engine.resume_hook(CONTROL, message).await.unwrap();
    }
    world.drive_frozen(RUN, 100).await;
    let received: Vec<_> = world
        .store
        .resumes_of(&reply)
        .into_iter()
        .filter(|entry| !entry.faulted)
        .filter_map(|entry| entry.payload)
        .collect();
    assert!(!received.is_empty());
    if answer_first {
        assert_eq!(received[0]["text"], "answer");
        assert_eq!(received[0]["responder"]["principalId"], "human");
    } else {
        assert_eq!(received, vec![JsonValue::Null]);
    }
    let events = adam_workflow::store::load_all_events(world.engine.store().as_ref(), RUN)
        .await
        .unwrap();
    let deliveries = events.iter().filter(|event| matches!(&event.data,
        adam_workflow::model::EventData::StepCreated {step_name,..} if step_name=="deliverTaskInputResponses"
    )).count();
    assert_eq!(deliveries, usize::from(answer_first));
    // Native replay retains the same decision and cannot forward the late answer afterward.
    world.drive_frozen(RUN, 100).await;
    assert_eq!(
        world
            .store
            .resumes_of(&reply)
            .into_iter()
            .filter(|e| !e.faulted)
            .count(),
        received.len()
    );
    world
        .engine
        .cancel_run(RUN, Some("fixture complete".into()))
        .await
        .unwrap();
    world
        .engine
        .cancel_run("parent-session", Some("fixture complete".into()))
        .await
        .unwrap();
}

#[tokio::test]
async fn task_answers_and_withdrawals_follow_one_admitted_owner_order() {
    scenario(false, false).await;
    scenario(true, false).await;
    scenario(false, true).await;
}
