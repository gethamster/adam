//! Real Session owner/inbox and real authored blocking body; scripted model-step seam.
use super::*;
use adam_definitions::tool::ToolOutcome;
use adam_session::tools::registry::register_workflow;
use adam_session::tools::workflow::start::workflow_tool_run_workflow_id;

#[tokio::test]
async fn only_routed_leftover_text_interrupts_an_unfinished_workflow_once() {
    const BODY: &str = "workflow//session//steering-sleep";
    const RUN: &str = "session-steering-sleep";
    const CONTROL: &str = "session-steering-sleep-control";
    register_workflow(
        BODY,
        Arc::new(|_, ctx| {
            Box::pin(async move {
                ctx.sleep(86_400_000).await?;
                Ok(ToolOutcome::Value(json!("slept")))
            })
        }),
    );
    let script: Script = Arc::new(|call| {
        async move {
        if call.index == 0 {
            call.session.engine.start(&workflow_tool_run_workflow_id(), json!({
                "callId":"sleep-call", "hookToken":CONTROL,"input":{},
                "owner":{"inbox":session_inbox_hook_token(TOKEN)},
                "session":{"auth":{"current":null,"initiator":null},"id":"session-1",
                    "turn":{"id":"turn_0","sequence":0}},
                "stepIndex":0,"toolName":"sleeper","workflowId":BODY,"execution":"blocking"
            }), adam_workflow::StartOptions {run_id:Some(RUN.into()),..Default::default()}).await.unwrap();
            support::pump(&call.session.engine, RUN).await;
            let mut durable = adam_session::durable_session_store::read_durable_session(&call.input.session_state)?;
            let run = serde_json::from_value(json!({
                "lifetime":"turn","callId":"sleep-call","toolName":"sleeper",
                "origin":{"turnId":"turn_0","stepIndex":0},
                "address":{"runId":RUN,"hookToken":CONTROL}
            })).unwrap();
            durable.state = adam_tasks::register_workflow_tool_run(durable.state.as_ref(), run).unwrap();
            let background = serde_json::from_value(json!({
                "lifetime":"session","callId":"task-call","toolName":"task",
                "origin":{"turnId":"turn_0","stepIndex":0},
                "address":{"runId":"independent-task","hookToken":"independent-task-control"},
                "task":{"metadata":{"kind":"tool","name":"task"},"taskId":"independent-task",
                    "dispatchContext":{"auth":{"current":null,"initiator":null}}}
            })).unwrap();
            durable.state = adam_tasks::register_workflow_tool_run(durable.state.as_ref(), background).unwrap();
            // The Children fixture consumes the Task-owned answer, including its button label.
            call.session.accept(json!({"kind":"deliver","taskDeliveryId":"owned-answer",
                "payloads":[{"message":"button label must not steer","inputResponses":[{"requestId":"q","text":"yes"}]}]})).await;
            call.session.accept(json!({"kind":"deliver","turnPolicy":"queue","payloads":[{"message":"later turn"}]})).await;
            call.session.accept(delivery("First correction")).await;
            call.session.accept(delivery("Second correction")).await;
            let mut result = step_result(&call.input, json!({"action":"park",
                "hasPendingAuthorization":false,"hasPendingInputBatch":false,
                "pendingCoordinationCallIds":["sleep-call"]}))?;
            result.fields.session_state = adam_session::durable_session_store::replace_durable_session_snapshot(&call.input.session_state, &durable);
            Ok(result)
        } else {
            assert_eq!(call.index,1);
            assert!(!abort_of(&call.input).is_cancelled());
            assert_eq!(delivered_messages(&call.input), json!(["First correction","Second correction"]));
            let results = &call.input.input.as_ref().unwrap().runtime_results.as_ref().unwrap().results;
            assert_eq!(results.len(),1);
            let value=serde_json::to_value(&results[0]).unwrap();
            assert_eq!(value["output"],json!({"interrupted":true}));
            let controls=call.session.store.resumes_of(CONTROL);
            assert_eq!(controls.len(),1,"repeated steering sends one interruption");
            assert_eq!(controls[0].payload,Some(json!({"kind":"interrupt"})));
            assert!(call.session.store.resumes_of("independent-task-control").is_empty());
            step_result(&call.input,json!({"action":"done","output":"corrected"}))
        }
    }.boxed()
    });
    let run = run_turn(script, Some(deliver_payload(delivery("Start")))).await;
    assert!(
        run.failures.is_empty(),
        "{:?}; error {:?}",
        run.failures,
        run.error
    );
    assert_eq!(run.outcome["kind"], "done", "{:?}", run.error);
    assert_eq!(run.calls, 2);
    assert_eq!(run.cancelled_descendants, 0);
    assert!(!run.routed_deliveries.is_empty());
    assert!(
        run.routed_deliveries
            .iter()
            .all(|delivery| delivery.task_delivery_id.as_deref() == Some("owned-answer"))
    );
    assert_eq!(run.next["delivery"]["payloads"][0]["message"], "later turn");
}
