//! Actual parent publication step/sink, with real inbox positions before/after its stream write.
use super::*;
use crate::child_session_runtime::RootOnlyChildSessionRuntime;
use crate::session::held_request_admission::HeldAdmission;
use crate::session::input_queue::{SessionInputQueue, SessionInputSelection, TakeNextOptions};
use crate::session_inbox::{
    SessionInbox,
    resume::{SessionAddress, resume_session_inbox},
};
use adam_harness::pending_input_batches::PendingInputBatchEvent;
use adam_harness::types::HarnessSession;
use adam_protocol::{InputRequest, InputRequestedData, StreamEventBody};
use adam_workflow::{Engine, EngineConfig, MemoryStore, WorkflowError, WorkflowRegistry};
use serde_json::json;

fn proxy_state() -> (DurableSessionState, StreamEventBody) {
    let request: InputRequest = serde_json::from_value(json!({"kind":"question","requestId":"child-question",
        "prompt":"Pick?","allowFreeform":true,"action":{"kind":"tool-call","callId":"child-ask","toolName":"ask","input":{}}})).unwrap();
    let route = serde_json::from_value(
        json!({"kind":"question","childContinuationToken":"child-token","question":{"allowFreeform":true},
        "requestOwner":{"callId":"parent-call","childSessionId":"child","turnId":"child-turn"}}),
    )
    .unwrap();
    let session = HarnessSession {
        session_id: "parent".into(),
        ..Default::default()
    };
    let session = adam_harness::proxy_input_requests::upsert_proxy_input_requests(
        &session,
        &[(request.request_id.clone(), route)],
        "child-token",
    );
    let event = PendingInputBatchEvent {
        sequence: 1,
        step_index: 0,
        turn_id: "child-turn".into(),
    };
    let session = session.with_state(
        adam_harness::clear_context::remember_proxy_coordinates(
            session.state.as_ref(),
            &[request.request_id.clone()],
            event.clone(),
        )
        .unwrap(),
    );
    let session = adam_harness::prompt_selection::record_proxy_requests(
        &session,
        &[request.clone()],
        event.clone(),
    )
    .unwrap();
    (
        crate::durable_session_store::create_durable_session_state(&session),
        StreamEventBody::InputRequested(InputRequestedData {
            sequence: event.sequence,
            step_index: event.step_index,
            turn_id: event.turn_id,
            requests: vec![request],
        }),
    )
}
fn failure(e: impl std::fmt::Display) -> WorkflowError {
    WorkflowError::failed(e.to_string())
}

#[tokio::test]
async fn parent_publication_step_records_proxy_cut_before_dispatch_and_preserves_later_raw_body() {
    let registry = WorkflowRegistry::new();
    registry.register_fn("workflow//tests//parentAdmission", |ctx,_| Box::pin(async move {
        let inbox = SessionInbox::new(ctx.clone(),"parent");
        inbox.claim_session_hook("parent-admission").await.map_err(failure)?;
        let (state,event) = proxy_state();
        let publication = StepChildSessionRuntime::new(ctx.clone(),Arc::new(RootOnlyChildSessionRuntime));
        let send = |step: adam_workflow::StepCtx, message: &'static str| async move {
            let ack = resume_session_inbox(step.engine(),&SessionAddress::Token("parent-admission".into()),json!({
                "kind":"deliver","turnPolicy":"queue","auth":{"attributes":{},"authenticator":"test","principalId":"alice","principalType":"user"},
                "payloads":[{"message":message}]})).await.map_err(|e| StepError::fatal(e.to_string()))?;
            Ok(serde_json::to_value(ack.receipt.unwrap()).unwrap())
        };
        ctx.step("beforeProxy",json!(null),move|step,_|send(step,"before")).await?;
        assert!(!inbox.has_pending().unwrap(),"no pump consumed the committed earlier delivery");
        let writer = ctx.writable(None);
        let transition = publication.publication_step("runProxySubagentEvent",json!({"fixture":"exact-native-parent"}),
            Arc::new(state.clone()),false,move|_inner| {
                let (state,event,writer)=(state.clone(),event.clone(),writer.clone());
                async move {
                    let context = adam_context::share(adam_context::ContextContainer::new());
                    let sink = crate::session::event_sink::create_session_event_sink(crate::session::event_sink::SessionEventSinkInput {
                        adapter:adam_channel::adapter::ChannelAdapter::bare("http"),ctx:context,
                        agent_id:"parent".into(),agent_name:None,
                        hook_registry:Arc::new(adam_runtime::hook_registry::create_runtime_hook_registry(&[])),
                        session_writable:writer,session_id:"parent".into(),is_first_turn:false,
                        extensions:Arc::new(crate::session::event_sink::NoSessionEventSinkExtensions),
                    });
                    (sink.handle_event)(event,None).await.map_err(|e|SessionError::message(e.to_string()))?;
                    Ok(SessionStateTransition { session_state:Some(state),serialized_context:None })
                }
            }).await.map_err(failure)?;
        let state:DurableSessionState=serde_json::from_value(serde_json::to_value(transition.session_state.unwrap()).unwrap()).unwrap();
        let native=HarnessSession {session_id:state.session_id.clone(),state:state.session().state.clone(),..Default::default()};
        assert!(adam_harness::prompt_selection::next_prompt_head(&native,&Default::default()).unwrap().unwrap().is_proxy());
        let hold=HeldAdmission::for_session(&native);
        let before=inbox.next_received().await.map_err(failure)?.unwrap();
        assert!(!hold.permits(before.position()));
        ctx.step("afterProxy",json!(null),move|step,_|send(step,"after")).await?;
        let after=inbox.next_received().await.map_err(failure)?.unwrap();
        assert!(hold.permits(after.position()));
        let mut queue=SessionInputQueue::new();
        for received in [&before,&after] {
            let admission=queue.enqueue_delivery(serde_json::from_value(received.payload().clone()).unwrap()).unwrap();
            queue.bind_native_position(admission.sequence,received.position().unwrap().clone());
        }
        queue.bind_current_hold(&native);
        let Some(SessionInputSelection::Turn(selected))=queue.take_next(&Default::default(),&TakeNextOptions::default()).map_err(failure)? else {panic!("later raw proxy answer was blocked")};
        assert_eq!(selected.delivery.payloads[0].message,Some("after".into()));
        assert_eq!(selected.delivery.auth.as_ref().unwrap().as_ref().unwrap().principal_id,"alice");
        assert!(selected.delivery.payloads[0].input_responses.is_none(),"the existing child router still owns raw matching");
        assert_eq!(queue.pending_count(),1,"earlier ordinary text remains queued");
        Ok(json!(null))
    }));
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        registry,
        EngineConfig::for_deployment("parent-admission"),
    );
    let run = engine
        .start(
            "workflow//tests//parentAdmission",
            json!(null),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        bounded_completion(engine, run.run_id().into()).await,
        json!(null)
    );
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounded host-side Engine/step completion outside the workflow body"
)]
async fn bounded_completion(engine: Arc<Engine>, id: String) -> JsonValue {
    tokio::time::timeout(std::time::Duration::from_secs(10), async move {
        engine.drive(&id).await.unwrap();
        engine.get_run(&id).return_value().await.unwrap()
    })
    .await
    .expect("bounded actual parent publication proof")
}
