use super::*;
use serde_json::json;

fn request(id: &str, kind: &str) -> InputRequest {
    serde_json::from_value(json!({"kind":kind,"requestId":id,"prompt":id,
        "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}}))
    .unwrap()
}
fn event(value: serde_json::Value) -> StreamEventBody {
    serde_json::from_value::<adam_protocol::StreamEvent>(value)
        .unwrap()
        .body
}

#[test]
fn the_shared_head_prioritizes_budget_and_skips_waiting_answers_without_reordering() {
    let requests = [
        request("a", "question"),
        request("b", "tool-approval"),
        request("limit", "session-limit"),
    ];
    assert_eq!(
        select_next_prompt(&requests, |_| false).unwrap().request_id,
        "limit"
    );
    assert_eq!(
        select_next_prompt(&requests, |id| id == "limit")
            .unwrap()
            .request_id,
        "a"
    );
    assert_eq!(
        select_next_prompt(&requests, |id| id != "b")
            .unwrap()
            .request_id,
        "b"
    );
    assert!(select_next_prompt(&requests, |_| true).is_none());
}

#[tokio::test]
async fn the_channel_read_view_includes_current_events_and_survives_provider_reset_and_reopen() {
    let mut context = ContextContainer::new();
    assert!(next_prompt(&context).is_err());
    bind_prompt_view(
        &mut context,
        vec![request("a", "tool-approval"), request("b", "question")],
        BTreeSet::new(),
        BTreeMap::new(),
    )
    .unwrap();
    observe_prompt_event(
        &mut context,
        &event(json!({"type":"approval.candidate","data":{
        "candidateId":"candidate-a","outcome":"pending","requestId":"a","responderPrincipalId":"actual",
        "sequence":0,"stepIndex":0,"turnId":"turn_0"}})),
    );
    assert_eq!(next_prompt(&context).unwrap().unwrap().request_id, "b");
    context.clear_virtual_context();
    let json = adam_context::serialize_context(&context).unwrap();
    assert!(
        !serde_json::to_string(&json)
            .unwrap()
            .contains("responderPrincipalId")
    );
    let mut reopened = adam_context::deserialize_context(json).await.unwrap();
    assert_eq!(next_prompt(&reopened).unwrap().unwrap().request_id, "b");
    observe_prompt_event(
        &mut reopened,
        &event(json!({"type":"approval.candidate","data":{
        "candidateId":"candidate-a","outcome":"rejected","requestId":"a","responderPrincipalId":"actual",
        "sequence":0,"stepIndex":0,"turnId":"turn_0"}})),
    );
    assert_eq!(next_prompt(&reopened).unwrap().unwrap().request_id, "a");
    observe_prompt_event(
        &mut reopened,
        &event(json!({"type":"input.resolved","data":{
        "resolutions":[{"kind":"tool-approval","outcome":"denied","requestId":"a"}],
        "sequence":0,"stepIndex":0,"turnId":"turn_0"}})),
    );
    assert_eq!(next_prompt(&reopened).unwrap().unwrap().request_id, "b");
    observe_prompt_event(
        &mut reopened,
        &event(json!({"type":"context.cleared","data":{
        "sequence":0,"turnId":"turn_0","sessionId":"native"}})),
    );
    assert!(next_prompt(&reopened).unwrap().is_none());
    let mut invalid = adam_context::serialize_context(&reopened).unwrap();
    invalid.insert(
        "eve.internal.channelPromptView".into(),
        json!({"requests":[]}),
    );
    assert!(adam_context::deserialize_context(invalid).await.is_err());
}
