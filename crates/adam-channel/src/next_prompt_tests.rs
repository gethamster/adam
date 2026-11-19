use super::*;
use serde_json::json;

fn request(id: &str, kind: &str) -> InputRequest {
    serde_json::from_value(json!({"kind":kind,"requestId":id,"prompt":id,
        "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}}))
    .unwrap()
}
fn entry(id: &str, kind: &str, owner: &str, sequence: u64) -> PromptViewEntry {
    PromptViewEntry {
        request: request(id, kind),
        owner_key: owner.into(),
        event: Some(PromptEventCoordinates {
            sequence,
            step_index: 0,
            turn_id: "turn_0".into(),
        }),
    }
}
fn bind(context: &mut ContextContainer, entries: Vec<PromptViewEntry>) {
    bind_prompt_view(context, entries, BTreeSet::new(), BTreeMap::new()).unwrap();
}
fn resolved(id: &str, sequence: u64) -> StreamEventBody {
    event(json!({"type":"input.resolved","data":{
        "resolutions":[{"kind":"question","outcome":"answered","requestId":id}],
        "sequence":sequence,"stepIndex":0,"turnId":"turn_0"}}))
}
fn requested(id: &str, sequence: u64) -> StreamEventBody {
    event(json!({"type":"input.requested","data":{
        "requests":[request(id, "question")],
        "sequence":sequence,"stepIndex":0,"turnId":"turn_0"}}))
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
        vec![
            entry("a", "tool-approval", "parent:a", 0),
            entry("b", "question", "child:b", 0),
        ],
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

#[tokio::test]
async fn closed_origins_survive_rebind_and_reopen_without_resurrecting_old_events() {
    let mut context = ContextContainer::new();
    let entries = vec![
        entry("same", "question", "parent:old", 1),
        entry("child", "question", "child:open", 2),
    ];
    bind(&mut context, entries.clone());
    observe_prompt_event(&mut context, &resolved("same", 1));
    bind(&mut context, entries);
    let mut context =
        adam_context::deserialize_context(adam_context::serialize_context(&context).unwrap())
            .await
            .unwrap();
    observe_prompt_event(&mut context, &requested("same", 1));
    assert_eq!(next_prompt(&context).unwrap().unwrap().request_id, "child");
    bind(
        &mut context,
        vec![
            entry("same", "question", "parent:new", 3),
            entry("child", "question", "child:open", 2),
        ],
    );
    observe_prompt_event(&mut context, &resolved("same", 1));
    observe_prompt_event(&mut context, &requested("same", 1));
    assert_eq!(next_prompt(&context).unwrap().unwrap().request_id, "same");
    observe_prompt_event(&mut context, &resolved("same", 3));
    assert_eq!(next_prompt(&context).unwrap().unwrap().request_id, "child");
}

#[test]
fn unbound_requested_events_cannot_invent_or_retarget_the_native_head() {
    let mut context = ContextContainer::new();
    bind(
        &mut context,
        vec![entry("native", "question", "child:native", 4)],
    );
    observe_prompt_event(&mut context, &requested("invented", 1));
    let mut changed = request("native", "question");
    changed.prompt = "Unbound replacement text".into();
    observe_prompt_event(
        &mut context,
        &event(json!({"type":"input.requested","data":{
        "requests":[changed],"sequence":4,"stepIndex":0,"turnId":"turn_0"}})),
    );
    assert_eq!(next_prompt(&context).unwrap().unwrap().prompt, "native");
    bind(&mut context, Vec::new());
    observe_prompt_event(&mut context, &requested("native", 4));
    assert!(next_prompt(&context).unwrap().is_none());
}

#[test]
fn stale_candidate_and_settlement_coordinates_cannot_mask_a_replacement_owner() {
    let mut context = ContextContainer::new();
    bind(
        &mut context,
        vec![entry("approval", "tool-approval", "child:new", 8)],
    );
    for event in [
        event(json!({"type":"approval.candidate","data":{
            "candidateId":"old","outcome":"pending","requestId":"approval","responderPrincipalId":"actual",
            "sequence":7,"stepIndex":0,"turnId":"turn_0"}})),
        event(json!({"type":"approval.settled","data":{
            "outcome":"approved","requestId":"approval","responderPrincipalId":"actual",
            "sequence":7,"stepIndex":0,"turnId":"turn_0"}})),
    ] {
        observe_prompt_event(&mut context, &event);
        assert_eq!(
            next_prompt(&context).unwrap().unwrap().request_id,
            "approval"
        );
    }
    observe_prompt_event(
        &mut context,
        &event(json!({"type":"approval.settled","data":{
        "outcome":"approved","requestId":"approval","responderPrincipalId":"actual",
        "sequence":8,"stepIndex":0,"turnId":"turn_0"}})),
    );
    assert!(next_prompt(&context).unwrap().is_none());
}

#[test]
fn native_rebind_prunes_closed_owners_without_tombstoning_reusable_request_ids() {
    let mut context = ContextContainer::new();
    bind(&mut context, vec![entry("a", "question", "owner:a", 1)]);
    observe_prompt_event(&mut context, &resolved("a", 1));
    assert!(next_prompt(&context).unwrap().is_none());
    bind(&mut context, Vec::new());
    bind(&mut context, vec![entry("a", "question", "owner:a", 1)]);
    assert_eq!(next_prompt(&context).unwrap().unwrap().request_id, "a");
}

#[test]
fn native_entries_require_unique_bound_owners_and_request_ids() {
    for entries in [
        vec![entry("a", "question", "", 0)],
        vec![
            entry("a", "question", "owner:a", 0),
            entry("a", "question", "owner:b", 1),
        ],
        vec![
            entry("a", "question", "owner:a", 0),
            entry("b", "question", "owner:a", 1),
        ],
    ] {
        let mut context = ContextContainer::new();
        assert!(bind_prompt_view(&mut context, entries, BTreeSet::new(), BTreeMap::new()).is_err());
        assert!(next_prompt(&context).is_err());
    }
}

#[tokio::test]
async fn a_legacy_projection_reopens_unavailable_until_a_native_owner_rebinds_it() {
    for requests in [vec![], vec![request("old", "question")]] {
        let mut serialized = adam_context::serialize_context(&ContextContainer::new()).unwrap();
        serialized.insert(
            "eve.internal.channelPromptView".into(),
            json!({
            "requests":requests,"waiting":[],"candidates":{}}),
        );
        let mut context = adam_context::deserialize_context(serialized).await.unwrap();
        assert!(next_prompt(&context).is_err());
        observe_prompt_event(&mut context, &requested("old", 0));
        assert!(next_prompt(&context).is_err());
        bind(
            &mut context,
            vec![entry("current", "question", "native:current", 1)],
        );
        assert_eq!(
            next_prompt(&context).unwrap().unwrap().request_id,
            "current"
        );
    }
}

#[test]
fn invalidation_never_claims_a_known_empty_queue() {
    let mut context = ContextContainer::new();
    bind(&mut context, Vec::new());
    assert!(next_prompt(&context).unwrap().is_none());
    invalidate_prompt_view(&mut context);
    assert!(next_prompt(&context).is_err());
    observe_prompt_event(&mut context, &requested("a", 0));
    assert!(next_prompt(&context).is_err());
    bind(
        &mut context,
        vec![entry("native", "question", "native:owner", 1)],
    );
    assert_eq!(next_prompt(&context).unwrap().unwrap().request_id, "native");
}
