use super::*;
use crate::pending_input_batches::append_pending_input_batch;
use crate::prompt_selection::{
    next_prompt_head, observe_proxy_prompt_event, record_local_requests, record_proxy_requests,
};
use crate::proxy_input_requests::upsert_proxy_input_requests;
use serde_json::json;

fn request(id: &str) -> InputRequest {
    serde_json::from_value(
        json!({"kind":"question","requestId":id,"prompt":id,"allowFreeform":true,
        "action":{"kind":"tool-call","callId":format!("call-{id}"),"toolName":"ask","input":{}}}),
    )
    .unwrap()
}
fn event(turn: &str) -> PendingInputBatchEvent {
    PendingInputBatchEvent {
        sequence: 1,
        step_index: 0,
        turn_id: turn.into(),
    }
}
fn local(session: &HarnessSession, id: &str) -> HarnessSession {
    record_local_requests(&append_pending_input_batch(
        session,
        Some(event("local-turn")),
        None,
        vec![request(id)],
        None,
        Vec::new(),
    ))
    .unwrap()
}
fn proxy(session: &HarnessSession, id: &str, child: &str) -> HarnessSession {
    proxy_kind(
        session,
        id,
        child,
        adam_protocol::InputRequestKind::Question,
    )
}
fn proxy_kind(
    session: &HarnessSession,
    id: &str,
    child: &str,
    kind: adam_protocol::InputRequestKind,
) -> HarnessSession {
    let route=serde_json::from_value(json!({"kind":kind,"childContinuationToken":format!("token-{child}"),
        "requestOwner":{"callId":format!("parent-call-{child}"),"childSessionId":child,"turnId":child}})).unwrap();
    let mut next =
        upsert_proxy_input_requests(session, &[(id.into(), route)], &format!("token-{child}"));
    next.state = crate::clear_context::remember_proxy_coordinates(
        next.state.as_ref(),
        &[id.into()],
        event(child),
    )
    .unwrap();
    let mut request = request(id);
    request.kind = kind;
    record_proxy_requests(&next, &[request], event(child)).unwrap()
}
fn head(session: &HarnessSession, taken: &[&str]) -> Option<String> {
    next_prompt_head(session, &taken.iter().map(|s| s.to_string()).collect())
        .unwrap()
        .map(|h| h.request().request_id.clone())
}
#[test]
fn native_publication_interleaves_locals_and_children_and_survives_reopen() {
    let empty = HarnessSession {
        session_id: "parent".into(),
        ..Default::default()
    };
    for proxy_first in [false, true] {
        let session = if proxy_first {
            local(&proxy(&empty, "child", "child-a"), "local")
        } else {
            proxy(&local(&empty, "local"), "child", "child-a")
        };
        let reopened: HarnessSession =
            serde_json::from_value(serde_json::to_value(session).unwrap()).unwrap();
        assert_eq!(
            head(&reopened, &[]).as_deref(),
            Some(if proxy_first { "child" } else { "local" })
        );
        assert_eq!(
            head(&reopened, &[if proxy_first { "child" } else { "local" }]).as_deref(),
            Some(if proxy_first { "local" } else { "child" })
        );
    }
}
#[test]
fn retired_owner_does_not_resurrect_but_same_id_new_child_is_distinct() {
    let session = proxy(
        &HarnessSession {
            session_id: "parent".into(),
            ..Default::default()
        },
        "same",
        "child-a",
    );
    let closed=observe_proxy_prompt_event(&session,&StreamEventBody::InputResolved(serde_json::from_value(json!({
        "sequence":1,"stepIndex":0,"turnId":"child-a","resolutions":[{"kind":"question","requestId":"same","outcome":"answered","response":{"requestId":"same","text":"ok"}}]
    })).unwrap())).unwrap();
    assert_eq!(head(&closed, &[]), None);
    let duplicate = proxy(&closed, "same", "child-a");
    assert_eq!(head(&duplicate, &[]), None);
    let retired =
        crate::proxy_input_requests::retire_proxy_input_requests(&session, &["same".into()]);
    assert_eq!(head(&proxy(&retired, "same", "child-a"), &[]), None);
    let replacement = proxy(&duplicate, "same", "child-b");
    assert_eq!(head(&replacement, &[]).as_deref(), Some("same"));
}
#[test]
fn child_candidates_wait_only_while_the_actual_candidate_is_pending() {
    let session = proxy_kind(
        &HarnessSession {
            session_id: "parent".into(),
            ..Default::default()
        },
        "same",
        "child-a",
        adam_protocol::InputRequestKind::ToolApproval,
    );
    let candidate = |outcome| {
        StreamEventBody::ApprovalCandidate(serde_json::from_value(json!({
        "candidateId":"candidate","requestId":"same","responderPrincipalId":"alice","outcome":outcome,
        "sequence":1,"stepIndex":0,"turnId":"child-a"
    })).unwrap())
    };
    let waiting = observe_proxy_prompt_event(&session, &candidate("pending")).unwrap();
    assert_eq!(head(&waiting, &[]), None);
    let rejected = observe_proxy_prompt_event(&waiting, &candidate("rejected")).unwrap();
    assert_eq!(head(&rejected, &[]).as_deref(), Some("same"));
}
#[tokio::test]
async fn malformed_and_foreign_current_proxy_origins_never_mean_empty() {
    let session = proxy(
        &HarnessSession {
            session_id: "parent".into(),
            ..Default::default()
        },
        "same",
        "child-a",
    );
    for key in [
        KEY,
        PROXY_INPUT_REQUESTS_KEY,
        "eve.runtime.proxyInputRequestEvents",
    ] {
        let bad = session.with_state_entry(key, json!({"invalid":true}));
        assert!(next_prompt_head(&bad, &BTreeSet::new()).is_err());
        let ctx = adam_context::share(adam_context::ContextContainer::new());
        crate::prompt_selection::publish_prompt_view_in(&ctx, &bad).unwrap();
        assert!(adam_channel::next_prompt(&*ctx.lock()).is_err());
    }
    let cleared = crate::clear_context::withdraw_interactions(&session, None, 1)
        .await
        .unwrap();
    let cleared = crate::clear_context::retire_execution(&cleared).unwrap();
    assert!(cleared.state_value(KEY).is_none());
    assert_eq!(head(&cleared, &[]), None);
}
