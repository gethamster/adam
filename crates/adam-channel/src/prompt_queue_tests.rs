use super::*;
use crate::next_prompt::{PromptEventCoordinates, PromptViewEntry, bind_prompt_view};
use adam_context::{ContextContainer, share};
use serde_json::json;
use std::sync::Arc;

fn entry(id: &str, owner: &str, kind: &str) -> PromptViewEntry {
    PromptViewEntry {
        request: serde_json::from_value(json!({"requestId":id,"kind":kind,"prompt":id,
        "action":{"kind":"tool-call","callId":id,"toolName":"ask","input":{}}}))
        .unwrap(),
        owner_key: owner.into(),
        event: Some(PromptEventCoordinates {
            sequence: 1,
            step_index: 0,
            turn_id: "turn_1".into(),
        }),
    }
}
fn channel() -> ChannelContext<()> {
    let ctx = share(ContextContainer::new());
    ChannelContext {
        channel: Arc::new(()),
        state: Arc::new(parking_lot::Mutex::new(Default::default())),
        session: crate::session::build_session_handle(ctx.clone()),
        ctx,
    }
}
fn bind(channel: &ChannelContext<()>, entries: Vec<PromptViewEntry>) {
    bind_prompt_view(
        &mut channel.ctx.lock(),
        entries,
        Default::default(),
        Default::default(),
    )
    .unwrap();
}

#[tokio::test]
async fn shown_head_advances_and_unknown_owner_survives_budget_preemption_and_reopen() {
    let mut channel = channel();
    let a = entry("a", "owner-a", "question");
    let b = entry("b", "owner-b", "question");
    bind(&channel, vec![a.clone(), b.clone()]);
    assert!(
        refresh(&channel, |_| async {
            Err::<PromptShowOutcome, BoxError>("unknown post result".into())
        })
        .await
        .is_err()
    );
    // A may have been posted. Ordinary events/reopen cannot blindly try it again.
    let saved = serde_json::to_value(&*channel.state.lock()).unwrap();
    channel.state = Arc::new(parking_lot::Mutex::new(
        serde_json::from_value(saved).unwrap(),
    ));
    refresh(&channel, |_| async {
        panic!("unknown A must remain held");
        #[allow(unreachable_code)]
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    let budget = entry("budget", "owner-budget", "session-limit");
    bind(&channel, vec![a.clone(), b.clone(), budget]);
    refresh(&channel, |show| async move {
        assert_eq!(show.request().request_id, "budget");
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    bind(&channel, vec![a, b.clone()]);
    refresh(&channel, |_| async {
        panic!("budget must not erase unknown A");
        #[allow(unreachable_code)]
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    bind(&channel, vec![b]);
    refresh(&channel, |show| async move {
        assert_eq!(show.request().request_id, "b");
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    refresh(&channel, |_| async {
        panic!("successful shown head must not repeat");
        #[allow(unreachable_code)]
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    bind(&channel, vec![entry("b", "new-owner-b", "question")]);
    refresh(&channel, |show| async move {
        assert_eq!(show.owner_key(), "new-owner-b");
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn definite_failure_resumes_only_unacknowledged_chunks_and_success_can_reshow_after_budget() {
    let channel = channel();
    let a = entry("a", "owner-a", "question");
    bind(&channel, vec![a.clone()]);
    refresh(&channel, |show| async move {
        assert_eq!(show.acknowledged_chunks(), 0);
        show.acknowledge_chunk(0, "comment-1".into())?;
        Ok(PromptShowOutcome::NotShown)
    })
    .await
    .unwrap();
    refresh(&channel, |show| async move {
        assert_eq!(show.acknowledged_chunks(), 1);
        show.acknowledge_chunk(1, "comment-2".into())?;
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    bind(
        &channel,
        vec![a.clone(), entry("limit", "owner-limit", "session-limit")],
    );
    refresh(&channel, |show| async move {
        assert_eq!(show.request().request_id, "limit");
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    bind(&channel, vec![a]);
    refresh(&channel, |show| async move {
        assert_eq!(show.request().request_id, "a");
        assert_eq!(show.acknowledged_chunks(), 0);
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    crate::next_prompt::invalidate_prompt_view(&mut channel.ctx.lock());
    assert!(
        refresh(&channel, |_| async {
            panic!("unavailable is not empty");
            #[allow(unreachable_code)]
            Ok(PromptShowOutcome::Shown)
        })
        .await
        .is_err()
    );
}

#[tokio::test]
async fn an_inflight_attempt_is_suppressed_and_late_completion_cannot_replace_a_new_head_or_clear()
{
    let channel = channel();
    let a = entry("a", "owner-a", "question");
    bind(&channel, vec![a.clone()]);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    let inflight = channel.clone();
    let task = tokio::spawn(async move {
        refresh(&inflight, |_| async move {
            started_tx.send(()).unwrap();
            finish_rx.await.unwrap();
            Ok(PromptShowOutcome::Shown)
        })
        .await
    });
    #[expect(
        clippy::disallowed_methods,
        reason = "native unit-test synchronization, outside workflow bodies"
    )]
    tokio::time::timeout(std::time::Duration::from_secs(2), started_rx)
        .await
        .unwrap()
        .unwrap();
    refresh(&channel, |_| async {
        panic!("attempt recorded before await");
        #[allow(unreachable_code)]
        Ok(PromptShowOutcome::Shown)
    })
    .await
    .unwrap();
    bind(
        &channel,
        vec![a, entry("limit", "owner-limit", "session-limit")],
    );
    refresh(&channel, |_| async { Ok(PromptShowOutcome::Shown) })
        .await
        .unwrap();
    finish_tx.send(()).unwrap();
    task.await.unwrap().unwrap();
    assert_eq!(
        read(&channel.state.lock())
            .unwrap()
            .shown_prompt_owner
            .as_deref(),
        Some("owner-limit")
    );
    clear(&channel.state);
    assert!(channel.state.lock().get(KEY).is_none());
}
