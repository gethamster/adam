//! `harness/tool-loop.test.ts` "context routing" cases where compaction replaces history: a
//! completed compaction survives a failed model call, unchanged context is reannounced after any
//! history replacement, and ephemeral client context stays out of compaction. eve mocks
//! `shouldCompact`/`compactMessages`; adam runs the real summarizer against one scripted model
//! (a last known input over the threshold stands in for `shouldCompact() === true`) with a
//! one-message recent window, so the older history is what gets summarized. Where eve's mock
//! returns only the summary, adam's result also keeps that recent window.

use super::manual_compaction::{is_summary, summary_requests, user};
use super::*;
use adam_context::keys::HistoryState;
use std::sync::atomic::{AtomicUsize, Ordering};

const SUMMARY: &str = "Conversation summary";
const CLIENT_CONTEXT: &str = "Client context:\ncurrent";

/// Summaries answer [`SUMMARY`]; turn calls fail `failing_turns` times, then answer `ok` with
/// `input_tokens` of reported usage.
fn summarizing_model(failing_turns: usize, input_tokens: u64) -> StdArc<ScriptedModel> {
    let turns = AtomicUsize::new(0);
    ScriptedModel::new(move |request, _| {
        if is_summary(request) {
            return Ok(reply(SUMMARY, FinishReason::Stop));
        }
        if turns.fetch_add(1, Ordering::SeqCst) < failing_turns {
            // A refused request is not reissued, so the turn stops on this call.
            return Err(api_error(400, "Model unavailable"));
        }
        let mut parts = text_parts("ok");
        parts.push(finish(FinishReason::Stop, usage(input_tokens, 1)));
        Ok(parts)
    })
}

/// Makes the next step's `should_compact` true and summarizes all but the last message.
fn over_threshold(mut session: HarnessSession) -> HarnessSession {
    session.compaction.recent_window_size = 1;
    session.compaction.threshold = 100_000;
    session.compaction.last_known_input_tokens = Some(150_000);
    session.compaction.last_known_prompt_message_count = Some(session.history.len());
    session
}

fn count_content(session: &HarnessSession, content: &str) -> usize {
    history_json(session)
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["content"] == json!(content))
        .count()
}

fn is_compacted(session: &HarnessSession) -> bool {
    let history = history_json(session);
    let history = history.as_array().unwrap();
    history[0]["kind"] == json!("context.compaction")
        && history[1] == json!({ "role": "assistant", "content": SUMMARY })
}

#[tokio::test]
async fn retains_completed_compaction_when_the_next_model_call_fails() {
    let ctx = skills_context(SKILLS_ANNOUNCEMENT);
    ctx.lock().set(
        &adam_context::keys::HISTORY_STATE_KEY,
        HistoryState {
            available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
            ..Default::default()
        },
    );
    let mut session = test_session();
    session.history = vec![user(SKILLS_ANNOUNCEMENT)].into();
    let session = over_threshold(session);
    let model = summarizing_model(1, 7);
    let harness = ok_harness(RunMode::Conversation, &model);

    let failed = adam_context::scoped(
        ctx.clone(),
        harness.run_step(session, Some(user_input("Continue."))),
    )
    .await
    .unwrap();
    assert_eq!(summary_requests(&model).len(), 1);
    assert!(
        is_compacted(&failed.session),
        "{:#}",
        history_json(&failed.session)
    );
    assert_eq!(count_content(&failed.session, SKILLS_ANNOUNCEMENT), 1);
    assert_eq!(
        history_state(&ctx),
        Some(HistoryState {
            available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
            ..Default::default()
        })
    );
    assert_eq!(failed.session.compaction.last_known_input_tokens, None);
    assert_eq!(
        failed.session.compaction.last_known_prompt_message_count,
        None
    );

    let restored_session: HarnessSession =
        serde_json::from_value(serde_json::to_value(&failed.session).unwrap()).unwrap();
    let restored_context = context_with(|restored| {
        if let Some(state) = history_state(&ctx) {
            restored.set(&adam_context::keys::HISTORY_STATE_KEY, state);
        }
        restored.set(
            &adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY,
            SKILLS_ANNOUNCEMENT.to_string(),
        );
    });
    let retried = adam_context::scoped(
        restored_context.clone(),
        harness.run_step(restored_session, Some(user_input("Try again."))),
    )
    .await
    .unwrap();
    assert_eq!(count_content(&retried.session, SKILLS_ANNOUNCEMENT), 1);
    assert_eq!(
        history_state(&restored_context),
        Some(HistoryState {
            available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
            ..Default::default()
        })
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Replacement {
    Clear,
    ManualCompaction,
    AutomaticCompaction,
}

/// eve: "reannounces unchanged context after %s replaces history".
async fn reannounces_unchanged_context_after(replacement: Replacement) {
    let ctx = context_with(|ctx| {
        ctx.set(
            &adam_context::lifecycles::PENDING_SKILL_ANNOUNCEMENT_KEY,
            SKILLS_ANNOUNCEMENT.to_string(),
        );
        ctx.set(
            &adam_context::keys::TURN_TASK_DELIVERY_KEY,
            adam_tasks::TaskDeliveryPhase::Initiating,
        );
    });
    let model = summarizing_model(0, 7);
    // eve builds this harness without an event handler, so its emission state (and with it the
    // turn id the initiating task cohort is matched against) never advances past `turn_0`.
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = None;
    let harness = ToolLoopHarness::new(config);
    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(
            record_background_task(test_session(), "analysis"),
            Some(user_input("Check progress.")),
        ),
    )
    .await
    .unwrap();
    let expected = HistoryState {
        available_skills: Some(SKILLS_ANNOUNCEMENT.into()),
        task_state: Some(ANALYSIS_TASK_ANNOUNCEMENT.into()),
        delivery_instruction: Some(
            adam_tasks::delivery_context::TASK_DELIVERY_INITIATING_INSTRUCTION.into(),
        ),
        ..Default::default()
    };
    assert_eq!(history_state(&ctx), Some(expected.clone()));

    let mut session = over_threshold(first.session);
    if replacement != Replacement::AutomaticCompaction {
        let mut config = scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &EventCollector::new(),
        );
        config.handle_event = None;
        config.clear_only = replacement == Replacement::Clear;
        config.compact_only = replacement == Replacement::ManualCompaction;
        session = adam_context::scoped(
            ctx.clone(),
            ToolLoopHarness::new(config).run_step(session, None),
        )
        .await
        .unwrap()
        .session;
        assert_eq!(history_state(&ctx), None);
    }

    let next = adam_context::scoped(
        ctx.clone(),
        harness.run_step(session, Some(user_input("Continue."))),
    )
    .await
    .unwrap();
    for content in [
        expected.available_skills.as_deref().unwrap(),
        expected.task_state.as_deref().unwrap(),
        expected.delivery_instruction.as_deref().unwrap(),
    ] {
        assert_eq!(
            count_content(&next.session, content),
            1,
            "{content}: {:#}",
            history_json(&next.session)
        );
    }
    assert_eq!(history_state(&ctx), Some(expected));
}

#[tokio::test]
async fn reannounces_unchanged_context_after_clear_replaces_history() {
    reannounces_unchanged_context_after(Replacement::Clear).await;
}

#[tokio::test]
async fn reannounces_unchanged_context_after_manual_compaction_replaces_history() {
    reannounces_unchanged_context_after(Replacement::ManualCompaction).await;
}

#[tokio::test]
async fn reannounces_unchanged_context_after_automatic_compaction_replaces_history() {
    reannounces_unchanged_context_after(Replacement::AutomaticCompaction).await;
}

#[tokio::test]
async fn keeps_ephemeral_client_context_out_of_compaction_and_its_token_baseline() {
    let model = summarizing_model(0, 321);
    let mut session = test_session();
    session.history = vec![user("earlier")].into();
    let session = over_threshold(session);

    let result = ok_harness(RunMode::Conversation, &model)
        .run_step(
            session,
            Some(user_input("Hi").with_client_context(Some(vec![CLIENT_CONTEXT.into()]))),
        )
        .await
        .unwrap();

    let summaries = summary_requests(&model);
    assert_eq!(summaries.len(), 1);
    let summarized = serde_json::to_string(&summaries[0].messages).unwrap();
    assert!(summarized.contains("earlier"), "{summarized}");
    assert!(!summarized.contains("Client context:"), "{summarized}");
    // The turn call itself still carries the client context.
    assert!(
        prompt_json(&model).contains(&framework_message("context.instruction", CLIENT_CONTEXT))
    );
    let history = history_json(&result.session);
    assert!(
        !history
            .as_array()
            .unwrap()
            .contains(&user_message(CLIENT_CONTEXT)),
        "{history:#}"
    );
    assert!(is_compacted(&result.session), "{history:#}");
    assert_eq!(result.session.compaction.last_known_input_tokens, None);
    assert_eq!(
        result.session.compaction.last_known_prompt_message_count,
        None
    );
}

#[tokio::test]
async fn keyed_announcements_rebaseline_after_real_compaction_and_serialized_recovery() {
    use crate::announcements::{Announcement, set_pending_announcement};
    let ctx = context_with(|ctx| {
        set_pending_announcement(
            ctx,
            "connections",
            Some(Announcement::new("catalog-v1", |previous| {
                Some(if previous.is_none() {
                    "Connection baseline".into()
                } else {
                    "Connection delta".into()
                })
            })),
        )
    });
    let model = summarizing_model(0, 7);
    let harness = ok_harness(RunMode::Conversation, &model);
    let first = adam_context::scoped(
        ctx.clone(),
        harness.run_step(test_session(), Some(user_input("Start"))),
    )
    .await
    .unwrap();
    assert_eq!(count_content(&first.session, "Connection baseline"), 1);
    assert_eq!(
        history_state(&ctx).unwrap().announcements["connections"],
        "catalog-v1"
    );
    let restored: HarnessSession =
        serde_json::from_value(serde_json::to_value(first.session).unwrap()).unwrap();
    let next = adam_context::scoped(
        ctx.clone(),
        harness.run_step(over_threshold(restored), Some(user_input("Continue"))),
    )
    .await
    .unwrap();
    assert!(is_compacted(&next.session));
    assert_eq!(count_content(&next.session, "Connection baseline"), 1);
    assert_eq!(count_content(&next.session, "Connection delta"), 0);
    assert_eq!(
        history_state(&ctx).unwrap().announcements["connections"],
        "catalog-v1"
    );
}
