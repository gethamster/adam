//! Bounded retained content uses one actual summary and preserves the owning request.
use super::*;
use crate::compaction::compact_messages;
use crate::token_estimate::estimate_tokens;

fn config(threshold: u64) -> CompactionConfig {
    CompactionConfig {
        threshold,
        recent_window_size: 10,
        ..Default::default()
    }
}

fn parts(parts: Vec<JsonValue>) -> ModelMessage {
    serde_json::from_value(json!({
        "role":"user", "kind":"user", "metadata":{"eve.harness.compactingInput":"native-slot-marker"},
        "providerOptions":{"fixture":{"owner":"alice"}}, "content":parts,
    })).unwrap()
}

fn summary_model(summary: &str) -> StdArc<ScriptedModel> {
    let summary = summary.to_owned();
    ScriptedModel::new(move |request, _| {
        assert!(super::manual_compaction::is_summary(request));
        let mut result = text_parts(&summary);
        result.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            usage: usage(11, 3),
            provider_metadata: Some(object(json!({"gateway":{"cost":0.25}}))),
        });
        Ok(result)
    })
}

async fn compact(
    messages: &[ModelMessage],
    threshold: u64,
    summary: &str,
    force: bool,
) -> (Vec<ModelMessage>, StdArc<ScriptedModel>) {
    let model = summary_model(summary);
    let result = compact_messages(
        messages,
        &(model.clone() as SharedModel),
        &config(threshold),
        None,
        BTreeMap::new(),
        None,
        force,
        None,
    )
    .await
    .unwrap();
    (result, model)
}

fn prompt(model: &ScriptedModel) -> String {
    serde_json::to_string(&model.requests.lock()[0].messages).unwrap()
}

fn text(message: &ModelMessage) -> String {
    match message {
        ModelMessage::User {
            content: adam_protocol::UserMessageContent::Text(text),
            ..
        } => text.clone(),
        ModelMessage::User {
            content: adam_protocol::UserMessageContent::Parts(parts),
            ..
        } => parts
            .iter()
            .filter_map(|part| match part {
                adam_protocol::UserContentPart::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect(),
        _ => String::new(),
    }
}

fn old() -> ModelMessage {
    ModelMessage::user_text("old evidence ".repeat(20_000))
}

#[tokio::test]
async fn cuts_only_the_current_middle_and_preserves_start_end_and_unicode() {
    for middle in ["middle evidence ".repeat(8_000), "😀".repeat(40_000)] {
        let current = ModelMessage::user_text(format!(
            "BEGIN_TASK_SENTINEL {} SUMMARIZE_MIDDLE_SENTINEL {} END_TASK_SENTINEL",
            "x".repeat(8_000),
            middle,
        ));
        let (result, model) =
            compact(&[old(), current], 12_000, "A short checkpoint.", false).await;
        assert_eq!(model.calls(), 1);
        let replay = result.last().unwrap();
        let replay_text = text(replay);
        assert!(replay_text.starts_with("BEGIN_TASK_SENTINEL"));
        assert!(replay_text.ends_with("END_TASK_SENTINEL"));
        assert!(replay_text.contains("were cut during context compaction"));
        assert!(!replay_text.contains("SUMMARIZE_MIDDLE_SENTINEL"));
        assert!(estimate_tokens(std::slice::from_ref(replay)) <= 6_000.0);
        assert!(estimate_tokens(&result) <= 12_000.0);
        let summary_input = prompt(&model);
        assert!(summary_input.contains("SUMMARIZE_MIDDLE_SENTINEL"));
        assert!(!summary_input.contains("BEGIN_TASK_SENTINEL"));
        assert!(!summary_input.contains("END_TASK_SENTINEL"));
        assert!(!replay_text.contains('\u{fffd}'));
        let roundtrip: Vec<ModelMessage> =
            serde_json::from_slice(&serde_json::to_vec(&result).unwrap()).unwrap();
        assert_eq!(roundtrip, result);
        assert!(
            !crate::compaction::should_compact(&result, &config(12_000), 0.0, 0.0),
            "short checkpoint plus bounded request is not unchanged oversized replay"
        );
    }
}

#[tokio::test]
async fn cuts_across_text_parts_without_losing_metadata_or_a_file_that_fits() {
    let file = json!({"type":"file","mediaType":"text/plain","filename":"evidence.txt","data":{"type":"reference","reference":{"fixture":"kept-file"}}});
    let current = parts(vec![
        json!({"type":"text","text":format!("BEGIN_PART_SENTINEL {}", "a".repeat(40_000)),"providerOptions":{"fixture":{"part":"first"}}}),
        file.clone(),
        json!({"type":"text","text":format!("{} END_PART_SENTINEL", "b".repeat(40_000))}),
    ]);
    let original = serde_json::to_value(&current).unwrap();
    let (result, model) = compact(&[old(), current], 12_000, "Checkpoint", false).await;
    assert_eq!(model.calls(), 1);
    let replay = result.last().unwrap();
    assert!(text(replay).starts_with("BEGIN_PART_SENTINEL"));
    assert!(text(replay).ends_with("END_PART_SENTINEL"));
    let actual = serde_json::to_value(replay).unwrap();
    assert_eq!(actual["metadata"], original["metadata"]);
    assert_eq!(actual["kind"], original["kind"]);
    assert_eq!(actual["providerOptions"], original["providerOptions"]);
    assert!(actual["content"].as_array().unwrap().contains(&file));
    assert_eq!(
        actual["content"][0]["providerOptions"],
        original["content"][0]["providerOptions"]
    );
    assert!(estimate_tokens(std::slice::from_ref(replay)) <= 6_000.0);
    assert!(
        !prompt(&model).contains("kept-file"),
        "summary uses the existing private-reference stub"
    );
}

#[tokio::test]
async fn substitutes_a_truthful_file_note_only_when_the_file_cannot_fit() {
    for with_text in [false, true] {
        let mut content = vec![
            json!({"type":"file","mediaType":"application/pdf","filename":"scan.pdf","data":{"type":"reference","reference":{"fixture":"A".repeat(40_000)}}}),
        ];
        if with_text {
            content.insert(0, json!({"type":"text","text":"Summarize this scan."}));
        }
        let (result, model) = compact(
            &[old(), parts(content)],
            3_000,
            &"large summary ".repeat(2_000),
            false,
        )
        .await;
        assert_eq!(model.calls(), 1);
        assert!(estimate_tokens(&result) <= 3_000.0);
        let replay = serde_json::to_string(result.last().unwrap()).unwrap();
        assert!(replay.contains("file in this message was omitted"));
        assert!(!replay.contains("AAAA"));
        assert!(!replay.contains("\"type\":\"file\""));
        if with_text {
            assert!(replay.contains("Summarize this scan."));
        }
    }
}

#[tokio::test]
async fn clips_one_summary_to_fit_without_discarding_a_shorter_request() {
    let summary = format!(
        "SUMMARY_BEGIN {} SUMMARY_END",
        "😀 lengthy summary ".repeat(20_000)
    );
    let (result, model) = compact(
        &[old(), ModelMessage::user_text("hi")],
        10_000,
        &summary,
        false,
    )
    .await;
    assert_eq!(model.calls(), 1);
    assert_eq!(result.last(), Some(&ModelMessage::user_text("hi")));
    let encoded = serde_json::to_string(&result).unwrap();
    assert!(encoded.contains("SUMMARY_BEGIN"));
    assert!(encoded.contains("SUMMARY_END"));
    assert!(encoded.contains("chars omitted"));
    assert!(estimate_tokens(&result) <= 10_000.0);
    assert!(
        estimate_tokens(&result) > 9_500.0,
        "use the affordable summary instead of a fixed tiny prefix"
    );
    let (small, model) =
        compact(&[old(), ModelMessage::user_text("hi")], 60, &summary, false).await;
    assert_eq!(small.last(), Some(&ModelMessage::user_text("hi")));
    assert!(estimate_tokens(&small) <= 60.0);
    assert_eq!(model.calls(), 1);
}

fn tool_tail(payload: usize) -> Vec<ModelMessage> {
    serde_json::from_value(json!([
        {"role":"user","kind":"user","content":"Keep the actual task."},
        {"role":"assistant","content":[{"type":"tool-call","toolCallId":"read","toolName":"read_file","input":{}}]},
        {"role":"tool","content":[{"type":"tool-result","toolCallId":"read","toolName":"read_file","output":{"type":"text","value":"result ".repeat(payload)}}]},
    ])).unwrap()
}

#[tokio::test]
async fn shortens_a_recent_tool_result_and_bounds_the_whole_retained_tail() {
    let mut history = vec![old()];
    history.extend(tool_tail(20_000));
    let (result, model) = compact(&history, 30_000, "Checkpoint", false).await;
    assert_eq!(model.calls(), 1);
    assert!(estimate_tokens(&result[2..]) <= 15_000.0);
    let body = serde_json::to_string(&result).unwrap();
    assert!(body.contains("Keep the actual task."));
    assert!(body.contains("Truncated by eve"));
    assert!(body.contains("read_file"));
    let tools: Vec<_> = result
        .iter()
        .filter(|m| matches!(m, ModelMessage::Tool { .. }))
        .collect();
    assert_eq!(tools.len(), 1);
    assert!(estimate_tokens(&result) <= 30_000.0);
    let large = ModelMessage::user_text("recent prose ".repeat(15_000));
    let (result, model) = compact(&[old(), large], 100_000, "Checkpoint", true).await;
    assert_eq!(model.calls(), 1);
    assert!(
        estimate_tokens(&result[2..]) <= 20_000.0,
        "large windows do not expand retained tail above20k"
    );
}

#[tokio::test]
async fn pending_provider_authority_is_kept_or_refused_before_summary() {
    for payload in [1, 40_000] {
        let tail: Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"server","toolName":"web_search","input":{"query":"x".repeat(payload)},"providerExecuted":true},
                {"type":"tool-call","toolCallId":"local","toolName":"read_file","input":{}}
            ]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":"local","toolName":"read_file","output":{"type":"text","value":"actual local result"}}]}
        ])).unwrap();
        let task = format!("PENDING_TASK_BEGIN {} PENDING_TASK_END", "q".repeat(12_000));
        let mut history = vec![old(), ModelMessage::user_text(&task)];
        history.extend(tail.clone());
        let model = summary_model("Checkpoint");
        let mut limits = config(5_000);
        limits.recent_window_size = 1; // Required pending tail expands this to both actual messages.
        let result = compact_messages(
            &history,
            &(model.clone() as SharedModel),
            &limits,
            None,
            BTreeMap::new(),
            None,
            false,
            None,
        )
        .await;
        if payload == 1 {
            let result = result.unwrap();
            assert_eq!(&result[result.len() - 2..], tail.as_slice());
            assert_eq!(model.calls(), 1);
            assert!(prompt(&model).contains("PENDING_TASK_BEGIN"));
            assert!(
                prompt(&model).contains("PENDING_TASK_END"),
                "no suppressed replay may strand the cut-out request edges"
            );
            assert!(
                !result
                    .iter()
                    .any(|message| text(message).contains("PENDING_TASK_BEGIN")),
                "do not append a fresh human input across the pending provider boundary"
            );
            assert_eq!(
                crate::provider_tool_history::awaited_provider_tool_call_ids(&result),
                std::collections::HashSet::from(["server".to_owned()])
            );
        } else {
            assert!(result.unwrap_err().is_compaction_over_limit());
            assert_eq!(
                model.calls(),
                0,
                "irreducible pending handle is never shortened/invented"
            );
        }
    }
}

#[tokio::test]
async fn refuses_an_irreducible_floor_without_opening_or_paying_for_summary() {
    let model = summary_model("Must not be called");
    let result = compact_messages(
        &[old(), ModelMessage::user_text("hi")],
        &(model.clone() as SharedModel),
        &config(1),
        None,
        BTreeMap::new(),
        None,
        false,
        None,
    )
    .await;
    assert!(result.unwrap_err().is_compaction_over_limit());
    assert_eq!(model.calls(), 0);
}

#[tokio::test]
async fn preserves_real_start_hook_and_paid_receipt_before_late_callback_failure() {
    let model = ScriptedModel::new(|request, _| {
        assert!(super::manual_compaction::is_summary(request));
        let mut response = text_parts(&"paid oversized summary ".repeat(5_000));
        response.push(ModelStreamPart::Finish {
            finish_reason: FinishReason::Stop,
            usage: usage(11, 3),
            provider_metadata: Some(object(json!({"gateway":{"cost":0.25}}))),
        });
        Ok(response)
    });
    let collector = EventCollector::new();
    let abort = CancelToken::new();
    let cancel = abort.clone();
    let emit = hooked_emit(&collector, move |event| {
        if matches!(event, StreamEventBody::CompactionCompleted(_)) {
            cancel.cancel();
        }
        Ok(())
    });
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    config.handle_event = Some(emit);
    config.abort = Some(abort);
    let mut initial = test_session();
    initial.history.push(old());
    initial.compaction.threshold = 10_000;
    let ctx = test_context();
    let result = adam_context::scoped(
        ctx.clone(),
        ToolLoopHarness::new(config).run_step(initial, Some(user_input("Actual short input"))),
    )
    .await;
    assert!(crate::turn_cancellation::is_turn_cancellation(
        &result.unwrap_err()
    ));
    assert_eq!(
        model.calls(),
        1,
        "completed hook cancellation stops ordinary provider dispatch"
    );
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|kind| **kind == "compaction.requested")
            .count(),
        1
    );
    assert_eq!(
        collector
            .types()
            .iter()
            .filter(|kind| **kind == "compaction.completed")
            .count(),
        1
    );
    let paid = crate::applied_session::read(&ctx).unwrap().0;
    let totals = crate::turn_tag_state::get_turn_usage_state(paid.state.as_ref()).unwrap();
    assert_eq!(totals.session.input_tokens, 11);
    assert_eq!(totals.session.output_tokens, 3);
    assert_eq!(totals.session.cost_usd, 0.25);
}

#[tokio::test]
async fn truncating_a_recent_error_result_preserves_its_error_status() {
    let mut tail = tool_tail(20_000);
    if let ModelMessage::Tool { content, .. } = tail.last_mut().unwrap()
        && let adam_protocol::ToolContentPart::ToolResult { output, .. } = &mut content[0]
    {
        *output = adam_protocol::ToolResultOutput::ErrorJson {
            value: json!({"error":"real error detail ".repeat(10_000)}),
        };
    } else {
        panic!("actual typed result fixture");
    }
    let mut history = vec![old()];
    history.extend(tail);
    let (result, model) = compact(&history, 30_000, "Checkpoint", false).await;
    assert_eq!(model.calls(), 1);
    let error = result
        .iter()
        .find_map(|message| match message {
            ModelMessage::Tool { content, .. } => content.iter().find_map(|part| match part {
                adam_protocol::ToolContentPart::ToolResult { output, .. } => Some(output),
                _ => None,
            }),
            _ => None,
        })
        .unwrap();
    assert!(matches!(
        error,
        adam_protocol::ToolResultOutput::ErrorText { .. }
    ));
    assert!(crate::action_result_helpers::is_tool_result_error(error));
}
