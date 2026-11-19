//! eve's `terminal-renderer.test.ts`, continued: subagent sections across turns, session
//! boundaries, command outcomes, the prompt placeholder, the turn bar and coda, and the mid-turn
//! message queue.

use super::*;

#[tokio::test]
async fn renders_post_provider_tool_text_as_two_blocks_in_one_step() {
    use crate::client_turns::{EveStreamTranslator, SharedTurnState};
    for completion_only in [false, true] {
        let harness = make_renderer(100, 40);
        let state: SharedTurnState = Arc::default();
        let mut translator = EveStreamTranslator::new(state, false);
        let appended = |text: &str| json!({"type":"message.appended","data":{"sequence":0,"stepIndex":0,"turnId":"turn_0","messageDelta":text}});
        let completed = |text: &str| json!({"type":"message.completed","data":{"sequence":0,"stepIndex":0,"turnId":"turn_0","finishReason":"stop","message":text}});
        let mut wire = vec![
            json!({"type":"step.started","data":{"sequence":0,"stepIndex":0,"turnId":"turn_0","modelId":"model"}}),
            appended("I will search first."),
            completed("I will search first."),
            json!({"type":"actions.requested","data":{"sequence":0,"stepIndex":0,"turnId":"turn_0","actions":[{"kind":"tool-call","callId":"search","toolName":"web_search","input":{"query":"fixture-query"}}]}}),
            json!({"type":"action.result","data":{"sequence":0,"stepIndex":0,"turnId":"turn_0","status":"completed","result":{"kind":"tool-result","callId":"search","toolName":"web_search","output":{"results":[]}}}}),
        ];
        if !completion_only {
            wire.push(appended("Here is the answer after searching."));
        }
        wire.extend([
            completed("Here is the answer after searching."),
            json!({"type":"step.completed","data":{"sequence":0,"stepIndex":0,"turnId":"turn_0","finishReason":"stop","usage":{}}}),
            json!({"type":"turn.completed","data":{"sequence":0,"turnId":"turn_0"}}),
            json!({"type":"session.waiting","data":{"continuationToken":"fixture-session","wait":"next-user-message"}}),
        ]);
        let mut translated = Vec::new();
        for event in wire {
            translated.extend(translator.push(&serde_json::from_value(event).unwrap()));
        }
        translated.extend(translator.finish());
        assert_eq!(
            translated
                .iter()
                .filter(|event| matches!(event, AgentTUIStreamEvent::StepStart { .. }))
                .count(),
            1
        );
        let ids: Vec<_> = translated
            .iter()
            .filter_map(|event| match event {
                AgentTUIStreamEvent::AssistantComplete { id, .. } => Some(id.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(ids.len(), 2);
        assert_ne!(ids[0], ids[1]);
        harness
            .renderer
            .render_stream(translated, opts(Some("Search and answer."), false))
            .await;
        let snapshot = harness.screen.snapshot();
        let before = snapshot.find("I will search first.").expect(&snapshot);
        let search = snapshot.find("fixture-query").expect(&snapshot);
        let answer = snapshot
            .find("Here is the answer after searching.")
            .expect(&snapshot);
        assert!(before < search && search < answer, "{snapshot}");
        assert_eq!(
            snapshot.matches("I will search first.").count(),
            1,
            "{snapshot}"
        );
        assert_eq!(
            snapshot
                .matches("Here is the answer after searching.")
                .count(),
            1,
            "{snapshot}"
        );
        harness.renderer.shutdown();
    }
}

/// eve's `createTestAgentInfoResult({ name: "Weather Agent" })` with `agent.model` replaced.
pub(in crate::terminal_renderer) fn agent_info_with(
    model: serde_json::Value,
) -> adam_client::agent_info::AgentInfoResult {
    let owner = json!({"kind": "application"});
    let binding = |path: &str| {
        json!({
            "backing": {"externalDependencies": [], "kind": "filesystem",
                        "sourcePath": format!("/tmp/weather-agent/agent/{path}")},
            "logicalPath": path,
            "owner": owner,
        })
    };
    let json = json!({
        "agent": {
            "agentRoot": "/tmp/weather-agent/agent",
            "appRoot": "/tmp/weather-agent",
            "config": {"binding": binding("agent.ts"), "logicalPath": "agent.ts", "owner": owner,
                       "sourceId": "agent.ts", "sourceKind": "module"},
            "model": model,
            "name": "Weather Agent",
            "nodeId": "__root__",
        },
        "capabilities": {"devRoutes": true},
        "channels": {"routes": [], "shadowed": []},
        "composition": {"disabled": [], "shadowed": []},
        "connections": [],
        "diagnostics": {"discoveryErrors": 0, "discoveryWarnings": 0},
        "hooks": [],
        "instructions": {"dynamic": [], "static": []},
        "kernelEffects": [],
        "kind": "eve-agent-info",
        "memories": [],
        "mode": "development",
        "remoteAgents": {"entries": [], "total": 0},
        "sandbox": {"binding": binding("sandbox.ts"), "hasBootstrap": false, "hasOnSession": false,
                    "logicalPath": "sandbox.ts", "owner": owner, "sourceId": "sandbox.ts",
                    "sourceKind": "module"},
        "schedules": [],
        "skills": {"dynamic": [], "static": []},
        "subagents": {"local": [], "total": 0},
        "tools": {"dynamic": [], "static": []},
        "version": 4,
        "workspace": {"resourceRoot": null, "rootEntries": []},
    });
    serde_json::from_value(json).expect("valid AgentInfoResult fixture")
}

/// eve's `agentInfoWithModel(modelId, endpoint?)`.
pub(in crate::terminal_renderer) fn agent_info_with_model(
    model_id: &str,
    endpoint: Option<serde_json::Value>,
) -> adam_client::agent_info::AgentInfoResult {
    let target = model_id.split('/').next().unwrap_or("openai");
    let mut model = json!({"id": model_id, "routing": {"kind": "gateway", "target": target}});
    if let Some(endpoint) = endpoint {
        model["endpoint"] = endpoint;
    }
    agent_info_with(model)
}

pub(in crate::terminal_renderer) fn header_with(
    renderer: &TerminalRenderer,
    info: adam_client::agent_info::AgentInfoResult,
) {
    renderer.render_agent_header(AgentTUIAgentHeader {
        name: "Weather Agent".into(),
        server_url: "http://localhost:3000".into(),
        info: Some(info),
    });
}

/// Reads one prompt while `drive` feeds keys, returning what the reader resolved with.
pub(in crate::terminal_renderer) async fn read_prompt_with<F, Fut>(
    harness: &Harness,
    drive: F,
) -> Option<String>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let reading = harness
        .renderer
        .read_prompt(AgentTUISessionOptions::default());
    let driver = async {
        settle().await;
        drive().await;
    };
    let (read, ()) = tokio::join!(reading, driver);
    read
}

pub(in crate::terminal_renderer) fn usage(
    input: u64,
    output: u64,
) -> Option<crate::runner::AgentTUIStreamUsage> {
    Some(crate::runner::AgentTUIStreamUsage {
        input_tokens: Some(input),
        output_tokens: Some(output),
    })
}

fn step(call_id: &str, name: &str, key: u64, message: &str, finalized: bool) -> SubagentStepUpdate {
    SubagentStepUpdate {
        call_id: call_id.into(),
        subagent_name: name.into(),
        section_key: key,
        reasoning: String::new(),
        message: message.into(),
        finalized,
    }
}

/// "updates the status model without repeating an unchanged agent card"
#[tokio::test]
async fn updates_the_status_model_without_repeating_an_unchanged_agent_card() {
    let harness = make_renderer(80, 30);
    header_with(&harness.renderer, agent_info_with_model("old-model", None));
    harness
        .renderer
        .render_stream(
            vec![
                assistant("t1", "still here"),
                assistant_complete("t1"),
                finish(),
            ],
            opts(Some("hello"), true),
        )
        .await;
    header_with(&harness.renderer, agent_info_with_model("new-model", None));
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("new-model"), "{snapshot}");
    assert!(!snapshot.contains("old-model"));
    assert_eq!(count(&snapshot, "☰eve v"), 1);
    assert!(snapshot.contains("hello"));
    assert!(snapshot.contains("still here"));
}

/// "shows the live turn bar while waiting for the first stream event"
#[tokio::test]
async fn shows_the_live_turn_bar_while_waiting_for_the_first_stream_event() {
    let harness = make_renderer(80, 30);
    header_with(&harness.renderer, agent_info_with_model("gpt-5", None));
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("hello"), true));
    let driver = async {
        settle().await;
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let bar = lines
            .iter()
            .position(|line| *line == "• Thinking (0s)")
            .unwrap_or_else(|| panic!("{snapshot}"));
        assert_eq!(lines[bar + 1], "");
        assert!(lines[bar + 2].contains('❯'));
        assert!(lines[bar + 4].contains("gpt-5"), "{snapshot}");
        // Advance past the second boundary; the caller's paint ticker repaints.
        harness.clock.advance(2_100);
        harness.renderer.toggle_caret();
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let bar = lines
            .iter()
            .position(|line| line.contains("Thinking (2s)"))
            .unwrap_or_else(|| panic!("{snapshot}"));
        assert!(lines[bar + 2].contains('❯'));
        assert!(lines[bar + 4].contains("gpt-5"));
        drop(events);
    };
    tokio::join!(rendering, driver);
}

/// eve's `vi.advanceTimersByTimeAsync(90)` firing its fake `#tickTimer`: adam has no internal
/// interval (see the module doc), so a test simulates one firing of the caller's own loop
/// directly through [`crate::terminal_renderer::TerminalRenderer::tick_activity`].
fn hold_tool(call_id: &str) -> crate::subagent_pump::SubagentToolUpdate {
    subagent_tool(
        call_id,
        "researcher",
        &format!("{call_id}-hold"),
        "hold",
        json!({"durationMs": 45_000}),
        SubagentToolStatus::Executing,
        None,
    )
}

/// "keeps the activity ticker running while a background subagent remains live"
#[tokio::test]
async fn keeps_the_activity_ticker_running_while_a_background_subagent_remains_live() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("background", "researcher");
    subagents(renderer).background("background");
    subagents(renderer).upsert_tool(hold_tool("background"));

    renderer
        .render_stream(vec![finish()], opts(Some("start background work"), true))
        .await;
    let frames_before_tick = harness.screen.frames().len();
    assert!(renderer.tick_activity());
    assert!(harness.screen.frames().len() > frames_before_tick);

    subagents(renderer).complete("background", true);
    let frames_after_completion = harness.screen.frames().len();
    assert!(!renderer.tick_activity());
    assert_eq!(harness.screen.frames().len(), frames_after_completion);
}

/// "keeps the ticker running when one of two background subagents completes"
#[tokio::test]
async fn keeps_the_ticker_running_when_one_of_two_background_subagents_completes() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    let start_background = |call_id: &str| {
        subagents(renderer).begin(call_id, "hang-worker");
        subagents(renderer).background(call_id);
        subagents(renderer).upsert_tool(subagent_tool(
            call_id,
            "hang-worker",
            &format!("{call_id}-hold"),
            "hold",
            json!({"durationMs": 45_000}),
            SubagentToolStatus::Executing,
            None,
        ));
    };

    start_background("first");
    renderer
        .render_stream(
            vec![finish()],
            opts(Some("start first background worker"), true),
        )
        .await;
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::AssistantComplete {
                    id: "a".into(),
                    text: Some("Mock reply: a".into()),
                },
                finish(),
            ],
            opts(Some("a"), true),
        )
        .await;
    start_background("second");
    renderer
        .render_stream(
            vec![finish()],
            opts(Some("start second background worker"), true),
        )
        .await;

    subagents(renderer).complete("first", true);
    let frames_before_tick = harness.screen.frames().len();
    assert!(renderer.tick_activity());
    assert!(harness.screen.frames().len() > frames_before_tick);

    subagents(renderer).complete("second", true);
    let frames_after_completion = harness.screen.frames().len();
    assert!(!renderer.tick_activity());
    assert_eq!(harness.screen.frames().len(), frames_after_completion);
}

/// "stops background activity ticking when a session boundary abandons its child"
#[tokio::test]
async fn stops_background_activity_ticking_when_a_session_boundary_abandons_its_child() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("background", "researcher");
    subagents(renderer).background("background");
    subagents(renderer).upsert_tool(hold_tool("background"));

    renderer.render_session_boundary();
    let frames_after_boundary = harness.screen.frames().len();
    assert!(!renderer.tick_activity());
    assert_eq!(harness.screen.frames().len(), frames_after_boundary);
}

/// "commits completed foreground turns ahead of a live background subagent"
#[tokio::test]
async fn commits_completed_foreground_turns_ahead_of_a_live_background_subagent() {
    let harness = make_renderer(48, 8);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("background", "researcher");
    renderer.render_notice("EARLY_SETTLED_FOREGROUND_ONE");
    renderer.render_notice("EARLY_SETTLED_FOREGROUND_TWO");
    subagents(renderer).background("background");
    subagents(renderer).upsert_step(step(
        "background",
        "researcher",
        0,
        "still researching background details",
        false,
    ));
    for (id, answer, prompt) in [
        (
            "answer-1",
            "FIRST_COMPLETED_ANSWER",
            "FIRST_COMPLETED_PROMPT",
        ),
        (
            "answer-2",
            "SECOND_COMPLETED_ANSWER",
            "SECOND_COMPLETED_PROMPT",
        ),
    ] {
        renderer
            .render_stream(
                vec![
                    AgentTUIStreamEvent::AssistantComplete {
                        id: id.into(),
                        text: Some(answer.into()),
                    },
                    finish(),
                ],
                opts(Some(prompt), true),
            )
            .await;
    }
    let transcript = harness.screen.snapshot();
    for needle in [
        "EARLY_SETTLED_FOREGROUND_ONE",
        "EARLY_SETTLED_FOREGROUND_TWO",
        "FIRST_COMPLETED_PROMPT",
        "FIRST_COMPLETED_ANSWER",
        "SECOND_COMPLETED_PROMPT",
        "SECOND_COMPLETED_ANSWER",
        "still researching background details",
    ] {
        assert!(transcript.contains(needle), "{needle}\n{transcript}");
    }
    subagents(renderer).complete("background", true);
    assert!(!harness.screen.snapshot().contains("hidden while streaming"));
}

/// "keeps parent completion provisional until delayed child output reaches its boundary"
#[tokio::test]
async fn keeps_parent_completion_provisional_until_delayed_child_output_reaches_its_boundary() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("s1", "researcher");
    subagents(renderer).upsert_step(step("s1", "researcher", 0, "parent-visible output", true));
    subagents(renderer).complete("s1", false);
    renderer
        .render_stream(vec![finish()], opts(None, true))
        .await;
    subagents(renderer).begin("s1", "researcher");
    subagents(renderer).upsert_step(step("s1", "researcher", 1, "delayed child output", true));
    assert!(harness.screen.snapshot().contains("delayed child output"));
    assert!(!harness.screen.snapshot().contains("└ Done"));
    subagents(renderer).complete("s1", true);
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "next");
        settle().await;
        assert!(
            !harness
                .screen
                .live_region()
                .to_text()
                .contains("subagent(researcher)")
        );
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("next"));
}

async fn settles_only_the_cancelled_turns_top_level_tools(idle: bool) {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    subagents(renderer).begin("background", "researcher");
    subagents(renderer).background("background");
    subagents(renderer).upsert_tool(subagent_tool(
        "background",
        "researcher",
        "child-bash",
        "bash",
        json!({"command": "background-child"}),
        SubagentToolStatus::Executing,
        None,
    ));
    let events = vec![
        tool_call("current-bash", "bash", json!({"command": "idle-current"})),
        AgentTUIStreamEvent::TurnCancelled,
        finish(),
    ];
    if idle {
        renderer
            .render_idle_stream(AgentTUIStreamResult::from_events(events), opts(None, true))
            .await;
    } else {
        renderer.render_stream(events, opts(None, true)).await;
    }
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("background-child"), "{snapshot}");
    assert!(snapshot.contains("idle-current"));
    assert_eq!(count(&snapshot, "interrupted"), 1, "{snapshot}");
}

/// "settles only the %s cancelled turn's top-level tools" (`active`)
#[tokio::test]
async fn settles_only_the_active_cancelled_turns_top_level_tools() {
    settles_only_the_cancelled_turns_top_level_tools(false).await;
}

/// "settles only the %s cancelled turn's top-level tools" (`idle`)
#[tokio::test]
async fn settles_only_the_idle_cancelled_turns_top_level_tools() {
    settles_only_the_cancelled_turns_top_level_tools(true).await;
}

/// "renders parallel calls to the same subagent as ordinal-numbered sections"
#[tokio::test]
async fn renders_parallel_calls_to_the_same_subagent_as_ordinal_numbered_sections() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    let calls = [
        ("s1", "echo-marker-1"),
        ("s2", "echo-marker-2"),
        ("s3", "echo-marker-3"),
    ];
    for finalized in [false, true] {
        for (call_id, token) in calls {
            subagents(renderer).upsert_step(step(
                call_id,
                "echo-marker",
                0,
                &format!("SUBAGENT_TOKEN={token}"),
                finalized,
            ));
        }
    }
    renderer
        .render_stream(vec![finish()], opts(None, true))
        .await;
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert_eq!(count(&snapshot, "※ subagent(echo-marker:"), 3, "{snapshot}");
    for ordinal in 1..=3 {
        assert!(snapshot.contains(&format!("※ subagent(echo-marker:{ordinal})")));
        assert!(snapshot.contains(&format!("SUBAGENT_TOKEN=echo-marker-{ordinal}")));
    }
}

/// "windows one subagent's children to the most recent row"
#[tokio::test]
async fn windows_one_subagents_children_to_the_most_recent_row() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header(renderer);
    for index in 1..=8 {
        subagents(renderer).upsert_step(step(
            "s1",
            "echo-marker",
            index,
            &format!("SUBAGENT_TOKEN=token-{index}"),
            true,
        ));
    }
    renderer
        .render_stream(vec![finish()], opts(None, true))
        .await;
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert_eq!(count(&snapshot, "※ subagent(echo-marker)"), 1, "{snapshot}");
    assert!(!snapshot.contains("#1"));
    assert!(snapshot.contains("(7 more)"));
    assert!(!snapshot.contains("SUBAGENT_TOKEN=token-7"));
    assert!(snapshot.contains("SUBAGENT_TOKEN=token-8"));
}

/// "commits the one-line session boundary"
#[test]
fn commits_the_one_line_session_boundary() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_notice("anchor");
    harness.renderer.render_session_boundary();
    harness.renderer.shutdown();
    assert!(
        harness
            .screen
            .snapshot()
            .contains("┌── Session restarted, clear context.")
    );
}

/// eve's "closes the dying turn's coda at the boundary"; also covers the todo-panel dismissal
/// asserted by an earlier revision of that same test.
#[tokio::test]
async fn closes_the_dying_turns_coda_and_dismisses_the_todo_panel_at_the_boundary() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "hey agent");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("hey agent"));
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                tool_call(
                    "t1",
                    "todo",
                    json!({"todos": [
                        {"content": "first task", "status": "in_progress"},
                        {"content": "second task", "status": "pending"},
                    ]}),
                ),
                assistant("m1", "working"),
                assistant_complete("m1"),
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(25_000, 40),
                },
                AgentTUIStreamEvent::Finish {
                    usage: usage(25_000, 40),
                },
            ],
            opts(None, true),
        )
        .await;
    assert!(
        harness.screen.snapshot().contains("first task"),
        "{}",
        harness.screen.snapshot()
    );
    renderer.render_session_boundary();
    let snapshot = harness.screen.snapshot();
    let coda = snapshot.find("└ Done in");
    assert!(coda.is_some(), "{snapshot}");
    assert!(coda < snapshot.find("┌── Session restarted"));
    assert!(!snapshot.contains("first task"));
    let read = read_prompt_with(&harness, || async {
        assert_eq!(count(&harness.screen.snapshot(), "└ Done in"), 1);
        renderer.push_key(TerminalKey::CtrlC);
        settle().await;
        assert!(harness.screen.snapshot().contains('❯'));
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(read, None);
}

/// "shows a typed mid-stream draft behind a dim inert prompt mark"
#[tokio::test]
async fn shows_a_typed_mid_stream_draft_behind_a_dim_inert_prompt_mark() {
    let harness = make_renderer(80, 30);
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("hello"), true));
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains('❯'));
        type_text(&harness.renderer, "next question");
        settle().await;
        harness.screen.expect_text("❯ next question");
        let styled = harness.screen.live_region().to_styled_text();
        assert!(styled.contains("dim»❯"), "{styled}");
        assert!(!styled.contains("«cyan»❯"));
        drop(events);
    };
    tokio::join!(rendering, driver);
}

/// "renders an idle wake turn without corrupting the active prompt draft"
#[tokio::test]
async fn renders_an_idle_wake_turn_without_corrupting_the_active_prompt_draft() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "draft in progress");
        settle().await;
        renderer
            .render_idle_stream(
                AgentTUIStreamResult::from_events(vec![
                    tool_call("cancel-1", "task_cancel", json!({"taskIds": ["task_123"]})),
                    tool_result(
                        "cancel-1",
                        json!({"tasks": [{"status": "cancelled", "taskId": "task_123"}]}),
                    ),
                    assistant("wake-1", "Research finished."),
                    assistant_complete("wake-1"),
                    finish(),
                ]),
                opts(None, true),
            )
            .await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("Research finished."), "{snapshot}");
        assert!(snapshot.contains("draft in progress"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("draft in progress"));
}

/// "never submits an empty or whitespace-only prompt"
#[tokio::test]
async fn never_submits_an_empty_or_whitespace_only_prompt() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        renderer.push_key(TerminalKey::Enter);
        type_text(renderer, "   ");
        renderer.push_key(TerminalKey::Enter);
        type_text(renderer, "hello");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("   hello"));
}

/// "recalls a previous prompt with the up arrow"
#[tokio::test]
async fn recalls_a_previous_prompt_with_the_up_arrow() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let first = read_prompt_with(&harness, || async {
        type_text(renderer, "first message");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(first.as_deref(), Some("first message"));
    let second = read_prompt_with(&harness, || async {
        type_text(renderer, "draft");
        renderer.push_key(TerminalKey::Up);
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(second.as_deref(), Some("first message"));
}

/// "renders the setup attention line with a warning glyph and a blue command"
#[test]
fn renders_the_setup_attention_line_with_a_warning_glyph_and_a_blue_command() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_setup_warning("1 setup issue: AI Gateway credentials · /model");
    assert!(
        harness
            .screen
            .snapshot()
            .contains("⚠ 1 setup issue: AI Gateway credentials · /model")
    );
    let styled = harness.screen.styled_text();
    assert!(styled.contains("blue»/model"), "{styled}");
}

/// "clears the setup attention line once its issue is resolved"
#[test]
fn clears_the_setup_attention_line_once_its_issue_is_resolved() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_setup_warning("1 setup issue: not logged in · /deploy");
    assert!(harness.screen.snapshot().contains("not logged in"));
    harness.renderer.clear_setup_warning();
    assert!(!harness.screen.snapshot().contains("not logged in"));
}

/// "hangs a command outcome under its invocation with the elbow connector"
#[test]
fn hangs_a_command_outcome_under_its_invocation_with_the_elbow_connector() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_command_result("/model dismissed.", ResultTone::Neutral);
    harness.renderer.shutdown();
    assert!(harness.screen.snapshot().contains("⎿  /model dismissed."));
}

/// "strips complete ANSI styles from command outcomes"
#[test]
fn strips_complete_ansi_styles_from_command_outcomes() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_command_result(
        "Model changed to \x1b[1mchatgpt/gpt-5.6-sol\x1b[22m. Live on your next prompt.",
        ResultTone::Neutral,
    );
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("⎿  Model changed to chatgpt/gpt-5.6-sol. Live on your next prompt."),
        "{snapshot}"
    );
    assert!(!snapshot.contains("[1m"));
    assert!(!snapshot.contains("[22m"));
}

/// "hangs a successful command outcome from an elbow into a full-intensity rail"
#[test]
fn hangs_a_successful_command_outcome_from_an_elbow_into_a_full_intensity_rail() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_command_result(
        "Registry items added: channel/photon-imessage.\nText your agent: +15550000000\nPhoton project: https://app.photon.codes/dashboard/project-id",
        ResultTone::Success,
    );
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("⎿  ✓ Registry items added: channel/photon-imessage."),
        "{snapshot}"
    );
    assert!(snapshot.contains("│ Text your agent: +15550000000"));
    assert!(snapshot.contains("└ Photon project: https://app.photon.codes/dashboard/project-id"));
    let styled = harness.screen.styled_text();
    assert!(styled.contains("green»✓"), "{styled}");
    assert!(!styled.contains("dim»Text your agent"));
}

/// "keeps a single-line successful command result under the elbow"
#[test]
fn keeps_a_single_line_successful_command_result_under_the_elbow() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_command_result(
        "Registry items added: connection/linear.",
        ResultTone::Success,
    );
    harness.renderer.shutdown();
    assert!(
        harness
            .screen
            .snapshot()
            .contains("⎿  ✓ Registry items added: connection/linear.")
    );
}

/// "pulses a running command's gutter"
#[test]
fn pulses_a_running_commands_gutter() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_command_echo("/add connection/notion");
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot
            .lines()
            .any(|line| line == "▪ /add connection/notion" || line == "  /add connection/notion"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("│ /add connection/notion"));
    renderer.shutdown();
}

/// "holds a running command's gutter still while its setup panel pulses"
#[test]
fn holds_a_running_commands_gutter_still_while_its_setup_panel_pulses() {
    use crate::setup_flow::SetupFlowIndicator;

    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_command_echo("/deploy");
    super::setup::flow(&harness).begin("", SetupFlowIndicator::Spinner);

    assert!(
        harness
            .screen
            .snapshot()
            .lines()
            .any(|line| line == "▪ /deploy")
    );
    let styled = harness.screen.styled_text();
    assert!(styled.contains("dim»▪"), "{styled}");
    super::setup::flow(&harness).end(false);
    renderer.shutdown();
}

/// "keeps a running command pending when an idle session stream closes"
#[tokio::test]
async fn keeps_a_running_command_pending_when_an_idle_session_stream_closes() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_command_echo("/model anthropic/claude-opus-4.6 default");
    renderer
        .render_idle_stream(
            AgentTUIStreamResult::from_events(Vec::new()),
            opts(None, true),
        )
        .await;
    renderer.finish_command(CommandFinish::Result {
        message: Some(String::new()),
        summary: Some("Model set to anthropic/claude-opus-4.6 default".into()),
    });
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot
            .lines()
            .any(|line| line == "* Model set to anthropic/claude-opus-4.6 default"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("/model anthropic"));
    renderer.shutdown();
}

/// "replaces a settled command with its dimmed summary"
#[test]
fn replaces_a_settled_command_with_its_dimmed_summary() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_command_echo("/add connection/notion");
    renderer.finish_command(CommandFinish::Result {
        message: Some(String::new()),
        summary: Some("Added connection/notion".into()),
    });
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot
            .lines()
            .any(|line| line == "* Added connection/notion"),
        "{snapshot}"
    );
    assert!(!snapshot.contains("/add connection/notion"));
    assert!(!snapshot.contains("⎿"));
    let styled = harness.screen.styled_text();
    assert!(styled.contains("dim»Added connection/notion"), "{styled}");
}

/// "hangs a settled command's details under its summary"
#[test]
fn hangs_a_settled_commands_details_under_its_summary() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_command_echo("/add channel/slack");
    renderer.finish_command(CommandFinish::Result {
        message: Some("Finish with `eve add channel/slack --skip-install`".into()),
        summary: Some("Added channel/slack · setup not finished".into()),
    });
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains(
            "* Added channel/slack · setup not finished\n   ⎿  Finish with `eve add channel/slack --skip-install`"
        ),
        "{snapshot}"
    );
}

/// "keeps the invocation when a settled command has no summary"
#[test]
fn keeps_the_invocation_when_a_settled_command_has_no_summary() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.begin_command_echo("/deploy");
    renderer.finish_command(CommandFinish::Result {
        message: Some("Deployed: https://example.vercel.app".into()),
        summary: None,
    });
    renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(
        snapshot.contains("* /deploy\n   ⎿  Deployed: https://example.vercel.app"),
        "{snapshot}"
    );
}

/// "marks a failed automatic command and keeps its multiline outcome in one result block"
#[test]
fn marks_a_failed_automatic_command_and_keeps_its_multiline_outcome_in_one_result_block() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_command_invocation("/deploy", true);
    harness.renderer.render_command_result(
        "Authentication was refreshed, but example.vercel.app is unavailable: Access denied.\n\nTRUSTED_SOURCES_ENVIRONMENT_MISMATCH",
        ResultTone::Error,
    );
    harness.renderer.shutdown();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("│ ⨯ /deploy"), "{snapshot}");
    assert!(snapshot.contains("⎿  Authentication was refreshed"));
    assert!(snapshot.contains("TRUSTED_SOURCES_ENVIRONMENT_MISMATCH"));
    assert!(!snapshot.contains("· Authentication was refreshed"));
}

/// "invites with a quiet placeholder until typing starts"
#[tokio::test]
async fn invites_with_a_quiet_placeholder_until_typing_starts() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        let snapshot = harness.screen.snapshot();
        assert!(!snapshot.contains("↑ 0"));
        assert!(snapshot.contains("❯ Send a message…"), "{snapshot}");
        type_text(renderer, "hello");
        settle().await;
        assert!(harness.screen.snapshot().contains("❯ hello"));
        assert!(!harness.screen.snapshot().contains("Send a message…"));
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert!(harness.screen.snapshot().contains("Thinking (0s)"));
    assert_eq!(read.as_deref(), Some("hello"));
}

/// "shows the live turn bar as soon as the prompt is submitted"
#[tokio::test]
async fn shows_the_live_turn_bar_as_soon_as_the_prompt_is_submitted() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "hello");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("hello"));
    assert!(harness.screen.snapshot().contains("• Thinking (0s)"));
    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(None, true));
    let driver = async {
        settle().await;
        assert!(!harness.screen.snapshot().contains('⊙'));
        assert!(harness.screen.snapshot().contains("Thinking (0s)"));
        drop(events);
    };
    tokio::join!(rendering, driver);
}

/// "commits an end-of-turn stats coda when control returns to the prompt"
#[tokio::test]
async fn commits_an_end_of_turn_stats_coda_when_control_returns_to_the_prompt() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let read = read_prompt_with(&harness, || async {
        type_text(renderer, "hey agent");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(read.as_deref(), Some("hey agent"));
    harness.clock.advance(1_000);
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                assistant("m1", "Hello!"),
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(18_000, 40),
                },
                AgentTUIStreamEvent::StepStart { model_id: None },
                assistant_complete("m1"),
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(2_500, 3),
                },
                // The finish event repeats the last step's usage; it must not double-count.
                AgentTUIStreamEvent::Finish {
                    usage: usage(2_500, 3),
                },
            ],
            opts(None, true),
        )
        .await;
    assert!(!harness.screen.snapshot().contains("\n└ "));
    let read = read_prompt_with(&harness, || async {
        let snapshot = harness.screen.snapshot();
        assert!(
            snapshot.contains("└ Done in 1s ── ↑ 20.5K ↓ 43"),
            "{snapshot}"
        );
        renderer.push_key(TerminalKey::CtrlC);
        settle().await;
        assert!(harness.screen.snapshot().contains('❯'));
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(read, None);
}

/// "closes a quick, cheap turn without a stats coda"
#[tokio::test]
async fn closes_a_quick_cheap_turn_without_a_stats_coda() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    read_prompt_with(&harness, || async {
        type_text(renderer, "hey");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                assistant("m1", "Hi!"),
                assistant_complete("m1"),
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(4_500, 43),
                },
                AgentTUIStreamEvent::Finish {
                    usage: usage(4_500, 43),
                },
            ],
            opts(None, true),
        )
        .await;
    let read = read_prompt_with(&harness, || async {
        assert!(!harness.screen.snapshot().contains("\n└ "));
        renderer.push_key(TerminalKey::CtrlC);
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(read, None);
}

/// "retires the placeholder after the first user message"
#[tokio::test]
async fn retires_the_placeholder_after_the_first_user_message() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let first = read_prompt_with(&harness, || async {
        assert!(harness.screen.snapshot().contains("❯ Send a message…"));
        type_text(renderer, "hello");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    assert_eq!(first.as_deref(), Some("hello"));
    renderer
        .render_stream(vec![finish()], opts(Some("hello"), true))
        .await;
    let second = read_prompt_with(&harness, || async {
        assert!(harness.screen.snapshot().contains('❯'));
        assert!(!harness.screen.snapshot().contains("Send a message…"));
        type_text(renderer, "again");
        settle().await;
        assert!(harness.screen.snapshot().contains("❯ again"));
        renderer.push_key(TerminalKey::CtrlC);
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(second, None);
}

/// "keeps collapsed reasoning out of the transcript behind the turn bar"
#[tokio::test]
async fn keeps_collapsed_reasoning_out_of_the_transcript_behind_the_turn_bar() {
    let harness = make_renderer(80, 30);
    header_with(&harness.renderer, agent_info_with_model("gpt-5", None));
    let (events, result, _, _) = live_stream();
    let rendering = harness
        .renderer
        .render_stream_result(result, opts(Some("weather in SF"), true));
    let driver = async {
        settle().await;
        events
            .unbounded_send(AgentTUIStreamEvent::ReasoningDelta {
                id: "r1".into(),
                delta: "the plan is to check the forecast".into(),
            })
            .expect("send");
        settle().await;
        let snapshot = harness.screen.snapshot();
        let lines: Vec<&str> = snapshot.lines().collect();
        let bar = lines
            .iter()
            .position(|line| line.contains("Thinking (0s)"))
            .unwrap_or_else(|| panic!("{snapshot}"));
        assert!(
            !snapshot.contains("the plan is to check the forecast"),
            "{snapshot}"
        );
        assert!(lines[bar + 2].contains('❯'));
        assert!(lines[bar + 4].contains("gpt-5"));
        events
            .unbounded_send(AgentTUIStreamEvent::ReasoningComplete { id: "r1".into() })
            .expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("the plan is to check the forecast"));
    assert!(!snapshot.contains("Thought for"));
}

/// "closes a long thinking turn with the coda, not a thought bar"
#[tokio::test]
async fn closes_a_long_thinking_turn_with_the_coda_not_a_thought_bar() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    read_prompt_with(&harness, || async {
        type_text(renderer, "hard question");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(None, true));
    let driver = async {
        events
            .unbounded_send(AgentTUIStreamEvent::ReasoningDelta {
                id: "r1".into(),
                delta: "hm".into(),
            })
            .expect("send");
        settle().await;
        harness.clock.advance(12_000);
        events
            .unbounded_send(AgentTUIStreamEvent::ReasoningComplete { id: "r1".into() })
            .expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    let read = read_prompt_with(&harness, || async {
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("└ Done in 12s"), "{snapshot}");
        assert!(!snapshot.contains("Thought for"));
        renderer.push_key(TerminalKey::CtrlC);
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(read, None);
}

/// "queues a mid-turn Enter into the pinned panel and drains it as the next prompt"
#[tokio::test]
async fn queues_a_mid_turn_enter_into_the_pinned_panel_and_drains_it_as_the_next_prompt() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        assert!(harness.screen.snapshot().contains('❯'));
        type_text(renderer, "follow-up question");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("Queue 1/5"), "{snapshot}");
        assert!(snapshot.contains("└ follow-up question"));
        drop(events);
    };
    tokio::join!(rendering, driver);
    assert_eq!(
        renderer.take_queued_prompt().as_deref(),
        Some("follow-up question")
    );
    assert_eq!(renderer.take_queued_prompt(), None);
}

/// "runs a mid-turn /cancel as a control instead of queueing it"
#[tokio::test]
async fn runs_a_mid_turn_cancel_as_a_control_instead_of_queueing_it() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, result, cancels, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        type_text(renderer, "/cancel");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("/cancel"));
        assert!(
            snapshot.contains("Turn cancellation requested."),
            "{snapshot}"
        );
        assert!(snapshot.contains("Cancelling turn…"));
        events
            .unbounded_send(AgentTUIStreamEvent::TurnCancelled)
            .expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    assert_eq!(renderer.take_queued_prompt(), None);
    assert!(harness.screen.snapshot().contains("Cancelled"));
}

/// "interrupts a pending /cancel on Ctrl+C and arms the next press to exit"
#[tokio::test]
async fn interrupts_a_pending_cancel_on_ctrl_c_and_arms_the_next_press_to_exit() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, result, cancels, aborts) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        type_text(renderer, "/cancel");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
        assert!(harness.screen.snapshot().contains("Cancelling turn…"));
        renderer.push_key(TerminalKey::CtrlC);
    };
    let (outcome, ()) = tokio::join!(rendering, driver);
    drop(events);
    assert_eq!(outcome, AgentTUIStreamOutcome::Interrupted);
    assert_eq!(aborts.load(Ordering::SeqCst), 1);
    assert_eq!(cancels.load(Ordering::SeqCst), 1);
    assert!(
        harness.screen.snapshot().contains("Interrupted"),
        "{}",
        harness.screen.snapshot()
    );
    let read = read_prompt_with(&harness, || async {
        assert!(
            harness
                .screen
                .snapshot()
                .contains("Press Ctrl+C again to exit")
        );
        renderer.push_key(TerminalKey::CtrlC);
    })
    .await;
    assert_eq!(read, None);
    assert!(renderer.exit_requested());
}

/// "steers each Enter message without cancelling the turn"
#[tokio::test]
async fn steers_each_enter_message_without_cancelling_the_turn() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, mut result, cancels, _) = live_stream();
    let steered = Arc::new(parking_lot::Mutex::new(Vec::<String>::new()));
    let recorded = steered.clone();
    result.steer = Some(Arc::new(move |message: String| {
        recorded.lock().push(message);
        Box::pin(async { Ok(()) })
    }));
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        type_text(renderer, "go north");
        renderer.push_key(TerminalKey::Enter);
        type_text(renderer, "go south");
        renderer.push_key(TerminalKey::Enter);
        settle().await;
        assert_eq!(cancels.load(Ordering::SeqCst), 0);
        assert_eq!(
            *steered.lock(),
            vec!["go north".to_string(), "go south".to_string()]
        );
        assert!(!harness.screen.snapshot().contains("Queue"));
        events.unbounded_send(finish()).expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    assert_eq!(renderer.take_queued_prompt(), None);
}

/// "cancels the turn on the first empty-queue Esc"
#[tokio::test]
async fn cancels_the_turn_on_the_first_empty_queue_esc() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let (events, result, cancels, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("long task"), true));
    let driver = async {
        settle().await;
        renderer.push_key(TerminalKey::Escape);
        settle().await;
        assert_eq!(cancels.load(Ordering::SeqCst), 1);
        assert!(harness.screen.snapshot().contains("Cancelling turn…"));
        events
            .unbounded_send(AgentTUIStreamEvent::TurnCancelled)
            .expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    assert!(harness.screen.snapshot().contains("Cancelled"));
}
