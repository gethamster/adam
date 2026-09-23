//! eve's `terminal-renderer.test.ts`, continued: the persistent status line.

use super::turns::{agent_info_with, agent_info_with_model, header_with, read_prompt_with, usage};
use super::*;
use crate::vercel_status::{ProjectIdentity, VercelStatusSnapshot};

fn vercel_status() -> VercelStatusSnapshot {
    VercelStatusSnapshot {
        identity: Some(ProjectIdentity {
            project_name: "my-agent".into(),
        }),
        model_team_slug: None,
    }
}

/// eve's `agentInfoWithDynamicModel()`.
fn dynamic_model_info() -> adam_client::agent_info::AgentInfoResult {
    agent_info_with(json!({
        "routing": {
            "kind": "dynamic",
            "resolver": {
                "eventNames": ["step.started"],
                "slug": "model",
                "logicalPath": "agent.ts",
                "owner": {"kind": "application"},
                "sourceId": "agent-model",
                "sourceKind": "module",
            },
        },
    }))
}

fn model_with(
    model_id: &str,
    extras: serde_json::Value,
) -> adam_client::agent_info::AgentInfoResult {
    let target = model_id.split('/').next().unwrap_or("openai");
    let mut model = json!({
        "id": model_id,
        "endpoint": {"kind": "gateway", "connected": true, "credential": "oidc"},
        "routing": {"kind": "gateway", "target": target},
    });
    if let (Some(model), Some(extras)) = (model.as_object_mut(), extras.as_object()) {
        for (key, value) in extras {
            model.insert(key.clone(), value.clone());
        }
    }
    agent_info_with(model)
}

fn below_prompt(snapshot: &str) -> String {
    let lines: Vec<&str> = snapshot.lines().collect();
    let prompt = lines
        .iter()
        .position(|line| line.contains('❯'))
        .unwrap_or_else(|| panic!("{snapshot}"));
    lines[prompt + 1..].join("\n")
}

/// "renders the model and Vercel link without the local port under the prompt row"
#[tokio::test]
async fn renders_the_model_and_vercel_link_without_the_local_port_under_the_prompt_row() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header_with(
        renderer,
        agent_info_with_model(
            "anthropic/claude-sonnet-5",
            Some(json!({"kind": "gateway", "connected": false})),
        ),
    );
    read_prompt_with(&harness, || async {
        renderer.set_vercel_status(vercel_status());
        assert!(
            harness.screen.snapshot().contains("⚠ ai-gateway"),
            "{}",
            harness.screen.snapshot()
        );
        header_with(
            renderer,
            agent_info_with_model(
                "anthropic/claude-sonnet-5",
                Some(json!({"kind": "gateway", "connected": true, "credential": "oidc"})),
            ),
        );
        let status = below_prompt(&harness.screen.snapshot());
        assert!(!status.contains(":3000"));
        assert!(status.contains("anthropic/claude-sonnet-5"), "{status}");
        assert!(status.contains("· ai-gateway(oidc:my-agent)"), "{status}");
        assert!(!status.contains("⚠ ai-gateway"));
        assert!(!status.contains("↑ 0"));
        assert!(!status.contains("/deploy pending"));
        type_text(renderer, "done");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;
}

/// "shows dynamic model below the prompt after replacing a static model"
#[tokio::test]
async fn shows_dynamic_model_below_the_prompt_after_replacing_a_static_model() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header_with(renderer, agent_info_with_model("openai/gpt-5.6-sol", None));
    read_prompt_with(&harness, || async {
        header_with(renderer, dynamic_model_info());
        let footer = below_prompt(&harness.screen.snapshot());
        assert!(footer.contains("dynamic model"), "{footer}");
        assert!(!footer.contains("openai/gpt-5.6-sol"));
        assert!(!footer.contains("⚠ ai-gateway"));
        type_text(renderer, "done");
        renderer.push_key(TerminalKey::Enter);
    })
    .await;

    let step = |model: &str| AgentTUIStreamEvent::StepStart {
        model_id: Some(model.into()),
    };
    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("hi"), true));
    let driver = async {
        events
            .unbounded_send(step("openai/gpt-5.6-luna"))
            .expect("send");
        settle().await;
        assert!(
            harness
                .screen
                .snapshot()
                .contains("dynamic model · openai/gpt-5.6-luna")
        );
        events
            .unbounded_send(step("openai/gpt-5.6-sol"))
            .expect("send");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("dynamic model · openai/gpt-5.6-sol"));
        assert!(!snapshot.contains("openai/gpt-5.6-luna"));
        events.unbounded_send(finish()).expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    assert!(
        harness
            .screen
            .snapshot()
            .contains("dynamic model · openai/gpt-5.6-sol")
    );

    let (events, result, _, _) = live_stream();
    let rendering = renderer.render_stream_result(result, opts(Some("hello again"), true));
    let driver = async {
        events
            .unbounded_send(AgentTUIStreamEvent::TurnStart {
                turn_id: "next-turn".into(),
            })
            .expect("send");
        settle().await;
        let snapshot = harness.screen.snapshot();
        assert!(snapshot.contains("dynamic model"));
        assert!(!snapshot.contains("openai/gpt-5.6-sol"), "{snapshot}");
        events
            .unbounded_send(step("openai/gpt-5.6-luna"))
            .expect("send");
        events.unbounded_send(finish()).expect("send");
        drop(events);
    };
    tokio::join!(rendering, driver);
    assert!(
        harness
            .screen
            .snapshot()
            .contains("dynamic model · openai/gpt-5.6-luna")
    );
    renderer.render_session_boundary();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("dynamic model"));
    assert!(!snapshot.contains("openai/gpt-5.6-luna"), "{snapshot}");
}

async fn idle(renderer: &TerminalRenderer, events: Vec<AgentTUIStreamEvent>) {
    renderer
        .render_idle_stream(AgentTUIStreamResult::from_events(events), opts(None, true))
        .await;
}

/// "clears an idle turn's model before resolution and preserves same-turn continuations"
#[tokio::test]
async fn clears_an_idle_turns_model_before_resolution_and_preserves_same_turn_continuations() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    header_with(renderer, dynamic_model_info());
    let turn = |id: &str| AgentTUIStreamEvent::TurnStart { turn_id: id.into() };
    idle(
        renderer,
        vec![
            turn("first"),
            AgentTUIStreamEvent::StepStart {
                model_id: Some("openai/gpt-5.6-sol".into()),
            },
        ],
    )
    .await;
    assert!(
        harness
            .screen
            .snapshot()
            .contains("dynamic model · openai/gpt-5.6-sol")
    );
    idle(renderer, vec![turn("first")]).await;
    assert!(
        harness
            .screen
            .snapshot()
            .contains("dynamic model · openai/gpt-5.6-sol")
    );
    idle(
        renderer,
        vec![
            turn("wake"),
            AgentTUIStreamEvent::Error {
                error_text: "Model selection failed".into(),
                hint: None,
                detail: None,
            },
        ],
    )
    .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("dynamic model"));
    assert!(!snapshot.contains("openai/gpt-5.6-sol"), "{snapshot}");
    assert!(snapshot.contains("Model selection failed"));
}

/// "bounds model display data without interrupting the stream (%#)" — the string case; adam's
/// `step-start` carries `Option<String>`, so eve's `null`/`42`/`{}` payloads are rejected at the
/// wire boundary and cannot reach the renderer.
#[tokio::test]
async fn bounds_model_display_data_without_interrupting_the_stream() {
    let harness = make_renderer(320, 30);
    let renderer = &harness.renderer;
    header_with(renderer, dynamic_model_info());
    idle(
        renderer,
        vec![
            AgentTUIStreamEvent::StepStart {
                model_id: Some("x".repeat(10_000)),
            },
            AgentTUIStreamEvent::AssistantComplete {
                id: "answer".into(),
                text: Some("Hello Alice.".into()),
            },
        ],
    )
    .await;
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("Hello Alice."));
    assert!(snapshot.contains("dynamic model"));
    assert!(snapshot.contains(&"x".repeat(256)), "{snapshot}");
    assert!(!snapshot.contains(&"x".repeat(257)));
}

/// "keeps the token flow off the status line after a turn reports usage"
#[tokio::test]
async fn keeps_the_token_flow_off_the_status_line_after_a_turn_reports_usage() {
    let harness = make_renderer(80, 30);
    harness
        .renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                assistant("t1", "Hi."),
                assistant_complete("t1"),
                AgentTUIStreamEvent::StepFinish {
                    usage: usage(500, 300),
                },
                AgentTUIStreamEvent::Finish {
                    usage: usage(500, 300),
                },
            ],
            opts(Some("hello"), true),
        )
        .await;
    let snapshot = harness.screen.snapshot();
    assert!(!snapshot.contains("↑ 500"));
    assert!(!snapshot.contains("↓ 300"));
}

/// "renders the reasoning level and fast marker on the model segment"
#[test]
fn renders_the_reasoning_level_and_fast_marker_on_the_model_segment() {
    let harness = make_renderer(100, 30);
    harness.renderer.render_notice("anchor");
    header_with(
        &harness.renderer,
        model_with(
            "xai/grok-4.5",
            json!({"reasoning": "xhigh", "providerOptions": {"gateway": {"serviceTier": "priority"}}}),
        ),
    );
    harness.renderer.set_vercel_status(vercel_status());
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("xai/grok-4.5@xhigh ↯"), "{snapshot}");
}

/// "hides the provider-default reasoning sentinel and non-priority tiers"
#[test]
fn hides_the_provider_default_reasoning_sentinel_and_non_priority_tiers() {
    let harness = make_renderer(100, 30);
    harness.renderer.render_notice("anchor");
    header_with(
        &harness.renderer,
        model_with(
            "xai/grok-4.5",
            json!({"reasoning": "provider-default", "providerOptions": {"gateway": {"serviceTier": "flex"}}}),
        ),
    );
    harness.renderer.set_vercel_status(vercel_status());
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("xai/grok-4.5"), "{snapshot}");
    assert!(!snapshot.contains("@provider-default"));
    assert!(!snapshot.contains('↯'));
}

/// "keeps the model and Vercel segments across reset while tokens stay clear"
#[tokio::test]
async fn keeps_the_model_and_vercel_segments_across_reset_while_tokens_stay_clear() {
    let harness = make_renderer(100, 30);
    let renderer = &harness.renderer;
    header_with(
        renderer,
        agent_info_with_model(
            "anthropic/claude-sonnet-5",
            Some(json!({"kind": "gateway", "connected": true, "credential": "oidc"})),
        ),
    );
    renderer.set_vercel_status(vercel_status());
    renderer
        .render_stream(
            vec![
                AgentTUIStreamEvent::StepStart { model_id: None },
                assistant("t1", "Hi."),
                assistant_complete("t1"),
                AgentTUIStreamEvent::Finish {
                    usage: usage(500, 300),
                },
            ],
            opts(Some("hello"), true),
        )
        .await;
    assert!(!harness.screen.snapshot().contains("↑ 500 ↓ 300"));
    renderer.reset();
    let snapshot = harness.screen.snapshot();
    assert!(snapshot.contains("anthropic/claude-sonnet-5"), "{snapshot}");
    assert!(snapshot.contains("· ai-gateway(oidc:my-agent)"));
    assert!(!snapshot.contains("↑ 0"));
    assert!(!snapshot.contains("↑ 500"));
    assert!(!snapshot.contains("hello"));
}

/// "suppresses the status line while a setup flow panel is open"
#[test]
fn suppresses_the_status_line_while_a_setup_flow_panel_is_open() {
    use crate::setup_flow::{SetupFlowIndicator, SetupFlowRenderer};
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    renderer.render_notice("anchor");
    header_with(
        renderer,
        agent_info_with_model(
            "anthropic/claude-sonnet-5",
            Some(json!({"kind": "gateway", "connected": true, "credential": "oidc"})),
        ),
    );
    renderer.set_vercel_status(vercel_status());
    assert!(
        harness
            .screen
            .snapshot()
            .contains("· ai-gateway(oidc:my-agent)"),
        "{}",
        harness.screen.snapshot()
    );
    let flow: &dyn SetupFlowRenderer = renderer.setup_flow().unwrap();
    flow.begin("Connect to Vercel", SetupFlowIndicator::Spinner);
    assert!(
        !harness
            .screen
            .snapshot()
            .contains("· ai-gateway(oidc:my-agent)")
    );
    flow.end(false);
    assert!(
        harness
            .screen
            .snapshot()
            .contains("· ai-gateway(oidc:my-agent)")
    );
    renderer.shutdown();
}
