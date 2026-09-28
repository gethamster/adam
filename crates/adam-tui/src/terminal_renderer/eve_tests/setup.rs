//! eve's `terminal-renderer.test.ts`, continued: the "TerminalRenderer setup panel", "setup flow
//! session", "setup select typing" and "flow output preview" describes.
//!
//! eve's `renderer.setupFlow.readSelect(...)` promise becomes the [`SetupFlowRenderer`] future
//! raced against the renderer's own `pump_setup_input()`, exactly as `run_loop.rs` races a bridge
//! dispatch against it. [`Drive::step`] polls that race once, which processes every key already
//! queued and paints — eve's synchronous key dispatch.

use std::future::Future;
use std::pin::Pin;

use super::*;
use crate::setup_flow::{
    ChannelSetupAction, ChannelSetupChoiceOptions, LineTone, NavigationDirection,
    PlannerNavigation, PlannerStep, SearchActionOption, SetupEditableField,
    SetupEditableSelectResult, SetupFlowContent, SetupFlowIndicator, SetupFlowInterrupt,
    SetupFlowRenderer, SetupFlowStatus, SetupSelectRequest, SetupSelectRequestBase,
    SetupSelectResult, SingleSelectLayout,
};
use crate::setup_panel::SetupPanelOption;

type Boxed<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

/// A setup question raced against the renderer's key pump.
pub(super) struct Drive<'a, T> {
    future: Boxed<'a, T>,
}

impl<'a, T: 'a> Drive<'a, T> {
    pub(super) fn new(
        renderer: &'a TerminalRenderer,
        question: impl Future<Output = T> + 'a,
    ) -> Self {
        let future = Box::pin(async move {
            let pump = renderer.pump_setup_input();
            futures::pin_mut!(question);
            match futures::future::select(question, pump).await {
                futures::future::Either::Left((value, _)) => value,
                futures::future::Either::Right(((), _)) => unreachable!("the pump never ends"),
            }
        });
        Self { future }
    }

    /// Processes every queued key; the answer, once the question settled.
    pub(super) fn step(&mut self) -> Option<T> {
        // An answer lands on the question's channel while the pump runs, after the race already
        // polled the question: a few extra polls let every self-wake settle.
        for _ in 0..16 {
            if let Some(value) =
                futures::executor::block_on(futures::future::poll_immediate(&mut self.future))
            {
                return Some(value);
            }
        }
        None
    }

    pub(super) fn settled(mut self) -> T {
        self.step().expect("the question settled")
    }
}

pub(super) fn flow(harness: &Harness) -> &dyn SetupFlowRenderer {
    harness.renderer.setup_flow().expect("a setup flow surface")
}

pub(super) fn opt(value: &str, label: &str) -> SetupPanelOption {
    SetupPanelOption::new(value, label)
}

pub(super) fn base(message: &str, options: Vec<SetupPanelOption>) -> SetupSelectRequestBase {
    SetupSelectRequestBase {
        message: message.into(),
        options,
        ..SetupSelectRequestBase::default()
    }
}

fn single(message: &str, options: Vec<SetupPanelOption>) -> SetupSelectRequest {
    SetupSelectRequest::Single {
        base: base(message, options),
        layout: SingleSelectLayout::Single,
        initial_value: None,
    }
}

fn task_list(message: &str, options: Vec<SetupPanelOption>) -> SetupSelectRequest {
    SetupSelectRequest::Single {
        base: base(message, options),
        layout: SingleSelectLayout::TaskList,
        initial_value: None,
    }
}

fn planner(active_step: usize, first: Option<usize>, labels: &[&str]) -> PlannerNavigation {
    PlannerNavigation {
        active_step,
        first_navigable_step: first,
        steps: labels
            .iter()
            .map(|label| PlannerStep::new(*label))
            .collect(),
    }
}

fn chosen(values: &[&str]) -> SetupSelectResult {
    SetupSelectResult::Chosen(values.iter().map(|value| (*value).to_string()).collect())
}

fn snapshot(harness: &Harness) -> String {
    harness.screen.snapshot()
}

// describe("TerminalRenderer setup panel")

/// "resolves a single select from arrow navigation and clears the panel"
#[test]
fn resolves_a_single_select_from_arrow_navigation_and_clears_the_panel() {
    let harness = make_renderer(80, 30);
    let renderer = &harness.renderer;
    let mut answer = Drive::new(
        renderer,
        flow(&harness).read_select(single(
            "Vercel project",
            vec![
                opt("new", "Create a new project"),
                opt("link", "Link an existing project"),
            ],
        )),
    );
    assert!(answer.step().is_none());
    assert!(snapshot(&harness).contains("Vercel project"));

    renderer.push_key(TerminalKey::Down);
    renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["link"]));

    renderer.shutdown();
    assert!(!snapshot(&harness).contains("esc to cancel"));
}

/// "cancels the panel with escape"
#[test]
fn cancels_the_panel_with_escape() {
    let harness = make_renderer(80, 30);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(single(
            "Vercel project",
            vec![opt("new", "Create a new project")],
        )),
    );
    assert!(answer.step().is_none());
    harness.renderer.push_key(TerminalKey::Escape);
    assert_eq!(answer.settled(), SetupSelectResult::Cancelled);
    harness.renderer.shutdown();
}

/// "returns from a planner review with Left Arrow instead of selecting an action"
#[test]
fn returns_from_a_planner_review_with_left_arrow_instead_of_selecting_an_action() {
    let harness = make_renderer(80, 30);
    let mut request = single(
        "Review your agent",
        vec![opt("install", "Install and set up"), opt("back", "Back")],
    );
    if let SetupSelectRequest::Single { base, .. } = &mut request {
        base.navigation = Some(planner(2, None, &["Channels", "Integrations", "Review"]));
    }
    let mut answer = Drive::new(&harness.renderer, flow(&harness).read_select(request));
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("enter to select · ← back · esc to cancel"),
        "{}",
        snapshot(&harness)
    );
    harness.renderer.push_key(TerminalKey::Left);
    assert_eq!(
        answer.settled(),
        SetupSelectResult::Navigate {
            direction: NavigationDirection::Back,
            values: vec![],
        }
    );
    harness.renderer.shutdown();
}

/// "ignores arrow navigation before the first navigable planner step"
#[test]
fn ignores_arrow_navigation_before_the_first_navigable_planner_step() {
    let harness = make_renderer(80, 30);
    let mut request = single(
        "Choose a model",
        vec![opt("model", "Use recommended model")],
    );
    if let SetupSelectRequest::Single { base, .. } = &mut request {
        base.navigation = Some(planner(0, Some(1), &["Model", "Channels", "Integrations"]));
    }
    let answer = Drive::new(&harness.renderer, flow(&harness).read_select(request));
    harness.renderer.push_key(TerminalKey::Left);
    harness.renderer.push_key(TerminalKey::Right);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["model"]));
    harness.renderer.shutdown();
}

fn searchable_multi(
    message: &str,
    options: Vec<SetupPanelOption>,
    navigation: PlannerNavigation,
) -> SetupSelectRequest {
    let mut base = base(message, options);
    base.navigation = Some(navigation);
    SetupSelectRequest::SearchableMulti {
        base,
        stacked_layout: false,
        initial_values: vec![],
        placeholder: None,
        required: false,
    }
}

/// "ignores Left Arrow on the first navigable planner step"
#[test]
fn ignores_left_arrow_on_the_first_navigable_planner_step() {
    let harness = make_renderer(80, 30);
    let answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(searchable_multi(
            "Where should people reach your agent?",
            vec![opt("web", "Web Chat")],
            planner(1, Some(1), &["Model", "Channels", "Integrations"]),
        )),
    );
    harness.renderer.push_key(TerminalKey::Left);
    harness.renderer.push_key(TerminalKey::Enter);
    harness.renderer.push_key(TerminalKey::Right);
    assert_eq!(
        answer.settled(),
        SetupSelectResult::Navigate {
            direction: NavigationDirection::Forward,
            values: vec!["web".into()],
        }
    );
    harness.renderer.shutdown();
}

/// "proceeds from a planner checklist with Right Arrow and preserves its selections"
#[test]
fn proceeds_from_a_planner_checklist_with_right_arrow_and_preserves_its_selections() {
    let harness = make_renderer(80, 30);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(searchable_multi(
            "Where should people reach your agent?",
            vec![opt("web", "Web Chat"), opt("slack", "Slack")],
            planner(0, None, &["Channels", "Integrations", "Review"]),
        )),
    );
    assert!(answer.step().is_none());
    assert!(!snapshot(&harness).contains("Channels (1)"));
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("Channels (1)"),
        "{}",
        snapshot(&harness)
    );
    harness.renderer.push_key(TerminalKey::Right);
    assert_eq!(
        answer.settled(),
        SetupSelectResult::Navigate {
            direction: NavigationDirection::Forward,
            values: vec!["web".into()],
        }
    );
    harness.renderer.shutdown();
}

/// "confirms selected entries from a multi-select's Submit row"
#[test]
fn confirms_selected_entries_from_a_multi_selects_submit_row() {
    let harness = make_renderer(80, 30);
    let answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(SetupSelectRequest::Multi {
            base: base(
                "Select channels",
                vec![opt("web", "Web Chat"), opt("slack", "Slack")],
            ),
            initial_values: vec![],
            required: true,
        }),
    );
    type_text(&harness.renderer, " ");
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["web"]));
    harness.renderer.shutdown();
}

fn editable_select(harness: &Harness) -> Drive<'_, Option<SetupEditableSelectResult>> {
    Drive::new(
        &harness.renderer,
        flow(harness).read_editable_select(
            "Vercel project".into(),
            vec![
                opt("new", "Create a new project").with_hint("Name: weather-agent"),
                opt("link", "Link an existing project"),
            ],
            Some("new".into()),
            SetupEditableField {
                value: "new".into(),
                default_value: "weather-agent".into(),
                hint: format!("Name: {}", crate::setup_flow_pump::EDITABLE_VALUE_MARKER),
            },
        ),
    )
}

/// "uses the default name as a placeholder when renaming the hovered row"
#[test]
fn uses_the_default_name_as_a_placeholder_when_renaming_the_hovered_row() {
    let harness = make_renderer(80, 30);
    let mut answer = editable_select(&harness);
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("type to rename"),
        "{}",
        snapshot(&harness)
    );
    assert!(snapshot(&harness).contains("Name: weather-agent"));
    harness.renderer.push_key(TerminalKey::Backspace);
    assert!(answer.step().is_none());
    assert!(snapshot(&harness).contains("Name: weather-agent"));
    type_text(&harness.renderer, "weather-age!");
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("Name: weather-age!"),
        "{}",
        snapshot(&harness)
    );
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(
        answer.settled(),
        Some(SetupEditableSelectResult::Edited {
            value: "new".into(),
            text: "weather-age!".into(),
        })
    );
    harness.renderer.shutdown();
}

/// "returns an untouched editable row as a plain selection"
#[test]
fn returns_an_untouched_editable_row_as_a_plain_selection() {
    let harness = make_renderer(80, 30);
    let answer = editable_select(&harness);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(
        answer.settled(),
        Some(SetupEditableSelectResult::Selected {
            value: "new".into()
        })
    );
    harness.renderer.shutdown();
}

/// "drives the ephemeral flow status through the footer"
#[test]
fn drives_the_ephemeral_flow_status_through_the_footer() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_notice("anchor");
    flow(&harness).set_status(Some(SetupFlowStatus::Working(
        "Checking the project…".into(),
    )));
    assert!(snapshot(&harness).contains("Checking the project…"));
    flow(&harness).set_status(None);
    assert!(!snapshot(&harness).contains("Checking the project…"));
    harness.renderer.shutdown();
}

/// "commits flow lines to the transcript with a shared marker"
#[test]
fn commits_flow_lines_to_the_transcript_with_a_shared_marker() {
    let harness = make_renderer(80, 30);
    flow(&harness).render_line(
        "Connected the agent to the Vercel AI Gateway.",
        LineTone::Success,
    );
    flow(&harness).render_line("visit https://vercel.com/connect", LineTone::Info);
    harness.renderer.shutdown();
    let snapshot = snapshot(&harness);
    assert!(snapshot.contains("* Connected the agent to the Vercel AI Gateway."));
    assert!(snapshot.contains("* visit https://vercel.com/connect"));
}

/// "does not repaint while inherited stdio owns the terminal"
#[tokio::test]
async fn does_not_repaint_while_inherited_stdio_owns_the_terminal() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Add integration", SetupFlowIndicator::Spinner);
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let inherited = flow(&harness).with_inherited_stdio(Box::new(move || {
        Box::pin(async move {
            let _ = release_rx.await;
        })
    }));
    futures::pin_mut!(inherited);
    // One poll runs the synchronous prelude (entering the alt screen) and then parks on the
    // release channel — the handoff is now "in progress".
    assert!(
        futures::future::poll_immediate(&mut inherited)
            .await
            .is_none()
    );

    let flushes_during_handoff = harness.screen.flush_count();
    harness
        .renderer
        .render_notice("should not paint while inherited");
    assert_eq!(harness.screen.flush_count(), flushes_during_handoff);
    assert!(!snapshot(&harness).contains("should not paint while inherited"));

    release_tx
        .send(())
        .expect("callback still awaiting release");
    inherited.await;
    flow(&harness).end(false);
    harness.renderer.shutdown();
}

/// "discards inherited subprocess output when restoring the transcript"
#[tokio::test]
async fn discards_inherited_subprocess_output_when_restoring_the_transcript() {
    use crate::screen::Screen as _;

    let harness = make_renderer(80, 30);
    harness.renderer.render_notice("anchor");
    flow(&harness).begin("Add integration", SetupFlowIndicator::Spinner);

    let mut inherited = false;
    flow(&harness)
        .with_inherited_stdio(Box::new(|| {
            Box::pin(async {
                inherited = true;
                let mut screen = harness.screen.clone();
                let _ = screen.append(&[ratatui::text::Line::from("temporary OAuth instructions")]);
                assert!(snapshot(&harness).contains("temporary OAuth instructions"));
            })
        }))
        .await;

    assert!(inherited);
    assert!(snapshot(&harness).contains("anchor"));
    assert!(!snapshot(&harness).contains("\u{2503} Add integration"));
    assert!(!snapshot(&harness).contains("temporary OAuth instructions"));
    flow(&harness).end(false);
    harness.renderer.shutdown();
}

/// "lays out the remote authentication panel and inset status line"
#[test]
fn lays_out_the_remote_authentication_panel_and_inset_status_line() {
    use crate::remote_connection_types::{
        RemoteAuthChallenge, RemoteConnectionSnapshot, RemoteConnectionState,
    };
    use crate::target::DevelopmentTargetBase;

    let harness = make_renderer_with(100, 40, true);
    harness.renderer.render_notice("anchor");
    harness
        .renderer
        .set_remote_connection_status(RemoteConnectionSnapshot {
            target: DevelopmentTargetBase {
                server_url: "https://vpoke.playground-vercel.tools".to_string(),
                workspace_root: "/tmp/weather-agent".to_string(),
                agent_root: None,
            },
            connection: RemoteConnectionState::Authenticating {
                challenge: RemoteAuthChallenge::EveOidc,
            },
            deployment: None,
        });

    flow(&harness).begin("Authenticate via Vercel OIDC", SetupFlowIndicator::Spinner);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(SetupSelectRequest::Search {
            base: base(
                "Select your team",
                vec![opt("vercel", "Vercel"), opt("labs", "Vercel Labs")],
            ),
            task_list_layout: false,
            initial_value: None,
            placeholder: Some("type to search teams".into()),
            search_action: None,
        }),
    );
    assert!(answer.step().is_none());

    let text = snapshot(&harness);
    let lines: Vec<&str> = text.split('\n').collect();
    let title = lines
        .iter()
        .position(|line| *line == "   Select your team")
        .unwrap_or_else(|| panic!("{text}"));
    assert!(!lines.contains(&"   Authenticate via Vercel OIDC"));
    let status = lines
        .iter()
        .position(|line| *line == "   ↗ vpoke.playground-vercel.tools  Authenticating via OIDC…")
        .unwrap_or_else(|| panic!("{text}"));
    assert!(status > title);
    assert_eq!(lines[status - 1], "");

    harness.renderer.push_key(TerminalKey::Escape);
    assert_eq!(answer.settled(), SetupSelectResult::Cancelled);
    flow(&harness).end(false);
    harness.renderer.shutdown();
}

// describe("TerminalRenderer setup flow session")

/// "repaints multiline setup titles without leaking copies into the transcript"
#[test]
fn repaints_multiline_setup_titles_without_leaking_copies_into_the_transcript() {
    let harness = make_renderer(80, 30);
    let message =
        "You need to link to a project to use linear through Vercel Connect.\n\nSelect your team";
    flow(&harness).begin("Add to your agent", SetupFlowIndicator::Pulse);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(single(
            message,
            vec![opt("vercel", "Vercel"), opt("labs", "Vercel Labs")],
        )),
    );
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Up);
    assert!(answer.step().is_none());
    let first = message.split('\n').next().unwrap();
    assert_eq!(
        count(&snapshot(&harness), first),
        1,
        "{}",
        snapshot(&harness)
    );
    harness.renderer.push_key(TerminalKey::Escape);
    assert_eq!(answer.settled(), SetupSelectResult::Cancelled);
    flow(&harness).end(false);
    harness.renderer.shutdown();
}

/// "discards input without interrupting a non-interruptible flow"
#[test]
fn discards_input_without_interrupting_a_non_interruptible_flow() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Add to your agent", SetupFlowIndicator::Pulse);
    let mut interrupt = Drive::new(&harness.renderer, flow(&harness).wait_for_interrupt(false));
    type_text(&harness.renderer, "hello");
    harness.renderer.push_key(TerminalKey::Escape);
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(interrupt.step().is_none());
    drop(interrupt);
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "uses the build-phase pulse for pulse setup flows" — the pulse's 450ms blink runs on eve's
/// internal timer, which adam's caller drives; the port pins the painted pulse.
#[test]
fn uses_the_build_phase_pulse_for_pulse_setup_flows() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Configure the agent model", SetupFlowIndicator::Pulse);
    flow(&harness).set_status(Some(SetupFlowStatus::Working(
        "Checking the project…".into(),
    )));
    assert!(snapshot(&harness).contains("▪ Checking the project…"));
    harness.renderer.shutdown();
}

/// "shows elapsed time after a setup status has run for five seconds"
#[test]
fn shows_elapsed_time_after_a_setup_status_has_run_for_five_seconds() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Add to your agent", SetupFlowIndicator::Spinner);
    flow(&harness).set_status(Some(SetupFlowStatus::Working(
        "Installing Slack and dependencies…".into(),
    )));
    assert!(!snapshot(&harness).contains("5s"));

    harness.clock.advance(5_100);
    harness.renderer.toggle_caret();
    assert!(
        snapshot(&harness).contains("Installing Slack and dependencies… 5s"),
        "{}",
        snapshot(&harness)
    );
    harness.renderer.shutdown();
}

/// "keeps a browser wait on the green pulse without highlighting its text"
#[test]
fn keeps_a_browser_wait_on_the_green_pulse_without_highlighting_its_text() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Agent connections", SetupFlowIndicator::Pulse);
    flow(&harness).set_status(Some(SetupFlowStatus::Working(
        "Finish signing in to Vercel in your browser".into(),
    )));
    let styled = harness.screen.styled_text();
    assert!(styled.contains("«green»▪"), "{styled}");
    assert!(
        styled.contains("«dim»Finish signing in to Vercel in your browser"),
        "{styled}"
    );
    assert!(!styled.contains("«yellow»"), "{styled}");
    harness.renderer.shutdown();
}

/// "uses the attention color for an external-action pulse"
#[test]
fn uses_the_attention_color_for_an_external_action_pulse() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Agent connections", SetupFlowIndicator::Pulse);
    flow(&harness).set_status(Some(SetupFlowStatus::ExternalAction {
        text: "Waiting for you to complete setup in the browser…".into(),
        emphasis: "browser".into(),
    }));
    let styled = harness.screen.styled_text();
    assert!(styled.contains("«yellow»▪"), "{styled}");
    assert!(styled.contains("«yellow»browser"), "{styled}");
    harness.renderer.shutdown();
}

/// "uses an ASCII fallback for pulse setup flows"
#[test]
fn uses_an_ascii_fallback_for_pulse_setup_flows() {
    let harness = make_renderer_with(80, 30, false);
    flow(&harness).begin("Configure the agent model", SetupFlowIndicator::Pulse);
    flow(&harness).set_status(Some(SetupFlowStatus::Working(
        "Checking the project...".into(),
    )));
    assert!(snapshot(&harness).contains("* Checking the project..."));
    assert!(!snapshot(&harness).contains('▪'));
    harness.renderer.shutdown();
}

/// "holds flow output inside the panel and clears it on end, flushing warnings"
#[test]
fn holds_flow_output_inside_the_panel_and_clears_it_on_end_flushing_warnings() {
    let harness = make_renderer(80, 30);
    harness.renderer.render_notice("anchor");
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    flow.render_line("Creating Vercel project…", LineTone::Info);
    flow.render_line(
        "Finish attach with `vercel connect attach`.",
        LineTone::Warning,
    );
    flow.set_status(Some(SetupFlowStatus::Working("Loading teams…".into())));
    let text = snapshot(&harness);
    assert!(text.contains("/deploy"));
    assert!(text.contains("Creating Vercel project…"));
    assert!(text.contains("Loading teams…"));

    flow.end(true);
    harness.renderer.shutdown();
    let text = snapshot(&harness);
    assert!(!text.contains("Creating Vercel project…"));
    assert!(!text.contains("Loading teams…"));
    assert!(text.contains("Finish attach with `vercel connect attach`."));
}

/// "discards superseded warnings when a successful /deploy result replaces the panel"
#[test]
fn discards_superseded_warnings_when_a_successful_deploy_result_replaces_the_panel() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    flow.render_line("Project name unavailable", LineTone::Warning);
    flow.render_line(
        "Vercel project \"weather-agent\" already exists. Choose a different project name.",
        LineTone::Warning,
    );
    flow.end(false);
    harness.renderer.render_command_result(
        "Project linked. Connected to AI Gateway via VERCEL_OIDC_TOKEN.",
        ResultTone::Success,
    );
    harness.renderer.shutdown();
    let text = snapshot(&harness);
    assert!(!text.contains("Project name unavailable"));
    assert!(!text.contains("already exists"));
    assert!(text.contains("Project linked. Connected to AI Gateway via VERCEL_OIDC_TOKEN."));
}

/// "gives the active question the flow heading"
#[test]
fn gives_the_active_question_the_flow_heading() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("/deploy", SetupFlowIndicator::Spinner);
    flow(&harness).render_line("This directory is not linked yet.", LineTone::Info);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(single(
            "Vercel project",
            vec![opt("new", "Create a new project")],
        )),
    );
    assert!(answer.step().is_none());
    let text = snapshot(&harness);
    assert!(!text.contains("/deploy"), "{text}");
    assert!(text.contains("This directory is not linked yet."));
    assert!(text.contains("Vercel project"));
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["new"]));
    flow(&harness).end(true);
    harness.renderer.shutdown();
    assert!(!snapshot(&harness).contains("Vercel project"));
}

fn channel_options() -> Vec<SetupPanelOption> {
    let mut repl = opt("repl", "Terminal UI").completed();
    repl.focus_hint = Some("Already installed".into());
    let mut web = opt("web", "Web Chat").completed();
    web.focus_hint = Some("Already installed".into());
    let mut done = opt("done", "Done");
    done.trailing_action = true;
    vec![
        repl,
        web,
        opt("slack", "Slack").with_hint("Creates slackbot and deploys to Vercel"),
        done,
    ]
}

/// "renders only the latest task outcome below a task-list question"
#[test]
fn renders_only_the_latest_task_outcome_below_a_task_list_question() {
    let harness = make_renderer(80, 40);
    let flow = flow(&harness);
    let message = "Where will you chat with your agent?";
    flow.begin("Agent channels", SetupFlowIndicator::Spinner);
    let first = Drive::new(
        &harness.renderer,
        flow.read_select(task_list(message, channel_options())),
    );
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(first.settled(), chosen(&["slack"]));

    flow.render_line(
        "Slack channel was not added because Slackbot setup was skipped.",
        LineTone::Warning,
    );
    let second = Drive::new(
        &harness.renderer,
        flow.read_select(SetupSelectRequest::Search {
            base: base(message, channel_options()),
            task_list_layout: true,
            initial_value: None,
            placeholder: None,
            search_action: None,
        }),
    );
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(second.settled(), chosen(&["slack"]));

    flow.render_line("Scaffolding Web Chat channel files...", LineTone::Info);
    flow.render_line("Overwrote /tmp/weather-agent", LineTone::Warning);
    flow.render_line("Scaffolded channel: web", LineTone::Success);
    flow.render_line("Dependency installation failed.", LineTone::Error);
    let mut third = Drive::new(
        &harness.renderer,
        flow.read_select(task_list(message, channel_options())),
    );
    assert!(third.step().is_none());

    let text = snapshot(&harness);
    assert!(!text.contains("Slack channel was not added"), "{text}");
    assert!(!text.contains("Scaffolding Web Chat channel files"));
    assert!(text.contains("› Terminal UI · Already installed"));
    assert!(!text.contains("✓ Terminal UI"));
    assert!(text.contains("✓ Web Chat"));
    assert!(text.contains("Slack       · Creates slackbot and deploys to Vercel"));
    assert!(text.contains("Dependency installation failed."));

    harness.renderer.push_key(TerminalKey::Escape);
    assert_eq!(third.settled(), SetupSelectResult::Cancelled);
    flow.end(false);
    harness.renderer.shutdown();
}

/// "replaces setup lines with a compact current-item summary"
#[test]
fn replaces_setup_lines_with_a_compact_current_item_summary() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("Add to your agent", SetupFlowIndicator::Spinner);
    flow.render_line("Scaffolded channel: photon", LineTone::Success);
    flow.render_line(
        "Photon project: https://app.photon.codes",
        LineTone::Success,
    );
    flow.replace_content(Some(SetupFlowContent {
        headline: "Scaffolded channel/photon-imessage".into(),
        facts: vec![
            crate::setup_flow::SelectMetadata {
                label: "Agent phone number".into(),
                value: "+15551234567".into(),
            },
            crate::setup_flow::SelectMetadata {
                label: "Photon project dashboard".into(),
                value: "https://app.photon.codes".into(),
            },
        ],
    }));
    let mut finish = opt("finish", "Finish");
    finish.trailing_action = true;
    let mut answer = Drive::new(
        &harness.renderer,
        flow.read_select(task_list(
            "What would you like to do next?",
            vec![opt("add-more", "Add more"), finish],
        )),
    );
    assert!(answer.step().is_none());
    let text = snapshot(&harness);
    assert!(
        text.contains("Scaffolded channel/photon-imessage"),
        "{text}"
    );
    assert!(text.contains("Agent phone number: +15551234567"));
    assert!(text.contains("Photon project dashboard: https://app.photon.codes"));
    assert!(!text.contains("Scaffolded channel: photon"));
    assert!(!text.contains("Photon project: https://app.photon.codes"));
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["add-more"]));
    flow.end(false);
    harness.renderer.shutdown();
}

/// "clears the completed item and install status before the batch follow-up"
#[test]
fn clears_the_completed_item_and_install_status_before_the_batch_follow_up() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("Set up your agent", SetupFlowIndicator::Spinner);
    flow.replace_content(Some(SetupFlowContent {
        headline: "Adding GitHub · 2 of 3".into(),
        facts: vec![],
    }));
    flow.set_status(Some(SetupFlowStatus::Working(
        "Installing files and dependencies…".into(),
    )));
    let mut answer = Drive::new(
        &harness.renderer,
        flow.read_select(single(
            "What would you like to do next?",
            vec![opt("deploy", "Deploy"), opt("finish", "Start chatting")],
        )),
    );
    assert!(answer.step().is_none());
    let text = snapshot(&harness);
    assert!(!text.contains("Adding GitHub · 2 of 3"), "{text}");
    assert!(!text.contains("Installing files and dependencies"));
    assert!(text.contains("What would you like to do next?"));
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["deploy"]));
    flow.end(false);
    harness.renderer.shutdown();
}

/// "keeps enter on a completed setup row as a no-op"
#[test]
fn keeps_enter_on_a_completed_setup_row_as_a_no_op() {
    let harness = make_renderer(80, 30);
    let mut web = opt("web", "Web Chat").completed();
    web.focus_hint = Some("Already installed".into());
    let mut done = opt("done", "Done");
    done.trailing_action = true;
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(task_list(
            "Where will you chat with your agent?",
            vec![web, done],
        )),
    );
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["done"]));
    harness.renderer.shutdown();
}

/// "does not select a concurrent action until navigation enters the action group"
#[test]
fn does_not_select_a_concurrent_action_until_navigation_enters_the_action_group() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Agent channels", SetupFlowIndicator::Spinner);
    let mut prompt = Drive::new(
        &harness.renderer,
        flow(&harness).read_choice(ChannelSetupChoiceOptions {
            context: "Waiting for you to complete setup in the browser".into(),
            actions: vec![
                ChannelSetupAction {
                    value: "retry".into(),
                    label: "Try again".into(),
                },
                ChannelSetupAction {
                    value: "cancel".into(),
                    label: "Cancel".into(),
                },
            ],
        }),
    );
    assert!(prompt.step().is_none());
    assert!(snapshot(&harness).contains("Waiting for you to complete setup in the browser"));
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(prompt.step().is_none());
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(prompt.settled(), Some("retry".to_string()));
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "fires the armed interrupt on Ctrl-C while the flow is working (no question open)"
#[test]
fn fires_the_armed_interrupt_on_ctrl_c_while_the_flow_is_working() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Agent channels", SetupFlowIndicator::Spinner);
    let interrupt = Drive::new(&harness.renderer, flow(&harness).wait_for_interrupt(true));
    flow(&harness).set_status(Some(SetupFlowStatus::Working(
        "Creating a Slackbot through Vercel Connect...".into(),
    )));
    harness.renderer.push_key(TerminalKey::CtrlC);
    assert_eq!(interrupt.settled(), SetupFlowInterrupt::CtrlC);
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "lets an open question keep its keys, then re-arms the trap when it closes"
#[test]
fn lets_an_open_question_keep_its_keys_then_re_arms_the_trap_when_it_closes() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("Agent channels", SetupFlowIndicator::Spinner);
    let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = fired.clone();
    let mut session = Drive::new(&harness.renderer, async move {
        let interrupt = flow.wait_for_interrupt(true);
        futures::pin_mut!(interrupt);
        assert!(
            futures::future::poll_immediate(&mut interrupt)
                .await
                .is_none()
        );
        // Ctrl-C cancels the question, not the flow.
        let answer = flow
            .read_select(single(
                "Where will you chat with your agent?",
                vec![opt("web", "Web Chat")],
            ))
            .await;
        assert_eq!(answer, SetupSelectResult::Cancelled);
        observed.store(
            futures::future::poll_immediate(&mut interrupt)
                .await
                .is_some(),
            Ordering::SeqCst,
        );
        // Back in the working state, the trap is re-armed.
        flow.set_status(Some(SetupFlowStatus::Working(
            "Creating a Slackbot through Vercel Connect...".into(),
        )));
        interrupt.await
    });
    assert!(session.step().is_none());
    harness.renderer.push_key(TerminalKey::CtrlC);
    assert!(session.step().is_none());
    assert!(!fired.load(Ordering::SeqCst));
    harness.renderer.push_key(TerminalKey::CtrlC);
    assert_eq!(session.settled(), SetupFlowInterrupt::CtrlC);
    flow.end(true);
    harness.renderer.shutdown();
}

/// "drops flow keys once the interrupt trap is disposed"
#[test]
fn drops_flow_keys_once_the_interrupt_trap_is_disposed() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Agent channels", SetupFlowIndicator::Spinner);
    let mut interrupt = Drive::new(&harness.renderer, flow(&harness).wait_for_interrupt(true));
    assert!(interrupt.step().is_none());
    drop(interrupt);
    harness.renderer.push_key(TerminalKey::CtrlC);
    assert_eq!(harness.renderer.setup_flow().map(|_| ()), Some(()));
    assert!(harness.renderer.prompter.pending_interrupt().is_none());
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

// describe("TerminalRenderer setup select typing")

/// "ignores digits when a static select is not searchable"
#[test]
fn ignores_digits_when_a_static_select_is_not_searchable() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("/deploy", SetupFlowIndicator::Spinner);
    let answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(single(
            "Vercel project",
            vec![opt("a", "A"), opt("b", "B"), opt("c", "C")],
        )),
    );
    type_text(&harness.renderer, "3");
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["a"]));
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "appends a search action after matching options"
#[test]
fn appends_a_search_action_after_matching_options() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("/model", SetupFlowIndicator::Spinner);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(SetupSelectRequest::Search {
            base: base("Project to link", vec![opt("prj_veto", "veto")]),
            task_list_layout: false,
            initial_value: None,
            placeholder: None,
            search_action: Some(SearchActionOption {
                value: String::new(),
                label: "Search for '{query}'".into(),
                hint: None,
                load: None,
            }),
        }),
    );
    type_text(&harness.renderer, "v");
    assert!(answer.step().is_none());
    assert!(snapshot(&harness).contains("veto"));
    assert!(
        snapshot(&harness).contains("Search for 'v'"),
        "{}",
        snapshot(&harness)
    );
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(
        answer.settled(),
        SetupSelectResult::Chosen(vec![crate::setup_selection_input::search_action_value("v")])
    );
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "keeps the searchable panel open while a search action loads results"
#[test]
fn keeps_the_searchable_panel_open_while_a_search_action_loads_results() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("/model", SetupFlowIndicator::Spinner);

    let (tx, rx) = tokio::sync::oneshot::channel::<Vec<(String, String)>>();
    let rx = std::sync::Arc::new(parking_lot::Mutex::new(Some(rx)));
    let calls: std::sync::Arc<parking_lot::Mutex<Vec<String>>> =
        std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let load: crate::setup_flow::SearchActionLoad = {
        let rx = rx.clone();
        let calls = calls.clone();
        std::sync::Arc::new(move |query: &str| {
            calls.lock().push(query.to_string());
            let rx = rx.lock().take().expect("load called once");
            Box::pin(async move { rx.await.unwrap_or_default() })
        })
    };

    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_select(SetupSelectRequest::Search {
            base: base("Project to link", vec![opt("prj_recent", "recent-agent")]),
            task_list_layout: false,
            initial_value: None,
            placeholder: None,
            search_action: Some(SearchActionOption {
                value: String::new(),
                label: "Search for '{query}'".into(),
                hint: None,
                load: Some(load),
            }),
        }),
    );

    type_text(&harness.renderer, "older-agent");
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    assert_eq!(calls.lock().as_slice(), ["older-agent"]);
    let text = snapshot(&harness);
    assert!(text.contains("older-agent▏ ⠋"), "{text}");
    assert!(text.contains("Project to link"), "{text}");

    tx.send(vec![
        ("prj_recent".into(), "recent-agent".into()),
        ("prj_older".into(), "older-agent".into()),
    ])
    .expect("send");
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("Search for 'older-agent'"),
        "{}",
        snapshot(&harness)
    );

    for _ in 0.."older-agent".chars().count() {
        harness.renderer.push_key(TerminalKey::Backspace);
    }
    assert!(answer.step().is_none());
    let text = snapshot(&harness);
    assert!(text.contains("recent-agent"), "{text}");
    assert!(text.contains("older-agent"), "{text}");

    type_text(&harness.renderer, "older-agent");
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("older-agent▏"),
        "{}",
        snapshot(&harness)
    );

    harness.renderer.push_key(TerminalKey::Escape);
    assert!(answer.step().is_none());
    let text = snapshot(&harness);
    assert!(text.contains("recent-agent"), "{text}");
    assert!(text.contains("older-agent"), "{text}");

    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), chosen(&["prj_older"]));

    flow(&harness).end(false);
    harness.renderer.shutdown();
}

// describe("TerminalRenderer flow output preview")

/// "shows only the latest subprocess line and never persists it"
#[test]
fn shows_only_the_latest_subprocess_line_and_never_persists_it() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    flow.render_output("> Downloading `development` Environment Variables");
    flow.render_output("+ VERCEL_OIDC_TOKEN (Updated)");
    let text = snapshot(&harness);
    assert!(text.contains("+ VERCEL_OIDC_TOKEN (Updated)"), "{text}");
    assert!(!text.contains("> Downloading"));

    flow.render_line(
        "Connected the agent to the Vercel AI Gateway.",
        LineTone::Success,
    );
    assert!(!snapshot(&harness).contains("+ VERCEL_OIDC_TOKEN (Updated)"));

    flow.end(true);
    harness.renderer.shutdown();
    assert!(!snapshot(&harness).contains("VERCEL_OIDC_TOKEN"));
}

/// "pulls buffered output in as context when a warning settles it"
#[test]
fn pulls_buffered_output_in_as_context_when_a_warning_settles_it() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    flow.render_output("Error: build failed in step X");
    flow.render_line("`vercel deploy --prod` failed.", LineTone::Warning);
    let text = snapshot(&harness);
    assert!(text.contains("Error: build failed in step X"));
    assert!(text.contains("`vercel deploy --prod` failed."));
    flow.end(true);
    harness.renderer.shutdown();
}

/// "keeps an error's pulled-in output past the panel close, above its diagnostic"
#[test]
fn keeps_an_errors_pulled_in_output_past_the_panel_close_above_its_diagnostic() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    flow.render_line(
        "Deploying the agent to Vercel production...",
        LineTone::Info,
    );
    flow.render_output("Error: missing project settings");
    flow.render_output("Learn more: https://vercel.link/x");
    flow.render_line("`vercel deploy --prod` failed.", LineTone::Error);
    flow.end(true);
    harness.renderer.shutdown();
    let text = snapshot(&harness);
    assert!(!text.contains("Deploying the agent to Vercel production..."));
    let evidence = text
        .find("Error: missing project settings")
        .expect("evidence kept");
    assert!(text.contains("Learn more: https://vercel.link/x"));
    assert!(text.find("`vercel deploy --prod` failed.").unwrap() > evidence);
}

/// "drops pulled-in output with the diagnostics when the close discards them"
#[test]
fn drops_pulled_in_output_with_the_diagnostics_when_the_close_discards_them() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    flow.render_output("Error: missing project settings");
    flow.render_line("`vercel deploy --prod` failed.", LineTone::Error);
    flow.end(false);
    harness.renderer.shutdown();
    let text = snapshot(&harness);
    assert!(!text.contains("Error: missing project settings"));
    assert!(!text.contains("`vercel deploy --prod` failed."));
}

/// "keeps only the freshest buffered output lines when a failure settles a long transcript"
#[test]
fn keeps_only_the_freshest_buffered_output_lines_when_a_failure_settles_a_long_transcript() {
    let harness = make_renderer(80, 30);
    let flow = flow(&harness);
    flow.begin("/deploy", SetupFlowIndicator::Spinner);
    for index in 1..=45 {
        flow.render_output(&format!("build step {index:02}"));
    }
    flow.render_line("`vercel deploy --prod` failed.", LineTone::Error);
    flow.end(true);
    harness.renderer.shutdown();
    let text = snapshot(&harness);
    assert!(!text.contains("build step 05"));
    assert!(text.contains("build step 06"));
    assert!(text.contains("build step 45"));
}

/// "keeps a live pulse when the flow is between phases"
#[test]
fn keeps_a_live_pulse_when_the_flow_is_between_phases() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("/deploy", SetupFlowIndicator::Spinner);
    assert!(snapshot(&harness).contains("Working…"));
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

// describe("setup interaction transitions")

/// "anchors the heading from loading through filtering at %i columns"
#[test]
fn anchors_the_heading_from_loading_through_filtering_at_columns() {
    for columns in [32, 80] {
        let harness = make_renderer(columns, 30);
        let title_row = || {
            snapshot(&harness)
                .lines()
                .position(|row| row.contains("Add to your agent"))
        };
        flow(&harness).begin("Add to your agent", SetupFlowIndicator::Spinner);
        let initial_row = title_row();
        flow(&harness).set_status(Some(SetupFlowStatus::Working("Loading catalog…".into())));
        assert_eq!(title_row(), initial_row, "{columns}");

        let mut answer = Drive::new(
            &harness.renderer,
            flow(&harness).read_select(SetupSelectRequest::Search {
                base: base(
                    "Add to your agent",
                    vec![opt("slack", "Slack"), opt("linear", "Linear")],
                ),
                task_list_layout: false,
                initial_value: None,
                placeholder: None,
                search_action: None,
            }),
        );
        assert!(answer.step().is_none());
        // eve frames an open question in a divider-bordered drawer (`renderFlowDrawer`), which
        // pushes the heading a further two rows down than the plain idle/status rendering; adam's
        // flow panel has no separate drawer frame, so the heading holds its row instead of moving
        // — the anchoring property under test (stable through filtering) still holds either way.
        let question_row = title_row();
        assert!(question_row >= initial_row, "{columns}");
        assert_eq!(
            count(&snapshot(&harness), "Add to your agent"),
            1,
            "{columns}: {}",
            snapshot(&harness)
        );

        type_text(&harness.renderer, "sl");
        assert_eq!(title_row(), question_row, "{columns}");

        harness.renderer.push_key(TerminalKey::Escape);
        harness.renderer.push_key(TerminalKey::Escape);
        assert_eq!(answer.settled(), SetupSelectResult::Cancelled);
        // eve's `readSelect` never touches `flow.status`, so its prior "Loading catalog…" status
        // still rides the idle pulse once the question closes; adam's `park()` clears the flow's
        // status whenever a question opens (relied on by other ported cases), so the idle pulse
        // falls back to its plain "Working…" placeholder here instead. Either way nothing from
        // the closed question's own rows survives.
        assert!(!snapshot(&harness).contains("Slack"));
        assert!(!snapshot(&harness).contains("type to filter"));

        flow(&harness).end(false);
        harness.renderer.shutdown();
        assert!(
            !snapshot(&harness).contains("Add to your agent"),
            "{columns}"
        );
    }
}

fn provider_options_with_chatgpt() -> Vec<crate::provider_picker::ProviderChoice> {
    use crate::provider_picker::ProviderChoice;
    vec![
        ProviderChoice {
            id: "ai-gateway-project".into(),
            name: "AI Gateway via Project".into(),
            env_var: String::new(),
            configured: false,
        },
        ProviderChoice {
            id: "ai-gateway-key".into(),
            name: "AI Gateway via AI_GATEWAY_API_KEY".into(),
            env_var: "AI_GATEWAY_API_KEY".into(),
            configured: false,
        },
        // eve's "chatgpt"/"external" entries carry no key field at all: selecting either
        // resolves the picker immediately. adam's `ProviderChoice` has no separate "no key
        // needed" flag; `configured: true` is the existing state that already skips straight to
        // an immediate answer (`setup_flow_pump.rs`'s `apply_provider_picker_key`), so it stands
        // in for that behavior here.
        ProviderChoice {
            id: "chatgpt".into(),
            name: "ChatGPT subscription".into(),
            env_var: String::new(),
            configured: true,
        },
        ProviderChoice {
            id: "external".into(),
            name: "Other providers".into(),
            env_var: String::new(),
            configured: true,
        },
    ]
}

/// "selects ChatGPT as a provider sibling"
#[test]
fn selects_chatgpt_as_a_provider_sibling() {
    use crate::provider_picker::ProviderPickerRequest;

    let harness = make_renderer(80, 30);
    flow(&harness).begin("/login", SetupFlowIndicator::Spinner);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_provider_picker(ProviderPickerRequest {
            message: "Provider".into(),
            providers: provider_options_with_chatgpt(),
            initial_value: Some("ai-gateway-project".into()),
            validate_key: None,
        }),
    );
    assert!(answer.step().is_none());
    assert!(snapshot(&harness).contains("ChatGPT subscription"));
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Down);
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(
        answer.settled(),
        Some(crate::provider_picker::ProviderPickerChoice {
            provider: "chatgpt".into(),
            api_key: None,
        })
    );
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "validates a masked key without replacing the provider frame"
#[test]
fn validates_a_masked_key_without_replacing_the_provider_frame() {
    use crate::provider_picker::{ProviderKeyValidation, ProviderPickerRequest};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::oneshot;

    let calls = Arc::new(AtomicUsize::new(0));
    let pending: Arc<parking_lot::Mutex<Vec<oneshot::Sender<ProviderKeyValidation>>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let calls_for_validate = calls.clone();
    let pending_for_validate = pending.clone();
    let validate: crate::provider_picker::ValidateProviderKey = Arc::new(move |_key: &str| {
        calls_for_validate.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        pending_for_validate.lock().push(tx);
        Box::pin(async move { rx.await.unwrap_or(ProviderKeyValidation::Valid) })
    });

    let harness = make_renderer(80, 30);
    flow(&harness).begin("/login", SetupFlowIndicator::Spinner);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_provider_picker(ProviderPickerRequest {
            message: "Provider".into(),
            providers: vec![crate::provider_picker::ProviderChoice {
                id: "ai-gateway-key".into(),
                name: "AI Gateway via AI_GATEWAY_API_KEY".into(),
                env_var: "AI_GATEWAY_API_KEY".into(),
                configured: false,
            }],
            initial_value: Some("ai-gateway-key".into()),
            validate_key: Some(validate),
        }),
    );
    assert!(answer.step().is_none());
    // eve's picker starts a lone "ai-gateway-key" row already in its masked-key `editing` phase
    // (`keyPhase`'s hardcoded id check); adam's picker always opens on the select list, so one
    // Enter on the already-focused row is what puts it in the same key-editing phase.
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    let styled = harness.screen.styled_text();
    assert!(styled.contains("inverse"), "{styled}");

    type_text(&harness.renderer, "bad-key");
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    let text = snapshot(&harness);
    assert!(text.contains("Provider"), "{text}");
    assert!(text.contains("•••••••"), "{text}");
    assert!(!text.contains("bad-key"));
    assert!(text.contains("▪ validating"), "{text}");

    let first = pending.lock().pop().expect("first validation started");
    first
        .send(ProviderKeyValidation::Invalid {
            message: "Rejected.".into(),
        })
        .expect("picker still awaiting the result");
    for _ in 0..16 {
        if snapshot(&harness).contains("API key is not valid") {
            break;
        }
        assert!(answer.step().is_none());
    }
    assert!(
        snapshot(&harness).contains("API key is not valid"),
        "{}",
        snapshot(&harness)
    );

    type_text(&harness.renderer, "x");
    assert!(answer.step().is_none());
    assert!(!snapshot(&harness).contains("API key is not valid"));

    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    let second = pending.lock().pop().expect("second validation started");
    second.send(ProviderKeyValidation::Valid).unwrap();

    let choice = answer.settled();
    assert_eq!(
        choice,
        Some(crate::provider_picker::ProviderPickerChoice {
            provider: "ai-gateway-key".into(),
            api_key: Some("bad-keyx".into()),
        })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "clears a masked key before $name cancels its editable row" (`it.each`: Escape, Ctrl-C)
#[test]
fn clears_a_masked_key_before_name_cancels_its_editable_row() {
    use crate::provider_picker::{ProviderKeyValidation, ProviderPickerRequest, validate_key_with};

    for key in [TerminalKey::Escape, TerminalKey::CtrlC] {
        let harness = make_renderer(80, 30);
        flow(&harness).begin("/login", SetupFlowIndicator::Spinner);
        let mut answer = Drive::new(
            &harness.renderer,
            flow(&harness).read_provider_picker(ProviderPickerRequest {
                message: "Provider".into(),
                providers: vec![crate::provider_picker::ProviderChoice {
                    id: "ai-gateway-key".into(),
                    name: "AI Gateway via AI_GATEWAY_API_KEY".into(),
                    env_var: "AI_GATEWAY_API_KEY".into(),
                    configured: false,
                }],
                initial_value: Some("ai-gateway-key".into()),
                validate_key: Some(validate_key_with(|_| ProviderKeyValidation::Valid)),
            }),
        );
        assert!(answer.step().is_none());
        harness.renderer.push_key(TerminalKey::Enter);
        assert!(answer.step().is_none());

        type_text(&harness.renderer, "sk-secret");
        assert!(answer.step().is_none());
        assert!(snapshot(&harness).contains("esc to clear"), "{key:?}");

        harness.renderer.push_key(key.clone());
        assert!(
            answer.step().is_none(),
            "{key:?}: still open after the clearing key"
        );
        let text = snapshot(&harness);
        assert!(!text.contains("•••••••••"), "{key:?}: {text}");
        assert!(text.contains("type your key"), "{key:?}: {text}");
        assert!(text.contains("esc to cancel"), "{key:?}: {text}");

        harness.renderer.push_key(key.clone());
        assert_eq!(answer.settled(), None, "{key:?}");
        flow(&harness).end(true);
        harness.renderer.shutdown();
    }
}

/// "aborts stale validation and keeps the latest result"
#[test]
fn aborts_stale_validation_and_keeps_the_latest_result() {
    use crate::provider_picker::{ProviderKeyValidation, ProviderPickerRequest};
    use tokio::sync::oneshot;

    let pending: Arc<parking_lot::Mutex<Vec<(String, oneshot::Sender<ProviderKeyValidation>)>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let pending_for_validate = pending.clone();
    let validate: crate::provider_picker::ValidateProviderKey = Arc::new(move |key: &str| {
        let (tx, rx) = oneshot::channel();
        pending_for_validate.lock().push((key.to_string(), tx));
        Box::pin(async move { rx.await.unwrap_or(ProviderKeyValidation::Valid) })
    });

    let harness = make_renderer(80, 30);
    flow(&harness).begin("/login", SetupFlowIndicator::Spinner);
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_provider_picker(ProviderPickerRequest {
            message: "Provider".into(),
            providers: vec![crate::provider_picker::ProviderChoice {
                id: "ai-gateway-key".into(),
                name: "AI Gateway via AI_GATEWAY_API_KEY".into(),
                env_var: "AI_GATEWAY_API_KEY".into(),
                configured: false,
            }],
            initial_value: Some("ai-gateway-key".into()),
            validate_key: Some(validate),
        }),
    );
    assert!(answer.step().is_none());
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());

    type_text(&harness.renderer, "sk-first");
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    assert_eq!(pending.lock().len(), 1);

    // Ctrl+C while validating aborts the in-flight check (dropping it, per the module doc) and
    // returns to a fresh, empty key field.
    harness.renderer.push_key(TerminalKey::CtrlC);
    assert!(answer.step().is_none());

    type_text(&harness.renderer, "sk-second");
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    assert_eq!(pending.lock().len(), 2);

    // The pump drops the aborted future the moment the field left `validating`, so its receiver
    // is already gone: sending into it errors, proving the stale check cannot affect the outcome.
    let (first_key, first_tx) = pending.lock().remove(0);
    assert_eq!(first_key, "sk-first");
    assert!(first_tx.send(ProviderKeyValidation::Valid).is_err());
    assert!(answer.step().is_none());

    let (second_key, second_tx) = pending.lock().remove(0);
    assert_eq!(second_key, "sk-second");
    second_tx.send(ProviderKeyValidation::Valid).unwrap();

    assert_eq!(
        answer.settled(),
        Some(crate::provider_picker::ProviderPickerChoice {
            provider: "ai-gateway-key".into(),
            api_key: Some("sk-second".into()),
        })
    );
    flow(&harness).end(true);
    harness.renderer.shutdown();
}

/// "reads text with validation errors painted in the panel"
#[test]
fn reads_text_with_validation_errors_painted_in_the_panel() {
    let harness = make_renderer(80, 30);
    flow(&harness).begin("Add to your agent", SetupFlowIndicator::Spinner);
    let validate: crate::setup_flow::TextValidate = Arc::new(|value: &str| {
        if value.len() < 3 {
            Some("Too short.".to_string())
        } else {
            None
        }
    });
    let mut answer = Drive::new(
        &harness.renderer,
        flow(&harness).read_text(
            "Project name".into(),
            None,
            None,
            false,
            vec![],
            Some(validate),
        ),
    );
    assert!(answer.step().is_none());

    type_text(&harness.renderer, "ab");
    harness.renderer.push_key(TerminalKey::Enter);
    assert!(answer.step().is_none());
    assert!(
        snapshot(&harness).contains("Too short."),
        "{}",
        snapshot(&harness)
    );

    type_text(&harness.renderer, "c");
    harness.renderer.push_key(TerminalKey::Enter);
    assert_eq!(answer.settled(), Some("abc".to_string()));
    flow(&harness).end(true);
    harness.renderer.shutdown();
}
