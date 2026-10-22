//! eve's `cli/dev/tui/setup-panel.test.ts`, ported 1:1.
//!
//! eve asserts on ANSI strings. adam's panel returns styled [`Line`]s, so [`ansi`] serializes a
//! row the way picocolors composes it (each span: its opens, the text, its closes) and
//! [`plain`] strips styling (eve's `stripAnsi`). Where eve pins an escape sequence the port pins
//! the same sequence against [`ansi`].

use std::sync::Arc;

use ratatui::style::{Color, Modifier};
use ratatui::text::{Line, Span};

use super::*;
use crate::line_editor::line_of;
use crate::setup_flow::PlannerStep;
use crate::setup_selection_input::{InitialSelectionStateInput, initial_selection_state};
use crate::theme::{CreateThemeOptions, create_theme};

fn theme() -> Theme {
    create_theme(CreateThemeOptions {
        color: false,
        unicode: true,
    })
}

fn color_theme() -> Theme {
    create_theme(CreateThemeOptions {
        color: true,
        unicode: true,
    })
}

fn fg_code(color: Color) -> &'static str {
    match color {
        Color::Red => "31",
        Color::Green => "32",
        Color::Yellow => "33",
        Color::Blue => "34",
        Color::Magenta => "35",
        Color::Cyan => "36",
        Color::DarkGray => "90",
        Color::White => "97",
        _ => "39",
    }
}

/// Serializes one span the way picocolors nests: modifiers open outermost, color innermost.
pub(crate) fn ansi_span(span: &Span<'_>) -> String {
    let mut open = String::new();
    let mut close = String::new();
    let modifiers = span.style.add_modifier;
    for (modifier, on, off) in [
        (Modifier::BOLD, "1", "22"),
        (Modifier::DIM, "2", "22"),
        (Modifier::ITALIC, "3", "23"),
        (Modifier::REVERSED, "7", "27"),
    ] {
        if modifiers.contains(modifier) {
            open.push_str(&format!("\x1b[{on}m"));
            close.insert_str(0, &format!("\x1b[{off}m"));
        }
    }
    if let Some(color) = span.style.fg {
        open.push_str(&format!("\x1b[{}m", fg_code(color)));
        close.insert_str(0, "\x1b[39m");
    }
    // eve's `solidWithinDim` closes the dim before the solid text and reopens it after.
    if span.style.sub_modifier.contains(Modifier::DIM) {
        open.insert_str(0, "\x1b[22m");
        close.push_str("\x1b[2m");
    }
    format!("{open}{}{close}", span.content)
}

/// eve's raw ANSI row.
pub(crate) fn ansi(line: &Line<'_>) -> String {
    let mut out = String::new();
    for span in &line.spans {
        let serialized = ansi_span(span);
        // A solid span directly after a closed dim run shares eve's single `\x1b[22m`.
        match serialized.strip_prefix("\x1b[22m") {
            Some(rest)
                if span.style.sub_modifier.contains(Modifier::DIM) && out.ends_with("\x1b[22m") =>
            {
                out.push_str(rest);
            }
            _ => out.push_str(&serialized),
        }
    }
    out
}

/// eve's `stripAnsi(row)`.
pub(crate) fn plain(line: &Line<'_>) -> String {
    line.spans
        .iter()
        .map(|span| span.content.as_ref())
        .collect()
}

fn plains(rows: &[Line<'_>]) -> Vec<String> {
    rows.iter().map(plain).collect()
}

fn joined(rows: &[Line<'_>]) -> String {
    plains(rows).join("\n")
}

fn joined_ansi(rows: &[Line<'_>]) -> String {
    rows.iter().map(ansi).collect::<Vec<_>>().join("\n")
}

fn opt(value: &str, label: &str) -> SetupPanelOption {
    SetupPanelOption::new(value, label)
}

fn options() -> Vec<SetupPanelOption> {
    vec![
        opt("new", "Create a new project").with_hint("fastest"),
        opt("link", "Link an existing project"),
    ]
}

fn planner_navigation() -> PlannerNavigation {
    PlannerNavigation {
        active_step: 0,
        first_navigable_step: None,
        steps: vec![
            PlannerStep::new("Channels"),
            PlannerStep::new("Integrations"),
            PlannerStep::new("Review"),
        ],
    }
}

fn initial(options: &[SetupPanelOption]) -> SelectionState {
    initial_selection_state(InitialSelectionStateInput {
        options,
        ..InitialSelectionStateInput::default()
    })
}

fn initial_submit(options: &[SetupPanelOption], initial_values: &[String]) -> SelectionState {
    initial_selection_state(InitialSelectionStateInput {
        options,
        initial_values,
        submit_row: true,
        ..InitialSelectionStateInput::default()
    })
}

fn select(
    kind: SetupSelectKind,
    message: &str,
    options: Vec<SetupPanelOption>,
) -> SetupSelectPanelState {
    let select = initial(&options);
    SetupSelectPanelState::Options {
        kind,
        base: SetupSelectPanelBase {
            message: message.to_string(),
            options,
            select,
            ..SetupSelectPanelBase::default()
        },
    }
}

fn with_base(
    mut state: SetupSelectPanelState,
    edit: impl FnOnce(&mut SetupSelectPanelBase),
) -> SetupSelectPanelState {
    if let SetupSelectPanelState::Options { base, .. } = &mut state {
        edit(base);
    }
    state
}

fn search(placeholder: Option<&str>) -> SetupSelectKind {
    SetupSelectKind::Search {
        task_list: false,
        placeholder: placeholder.map(str::to_string),
    }
}

fn question_rows(rows: &[&str]) -> Vec<Line<'static>> {
    rows.iter().map(|row| Line::from(row.to_string())).collect()
}

fn indicator(glyph: &str, color: IndicatorColor) -> FlowPanelIndicator {
    FlowPanelIndicator {
        glyph: glyph.to_string(),
        color,
    }
}

fn line(text: &str, tone: LineTone) -> FlowPanelLine {
    FlowPanelLine {
        text: text.to_string(),
        tone,
        evidence: false,
    }
}

// describe("renderFlowPanel")

/// "renders %s only once"
#[test]
fn renders_title_only_once() {
    for title in ["Add to your agent", "Connect a model"] {
        let rows = render_flow_panel(
            &FlowPanelState {
                title: title.to_string(),
                navigation: None,
                lines: vec![],
                content: FlowPanelContent::Question {
                    title: Some(title.to_string()),
                    rows: question_rows(&["  type to filter"]),
                    status: None,
                },
            },
            &color_theme(),
            80,
        );
        assert_eq!(joined(&rows).split(title).count(), 2);
    }
}

/// "aligns the base-foreground title, progress, and question content"
#[test]
fn aligns_the_base_foreground_title_progress_and_question_content() {
    let rows = render_flow_panel(
        &FlowPanelState {
            title: "/deploy".into(),
            navigation: None,
            lines: vec![
                line("Creating Vercel project…", LineTone::Info),
                line("Linked", LineTone::Success),
            ],
            content: FlowPanelContent::Question {
                title: None,
                rows: question_rows(&["  Vercel project", "", "  › Create a new project"]),
                status: None,
            },
        },
        &theme(),
        60,
    );
    let text = joined(&rows);
    assert_eq!(plain(&rows[0]), "   /deploy");
    assert!(!text.contains('▔'));
    assert!(text.contains("   · Creating Vercel project…"));
    assert!(text.contains("   ✓ Linked"));
    assert!(text.contains("   › Create a new project"));
}

/// "wraps long titles and renders multiline titles as separate terminal rows"
#[test]
fn wraps_long_titles_and_renders_multiline_titles_as_separate_terminal_rows() {
    let title =
        "You need to link to a project to use linear through Vercel Connect.\n\nSelect your team";
    let rows = render_flow_panel(
        &FlowPanelState {
            title: "Add to your agent".into(),
            navigation: None,
            lines: vec![],
            content: FlowPanelContent::Question {
                title: Some(title.into()),
                rows: question_rows(&["  › Vercel"]),
                status: None,
            },
        },
        &theme(),
        48,
    );
    assert_eq!(
        plains(&rows)[..6],
        [
            "   You need to link to a project to use linear",
            "   through Vercel Connect.",
            "",
            "   Select your team",
            "",
            "   › Vercel",
        ]
    );
    assert!(plains(&rows).iter().all(|row| !row.contains('\n')));
}

/// "renders multiline diagnostics as separate terminal rows"
#[test]
fn renders_multiline_diagnostics_as_separate_terminal_rows() {
    let rows = plains(&render_flow_panel(
        &FlowPanelState {
            title: "Add to your agent".into(),
            navigation: None,
            lines: vec![line(
                "Linear connector creation failed:\nError: connector already exists.",
                LineTone::Error,
            )],
            content: FlowPanelContent::Idle {
                indicator: indicator("▪", IndicatorColor::Green),
            },
        },
        &theme(),
        60,
    ));
    assert!(rows.contains(&"   ⨯ Linear connector creation failed:".to_string()));
    assert!(rows.contains(&"     Error: connector already exists.".to_string()));
    assert!(rows.iter().all(|row| !row.contains('\n')));
}

/// "keeps only the freshest progress lines in view"
#[test]
fn keeps_only_the_freshest_progress_lines_in_view() {
    let lines: Vec<FlowPanelLine> = (0..10)
        .map(|index| line(&format!("step {index}"), LineTone::Info))
        .collect();
    let text = joined(&render_flow_panel(
        &FlowPanelState {
            title: "/channels".into(),
            navigation: None,
            lines,
            content: FlowPanelContent::Idle {
                indicator: indicator("⠏", IndicatorColor::Yellow),
            },
        },
        &theme(),
        60,
    ));
    assert!(!text.contains("step 3"));
    assert!(text.contains("step 4"));
    assert!(text.contains("step 9"));
}

/// "shows the ephemeral status spinner when no question is active"
#[test]
fn shows_the_ephemeral_status_spinner_when_no_question_is_active() {
    let text = joined(&render_flow_panel(
        &FlowPanelState {
            title: "/deploy".into(),
            navigation: None,
            lines: vec![],
            content: FlowPanelContent::Status {
                status: FlowPanelStatus::Progress {
                    text: "Loading teams…".into(),
                    indicator: indicator("⠼", IndicatorColor::Yellow),
                },
                preview: None,
            },
        },
        &theme(),
        60,
    ));
    assert!(text.contains("⠼ Loading teams…"));
}

/// "renders the build-phase pulse for a setup status"
#[test]
fn renders_the_build_phase_pulse_for_a_setup_status() {
    let rows = render_flow_panel(
        &FlowPanelState {
            title: "/model".into(),
            navigation: None,
            lines: vec![],
            content: FlowPanelContent::Status {
                status: FlowPanelStatus::Progress {
                    text: "Checking the project…".into(),
                    indicator: indicator("▪", IndicatorColor::Green),
                },
                preview: None,
            },
        },
        &color_theme(),
        60,
    );
    assert!(joined_ansi(&rows).contains("\x1b[32m▪\x1b[39m"));
    assert!(joined(&rows).contains("▪ Checking the project…"));
}

/// "rides the status pulse above an open question for the install wait"
#[test]
fn rides_the_status_pulse_above_an_open_question_for_the_install_wait() {
    let text = joined(&render_flow_panel(
        &FlowPanelState {
            title: "/channels".into(),
            navigation: None,
            lines: vec![],
            content: FlowPanelContent::Question {
                title: None,
                status: Some(FlowPanelStatus::Progress {
                    text: "Creating a Slackbot through Vercel Connect…".into(),
                    indicator: indicator("▪", IndicatorColor::Green),
                }),
                rows: question_rows(&["    Try again", "    Cancel"]),
            },
        },
        &theme(),
        60,
    ));
    assert!(text.contains("▪ Creating a Slackbot through Vercel Connect…"));
    assert!(text.contains("  Try again"));
    assert!(text.contains("  Cancel"));
    assert!(text.find("Creating a Slackbot").unwrap() < text.find("Try again").unwrap());
}

// describe("renderSelectQuestion")

/// "filters by capability without displaying search metadata at width %i"
#[test]
fn filters_by_capability_without_displaying_search_metadata() {
    for width in [32, 100] {
        let mut blooio = opt("blooio", "Blooio");
        blooio.keywords = vec!["Send and receive iMessage and SMS.".into()];
        let state = with_base(
            select(
                search(None),
                "Add to your agent",
                vec![blooio, opt("slack", "Slack")],
            ),
            |base| base.select.filter = "imessage".into(),
        );
        let text = joined(&render_select_question(&state, &theme(), width));
        assert!(text.contains("› Blooio"), "{width}: {text}");
        assert!(!text.contains("Slack"));
        assert!(!text.contains("Send and receive"));
    }
}

/// "renders question context beneath the heading and above compact actions"
#[test]
fn renders_question_context_beneath_the_heading_and_above_compact_actions() {
    let state = with_base(
        select(
            SetupSelectKind::Single,
            "extension/agent-browser",
            vec![opt("add", "Add to project"), opt("back", "Back")],
        ),
        |base| {
            base.description = Some(
                "Add browser automation tools backed by agent-browser to an eve agent.".into(),
            );
            base.metadata = Some(vec![
                SelectMetadata {
                    label: "Source".into(),
                    value: "Official eve registry".into(),
                },
                SelectMetadata {
                    label: "Packages".into(),
                    value: "@agent-browser/eve".into(),
                },
            ]);
        },
    );
    let rows = plains(&render_select_question(&state, &theme(), 100));
    assert_eq!(
        rows[..7],
        [
            "  extension/agent-browser",
            "  Add browser automation tools backed by agent-browser to an eve agent.",
            "  Source: Official eve registry",
            "  Packages: @agent-browser/eve",
            "",
            "   › Add to project",
            "     Back",
        ]
    );
}

/// "paints an unnumbered single-select with one state-glyph column"
#[test]
fn paints_an_unnumbered_single_select_with_one_state_glyph_column() {
    let rows = render_select_question(
        &select(SetupSelectKind::Single, "Vercel project", options()),
        &theme(),
        60,
    );
    let text = joined(&rows);
    assert_eq!(plain(&rows[0]), "  Vercel project");
    assert!(!text.contains(&"▔".repeat(10)));
    assert!(text.contains("   › Create a new project · fastest"));
    assert!(text.contains("    Link an existing project"));
    assert!(!text.contains("1."));
    assert!(text.contains("esc to cancel"));
}

#[test]
fn upstream_terminal_editing_search_picker_has_no_implicit_enter_badge() {
    for width in [32, 80] {
        let state = select(
            search(None),
            "Select your team",
            vec![opt("one", "Project One"), opt("two", "Project Two")],
        );
        let rows = plains(&render_select_question(&state, &theme(), width));
        let active = rows.iter().find(|row| row.contains("Project One")).unwrap();
        assert_eq!(active.trim(), "› Project One", "{rows:?}");
        let inactive = rows.iter().find(|row| row.contains("Project Two")).unwrap();
        assert!(!inactive.contains('↵'));
        let explicit = with_base(state, |base| {
            base.cursor_badge = Some(Span::raw("↵ change"))
        });
        let rows = plains(&render_select_question(&explicit, &theme(), width));
        let active = rows.iter().find(|row| row.contains("Project One")).unwrap();
        assert_eq!(active.trim(), "› Project One ↵ change");
        assert!(
            !rows
                .iter()
                .find(|row| row.contains("Project Two"))
                .unwrap()
                .contains('↵')
        );
    }
}

/// "wraps a long question instead of clipping it"
#[test]
fn wraps_a_long_question_instead_of_clipping_it() {
    let rows = plains(&render_select_question(
        &select(
            SetupSelectKind::Single,
            "A legacy self-modification scaffold was found at agent/subagents/self-modification. This scaffold format is no longer supported. Do you want to remove it?",
            vec![opt("yes", "Yes"), opt("no", "No")],
        ),
        &theme(),
        48,
    ));
    assert_eq!(
        rows[..5],
        [
            "  A legacy self-modification scaffold was",
            "  found at agent/subagents/self-modification.",
            "  This scaffold format is no longer supported.",
            "  Do you want to remove it?",
            "",
        ]
    );
}

/// "drops the numbers for a lone option"
#[test]
fn drops_the_numbers_for_a_lone_option() {
    let state = select(
        SetupSelectKind::Single,
        "Already linked to weather-agent in Acme",
        vec![opt("relink", "Link to another project")],
    );
    let text = joined(&render_select_question(&state, &theme(), 60));
    assert!(text.contains("   › Link to another project"));
    assert!(!text.contains("1."));

    let colored = joined_ansi(&render_select_question(&state, &color_theme(), 60));
    assert!(
        colored.contains("\x1b[1m › Link to another project\x1b[22m"),
        "{colored:?}"
    );
}

fn task_options() -> Vec<SetupPanelOption> {
    let mut tui = opt("tui", "Terminal UI").completed();
    tui.focus_hint = Some("Already installed".into());
    let mut web = opt("web", "Web Chat").completed();
    web.focus_hint = Some("Already installed".into());
    let mut done = opt("done", "Done");
    done.trailing_action = true;
    vec![
        tui,
        web,
        opt("slack", "Slack").with_hint("Creates slackbot and deploys to Vercel"),
        done,
    ]
}

/// "renders completed task rows as focusable but not highlighted actions"
#[test]
fn renders_completed_task_rows_as_focusable_but_not_highlighted_actions() {
    let state = with_base(
        select(
            SetupSelectKind::Search {
                task_list: true,
                placeholder: None,
            },
            "Where will you chat with your agent?",
            task_options(),
        ),
        |base| {
            base.notices = Some(vec![
                SelectNotice {
                    tone: LineTone::Warning,
                    text: "Overwrote /tmp/weather-agent".into(),
                },
                SelectNotice {
                    tone: LineTone::Success,
                    text: "Scaffolded channel: web".into(),
                },
            ]);
        },
    );
    let rows = plains(&render_select_question(&state, &theme(), 80));
    let has = |row: &str| rows.iter().any(|candidate| candidate == row);
    let index = |row: &str| rows.iter().position(|candidate| candidate == row).unwrap();
    assert!(has("   › Terminal UI · Already installed"), "{rows:#?}");
    assert!(!has("   ✓ Terminal UI"));
    assert!(has("   ✓ Web Chat"));
    assert!(has("     Done"));
    let warning = index("  ⚠ Overwrote /tmp/weather-agent");
    let success = index("  ✓ Scaffolded channel: web");
    let done = index("     Done");
    assert!(index("     Slack       · Creates slackbot and deploys to Vercel") < warning);
    assert!(warning < success);
    assert!(success < done);
    assert_eq!(
        [rows[warning - 1].as_str(), rows[done - 1].as_str()],
        ["", ""]
    );
    assert!(
        rows.last()
            .unwrap()
            .contains("↑/↓ move · enter to select · esc to cancel")
    );

    let colored = render_select_question(
        &select(
            SetupSelectKind::TaskList,
            "Where will you chat with your agent?",
            task_options(),
        ),
        &color_theme(),
        80,
    );
    let row = colored
        .iter()
        .find(|row| plain(row).contains("Terminal UI"))
        .map(ansi)
        .unwrap();
    assert!(row.contains("\x1b[2m›\x1b[22m"), "{row:?}");
    assert!(row.contains("\x1b[2mTerminal UI\x1b[22m"));
    assert!(row.contains("\x1b[2m · Already installed\x1b[22m"));
    assert!(!row.contains("\x1b[32m"));
    assert!(!row.contains("\x1b[36m"));
}

/// "drops the numbers for checklists and searchable lists"
#[test]
fn drops_the_numbers_for_checklists_and_searchable_lists() {
    let multi = with_base(
        select(SetupSelectKind::Multi, "Select channels", options()),
        |base| {
            base.select = initial_submit(&base.options, &[]);
        },
    );
    let text = joined(&render_select_question(&multi, &theme(), 60));
    assert!(text.contains("   › Create a new project "));
    assert!(!text.contains("1."));

    let searchable = joined(&render_select_question(
        &select(search(None), "Which model?", options()),
        &theme(),
        60,
    ));
    assert!(!searchable.contains("1."));
}

/// "appends a reset when clipping cuts a row before its color close" — adapted: adam's rows
/// are styled spans, so a clipped row can never leave a color open; the port asserts the clipped
/// row keeps its styling on the surviving cells and fits the width.
#[test]
fn appends_a_reset_when_clipping_cuts_a_row_before_its_color_close() {
    let long_name = "a-very-long-project-name-that-overflows-the-panel";
    let rows = render_flow_panel(
        &FlowPanelState {
            title: String::new(),
            navigation: None,
            lines: vec![line(
                &format!("Project named {long_name} exists"),
                LineTone::Warning,
            )],
            content: FlowPanelContent::Question {
                title: None,
                rows: question_rows(&["  Question"]),
                status: None,
            },
        },
        &color_theme(),
        30,
    );
    let clipped = rows
        .iter()
        .find(|row| plain(row).contains("Project named"))
        .unwrap();
    assert!(crate::terminal_text::line_width(clipped) <= 30);
    assert!(ansi(clipped).contains("\x1b[33m⚠\x1b[39m"));
}

/// "renders a warning-toned disabled row with a dim label and yellow alert annotation"
#[test]
fn renders_a_warning_toned_disabled_row_with_a_dim_label_and_yellow_alert_annotation() {
    let mut slack = opt("slack", "Slack").disabled();
    slack.disabled_reason = Some("Requires Vercel account, see /model".into());
    slack.disabled_reason_tone = Some(OptionAccent::Warning);
    let text = joined_ansi(&render_select_question(
        &select(
            SetupSelectKind::Single,
            "Channels",
            vec![opt("web", "Web Chat"), slack],
        ),
        &color_theme(),
        80,
    ));
    assert!(
        text.contains("\x1b[2mSlack\x1b[22m\x1b[33m ⚠ Requires Vercel account, see /model\x1b[39m")
    );
}

/// "wraps a long notice with a hanging indent under the glyph"
#[test]
fn wraps_a_long_notice_with_a_hanging_indent_under_the_glyph() {
    let plain_theme = create_theme(CreateThemeOptions {
        color: false,
        unicode: true,
    });
    let state = with_base(
        select(
            SetupSelectKind::Single,
            "Configure the agent model",
            vec![opt("done", "Done")],
        ),
        |base| {
            base.notices = Some(vec![SelectNotice {
                tone: LineTone::Warning,
                text: "alpha bravo charlie delta echo foxtrot golf hotel india".into(),
            }]);
        },
    );
    let rows = plains(&render_select_question(&state, &plain_theme, 28));
    let first = rows.iter().find(|row| row.contains('⚠')).unwrap();
    assert!(first.contains("⚠ alpha"));
    let continuation = rows.iter().find(|row| {
        !row.contains('⚠')
            && row.starts_with("   ")
            && !row.trim().is_empty()
            && !row.contains("Done")
    });
    assert!(continuation.is_some(), "{rows:#?}");
}

fn rename_state(editor: &str, caret_visible: bool, cursor: usize) -> SetupSelectPanelState {
    let options = vec![
        opt("new", "Create a new project").with_hint("Name: weather-agent"),
        opt("link", "Link an existing project"),
    ];
    let select = SelectionState {
        cursor,
        ..initial(&options)
    };
    SetupSelectPanelState::Options {
        kind: SetupSelectKind::InlineEdit {
            layout: InlineEditLayout::TaskList,
            edit: SetupInlineEditRow {
                option_value: "new".into(),
                caret_visible,
                editor: InlineEditor::Rename {
                    editor: line_of(editor),
                    default_value: "weather-agent".into(),
                    format_hint: Arc::new(|value: Vec<Span<'static>>| {
                        let mut spans = vec![Span::raw("Name: ")];
                        spans.extend(value);
                        spans
                    }),
                },
            },
        },
        base: SetupSelectPanelBase {
            message: "Vercel project".into(),
            options,
            select,
            ..SetupSelectPanelBase::default()
        },
    }
}

/// "renders the hovered editable row with the default as a placeholder"
#[test]
fn renders_the_hovered_editable_row_with_the_default_as_a_placeholder() {
    let theme = color_theme();
    let hover = render_select_question(&rename_state("", true, 0), &theme, 80);
    assert!(joined(&hover).contains("Name: weather-agent"));
    assert!(joined_ansi(&hover).contains("\x1b[7mw\x1b[27m"));
    assert!(!joined_ansi(&hover).contains("Name: \x1b[22mweather-agent"));
    assert!(plain(hover.last().unwrap()).contains("type to rename"));

    let hover_off = render_select_question(&rename_state("", false, 0), &theme, 80);
    assert!(joined(&hover_off).contains("Name: weather-agent"));
    assert_eq!(joined(&hover), joined(&hover_off));

    let edited = render_select_question(&rename_state("weather-fixtur", true, 0), &theme, 80);
    assert!(joined(&edited).contains("Name: weather-fixtur"));
    assert!(
        joined_ansi(&edited).contains("Name: \x1b[22mweather-fixtu"),
        "{:?}",
        joined_ansi(&edited)
    );
    assert!(joined_ansi(&edited).contains("\x1b[7m \x1b[27m"));

    let edited_off = render_select_question(&rename_state("weather-fixtur", false, 0), &theme, 80);
    assert_eq!(joined(&edited), joined(&edited_off));
}

/// "keeps a long masked key's inline failure visible within a narrow panel"
#[test]
fn keeps_a_long_masked_keys_inline_failure_visible_within_a_narrow_panel() {
    let theme = color_theme();
    let options = vec![
        opt("ai-gateway-key", "AI Gateway via AI_GATEWAY_API_KEY").with_hint(">  type your key"),
    ];
    let width = 44;
    let select = initial(&options);
    let rows = render_select_question(
        &SetupSelectPanelState::Options {
            kind: SetupSelectKind::InlineEdit {
                layout: InlineEditLayout::Stacked,
                edit: SetupInlineEditRow {
                    option_value: "ai-gateway-key".into(),
                    caret_visible: false,
                    editor: InlineEditor::Key {
                        phase: KeyEditPhase::Invalid {
                            editor: line_of(format!("sk-{}", "x".repeat(80))),
                            message: "The AI Gateway rejected this key.".into(),
                        },
                    },
                },
            },
            base: SetupSelectPanelBase {
                message: "Provider".into(),
                options,
                select,
                ..SetupSelectPanelBase::default()
            },
        },
        &theme,
        width,
    );
    let row = rows
        .iter()
        .find(|row| plain(row).contains("API key is not valid"))
        .unwrap();
    let text = plain(row);
    assert!(text.contains('…'));
    assert!(text.contains("⨯ API key is not valid"));
    assert!(text.contains("⎿ "));
    assert!(text.chars().count() <= width);
    assert!(ansi(row).contains("\x1b[31m⨯ API key is not valid\x1b[39m"));
}

/// "hides the rename cursor and hint when the cursor is off the editable row"
#[test]
fn hides_the_rename_cursor_and_hint_when_the_cursor_is_off_the_editable_row() {
    let rows = render_select_question(&rename_state("", true, 1), &theme(), 80);
    assert!(joined(&rows).contains("Name: weather-agent"));
    assert!(!joined(&rows).contains("weather-agent▏"));
    assert!(!plain(rows.last().unwrap()).contains("type to rename"));
}

/// "owns emphasis for stacked and multiline select headings"
#[test]
fn owns_emphasis_for_stacked_and_multiline_select_headings() {
    let colored = color_theme();
    let stacked = render_select_question(
        &select(
            SetupSelectKind::Stacked,
            "Configure the agent's model",
            options(),
        ),
        &colored,
        80,
    );
    let linked = render_select_question(
        &select(
            SetupSelectKind::Single,
            "This directory is already linked to\nweather-agent-001 in Internal Playground",
            options(),
        ),
        &colored,
        80,
    );
    assert_eq!(
        ansi(&stacked[0]),
        "  \x1b[1mConfigure the agent's model\x1b[22m"
    );
    assert_eq!(ansi(&linked[0]), "  This directory is already linked to");
    assert_eq!(
        ansi(&linked[1]),
        "  \x1b[1mweather-agent-001 in Internal Playground\x1b[22m"
    );
}

/// "renders checkboxes and the Submit row for a multi-select"
#[test]
fn renders_checkboxes_and_the_submit_row_for_a_multi_select() {
    let state = with_base(
        select(SetupSelectKind::Multi, "Select channels", options()),
        |base| {
            base.select = initial_submit(&base.options, &["link".to_string()]);
        },
    );
    let text = joined(&render_select_question(&state, &theme(), 60));
    assert!(text.contains("› Create a new project"));
    assert!(text.contains("✓ Link an existing project"));
    assert!(text.contains("Submit"));
    assert!(text.contains("space to toggle"));
}

/// "shows beyond featured planner choices in its initial compact viewport"
#[test]
fn shows_beyond_featured_planner_choices_in_its_initial_compact_viewport() {
    let mut options: Vec<SetupPanelOption> = [
        ("web", "Web Chat"),
        ("slack", "Slack"),
        ("github", "GitHub"),
        ("linear-agent", "Linear Agent"),
    ]
    .into_iter()
    .map(|(value, label)| {
        let mut option = opt(value, label);
        option.featured = true;
        option
    })
    .collect();
    options.push(opt("discord", "Discord"));
    options.push(opt("telegram", "Telegram"));
    let state = with_base(
        select(
            SetupSelectKind::SearchableMulti {
                stacked: false,
                placeholder: Some("Search channels".into()),
            },
            "Where should people reach your agent?",
            options,
        ),
        |base| base.navigation = Some(planner_navigation()),
    );
    let text = joined(&render_select_question(&state, &theme(), 100));
    assert!(text.contains("Linear Agent"));
    assert!(text.contains("Discord"));
    assert!(text.contains("Telegram"));
}

/// "windows the compact list to five rows with a selection hint"
#[test]
fn windows_the_compact_list_to_five_rows_with_a_selection_hint() {
    let many: Vec<SetupPanelOption> = (0..20)
        .map(|index| opt(&format!("model-{index}"), &format!("Model {index}")))
        .collect();
    let text = joined(&render_select_question(
        &select(search(Some("type to filter")), "Which model?", many),
        &theme(),
        60,
    ));
    assert!(text.contains("   type to filter"));
    assert!(text.contains("   › Model 0"));
    assert!(text.contains("     Model 4"));
    assert!(!text.contains("Model 5"));
    assert!(!text.contains("options, showing"));
    assert!(text.contains("Esc back"));
    assert!(!text.contains("type to filter ·"));
    assert!(!text.contains("↑/↓ move"));
}

/// "paints a validation error inside the question"
#[test]
fn paints_a_validation_error_inside_the_question() {
    let state = with_base(
        select(SetupSelectKind::Multi, "Select channels", options()),
        |base| {
            base.select = initial_submit(&base.options, &[]);
            base.error = Some("Select at least one option, then submit.".into());
        },
    );
    assert!(
        joined(&render_select_question(&state, &theme(), 60))
            .contains("Select at least one option, then submit.")
    );
}

/// "sets the context row apart from the actions with a blank line"
#[test]
fn sets_the_context_row_apart_from_the_actions_with_a_blank_line() {
    let rows = plains(&render_select_question(
        &SetupSelectPanelState::Actions(SetupActionsPanelState {
            context: "Waiting for you to complete setup in the browser".into(),
            actions: vec![opt("retry", "Try again"), opt("cancel", "Cancel")],
            cursor: None,
        }),
        &theme(),
        70,
    ));
    assert!(rows[0].contains("Waiting for you to complete setup in the browser"));
    let waiting = rows
        .iter()
        .position(|row| row.contains("Waiting for you to complete setup"))
        .unwrap();
    let retry = rows
        .iter()
        .position(|row| row.contains("Try again"))
        .unwrap();
    assert_eq!(rows[waiting + 1], "");
    assert_eq!(retry, waiting + 2);
    assert!(rows[waiting].contains("· Waiting for you to complete setup in the browser"));
    assert!(rows.iter().any(|row| row.contains("  Try again")));
    assert!(rows.iter().any(|row| row.contains("  Cancel")));
}

// describe("renderTextQuestion")

fn text_state(message: &str, editor: LineState, mask: bool) -> SetupTextPanelState {
    SetupTextPanelState {
        message: message.into(),
        editor,
        placeholder: None,
        mask,
        error: None,
        notices: vec![],
    }
}

/// "paints the message, input line, and hints"
#[test]
fn paints_the_message_input_line_and_hints() {
    let rows = plains(&render_text_question(
        &text_state("Project name", line_of("my-agent"), false),
        &theme(),
        60,
        true,
    ));
    assert_eq!(rows[0], "  Project name");
    assert!(rows[1].contains("my-agent"));
    assert!(rows.join("\n").contains("enter to submit · esc to cancel"));
}

/// "draws the blinking cursor as a block over the grapheme under it"
#[test]
fn draws_the_blinking_cursor_as_a_block_over_the_grapheme_under_it() {
    let theme = color_theme();
    let rows = render_text_question(
        &text_state("Project name", LineState::with_cursor("hello", 3), false),
        &theme,
        60,
        true,
    );
    assert_eq!(plain(&rows[1]), "  hello");
    assert!(ansi(&rows[1]).contains("\x1b[7ml\x1b[27m"));
    assert!(!plain(&rows[1]).contains(theme.glyph.caret));
}

/// "draws the block over the first placeholder grapheme"
#[test]
fn draws_the_block_over_the_first_placeholder_grapheme() {
    let mut state = text_state("API key", line_of(""), true);
    state.placeholder = Some("type your key".into());
    let rows = render_text_question(&state, &color_theme(), 60, true);
    assert_eq!(plain(&rows[1]), "  type your key");
    assert!(ansi(&rows[1]).contains("\x1b[7mt\x1b[27m"));
}

/// "paints notices above the message, gone with the question"
#[test]
fn paints_notices_above_the_message_gone_with_the_question() {
    let mut state = text_state("New project name", line_of(""), false);
    state.notices = vec![SelectNotice {
        tone: LineTone::Warning,
        text: "Project named 'x' already exists in 'team'".into(),
    }];
    let rows = plains(&render_text_question(&state, &theme(), 60, true));
    assert_eq!(rows[0], "⚠ Project named 'x' already exists in 'team'");
    assert_eq!(rows[1], "  New project name");
}

/// "masks one bullet per grapheme"
#[test]
fn masks_one_bullet_per_grapheme() {
    let text = joined(&render_text_question(
        &text_state("API key", line_of("e\u{301}👨‍👩‍👧‍👦"), true),
        &theme(),
        60,
        false,
    ));
    assert!(text.contains("••"));
    assert!(!text.contains("•••"));
    assert!(!text.contains('👨'));
}

// describe("renderAcknowledgeQuestion")

/// "paints the heading, dim body lines, and an enter-only footer"
#[test]
fn paints_the_heading_dim_body_lines_and_an_enter_only_footer() {
    let rows = plains(&render_acknowledge_question(
        &SetupAcknowledgePanelState {
            message: "Using another model provider".into(),
            lines: vec![
                "Set your provider's API key in .env.local.".into(),
                "Point your agent at it.".into(),
            ],
        },
        &theme(),
        60,
    ));
    let text = rows.join("\n");
    assert_eq!(rows[0], "  Using another model provider");
    assert!(text.contains("Set your provider's API key in .env.local."));
    assert!(text.contains("Point your agent at it."));
    assert!(text.contains("enter to continue"));
    assert!(!text.contains("esc"));
}

/// "omits the body gap when there are no lines"
#[test]
fn omits_the_body_gap_when_there_are_no_lines() {
    let rows = plains(&render_acknowledge_question(
        &SetupAcknowledgePanelState {
            message: "All set".into(),
            lines: vec![],
        },
        &theme(),
        60,
    ));
    assert_eq!(rows[0], "  All set");
    assert_eq!(rows.iter().filter(|row| !row.trim().is_empty()).count(), 2);
}

// describe("compact menus")

/// "keeps options on single borderless rows at %i columns"
#[test]
fn keeps_options_on_single_borderless_rows() {
    for columns in [32, 80] {
        let rows = render_select_question(
            &select(
                SetupSelectKind::Stacked,
                "Connect a model",
                vec![
                    opt("a", "Vercel account").with_hint("Team Alice\nConnected"),
                    opt("b", "OpenAI API key"),
                ],
            ),
            &color_theme(),
            columns,
        );
        let text = joined(&rows);
        assert!(text.contains("› Vercel account"));
        assert!(text.contains("OpenAI API key"));
        assert!(!joined_ansi(&rows).contains("\x1b[7m"));
        assert!(joined_ansi(&rows).contains("\x1b[1m"));
        assert!(!text.contains('▔'));
        assert!(
            plains(&rows)
                .iter()
                .filter(|row| row.contains("Team Alice"))
                .all(|row| row.contains("Vercel account"))
        );
    }
}

/// "keeps warning labels legible without selection backgrounds"
#[test]
fn keeps_warning_labels_legible_without_selection_backgrounds() {
    let rows = render_select_question(
        &select(SetupSelectKind::Single, "", vec![opt("a", "Reconnect")]),
        &color_theme(),
        80,
    );
    assert!(joined(&rows).contains("› Reconnect"));
    assert!(!joined_ansi(&rows).contains("\x1b[7m"));
}
