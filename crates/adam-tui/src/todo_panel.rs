//! Port of eve's `cli/dev/tui/todo-panel.ts`.
//!
//! The pinned todo panel: pure parsing and rendering for the task list the model maintains
//! through the framework `todo` tool. The tool writes the whole list on every call, so the panel
//! is driven entirely from tool-call inputs — no protocol addition and no durable client state.
//! The renderer owns lifecycle (when a call updates the panel, when the finished list commits to
//! the transcript); this module only reads inputs and paints rows.

use ratatui::text::{Line, Span};
use serde_json::Value;

use crate::rail::TOOL_COLUMN_LEAD;
use crate::terminal_text::{clip_visible, strip_terminal_controls};
use crate::theme::Theme;
use crate::tool_presentation::tool_base_name;

/// One panel row parsed from the `todo` tool's replacement-write input (eve's `TodoPanelItem`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TodoPanelItem {
    /// The task's text (first line only; multi-line content is truncated at parse time).
    pub content: String,
    /// The task's current status.
    pub status: TodoPanelStatus,
}

/// A todo item's lifecycle state (eve's `TodoPanelItem["status"]` union).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TodoPanelStatus {
    /// Not yet started.
    Pending,
    /// The item the turn is currently working.
    InProgress,
    /// Finished.
    Completed,
    /// Abandoned without finishing.
    Cancelled,
}

impl TodoPanelStatus {
    /// Parses one status string; `None` for anything else.
    fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "in_progress" => Some(Self::InProgress),
            "completed" => Some(Self::Completed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    /// Whether this status is terminal (completed or cancelled).
    #[must_use]
    fn is_settled(self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }
}

/// eve's `readTodoToolItems`: extracts the panel items from a tool call when — and only when —
/// it is a `todo` replacement write.
///
/// Read-only calls (no `todos`) and malformed items return `None` so they fall through to the
/// ordinary tool block.
#[must_use]
pub fn read_todo_tool_items(tool_name: &str, input: Option<&Value>) -> Option<Vec<TodoPanelItem>> {
    if tool_base_name(tool_name) != "todo" {
        return None;
    }
    let object = input?.as_object()?;
    let todos = object.get("todos")?.as_array()?;

    let mut items = Vec::with_capacity(todos.len());
    for todo in todos {
        let record = todo.as_object()?;
        let content = record.get("content")?.as_str()?;
        let status = record
            .get("status")?
            .as_str()
            .and_then(TodoPanelStatus::parse)?;
        items.push(TodoPanelItem {
            content: first_line(&strip_terminal_controls(content)),
            status,
        });
    }
    Some(items)
}

/// eve's `allTodoItemsSettled`: true when every item reached a terminal status (completed or
/// cancelled).
#[must_use]
pub fn all_todo_items_settled(items: &[TodoPanelItem]) -> bool {
    items.iter().all(|item| item.status.is_settled())
}

/// Input to [`render_todo_panel_rows`] (eve's `TodoPanelRowsInput`).
#[derive(Clone, Copy, Debug)]
pub struct TodoPanelRowsInput<'a> {
    /// The current list.
    pub items: &'a [TodoPanelItem],
    /// Panel width, in cells.
    pub width: usize,
    /// The active theme.
    pub theme: &'a Theme,
    /// True while the turn is running: pulses the header and the active item.
    pub working: bool,
    /// Current shared pulse frame (the glyph, or a space on the off beat).
    pub pulse: &'a str,
}

/// eve's `renderTodoPanelRows`: paints the pinned panel, indented so its marks share the tool
/// column.
///
/// Settled items ride a `│` rail under the header; the first unsettled item closes the rail with
/// `└` and everything after hangs indented — the list reads as progress flowing through the
/// corner.
#[must_use]
pub fn render_todo_panel_rows(input: &TodoPanelRowsInput<'_>) -> Vec<Line<'static>> {
    let theme = input.theme;
    let settled = input
        .items
        .iter()
        .filter(|item| item.status.is_settled())
        .count();

    // The header mark holds steady in both states — the active item's `⏺` is the panel's only
    // pulse.
    let header = if input.working {
        Line::from(vec![
            Span::raw(TOOL_COLUMN_LEAD),
            theme.gray(theme.glyph.square),
            Span::raw(" "),
            theme.dim("Todo"),
        ])
    } else {
        Line::from(vec![
            Span::raw(TOOL_COLUMN_LEAD),
            theme.gray(theme.glyph.square),
            Span::raw(" "),
            theme.dim(format!("{settled}/{} tasks", input.items.len())),
        ])
    };

    let mut rows = vec![header];
    let mut rail_closed = false;
    for item in input.items {
        let is_settled = item.status.is_settled();
        let rail = if rail_closed {
            Span::raw(" ")
        } else if is_settled {
            theme.dim(theme.glyph.rule)
        } else {
            rail_closed = true;
            theme.dim(theme.glyph.corner)
        };
        let mut spans = vec![Span::raw(TOOL_COLUMN_LEAD), rail, Span::raw(" ")];
        spans.extend(todo_item_body(item, input, theme));
        rows.push(Line::from(spans));
    }
    rows.iter()
        .map(|row| clip_visible(row, input.width))
        .collect()
}

/// eve's `renderFinishedTodoRows`: the transcript form of a finished list, every item checked on
/// the rail, closed by `└ Done`.
///
/// Committed verbatim (pre-styled rows) once every item settles.
#[must_use]
pub fn render_finished_todo_rows(
    items: &[TodoPanelItem],
    width: usize,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let mut rows = vec![Line::from(vec![
        Span::raw(TOOL_COLUMN_LEAD),
        theme.green(theme.glyph.success),
        Span::raw(" "),
        theme.dim("Todo"),
    ])];
    for item in items {
        rows.push(Line::from(vec![
            Span::raw(TOOL_COLUMN_LEAD),
            theme.dim(theme.glyph.rule),
            Span::raw(" "),
            settled_mark(item, theme),
            Span::raw(" "),
            theme.dim(item.content.clone()),
        ]));
    }
    rows.push(Line::from(vec![
        Span::raw(TOOL_COLUMN_LEAD),
        theme.dim(theme.glyph.corner),
        Span::raw(" "),
        theme.green("Done"),
    ]));
    rows.iter().map(|row| clip_visible(row, width)).collect()
}

/// eve's `settledMark`.
fn settled_mark(item: &TodoPanelItem, theme: &Theme) -> Span<'static> {
    if item.status == TodoPanelStatus::Cancelled {
        theme.red(theme.glyph.error)
    } else {
        theme.green(theme.glyph.success)
    }
}

/// eve's `todoItemBody`.
fn todo_item_body(
    item: &TodoPanelItem,
    input: &TodoPanelRowsInput<'_>,
    theme: &Theme,
) -> Vec<Span<'static>> {
    match item.status {
        TodoPanelStatus::Completed => vec![
            theme.green(theme.glyph.success),
            Span::raw(" "),
            theme.dim(item.content.clone()),
        ],
        TodoPanelStatus::Cancelled => vec![
            theme.red(theme.glyph.error),
            Span::raw(" "),
            theme.dim(item.content.clone()),
        ],
        TodoPanelStatus::InProgress => {
            // The active item pulses on the shared beat while the turn runs, and holds a steady
            // mark between turns so the panel never looks dead.
            let mark = if input.working {
                if input.pulse.trim().is_empty() {
                    " ".to_string()
                } else {
                    theme.glyph.dot_active.to_string()
                }
            } else {
                theme.glyph.dot_active.to_string()
            };
            vec![
                theme.yellow(mark),
                Span::raw(" "),
                Span::raw(item.content.clone()),
            ]
        }
        TodoPanelStatus::Pending => vec![
            theme.dim(theme.glyph.reasoning),
            Span::raw(" "),
            theme.dim(item.content.clone()),
        ],
    }
}

/// eve's `firstLine`: the text up to (but not including) the first `\n` or `\r\n`. A bare `\r`
/// not followed by `\n` is not a line break, matching the `/\r?\n/u` split eve uses.
fn first_line(text: &str) -> String {
    match text.find('\n') {
        Some(index) => {
            let before = &text[..index];
            before.strip_suffix('\r').unwrap_or(before).to_string()
        }
        None => text.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn theme() -> Theme {
        crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn item(content: &str, status: TodoPanelStatus) -> TodoPanelItem {
        TodoPanelItem {
            content: content.to_string(),
            status,
        }
    }

    fn render(items: &[TodoPanelItem], working: bool, pulse: &str, theme: &Theme) -> Vec<String> {
        render_todo_panel_rows(&TodoPanelRowsInput {
            items,
            width: 60,
            theme,
            working,
            pulse,
        })
        .iter()
        .map(std::string::ToString::to_string)
        .collect()
    }

    mod read_todo_tool_items {
        use super::*;

        #[test]
        fn parses_a_replacement_write_into_panel_items() {
            let input = json!({
                "todos": [
                    { "content": "one", "status": "completed", "priority": "high" },
                    { "content": "two", "status": "in_progress", "priority": "low" },
                ]
            });
            assert_eq!(
                read_todo_tool_items("todo", Some(&input)),
                Some(vec![
                    item("one", TodoPanelStatus::Completed),
                    item("two", TodoPanelStatus::InProgress),
                ])
            );
        }

        #[test]
        fn recognizes_namespaced_todo_tools() {
            let input = json!({ "todos": [{ "content": "x", "status": "pending" }] });
            assert_eq!(
                read_todo_tool_items("eve.todo", Some(&input)),
                Some(vec![item("x", TodoPanelStatus::Pending)])
            );
        }

        #[test]
        fn returns_none_for_read_only_calls_and_other_tools() {
            assert_eq!(read_todo_tool_items("todo", Some(&json!({}))), None);
            assert_eq!(read_todo_tool_items("todo", None), None);
            assert_eq!(
                read_todo_tool_items("bash", Some(&json!({ "todos": [] }))),
                None
            );
        }

        #[test]
        fn rejects_malformed_items_rather_than_rendering_a_partial_list() {
            assert_eq!(
                read_todo_tool_items(
                    "todo",
                    Some(&json!({ "todos": [{ "content": 4, "status": "pending" }] }))
                ),
                None
            );
            assert_eq!(
                read_todo_tool_items(
                    "todo",
                    Some(&json!({ "todos": [{ "content": "x", "status": "later" }] }))
                ),
                None
            );
        }

        #[test]
        fn keeps_only_the_first_line_of_a_multi_line_task() {
            let input = json!({ "todos": [{ "content": "a\nb", "status": "pending" }] });
            assert_eq!(
                read_todo_tool_items("todo", Some(&input)),
                Some(vec![item("a", TodoPanelStatus::Pending)])
            );
        }
    }

    mod all_todo_items_settled_tests {
        use super::*;

        #[test]
        fn treats_completed_and_cancelled_as_terminal() {
            assert!(all_todo_items_settled(&[
                item("a", TodoPanelStatus::Completed),
                item("b", TodoPanelStatus::Cancelled),
            ]));
            assert!(!all_todo_items_settled(&[
                item("a", TodoPanelStatus::Completed),
                item("b", TodoPanelStatus::InProgress),
            ]));
        }
    }

    mod render_finished_todo_rows_tests {
        use super::*;

        #[test]
        fn checks_every_item_on_the_rail_and_closes_with_done() {
            let theme = theme();
            let rows = render_finished_todo_rows(
                &[
                    item("scope the review", TodoPanelStatus::Completed),
                    item("run the checks", TodoPanelStatus::Completed),
                    item("optional pass", TodoPanelStatus::Cancelled),
                ],
                60,
                &theme,
            );
            let texts: Vec<String> = rows.iter().map(std::string::ToString::to_string).collect();
            assert_eq!(
                texts,
                vec![
                    "  ✓ Todo",
                    "  │ ✓ scope the review",
                    "  │ ✓ run the checks",
                    "  │ ⨯ optional pass",
                    "  └ Done",
                ]
            );
        }
    }

    mod render_todo_panel_rows_tests {
        use super::*;

        #[test]
        fn rails_settled_items_and_closes_the_rail_at_the_active_item() {
            let theme = theme();
            let rows = render(
                &[
                    item("theme glyphs", TodoPanelStatus::Completed),
                    item("setup verbiage", TodoPanelStatus::Completed),
                    item("status line", TodoPanelStatus::InProgress),
                    item("keep blue", TodoPanelStatus::Pending),
                    item("root menu", TodoPanelStatus::Pending),
                ],
                true,
                "▪",
                &theme,
            );
            assert_eq!(
                rows,
                vec![
                    "  ▪ Todo",
                    "  │ ✓ theme glyphs",
                    "  │ ✓ setup verbiage",
                    "  └ ⏺ status line",
                    "    ○ keep blue",
                    "    ○ root menu",
                ]
            );
        }

        #[test]
        fn holds_the_header_steady_while_only_the_active_item_pulses() {
            let theme = theme();
            let rows = render(
                &[
                    item("a", TodoPanelStatus::Completed),
                    item("b", TodoPanelStatus::InProgress),
                ],
                true,
                " ",
                &theme,
            );
            assert_eq!(rows[0], "  ▪ Todo");
            assert_eq!(rows[2], "  └   b");
        }

        #[test]
        fn shows_settled_progress_instead_of_the_pulse_while_the_prompt_is_idle() {
            let theme = theme();
            let rows = render(
                &[
                    item("a", TodoPanelStatus::Completed),
                    item("b", TodoPanelStatus::Cancelled),
                    item("c", TodoPanelStatus::Pending),
                ],
                false,
                "▪",
                &theme,
            );
            assert_eq!(rows[0], "  ▪ 2/3 tasks");
            assert_eq!(rows[1], "  │ ✓ a");
            assert_eq!(rows[2], "  │ ⨯ b");
            assert_eq!(rows[3], "  └ ○ c");
        }

        #[test]
        fn clips_rows_to_the_panel_width() {
            let theme = theme();
            let items = vec![item(&"x".repeat(120), TodoPanelStatus::Pending)];
            let rows = render_todo_panel_rows(&TodoPanelRowsInput {
                items: &items,
                width: 24,
                theme: &theme,
                working: true,
                pulse: "▪",
            });
            for row in &rows {
                assert!(crate::terminal_text::line_width(row) <= 24);
            }
        }
    }
}
