//! Port of eve's `cli/dev/tui/traces/trace-viewer-state.ts`.
//!
//! Navigation state for the `/traces` conversation viewer — a pure reducer: keys go in, a new
//! state (plus an optional `close` effect) comes out, and rendering lives elsewhere. Data
//! updates from the store poller arrive through [`apply_trace_list`]/[`apply_loaded_trace`] so a
//! live trace can grow underneath an open viewer without losing the user's selection.
//!
//! Every function here takes its [`TraceViewerState`] by value and returns the next one — the
//! same "state in, state out" shape as eve's reducer, just without JS's implicit object spread
//! (Rust's `..state` struct-update syntax fills that role instead).

use std::collections::HashSet;

use crate::stream_format::{MouseAction, TerminalKey, TextFraming};
use crate::trace_store::{LocalTrace, LocalTraceSpan, TraceStoreEntry};

use super::trace_conversation::{
    ConversationItem, build_conversation_items, conversation_item_expandable,
};

/// Rows above the conversation body (padding, title, padding). Lives here rather than in the
/// renderer because the mouse handlers need the same offset to map terminal rows to
/// conversation lines.
pub const TRACE_VIEWER_HEADER_ROWS: usize = 3;

/// Navigation state for the `/traces` conversation viewer (eve's `TraceViewerState`).
#[derive(Clone, Debug, PartialEq)]
pub struct TraceViewerState {
    /// Stored traces, most recent activity first.
    pub traces: Vec<TraceStoreEntry>,
    /// Index into `traces` of the trace being viewed.
    pub trace_index: usize,
    /// The loaded trace, or `None` while it has no readable spans.
    pub trace: Option<LocalTrace>,
    /// The trace re-told as conversation items (system/user/assistant/tool cards).
    pub conversation_items: Vec<ConversationItem>,
    /// Conversation cards toggled open (the system card starts collapsed).
    pub expanded_items: HashSet<usize>,
    /// Index into `conversation_items` of the highlighted card.
    pub selected_row: usize,
    /// First conversation line painted (line-level scroll offset).
    pub scroll_row: usize,
    /// Whether the details drawer is open.
    pub panel_open: bool,
    /// Whether ↑/↓ scroll the details drawer instead of moving the selection.
    pub panel_focus: bool,
    /// Details drawer's own scroll offset.
    pub panel_scroll: usize,
    /// One-line status for edge cases (trace pruned, tracing disabled, …).
    pub notice: Option<String>,
    /// Mouse drag selection over the conversation or drawer, in line/column cells.
    pub text_selection: Option<TextSelectionRange>,
}

impl TraceViewerState {
    /// The view fields a different trace resets: nothing loaded, nothing expanded, selected,
    /// scrolled, or open. `traces`/`trace_index`/`notice` are left for the caller to set.
    ///
    /// eve's `clearedTraceView`.
    fn with_cleared_view(self) -> Self {
        Self {
            trace: None,
            conversation_items: Vec::new(),
            expanded_items: HashSet::new(),
            selected_row: 0,
            scroll_row: 0,
            panel_open: false,
            panel_focus: false,
            panel_scroll: 0,
            text_selection: None,
            ..self
        }
    }
}

/// One end of a text selection: line index + 0-based column, both relative to the selection's
/// region — absolute conversation lines for the cards, absolute detail lines (and panel-content
/// columns) for the drawer.
///
/// eve's `TextSelectionPoint`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextSelectionPoint {
    /// Line index within the selection's region.
    pub line: usize,
    /// 0-based column within the selection's region.
    pub column: usize,
}

/// Which pane a drag selection belongs to (eve's `TextSelectionRange["region"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextSelectionRegion {
    /// The conversation cards.
    Conversation,
    /// The open details drawer.
    Panel,
}

/// A drag selection from anchor (press) to head (latest drag position).
///
/// eve's `TextSelectionRange`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TextSelectionRange {
    /// Where the drag started.
    pub anchor: TextSelectionPoint,
    /// The latest drag position.
    pub head: TextSelectionPoint,
    /// The pointer moved off the anchor cell — release copies instead of clicking.
    pub dragging: bool,
    /// Where the drag started; the selection stays in that region.
    pub region: TextSelectionRegion,
}

/// Selection endpoints ordered top-to-bottom for rendering and extraction.
///
/// eve's `orderedTextSelection`.
#[must_use]
pub fn ordered_text_selection(
    selection: &TextSelectionRange,
) -> (TextSelectionPoint, TextSelectionPoint) {
    let anchor_first = selection.anchor.line < selection.head.line
        || (selection.anchor.line == selection.head.line
            && selection.anchor.column <= selection.head.column);
    if anchor_first {
        (selection.anchor, selection.head)
    } else {
        (selection.head, selection.anchor)
    }
}

/// Viewport metrics the controller measures so scrolling math stays pure.
///
/// eve's `TraceViewerKeyEnvironment`.
#[derive(Clone, Copy, Debug)]
pub struct TraceViewerKeyEnvironment<'a> {
    /// Body rows available to the conversation.
    pub timeline_viewport_rows: usize,
    /// Body rows available to the detail panel.
    pub panel_viewport_rows: usize,
    /// Total detail rows the panel would paint for the selected span.
    pub panel_total_rows: usize,
    /// Body column width — card expandability is width-dependent.
    pub content_width: usize,
    /// Rendered height of each conversation card. The conversation viewport scrolls by lines,
    /// not items — without these, long conversations overflow the screen with no way to reach
    /// lower cards.
    pub conversation_line_counts: Option<&'a [usize]>,
}

/// What closes the viewer (eve's `TraceViewerKeyResult["effect"]`, currently just `"close"`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraceViewerEffect {
    /// Close the `/traces` overlay.
    Close,
}

/// The result of handling one key (eve's `TraceViewerKeyResult`).
#[derive(Clone, Debug, PartialEq)]
pub struct TraceViewerKeyResult {
    /// The next state.
    pub state: TraceViewerState,
    /// Set when the key should close the viewer.
    pub effect: Option<TraceViewerEffect>,
    /// A completed drag selection to copy — the controller extracts and copies the text.
    pub copy_selection: Option<TextSelectionRange>,
}

impl TraceViewerKeyResult {
    fn state_only(state: TraceViewerState) -> Self {
        Self {
            state,
            effect: None,
            copy_selection: None,
        }
    }
}

/// eve's `createTraceViewerState`.
#[must_use]
pub fn create_trace_viewer_state() -> TraceViewerState {
    TraceViewerState {
        traces: Vec::new(),
        trace_index: 0,
        trace: None,
        conversation_items: Vec::new(),
        expanded_items: HashSet::new(),
        selected_row: 0,
        scroll_row: 0,
        panel_open: false,
        panel_focus: false,
        panel_scroll: 0,
        notice: None,
        text_selection: None,
    }
}

/// eve's `selectedTraceViewerSpan`.
#[must_use]
pub fn selected_trace_viewer_span(state: &TraceViewerState) -> Option<&LocalTraceSpan> {
    state
        .conversation_items
        .get(state.selected_row)
        .map(|item| &item.span)
}

/// The number of selectable cards.
///
/// eve's `traceViewerItemCount`.
#[must_use]
pub fn trace_viewer_item_count(state: &TraceViewerState) -> usize {
    state.conversation_items.len()
}

/// Applies a fresh trace listing. The viewed trace is kept by identity across reorders (a live
/// trace climbs the list as spans land); when it disappears, selection falls back to the newest
/// trace. `prefer_trace_id` wins on first load — the viewer opens on the current chat session's
/// trace.
///
/// eve's `applyTraceList`.
#[must_use]
pub fn apply_trace_list(
    state: TraceViewerState,
    entries: Vec<TraceStoreEntry>,
    prefer_trace_id: Option<&str>,
) -> TraceViewerState {
    let current = state
        .traces
        .get(state.trace_index)
        .map(|entry| entry.trace_id.clone());
    // A one-time preference (current session, /traces <prefix>) wins over the existing
    // selection — the fallback was only chosen because the preferred trace hadn't appeared yet.
    let mut trace_index: isize = match prefer_trace_id {
        Some(prefer) => entries
            .iter()
            .position(|entry| entry.trace_id == prefer)
            .map_or(-1, |index| index as isize),
        None => -1,
    };
    if trace_index == -1 {
        trace_index = match &current {
            None => -1,
            Some(current) => entries
                .iter()
                .position(|entry| &entry.trace_id == current)
                .map_or(-1, |index| index as isize),
        };
    }
    if trace_index == -1 {
        trace_index = if entries.is_empty() {
            0
        } else {
            (state.trace_index as isize).max(0)
        };
    }
    if trace_index >= entries.len() as isize {
        trace_index = (entries.len() as isize - 1).max(0);
    }
    let trace_index = trace_index as usize;
    let switched = entries.get(trace_index).map(|entry| entry.trace_id.clone()) != current;
    let notice = if entries.is_empty() {
        Some(state.notice.clone().unwrap_or_else(|| {
            "No local traces yet — chat with your agent and spans stream in live.".to_string()
        }))
    } else if state
        .notice
        .as_deref()
        .is_some_and(|notice| notice.starts_with("No local traces"))
    {
        None
    } else {
        state.notice.clone()
    };
    if !switched {
        return TraceViewerState {
            traces: entries,
            trace_index,
            notice,
            ..state
        };
    }
    TraceViewerState {
        traces: entries,
        trace_index,
        notice,
        ..state.with_cleared_view()
    }
}

/// Applies a freshly read trace. Selection follows the previously selected card (span id + kind
/// — cards can share spans) so live growth never jumps the cursor; a pruned trace clears the
/// view with a notice instead of pretending stale data is current.
///
/// eve's `applyLoadedTrace`.
#[must_use]
pub fn apply_loaded_trace(state: TraceViewerState, trace: Option<LocalTrace>) -> TraceViewerState {
    let Some(trace) = trace else {
        if state.trace.is_none() {
            return state;
        }
        return TraceViewerState {
            trace: None,
            conversation_items: Vec::new(),
            selected_row: 0,
            scroll_row: 0,
            panel_open: false,
            panel_focus: false,
            panel_scroll: 0,
            notice: Some("This trace was pruned — pick another with [ and ].".to_string()),
            ..state
        };
    };
    let selected_span_id = selected_trace_viewer_span(&state).map(|span| span.span_id.clone());
    let selected_item_kind = state
        .conversation_items
        .get(state.selected_row)
        .map(|item| item.kind);
    let conversation_items = build_conversation_items(&trace);
    let mut selected_row: isize;
    if let Some(selected_span_id) = &selected_span_id {
        let matches = |item: &ConversationItem| -> bool {
            &item.span.span_id == selected_span_id && Some(item.kind) == selected_item_kind
        };
        // Several cards can share one span (a model span also carries its provider-executed
        // tool cards), so match by occurrence, not first hit.
        let prior_end = state.selected_row.min(state.conversation_items.len());
        let occurrence = state.conversation_items[..prior_end]
            .iter()
            .filter(|item| matches(item))
            .count();
        let indices: Vec<usize> = conversation_items
            .iter()
            .enumerate()
            .filter(|(_, item)| matches(item))
            .map(|(index, _)| index)
            .collect();
        selected_row = if indices.is_empty() {
            -1
        } else {
            indices[occurrence.min(indices.len() - 1)] as isize
        };
    } else {
        selected_row = state.selected_row as isize;
    }
    if selected_row == -1 {
        selected_row = (state.selected_row as isize).min(conversation_items.len() as isize - 1);
    }
    if selected_row < 0 {
        selected_row = 0;
    }
    let notice = if state
        .notice
        .as_deref()
        .is_some_and(|notice| notice.starts_with("This trace was pruned"))
    {
        None
    } else {
        state.notice.clone()
    };
    TraceViewerState {
        trace: Some(trace),
        conversation_items,
        selected_row: selected_row as usize,
        notice,
        ..state
    }
}

/// The one key handler: navigation, expansion, the details drawer, closing.
///
/// eve's `reduceTraceViewerKey`.
#[must_use]
pub fn reduce_trace_viewer_key(
    state: TraceViewerState,
    key: &TerminalKey,
    environment: &TraceViewerKeyEnvironment<'_>,
) -> TraceViewerKeyResult {
    let panel_max_scroll = environment
        .panel_total_rows
        .saturating_sub(environment.panel_viewport_rows);
    let base = if state.panel_scroll > panel_max_scroll {
        TraceViewerState {
            panel_scroll: panel_max_scroll,
            ..state
        }
    } else {
        state
    };

    match key {
        TerminalKey::Escape => {
            if base.text_selection.is_some() {
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    text_selection: None,
                    ..base
                });
            }
            if base.panel_focus {
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_focus: false,
                    ..base
                });
            }
            if base.panel_open {
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_open: false,
                    panel_scroll: 0,
                    ..base
                });
            }
            TraceViewerKeyResult {
                state: base,
                effect: Some(TraceViewerEffect::Close),
                copy_selection: None,
            }
        }
        TerminalKey::CtrlC => TraceViewerKeyResult {
            state: base,
            effect: Some(TraceViewerEffect::Close),
            copy_selection: None,
        },
        TerminalKey::Mouse {
            action,
            button,
            x,
            y,
        } => reduce_mouse_key(
            base,
            *action,
            *button,
            *x,
            *y,
            environment,
            panel_max_scroll,
        ),
        TerminalKey::Enter => {
            if trace_viewer_item_count(&base) == 0 {
                return TraceViewerKeyResult::state_only(base);
            }
            if base.panel_open {
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_open: false,
                    panel_focus: false,
                    ..base
                });
            }
            TraceViewerKeyResult::state_only(TraceViewerState {
                panel_open: true,
                panel_scroll: 0,
                ..base
            })
        }
        TerminalKey::Tab => {
            if !base.panel_open {
                return TraceViewerKeyResult::state_only(base);
            }
            let panel_focus = !base.panel_focus;
            TraceViewerKeyResult::state_only(TraceViewerState {
                panel_focus,
                ..base
            })
        }
        TerminalKey::Up | TerminalKey::CtrlP => {
            if base.panel_focus {
                let panel_scroll = base.panel_scroll.saturating_sub(1);
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_scroll,
                    ..base
                });
            }
            TraceViewerKeyResult::state_only(move_selection(base, -1, environment))
        }
        TerminalKey::Down | TerminalKey::CtrlN => {
            if base.panel_focus {
                let panel_scroll = (base.panel_scroll + 1).min(panel_max_scroll);
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_scroll,
                    ..base
                });
            }
            TraceViewerKeyResult::state_only(move_selection(base, 1, environment))
        }
        TerminalKey::Home => {
            if base.panel_focus {
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_scroll: 0,
                    ..base
                });
            }
            let delta = -(base.selected_row as isize);
            TraceViewerKeyResult::state_only(move_selection(base, delta, environment))
        }
        TerminalKey::End => {
            if base.panel_focus {
                return TraceViewerKeyResult::state_only(TraceViewerState {
                    panel_scroll: panel_max_scroll,
                    ..base
                });
            }
            let delta = trace_viewer_item_count(&base) as isize - 1 - base.selected_row as isize;
            TraceViewerKeyResult::state_only(move_selection(base, delta, environment))
        }
        TerminalKey::Left | TerminalKey::Right => {
            if base.panel_focus {
                return TraceViewerKeyResult::state_only(base);
            }
            let Some(item) = base.conversation_items.get(base.selected_row).cloned() else {
                return TraceViewerKeyResult::state_only(base);
            };
            if !base.expanded_items.contains(&base.selected_row)
                && !conversation_item_expandable(&item, environment.content_width)
            {
                return TraceViewerKeyResult::state_only(base);
            }
            let mut expanded_items = base.expanded_items.clone();
            if expanded_items.contains(&base.selected_row) {
                expanded_items.remove(&base.selected_row);
            } else {
                expanded_items.insert(base.selected_row);
            }
            // Recalculate the scroll offset: expanding changes card heights, so the previous
            // offset may leave the selected card's bottom cut off.
            let scrolled = TraceViewerState {
                expanded_items,
                ..base
            };
            let scroll_row = conversation_scroll_row(&scrolled, environment);
            TraceViewerKeyResult::state_only(TraceViewerState {
                scroll_row,
                ..scrolled
            })
        }
        TerminalKey::Text { value, framing } => {
            if *framing == TextFraming::BracketedPaste {
                return TraceViewerKeyResult::state_only(base);
            }
            if value == "k" {
                if base.panel_focus {
                    let panel_scroll = base.panel_scroll.saturating_sub(1);
                    return TraceViewerKeyResult::state_only(TraceViewerState {
                        panel_scroll,
                        ..base
                    });
                }
                return TraceViewerKeyResult::state_only(move_selection(base, -1, environment));
            }
            if value == "j" {
                if base.panel_focus {
                    let panel_scroll = (base.panel_scroll + 1).min(panel_max_scroll);
                    return TraceViewerKeyResult::state_only(TraceViewerState {
                        panel_scroll,
                        ..base
                    });
                }
                return TraceViewerKeyResult::state_only(move_selection(base, 1, environment));
            }
            if value == "q" {
                return TraceViewerKeyResult {
                    state: base,
                    effect: Some(TraceViewerEffect::Close),
                    copy_selection: None,
                };
            }
            if value == "[" || value == "]" {
                let delta: isize = if value == "[" { 1 } else { -1 };
                return TraceViewerKeyResult::state_only(switch_trace(base, delta));
            }
            TraceViewerKeyResult::state_only(base)
        }
        _ => TraceViewerKeyResult::state_only(base),
    }
}

#[allow(clippy::too_many_arguments)]
fn reduce_mouse_key(
    base: TraceViewerState,
    action: MouseAction,
    button: u8,
    x: u16,
    y: u16,
    environment: &TraceViewerKeyEnvironment<'_>,
    panel_max_scroll: usize,
) -> TraceViewerKeyResult {
    // Scroll wheel (SGR button 64/65): over the open drawer it scrolls the drawer, otherwise the
    // conversation viewport.
    if action == MouseAction::Press && (button == 64 || button == 65) {
        let delta: i64 = if button == 64 { -3 } else { 3 };
        if base.panel_open && i64::from(x) > environment.content_width as i64 {
            let panel_scroll =
                ((base.panel_scroll as i64 + delta).max(0) as usize).min(panel_max_scroll);
            return TraceViewerKeyResult::state_only(TraceViewerState {
                panel_scroll,
                ..base
            });
        }
        return TraceViewerKeyResult::state_only(scroll_conversation(base, delta, environment));
    }
    // Left press anchors a possible drag selection in whichever region the pointer sits over —
    // the cards or the open drawer; the click action (and any copy) waits for release so
    // dragging never toggles cards.
    if action == MouseAction::Press && button == 0 {
        return match selection_cell_at(&base, environment, x, y) {
            None => TraceViewerKeyResult::state_only(TraceViewerState {
                text_selection: None,
                ..base
            }),
            Some((point, region)) => TraceViewerKeyResult::state_only(TraceViewerState {
                text_selection: Some(TextSelectionRange {
                    anchor: point,
                    head: point,
                    dragging: false,
                    region,
                }),
                ..base
            }),
        };
    }
    // Motion with the left button held (SGR button 32) extends the selection within the region
    // the drag started in.
    if action == MouseAction::Press && button == 32 {
        let Some(selection) = base.text_selection else {
            return TraceViewerKeyResult::state_only(base);
        };
        let point = if selection.region == TextSelectionRegion::Panel {
            panel_cell_at(&base, environment, x, y)
        } else {
            conversation_cell_at(&base, environment, x, y)
        };
        let Some(point) = point else {
            return TraceViewerKeyResult::state_only(base);
        };
        let dragging = selection.dragging
            || point.line != selection.anchor.line
            || point.column != selection.anchor.column;
        let updated = TextSelectionRange {
            head: point,
            dragging,
            ..selection
        };
        return TraceViewerKeyResult::state_only(TraceViewerState {
            text_selection: Some(updated),
            ..base
        });
    }
    if action != MouseAction::Release || button != 0 {
        return TraceViewerKeyResult::state_only(base);
    }
    let selection = base.text_selection;
    let released = TraceViewerState {
        text_selection: None,
        ..base
    };
    // A drag that moved copies the selection; a stationary click acts.
    if let Some(selection) = selection
        && selection.dragging
    {
        return TraceViewerKeyResult {
            state: released,
            effect: None,
            copy_selection: Some(selection),
        };
    }
    // Left click selects and expands/collapses cards.
    let body_index = i64::from(y) - 1 - TRACE_VIEWER_HEADER_ROWS as i64; // 1-based coordinates
    if body_index < 0 {
        return TraceViewerKeyResult::state_only(released);
    }
    let Some(item_index) =
        conversation_item_at_body_row(&released, environment, body_index as usize)
    else {
        return TraceViewerKeyResult::state_only(released);
    };
    let item = released.conversation_items.get(item_index).cloned();
    let expandable = item
        .as_ref()
        .is_some_and(|item| conversation_item_expandable(item, environment.content_width));
    let mut expanded_items = released.expanded_items.clone();
    if item.is_some() && !expanded_items.contains(&item_index) && expandable {
        expanded_items.insert(item_index);
    } else {
        expanded_items.remove(&item_index);
    }
    TraceViewerKeyResult::state_only(TraceViewerState {
        selected_row: item_index,
        expanded_items,
        ..released
    })
}

/// eve's `switchTrace`.
fn switch_trace(state: TraceViewerState, delta: isize) -> TraceViewerState {
    if state.traces.is_empty() {
        return state;
    }
    let trace_index =
        ((state.trace_index as isize + delta).max(0) as usize).min(state.traces.len() - 1);
    if trace_index == state.trace_index {
        return state;
    }
    TraceViewerState {
        trace_index,
        ..state.with_cleared_view()
    }
}

/// eve's `moveSelection`.
fn move_selection(
    state: TraceViewerState,
    delta: isize,
    environment: &TraceViewerKeyEnvironment<'_>,
) -> TraceViewerState {
    let item_count = trace_viewer_item_count(&state);
    if item_count == 0 {
        return state;
    }
    let selected_row = ((state.selected_row as isize + delta).max(0) as usize).min(item_count - 1);
    let scrolled = TraceViewerState {
        selected_row,
        panel_scroll: 0,
        ..state
    };
    let scroll_row = conversation_scroll_row(&scrolled, environment);
    TraceViewerState {
        scroll_row,
        ..scrolled
    }
}

/// First body line of each card, plus the conversation's total line count as a final entry.
/// Every card is followed by one separator row, and a card with no measured height counts as one
/// line, so a frame measured before a repaint still maps rows to cards.
///
/// eve's `cardLineOffsets`.
fn card_line_offsets(state: &TraceViewerState, counts: &[usize]) -> Vec<usize> {
    let mut offsets = vec![0usize];
    for index in 0..state.conversation_items.len() {
        let height = counts.get(index).copied().unwrap_or(1);
        offsets.push(offsets[index] + height + 1);
    }
    offsets
}

/// Lines the whole conversation paints, separators included.
///
/// eve's `conversationLineTotal`.
fn conversation_line_total(state: &TraceViewerState, counts: &[usize]) -> usize {
    *card_line_offsets(state, counts).last().unwrap_or(&0)
}

/// First line offset that keeps the selected card's last line visible.
///
/// eve's `conversationScrollRow`.
fn conversation_scroll_row(
    state: &TraceViewerState,
    environment: &TraceViewerKeyEnvironment<'_>,
) -> usize {
    let Some(counts) = environment.conversation_line_counts else {
        return state.scroll_row;
    };
    let viewport_rows = environment.timeline_viewport_rows;
    let offsets = card_line_offsets(state, counts);
    let card_start = offsets.get(state.selected_row).copied().unwrap_or(0);
    let card_height = counts.get(state.selected_row).copied().unwrap_or(1);
    let card_end = card_start + card_height;
    // Already visible? Keep the current offset.
    if state.scroll_row <= card_start && card_end <= state.scroll_row + viewport_rows {
        return state.scroll_row;
    }
    // Card taller than the viewport: align its top so the user can scroll down through the
    // rest. Otherwise scroll just enough to show the end.
    if card_height > viewport_rows {
        return card_start;
    }
    card_end.saturating_sub(viewport_rows)
}

/// Maps 1-based terminal coordinates to a conversation cell: absolute line (scroll offset
/// applied) and 0-based column. Cells above the body, past the conversation's last line, or
/// right of the cards (the details drawer) do not select.
///
/// eve's `conversationCellAt`.
fn conversation_cell_at(
    state: &TraceViewerState,
    environment: &TraceViewerKeyEnvironment<'_>,
    x: u16,
    y: u16,
) -> Option<TextSelectionPoint> {
    let counts = environment.conversation_line_counts?;
    if state.conversation_items.is_empty() {
        return None;
    }
    let body_index = i64::from(y) - 1 - TRACE_VIEWER_HEADER_ROWS as i64; // 1-based coordinates
    if body_index < 0 || body_index >= environment.timeline_viewport_rows as i64 {
        return None;
    }
    let column = i64::from(x) - 1;
    if column < 0 || column >= environment.content_width as i64 {
        return None;
    }
    let total_lines = conversation_line_total(state, counts);
    let line = state.scroll_row + body_index as usize;
    if line >= total_lines {
        return None;
    }
    Some(TextSelectionPoint {
        column: column as usize,
        line,
    })
}

/// Maps 1-based terminal coordinates to a detail-drawer cell: absolute detail-line index (drawer
/// scroll applied) and a column relative to the drawer's content (the area right of the
/// conversation and its separator).
///
/// eve's `panelCellAt`.
fn panel_cell_at(
    state: &TraceViewerState,
    environment: &TraceViewerKeyEnvironment<'_>,
    x: u16,
    y: u16,
) -> Option<TextSelectionPoint> {
    if !state.panel_open || environment.panel_total_rows == 0 {
        return None;
    }
    let body_index = i64::from(y) - 1 - TRACE_VIEWER_HEADER_ROWS as i64; // 1-based coordinates
    if body_index < 0 || body_index >= environment.panel_viewport_rows as i64 {
        return None;
    }
    let column = i64::from(x) - 1 - (environment.content_width as i64 + 1);
    if column < 0 {
        return None;
    }
    let line = state.panel_scroll + body_index as usize;
    if line >= environment.panel_total_rows {
        return None;
    }
    Some(TextSelectionPoint {
        column: column as usize,
        line,
    })
}

/// Resolves a press to the region under the pointer: cards first, then drawer.
///
/// eve's `selectionCellAt`.
fn selection_cell_at(
    state: &TraceViewerState,
    environment: &TraceViewerKeyEnvironment<'_>,
    x: u16,
    y: u16,
) -> Option<(TextSelectionPoint, TextSelectionRegion)> {
    if let Some(point) = conversation_cell_at(state, environment, x, y) {
        return Some((point, TextSelectionRegion::Conversation));
    }
    if let Some(point) = panel_cell_at(state, environment, x, y) {
        return Some((point, TextSelectionRegion::Panel));
    }
    None
}

/// Maps a click's body row to a card index, walking card heights + separators.
///
/// eve's `conversationItemAtBodyRow`.
fn conversation_item_at_body_row(
    state: &TraceViewerState,
    environment: &TraceViewerKeyEnvironment<'_>,
    body_row: usize,
) -> Option<usize> {
    let counts = environment.conversation_line_counts?;
    let absolute_line = state.scroll_row + body_row;
    let offsets = card_line_offsets(state, counts);
    (0..state.conversation_items.len()).find(|&index| absolute_line < offsets[index + 1])
}

/// Scrolls the conversation viewport by `delta` lines (mouse wheel).
///
/// eve's `scrollConversation`.
fn scroll_conversation(
    state: TraceViewerState,
    delta: i64,
    environment: &TraceViewerKeyEnvironment<'_>,
) -> TraceViewerState {
    let Some(counts) = environment.conversation_line_counts else {
        return state;
    };
    if state.conversation_items.is_empty() {
        return state;
    }
    let viewport_rows = environment.timeline_viewport_rows;
    let max_scroll = conversation_line_total(&state, counts).saturating_sub(viewport_rows);
    let scroll_row = ((state.scroll_row as i64 + delta).max(0) as usize).min(max_scroll);
    if scroll_row == state.scroll_row {
        return state;
    }
    // The selection stays on the same card even when it scrolls out of view; arrow keys
    // re-scroll to bring it back (conversation_scroll_row).
    TraceViewerState {
        scroll_row,
        ..state
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace_store::LocalTraceSpanEvent;
    use crate::traces::trace_conversation::ConversationItemKind;
    use std::collections::BTreeMap;

    static SPAN_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn span(
        name: &str,
        span_id: &str,
        parent_span_id: Option<&str>,
        attributes: BTreeMap<String, String>,
    ) -> LocalTraceSpan {
        let sequence = SPAN_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let start_time_ns = sequence * 1_000_000;
        LocalTraceSpan {
            attributes,
            end_time_ns: start_time_ns + 500_000,
            events: Vec::<LocalTraceSpanEvent>::new(),
            kind: None,
            name: name.to_string(),
            parent_span_id: parent_span_id.map(str::to_string),
            scope: None,
            span_id: span_id.to_string(),
            start_time_ns,
            status_code: 0,
            status_message: None,
            trace_id: "t".repeat(32),
        }
    }

    fn trace(spans: Vec<LocalTraceSpan>) -> LocalTrace {
        let end_time_ns = spans.iter().map(|s| s.end_time_ns).max().unwrap_or(0);
        let start_time_ns = spans.iter().map(|s| s.start_time_ns).min().unwrap_or(0);
        LocalTrace {
            agent_name: None,
            end_time_ns,
            conversation_id: None,
            conversation_ids: Vec::new(),
            spans,
            start_time_ns,
            trace_id: "t".repeat(32),
        }
    }

    /// A turn with a user message, an assistant reply, and a tool call.
    fn conversation_trace(long_reply: bool) -> LocalTrace {
        let turn_id = "a".repeat(16);
        let turn = span(
            "agent.turn",
            &turn_id,
            None,
            attrs(&[("agent.turn.id", "turn_0")]),
        );
        let delivery = span(
            "agent.channel.delivery",
            &"0".repeat(16),
            None,
            attrs(&[
                ("agent.channel.delivery.input", r#"{"message":"hi"}"#),
                ("agent.turn.id", "turn_0"),
            ]),
        );
        let step_id = "b".repeat(16);
        let step = span("agent.step", &step_id, Some(&turn_id), BTreeMap::new());
        let reply_text = if long_reply {
            "a long reply. ".repeat(60)
        } else {
            "reply".to_string()
        };
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            "ai.streamText.doStream",
            &"c".repeat(16),
            Some(&step_id),
            attrs(&[
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", &reply_text),
            ]),
        );
        let action = span(
            "agent.action",
            &"d".repeat(16),
            Some(&turn_id),
            attrs(&[("agent.action.name", "get_weather")]),
        );
        trace(vec![turn, delivery, step, model, action])
    }

    fn entry(trace_id: &str, last_activity_ms: i64) -> TraceStoreEntry {
        TraceStoreEntry {
            trace_id: trace_id.to_string(),
            last_activity_ms,
        }
    }

    fn base_env() -> TraceViewerKeyEnvironment<'static> {
        TraceViewerKeyEnvironment {
            timeline_viewport_rows: 10,
            panel_viewport_rows: 10,
            panel_total_rows: 30,
            content_width: 80,
            conversation_line_counts: None,
        }
    }

    fn text_key(value: &str) -> TerminalKey {
        TerminalKey::Text {
            value: value.to_string(),
            framing: TextFraming::Unframed,
        }
    }

    fn mouse(action: MouseAction, button: u8, x: u16, y: u16) -> TerminalKey {
        TerminalKey::Mouse {
            action,
            button,
            x,
            y,
        }
    }

    #[test]
    fn moves_the_selection_with_up_down_and_clamps_at_the_ends() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let count = state.conversation_items.len();
        assert!(count > 1);
        state = reduce_trace_viewer_key(state, &TerminalKey::Up, &env).state;
        assert_eq!(state.selected_row, 0);
        for _ in 0..count + 2 {
            state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        }
        assert_eq!(state.selected_row, count - 1);
        state = reduce_trace_viewer_key(state, &TerminalKey::Up, &env).state;
        assert_eq!(state.selected_row, count - 2);
    }

    #[test]
    fn moves_and_scrolls_with_j_k() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state = reduce_trace_viewer_key(state, &text_key("j"), &env).state;
        assert_eq!(state.selected_row, 1);
        state = reduce_trace_viewer_key(state, &text_key("k"), &env).state;
        assert_eq!(state.selected_row, 0);

        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        state = reduce_trace_viewer_key(state, &TerminalKey::Tab, &env).state;
        state = reduce_trace_viewer_key(state, &text_key("j"), &env).state;
        assert_eq!(state.panel_scroll, 1);
        state = reduce_trace_viewer_key(state, &text_key("k"), &env).state;
        assert_eq!(state.panel_scroll, 0);
    }

    #[test]
    fn ignores_pasted_j_k_navigation() {
        let env = base_env();
        let state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let key = TerminalKey::Text {
            value: "j".to_string(),
            framing: TextFraming::BracketedPaste,
        };
        let result = reduce_trace_viewer_key(state, &key, &env);
        assert_eq!(result.state.selected_row, 0);
    }

    #[test]
    fn jumps_home_and_end() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state = reduce_trace_viewer_key(state, &TerminalKey::End, &env).state;
        assert_eq!(state.selected_row, state.conversation_items.len() - 1);
        state = reduce_trace_viewer_key(state, &TerminalKey::Home, &env).state;
        assert_eq!(state.selected_row, 0);
    }

    #[test]
    fn opens_the_details_drawer_with_enter_and_closes_with_enter_and_escape() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        assert!(state.panel_open);
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        assert!(!state.panel_open);
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        state = reduce_trace_viewer_key(state, &TerminalKey::Escape, &env).state;
        assert!(!state.panel_open);
    }

    #[test]
    fn tab_moves_focus_into_the_drawer_so_arrows_scroll_it() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        state = reduce_trace_viewer_key(state, &TerminalKey::Tab, &env).state;
        assert!(state.panel_focus);
        state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        assert_eq!(state.panel_scroll, 1);
        assert_eq!(state.selected_row, 0);
        state = reduce_trace_viewer_key(state, &TerminalKey::Escape, &env).state;
        assert!(!state.panel_focus);
        assert!(state.panel_open);
    }

    #[test]
    fn clamps_drawer_scroll_to_the_content_height() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        state = reduce_trace_viewer_key(state, &TerminalKey::Tab, &env).state;
        for _ in 0..50 {
            state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        }
        assert_eq!(state.panel_scroll, 20);
    }

    #[test]
    fn closes_the_viewer_on_q_ctrl_c_and_escape_with_the_drawer_closed() {
        let env = base_env();
        let state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        assert_eq!(
            reduce_trace_viewer_key(state.clone(), &text_key("q"), &env).effect,
            Some(TraceViewerEffect::Close)
        );
        assert_eq!(
            reduce_trace_viewer_key(state.clone(), &TerminalKey::CtrlC, &env).effect,
            Some(TraceViewerEffect::Close)
        );
        assert_eq!(
            reduce_trace_viewer_key(state, &TerminalKey::Escape, &env).effect,
            Some(TraceViewerEffect::Close)
        );
    }

    #[test]
    fn switches_traces_with_brackets_clamped_to_the_list() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state = apply_trace_list(
            state,
            vec![entry(&"a".repeat(32), 0), entry(&"b".repeat(32), 0)],
            None,
        );
        state = reduce_trace_viewer_key(state, &text_key("["), &env).state;
        assert_eq!(state.trace_index, 1);
        state = reduce_trace_viewer_key(state, &text_key("["), &env).state;
        assert_eq!(state.trace_index, 1);
        assert!(state.conversation_items.is_empty());
        state = reduce_trace_viewer_key(state, &text_key("]"), &env).state;
        assert_eq!(state.trace_index, 0);
    }

    #[test]
    fn only_expands_conversation_cards_whose_content_is_capped() {
        let env = base_env();
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let assistant_index = state
            .conversation_items
            .iter()
            .position(|item| item.kind == ConversationItemKind::Assistant)
            .unwrap();
        state.selected_row = assistant_index;

        state = reduce_trace_viewer_key(state, &TerminalKey::Right, &env).state;
        assert!(!state.expanded_items.contains(&assistant_index));

        state = apply_loaded_trace(state, Some(conversation_trace(true)));
        state = reduce_trace_viewer_key(state, &TerminalKey::Right, &env).state;
        assert!(state.expanded_items.contains(&assistant_index));
        state = reduce_trace_viewer_key(state, &TerminalKey::Left, &env).state;
        assert!(!state.expanded_items.contains(&assistant_index));
    }

    #[test]
    fn expands_and_collapses_cards_on_mouse_clicks() {
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(true)));
        let counts: Vec<usize> = state.conversation_items.iter().map(|_| 6).collect();
        let env = TraceViewerKeyEnvironment {
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        let assistant_index = state
            .conversation_items
            .iter()
            .position(|item| item.kind == ConversationItemKind::Assistant)
            .unwrap();
        // Cards occupy 7 lines each (6 + separator); assistant starts at line assistantIndex*7.
        let click_y = (4 + assistant_index * 7 + 1) as u16;

        state =
            reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 10, click_y), &env).state;
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Release, 0, 10, click_y), &env)
            .state;
        assert_eq!(state.selected_row, assistant_index);
        assert!(state.expanded_items.contains(&assistant_index));

        state =
            reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 10, click_y), &env).state;
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Release, 0, 10, click_y), &env)
            .state;
        assert!(!state.expanded_items.contains(&assistant_index));

        // A press alone (a drag may follow) is not a click.
        state =
            reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 10, click_y), &env).state;
        assert!(!state.expanded_items.contains(&assistant_index));
    }

    #[test]
    fn selects_and_copies_from_the_details_drawer_when_the_drag_starts_there() {
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let counts: Vec<usize> = state.conversation_items.iter().map(|_| 6).collect();
        let env = TraceViewerKeyEnvironment {
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        assert!(state.panel_open);
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 85, 5), &env).state;
        assert_eq!(
            state.text_selection,
            Some(TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 3 },
                head: TextSelectionPoint { line: 1, column: 3 },
                dragging: false,
                region: TextSelectionRegion::Panel,
            })
        );
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 32, 90, 7), &env).state;
        let result = reduce_trace_viewer_key(state, &mouse(MouseAction::Release, 0, 90, 7), &env);
        assert_eq!(
            result.copy_selection,
            Some(TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 3 },
                head: TextSelectionPoint { line: 3, column: 8 },
                dragging: true,
                region: TextSelectionRegion::Panel,
            })
        );
        assert_eq!(result.state.text_selection, None);
    }

    #[test]
    fn does_not_anchor_a_selection_right_of_the_cards_when_the_drawer_is_closed() {
        let state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let counts: Vec<usize> = state.conversation_items.iter().map(|_| 6).collect();
        let env = TraceViewerKeyEnvironment {
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        let state =
            reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 85, 5), &env).state;
        assert_eq!(state.text_selection, None);
    }

    #[test]
    fn scrolls_the_drawer_with_the_wheel_when_the_pointer_is_over_it() {
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let counts: Vec<usize> = state.conversation_items.iter().map(|_| 6).collect();
        let env = TraceViewerKeyEnvironment {
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        state = reduce_trace_viewer_key(state, &TerminalKey::Enter, &env).state;
        assert!(state.panel_open);
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 65, 90, 5), &env).state;
        assert_eq!(state.panel_scroll, 3);
        assert_eq!(state.scroll_row, 0);
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 64, 90, 5), &env).state;
        assert_eq!(state.panel_scroll, 0);
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 65, 10, 5), &env).state;
        assert_eq!(state.panel_scroll, 0);
    }

    #[test]
    fn copies_a_drag_selection_on_release_instead_of_clicking() {
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(true)));
        let counts: Vec<usize> = state.conversation_items.iter().map(|_| 6).collect();
        let env = TraceViewerKeyEnvironment {
            conversation_line_counts: Some(&counts),
            ..base_env()
        };

        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 5, 5), &env).state;
        assert_eq!(
            state.text_selection,
            Some(TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 4 },
                head: TextSelectionPoint { line: 1, column: 4 },
                dragging: false,
                region: TextSelectionRegion::Conversation,
            })
        );

        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 32, 20, 7), &env).state;
        assert_eq!(
            state.text_selection,
            Some(TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 4 },
                head: TextSelectionPoint {
                    line: 3,
                    column: 19
                },
                dragging: true,
                region: TextSelectionRegion::Conversation,
            })
        );

        let result = reduce_trace_viewer_key(state, &mouse(MouseAction::Release, 0, 20, 7), &env);
        assert_eq!(
            result.copy_selection,
            Some(TextSelectionRange {
                anchor: TextSelectionPoint { line: 1, column: 4 },
                head: TextSelectionPoint {
                    line: 3,
                    column: 19
                },
                dragging: true,
                region: TextSelectionRegion::Conversation,
            })
        );
        assert_eq!(result.state.text_selection, None);
        assert_eq!(result.state.expanded_items.len(), 0);
    }

    #[test]
    fn escape_clears_an_in_flight_selection_without_closing_the_viewer() {
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let counts: Vec<usize> = state.conversation_items.iter().map(|_| 6).collect();
        let env = TraceViewerKeyEnvironment {
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 0, 5, 4), &env).state;
        assert!(state.text_selection.is_some());
        let result = reduce_trace_viewer_key(state, &TerminalKey::Escape, &env);
        assert_eq!(result.effect, None);
        assert_eq!(result.state.text_selection, None);
    }

    #[test]
    fn scrolls_the_viewport_on_mouse_wheel_events() {
        let state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let last = state.conversation_items.last().unwrap().clone();
        let items: Vec<ConversationItem> = (0..10)
            .map(|index| {
                let mut item = last.clone();
                item.span.span_id = format!("{index:016}");
                item
            })
            .collect();
        let mut state = TraceViewerState {
            conversation_items: items,
            ..state
        };
        let counts: Vec<usize> = vec![5; 10];
        let env = TraceViewerKeyEnvironment {
            timeline_viewport_rows: 12,
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        assert_eq!(state.scroll_row, 0);
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 65, 10, 5), &env).state;
        assert_eq!(state.scroll_row, 3);
        assert_eq!(state.selected_row, 0);
        state = reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 64, 10, 5), &env).state;
        assert_eq!(state.scroll_row, 0);
        assert_eq!(state.selected_row, 0);
        for _ in 0..20 {
            state =
                reduce_trace_viewer_key(state, &mouse(MouseAction::Press, 65, 10, 5), &env).state;
        }
        assert_eq!(state.scroll_row, 48);
        assert_eq!(state.selected_row, 0);
    }

    #[test]
    fn scrolls_the_conversation_by_line_offset_including_separators_to_fit_the_last_card() {
        let state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let last = state.conversation_items.last().unwrap().clone();
        let items: Vec<ConversationItem> = (0..10)
            .map(|index| {
                let mut item = last.clone();
                item.span.span_id = format!("{index:016}");
                item
            })
            .collect();
        let mut state = TraceViewerState {
            conversation_items: items,
            ..state
        };
        let counts: Vec<usize> = vec![5; 10];
        let env = TraceViewerKeyEnvironment {
            timeline_viewport_rows: 12,
            conversation_line_counts: Some(&counts),
            ..base_env()
        };
        for _ in 0..9 {
            state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        }
        assert_eq!(state.selected_row, 9);
        assert_eq!(state.scroll_row, 47);
        state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        assert_eq!(state.scroll_row, 47);
    }

    #[test]
    fn keeps_the_viewed_trace_by_identity_when_the_list_reorders() {
        let initial = apply_trace_list(
            create_trace_viewer_state(),
            vec![entry(&"a".repeat(32), 2), entry(&"b".repeat(32), 1)],
            None,
        );
        assert_eq!(initial.trace_index, 0);
        let mut retargeted = initial;
        retargeted.trace_index = 1;
        let reordered = apply_trace_list(
            retargeted,
            vec![entry(&"b".repeat(32), 3), entry(&"a".repeat(32), 2)],
            None,
        );
        assert_eq!(
            reordered.traces[reordered.trace_index].trace_id,
            "b".repeat(32)
        );
    }

    #[test]
    fn prefers_the_requested_trace_id_on_first_load() {
        let state = apply_trace_list(
            create_trace_viewer_state(),
            vec![entry(&"a".repeat(32), 0), entry(&"b".repeat(32), 0)],
            Some(&"b".repeat(32)),
        );
        assert_eq!(state.trace_index, 1);
    }

    #[test]
    fn selects_the_preferred_trace_even_when_a_fallback_is_already_viewed() {
        let state = apply_trace_list(
            create_trace_viewer_state(),
            vec![entry(&"a".repeat(32), 0)],
            None,
        );
        assert_eq!(state.trace_index, 0);
        let state = apply_trace_list(
            state,
            vec![entry(&"a".repeat(32), 0), entry(&"b".repeat(32), 0)],
            Some(&"b".repeat(32)),
        );
        assert_eq!(state.trace_index, 1);
    }

    #[test]
    fn resets_the_view_when_the_viewed_trace_disappears() {
        let mut state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        state.selected_row = 1;
        state.panel_open = true;
        let state = apply_trace_list(state, vec![entry(&"b".repeat(32), 0)], None);
        assert_eq!(state.trace_index, 0);
        assert!(state.trace.is_none());
        assert!(state.conversation_items.is_empty());
        assert!(!state.panel_open);
    }

    #[test]
    fn announces_an_empty_spool_and_clears_the_notice_when_traces_arrive() {
        let state = apply_trace_list(create_trace_viewer_state(), Vec::new(), None);
        assert!(state.notice.as_deref().unwrap().contains("No local traces"));
        let state = apply_trace_list(state, vec![entry(&"a".repeat(32), 0)], None);
        assert_eq!(state.notice, None);
    }

    #[test]
    fn keeps_the_conversation_selection_when_cards_share_one_span() {
        let turn_id = "a".repeat(16);
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let state = apply_loaded_trace(
            create_trace_viewer_state(),
            Some(trace(vec![
                span(
                    "agent.turn",
                    &turn_id,
                    None,
                    attrs(&[("agent.turn.id", "turn_0")]),
                ),
                span(
                    "agent.channel.delivery",
                    &"0".repeat(16),
                    None,
                    attrs(&[
                        ("agent.channel.delivery.input", r#"{"message":"hi"}"#),
                        ("agent.turn.id", "turn_0"),
                    ]),
                ),
                span(
                    "agent.step",
                    &"b".repeat(16),
                    Some(&turn_id),
                    BTreeMap::new(),
                ),
                span(
                    "ai.streamText.doStream",
                    &"c".repeat(16),
                    Some(&"b".repeat(16)),
                    attrs(&[
                        ("gen_ai.input.messages", &messages),
                        ("ai.prompt.system", "system prompt"),
                        ("ai.response.text", "reply"),
                    ]),
                ),
            ])),
        );
        assert_eq!(
            state
                .conversation_items
                .iter()
                .map(|item| item.kind)
                .collect::<Vec<_>>(),
            vec![
                ConversationItemKind::System,
                ConversationItemKind::User,
                ConversationItemKind::Assistant
            ]
        );
        let env = base_env();
        let mut state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        state = reduce_trace_viewer_key(state, &TerminalKey::Down, &env).state;
        assert_eq!(state.selected_row, 2);
        let reloaded_trace = state.trace.clone();
        let state = apply_loaded_trace(state, reloaded_trace);
        assert_eq!(state.selected_row, 2);
        assert_eq!(
            state.conversation_items[state.selected_row].kind,
            ConversationItemKind::Assistant
        );
    }

    #[test]
    fn clears_the_view_with_a_notice_when_the_trace_is_pruned() {
        let state =
            apply_loaded_trace(create_trace_viewer_state(), Some(conversation_trace(false)));
        let state = apply_loaded_trace(state, None);
        assert!(state.conversation_items.is_empty());
        assert!(state.notice.as_deref().unwrap().contains("pruned"));
    }
}
