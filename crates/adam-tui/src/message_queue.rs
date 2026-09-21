//! Port of eve's `cli/dev/tui/message-queue.ts`.
//!
//! The pinned message-queue panel: client-side state and pure rendering for messages submitted
//! while a turn is still streaming.
//!
//! When steering is unavailable, Enter queues the draft (up to [`MESSAGE_QUEUE_LIMIT`]); each
//! queued message waits for the turn to end, where the whole queue coalesces into the next
//! turn's message. Esc or Ctrl+C pops the oldest message to steer the conversation instead of
//! waiting: the renderer sends the popped message to the active session for admission at its
//! next execution boundary. `/cancel` requests cancellation directly. Either key on an empty
//! queue cancels the turn immediately without a replacement message.
//!
//! The renderer owns lifecycle (keys, cancel requests, when the runner drains the queue); this
//! module only holds the queue state machine and paints rows.

use ratatui::text::{Line, Span};

use crate::rail::TOOL_COLUMN_LEAD;
use crate::terminal_text::{clip_visible, strip_terminal_controls};
use crate::theme::Theme;

/// eve's `MESSAGE_QUEUE_LIMIT`: most messages the queue holds; Enter on a full queue keeps the
/// draft.
pub const MESSAGE_QUEUE_LIMIT: usize = 5;

/// What one Esc press did to the queue state (eve's `MessageQueueEscapeOutcome`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageQueueEscapeOutcome {
    /// A message is staged for steering. The caller sends it to the active session; repeated
    /// presses may select more queued messages.
    Steer,
    /// Empty queue — the caller should cancel the turn.
    Cancel,
}

/// Read-only projection consumed by [`render_message_queue_rows`] (eve's `MessageQueueView`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageQueueView {
    /// Messages waiting for the next turn boundary.
    pub messages: Vec<String>,
    /// Whether the queue is at [`MESSAGE_QUEUE_LIMIT`].
    pub full: bool,
    /// A popped message is awaiting steering admission.
    pub steering: bool,
    /// A cancel key on an empty queue landed; cancellation was requested.
    pub cancelling: bool,
}

/// eve's `MessageQueue`: the queue's state machine.
#[derive(Clone, Debug, Default)]
pub struct MessageQueue {
    messages: Vec<String>,
    steer_message: Option<String>,
    cancel_requested: bool,
}

impl MessageQueue {
    /// An empty queue.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// eve's `size` getter.
    #[must_use]
    pub fn size(&self) -> usize {
        self.messages.len()
    }

    /// eve's `full` getter.
    #[must_use]
    pub fn full(&self) -> bool {
        self.messages.len() >= MESSAGE_QUEUE_LIMIT
    }

    /// eve's `idle` getter: true when nothing is queued, staged, or cancelling.
    #[must_use]
    pub fn idle(&self) -> bool {
        self.messages.is_empty() && self.steer_message.is_none() && !self.cancel_requested
    }

    /// eve's `enqueue`: queues one message; returns `false` (draft stays put) when full.
    pub fn enqueue(&mut self, message: impl Into<String>) -> bool {
        if self.full() {
            return false;
        }
        self.messages.push(message.into());
        true
    }

    /// eve's `handleEscape`.
    ///
    /// Applies one Esc or Ctrl+C press. Pops the oldest queued message into the staged steer
    /// payload while any remain; with an empty queue, requests cancellation immediately.
    pub fn handle_escape(&mut self) -> MessageQueueEscapeOutcome {
        if !self.messages.is_empty() {
            let popped = self.messages.remove(0);
            let existing = self.steer_message.take();
            self.steer_message = Some(join_messages(existing, popped));
            return MessageQueueEscapeOutcome::Steer;
        }
        if self.steer_message.is_some() {
            // Retry an unaccepted steering message before requesting cancellation.
            return MessageQueueEscapeOutcome::Steer;
        }
        self.cancel_requested = true;
        MessageQueueEscapeOutcome::Cancel
    }

    /// eve's `requestCancellation`: marks a direct cancellation request without consuming queued
    /// messages.
    pub fn request_cancellation(&mut self) {
        self.cancel_requested = true;
    }

    /// eve's `beginTurn`: clears per-turn Esc state when a new stream starts rendering.
    pub fn begin_turn(&mut self) {
        self.cancel_requested = false;
    }

    /// eve's `takePrompt`.
    ///
    /// The next prompt to submit after a turn boundary: the staged steer message when one
    /// exists (remaining queued messages stay queued for the steered turn), otherwise the whole
    /// queue coalesced into one message.
    pub fn take_prompt(&mut self) -> Option<String> {
        self.cancel_requested = false;
        if let Some(steer) = self.steer_message.take() {
            return Some(steer);
        }
        self.take_all_messages()
    }

    /// eve's `takeSteering`: takes only a key-selected message for immediate boundary steering.
    pub fn take_steering(&mut self) -> Option<String> {
        self.steer_message.take()
    }

    /// eve's `restoreSteering`: preserves an unaccepted steering message for a later retry.
    pub fn restore_steering(&mut self, message: impl Into<String>) {
        self.steer_message =
            join_optional_messages(Some(message.into()), self.steer_message.take());
    }

    /// eve's `restoreDraft`.
    ///
    /// Everything still held — staged steer payload plus queued messages — coalesced for
    /// restoring into the prompt editor when a turn ends without a clean boundary (interrupt,
    /// transport failure). Clears the queue.
    pub fn restore_draft(&mut self) -> Option<String> {
        self.cancel_requested = false;
        let steer = self.steer_message.take();
        join_optional_messages(steer, self.take_all_messages())
    }

    /// eve's `reset`.
    pub fn reset(&mut self) {
        self.messages.clear();
        self.steer_message = None;
        self.cancel_requested = false;
    }

    /// eve's `view`.
    #[must_use]
    pub fn view(&self) -> MessageQueueView {
        MessageQueueView {
            messages: self.messages.clone(),
            full: self.full(),
            steering: self.steer_message.is_some(),
            cancelling: self.cancel_requested,
        }
    }

    fn take_all_messages(&mut self) -> Option<String> {
        if self.messages.is_empty() {
            return None;
        }
        self.messages.drain(..).fold(None, |existing, message| {
            Some(join_messages(existing, message))
        })
    }
}

fn join_messages(existing: Option<String>, appended: String) -> String {
    match existing {
        None => appended,
        Some(existing) => format!("{existing}\n\n{appended}"),
    }
}

fn join_optional_messages(a: Option<String>, b: Option<String>) -> Option<String> {
    match b {
        None => a,
        Some(b) => Some(join_messages(a, b)),
    }
}

/// Input to [`render_message_queue_rows`] (eve's `MessageQueuePanelRowsInput`).
pub struct MessageQueuePanelRowsInput<'a> {
    /// The queue's read-only projection.
    pub view: MessageQueueView,
    /// The terminal width to clip rows to.
    pub width: usize,
    /// The active theme.
    pub theme: &'a Theme,
    /// True while a turn streams — the only state in which keys steer.
    pub working: bool,
}

/// eve's `renderMessageQueueRows`.
///
/// Paints the pinned queue panel, indented so its marks share the tool column. Queued messages
/// ride a `│` rail under the header (one clipped line each) and the last closes it with `└`. The
/// header carries the Esc affordance — the panel is where steering and cancellation are taught.
#[must_use]
pub fn render_message_queue_rows(input: &MessageQueuePanelRowsInput<'_>) -> Vec<Line<'static>> {
    let MessageQueuePanelRowsInput {
        view,
        width,
        theme,
        working,
    } = input;
    let lead = TOOL_COLUMN_LEAD;

    if view.messages.is_empty() && !view.steering {
        if !*working {
            return Vec::new();
        }
        if view.cancelling {
            let line = Line::from(vec![
                Span::raw(lead),
                theme.yellow(theme.glyph.dot_active),
                Span::raw(" "),
                theme.dim("Cancelling turn… · Ctrl+C to stop waiting, then again to exit"),
            ]);
            return vec![clip_visible(&line, *width)];
        }
        return Vec::new();
    }

    let mut rows = Vec::with_capacity(view.messages.len() + 1);
    let mut header_spans = vec![
        Span::raw(lead),
        theme.gray(theme.glyph.arrow_up),
        Span::raw(" "),
    ];
    header_spans.extend(header_body(view, *working, theme));
    rows.push(clip_visible(&Line::from(header_spans), *width));

    for (index, message) in view.messages.iter().enumerate() {
        let rail = if index == view.messages.len() - 1 {
            theme.glyph.corner
        } else {
            theme.glyph.rule
        };
        let body = first_line(&strip_terminal_controls(message));
        let line = Line::from(vec![
            Span::raw(lead),
            theme.dim(rail),
            Span::raw(" "),
            theme.dim(body),
        ]);
        rows.push(clip_visible(&line, *width));
    }
    rows
}

fn header_body(view: &MessageQueueView, working: bool, theme: &Theme) -> Vec<Span<'static>> {
    let dot = format!(" {} ", theme.glyph.dot);
    let count = format!("{}/{MESSAGE_QUEUE_LIMIT}", view.messages.len());
    if view.steering {
        let remaining = if view.messages.is_empty() {
            String::new()
        } else {
            format!("{dot}{count} still queued")
        };
        return vec![theme.dim(format!(
            "Steering — waiting for the next boundary…{remaining}"
        ))];
    }
    let fullness = if view.full {
        format!("{dot}queue full")
    } else {
        String::new()
    };
    let hint = if working {
        format!("{dot}esc or ctrl+c steers with the next message")
    } else {
        String::new()
    };
    vec![
        theme.bold("Queue"),
        Span::raw(" "),
        theme.dim(format!("{count}{fullness}{hint}")),
    ]
}

fn first_line(text: &str) -> String {
    let first = text.split('\n').next().unwrap_or("");
    first.strip_suffix('\r').unwrap_or(first).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::{CreateThemeOptions, Theme, create_theme};

    /// eve's test theme (`createTheme({ color: false, unicode: true })`): color off, so
    /// assertions can match plain substrings, but Unicode glyphs on, since the rendered rows are
    /// asserted against eve's actual glyphs (`↑`, `└`, `│`), not their ASCII fallbacks.
    fn theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn render(queue: &MessageQueue, working: bool) -> Vec<String> {
        let theme = theme();
        render_message_queue_rows(&MessageQueuePanelRowsInput {
            view: queue.view(),
            width: 80,
            theme: &theme,
            working,
        })
        .iter()
        .map(std::string::ToString::to_string)
        .collect()
    }

    #[test]
    fn queues_up_to_the_limit_and_refuses_further_messages() {
        let mut queue = MessageQueue::new();
        for index in 0..MESSAGE_QUEUE_LIMIT {
            assert!(queue.enqueue(format!("message {index}")));
        }
        assert!(queue.full());
        assert!(!queue.enqueue("one too many"));
        assert_eq!(queue.size(), MESSAGE_QUEUE_LIMIT);
    }

    #[test]
    fn pops_the_oldest_message_into_the_steer_payload_on_esc() {
        let mut queue = MessageQueue::new();
        queue.enqueue("first");
        queue.enqueue("second");

        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Steer);
        let view = queue.view();
        assert!(view.steering);
        assert_eq!(view.messages, vec!["second".to_string()]);
        assert_eq!(queue.take_prompt(), Some("first".to_string()));
        // The remaining message stays queued for the steered turn.
        assert_eq!(queue.view().messages, vec!["second".to_string()]);
    }

    #[test]
    fn coalesces_repeated_esc_pops_into_one_staged_steer_payload() {
        let mut queue = MessageQueue::new();
        queue.enqueue("first");
        queue.enqueue("second");

        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Steer);
        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Steer);
        assert_eq!(queue.take_prompt(), Some("first\n\nsecond".to_string()));
        assert!(queue.idle());
    }

    #[test]
    fn re_reports_steer_while_a_steer_payload_is_staged() {
        let mut queue = MessageQueue::new();
        queue.enqueue("only");
        queue.handle_escape();

        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Steer);
        assert!(!queue.view().cancelling);
    }

    #[test]
    fn cancels_on_the_first_empty_queue_esc() {
        let mut queue = MessageQueue::new();
        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Cancel);
        assert!(queue.view().cancelling);
    }

    #[test]
    fn keeps_repeated_empty_queue_esc_cancellation_idempotent() {
        let mut queue = MessageQueue::new();
        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Cancel);
        assert_eq!(queue.handle_escape(), MessageQueueEscapeOutcome::Cancel);
        assert!(queue.view().cancelling);
    }

    #[test]
    fn requests_direct_cancellation_without_consuming_queued_messages() {
        let mut queue = MessageQueue::new();
        queue.enqueue("follow-up");

        queue.request_cancellation();

        assert!(queue.view().cancelling);
        assert_eq!(queue.take_prompt(), Some("follow-up".to_string()));
    }

    #[test]
    fn drains_the_whole_queue_as_one_coalesced_prompt_at_a_turn_boundary() {
        let mut queue = MessageQueue::new();
        queue.enqueue("first");
        queue.enqueue("second");
        assert_eq!(queue.take_prompt(), Some("first\n\nsecond".to_string()));
        assert_eq!(queue.take_prompt(), None);
    }

    #[test]
    fn restores_staged_and_queued_messages_into_one_draft() {
        let mut queue = MessageQueue::new();
        queue.enqueue("first");
        queue.enqueue("second");
        queue.handle_escape();

        assert_eq!(queue.restore_draft(), Some("first\n\nsecond".to_string()));
        assert!(queue.idle());
    }

    #[test]
    fn clears_per_turn_esc_state_when_a_new_turn_begins() {
        let mut queue = MessageQueue::new();
        queue.handle_escape();
        queue.handle_escape();
        queue.begin_turn();
        assert!(!queue.view().cancelling);
    }

    #[test]
    fn render_renders_nothing_while_idle() {
        assert!(render(&MessageQueue::new(), true).is_empty());
    }

    #[test]
    fn render_renders_one_clipped_line_per_message_under_a_counted_header() {
        let mut queue = MessageQueue::new();
        queue.enqueue("first message\nwith a second line that never shows");
        queue.enqueue("second message");

        let rows = render(&queue, true);
        assert!(rows[0].contains("↑ Queue 2/5"));
        assert!(rows[0].contains("esc or ctrl+c steers with the next message"));
        assert!(rows[1].contains("│ first message"));
        assert!(!rows[1].contains("second line"));
        assert!(rows[2].contains("└ second message"));
    }

    #[test]
    fn render_marks_a_full_queue() {
        let mut queue = MessageQueue::new();
        for _ in 0..MESSAGE_QUEUE_LIMIT {
            queue.enqueue("m");
        }
        assert!(render(&queue, true)[0].contains("queue full"));
    }

    #[test]
    fn render_drops_the_esc_hint_when_no_turn_is_streaming() {
        let mut queue = MessageQueue::new();
        queue.enqueue("waiting");
        assert!(!render(&queue, false)[0].contains("esc"));
    }

    #[test]
    fn render_shows_the_steering_header_while_awaiting_an_execution_boundary() {
        let mut queue = MessageQueue::new();
        queue.enqueue("go north");
        queue.enqueue("go south");
        queue.handle_escape();

        let rows = render(&queue, true);
        assert!(rows[0].contains("Steering — waiting for the next boundary…"));
        assert!(rows[0].contains("1/5 still queued"));
        assert!(rows[1].contains("└ go south"));
    }

    #[test]
    fn render_confirms_cancellation_after_one_empty_queue_esc() {
        let mut queue = MessageQueue::new();
        queue.handle_escape();
        let rows = render(&queue, true);
        assert_eq!(rows.len(), 1);
        assert!(rows[0].contains("Cancelling turn…"));
        assert!(rows[0].contains("Ctrl+C to stop waiting, then again to exit"));
    }
}
