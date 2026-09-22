//! Port of eve's `cli/dev/tui/traces/trace-viewer-session.ts`.
//!
//! Owns one open `/traces` viewer: the store poller, the navigation state, and frame
//! production. The terminal renderer wires it to the alt screen and the keyboard; everything
//! else lives here so the renderer stays small and the poll/repaint lifecycle is testable
//! without a TTY.
//!
//! ## Determinism
//!
//! eve reaches for `setInterval`/`setTimeout`/`Date.now()` directly. This module takes
//! [`crate::env::Clock`] and [`crate::env::Sleeper`] instead: the one-second spool poll and the
//! toast-expiry timer both go through the injected [`Sleeper`], and "is this trace live" goes
//! through the injected [`Clock`]. [`crate::env::ManualSleeper`] resolves both instantly, making
//! the scripted scenario tests deterministic.
//!
//! ## `appRoot` is dropped
//!
//! eve's constructor falls back to `createTraceStore({ appRoot })` when no store is supplied.
//! adam-tui has no such fallback — it never depends on `adam-tracing` (see
//! [`crate::trace_store`]'s module docs) — so [`TraceViewerSessionOptions::store`] is required,
//! and `appRoot`, which existed only to feed that fallback, has nothing left to do.
//!
//! ## Interior mutability
//!
//! eve's `TraceViewerSession` is a plain class mutated in place. The poll loop and the
//! fire-and-forget refreshes this module spawns need shared ownership, so state lives behind a
//! `parking_lot::Mutex` inside an `Arc<TraceViewerSession>`, following the same shape as this
//! crate's other background subsystem, [`crate::subagent_pump::SubagentPump`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use adam_client::cancel::CancelSignal;
use parking_lot::Mutex;
use ratatui::text::Line;

use crate::env::{Clock, Sleeper};
use crate::stream_format::TerminalKey;
use crate::terminal_background::RgbColor;
use crate::theme::Theme;
use crate::trace_store::{SharedTraceStore, TraceFuture, TraceStoreEntry};

use super::trace_conversation::conversation_item_line_count;
use super::trace_surfaces::{TraceViewerSurfaces, derive_trace_viewer_surfaces};
use super::trace_view::{
    RenderTraceViewerOptions, conversation_selection_text, panel_selection_text,
    render_trace_viewer,
};
use super::trace_viewer_state::{
    TextSelectionRange, TextSelectionRegion, TraceViewerEffect, TraceViewerKeyEnvironment,
    TraceViewerState, apply_loaded_trace, apply_trace_list, create_trace_viewer_state,
    reduce_trace_viewer_key,
};

const POLL_INTERVAL: Duration = Duration::from_secs(1);
/// A trace whose last span landed this recently renders its window up to "now".
const LIVE_WINDOW_MS: i64 = 3_000;
/// How long the copy confirmation stays in the header.
const TOAST_DURATION: Duration = Duration::from_millis(2_000);

/// What `/traces` should open on (eve's `TraceViewerOpenOptions`; see the module docs for why
/// `appRoot` has no field here).
#[derive(Clone, Debug, Default)]
pub struct TraceViewerOpenOptions {
    /// Current chat session — its trace opens first.
    pub session_id: Option<String>,
    /// Optional trace id (prefix) from `/traces <trace>`.
    pub reference: Option<String>,
}

/// The renderer capability the runner's `/traces` dispatch awaits.
///
/// eve's `TraceViewerRenderer`.
pub trait TraceViewerRenderer: Send + Sync {
    /// Opens the viewer over `store` (eve derives the store from `appRoot`; adam-tui cannot
    /// reach the spool itself, so the runner hands its [`SharedTraceStore`] over) and resolves
    /// once the user closes it.
    fn open(&self, store: SharedTraceStore, options: TraceViewerOpenOptions)
    -> TraceFuture<'_, ()>;
}

/// Constructor options for [`TraceViewerSession`] (eve's `TraceViewerSessionOptions`).
pub struct TraceViewerSessionOptions {
    /// Current chat session — its trace opens first.
    pub session_id: Option<String>,
    /// Optional trace id (prefix) from `/traces <trace>`.
    pub reference: Option<String>,
    /// The active theme.
    pub theme: Theme,
    /// Paints one frame's rows.
    pub paint: Arc<dyn Fn(Vec<Line<'static>>) + Send + Sync>,
    /// Reads the current terminal size.
    pub dimensions: Arc<dyn Fn() -> (usize, usize) + Send + Sync>,
    /// Tracing is disabled via `EVE_TRACES=off` (empty-state copy).
    pub tracing_disabled: bool,
    /// The trace spool.
    pub store: SharedTraceStore,
    /// Receives drag-selected text (wired to the clipboard by the renderer).
    pub copy_text: Option<Arc<dyn Fn(String) + Send + Sync>>,
    /// The terminal's default background from an earlier OSC 11 reply, so a reopened viewer
    /// paints its card surfaces on the first frame instead of waiting for the terminal to
    /// answer the probe again.
    pub terminal_background: Option<RgbColor>,
    /// Wall clock, for judging whether the viewed trace is still "live".
    pub clock: Arc<dyn Clock>,
    /// Timer source for the spool poll and the toast-expiry timer.
    pub sleeper: Arc<dyn Sleeper>,
}

#[derive(Clone, Default)]
struct StoredMetrics {
    timeline_viewport_rows: usize,
    panel_viewport_rows: usize,
    panel_total_rows: usize,
    content_width: usize,
    conversation_line_counts: Vec<usize>,
}

struct SessionInner {
    state: TraceViewerState,
    /// Pending one-time selection preference resolved from `/traces <prefix>`.
    prefer_trace_id: Option<String>,
    /// Pending one-time preference for the current chat session. Trace ids are
    /// provider-generated, so the session's trace is found by reading candidates newest-first
    /// and matching its root conversation ID.
    prefer_session_id: Option<String>,
    toast: Option<String>,
    toast_cancel: Option<CancelSignal>,
    disposed: bool,
    refreshing: bool,
    refresh_again: bool,
    surfaces: Option<TraceViewerSurfaces>,
    metrics: StoredMetrics,
}

/// Owns one open `/traces` viewer (eve's `TraceViewerSession`).
pub struct TraceViewerSession {
    options: TraceViewerSessionOptions,
    inner: Mutex<SessionInner>,
    cancel: CancelSignal,
}

impl TraceViewerSession {
    /// eve's `constructor`.
    #[must_use]
    pub fn new(options: TraceViewerSessionOptions) -> Arc<Self> {
        let mut state = create_trace_viewer_state();
        let mut prefer_session_id = options.session_id.clone();
        if let Some(reference) = &options.reference {
            prefer_session_id = None;
            state.notice = Some(format!("No local trace matches \"{reference}\" yet."));
        }
        let surfaces = match options.terminal_background {
            Some(background) if options.theme.color => {
                Some(derive_trace_viewer_surfaces(background))
            }
            _ => None,
        };
        Arc::new(Self {
            inner: Mutex::new(SessionInner {
                state,
                prefer_trace_id: None,
                prefer_session_id,
                toast: None,
                toast_cancel: None,
                disposed: false,
                refreshing: false,
                refresh_again: false,
                surfaces,
                metrics: StoredMetrics::default(),
            }),
            cancel: CancelSignal::new(),
            options,
        })
    }

    /// Paints the first frame, kicks off an immediate refresh, and starts the one-second spool
    /// poll.
    ///
    /// eve's `start`.
    pub fn start(self: &Arc<Self>) {
        self.repaint();
        let initial = Arc::clone(self);
        tokio::spawn(async move {
            initial.refresh().await;
        });
        let looper = Arc::clone(self);
        tokio::spawn(async move {
            looper.poll_loop().await;
        });
    }

    async fn poll_loop(self: Arc<Self>) {
        loop {
            let sleep = self.options.sleeper.sleep(POLL_INTERVAL);
            let cancel = self.cancel.clone();
            let cancelled: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                cancel.cancelled().await;
            });
            futures::future::select(sleep, cancelled).await;
            if self.cancel.is_cancelled() {
                break;
            }
            // An injected sleeper may resolve instantly; never starve the key reader.
            tokio::task::yield_now().await;
            self.refresh().await;
        }
    }

    /// Feeds one key through the reducer; returns `true` when the viewer should close.
    ///
    /// eve's `handleKey`.
    #[must_use]
    pub fn handle_key(self: &Arc<Self>, key: &TerminalKey) -> bool {
        let (should_close, copy_selection, had_trace, now_has_no_trace) = {
            let mut inner = self.inner.lock();
            if inner.disposed {
                return true;
            }
            // Manual trace switching cancels any pending one-time preference.
            if let TerminalKey::Text { value, .. } = key
                && (value == "[" || value == "]")
            {
                inner.prefer_trace_id = None;
                inner.prefer_session_id = None;
            }
            let had_trace = inner.state.trace.is_some();
            let counts = inner.metrics.conversation_line_counts.clone();
            let environment = TraceViewerKeyEnvironment {
                timeline_viewport_rows: inner.metrics.timeline_viewport_rows,
                panel_viewport_rows: inner.metrics.panel_viewport_rows,
                panel_total_rows: inner.metrics.panel_total_rows,
                content_width: inner.metrics.content_width,
                conversation_line_counts: Some(&counts),
            };
            let state = std::mem::replace(&mut inner.state, create_trace_viewer_state());
            let result = reduce_trace_viewer_key(state, key, &environment);
            inner.state = result.state;
            let should_close = result.effect == Some(TraceViewerEffect::Close);
            let now_has_no_trace = inner.state.trace.is_none();
            (
                should_close,
                result.copy_selection,
                had_trace,
                now_has_no_trace,
            )
        };
        if should_close {
            return true;
        }
        if let Some(selection) = copy_selection {
            self.copy_selection(selection);
        }
        self.repaint();
        // A trace switch cleared the timeline — fetch the newly selected trace immediately
        // instead of leaving a Loading frame up for a full poll.
        if had_trace && now_has_no_trace {
            let session = Arc::clone(self);
            tokio::spawn(async move {
                session.refresh().await;
            });
        }
        false
    }

    /// Applies the terminal's OSC 11 background reply: derives the card surfaces from the
    /// user's own palette and repaints. No-color themes keep the plain rail rendering.
    ///
    /// eve's `setTerminalBackground`.
    pub fn set_terminal_background(&self, background: RgbColor) {
        {
            let mut inner = self.inner.lock();
            if inner.disposed || !self.options.theme.color {
                return;
            }
            inner.surfaces = Some(derive_trace_viewer_surfaces(background));
        }
        self.repaint();
    }

    /// eve's `repaint`.
    pub fn repaint(&self) {
        let rows = {
            let mut inner = self.inner.lock();
            if inner.disposed {
                return;
            }
            let (width, height) = (self.options.dimensions)();
            let active_window_end_ns = active_window_end_ns(&inner, self.options.clock.as_ref());
            let render_options = RenderTraceViewerOptions {
                width,
                height,
                theme: &self.options.theme,
                active_window_end_ns,
                tracing_disabled: self.options.tracing_disabled,
                toast: inner.toast.as_deref(),
                surfaces: inner.surfaces.as_ref(),
            };
            let frame = render_trace_viewer(&inner.state, &render_options);
            let theme = self.options.theme;
            let conversation_line_counts: Vec<usize> = inner
                .state
                .conversation_items
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    conversation_item_line_count(
                        item,
                        frame.content_width,
                        &theme,
                        inner.state.expanded_items.contains(&index),
                    )
                })
                .collect();
            inner.metrics = StoredMetrics {
                timeline_viewport_rows: frame.timeline_viewport_rows,
                panel_viewport_rows: frame.panel_viewport_rows,
                panel_total_rows: frame.panel_total_rows,
                content_width: frame.content_width,
                conversation_line_counts,
            };
            frame.rows
        };
        (self.options.paint)(rows);
    }

    /// eve's `dispose`.
    pub fn dispose(&self) {
        let toast_cancel = {
            let mut inner = self.inner.lock();
            inner.disposed = true;
            inner.toast_cancel.take()
        };
        if let Some(toast_cancel) = toast_cancel {
            toast_cancel.cancel();
        }
        self.cancel.cancel();
    }

    /// Extracts the dragged text, hands it to the clipboard, and confirms with a toast.
    ///
    /// eve's `#copySelection`.
    fn copy_selection(self: &Arc<Self>, selection: TextSelectionRange) {
        let text = {
            let inner = self.inner.lock();
            if selection.region == TextSelectionRegion::Panel {
                let (width, _height) = (self.options.dimensions)();
                panel_selection_text(&inner.state, width, &self.options.theme, &selection)
            } else {
                conversation_selection_text(
                    &inner.state,
                    inner.metrics.content_width,
                    &self.options.theme,
                    &selection,
                    inner.surfaces.as_ref(),
                )
            }
        };
        if text.trim().is_empty() {
            return;
        }
        if let Some(copy_text) = &self.options.copy_text {
            copy_text(text);
        }
        let toast_cancel = CancelSignal::new();
        {
            let mut inner = self.inner.lock();
            inner.toast = Some("Copied to clipboard".to_string());
            if let Some(previous) = inner.toast_cancel.replace(toast_cancel.clone()) {
                previous.cancel();
            }
        }
        let session = Arc::clone(self);
        let waiting = toast_cancel;
        tokio::spawn(async move {
            let sleep = session.options.sleeper.sleep(TOAST_DURATION);
            let cancel = waiting.clone();
            let cancelled: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(async move {
                cancel.cancelled().await;
            });
            futures::future::select(sleep, cancelled).await;
            // Cancelled means either disposed or superseded by a newer toast — either way, this
            // timer is no longer the one that owns clearing the toast.
            if waiting.is_cancelled() {
                return;
            }
            {
                let mut inner = session.inner.lock();
                inner.toast = None;
                inner.toast_cancel = None;
            }
            session.repaint();
        });
    }

    async fn refresh(self: &Arc<Self>) {
        {
            let mut inner = self.inner.lock();
            if inner.disposed {
                return;
            }
            // Coalesce overlapping polls (a slow disk must not queue repaint storms).
            if inner.refreshing {
                inner.refresh_again = true;
                return;
            }
            inner.refreshing = true;
        }
        loop {
            {
                let mut inner = self.inner.lock();
                inner.refresh_again = false;
            }
            self.refresh_once().await;
            let should_continue = {
                let inner = self.inner.lock();
                inner.refresh_again && !inner.disposed
            };
            if !should_continue {
                break;
            }
        }
        let mut inner = self.inner.lock();
        inner.refreshing = false;
    }

    async fn refresh_once(self: &Arc<Self>) {
        let entries = self.options.store.list().await;

        let (mut prefer, reference, prefer_session_id) = {
            let inner = self.inner.lock();
            (
                inner.prefer_trace_id.clone(),
                self.options.reference.clone(),
                inner.prefer_session_id.clone(),
            )
        };
        if prefer.is_none()
            && let Some(reference) = &reference
        {
            prefer = entries
                .iter()
                .find(|entry| entry.trace_id.starts_with(reference.as_str()))
                .map(|entry| entry.trace_id.clone());
        }
        if prefer.is_none()
            && let Some(prefer_session_id) = &prefer_session_id
        {
            prefer = self
                .resolve_session_trace(&entries, prefer_session_id)
                .await;
        }
        if self.is_disposed() {
            return;
        }
        // Stash the resolution: the post-read re-apply must still honor it, and a manual trace
        // switch during the reads clears it via handle_key.
        if let Some(prefer) = &prefer {
            self.inner.lock().prefer_trace_id = Some(prefer.clone());
        }
        let state0 = {
            let inner = self.inner.lock();
            apply_trace_list(inner.state.clone(), entries.clone(), prefer.as_deref())
        };
        let trace_id = entries
            .get(state0.trace_index)
            .map(|entry| entry.trace_id.clone());
        let trace = match &trace_id {
            Some(trace_id) => self.options.store.read(trace_id).await,
            None => None,
        };
        if self.is_disposed() {
            return;
        }
        // Re-apply against the live state so key presses during the disk reads (navigation,
        // expansion, trace switches) survive the poll. A trace switch during the read leaves
        // `trace` unset so the refresh triggered by handle_key fills it in on the next pass.
        let mut inner = self.inner.lock();
        let live_prefer = inner.prefer_trace_id.clone();
        let live_state = std::mem::replace(&mut inner.state, create_trace_viewer_state());
        let mut state = apply_trace_list(live_state, entries.clone(), live_prefer.as_deref());
        if let Some(live_prefer) = &live_prefer
            && entries.get(state.trace_index).map(|entry| &entry.trace_id) == Some(live_prefer)
        {
            inner.prefer_trace_id = None;
            inner.prefer_session_id = None;
            if state
                .notice
                .as_deref()
                .is_some_and(|notice| notice.starts_with("No local trace matches"))
            {
                state.notice = None;
            }
        }
        if entries.get(state.trace_index).map(|entry| &entry.trace_id) == trace_id.as_ref() {
            state = apply_loaded_trace(state, trace);
        }
        inner.state = state;
        drop(inner);
        self.repaint();
    }

    /// Finds the trace holding the session by reading candidates newest-first. Store reads
    /// cache parsed segments, so repeat polls only touch new files.
    ///
    /// eve's `#resolveSessionTrace`.
    async fn resolve_session_trace(
        self: &Arc<Self>,
        entries: &[TraceStoreEntry],
        session_id: &str,
    ) -> Option<String> {
        for entry in entries {
            let trace = self.options.store.read(&entry.trace_id).await;
            if self.is_disposed() {
                return None;
            }
            if trace.is_some_and(|trace| trace.conversation_ids.iter().any(|id| id == session_id)) {
                return Some(entry.trace_id.clone());
            }
        }
        None
    }

    fn is_disposed(&self) -> bool {
        self.inner.lock().disposed
    }
}

fn active_window_end_ns(inner: &SessionInner, clock: &dyn Clock) -> Option<u64> {
    let entry = inner.state.traces.get(inner.state.trace_index)?;
    inner.state.trace.as_ref()?;
    let now_ms = clock.now_ms();
    if now_ms - entry.last_activity_ms > LIVE_WINDOW_MS {
        return None;
    }
    u64::try_from(now_ms).ok().map(|now_ms| now_ms * 1_000_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::{FixedClock, ManualSleeper};
    use crate::theme::{CreateThemeOptions, create_theme};
    use crate::trace_store::{InMemoryTraceStore, LocalTrace, LocalTraceSpan, LocalTraceSpanEvent};
    use std::collections::BTreeMap;
    use std::sync::Mutex as StdMutex;

    fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn span(
        span_id: &str,
        name: &str,
        session_id: &str,
        parent_span_id: Option<&str>,
        attributes: BTreeMap<String, String>,
    ) -> LocalTraceSpan {
        let mut attributes = attributes;
        attributes
            .entry("agent.name".to_string())
            .or_insert_with(|| "tester".to_string());
        attributes
            .entry("gen_ai.conversation.id".to_string())
            .or_insert_with(|| session_id.to_string());
        attributes
            .entry("agent.turn.id".to_string())
            .or_insert_with(|| "turn_0".to_string());
        LocalTraceSpan {
            attributes,
            end_time_ns: 1_000_000,
            events: Vec::<LocalTraceSpanEvent>::new(),
            kind: None,
            name: name.to_string(),
            parent_span_id: parent_span_id.map(str::to_string),
            scope: None,
            span_id: span_id.to_string(),
            start_time_ns: 1_000_000,
            status_code: 0,
            status_message: None,
            trace_id: "unused".to_string(),
        }
    }

    fn trace(
        trace_id: &str,
        spans: Vec<LocalTraceSpan>,
        conversation_ids: Vec<String>,
    ) -> LocalTrace {
        LocalTrace {
            agent_name: None,
            end_time_ns: 1_000_000,
            conversation_id: conversation_ids.first().cloned(),
            conversation_ids,
            spans,
            start_time_ns: 1_000_000,
            trace_id: trace_id.to_string(),
        }
    }

    fn line_text(line: &Line<'_>) -> String {
        line.spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    fn frame_text(rows: &[Line<'static>]) -> String {
        rows.iter().map(line_text).collect::<Vec<_>>().join("\n")
    }

    struct Captured {
        frames: StdMutex<Vec<Vec<Line<'static>>>>,
        copied: StdMutex<Vec<String>>,
    }

    fn session_options(
        store: SharedTraceStore,
        theme: Theme,
        captured: Arc<Captured>,
        session_id: Option<String>,
    ) -> TraceViewerSessionOptions {
        let paint_captured = Arc::clone(&captured);
        let copy_captured = Arc::clone(&captured);
        TraceViewerSessionOptions {
            session_id,
            reference: None,
            theme,
            paint: Arc::new(move |rows| paint_captured.frames.lock().unwrap().push(rows)),
            dimensions: Arc::new(|| (80, 24)),
            tracing_disabled: false,
            store,
            copy_text: Some(Arc::new(move |text| {
                copy_captured.copied.lock().unwrap().push(text)
            })),
            terminal_background: None,
            clock: Arc::new(FixedClock::new(0)),
            sleeper: Arc::new(ManualSleeper),
        }
    }

    #[tokio::test]
    async fn copies_the_dragged_text_and_shows_a_toast() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let turn = span(
            &"a".repeat(16),
            "agent.turn",
            "session-mine",
            None,
            BTreeMap::new(),
        );
        let messages = serde_json::json!([{ "parts": [{ "content": "copy me please", "type": "text" }], "role": "user" }]).to_string();
        let model = span(
            &"b".repeat(16),
            "ai.streamText.doStream",
            "session-mine",
            Some(&turn.span_id),
            attrs(&[
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "reply"),
            ]),
        );
        let delivery = span(
            &"c".repeat(16),
            "agent.channel.delivery",
            "session-mine",
            None,
            attrs(&[(
                "agent.channel.delivery.input",
                r#"{"message":"copy me please"}"#,
            )]),
        );
        let store: SharedTraceStore = Arc::new(InMemoryTraceStore::new(vec![(
            trace(
                &"c".repeat(32),
                vec![turn, delivery, model],
                vec!["session-mine".to_string()],
            ),
            1,
        )]));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let session =
            TraceViewerSession::new(session_options(store, theme, Arc::clone(&captured), None));
        session.refresh().await;

        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        assert!(frame_text(&last).contains("copy me please"));

        // Drag across the user card's text row: press, motion, release.
        let _ = session.handle_key(&TerminalKey::Mouse {
            action: crate::stream_format::MouseAction::Press,
            button: 0,
            x: 1,
            y: 8,
        });
        let _ = session.handle_key(&TerminalKey::Mouse {
            action: crate::stream_format::MouseAction::Press,
            button: 32,
            x: 40,
            y: 8,
        });
        let _ = session.handle_key(&TerminalKey::Mouse {
            action: crate::stream_format::MouseAction::Release,
            button: 0,
            x: 40,
            y: 8,
        });
        assert_eq!(captured.copied.lock().unwrap().len(), 1);
        assert!(captured.copied.lock().unwrap()[0].contains("copy me please"));
        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        assert!(frame_text(&last).contains("Copied to clipboard"));

        // A drag over the open drawer copies drawer text.
        let _ = session.handle_key(&TerminalKey::Enter);
        let _ = session.handle_key(&TerminalKey::Mouse {
            action: crate::stream_format::MouseAction::Press,
            button: 0,
            x: 49,
            y: 5,
        });
        let _ = session.handle_key(&TerminalKey::Mouse {
            action: crate::stream_format::MouseAction::Press,
            button: 32,
            x: 75,
            y: 5,
        });
        let _ = session.handle_key(&TerminalKey::Mouse {
            action: crate::stream_format::MouseAction::Release,
            button: 0,
            x: 75,
            y: 5,
        });
        assert_eq!(captured.copied.lock().unwrap().len(), 2);
        assert!(captured.copied.lock().unwrap()[1].contains("agent.channel.delivery"));
        session.dispose();
    }

    #[tokio::test]
    async fn derives_card_bands_from_the_osc_11_background_reply_and_repaints() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let turn = span(
            &"a".repeat(16),
            "agent.turn",
            "session-mine",
            None,
            BTreeMap::new(),
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"b".repeat(16),
            "ai.streamText.doStream",
            "session-mine",
            Some(&turn.span_id),
            attrs(&[
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "reply"),
            ]),
        );
        let store: SharedTraceStore = Arc::new(InMemoryTraceStore::new(vec![(
            trace(
                &"c".repeat(32),
                vec![turn, model],
                vec!["session-mine".to_string()],
            ),
            1,
        )]));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let session =
            TraceViewerSession::new(session_options(store, theme, Arc::clone(&captured), None));
        session.refresh().await;

        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        assert!(
            !last
                .iter()
                .any(|line| line.spans.iter().any(|span| span.style.bg.is_some()))
        );

        session.set_terminal_background(RgbColor { r: 0, g: 0, b: 0 });
        let surfaced = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        assert!(surfaced.iter().any(|line| {
            line.spans
                .iter()
                .any(|span| span.style.bg == Some(ratatui::style::Color::Rgb(22, 22, 22)))
        }));
        assert!(surfaced.iter().any(|line| {
            line.spans
                .iter()
                .any(|span| span.style.bg == Some(ratatui::style::Color::Rgb(36, 36, 36)))
        }));
        session.dispose();
    }

    #[tokio::test]
    async fn paints_surfaces_from_the_first_frame_with_a_cached_background() {
        let theme = create_theme(CreateThemeOptions {
            color: true,
            unicode: true,
        });
        let turn = span(
            &"a".repeat(16),
            "agent.turn",
            "session-mine",
            None,
            BTreeMap::new(),
        );
        let messages =
            serde_json::json!([{ "parts": [{ "content": "hi", "type": "text" }], "role": "user" }])
                .to_string();
        let model = span(
            &"b".repeat(16),
            "ai.streamText.doStream",
            "session-mine",
            Some(&turn.span_id),
            attrs(&[
                ("gen_ai.input.messages", &messages),
                ("ai.response.text", "reply"),
            ]),
        );
        let store: SharedTraceStore = Arc::new(InMemoryTraceStore::new(vec![(
            trace(
                &"c".repeat(32),
                vec![turn, model],
                vec!["session-mine".to_string()],
            ),
            1,
        )]));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let mut options = session_options(store, theme, Arc::clone(&captured), None);
        options.terminal_background = Some(RgbColor { r: 0, g: 0, b: 0 });
        let session = TraceViewerSession::new(options);
        session.refresh().await;

        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        assert!(last.iter().any(|line| {
            line.spans
                .iter()
                .any(|span| span.style.bg == Some(ratatui::style::Color::Rgb(22, 22, 22)))
        }));
        session.dispose();
    }

    #[tokio::test]
    async fn opens_on_the_trace_containing_the_current_session_not_the_newest() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        // The session lives in the older (less recently active) trace — the newer trace, with
        // no matching conversation id, must not win by recency.
        let newer = trace(
            &"a".repeat(32),
            vec![span(
                &"0".repeat(16),
                "agent.turn",
                "session-other",
                None,
                BTreeMap::new(),
            )],
            vec!["session-other".to_string()],
        );
        let older = trace(
            &"b".repeat(32),
            vec![span(
                &"1".repeat(16),
                "agent.turn",
                "session-mine",
                None,
                BTreeMap::new(),
            )],
            vec!["session-mine".to_string()],
        );
        let store: SharedTraceStore =
            Arc::new(InMemoryTraceStore::new(vec![(newer, 2), (older, 1)]));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let session = TraceViewerSession::new(session_options(
            store,
            theme,
            Arc::clone(&captured),
            Some("session-mine".to_string()),
        ));
        session.refresh().await;
        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        let text = frame_text(&last);
        assert!(text.contains("conversation session-mine"));
        assert!(text.contains("[2/2]"));
        session.dispose();
    }

    #[tokio::test]
    async fn matches_a_subagent_session_to_the_parent_trace_it_recorded_into() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let root = trace(
            &"a".repeat(32),
            vec![span(
                &"0".repeat(16),
                "agent.turn",
                "session-root",
                None,
                BTreeMap::new(),
            )],
            vec!["session-root".to_string(), "session-child".to_string()],
        );
        let other = trace(
            &"b".repeat(32),
            vec![span(
                &"1".repeat(16),
                "agent.turn",
                "session-other",
                None,
                BTreeMap::new(),
            )],
            vec!["session-other".to_string()],
        );
        let store: SharedTraceStore =
            Arc::new(InMemoryTraceStore::new(vec![(root, 2), (other, 1)]));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let session = TraceViewerSession::new(session_options(
            store,
            theme,
            Arc::clone(&captured),
            Some("session-child".to_string()),
        ));
        session.refresh().await;
        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        let text = frame_text(&last);
        assert!(text.contains("conversation session-root"));
        assert!(text.contains("[1/2]"));
        session.dispose();
    }

    #[tokio::test]
    async fn falls_back_to_the_newest_trace_when_the_session_has_no_trace_yet() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let other = trace(
            &"a".repeat(32),
            vec![span(
                &"0".repeat(16),
                "agent.turn",
                "session-other",
                None,
                BTreeMap::new(),
            )],
            vec!["session-other".to_string()],
        );
        let older = trace(
            &"b".repeat(32),
            vec![span(
                &"1".repeat(16),
                "agent.turn",
                "session-older",
                None,
                BTreeMap::new(),
            )],
            vec!["session-older".to_string()],
        );
        let store: SharedTraceStore =
            Arc::new(InMemoryTraceStore::new(vec![(other, 2), (older, 1)]));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let session = TraceViewerSession::new(session_options(
            store,
            theme,
            Arc::clone(&captured),
            Some("session-unseen".to_string()),
        ));
        session.refresh().await;
        let last = { captured.frames.lock().unwrap().last().cloned().unwrap() };
        let text = frame_text(&last);
        assert!(text.contains("conversation session-other"));
        assert!(text.contains("[1/2]"));
        session.dispose();
    }

    #[tokio::test]
    async fn dispose_stops_the_session_from_repainting() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        let store: SharedTraceStore = Arc::new(InMemoryTraceStore::new(Vec::new()));
        let captured = Arc::new(Captured {
            frames: StdMutex::new(Vec::new()),
            copied: StdMutex::new(Vec::new()),
        });
        let session =
            TraceViewerSession::new(session_options(store, theme, Arc::clone(&captured), None));
        session.refresh().await;
        let before = captured.frames.lock().unwrap().len();
        session.dispose();
        assert!(session.handle_key(&TerminalKey::Escape));
        session.repaint();
        assert_eq!(captured.frames.lock().unwrap().len(), before);
    }
}
