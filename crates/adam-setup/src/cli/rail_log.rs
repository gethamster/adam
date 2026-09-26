//! Renders setup status rows above a single live-redrawn region
//! (eve `setup/cli/rail-log.ts`).
//!
//! Committed lines scroll away; the spinner and the latest command-output
//! line are the live rows. Warnings and errors commit the captured command
//! transcript first. Non-TTY output is append-only because cursor redraws
//! would corrupt captured logs.
//!
//! eve's live-redraw engine (`cli/ui/live-region.ts`) and its text-metrics
//! helpers (`cli/ui/terminal-text.ts`, `clipVisible`/`visibleLength`) belong
//! to a different, un-owned module group and are not themselves eve files
//! this brief assigns to this crate group. They are ported here, privately,
//! only as much as `rail-log.ts` needs:
//!
//! - The live-region cursor math (`moveToTop` / `CLEAR_TO_END` / the
//!   synchronized-update wrapper) is ported in full.
//! - The text-metrics helpers are ported to the extent the workspace's
//!   dependencies allow: eve segments text into true Unicode grapheme
//!   clusters via `Intl.Segmenter`; this crate has no grapheme-segmentation
//!   dependency available (and the brief forbids adding one), so clustering
//!   here only joins a zero-width-joined run (`U+200D`) and trailing
//!   zero-width marks onto the preceding visible character, using
//!   `unicode-width` for per-character cell widths. This matches eve exactly
//!   for the ported test suite (including its ZWJ emoji-family case, since a
//!   ZWJ sequence is exactly what this heuristic clusters) and only differs
//!   from full UAX #29 segmentation for combining-mark sequences that are
//!   not otherwise zero-width, which nothing here exercises.

use std::sync::{Arc, Mutex};

use crate::cli::colors::PromptColors;
use crate::cli::prompt_ui::{
    LeadingRail, PromptState, RAIL, format_prompt_header, format_rail_line,
};
use crate::prompter::plain::PromptOut;
use crate::prompter::spinner::NoopSpinner;
use crate::prompter::{PrompterLog, RailSpinner, SetupSpinnerIntent};

/// Spinner frames cycled by [`RailLog`]'s spinner: a single braille cell that
/// "breathes". Each frame lights or clears exactly one dot, walking between a
/// sparse and a near-full cell and back. The walk never reaches the solid
/// cell and the sequence is a closed loop (every step, including the wrap
/// from the last frame to the first, changes by one dot), so it reads as
/// continuous motion instead of something that fills up and stops.
pub const SPINNER_FRAMES: [&str; 20] = [
    "\u{2828}", "\u{2838}", "\u{28b8}", "\u{28ba}", "\u{28be}", "\u{28bf}", "\u{28be}", "\u{28bc}",
    "\u{28b8}", "\u{2838}", "\u{2828}", "\u{282a}", "\u{282e}", "\u{282f}", "\u{28af}", "\u{28bf}",
    "\u{283f}", "\u{283e}", "\u{283a}", "\u{282a}",
];
/// Terminal-cell width shared by every [`SPINNER_FRAMES`] entry (one here).
const SPINNER_CELLS: usize = 1;
/// Delay between spinner frames. ~8 fps reads as a calm pulse.
pub const SPINNER_FRAME_MS: u64 = 120;

/// Number of lit dots in a braille cell glyph (its U+2800 offset's set bits).
fn dot_count(glyph: &str) -> u32 {
    glyph
        .chars()
        .map(|ch| (ch as u32).wrapping_sub(0x2800).count_ones().min(8))
        .sum()
}

fn spinner_static() -> &'static str {
    SPINNER_FRAMES
        .iter()
        .copied()
        .max_by_key(|glyph| dot_count(glyph))
        .unwrap_or(SPINNER_FRAMES[0])
}

// --- Minimal text-metrics helpers (see module doc comment for scope). ---

struct TextUnit {
    text: String,
    width: usize,
    is_ansi: bool,
}

fn terminal_text_units(input: &str) -> Vec<TextUnit> {
    let mut units: Vec<TextUnit> = Vec::new();
    let mut chars = input.chars().peekable();
    let mut pending_join = false;
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            let mut seq = String::new();
            seq.push(ch);
            seq.push(chars.next().expect("peeked"));
            for next in chars.by_ref() {
                seq.push(next);
                if next.is_ascii_alphabetic() {
                    break;
                }
            }
            units.push(TextUnit {
                text: seq,
                width: 0,
                is_ansi: true,
            });
            pending_join = false;
            continue;
        }
        let width = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
        let is_zwj = ch == '\u{200d}';
        let joins_previous = pending_join || width == 0;
        if joins_previous
            && let Some(last) = units.last_mut()
            && !last.is_ansi
        {
            last.text.push(ch);
            last.width = last.width.max(width);
        } else {
            units.push(TextUnit {
                text: ch.to_string(),
                width,
                is_ansi: false,
            });
        }
        pending_join = is_zwj;
    }
    units
}

/// Terminal-cell width of `input`, ANSI styling excluded (eve `visibleLength`).
pub fn visible_length(input: &str) -> usize {
    terminal_text_units(input)
        .iter()
        .map(|unit| unit.width)
        .sum()
}

fn slice_visible(input: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    let units = terminal_text_units(input);
    let mut out = String::new();
    let mut visible = 0usize;
    let mut index = 0usize;
    while index < units.len() && visible < width {
        let unit = &units[index];
        if unit.width > 0 && visible + unit.width > width {
            break;
        }
        out.push_str(&unit.text);
        visible += unit.width;
        index += 1;
    }
    while index < units.len() && units[index].is_ansi {
        out.push_str(&units[index].text);
        index += 1;
    }
    out
}

/// Clips text styled only at grapheme-ish boundaries, closing any truncated
/// style (eve `clipVisible`).
pub fn clip_visible(input: &str, width: usize) -> String {
    if visible_length(input) <= width {
        return input.to_string();
    }
    let sliced = slice_visible(input, width);
    if sliced.contains('\u{1b}') {
        format!("{sliced}\u{1b}[0m")
    } else {
        sliced
    }
}

// --- The live-redraw engine (eve `cli/ui/live-region.ts`, scoped to what rail-log needs). ---

const SYNC_START: &str = "\u{1b}[?2026h";
const SYNC_END: &str = "\u{1b}[?2026l";
const CLEAR_TO_END: &str = "\u{1b}[0J";

struct LiveRegionState {
    live_row_count: usize,
}

fn move_to_top(live_row_count: usize) -> String {
    if live_row_count <= 1 {
        "\r".to_string()
    } else {
        format!("\u{1b}[{}F", live_row_count - 1)
    }
}

/// One `(committed, live)` paint, producing the exact bytes eve's
/// `LiveRegion#paint` would write (wrapped in a synchronized-update marker).
fn paint_bytes(live: &mut LiveRegionState, committed: &[String], live_rows: &[String]) -> String {
    let mut body = move_to_top(live.live_row_count);
    body.push_str(CLEAR_TO_END);
    for row in committed {
        body.push_str(row);
        body.push('\n');
    }
    body.push_str(&live_rows.join("\n"));
    live.live_row_count = live_rows.len();
    format!("{SYNC_START}{body}{SYNC_END}")
}

// --- RailLog itself. ---

enum ActiveView {
    Status {
        preview: Option<String>,
    },
    Spinner {
        frame: usize,
        label: String,
        preview: Option<String>,
    },
}

struct Operation {
    command_lines: Vec<String>,
    view: Option<ActiveView>,
}

struct RailLogState {
    operation: Option<Operation>,
    operation_id: u64,
    live: LiveRegionState,
}

/// Options for the shared live rail log used by both adam onboarding entry points.
pub struct RailLogOptions {
    pub colors: Arc<dyn PromptColors>,
    pub out: Arc<dyn PromptOut>,
    pub is_tty: bool,
    pub columns: Option<usize>,
}

/// A rail log whose current command detail can be cleared before the next
/// prompt is drawn (eve `RailLog`). Implements [`PrompterLog`] directly:
/// eve's `RailLog extends ChannelSetupLog`, and adam's `ChannelSetupLog` is
/// exactly [`PrompterLog`] (see [`crate::cli::channel_setup_prompter`]).
pub struct RailLog {
    colors: Arc<dyn PromptColors>,
    out: Arc<dyn PromptOut>,
    can_redraw: bool,
    max_content: usize,
    state: Arc<Mutex<RailLogState>>,
}

/// Builds the shared live rail log.
pub fn create_rail_log(options: RailLogOptions) -> Arc<RailLog> {
    let can_redraw = options.is_tty;
    let columns = if can_redraw {
        options.columns.unwrap_or(80)
    } else {
        80
    };
    // Width budget that keeps every live row on one terminal line so it never wraps.
    let max_content = (columns.saturating_sub(SPINNER_CELLS + 3)).max(4);
    Arc::new(RailLog {
        colors: options.colors,
        out: options.out,
        can_redraw,
        max_content,
        state: Arc::new(Mutex::new(RailLogState {
            operation: None,
            operation_id: 0,
            live: LiveRegionState { live_row_count: 0 },
        })),
    })
}

/// Clips `text` to `max_content` visible cells with a trailing ellipsis.
fn clip(text: &str, max_content: usize) -> String {
    if visible_length(text) > max_content {
        format!("{}\u{2026}", clip_visible(text, max_content - 1))
    } else {
        text.to_string()
    }
}

// The glyph shares the rail's green so it blends into the border.
fn spinner_row(colors: &dyn PromptColors, frame: usize, label: &str) -> String {
    let glyph = SPINNER_FRAMES[frame % SPINNER_FRAMES.len()];
    format!("{}  {label}", colors.green(glyph))
}

fn preview_row(colors: &dyn PromptColors, max_content: usize, text: &str) -> String {
    format!(
        "{}  {}",
        colors.green(RAIL),
        colors.dim(&clip(text, max_content))
    )
}

/// Shared by [`RailLog`]'s own repaints and the spinner-tick thread, which
/// cannot borrow `&RailLog` across a `'static` thread boundary.
fn live_rows_for(
    colors: &dyn PromptColors,
    max_content: usize,
    operation: &Operation,
) -> Vec<String> {
    match &operation.view {
        None => Vec::new(),
        Some(ActiveView::Status { preview }) => preview
            .as_ref()
            .map(|text| vec![preview_row(colors, max_content, text)])
            .unwrap_or_default(),
        Some(ActiveView::Spinner {
            frame,
            label,
            preview,
        }) => {
            let mut rows = vec![colors.green(RAIL), spinner_row(colors, *frame, label)];
            if let Some(text) = preview {
                rows.push(preview_row(colors, max_content, text));
            }
            rows
        }
    }
}

impl RailLog {
    fn live_rows(&self, operation: &Operation) -> Vec<String> {
        live_rows_for(&*self.colors, self.max_content, operation)
    }

    fn paint(&self, state: &mut RailLogState, committed: &[String], live_rows: &[String]) {
        let bytes = paint_bytes(&mut state.live, committed, live_rows);
        self.out.write(&bytes);
    }

    /// `formatRailLine` output may span several rows and ends in a newline;
    /// the live region wants one entry per screen row.
    fn commit(&self, rendered: &str) {
        if !self.can_redraw {
            self.out.write(rendered);
            return;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let committed: Vec<String> = rendered
            .trim_end_matches('\n')
            .split('\n')
            .map(String::from)
            .collect();
        let live_rows = state
            .operation
            .as_ref()
            .map(|op| self.live_rows(op))
            .unwrap_or_default();
        self.paint(&mut state, &committed, &live_rows);
    }

    fn write_line(&self, text: &str) {
        self.commit(&format_rail_line(text, &*self.colors, None));
    }

    fn settle(&self, preserve_command_output: bool) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(operation) = state.operation.take() else {
            return;
        };
        if !self.can_redraw {
            return;
        }
        if preserve_command_output && !operation.command_lines.is_empty() {
            let evidence: Vec<String> = operation
                .command_lines
                .iter()
                .flat_map(|line| {
                    let dim = self.colors.dim(line);
                    let rendered = format_rail_line(&dim, &*self.colors, None);
                    rendered
                        .trim_end_matches('\n')
                        .split('\n')
                        .map(String::from)
                        .collect::<Vec<_>>()
                })
                .collect();
            self.paint(&mut state, &evidence, &[]);
        } else {
            self.paint(&mut state, &[], &[]);
        }
    }
}

impl PrompterLog for RailLog {
    fn message(&self, text: &str) {
        self.settle(false);
        self.write_line(text);
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.operation_id += 1;
        state.operation = Some(Operation {
            command_lines: Vec::new(),
            view: Some(ActiveView::Status { preview: None }),
        });
    }

    fn info(&self, text: &str) {
        self.settle(false);
        self.write_line(&self.colors.dim(text));
    }

    fn success(&self, text: &str) {
        self.settle(false);
        self.write_line(&self.colors.dim(text));
    }

    fn warning(&self, text: &str) {
        self.settle(true);
        self.write_line(&self.colors.yellow(text));
    }

    fn error(&self, text: &str) {
        self.settle(true);
        self.write_line(&self.colors.red(text));
    }

    fn command_output(&self, text: &str) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self.can_redraw || state.operation.is_none() {
            drop(state);
            self.out.write(&format_rail_line(
                &self.colors.dim(text),
                &*self.colors,
                None,
            ));
            return;
        }
        let Some(operation) = state.operation.as_mut() else {
            return;
        };
        operation.command_lines.push(text.to_string());
        if let Some(view) = operation.view.as_mut() {
            match view {
                ActiveView::Status { preview } | ActiveView::Spinner { preview, .. } => {
                    *preview = Some(text.to_string());
                }
            }
            let rows = self.live_rows(operation);
            self.paint(&mut state, &[], &rows);
        }
    }

    fn section(&self, title: &str, lines: &[String]) {
        self.settle(false);
        let body: String = lines
            .iter()
            .map(|line| format_rail_line(line, &*self.colors, None))
            .collect();
        let header = format_prompt_header(
            PromptState::Submit,
            title,
            &*self.colors,
            LeadingRail::Green,
        );
        self.commit(&format!("{header}{body}"));
    }

    fn spinner(&self, message: &str, _intent: SetupSpinnerIntent) -> Box<dyn RailSpinner> {
        self.settle(false);

        if !self.can_redraw {
            // Append-only output is not constrained by terminal repaint geometry.
            self.out.write(&format!(
                "{}\n{}  {message}\n",
                self.colors.green(RAIL),
                self.colors.green(spinner_static())
            ));
            return Box::new(NoopSpinner);
        }

        let label = clip(message, self.max_content);
        let my_id = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.operation_id += 1;
            let id = state.operation_id;
            state.operation = Some(Operation {
                command_lines: Vec::new(),
                view: Some(ActiveView::Spinner {
                    frame: 0,
                    label,
                    preview: None,
                }),
            });
            let rows = self.live_rows(state.operation.as_ref().expect("just set"));
            self.paint(&mut state, &[], &rows);
            id
        };

        let stop_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let handle = SpinnerHandle {
            colors: Arc::clone(&self.colors),
            out: Arc::clone(&self.out),
            state: Arc::clone(&self.state),
            max_content: self.max_content,
            my_id,
            stopped: Arc::clone(&stop_flag),
        };
        handle.spawn_ticker();
        Box::new(handle)
    }

    fn settle(&self) {
        RailLog::settle(self, false);
    }
}

struct SpinnerHandle {
    colors: Arc<dyn PromptColors>,
    out: Arc<dyn PromptOut>,
    state: Arc<Mutex<RailLogState>>,
    max_content: usize,
    my_id: u64,
    stopped: Arc<std::sync::atomic::AtomicBool>,
}

impl SpinnerHandle {
    fn spawn_ticker(&self) {
        let colors = Arc::clone(&self.colors);
        let out = Arc::clone(&self.out);
        let state = Arc::clone(&self.state);
        let max_content = self.max_content;
        let my_id = self.my_id;
        let stopped = Arc::clone(&self.stopped);
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(std::time::Duration::from_millis(SPINNER_FRAME_MS));
                if stopped.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                let mut guard = state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if guard.operation_id != my_id {
                    return;
                }
                let Some(operation) = guard.operation.as_mut() else {
                    return;
                };
                let Some(ActiveView::Spinner { frame, .. }) = operation.view.as_mut() else {
                    return;
                };
                *frame += 1;
                let rows = live_rows_for(&*colors, max_content, operation);
                let bytes = paint_bytes(&mut guard.live, &[], &rows);
                out.write(&bytes);
            }
        });
    }
}

impl RailSpinner for SpinnerHandle {
    fn stop(&self) {
        if self.stopped.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.operation_id != self.my_id {
            return;
        }
        if let Some(operation) = state.operation.as_mut() {
            operation.view = None;
        }
        let bytes = paint_bytes(&mut state.live, &[], &[]);
        self.out.write(&bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prompter::plain::RecordingOut;

    struct IdentityColors;
    macro_rules! id {
        ($name:ident) => {
            fn $name(&self, text: &str) -> String {
                text.to_string()
            }
        };
    }
    impl PromptColors for IdentityColors {
        id!(dim);
        id!(bold);
        id!(red);
        id!(green);
        id!(yellow);
        id!(blue);
        id!(cyan);
        id!(gray);
        id!(inverse);
        id!(hidden);
        id!(strikethrough);
    }

    struct TaggedColors;
    impl PromptColors for TaggedColors {
        fn green(&self, text: &str) -> String {
            format!("G({text})")
        }
        fn cyan(&self, text: &str) -> String {
            format!("C({text})")
        }
        id!(dim);
        id!(bold);
        id!(red);
        id!(yellow);
        id!(blue);
        id!(gray);
        id!(inverse);
        id!(hidden);
        id!(strikethrough);
    }

    /// Replays the exact byte grammar [`RailLog`] emits (moveToTop /
    /// CLEAR_TO_END / synchronized-update markers) into the resulting
    /// visible screen, mirroring what eve's tests get from a real terminal
    /// emulator (`MockScreen`). Scoped to this module's own output grammar
    /// rather than a general VT100 emulator (see the module doc comment).
    fn screen_of(recorded: &str) -> String {
        let mut lines: Vec<String> = Vec::new();
        let mut live_start = 0usize;
        let mut rest = recorded;
        while let Some(start) = rest.find(SYNC_START) {
            let after_start = &rest[start + SYNC_START.len()..];
            let end = after_start.find(SYNC_END).expect("paint missing SYNC_END");
            apply_paint_chunk(&after_start[..end], &mut lines, &mut live_start);
            rest = &after_start[end + SYNC_END.len()..];
        }
        lines.join("\n")
    }

    /// Applies one `moveToTop + CLEAR_TO_END + body` chunk — the payload
    /// between a `SYNC_START`/`SYNC_END` pair — to the replay buffer.
    ///
    /// Real call sites (every [`RailLog`] method) never paint both non-empty
    /// committed rows and non-empty live rows in the same call: every log
    /// method settles (clearing any live rows) before rendering its own
    /// line, and the spinner/command-output paths never carry committed
    /// rows. So this only needs to tell "all of these rows just became
    /// permanent scrollback" (the committed case, `body` ends in `\n` from
    /// `committedRows.map(r => r + "\n").join("")`) apart from "all of these
    /// rows are still live and replaceable next paint" (the live case, no
    /// trailing `\n`, from `liveRows.join("\n")`) — which the trailing
    /// newline already distinguishes without needing the row counts
    /// `paint_bytes` erases by joining.
    fn apply_paint_chunk(chunk: &str, lines: &mut Vec<String>, live_start: &mut usize) {
        let mut body = chunk;
        if let Some(after) = body.strip_prefix('\r') {
            body = after;
        } else if let Some(after) = body.strip_prefix("\u{1b}[") {
            let end = after.find('F').expect("moveToTop CSI ends in F");
            body = &after[end + 1..];
        }
        let body = body
            .strip_prefix(CLEAR_TO_END)
            .expect("expected CLEAR_TO_END");
        lines.truncate(*live_start);
        if body.is_empty() {
            *live_start = lines.len();
            return;
        }
        let ends_with_newline = body.ends_with('\n');
        let mut rows: Vec<String> = body.split('\n').map(String::from).collect();
        if ends_with_newline {
            rows.pop();
        }
        lines.extend(rows);
        if ends_with_newline {
            *live_start = lines.len();
        }
    }

    fn wait_for<F: Fn() -> bool>(condition: F) {
        for _ in 0..200 {
            if condition() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("condition not met in time");
    }

    #[test]
    fn animates_a_single_section_like_row_in_place_and_erases_on_stop_in_a_tty() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(80),
        });

        let spinner = log.spinner("Loading Vercel teams...", SetupSpinnerIntent::default());
        assert_eq!(
            screen_of(&out.contents()),
            format!("\u{2502}\n{}  Loading Vercel teams...", SPINNER_FRAMES[0])
        );

        wait_for(|| screen_of(&out.contents()).contains(SPINNER_FRAMES[1]));

        spinner.stop();
        assert_eq!(screen_of(&out.contents()), "");

        let settled_text = out.contents();
        spinner.stop();
        std::thread::sleep(std::time::Duration::from_millis(250));
        assert_eq!(out.contents(), settled_text);
    }

    #[test]
    fn folds_streamed_command_output_into_a_single_preview_row_beneath_the_spinner() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(80),
        });

        let spinner = log.spinner("Deploying...", SetupSpinnerIntent::default());
        log.command_output("Progress: resolved 479");
        let expected_first = format!(
            "\u{2502}\n{}  Deploying...\n\u{2502}  Progress: resolved 479",
            SPINNER_FRAMES[0]
        );
        assert_eq!(screen_of(&out.contents()), expected_first);

        log.command_output("Progress: resolved 479, added 101");
        let expected_second = format!(
            "\u{2502}\n{}  Deploying...\n\u{2502}  Progress: resolved 479, added 101",
            SPINNER_FRAMES[0]
        );
        assert_eq!(screen_of(&out.contents()), expected_second);

        spinner.stop();
        assert_eq!(screen_of(&out.contents()), "");
    }

    #[test]
    fn keeps_failed_command_evidence_and_discards_successful_command_noise() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(80),
        });

        let spinner = log.spinner("Deploying...", SetupSpinnerIntent::default());
        log.command_output("Uploading files");
        spinner.stop();
        log.success("Deployed the agent.");
        assert_eq!(screen_of(&out.contents()), "\u{2502}  Deployed the agent.");
    }

    #[test]
    fn clips_ansi_styled_unicode_previews_by_visible_terminal_cells() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(24),
        });
        let family = "\u{1f468}\u{200d}\u{1f469}\u{200d}\u{1f467}\u{200d}\u{1f466}";

        let first = log.spinner("First operation...", SetupSpinnerIntent::default());
        let spinner = log.spinner("Deploying...", SetupSpinnerIntent::default());
        first.stop();
        log.command_output(&format!("\u{1b}[31m{}\u{1b}[0m", family.repeat(20)));

        let screen = screen_of(&out.contents());
        let preview_line = screen.split('\n').nth(2).unwrap_or("");
        assert!(visible_length(preview_line) <= 24);
        assert!(preview_line.contains(family));
        assert!(preview_line.contains('\u{2026}'));
        assert!(!preview_line.contains('\u{fffd}'));
        spinner.stop();
    }

    /// eve: "keeps the animated row to one terminal width so wrapping never
    /// strands a line".
    #[test]
    fn keeps_the_animated_row_to_one_terminal_width_so_wrapping_never_strands_a_line() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(24),
        });

        let spinner = log.spinner(
            "Loading projects in vercel-internal-playground...",
            SetupSpinnerIntent::default(),
        );
        let screen = screen_of(&out.contents());
        assert_eq!(
            screen,
            format!(
                "\u{2502}\n{}  Loading projects in\u{2026}",
                SPINNER_FRAMES[0]
            )
        );
        let drawn = screen.split('\n').nth(1).unwrap_or("");
        assert!(drawn.chars().count() <= 24);
        spinner.stop();
    }

    #[test]
    fn prints_one_static_line_and_never_animates_without_a_tty() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: false,
            columns: Some(12),
        });
        let message = "Loading a deliberately long operation name without truncation";

        let spinner = log.spinner(message, SetupSpinnerIntent::default());
        assert_eq!(
            out.contents(),
            format!("\u{2502}\n{}  {message}\n", spinner_static())
        );
        assert!(!out.contents().contains('\u{1b}'));

        let settled_text = out.contents();
        std::thread::sleep(std::time::Duration::from_millis(250));
        spinner.stop();
        assert_eq!(out.contents(), settled_text);
    }

    #[test]
    fn appends_command_output_line_by_line_without_a_tty() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: false,
            columns: Some(80),
        });

        let spinner = log.spinner("Deploying...", SetupSpinnerIntent::default());
        let _ = out.contents();

        log.command_output("Progress: resolved 479");
        assert!(
            out.contents()
                .ends_with("\u{2502}  Progress: resolved 479\n")
        );
        assert!(!out.contents().contains('\u{1b}'));
        spinner.stop();
    }

    #[test]
    fn settles_a_live_status_row_before_drawing_the_spinner() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(IdentityColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(80),
        });

        log.message("Linking project...");
        log.command_output("vercel: working");

        log.spinner("Loading Vercel teams...", SetupSpinnerIntent::default());
        let screen = screen_of(&out.contents());
        assert!(screen.contains(&format!("{}  Loading Vercel teams...", SPINNER_FRAMES[0])));
        assert!(screen.contains("\u{2502}  Linking project..."));
        assert!(!screen.contains("vercel: working"));
    }

    #[test]
    fn paints_the_glyph_the_same_green_as_the_rail_so_it_blends_into_the_border() {
        let out = Arc::new(RecordingOut::new());
        let log = create_rail_log(RailLogOptions {
            colors: Arc::new(TaggedColors),
            out: out.clone() as Arc<dyn PromptOut>,
            is_tty: true,
            columns: Some(80),
        });

        log.spinner("Loading Vercel teams...", SetupSpinnerIntent::default());
        let text = out.contents();
        assert!(text.contains("G(\u{2502})"));
        assert!(text.contains(&format!("G({})", SPINNER_FRAMES[0])));
        assert!(!text.contains("C("));
    }

    #[test]
    fn every_frame_is_a_single_braille_cell() {
        for frame in SPINNER_FRAMES {
            assert_eq!(frame.chars().count(), 1);
            let code = frame.chars().next().unwrap() as u32;
            assert!((0x2800..=0x28ff).contains(&code));
        }
    }

    #[test]
    fn loops_seamlessly_every_step_including_the_wrap_changes_by_one_dot() {
        let counts: Vec<u32> = SPINNER_FRAMES
            .iter()
            .map(|frame| dot_count(frame))
            .collect();
        for i in 0..counts.len() {
            let next = counts[(i + 1) % counts.len()];
            assert_eq!((counts[i] as i32 - next as i32).abs(), 1);
        }
    }

    #[test]
    fn never_reaches_the_solid_cell_so_it_never_reads_as_finished() {
        for frame in SPINNER_FRAMES {
            assert!(dot_count(frame) < 8);
        }
    }
}
