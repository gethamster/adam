//! `startCliLiveRow` (`cli/ui/live-row.ts`, `cli/ui/live-row.test.ts`): the transient progress
//! row shown while installing dependencies, falling back to phase logs when repainting is
//! unavailable.
//!
//! Ports, privately and only as much as `live-row.ts` needs, its own slice of
//! `cli/ui/live-region.ts` (the inline scrollback redraw grammar) and `cli/ui/progress-pulse.ts`
//! (the pulse glyph/sequence/duration) -- the same scope-limiting convention
//! `adam_setup::cli::rail_log` uses for its own private slice of `live-region.ts`.
//! `cli/ui/live-region.test.ts` is tracked separately (partially) against that module and is out
//! of scope here. Since this module only ever paints a single logical row (`LiveRegion.update`
//! called with exactly one row, never `flush`'s committed rows), its live-region slice reduces to
//! the fixed sequence `SYNC_START, "\r", CLEAR_TO_END, <row>, SYNC_END` on every paint and
//! `"\r", CLEAR_TO_END` on clear -- eve's general `#moveToTop` always resolves to `"\r"` when the
//! live region never grows past one row.
//!
//! eve drives fake timers synchronously (`vi.useFakeTimers()`); this port drives a real
//! `tokio::time::sleep` loop, tested under `#[tokio::test(start_paused = true)]` with the test
//! module's own `advance` helper (eve's `vi.advanceTimersByTimeAsync`) -- sleeping the target
//! duration rather than calling `tokio::time::advance` directly, since a bare `advance` only
//! performs one poll-then-jump and so can skip intermediate timers due within the jump; sleeping
//! lets the paused clock auto-advance one due timer at a time, the idiom
//! `adam_tui::runner::eve_tests::idle`'s `advance_by` also establishes ("time only moves when
//! every task is idle").
//!
//! `start_cli_live_row` is implemented and fully tested here but not wired into `adam init`'s or
//! `adam build`'s dependency-install output: adopting it as their live UI is a feature decision
//! outside this port's scope.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use adam_tracing::logging::{LogLevel, is_log_level_enabled};
use adam_tui::terminal_text::{offset_at_visible_column, visible_length};

use crate::ui::{Theme, sanitize_for_terminal};

/// The one-cell pulse used while `adam` builds an agent (`cli/ui/progress-pulse.ts`).
const PROGRESS_PULSE_GLYPH: &str = "▪";
/// Lit and unlit steps in the build indicator's one-second loop.
const PROGRESS_PULSE_SEQUENCE: &str = "1111110000111111";
/// Duration of one complete build-indicator pulse.
const PROGRESS_PULSE_DURATION_MS: u64 = 1_000;

const SYNC_START: &str = "\x1b[?2026h";
const SYNC_END: &str = "\x1b[?2026l";
const CLEAR_TO_END: &str = "\x1b[0J";

/// One transient live row (`CliLiveRow`).
#[derive(Clone)]
pub struct LiveRow {
    inner: Arc<Mutex<Inner>>,
}

/// `CliLiveRowOutput`: where a live row paints.
pub trait LiveRowOutput: Send + Sync {
    /// The output's current column count, read fresh on every paint (not cached at
    /// construction), or `None` when unknown.
    fn columns(&self) -> Option<usize>;
    /// Whether animated repainting is available.
    fn is_tty(&self) -> bool;
    fn write(&self, chunk: &str);
}

struct StdoutLiveRowOutput;

impl LiveRowOutput for StdoutLiveRowOutput {
    fn columns(&self) -> Option<usize> {
        None
    }

    fn is_tty(&self) -> bool {
        std::io::IsTerminal::is_terminal(&std::io::stdout())
    }

    fn write(&self, chunk: &str) {
        use std::io::Write;
        print!("{chunk}");
        let _ = std::io::stdout().flush();
    }
}

/// `CliLiveRowOptions`.
#[derive(Default)]
pub struct LiveRowOptions {
    pub output: Option<Arc<dyn LiveRowOutput>>,
    pub pulse_sequence: Option<String>,
    pub animate: Option<bool>,
    pub elapsed: bool,
    pub log_phases: bool,
}

/// eve's synchronous `RangeError` from `validatePulseSequence`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveRowError(String);

impl std::fmt::Display for LiveRowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for LiveRowError {}

struct Inner {
    output: Arc<dyn LiveRowOutput>,
    pulse_bits: Vec<bool>,
    animate: bool,
    elapsed: bool,
    log_phases: bool,
    logger: Arc<dyn Fn(&str) + Send + Sync>,
    theme: Theme,
    pulse_step_index: usize,
    pulse_visible: bool,
    current: Option<(String, String)>,
    painted: bool,
    logged: bool,
    last_logged_message: Option<String>,
    phase_started_at: tokio::time::Instant,
    elapsed_seconds: u64,
    stopped: bool,
    pulse_task: Option<tokio::task::JoinHandle<()>>,
}

/// `validatePulseSequence`.
fn validate_pulse_sequence(sequence: &str) -> Result<(), LiveRowError> {
    if sequence.len() != 8 && sequence.len() != 16 {
        return Err(LiveRowError(
            "Pulse sequence must contain 8 or 16 steps.".to_string(),
        ));
    }
    if sequence.bytes().any(|byte| byte != b'0' && byte != b'1') {
        return Err(LiveRowError(
            "Pulse sequence steps must be \"0\" or \"1\".".to_string(),
        ));
    }
    Ok(())
}

/// `pulseStepDurationMs`.
fn pulse_step_duration_ms(index: usize, step_count: usize) -> u64 {
    let start = (index as f64 * PROGRESS_PULSE_DURATION_MS as f64 / step_count as f64).round();
    let end = ((index + 1) as f64 * PROGRESS_PULSE_DURATION_MS as f64 / step_count as f64).round();
    (end - start) as u64
}

/// `sanitizeProgressText`.
fn sanitize_progress_text(input: &str) -> String {
    sanitize_for_terminal(input)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// `fitProgressText`.
fn fit_progress_text(input: &str, width: usize) -> String {
    if width == 0 {
        return String::new();
    }
    if visible_length(input) <= width {
        return input.to_string();
    }
    if width == 1 {
        return "…".to_string();
    }
    let end = offset_at_visible_column(input, width - 1);
    format!("{}…", &input[..end])
}

/// `renderProgressRow`.
fn render_progress_row(
    glyph: &str,
    message: &str,
    detail: &str,
    columns: Option<usize>,
    theme: &Theme,
) -> String {
    let has_detail = !detail.is_empty();
    let prefix = format!("{glyph} {message}{}", if has_detail { "" } else { "..." });
    let max_width = columns.unwrap_or(80).saturating_sub(1);
    let prefix_width = visible_length(&prefix);
    if prefix_width >= max_width {
        let fitted = fit_progress_text(&prefix, max_width);
        return match fitted.strip_prefix(glyph) {
            Some(rest) => format!("{}{rest}", theme.success(glyph)),
            None => fitted,
        };
    }

    let fitted_detail = if has_detail {
        fit_progress_text(&format!(" {detail}"), max_width - prefix_width)
    } else {
        String::new()
    };
    let styled_detail = if fitted_detail.is_empty() {
        String::new()
    } else {
        theme.muted(&fitted_detail)
    };
    let rest = prefix.strip_prefix(glyph).unwrap_or(prefix.as_str());
    format!("{}{rest}{styled_detail}", theme.success(glyph))
}

fn paint_row(output: &dyn LiveRowOutput, row: &str) {
    output.write(&format!("{SYNC_START}\r{CLEAR_TO_END}{row}{SYNC_END}"));
}

fn clear_row(output: &dyn LiveRowOutput) {
    output.write(&format!("\r{CLEAR_TO_END}"));
}

fn paint(inner: &mut Inner) {
    let Some((message, detail)) = inner.current.clone() else {
        return;
    };
    let glyph = if inner.pulse_visible {
        PROGRESS_PULSE_GLYPH
    } else {
        " "
    };
    let composed_detail = if inner.elapsed {
        let mut parts = Vec::new();
        if !detail.is_empty() {
            parts.push(detail);
        }
        parts.push(format!("{}s", inner.elapsed_seconds));
        parts.join(" · ")
    } else {
        detail
    };
    let row = render_progress_row(
        glyph,
        &message,
        &composed_detail,
        inner.output.columns(),
        &inner.theme,
    );
    paint_row(inner.output.as_ref(), &row);
    inner.painted = true;
}

fn spawn_pulse_loop(inner: Arc<Mutex<Inner>>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let duration_ms = {
                let guard = inner.lock().unwrap();
                if guard.stopped {
                    return;
                }
                pulse_step_duration_ms(guard.pulse_step_index, guard.pulse_bits.len())
            };
            tokio::time::sleep(Duration::from_millis(duration_ms)).await;
            let mut guard = inner.lock().unwrap();
            if guard.stopped {
                return;
            }
            guard.pulse_step_index = (guard.pulse_step_index + 1) % guard.pulse_bits.len();
            let next_pulse_visible = guard.pulse_bits[guard.pulse_step_index];
            let next_elapsed_seconds = tokio::time::Instant::now()
                .saturating_duration_since(guard.phase_started_at)
                .as_secs();
            if next_pulse_visible != guard.pulse_visible
                || (guard.elapsed && next_elapsed_seconds != guard.elapsed_seconds)
            {
                guard.pulse_visible = next_pulse_visible;
                guard.elapsed_seconds = next_elapsed_seconds;
                paint(&mut guard);
            }
        }
    })
}

/// Starts one transient row, falling back to phase logs when repainting is unavailable.
pub fn start_cli_live_row(
    logger: impl Fn(&str) + Send + Sync + 'static,
    options: LiveRowOptions,
) -> Result<LiveRow, LiveRowError> {
    let output: Arc<dyn LiveRowOutput> = options
        .output
        .unwrap_or_else(|| Arc::new(StdoutLiveRowOutput));
    let pulse_sequence = options
        .pulse_sequence
        .unwrap_or_else(|| PROGRESS_PULSE_SEQUENCE.to_string());
    validate_pulse_sequence(&pulse_sequence)?;
    let animate = options.animate.unwrap_or(true)
        && output.is_tty()
        && !is_log_level_enabled(LogLevel::Debug);
    let pulse_bits: Vec<bool> = pulse_sequence.bytes().map(|byte| byte == b'1').collect();
    let pulse_visible = pulse_bits[0];

    let inner = Arc::new(Mutex::new(Inner {
        output,
        pulse_bits,
        animate,
        elapsed: options.elapsed,
        log_phases: options.log_phases,
        logger: Arc::new(logger),
        theme: Theme::detect(),
        pulse_step_index: 0,
        pulse_visible,
        current: None,
        painted: false,
        logged: false,
        last_logged_message: None,
        phase_started_at: tokio::time::Instant::now(),
        elapsed_seconds: 0,
        stopped: false,
        pulse_task: None,
    }));

    Ok(LiveRow { inner })
}

impl LiveRow {
    pub fn update(&self, message: &str, detail: &str) {
        let needs_spawn;
        {
            let mut guard = self.inner.lock().unwrap();
            if guard.stopped {
                return;
            }
            let next_message = sanitize_progress_text(message);
            if guard.current.as_ref().map(|(m, _)| m.as_str()) != Some(next_message.as_str()) {
                guard.phase_started_at = tokio::time::Instant::now();
                guard.elapsed_seconds = 0;
            }
            let next_detail = sanitize_progress_text(detail);
            guard.current = Some((next_message.clone(), next_detail));

            if !guard.animate {
                let should_log = !guard.logged
                    || (guard.log_phases
                        && guard.last_logged_message.as_deref() != Some(next_message.as_str()));
                if should_log {
                    (guard.logger.clone())(&format!("{next_message}..."));
                    guard.logged = true;
                    guard.last_logged_message = Some(next_message);
                }
                return;
            }

            paint(&mut guard);
            needs_spawn = guard.pulse_task.is_none();
        }
        if needs_spawn {
            let handle = spawn_pulse_loop(Arc::clone(&self.inner));
            self.inner.lock().unwrap().pulse_task = Some(handle);
        }
    }

    pub fn stop(&self) {
        let mut guard = self.inner.lock().unwrap();
        if guard.stopped {
            return;
        }
        guard.stopped = true;
        if let Some(handle) = guard.pulse_task.take() {
            handle.abort();
        }
        if guard.painted {
            clear_row(guard.output.as_ref());
        }
    }

    #[cfg(test)]
    fn has_pending_pulse_task(&self) -> bool {
        self.inner.lock().unwrap().pulse_task.is_some()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use super::*;

    /// `EVE_LOG_LEVEL` is process-global; every case that calls [`start_cli_live_row`] reads it
    /// (through [`is_log_level_enabled`]) and one case mutates it, so every case holds this lock
    /// for its full duration (including across `.await`s), hence the async-aware mutex.
    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct MockScreenState {
        columns: usize,
        raw: String,
        chars: Vec<char>,
        cursor: usize,
    }

    impl MockScreenState {
        fn apply(&mut self, chunk: &str) {
            let mut rest = chunk;
            while !rest.is_empty() {
                if let Some(stripped) = rest
                    .strip_prefix("\x1b[?2026h")
                    .or_else(|| rest.strip_prefix("\x1b[?2026l"))
                {
                    rest = stripped;
                    continue;
                }
                if let Some(stripped) = rest.strip_prefix('\r') {
                    self.cursor = 0;
                    rest = stripped;
                    continue;
                }
                if let Some(stripped) = rest.strip_prefix(CLEAR_TO_END) {
                    self.chars.truncate(self.cursor);
                    rest = stripped;
                    continue;
                }
                // Plain text run up to the next escape char (or the end of the chunk); skip the
                // first char itself (it may be multi-byte, e.g. the pulse glyph) when searching.
                let next_escape = rest
                    .char_indices()
                    .skip(1)
                    .find(|&(_, ch)| ch == '\u{1b}')
                    .map_or(rest.len(), |(offset, _)| offset);
                let text = &rest[..next_escape];
                for ch in text.chars() {
                    if self.cursor < self.chars.len() {
                        self.chars[self.cursor] = ch;
                    } else {
                        self.chars.push(ch);
                    }
                    self.cursor += 1;
                }
                rest = &rest[next_escape..];
            }
        }
    }

    /// A small test double for [`LiveRowOutput`], scoped to what `live-row.ts` needs: raw
    /// accumulated bytes, the current single visible line, and a mutable column count read fresh
    /// on every paint. Not a full terminal emulator (unlike eve's `MockScreen`) -- this module
    /// only ever paints the fixed `SYNC_START, "\r", CLEAR_TO_END, <row>, SYNC_END` sequence.
    struct MockLiveRowScreen {
        state: StdMutex<MockScreenState>,
    }

    impl MockLiveRowScreen {
        fn new(columns: usize) -> Self {
            Self {
                state: StdMutex::new(MockScreenState {
                    columns,
                    raw: String::new(),
                    chars: Vec::new(),
                    cursor: 0,
                }),
            }
        }

        fn resize(&self, columns: usize) {
            self.state.lock().unwrap().columns = columns;
        }

        fn snapshot(&self) -> String {
            self.state.lock().unwrap().chars.iter().collect()
        }

        fn raw_output(&self) -> String {
            self.state.lock().unwrap().raw.clone()
        }
    }

    impl LiveRowOutput for MockLiveRowScreen {
        fn columns(&self) -> Option<usize> {
            Some(self.state.lock().unwrap().columns)
        }

        fn is_tty(&self) -> bool {
            true
        }

        fn write(&self, chunk: &str) {
            let mut state = self.state.lock().unwrap();
            state.raw.push_str(chunk);
            state.apply(chunk);
        }
    }

    fn lit(screen: &Arc<MockLiveRowScreen>) -> bool {
        screen
            .snapshot()
            .trim_start()
            .starts_with(PROGRESS_PULSE_GLYPH)
    }

    fn collecting_logger() -> (
        Arc<StdMutex<Vec<String>>>,
        impl Fn(&str) + Send + Sync + 'static,
    ) {
        let lines: Arc<StdMutex<Vec<String>>> = Arc::default();
        let sink = lines.clone();
        (lines, move |message: &str| {
            sink.lock().unwrap().push(message.to_string())
        })
    }

    /// Advances the paused clock by `duration` (eve's `vi.advanceTimersByTimeAsync`). Unlike a
    /// bare `tokio::time::advance`, which performs one poll-then-jump and so only drains timers
    /// that were already due *before* the call, sleeping the same duration lets the paused clock
    /// auto-advance one due timer at a time -- driving every intermediate wakeup along the way --
    /// with a few trailing yields to flush a wakeup landing exactly on the target instant.
    async fn advance(duration: Duration) {
        tokio::time::sleep(duration).await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
    }

    /// "keeps elapsed time moving during quiet installs and resets it between phases"
    #[tokio::test(start_paused = true)]
    async fn keeps_elapsed_time_moving_during_quiet_installs_and_resets_it_between_phases() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (_lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                elapsed: true,
                pulse_sequence: Some("00000000".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Installing dependencies", "pnpm");
        advance(Duration::from_millis(12_000)).await;
        assert_eq!(screen.snapshot(), "  Installing dependencies pnpm · 12s");

        screen.resize(30);
        advance(Duration::from_millis(1_000)).await;
        assert!(visible_length(&screen.snapshot()) < 30);
        assert_eq!(screen.snapshot().split('\n').count(), 1);

        progress.update("Initializing Git", "");
        assert!(screen.snapshot().contains("Initializing Git 0s"));

        progress.stop();
        assert_eq!(screen.snapshot(), "");
        assert!(!progress.has_pending_pulse_task());
    }

    /// "logs each phase once without cursor controls when animation is disabled"
    #[tokio::test(start_paused = true)]
    async fn logs_each_phase_once_without_cursor_controls_when_animation_is_disabled() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                animate: Some(false),
                elapsed: true,
                log_phases: true,
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Creating agent", "");
        progress.update("Installing dependencies", "npm");
        progress.update("Installing dependencies", "npm");
        progress.update("Initializing Git", "");
        advance(Duration::from_millis(5_000)).await;
        progress.stop();

        assert_eq!(
            *lines.lock().unwrap(),
            vec![
                "Creating agent...".to_string(),
                "Installing dependencies...".to_string(),
                "Initializing Git...".to_string(),
            ]
        );
        assert_eq!(screen.raw_output(), "");
        assert!(!progress.has_pending_pulse_task());
    }

    /// "starts each indicator at the first sequence step"
    #[tokio::test(start_paused = true)]
    async fn starts_each_indicator_at_the_first_sequence_step() {
        let _env = ENV_LOCK.lock().await;
        let sequence = "10100000";
        let make_indicator = || {
            let screen = Arc::new(MockLiveRowScreen::new(80));
            let (_lines, logger) = collecting_logger();
            let progress = start_cli_live_row(
                logger,
                LiveRowOptions {
                    output: Some(screen.clone()),
                    pulse_sequence: Some(sequence.to_string()),
                    ..Default::default()
                },
            )
            .unwrap();
            (progress, screen)
        };

        let (first, first_screen) = make_indicator();
        first.update("First", "");
        tokio::task::yield_now().await;
        assert!(lit(&first_screen));

        advance(Duration::from_millis(125)).await;
        assert!(!lit(&first_screen));

        let (second, second_screen) = make_indicator();
        second.update("Second", "");
        tokio::task::yield_now().await;
        assert!(lit(&second_screen));

        advance(Duration::from_millis(125)).await;
        assert!(lit(&first_screen));
        assert!(!lit(&second_screen));

        first.stop();
        second.stop();
        assert!(!first.has_pending_pulse_task());
        assert!(!second.has_pending_pulse_task());
    }

    /// "renders installer detail inline without a second animation"
    #[tokio::test(start_paused = true)]
    async fn renders_installer_detail_inline_without_a_second_animation() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (_lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                pulse_sequence: Some("00000000".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Preparing project", "");
        assert_eq!(screen.snapshot(), "  Preparing project...");

        progress.update("Installing dependencies", "npm install");
        // The detail replaces the row in place -- one screen line, no stranded row.
        assert_eq!(screen.snapshot(), "  Installing dependencies npm install");

        let raw_after_update = screen.raw_output();
        advance(Duration::from_millis(600)).await;
        // A silent pulse sequence never repaints, so nothing more is written.
        assert_eq!(screen.raw_output(), raw_after_update);

        progress.stop();
        assert_eq!(screen.snapshot(), "");
        assert!(!progress.has_pending_pulse_task());
    }

    /// "collapses whitespace before fitting a progress row"
    #[tokio::test(start_paused = true)]
    async fn collapses_whitespace_before_fitting_a_progress_row() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(20));
        let (_lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                pulse_sequence: Some("00000000".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("X\nY", "\u{1b}]0;title\u{7}aa\t\u{1b}[31mbbbbbbb\u{1b}[0m");
        let row = screen.snapshot();
        assert!(row.contains("X Y aa bbbbbbb"), "{row}");
        assert!(!row.contains("title"), "{row}");
        assert!(!row.contains('\n'), "{row}");
        assert!(!row.contains('\t'), "{row}");
        assert!(visible_length(&row) < 20, "{row}");

        progress.stop();
        assert!(!progress.has_pending_pulse_task());
    }

    /// "plays a 16-step sequence over the same one-second loop"
    #[tokio::test(start_paused = true)]
    async fn plays_a_16_step_sequence_over_the_same_one_second_loop() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (_lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                pulse_sequence: Some("1000000010000000".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Preparing project", "");
        assert_eq!(screen.snapshot(), "▪ Preparing project...");

        advance(Duration::from_millis(63)).await;
        assert_eq!(screen.snapshot(), "  Preparing project...");

        advance(Duration::from_millis(437)).await;
        assert_eq!(screen.snapshot(), "▪ Preparing project...");

        progress.stop();
        assert!(!progress.has_pending_pulse_task());
    }

    /// "rejects non-binary sequences outside the 8- or 16-step grids"
    #[tokio::test]
    async fn rejects_non_binary_sequences_outside_the_8_or_16_step_grids() {
        let (_lines, logger) = collecting_logger();
        assert!(
            start_cli_live_row(
                logger,
                LiveRowOptions {
                    pulse_sequence: Some("1000".to_string()),
                    ..Default::default()
                },
            )
            .is_err()
        );
        let (_lines, logger) = collecting_logger();
        assert!(
            start_cli_live_row(
                logger,
                LiveRowOptions {
                    pulse_sequence: Some("10002000".to_string()),
                    ..Default::default()
                },
            )
            .is_err()
        );
    }

    /// "keeps the 00000000 sequence silent"
    #[tokio::test(start_paused = true)]
    async fn keeps_the_00000000_sequence_silent() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (_lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                pulse_sequence: Some("00000000".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Preparing project", "");
        assert_eq!(screen.snapshot(), "  Preparing project...");

        let raw_after_update = screen.raw_output();
        advance(Duration::from_millis(1_000)).await;
        assert_eq!(screen.raw_output(), raw_after_update);

        progress.stop();
        assert!(!progress.has_pending_pulse_task());
    }

    /// "follows an eight-step pulse sequence"
    #[tokio::test(start_paused = true)]
    async fn follows_an_eight_step_pulse_sequence() {
        let _env = ENV_LOCK.lock().await;
        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (_lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                pulse_sequence: Some("10100100".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Preparing project", "");
        assert_eq!(screen.snapshot(), "▪ Preparing project...");

        advance(Duration::from_millis(125)).await;
        assert_eq!(screen.snapshot(), "  Preparing project...");

        advance(Duration::from_millis(125)).await;
        assert_eq!(screen.snapshot(), "▪ Preparing project...");

        advance(Duration::from_millis(125)).await;
        assert_eq!(screen.snapshot(), "  Preparing project...");

        advance(Duration::from_millis(250)).await;
        assert_eq!(screen.snapshot(), "▪ Preparing project...");

        advance(Duration::from_millis(125)).await;
        assert_eq!(screen.snapshot(), "  Preparing project...");

        advance(Duration::from_millis(250)).await;
        assert_eq!(screen.snapshot(), "▪ Preparing project...");

        progress.stop();
        assert!(!progress.has_pending_pulse_task());
    }

    /// "does not animate while debug logging is enabled"
    #[tokio::test(start_paused = true)]
    async fn does_not_animate_while_debug_logging_is_enabled() {
        let _env = ENV_LOCK.lock().await;
        let previous = std::env::var("EVE_LOG_LEVEL").ok();
        // SAFETY: `_env` holds `ENV_LOCK` for the duration of every case touching `EVE_LOG_LEVEL`.
        unsafe { std::env::set_var("EVE_LOG_LEVEL", "debug") };

        let screen = Arc::new(MockLiveRowScreen::new(80));
        let (lines, logger) = collecting_logger();
        let progress = start_cli_live_row(
            logger,
            LiveRowOptions {
                output: Some(screen.clone()),
                pulse_sequence: Some("10101010".to_string()),
                ..Default::default()
            },
        )
        .unwrap();

        progress.update("Preparing project", "");
        progress.update("Creating agent", "");
        advance(Duration::from_millis(1_000)).await;

        assert_eq!(screen.raw_output(), "");
        assert_eq!(
            *lines.lock().unwrap(),
            vec!["Preparing project...".to_string()]
        );
        assert!(!progress.has_pending_pulse_task());

        progress.stop();

        // SAFETY: still holding `ENV_LOCK`.
        unsafe {
            match previous {
                Some(value) => std::env::set_var("EVE_LOG_LEVEL", value),
                None => std::env::remove_var("EVE_LOG_LEVEL"),
            }
        }
    }
}
