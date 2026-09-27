//! The scripted-scenario harness: [`MockScreen`] and [`MockUserInput`].
//!
//! eve's terminal scenarios (`packages/eve/test/tui-client/*`) spawn a real `eve dev`, drive it
//! through a pty, and diff the captured ANSI. adam runs the same scripts in-process: the TUI
//! renders into a [`MockScreen`], which rasterizes every frame into a [`ScreenGrid`], and reads
//! keys from a [`MockUserInput`] built from the same keystroke scripts. Snapshots are taken of
//! the cell grid, so a change in escape-sequence *encoding* never breaks a test while a change
//! in what the user would *see* always does.

use std::sync::Arc;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use parking_lot::Mutex;
use ratatui::text::Line;

use crate::screen::{Screen, ScreenGrid, wrapped_rows};

/// A [`Screen`] that records every frame instead of writing to a terminal.
///
/// `append`ed rows become permanent scrollback; `set_live_region` replaces the pinned bottom
/// region exactly as the real backend's "move up and clear" repaint does. [`MockScreen::grid`]
/// returns scrollback plus the current live region — what the user would be looking at.
#[derive(Clone)]
pub struct MockScreen {
    inner: Arc<Mutex<MockScreenState>>,
}

struct MockScreenState {
    size: (u16, u16),
    scrollback: ScreenGrid,
    live: ScreenGrid,
    frames: Vec<ScreenGrid>,
    checkpoints: Vec<(String, ScreenGrid)>,
    flushes: usize,
    tty: bool,
    saved: Option<(ScreenGrid, ScreenGrid)>,
}

impl std::fmt::Debug for MockScreen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.lock();
        f.debug_struct("MockScreen")
            .field("size", &state.size)
            .field("scrollback_rows", &state.scrollback.height())
            .field("live_rows", &state.live.height())
            .field("frames", &state.frames.len())
            .field("checkpoints", &state.checkpoints.len())
            .finish()
    }
}

impl MockScreen {
    /// A screen `columns` wide and `rows` tall.
    #[must_use]
    pub fn new(columns: u16, rows: u16) -> Self {
        Self {
            inner: Arc::new(Mutex::new(MockScreenState {
                size: (columns, rows),
                scrollback: ScreenGrid::new(columns),
                live: ScreenGrid::new(columns),
                frames: Vec::new(),
                checkpoints: Vec::new(),
                flushes: 0,
                tty: true,
                saved: None,
            })),
        }
    }

    /// eve's default scenario terminal: 80×24.
    #[must_use]
    pub fn default_size() -> Self {
        Self::new(80, 24)
    }

    /// Marks the screen as not attached to a TTY (the `adam dev | cat` path).
    #[must_use]
    pub fn non_tty(self) -> Self {
        self.inner.lock().tty = false;
        self
    }

    /// Changes the reported terminal size, as a resize event would.
    pub fn resize(&self, columns: u16, rows: u16) {
        let mut state = self.inner.lock();
        state.size = (columns, rows);
        state.scrollback.width = columns;
        state.live.width = columns;
    }

    /// Scrollback plus the current live region: the whole visible transcript.
    #[must_use]
    pub fn grid(&self) -> ScreenGrid {
        let state = self.inner.lock();
        let mut grid = state.scrollback.clone();
        grid.rows.extend(state.live.rows.iter().cloned());
        grid
    }

    /// Only the pinned bottom region.
    #[must_use]
    pub fn live_region(&self) -> ScreenGrid {
        self.inner.lock().live.clone()
    }

    /// Only the settled scrollback.
    #[must_use]
    pub fn scrollback(&self) -> ScreenGrid {
        self.inner.lock().scrollback.clone()
    }

    /// The last `rows` rows of the visible transcript — what a `rows`-tall terminal shows.
    #[must_use]
    pub fn viewport(&self) -> ScreenGrid {
        let rows = usize::from(self.inner.lock().size.1.max(1));
        let mut grid = self.grid();
        let skip = grid.rows.len().saturating_sub(rows);
        grid.rows.drain(..skip);
        grid
    }

    /// Records the current screen under `label` (an [`InputEvent::Checkpoint`]).
    pub fn checkpoint(&self, label: impl Into<String>) {
        let grid = self.grid();
        self.inner.lock().checkpoints.push((label.into(), grid));
    }

    /// Every recorded checkpoint, in script order.
    #[must_use]
    pub fn checkpoints(&self) -> Vec<(String, ScreenGrid)> {
        self.inner.lock().checkpoints.clone()
    }

    /// The whole scenario as one snapshot value: each checkpoint's label and screen, then the
    /// final screen. This is what the scripted-scenario tests hand to `insta`.
    ///
    /// The startup card's crate version (`☰eve  v0.1.1`) is replaced with `v<version>`, so a
    /// workspace version bump does not invalidate every scenario snapshot that shows the card.
    #[must_use]
    pub fn transcript_snapshot(&self) -> String {
        let mut out = String::new();
        for (label, grid) in self.checkpoints() {
            out.push_str(&format!("=== {label} ===\n{}\n\n", grid.to_text()));
        }
        out.push_str(&format!("=== final ===\n{}", self.text()));
        out.replace(concat!(" v", env!("CARGO_PKG_VERSION")), " v<version>")
    }

    /// Every frame captured so far (one per `set_live_region` call).
    #[must_use]
    pub fn frames(&self) -> Vec<ScreenGrid> {
        self.inner.lock().frames.clone()
    }

    /// How many times the renderer flushed.
    #[must_use]
    pub fn flush_count(&self) -> usize {
        self.inner.lock().flushes
    }

    /// The visible transcript as plain text — the usual snapshot value.
    #[must_use]
    pub fn text(&self) -> String {
        self.grid().to_text()
    }

    /// The visible transcript with style runs marked — for snapshots that must pin color.
    #[must_use]
    pub fn styled_text(&self) -> String {
        self.grid().to_styled_text()
    }

    /// eve's `MockScreen#snapshot()`: the visible transcript as plain text.
    #[must_use]
    pub fn snapshot(&self) -> String {
        self.text()
    }

    /// Whether the visible transcript currently contains `text`.
    #[must_use]
    pub fn contains(&self, text: &str) -> bool {
        self.text().contains(text)
    }

    /// eve's `MockScreen#waitForText()`, for a synchronously driven scenario: asserts the
    /// transcript already contains `text`, and panics with the screen when it does not.
    ///
    /// adam's scenarios drive the runner step by step rather than racing a real process, so the
    /// wait collapses into an assertion — which reports the same "here is the screen" diagnostic
    /// eve's timeout does, without a timer.
    pub fn expect_text(&self, text: &str) {
        assert!(
            self.contains(text),
            "expected screen text: {text}\n\nScreen:\n{}",
            self.snapshot()
        );
    }

    /// eve's `MockScreen#waitForIdlePrompt()`: the runner has parked at an idle prompt when a
    /// column-0 `❯` row is on screen and no live turn bar is.
    ///
    /// A streaming turn keeps an identical `❯` prompt anchored (Enter inert), so the glyph alone
    /// cannot signal readiness — the bar's absence is the discriminator.
    #[must_use]
    pub fn is_idle_prompt(&self) -> bool {
        let snapshot = self.snapshot();
        let has_prompt = snapshot.lines().any(|line| line.starts_with('❯'));
        let live_turn_bar = snapshot.lines().any(|line| {
            let rest = line
                .strip_prefix("• ")
                .or_else(|| line.strip_prefix("* "))
                .or_else(|| line.strip_prefix("  "));
            rest.is_some_and(|rest| {
                ["Thinking (", "Generating (", "Running ("]
                    .iter()
                    .any(|prefix| rest.starts_with(prefix))
            })
        });
        has_prompt && !live_turn_bar
    }

    /// Asserts the runner has parked at an idle prompt.
    pub fn expect_idle_prompt(&self) {
        assert!(
            self.is_idle_prompt(),
            "expected an idle prompt.\n\nScreen:\n{}",
            self.snapshot()
        );
    }

    /// Drops scrollback, the live region, and the frame log.
    pub fn clear(&self) {
        let mut state = self.inner.lock();
        let width = state.size.0;
        state.scrollback = ScreenGrid::new(width);
        state.live = ScreenGrid::new(width);
        state.frames.clear();
        state.checkpoints.clear();
        state.flushes = 0;
    }
}

impl Screen for MockScreen {
    fn size(&self) -> (u16, u16) {
        self.inner.lock().size
    }

    fn set_size(&mut self, size: (u16, u16)) {
        MockScreen::resize(self, size.0, size.1);
    }

    fn append(&mut self, lines: &[Line<'static>]) -> std::io::Result<()> {
        let mut state = self.inner.lock();
        state.live.rows.clear();
        for line in lines {
            state.scrollback.push_line(line);
        }
        Ok(())
    }

    fn set_live_region(&mut self, lines: &[Line<'static>]) -> std::io::Result<()> {
        let mut state = self.inner.lock();
        let width = state.size.0;
        // Assert the renderer's own row accounting agrees with the rasterizer: a mismatch is
        // exactly the bug that leaves stale rows on a real terminal.
        let expected: usize = lines
            .iter()
            .map(|line| wrapped_rows(line, usize::from(width.max(1))))
            .sum();
        let mut live = ScreenGrid::new(width);
        live.push_lines(lines);
        debug_assert_eq!(
            live.height(),
            expected,
            "live-region row accounting disagrees with the rasterizer"
        );
        state.live = live;
        let mut frame = state.scrollback.clone();
        frame.rows.extend(state.live.rows.iter().cloned());
        state.frames.push(frame);
        Ok(())
    }

    fn clear_all(&mut self) -> std::io::Result<()> {
        let mut state = self.inner.lock();
        let width = state.size.0;
        state.scrollback = ScreenGrid::new(width);
        state.live = ScreenGrid::new(width);
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.lock().flushes += 1;
        Ok(())
    }

    fn is_tty(&self) -> bool {
        self.inner.lock().tty
    }

    fn enter_alt_screen(
        &mut self,
        options: crate::screen::AltScreenOptions,
    ) -> std::io::Result<()> {
        let _ = options;
        let mut state = self.inner.lock();
        let width = state.size.0;
        let scrollback = std::mem::replace(&mut state.scrollback, ScreenGrid::new(width));
        let live = std::mem::replace(&mut state.live, ScreenGrid::new(width));
        state.saved = Some((scrollback, live));
        Ok(())
    }

    fn leave_alt_screen(&mut self) -> std::io::Result<()> {
        let mut state = self.inner.lock();
        if let Some((scrollback, live)) = state.saved.take() {
            state.scrollback = scrollback;
            state.live = live;
        }
        Ok(())
    }
}

/// One scripted input event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputEvent {
    /// A key press.
    Key(KeyEvent),
    /// A bracketed paste of `text`.
    Paste(String),
    /// A terminal resize to `(columns, rows)`.
    Resize(u16, u16),
    /// An OSC reply arriving on stdin (e.g. the OSC 11 background probe).
    OscReply(String),
    /// Not an input at all: a marker telling the runner to record the screen under `label`.
    ///
    /// eve's scenarios call `waitForText(...)` at each interesting moment because they race a
    /// real process. adam's run deterministically, so the same moments are marked in the script
    /// and the screen at each one is captured for the snapshot — which pins the *whole* frame
    /// rather than the one substring eve could afford to wait for.
    Checkpoint(String),
}

/// A scripted key source.
///
/// Scenarios are written the way eve writes them — as strings with `<Key>` escapes — so the
/// adam scenario reads like its eve original:
///
/// ```
/// # use adam_tui::MockUserInput;
/// let input = MockUserInput::script("hello<Enter><C-c>");
/// assert_eq!(input.len(), 7);
/// ```
#[derive(Clone, Debug, Default)]
pub struct MockUserInput {
    events: std::collections::VecDeque<InputEvent>,
}

impl MockUserInput {
    /// An empty script.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Parses one scenario script.
    ///
    /// Literal characters are key presses. `<Name>` names a special key: `Enter`, `Tab`,
    /// `BackTab`, `Esc`, `Backspace`, `Delete`, `Up`, `Down`, `Left`, `Right`, `Home`, `End`,
    /// `PageUp`, `PageDown`, `Space`. `<C-x>` is Ctrl+x, `<M-x>` is Alt+x, `<S-Tab>` is
    /// Shift+Tab. `<Paste:text>` is a bracketed paste. `<Resize:80x24>` is a resize. An
    /// unrecognized `<…>` is taken literally.
    #[must_use]
    pub fn script(script: &str) -> Self {
        let mut input = Self::new();
        let chars: Vec<char> = script.chars().collect();
        let mut index = 0usize;
        while index < chars.len() {
            if chars[index] == '<'
                && let Some(close) = chars[index..].iter().position(|c| *c == '>')
            {
                let token: String = chars[index + 1..index + close].iter().collect();
                if let Some(event) = parse_token(&token) {
                    input.events.push_back(event);
                    index += close + 1;
                    continue;
                }
            }
            input.events.push_back(InputEvent::Key(KeyEvent::new(
                KeyCode::Char(chars[index]),
                KeyModifiers::NONE,
            )));
            index += 1;
        }
        input
    }

    /// Appends one event.
    pub fn push(&mut self, event: InputEvent) {
        self.events.push_back(event);
    }

    /// Appends a key press.
    pub fn push_key(&mut self, code: KeyCode, modifiers: KeyModifiers) {
        self.events
            .push_back(InputEvent::Key(KeyEvent::new(code, modifiers)));
    }

    /// eve's `MockUserInput#type()`: types `text` one character at a time.
    pub fn type_text(&mut self, text: &str) {
        for character in text.chars() {
            self.push_key(KeyCode::Char(character), KeyModifiers::NONE);
        }
    }

    /// eve's `MockUserInput#enter()`.
    pub fn enter(&mut self) {
        self.push_key(KeyCode::Enter, KeyModifiers::NONE);
    }

    /// Shift+Enter: inserts a newline instead of submitting.
    pub fn shift_enter(&mut self) {
        self.push_key(KeyCode::Enter, KeyModifiers::SHIFT);
    }

    /// eve's `MockUserInput#backspace()`.
    pub fn backspace(&mut self) {
        self.push_key(KeyCode::Backspace, KeyModifiers::NONE);
    }

    /// eve's `MockUserInput#up()`.
    pub fn up(&mut self) {
        self.push_key(KeyCode::Up, KeyModifiers::NONE);
    }

    /// eve's `MockUserInput#down()`.
    pub fn down(&mut self) {
        self.push_key(KeyCode::Down, KeyModifiers::NONE);
    }

    /// eve's `MockUserInput#left()`.
    pub fn left(&mut self) {
        self.push_key(KeyCode::Left, KeyModifiers::NONE);
    }

    /// eve's `MockUserInput#right()`.
    pub fn right(&mut self) {
        self.push_key(KeyCode::Right, KeyModifiers::NONE);
    }

    /// Tab, which accepts the typeahead completion.
    pub fn tab(&mut self) {
        self.push_key(KeyCode::Tab, KeyModifiers::NONE);
    }

    /// Esc, which cancels a panel or steers a running turn.
    pub fn escape(&mut self) {
        self.push_key(KeyCode::Esc, KeyModifiers::NONE);
    }

    /// eve's `MockUserInput#ctrlC()`.
    pub fn ctrl_c(&mut self) {
        self.push_key(KeyCode::Char('c'), KeyModifiers::CONTROL);
    }

    /// eve's `MockUserInput#ctrlN()`.
    pub fn ctrl_n(&mut self) {
        self.push_key(KeyCode::Char('n'), KeyModifiers::CONTROL);
    }

    /// eve's `MockUserInput#ctrlP()`.
    pub fn ctrl_p(&mut self) {
        self.push_key(KeyCode::Char('p'), KeyModifiers::CONTROL);
    }

    /// Ctrl+L, which cycles the captured-log display mode.
    pub fn ctrl_l(&mut self) {
        self.push_key(KeyCode::Char('l'), KeyModifiers::CONTROL);
    }

    /// A bracketed paste of `text`.
    pub fn paste(&mut self, text: &str) {
        self.push(InputEvent::Paste(text.to_string()));
    }

    /// A terminal resize.
    pub fn resize(&mut self, columns: u16, rows: u16) {
        self.push(InputEvent::Resize(columns, rows));
    }

    /// Marks this point in the script so the screen is captured for the snapshot.
    pub fn checkpoint(&mut self, label: impl Into<String>) {
        self.push(InputEvent::Checkpoint(label.into()));
    }

    /// Appends every event of `other`.
    pub fn extend(&mut self, other: Self) {
        self.events.extend(other.events);
    }

    /// Takes the next event, or `None` when the script is exhausted.
    pub fn next_event(&mut self) -> Option<InputEvent> {
        self.events.pop_front()
    }

    /// How many events remain.
    #[must_use]
    pub fn len(&self) -> usize {
        self.events.len()
    }

    /// Whether the script is exhausted.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.events.is_empty()
    }

    /// Every remaining event, in order.
    #[must_use]
    pub fn remaining(&self) -> Vec<InputEvent> {
        self.events.iter().cloned().collect()
    }
}

impl Iterator for MockUserInput {
    type Item = InputEvent;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_event()
    }
}

fn parse_token(token: &str) -> Option<InputEvent> {
    if let Some(text) = token.strip_prefix("Paste:") {
        return Some(InputEvent::Paste(text.to_string()));
    }
    if let Some(reply) = token.strip_prefix("Osc:") {
        return Some(InputEvent::OscReply(reply.to_string()));
    }
    if let Some(label) = token.strip_prefix("Mark:") {
        return Some(InputEvent::Checkpoint(label.to_string()));
    }
    if let Some(size) = token.strip_prefix("Resize:") {
        let (columns, rows) = size.split_once('x')?;
        return Some(InputEvent::Resize(
            columns.parse().ok()?,
            rows.parse().ok()?,
        ));
    }
    if let Some(rest) = token.strip_prefix("C-") {
        let code = named_key(rest).unwrap_or(KeyCode::Char(rest.chars().next()?));
        return Some(InputEvent::Key(KeyEvent::new(code, KeyModifiers::CONTROL)));
    }
    if let Some(rest) = token.strip_prefix("M-") {
        let code = named_key(rest).unwrap_or(KeyCode::Char(rest.chars().next()?));
        return Some(InputEvent::Key(KeyEvent::new(code, KeyModifiers::ALT)));
    }
    if let Some(rest) = token.strip_prefix("S-") {
        let code = named_key(rest).unwrap_or(KeyCode::Char(rest.chars().next()?));
        return Some(InputEvent::Key(KeyEvent::new(code, KeyModifiers::SHIFT)));
    }
    named_key(token).map(|code| InputEvent::Key(KeyEvent::new(code, KeyModifiers::NONE)))
}

fn named_key(name: &str) -> Option<KeyCode> {
    Some(match name {
        "Enter" | "CR" => KeyCode::Enter,
        "Tab" => KeyCode::Tab,
        "BackTab" => KeyCode::BackTab,
        "Esc" => KeyCode::Esc,
        "Backspace" | "BS" => KeyCode::Backspace,
        "Delete" | "Del" => KeyCode::Delete,
        "Up" => KeyCode::Up,
        "Down" => KeyCode::Down,
        "Left" => KeyCode::Left,
        "Right" => KeyCode::Right,
        "Home" => KeyCode::Home,
        "End" => KeyCode::End,
        "PageUp" => KeyCode::PageUp,
        "PageDown" => KeyCode::PageDown,
        "Space" => KeyCode::Char(' '),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_region_is_replaced_not_appended() {
        let mut screen = MockScreen::new(20, 6);
        screen.append(&[Line::from("settled")]).expect("append");
        screen
            .set_live_region(&[Line::from("❯ dra")])
            .expect("live");
        screen
            .set_live_region(&[Line::from("❯ draft")])
            .expect("live");
        assert_eq!(screen.text(), "settled\n❯ draft");
        assert_eq!(screen.frames().len(), 2);
        assert_eq!(screen.scrollback().to_text(), "settled");
    }

    #[test]
    fn appending_clears_the_live_region_first() {
        let mut screen = MockScreen::new(20, 6);
        screen.set_live_region(&[Line::from("❯ x")]).expect("live");
        screen.append(&[Line::from("▲ hi")]).expect("append");
        assert_eq!(screen.text(), "▲ hi");
    }

    #[test]
    fn viewport_keeps_only_the_last_rows() {
        let mut screen = MockScreen::new(10, 2);
        screen
            .append(&[Line::from("a"), Line::from("b"), Line::from("c")])
            .expect("append");
        assert_eq!(screen.viewport().to_text(), "b\nc");
    }

    #[test]
    fn scripts_parse_literals_and_named_keys() {
        let input = MockUserInput::script("hi<Enter>");
        assert_eq!(
            input.remaining(),
            vec![
                InputEvent::Key(KeyEvent::new(KeyCode::Char('h'), KeyModifiers::NONE)),
                InputEvent::Key(KeyEvent::new(KeyCode::Char('i'), KeyModifiers::NONE)),
                InputEvent::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            ]
        );
    }

    #[test]
    fn scripts_parse_modifiers_pastes_and_resizes() {
        let input = MockUserInput::script("<C-c><M-b><S-Tab><Paste:a b><Resize:100x30>");
        assert_eq!(
            input.remaining(),
            vec![
                InputEvent::Key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
                InputEvent::Key(KeyEvent::new(KeyCode::Char('b'), KeyModifiers::ALT)),
                InputEvent::Key(KeyEvent::new(KeyCode::Tab, KeyModifiers::SHIFT)),
                InputEvent::Paste("a b".into()),
                InputEvent::Resize(100, 30),
            ]
        );
    }

    #[test]
    fn unknown_angle_tokens_stay_literal() {
        let input = MockUserInput::script("<b>");
        assert_eq!(input.len(), 3);
    }

    /// eve `cli/ui/live-region.test.ts`: "repaints the live region in place".
    #[test]
    fn repaints_the_live_region_in_place() {
        let mut screen = MockScreen::new(40, 10);
        screen
            .set_live_region(&[Line::from("one"), Line::from("two")])
            .expect("live");
        screen
            .set_live_region(&[Line::from("uno"), Line::from("dos")])
            .expect("live");
        assert_eq!(screen.snapshot(), "uno\ndos");
    }

    /// eve `cli/ui/live-region.test.ts`: "commits rows above the live region and keeps them on
    /// repaint". eve's `LiveRegion#flush` commits and repaints in one call; adam's `Screen` seam
    /// splits that into `append` (which clears the live region, eve's own invariant per
    /// `appending_clears_the_live_region_first`) followed by `set_live_region` restoring it.
    #[test]
    fn commits_rows_above_the_live_region_and_keeps_them_on_repaint() {
        let mut screen = MockScreen::new(40, 10);
        screen
            .set_live_region(&[Line::from("footer")])
            .expect("live");
        screen
            .append(&[Line::from("committed line")])
            .expect("append");
        screen
            .set_live_region(&[Line::from("footer")])
            .expect("live");
        screen
            .set_live_region(&[Line::from("footer 2")])
            .expect("live");
        assert_eq!(screen.snapshot(), "committed line\nfooter 2");
    }

    /// eve `cli/ui/live-region.test.ts`: "grows and shrinks the live region without leaving
    /// artifacts".
    #[test]
    fn grows_and_shrinks_the_live_region_without_leaving_artifacts() {
        let mut screen = MockScreen::new(40, 10);
        screen
            .set_live_region(&[Line::from("a"), Line::from("b"), Line::from("c")])
            .expect("live");
        screen.set_live_region(&[Line::from("a")]).expect("live");
        assert_eq!(screen.snapshot(), "a");
    }

    /// eve `cli/ui/live-region.test.ts`: "clears the live region entirely".
    #[test]
    fn clears_the_live_region_entirely() {
        let mut screen = MockScreen::new(40, 10);
        screen
            .set_live_region(&[Line::from("x"), Line::from("y")])
            .expect("live");
        screen.set_live_region(&[]).expect("live");
        assert_eq!(screen.snapshot(), "");
    }
}
