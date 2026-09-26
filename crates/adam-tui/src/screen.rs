//! The screen seam every renderer writes through.
//!
//! eve's `TerminalRenderer` writes ANSI directly to `process.stdout`: it appends settled
//! transcript rows to the scrollback and repaints a "live region" pinned at the bottom (the
//! prompt, the activity line, any open panel) by moving the cursor up and clearing to the end of
//! the screen. adam keeps that exact two-part model but puts it behind this trait so the real
//! `crossterm` backend and the test [`crate::MockScreen`] are interchangeable.
//!
//! Content is [`ratatui::text::Line`]s, so styling is structured rather than pre-serialized
//! escape text; the crossterm backend turns each [`Line`] into SGR sequences, and `MockScreen`
//! rasterizes them into a [`ScreenGrid`] the scenario tests snapshot.

use std::io::Write;

use ratatui::style::Style;
use ratatui::text::Line;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

/// One rendered terminal cell.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cell {
    /// The grapheme cluster occupying the cell. Empty for the trailing half of a wide glyph.
    pub symbol: String,
    /// The style in force at the cell.
    pub style: Style,
}

impl Default for Cell {
    fn default() -> Self {
        Self {
            symbol: " ".to_string(),
            style: Style::default(),
        }
    }
}

impl Cell {
    /// Whether the cell is an unstyled blank.
    #[must_use]
    pub fn is_blank(&self) -> bool {
        (self.symbol == " " || self.symbol.is_empty()) && self.style == Style::default()
    }
}

/// A rasterized rectangle of cells: what a terminal would actually be showing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScreenGrid {
    /// The width every row is padded to.
    pub width: u16,
    /// The rows, top to bottom.
    pub rows: Vec<Vec<Cell>>,
}

impl ScreenGrid {
    /// An empty grid `width` columns wide.
    #[must_use]
    pub fn new(width: u16) -> Self {
        Self {
            width,
            rows: Vec::new(),
        }
    }

    /// The number of rows.
    #[must_use]
    pub fn height(&self) -> usize {
        self.rows.len()
    }

    /// Rasterizes one [`Line`] into rows, hard-wrapping at [`Self::width`] exactly as a terminal
    /// with autowrap does, and appends them.
    pub fn push_line(&mut self, line: &Line<'_>) {
        let width = usize::from(self.width.max(1));
        let mut row: Vec<Cell> = Vec::new();
        let flush = |row: &mut Vec<Cell>, rows: &mut Vec<Vec<Cell>>| {
            let mut finished = std::mem::take(row);
            finished.resize(width, Cell::default());
            rows.push(finished);
        };
        for span in &line.spans {
            let style = line.style.patch(span.style);
            for grapheme in span.content.as_ref().graphemes(true) {
                if grapheme == "\n" {
                    flush(&mut row, &mut self.rows);
                    continue;
                }
                let cells = UnicodeWidthStr::width(grapheme).max(1);
                if row.len() + cells > width {
                    flush(&mut row, &mut self.rows);
                }
                row.push(Cell {
                    symbol: grapheme.to_string(),
                    style,
                });
                for _ in 1..cells {
                    row.push(Cell {
                        symbol: String::new(),
                        style,
                    });
                }
            }
        }
        flush(&mut row, &mut self.rows);
    }

    /// Appends every line in `lines`.
    pub fn push_lines(&mut self, lines: &[Line<'_>]) {
        for line in lines {
            self.push_line(line);
        }
    }

    /// Drops the last `count` rows (the renderer's "move up and clear" repaint).
    pub fn truncate_from_end(&mut self, count: usize) {
        let keep = self.rows.len().saturating_sub(count);
        self.rows.truncate(keep);
    }

    /// The grid as plain text, one row per line, with trailing blanks trimmed. This is what the
    /// scripted scenario snapshots assert on.
    #[must_use]
    pub fn to_text(&self) -> String {
        self.rows
            .iter()
            .map(|row| {
                let text: String = row.iter().map(|cell| cell.symbol.as_str()).collect();
                text.trim_end().to_string()
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The grid as text plus a parallel style map, for snapshots that must pin color as well as
    /// content. Each style run is rendered as `«style»text`.
    #[must_use]
    pub fn to_styled_text(&self) -> String {
        let mut out = String::new();
        for (index, row) in self.rows.iter().enumerate() {
            if index > 0 {
                out.push('\n');
            }
            let trimmed_len = row
                .iter()
                .rposition(|cell| !cell.is_blank())
                .map_or(0, |position| position + 1);
            let mut current: Option<Style> = None;
            for cell in &row[..trimmed_len] {
                if current != Some(cell.style) {
                    out.push_str(&format!("«{}»", style_name(cell.style)));
                    current = Some(cell.style);
                }
                out.push_str(&cell.symbol);
            }
        }
        out
    }
}

/// A compact, stable spelling of a [`Style`] for snapshots.
#[must_use]
pub fn style_name(style: Style) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(fg) = style.fg {
        parts.push(format!("{fg:?}").to_lowercase());
    }
    if let Some(bg) = style.bg {
        parts.push(format!("on-{bg:?}").to_lowercase());
    }
    for (modifier, name) in [
        (ratatui::style::Modifier::BOLD, "bold"),
        (ratatui::style::Modifier::DIM, "dim"),
        (ratatui::style::Modifier::ITALIC, "italic"),
        (ratatui::style::Modifier::UNDERLINED, "underline"),
        (ratatui::style::Modifier::REVERSED, "inverse"),
    ] {
        if style.add_modifier.contains(modifier) {
            parts.push(name.to_string());
        }
    }
    if parts.is_empty() {
        "-".to_string()
    } else {
        parts.join("+")
    }
}

/// The two-part surface a renderer paints onto.
///
/// Settled transcript rows are *appended* (they scroll away and are never repainted); the live
/// region is *replaced* on every frame.
pub trait Screen {
    /// The terminal size as `(columns, rows)`.
    fn size(&self) -> (u16, u16);

    /// Records a new terminal size (`(columns, rows)`) reported by a resize event. The default
    /// ignores it, for surfaces whose size is fixed.
    fn set_size(&mut self, size: (u16, u16)) {
        let _ = size;
    }

    /// Appends settled rows above the live region. They become scrollback.
    fn append(&mut self, lines: &[Line<'static>]) -> std::io::Result<()>;

    /// Replaces the pinned bottom region with `lines`. Passing an empty slice clears it.
    fn set_live_region(&mut self, lines: &[Line<'static>]) -> std::io::Result<()>;

    /// Clears the whole visible transcript and, where supported, the terminal's own scrollback
    /// (eve's `LiveRegion#clearAll`) — used to redraw the screen from scratch when a setting
    /// that changes how already-committed rows render (`/loglevel`) needs its effect to reach
    /// rows that already scrolled away. On a real terminal this cannot erase what the user has
    /// already seen and scrolled past; it clears the active viewport and, on terminals that
    /// support it, the emulator's own scrollback so a resize/scroll-up cannot reveal stale rows.
    fn clear_all(&mut self) -> std::io::Result<()>;

    /// Pushes any buffered output to the terminal.
    fn flush(&mut self) -> std::io::Result<()>;

    /// Whether the screen is attached to a real interactive terminal.
    fn is_tty(&self) -> bool {
        true
    }

    /// Swaps to the alternate screen buffer, saving the transcript (DEC private mode 1049).
    ///
    /// Full-screen views — the `/traces` viewer, the setup wizard's takeover — open here so the
    /// transcript is restored untouched when they close. The default is a no-op for surfaces
    /// with no second buffer.
    fn enter_alt_screen(&mut self, options: AltScreenOptions) -> std::io::Result<()> {
        let _ = options;
        Ok(())
    }

    /// Returns to the main screen buffer, restoring the saved transcript.
    fn leave_alt_screen(&mut self) -> std::io::Result<()> {
        Ok(())
    }

    /// Paints one full-screen frame on the alternate screen (eve's `AltScreen#paint`). The
    /// default treats the frame as the live region, which is what a surface with no second
    /// buffer shows.
    fn paint_alt_screen(&mut self, lines: &[Line<'static>]) -> std::io::Result<()> {
        self.set_live_region(lines)
    }
}

/// [`Screen::enter_alt_screen`]'s options (eve's `AltScreenEnterOptions`).
#[derive(Clone, Copy, Debug)]
pub struct AltScreenOptions {
    /// Interactive subprocesses need the terminal cursor; rendered views do not. eve default:
    /// hidden.
    pub cursor_visible: bool,
    /// Rendered views use mouse events; inherited subprocesses retain native selection. eve
    /// default: `true`.
    pub mouse: bool,
}

impl Default for AltScreenOptions {
    fn default() -> Self {
        Self {
            cursor_visible: false,
            mouse: true,
        }
    }
}

/// The production [`Screen`]: ANSI on a real terminal through `crossterm`.
///
/// This is the only module allowed to talk to the host terminal, so it carries the crate-level
/// justification for touching `std::io::stdout` and querying the window size.
pub struct TerminalScreen<W: Write> {
    out: W,
    size: (u16, u16),
    live_rows: usize,
    /// The main screen's live-region height while the alternate screen is up, so leaving it
    /// re-anchors on the region the terminal restores.
    saved_live_rows: Option<usize>,
    tty: bool,
    color: bool,
    /// Whether the alternate screen is currently entered (eve's `AltScreen#active`), so a repeat
    /// `enter_alt_screen` is a no-op, matching eve's `if (this.#active) return`.
    alt_active: bool,
    /// The `mouse` option the alternate screen was entered with, remembered so `leave_alt_screen`
    /// emits the matching mouse-tracking-off sequence (eve's `AltScreen#mouse`).
    alt_mouse: bool,
}

impl TerminalScreen<std::io::Stdout> {
    /// The host process's stdout, sized from the terminal (80×24 when the size cannot be
    /// queried). Color is emitted only when requested and stdout is a TTY.
    #[must_use]
    pub fn stdout(color: bool) -> Self {
        use std::io::IsTerminal;
        let out = std::io::stdout();
        let tty = out.is_terminal();
        let size = crossterm::terminal::size().unwrap_or((80, 24));
        Self::new(out, size, tty, color && tty)
    }
}

/// Puts the host terminal into the mode an interactive session needs, and restores it on drop
/// (eve's `#start`/`#stop`: `setRawMode(true)` plus bracketed paste, undone on teardown and on
/// the process `exit` backstop).
///
/// Raw mode is what makes each key press reach the renderer's key reader immediately instead of
/// being line-buffered and echoed by the tty driver; bracketed paste (DEC private mode 2004)
/// lets a multi-line paste land as one [`crate::stream_format::TerminalKey::Text`] instead of
/// submitting at its first newline. Entering either is skipped when stdin is not a TTY, so a
/// piped `adam dev` leaves its terminal untouched.
#[derive(Debug)]
pub struct HostTerminalMode {
    raw: bool,
}

impl HostTerminalMode {
    /// Enters raw mode and bracketed paste when stdin is a terminal.
    #[must_use]
    pub fn enter() -> Self {
        use std::io::IsTerminal;
        if !std::io::stdin().is_terminal() {
            return Self { raw: false };
        }
        let raw = crossterm::terminal::enable_raw_mode().is_ok();
        if raw {
            let mut out = std::io::stdout();
            let _ = crossterm::execute!(out, crossterm::event::EnableBracketedPaste);
        }
        Self { raw }
    }

    /// Whether raw mode was actually entered.
    #[must_use]
    pub fn is_raw(&self) -> bool {
        self.raw
    }
}

impl Drop for HostTerminalMode {
    fn drop(&mut self) {
        if self.raw {
            let mut out = std::io::stdout();
            let _ = crossterm::execute!(out, crossterm::event::DisableBracketedPaste);
            let _ = crossterm::terminal::disable_raw_mode();
        }
    }
}

impl<W: Write> TerminalScreen<W> {
    /// Wraps `out`, reporting `size` and `tty`.
    pub fn new(out: W, size: (u16, u16), tty: bool, color: bool) -> Self {
        Self {
            out,
            size,
            live_rows: 0,
            saved_live_rows: None,
            tty,
            color,
            alt_active: false,
            alt_mouse: false,
        }
    }

    /// Updates the cached terminal size (a `SIGWINCH` / resize event).
    ///
    /// Kept for callers holding a concrete screen; the renderer resizes through
    /// [`Screen::set_size`].
    pub fn resize(&mut self, size: (u16, u16)) {
        self.size = size;
    }

    /// Whether the alternate screen is currently entered (eve's `AltScreen#active`).
    #[must_use]
    pub fn is_alt_screen_active(&self) -> bool {
        self.alt_active
    }

    fn write_line(&mut self, line: &Line<'static>) -> std::io::Result<()> {
        self.write_span_run(line)?;
        writeln!(self.out, "\r")
    }

    fn write_span_run(&mut self, line: &Line<'static>) -> std::io::Result<()> {
        if self.color {
            for span in &line.spans {
                let style = line.style.patch(span.style);
                let sgr = sgr_for(style);
                if sgr.is_empty() {
                    write!(self.out, "{}", span.content)?;
                } else {
                    write!(self.out, "\x1b[{sgr}m{}\x1b[0m", span.content)?;
                }
            }
        } else {
            for span in &line.spans {
                write!(self.out, "{}", span.content)?;
            }
        }
        Ok(())
    }

    fn clear_live_region(&mut self) -> std::io::Result<()> {
        if self.live_rows == 0 {
            return Ok(());
        }
        if self.tty {
            // Move to the top of the live region and erase from there to the end of the screen.
            write!(self.out, "\x1b[{}A\r\x1b[J", self.live_rows)?;
        }
        self.live_rows = 0;
        Ok(())
    }
}

impl<W: Write> Screen for TerminalScreen<W> {
    fn size(&self) -> (u16, u16) {
        self.size
    }

    fn set_size(&mut self, size: (u16, u16)) {
        self.size = size;
    }

    fn append(&mut self, lines: &[Line<'static>]) -> std::io::Result<()> {
        self.clear_live_region()?;
        for line in lines {
            self.write_line(line)?;
        }
        Ok(())
    }

    fn set_live_region(&mut self, lines: &[Line<'static>]) -> std::io::Result<()> {
        self.clear_live_region()?;
        let width = usize::from(self.size.0.max(1));
        let mut painted = 0usize;
        for line in lines {
            self.write_line(line)?;
            painted += wrapped_rows(line, width);
        }
        self.live_rows = painted;
        Ok(())
    }

    fn clear_all(&mut self) -> std::io::Result<()> {
        if self.tty {
            // Clear scrollback, clear the visible screen, then home the cursor (eve's
            // `CLEAR_SCROLLBACK CLEAR_SCREEN CURSOR_HOME`).
            write!(self.out, "\x1b[3J\x1b[2J\x1b[H")?;
        }
        self.live_rows = 0;
        Ok(())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }

    fn is_tty(&self) -> bool {
        self.tty
    }

    fn enter_alt_screen(&mut self, options: AltScreenOptions) -> std::io::Result<()> {
        // eve's `AltScreen#enter`: a no-op while already active, so signature-compatible callers
        // that enter twice (e.g. a double keypress) only pay for one escape write.
        if self.alt_active {
            return Ok(());
        }
        if self.tty {
            write!(
                self.out,
                "\x1b[?1049h{}{}",
                if options.cursor_visible {
                    "\x1b[?25h"
                } else {
                    "\x1b[?25l"
                },
                if options.mouse {
                    "\x1b[?1002h\x1b[?1006h"
                } else {
                    ""
                },
            )?;
        }
        self.saved_live_rows = Some(self.live_rows);
        self.live_rows = 0;
        self.alt_active = true;
        self.alt_mouse = options.mouse;
        Ok(())
    }

    fn leave_alt_screen(&mut self) -> std::io::Result<()> {
        // eve's `AltScreen#exit`: a no-op while not active.
        if !self.alt_active {
            return Ok(());
        }
        if self.tty {
            // eve always shows the cursor on exit regardless of the `cursor` option entered
            // with; only the mouse-tracking-off sequence is conditional, on the `mouse` option.
            write!(
                self.out,
                "{}\x1b[?25h\x1b[?1049l",
                if self.alt_mouse {
                    "\x1b[?1006l\x1b[?1002l"
                } else {
                    ""
                },
            )?;
        }
        // The terminal restores the main screen exactly as it was, live region included, so
        // the next paint re-anchors on the same row count (eve's `#closeTraceViewer`).
        self.live_rows = self.saved_live_rows.take().unwrap_or(0);
        self.alt_active = false;
        self.alt_mouse = false;
        Ok(())
    }

    fn paint_alt_screen(&mut self, lines: &[Line<'static>]) -> std::io::Result<()> {
        // eve's `AltScreen#paint`: a no-op before `enter` (`if (!this.#active) return`).
        if !self.alt_active {
            return Ok(());
        }
        if !self.tty {
            return self.set_live_region(lines);
        }
        // eve's `AltScreen#paint`: rows beyond the terminal height are dropped, and the frame is
        // wrapped in synchronized-update markers so a shrinking frame never flashes stale text.
        let height = usize::from(self.size.1);
        let visible = &lines[..lines.len().min(height)];
        write!(self.out, "\x1b[?2026h\x1b[H\x1b[0J")?;
        for (index, line) in visible.iter().enumerate() {
            write!(self.out, "\x1b[{}H", index + 1)?;
            self.write_span_run(line)?;
        }
        write!(self.out, "\x1b[?2026l")?;
        Ok(())
    }
}

/// How many terminal rows a line occupies once autowrap is applied.
#[must_use]
pub fn wrapped_rows(line: &Line<'_>, width: usize) -> usize {
    let width = width.max(1);
    let mut rows = 1usize;
    let mut column = 0usize;
    for span in &line.spans {
        for grapheme in span.content.as_ref().graphemes(true) {
            if grapheme == "\n" {
                rows += 1;
                column = 0;
                continue;
            }
            let cells = UnicodeWidthStr::width(grapheme).max(1);
            if column + cells > width {
                rows += 1;
                column = 0;
            }
            column += cells;
        }
    }
    rows
}

/// The SGR parameter list for `style` (empty when the style is a reset).
#[must_use]
pub fn sgr_for(style: Style) -> String {
    use ratatui::style::{Color, Modifier};

    let mut codes: Vec<String> = Vec::new();
    if style.add_modifier.contains(Modifier::BOLD) {
        codes.push("1".into());
    }
    if style.add_modifier.contains(Modifier::DIM) {
        codes.push("2".into());
    }
    if style.add_modifier.contains(Modifier::ITALIC) {
        codes.push("3".into());
    }
    if style.add_modifier.contains(Modifier::UNDERLINED) {
        codes.push("4".into());
    }
    if style.add_modifier.contains(Modifier::REVERSED) {
        codes.push("7".into());
    }
    let color_code = |color: Color, foreground: bool| -> Option<String> {
        let base = if foreground { 30 } else { 40 };
        let bright = if foreground { 90 } else { 100 };
        Some(match color {
            // A reset color is the terminal default: nothing to emit, since every styled run is
            // already closed with SGR 0.
            Color::Reset => return None,
            Color::Black => format!("{base}"),
            Color::Red => format!("{}", base + 1),
            Color::Green => format!("{}", base + 2),
            Color::Yellow => format!("{}", base + 3),
            Color::Blue => format!("{}", base + 4),
            Color::Magenta => format!("{}", base + 5),
            Color::Cyan => format!("{}", base + 6),
            Color::Gray => format!("{}", base + 7),
            Color::DarkGray => format!("{bright}"),
            Color::LightRed => format!("{}", bright + 1),
            Color::LightGreen => format!("{}", bright + 2),
            Color::LightYellow => format!("{}", bright + 3),
            Color::LightBlue => format!("{}", bright + 4),
            Color::LightMagenta => format!("{}", bright + 5),
            Color::LightCyan => format!("{}", bright + 6),
            Color::White => format!("{}", bright + 7),
            Color::Indexed(index) => format!("{};5;{index}", base + 8),
            Color::Rgb(r, g, b) => format!("{};2;{r};{g};{b}", base + 8),
        })
    };
    if let Some(fg) = style.fg
        && let Some(code) = color_code(fg, true)
    {
        codes.push(code);
    }
    if let Some(bg) = style.bg
        && let Some(code) = color_code(bg, false)
    {
        codes.push(code);
    }
    codes.join(";")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::style::{Color, Modifier};
    use ratatui::text::Span;

    #[test]
    fn grid_hard_wraps_at_width() {
        let mut grid = ScreenGrid::new(4);
        grid.push_line(&Line::from("abcdefg"));
        assert_eq!(grid.to_text(), "abcd\nefg");
        assert_eq!(grid.height(), 2);
    }

    #[test]
    fn wide_glyphs_occupy_two_cells() {
        let mut grid = ScreenGrid::new(4);
        grid.push_line(&Line::from("漢字x"));
        assert_eq!(grid.rows[0].len(), 4);
        assert_eq!(grid.rows[0][1].symbol, "");
        assert_eq!(grid.to_text(), "漢字\nx");
    }

    #[test]
    fn styled_text_marks_runs() {
        let mut grid = ScreenGrid::new(16);
        grid.push_line(&Line::from(vec![
            Span::styled("ok", Style::new().fg(Color::Green)),
            Span::raw(" "),
            Span::styled("no", Style::new().add_modifier(Modifier::DIM)),
        ]));
        assert_eq!(grid.to_styled_text(), "«green»ok«-» «dim»no");
    }

    #[test]
    fn sgr_matches_eve_codes() {
        assert_eq!(sgr_for(Style::new().add_modifier(Modifier::BOLD)), "1");
        assert_eq!(sgr_for(Style::new().add_modifier(Modifier::DIM)), "2");
        assert_eq!(sgr_for(Style::new().add_modifier(Modifier::REVERSED)), "7");
        assert_eq!(sgr_for(Style::new().fg(Color::White)), "97");
        assert_eq!(sgr_for(Style::new().fg(Color::DarkGray)), "90");
        assert_eq!(sgr_for(Style::new().fg(Color::Cyan)), "36");
        assert_eq!(sgr_for(Style::new().fg(Color::Indexed(208))), "38;5;208");
        assert_eq!(sgr_for(Style::default()), "");
        assert_eq!(sgr_for(Style::reset()), "");
    }

    #[test]
    fn wrapped_rows_counts_newlines_and_overflow() {
        assert_eq!(wrapped_rows(&Line::from("abcd"), 4), 1);
        assert_eq!(wrapped_rows(&Line::from("abcde"), 4), 2);
        // `Line::raw` splits on newlines itself, so an embedded newline only reaches the
        // rasterizer when a caller builds the span by hand.
        assert_eq!(wrapped_rows(&Line::from(vec![Span::raw("a\nb")]), 4), 2);
    }

    /// eve `cli/ui/alt-screen.test.ts`: "enters and exits the alternate buffer once".
    #[test]
    fn enters_and_exits_the_alternate_buffer_once() {
        let mut screen = TerminalScreen::new(Vec::<u8>::new(), (80, 24), true, false);
        screen
            .enter_alt_screen(AltScreenOptions::default())
            .expect("enter");
        screen
            .enter_alt_screen(AltScreenOptions::default())
            .expect("enter");
        assert_eq!(
            String::from_utf8(screen.out.clone()).unwrap(),
            "\x1b[?1049h\x1b[?25l\x1b[?1002h\x1b[?1006h"
        );
        assert!(screen.is_alt_screen_active());

        screen.leave_alt_screen().expect("exit");
        screen.leave_alt_screen().expect("exit");
        assert_eq!(
            String::from_utf8(screen.out.clone()).unwrap(),
            "\x1b[?1049h\x1b[?25l\x1b[?1002h\x1b[?1006h\x1b[?1006l\x1b[?1002l\x1b[?25h\x1b[?1049l"
        );
        assert!(!screen.is_alt_screen_active());
    }

    /// eve `cli/ui/alt-screen.test.ts`: "can leave the cursor visible without claiming mouse
    /// input".
    #[test]
    fn can_leave_the_cursor_visible_without_claiming_mouse_input() {
        let mut screen = TerminalScreen::new(Vec::<u8>::new(), (80, 24), true, false);
        screen
            .enter_alt_screen(AltScreenOptions {
                cursor_visible: true,
                mouse: false,
            })
            .expect("enter");
        screen.leave_alt_screen().expect("exit");
        assert_eq!(
            String::from_utf8(screen.out.clone()).unwrap(),
            "\x1b[?1049h\x1b[?25h\x1b[?25h\x1b[?1049l"
        );
    }

    /// eve `cli/ui/alt-screen.test.ts`: "paints frames with absolute row positions, clipped to
    /// the height".
    #[test]
    fn paints_frames_with_absolute_row_positions_clipped_to_the_height() {
        let mut screen = TerminalScreen::new(Vec::<u8>::new(), (80, 2), true, false);
        screen
            .paint_alt_screen(&[Line::from("ignored")])
            .expect("paint before enter is a no-op");
        assert!(screen.out.is_empty());

        screen
            .enter_alt_screen(AltScreenOptions::default())
            .expect("enter");
        let after_enter = screen.out.len();
        screen
            .paint_alt_screen(&[Line::from("one"), Line::from("two"), Line::from("three")])
            .expect("paint");
        assert_eq!(
            String::from_utf8(screen.out[after_enter..].to_vec()).unwrap(),
            "\x1b[?2026h\x1b[H\x1b[0J\x1b[1Hone\x1b[2Htwo\x1b[?2026l"
        );
    }
}
