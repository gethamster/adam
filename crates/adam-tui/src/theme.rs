//! Port of eve's `cli/dev/tui/theme.ts`.
//!
//! Visual language for the `adam dev` terminal UI. The palette and iconography follow eve's: a
//! monochrome base (bold white primary, dim gray secondary) anchored by the `▲` brand mark, with
//! restrained accent colors reserved for status — green `✓`, red `⨯`, yellow `⚠`/spinner — and
//! cyan for interactive/link text.
//!
//! eve composes ANSI strings directly; adam composes `ratatui` [`Span`]s carrying the equivalent
//! [`Style`], so the same source of truth serves blocks, the live region and the agent header
//! while the renderer stays backend-agnostic. When `color` is disabled every style is
//! [`Style::reset`]`()`, matching eve's "return the text untouched" branch.

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Span;

use crate::env::EnvReader;

/// Named color + emphasis styles (eve's `ThemeColors`, whose members are `(text) => string`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThemeColors {
    /// SGR 0.
    pub reset: Style,
    /// SGR 1.
    pub bold: Style,
    /// SGR 2.
    pub dim: Style,
    /// Reverse video (SGR 7), used to draw the block caret over the character under it.
    pub inverse: Style,
    /// SGR 3.
    pub italic: Style,
    /// SGR 97.
    pub white: Style,
    /// SGR 90.
    pub gray: Style,
    /// SGR 36.
    pub cyan: Style,
    /// SGR 32.
    pub green: Style,
    /// SGR 31.
    pub red: Style,
    /// SGR 33.
    pub yellow: Style,
    /// SGR 35.
    pub magenta: Style,
    /// SGR 34.
    pub blue: Style,
    /// Vercel-orange accent (xterm-256 208), used for nested subagent regions.
    pub orange: Style,
}

impl ThemeColors {
    fn enabled() -> Self {
        Self {
            reset: Style::reset(),
            bold: Style::new().add_modifier(Modifier::BOLD),
            dim: Style::new().add_modifier(Modifier::DIM),
            inverse: Style::new().add_modifier(Modifier::REVERSED),
            italic: Style::new().add_modifier(Modifier::ITALIC),
            white: Style::new().fg(Color::White),
            gray: Style::new().fg(Color::DarkGray),
            cyan: Style::new().fg(Color::Cyan),
            green: Style::new().fg(Color::Green),
            red: Style::new().fg(Color::Red),
            yellow: Style::new().fg(Color::Yellow),
            magenta: Style::new().fg(Color::Magenta),
            blue: Style::new().fg(Color::Blue),
            orange: Style::new().fg(Color::Indexed(208)),
        }
    }

    fn disabled() -> Self {
        let plain = Style::default();
        Self {
            reset: plain,
            bold: plain,
            dim: plain,
            inverse: plain,
            italic: plain,
            white: plain,
            gray: plain,
            cyan: plain,
            green: plain,
            red: plain,
            yellow: plain,
            magenta: plain,
            blue: plain,
            orange: plain,
        }
    }
}

/// Resolved glyphs for the current terminal (Unicode by default, ASCII when the terminal can't
/// be trusted with wide/box-drawing characters). Mirrors eve's `ThemeGlyphs` field for field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThemeGlyphs {
    /// `▲` — the brand mark; prefixes the agent's own output.
    pub brand: &'static str,
    /// `│` — left gutter bar marking a user message.
    pub user: &'static str,
    /// `○` — reasoning / "thinking" marker.
    pub reasoning: &'static str,
    /// `▪` — static tool-activity mark (the settled form of the activity pulse).
    pub square: &'static str,
    /// `└` — closes a `│`-railed detail region under a tool header.
    pub corner: &'static str,
    /// `┌` — opens a region; pairs with `corner` at session boundaries.
    pub corner_open: &'static str,
    /// `⌝` — marks a provider endpoint authored in the agent's own code.
    pub external: &'static str,
    /// `⏺` — the in-progress todo item (pulses while the turn runs).
    pub dot_active: &'static str,
    /// `✓` — a completed tool or success state.
    pub success: &'static str,
    /// `⨯` — an error or failed tool.
    pub error: &'static str,
    /// `⚠` — a warning / attention state.
    pub warning: &'static str,
    /// `※` — a subagent region header.
    pub subagent: &'static str,
    /// `│` — vertical rule drawn in the gutter to nest subagent output.
    pub rule: &'static str,
    /// `?` — an interactive question awaiting an answer.
    pub question: &'static str,
    /// `●` — a connection awaiting authorization.
    pub connection: &'static str,
    /// `→` — separates a tool call from its summarized result.
    pub arrow: &'static str,
    /// `›` — cursor marker for an inert option.
    pub pointer: &'static str,
    /// `›` — cursor marker for an actionable option.
    pub selected_pointer: &'static str,
    /// ` ` — available, unselected option marker.
    pub option: &'static str,
    /// `❯` — the input prompt mark.
    pub prompt: &'static str,
    /// `⎿` — hangs a command's result under its invocation.
    pub elbow: &'static str,
    /// `▔` — strong full-width rule opening the bottom question panel.
    pub hrule: &'static str,
    /// `─` — light rule segment framing the end-of-turn stats line.
    pub dash: &'static str,
    /// `▏` — the synthetic input caret.
    pub caret: &'static str,
    /// `·` — inline separator for header / status segments.
    pub dot: &'static str,
    /// `…` — truncation marker.
    pub ellipsis: &'static str,
    /// `↑` — input (prompt) tokens in the token-flow segment.
    pub arrow_up: &'static str,
    /// `↓` — output (response) tokens in the token-flow segment.
    pub arrow_down: &'static str,
    /// `↯` — Fast mode (priority tier) marker beside a model id.
    pub fast: &'static str,
    /// `↵` — the Enter affordance inside a selection badge.
    pub enter: &'static str,
    /// `▪` — the marker beside an in-flight validation badge.
    pub validating: &'static str,
}

/// eve's `UNICODE_GLYPHS`.
pub const UNICODE_GLYPHS: ThemeGlyphs = ThemeGlyphs {
    brand: "▲",
    user: "│",
    reasoning: "○",
    square: "▪",
    corner: "└",
    corner_open: "┌",
    external: "⌝",
    dot_active: "⏺",
    success: "✓",
    error: "⨯",
    warning: "⚠",
    subagent: "※",
    rule: "│",
    question: "?",
    connection: "●",
    arrow: "→",
    pointer: "›",
    selected_pointer: "›",
    option: " ",
    prompt: "❯",
    elbow: "⎿",
    hrule: "▔",
    dash: "─",
    caret: "▏",
    dot: "·",
    ellipsis: "…",
    arrow_up: "↑",
    arrow_down: "↓",
    fast: "↯",
    enter: "↵",
    validating: "▪",
};

/// eve's `ASCII_GLYPHS`.
pub const ASCII_GLYPHS: ThemeGlyphs = ThemeGlyphs {
    brand: ">",
    user: "|",
    reasoning: "o",
    square: "*",
    corner: "`",
    corner_open: ",",
    external: "^",
    dot_active: "*",
    success: "+",
    error: "x",
    warning: "!",
    subagent: "*",
    rule: "|",
    question: "?",
    connection: "*",
    arrow: "->",
    pointer: ">",
    selected_pointer: ">",
    option: ".",
    prompt: ">",
    elbow: "`-",
    hrule: "=",
    dash: "-",
    caret: "_",
    dot: "-",
    ellipsis: "...",
    arrow_up: "^",
    arrow_down: "v",
    fast: ">>",
    enter: "<-'",
    validating: "o",
};

/// eve's `UNICODE_SPINNER`.
pub const UNICODE_SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

/// eve's `ASCII_SPINNER`.
pub const ASCII_SPINNER: [&str; 4] = ["-", "\\", "|", "/"];

/// The active theme (eve's `Theme`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Theme {
    /// Whether ANSI color is emitted.
    pub color: bool,
    /// Whether the terminal renders Unicode glyphs.
    pub unicode: bool,
    /// The resolved styles.
    pub colors: ThemeColors,
    /// The resolved glyphs.
    pub glyph: ThemeGlyphs,
    /// The resolved spinner frames.
    pub spinner: &'static [&'static str],
}

/// Options for [`create_theme`] (eve's `CreateThemeOptions`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreateThemeOptions {
    /// Whether to emit ANSI color. Defaults to `true`.
    pub color: bool,
    /// Whether the terminal renders Unicode glyphs. Defaults to `true`.
    pub unicode: bool,
}

impl Default for CreateThemeOptions {
    fn default() -> Self {
        Self {
            color: true,
            unicode: true,
        }
    }
}

/// Builds the active [`Theme`].
///
/// Detection is intentionally left to the caller (the renderer knows whether it owns a real
/// TTY); this keeps the theme a pure value that tests can construct deterministically.
#[must_use]
pub fn create_theme(options: CreateThemeOptions) -> Theme {
    Theme {
        color: options.color,
        unicode: options.unicode,
        colors: if options.color {
            ThemeColors::enabled()
        } else {
            ThemeColors::disabled()
        },
        glyph: if options.unicode {
            UNICODE_GLYPHS
        } else {
            ASCII_GLYPHS
        },
        spinner: if options.unicode {
            &UNICODE_SPINNER
        } else {
            &ASCII_SPINNER
        },
    }
}

/// eve's `detectUnicode`: whether the host terminal can be trusted with Unicode glyphs.
///
/// Conservative: Windows legacy consoles and dumb terminals fall back to ASCII. Honors an
/// explicit override via `EVE_TUI_UNICODE=0|1` — adam keeps eve's variable name so an existing
/// shell profile keeps working, and also accepts `ADAM_TUI_UNICODE`.
#[must_use]
pub fn detect_unicode(env: &dyn EnvReader) -> bool {
    let override_value = env
        .var("ADAM_TUI_UNICODE")
        .or_else(|| env.var("EVE_TUI_UNICODE"));
    match override_value.as_deref() {
        Some("0" | "false") => return false,
        Some("1" | "true") => return true,
        _ => {}
    }

    if env.var("TERM").as_deref() == Some("dumb") {
        return false;
    }
    if cfg!(windows) {
        // Modern Windows Terminal / VS Code set these; legacy conhost does not.
        return env.var("WT_SESSION").is_some()
            || env.var("TERM_PROGRAM").as_deref() == Some("vscode");
    }
    true
}

impl Theme {
    /// The default theme: color on, Unicode on.
    #[must_use]
    pub fn new() -> Self {
        create_theme(CreateThemeOptions::default())
    }

    /// A theme with color and Unicode resolved from `env` and a caller-known TTY answer.
    #[must_use]
    pub fn detect(env: &dyn EnvReader, color: bool) -> Self {
        create_theme(CreateThemeOptions {
            color,
            unicode: detect_unicode(env),
        })
    }

    /// A plain theme: no color, ASCII glyphs. Used by non-TTY output and by tests that assert on
    /// text alone.
    #[must_use]
    pub fn plain() -> Self {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: false,
        })
    }

    /// The spinner frame for `tick`.
    #[must_use]
    pub fn spinner_frame(&self, tick: usize) -> &'static str {
        self.spinner[tick % self.spinner.len()]
    }
}

impl Default for Theme {
    fn default() -> Self {
        Self::new()
    }
}

/// Style-application helpers mirroring eve's `theme.colors.<name>(text)` call sites.
impl Theme {
    /// `theme.colors.bold(text)`.
    #[must_use]
    pub fn bold(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.bold)
    }
    /// `theme.colors.dim(text)`.
    #[must_use]
    pub fn dim(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.dim)
    }
    /// `theme.colors.inverse(text)`.
    #[must_use]
    pub fn inverse(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.inverse)
    }
    /// `theme.colors.italic(text)`.
    #[must_use]
    pub fn italic(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.italic)
    }
    /// `theme.colors.white(text)`.
    #[must_use]
    pub fn white(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.white)
    }
    /// `theme.colors.gray(text)`.
    #[must_use]
    pub fn gray(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.gray)
    }
    /// `theme.colors.cyan(text)`.
    #[must_use]
    pub fn cyan(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.cyan)
    }
    /// `theme.colors.green(text)`.
    #[must_use]
    pub fn green(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.green)
    }
    /// `theme.colors.red(text)`.
    #[must_use]
    pub fn red(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.red)
    }
    /// `theme.colors.yellow(text)`.
    #[must_use]
    pub fn yellow(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.yellow)
    }
    /// `theme.colors.magenta(text)`.
    #[must_use]
    pub fn magenta(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.magenta)
    }
    /// `theme.colors.blue(text)`.
    #[must_use]
    pub fn blue(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.blue)
    }
    /// `theme.colors.orange(text)`.
    #[must_use]
    pub fn orange(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), self.colors.orange)
    }
    /// Unstyled text.
    #[must_use]
    pub fn plain_span(&self, text: impl Into<String>) -> Span<'static> {
        Span::raw(text.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    #[test]
    fn disabled_color_flattens_every_style() {
        let theme = create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        });
        assert_eq!(theme.colors.red, Style::default());
        assert_eq!(theme.colors.bold, Style::default());
        assert_eq!(theme.glyph.brand, "▲");
    }

    #[test]
    fn ascii_theme_swaps_glyphs_and_spinner() {
        let theme = Theme::plain();
        assert_eq!(theme.glyph.brand, ">");
        assert_eq!(theme.glyph.ellipsis, "...");
        assert_eq!(theme.spinner.len(), 4);
        assert_eq!(theme.spinner_frame(5), "\\");
    }

    #[test]
    fn unicode_override_wins_over_term() {
        let env = MapEnv::empty()
            .with("TERM", "dumb")
            .with("EVE_TUI_UNICODE", "1");
        assert!(detect_unicode(&env));
        let env = MapEnv::empty().with("EVE_TUI_UNICODE", "0");
        assert!(!detect_unicode(&env));
        let env = MapEnv::empty().with("ADAM_TUI_UNICODE", "false");
        assert!(!detect_unicode(&env));
    }

    #[test]
    fn dumb_terminals_fall_back_to_ascii() {
        assert!(!detect_unicode(&MapEnv::empty().with("TERM", "dumb")));
        assert_eq!(detect_unicode(&MapEnv::empty()), !cfg!(windows));
    }

    #[test]
    fn spans_carry_the_named_style() {
        let theme = Theme::new();
        assert_eq!(theme.red("x").style, theme.colors.red);
        assert_eq!(theme.red("x").content.as_ref(), "x");
    }
}
