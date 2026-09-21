//! Port of eve's `cli/dev/tui/types.ts`: the display options shared by the runner and renderer.

pub use crate::log_display_mode::LogDisplayMode;

/// Controls how terminal UI sections for stream parts are displayed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TerminalPartDisplayMode {
    /// Show the section in full.
    #[default]
    Full,
    /// Always show only the header.
    Collapsed,
    /// Collapse the section once it reaches a terminal state.
    AutoCollapsed,
    /// Skip the section entirely.
    Hidden,
}

impl TerminalPartDisplayMode {
    /// The option spelling used on the CLI and in `/` commands.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Collapsed => "collapsed",
            Self::AutoCollapsed => "auto-collapsed",
            Self::Hidden => "hidden",
        }
    }

    /// Parses one option value; `None` for anything else.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "full" => Some(Self::Full),
            "collapsed" => Some(Self::Collapsed),
            "auto-collapsed" => Some(Self::AutoCollapsed),
            "hidden" => Some(Self::Hidden),
            _ => None,
        }
    }

    /// Whether a section in this mode renders any body rows at all, given whether the section
    /// has reached its terminal state.
    #[must_use]
    pub fn shows_body(self, settled: bool) -> bool {
        match self {
            Self::Full => true,
            Self::AutoCollapsed => !settled,
            Self::Collapsed | Self::Hidden => false,
        }
    }

    /// Whether the section is skipped entirely.
    #[must_use]
    pub fn is_hidden(self) -> bool {
        matches!(self, Self::Hidden)
    }
}

impl std::fmt::Display for TerminalPartDisplayMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Controls which usage statistic is shown for assistant responses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AssistantResponseStatsMode {
    /// Raw token counts.
    Tokens,
    /// Output tokens per second.
    #[default]
    TokensPerSecond,
}

impl AssistantResponseStatsMode {
    /// The option spelling (`tokens` / `tokensPerSecond`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tokens => "tokens",
            Self::TokensPerSecond => "tokensPerSecond",
        }
    }

    /// Parses one option value; `None` for anything else.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "tokens" => Some(Self::Tokens),
            "tokensPerSecond" => Some(Self::TokensPerSecond),
            _ => None,
        }
    }
}

impl std::fmt::Display for AssistantResponseStatsMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Display options shared by the terminal UI runner and renderer (eve's `TuiDisplayOptions`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TuiDisplayOptions {
    /// The title shown in the terminal UI.
    pub name: Option<String>,
    /// How tool calls should render.
    pub tools: TerminalPartDisplayMode,
    /// How reasoning parts should render.
    pub reasoning: TerminalPartDisplayMode,
    /// How subagent sections should render.
    ///
    /// `Full` shows every nested child event line and the subagent's output; `AutoCollapsed`
    /// collapses the section once the subagent reaches `done`; `Collapsed` always shows only the
    /// header; `Hidden` skips the section entirely.
    pub subagents: TerminalPartDisplayMode,
    /// How MCP connection authorization sections should render.
    ///
    /// `Full` shows the challenge URL and any user code; `AutoCollapsed` collapses the section
    /// once authorization reaches a terminal outcome (`authorized`, `declined`, `failed`,
    /// `timed-out`); `Collapsed` always shows only the header. `Hidden` is supported but
    /// strongly discouraged: a hidden auth challenge looks identical to a hung turn from the
    /// user's perspective.
    pub connection_auth: TerminalPartDisplayMode,
    /// Which statistic to show in assistant response headers. Defaults to `tokensPerSecond`.
    pub assistant_response_stats: AssistantResponseStatsMode,
    /// The model context window size in tokens.
    ///
    /// When provided, the end-of-turn stats line shows the context fill as a percentage of this
    /// window.
    pub context_size: Option<u64>,
    /// Which captured output to surface as inline regions.
    ///
    /// Output is always captured and buffered so it cannot corrupt the frame; this only controls
    /// what is rendered. The `/loglevel` command switches the mode at runtime, retroactively
    /// hiding or restoring buffered lines. [`crate::TerminalRenderer`] defaults to `none`; the
    /// `adam dev` CLI defaults to `stderr`.
    pub logs: LogDisplayMode,
}

impl Default for TuiDisplayOptions {
    fn default() -> Self {
        Self {
            name: None,
            tools: TerminalPartDisplayMode::Full,
            reasoning: TerminalPartDisplayMode::Full,
            subagents: TerminalPartDisplayMode::Full,
            connection_auth: TerminalPartDisplayMode::Full,
            assistant_response_stats: AssistantResponseStatsMode::TokensPerSecond,
            context_size: None,
            logs: LogDisplayMode::None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_modes_round_trip() {
        for mode in [
            TerminalPartDisplayMode::Full,
            TerminalPartDisplayMode::Collapsed,
            TerminalPartDisplayMode::AutoCollapsed,
            TerminalPartDisplayMode::Hidden,
        ] {
            assert_eq!(TerminalPartDisplayMode::parse(mode.as_str()), Some(mode));
        }
        assert_eq!(TerminalPartDisplayMode::parse("nope"), None);
    }

    #[test]
    fn auto_collapsed_hides_the_body_once_settled() {
        assert!(TerminalPartDisplayMode::AutoCollapsed.shows_body(false));
        assert!(!TerminalPartDisplayMode::AutoCollapsed.shows_body(true));
        assert!(TerminalPartDisplayMode::Full.shows_body(true));
        assert!(!TerminalPartDisplayMode::Collapsed.shows_body(false));
    }

    #[test]
    fn defaults_match_eve() {
        let options = TuiDisplayOptions::default();
        assert_eq!(
            options.assistant_response_stats,
            AssistantResponseStatsMode::TokensPerSecond
        );
        assert_eq!(options.logs, LogDisplayMode::None);
        assert_eq!(options.tools, TerminalPartDisplayMode::Full);
    }
}
