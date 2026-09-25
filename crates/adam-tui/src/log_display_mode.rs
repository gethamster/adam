//! Port of eve's `cli/dev/tui/log-display-mode.ts`.

/// Every supported captured-output filter, in CLI help order (eve's `LOG_DISPLAY_MODES`).
pub const LOG_DISPLAY_MODES: [LogDisplayMode; 4] = [
    LogDisplayMode::All,
    LogDisplayMode::Stderr,
    LogDisplayMode::Sandbox,
    LogDisplayMode::None,
];

/// Which captured output (stdout, stderr, sandbox lifecycle lines) the transcript surfaces.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogDisplayMode {
    /// Everything that was captured.
    All,
    /// Only stderr.
    Stderr,
    /// Only sandbox lifecycle lines.
    Sandbox,
    /// Nothing (the `TerminalRenderer` default).
    #[default]
    None,
}

impl LogDisplayMode {
    /// The CLI spelling (`all`, `stderr`, `sandbox`, `none`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Stderr => "stderr",
            Self::Sandbox => "sandbox",
            Self::None => "none",
        }
    }
}

impl std::fmt::Display for LogDisplayMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The order the dev TUI's Ctrl+L shortcut steps through [`LogDisplayMode`] values, starting
/// from `none`: each press reveals the next view and wraps back to `none`.
pub const LOG_DISPLAY_MODE_CYCLE: [LogDisplayMode; 4] = [
    LogDisplayMode::None,
    LogDisplayMode::All,
    LogDisplayMode::Stderr,
    LogDisplayMode::Sandbox,
];

/// eve's `parseLogDisplayMode`: parses one CLI or `/loglevel` argument.
#[must_use]
pub fn parse_log_display_mode(value: &str) -> Option<LogDisplayMode> {
    LOG_DISPLAY_MODES
        .into_iter()
        .find(|mode| mode.as_str() == value)
}

/// eve's `nextLogDisplayMode`: the mode after `current` in the Ctrl+L cycle, wrapping at the end.
#[must_use]
pub fn next_log_display_mode(current: LogDisplayMode) -> LogDisplayMode {
    let index = LOG_DISPLAY_MODE_CYCLE
        .iter()
        .position(|mode| *mode == current);
    match index {
        Some(index) => LOG_DISPLAY_MODE_CYCLE[(index + 1) % LOG_DISPLAY_MODE_CYCLE.len()],
        None => LogDisplayMode::None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_every_spelling_and_rejects_others() {
        assert_eq!(parse_log_display_mode("all"), Some(LogDisplayMode::All));
        assert_eq!(
            parse_log_display_mode("stderr"),
            Some(LogDisplayMode::Stderr)
        );
        assert_eq!(
            parse_log_display_mode("sandbox"),
            Some(LogDisplayMode::Sandbox)
        );
        assert_eq!(parse_log_display_mode("none"), Some(LogDisplayMode::None));
        assert_eq!(parse_log_display_mode("ALL"), None);
        assert_eq!(parse_log_display_mode(""), None);
    }

    /// eve: "accepts every supported mode and rejects unknown values".
    #[test]
    fn accepts_every_supported_mode_and_rejects_unknown_values() {
        for mode in LOG_DISPLAY_MODES {
            assert_eq!(parse_log_display_mode(mode.as_str()), Some(mode));
        }
        assert_eq!(parse_log_display_mode("bogus"), None);
    }

    /// eve: "returns to the start after one full lap".
    #[test]
    fn returns_to_the_start_after_one_full_lap() {
        let mut mode = LOG_DISPLAY_MODE_CYCLE[0];
        for _ in 0..LOG_DISPLAY_MODE_CYCLE.len() {
            mode = next_log_display_mode(mode);
        }
        assert_eq!(mode, LOG_DISPLAY_MODE_CYCLE[0]);
    }

    #[test]
    fn ctrl_l_cycles_none_all_stderr_sandbox_none() {
        let mut mode = LogDisplayMode::None;
        let mut seen = Vec::new();
        for _ in 0..5 {
            mode = next_log_display_mode(mode);
            seen.push(mode);
        }
        assert_eq!(
            seen,
            vec![
                LogDisplayMode::All,
                LogDisplayMode::Stderr,
                LogDisplayMode::Sandbox,
                LogDisplayMode::None,
                LogDisplayMode::All,
            ]
        );
    }
}
