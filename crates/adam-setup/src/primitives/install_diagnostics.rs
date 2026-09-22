//! Bounded diagnostics for a `cargo fetch`/`cargo build` dependency-install
//! step (eve `cli/commands/init-install.ts`'s `createInstallDiagnostics`).
//!
//! eve keeps the last 20 lines (16 KiB) of package-manager output, preferring
//! actionable error text over routine `npm silly`/`verbose`/`http`/`timing`
//! noise once any real output has appeared. cargo's noisy progress lines play
//! the same role (`Updating crates.io index`, `Downloading ...`,
//! `Downloaded ...`): they are dropped in favor of the first line that looks
//! like an actual diagnostic, and then bounded the same way.

const INSTALL_OUTPUT_MAX_LINES: usize = 20;
const INSTALL_OUTPUT_MAX_BYTES: usize = 16 * 1024;

/// Sanitizes one line of subprocess output the way a terminal would: strips
/// ANSI escape sequences and other control characters, mirroring eve's
/// `sanitizeForTerminal` (ported at `adam-cli`'s `ui::sanitize_for_terminal`,
/// duplicated here so this primitive has no `adam-cli` dependency).
fn sanitize_for_terminal(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            // CSI: ESC '[' ... final byte in 0x40..=0x7e.
            if chars.peek() == Some(&'[') {
                chars.next();
                for next in chars.by_ref() {
                    if ('\u{40}'..='\u{7e}').contains(&next) {
                        break;
                    }
                }
            } else {
                chars.next();
            }
            continue;
        }
        if ch.is_control() && ch != '\n' && ch != '\t' {
            continue;
        }
        out.push(ch);
    }
    out
}

/// cargo's routine progress noise: dropped once real diagnostic output has
/// appeared, the same way eve drops `npm silly`/`verbose`/`http`/`timing`.
fn is_cargo_noise_line(line: &str) -> bool {
    let trimmed = line.trim_start();
    trimmed.starts_with("Updating ")
        || trimmed.starts_with("Downloading ")
        || trimmed.starts_with("Downloaded ")
        || trimmed.starts_with("Fresh ")
        || trimmed.starts_with("Compiling ")
        || trimmed.starts_with("Checking ")
}

/// Keeps a bounded error tail, falling back to progress-noise detail only
/// when no other output exists.
#[derive(Debug, Default)]
pub struct InstallDiagnostics {
    lines: Vec<String>,
    bytes: usize,
    has_useful_output: bool,
    truncated: bool,
}

/// The bounded tail of install output collected so far.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallDiagnosticsResult {
    pub lines: Vec<String>,
    pub truncated: bool,
}

impl InstallDiagnostics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends one line of subprocess output.
    pub fn append(&mut self, text: &str) {
        let mut line = sanitize_for_terminal(text).trim_end().to_string();
        if line.trim().is_empty() {
            return;
        }
        let noise = is_cargo_noise_line(&line);
        if noise && self.has_useful_output {
            return;
        }
        if !noise && !self.has_useful_output {
            self.lines.clear();
            self.bytes = 0;
            self.truncated = false;
            self.has_useful_output = true;
        }

        let encoded = line.as_bytes();
        if encoded.len() >= INSTALL_OUTPUT_MAX_BYTES {
            let mut start = encoded.len() - INSTALL_OUTPUT_MAX_BYTES + 1;
            // Keep complete UTF-8 code points while reserving one byte for the newline.
            while start < encoded.len() && (encoded[start] & 0xc0) == 0x80 {
                start += 1;
            }
            line = String::from_utf8_lossy(&encoded[start..]).into_owned();
            self.truncated = true;
        }
        self.bytes += line.len() + 1;
        self.lines.push(line);
        while self.lines.len() > INSTALL_OUTPUT_MAX_LINES || self.bytes > INSTALL_OUTPUT_MAX_BYTES {
            let removed = self.lines.remove(0);
            self.bytes -= removed.len() + 1;
            self.truncated = true;
        }
    }

    /// The bounded tail collected so far.
    pub fn result(&self) -> InstallDiagnosticsResult {
        InstallDiagnosticsResult {
            lines: self.lines.clone(),
            truncated: self.truncated,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_actionable_output_even_when_cargo_keeps_emitting_noise() {
        let mut diagnostics = InstallDiagnostics::new();
        diagnostics.append("Updating crates.io index");
        diagnostics.append("error: failed to resolve dependency tree");
        for index in 0..30 {
            diagnostics.append(&format!("Downloading crate {index}"));
        }
        let result = diagnostics.result();
        assert_eq!(
            result,
            InstallDiagnosticsResult {
                lines: vec!["error: failed to resolve dependency tree".to_string()],
                truncated: false,
            }
        );
    }

    #[test]
    fn retains_the_last_20_lines() {
        for prefix in ["Updating step", "error line"] {
            let mut diagnostics = InstallDiagnostics::new();
            for index in 0..25 {
                diagnostics.append(&format!("{prefix} {index}"));
            }
            let result = diagnostics.result();
            assert_eq!(result.lines.len(), 20);
            assert_eq!(result.lines[0], format!("{prefix} 5"));
            assert_eq!(result.lines.last().unwrap(), &format!("{prefix} 24"));
            assert!(result.truncated);
        }
    }

    #[test]
    fn bounds_oversized_utf8_lines_and_includes_the_most_recent_error() {
        let mut diagnostics = InstallDiagnostics::new();
        diagnostics.append(&"x".repeat(20_000));
        let result = diagnostics.result();
        let total: usize = result.lines.iter().map(|line| line.len() + 1).sum();
        assert!(total <= INSTALL_OUTPUT_MAX_BYTES);
        diagnostics.append("registry unavailable");
        let result = diagnostics.result();
        let total: usize = result.lines.iter().map(|line| line.len() + 1).sum();
        assert!(total <= INSTALL_OUTPUT_MAX_BYTES);
        assert_eq!(result.lines.last().unwrap(), "registry unavailable");
        assert!(result.truncated);
    }

    #[test]
    fn drops_blank_lines_and_terminal_control_sequences_from_diagnostics() {
        let mut diagnostics = InstallDiagnostics::new();
        diagnostics.append("   ");
        diagnostics.append("\u{1b}[3J\u{1b}[Herror: build failed");
        assert_eq!(
            diagnostics.result(),
            InstallDiagnosticsResult {
                lines: vec!["error: build failed".to_string()],
                truncated: false,
            }
        );
    }
}
