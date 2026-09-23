//! CLI theme, sections and tagged lines (`cli/ui/output.ts`).

use std::io::IsTerminal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub enum Tone {
    Accent,
    Danger,
    Default,
    Info,
    Muted,
    Success,
    Warning,
}

#[derive(Clone, Copy, Debug)]
pub struct Theme {
    pub color: bool,
}

impl Theme {
    pub fn detect() -> Self {
        Self {
            color: std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none(),
        }
    }
    fn wrap(&self, code: &str, text: &str) -> String {
        if self.color {
            format!("\x1b[{code}m{text}\x1b[0m")
        } else {
            text.to_string()
        }
    }
    pub fn accent(&self, text: &str) -> String {
        self.wrap("36", text)
    }
    pub fn danger(&self, text: &str) -> String {
        self.wrap("31", text)
    }
    pub fn info(&self, text: &str) -> String {
        self.wrap("34", text)
    }
    pub fn label(&self, text: &str) -> String {
        self.wrap("1", text)
    }
    pub fn muted(&self, text: &str) -> String {
        self.wrap("2", text)
    }
    pub fn success(&self, text: &str) -> String {
        self.wrap("32", text)
    }
    pub fn warning(&self, text: &str) -> String {
        self.wrap("33", text)
    }
    pub fn bold(&self, text: &str) -> String {
        self.wrap("1", text)
    }
    fn tone(&self, tone: Tone, text: &str) -> String {
        match tone {
            Tone::Accent => self.accent(text),
            Tone::Danger => self.danger(text),
            Tone::Info => self.info(text),
            Tone::Muted => self.muted(text),
            Tone::Success => self.success(text),
            Tone::Warning => self.warning(text),
            Tone::Default => text.to_string(),
        }
    }
}

/// The wordmark the CLI banner carries — the same one the TUI header shows (`adam_tui::agent_header`).
pub const CLI_WORDMARK: &str = "eve";

/// eve's `eveCliBanner`: the boot banner shared by every CLI command that announces itself (the
/// wordmark badge plus the installed version). `info` and `init` print it before their output.
pub fn cli_banner(theme: &Theme) -> String {
    format!(
        "{} {}",
        theme.bold(&format!("☰{CLI_WORDMARK} ")),
        theme.muted(&format!("v{}", env!("CARGO_PKG_VERSION")))
    )
}

/// Strips terminal escape sequences and unsafe control characters.
pub fn sanitize_for_terminal(input: &str) -> String {
    let mut out = String::new();
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\u{1b}' => {
                // Skip CSI / OSC style sequences.
                if let Some('[') = chars.peek() {
                    chars.next();
                    for next in chars.by_ref() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                } else if let Some(']') = chars.peek() {
                    chars.next();
                    for next in chars.by_ref() {
                        if next == '\u{7}' || next == '\u{9c}' {
                            break;
                        }
                    }
                } else {
                    chars.next();
                }
            }
            c if c.is_control() && c != '\n' && c != '\t' => {}
            c => out.push(c),
        }
    }
    out
}

pub struct Row {
    pub label: String,
    pub value: String,
    pub tone: Tone,
}

impl Row {
    pub fn new(label: &str, value: impl Into<String>) -> Self {
        Self {
            label: label.to_string(),
            value: value.into(),
            tone: Tone::Default,
        }
    }
    pub fn tone(mut self, tone: Tone) -> Self {
        self.tone = tone;
        self
    }
}

/// Renders one labeled section with aligned values.
pub fn render_section(theme: &Theme, title: &str, rows: &[Row]) -> String {
    let rows: Vec<(String, Tone, String)> = rows
        .iter()
        .map(|row| {
            (
                sanitize_for_terminal(&row.label),
                row.tone,
                sanitize_for_terminal(&row.value),
            )
        })
        .collect();
    let width = rows
        .iter()
        .map(|(label, _, _)| label.chars().count())
        .max()
        .unwrap_or(0);
    let mut lines = vec![theme.accent(&sanitize_for_terminal(title))];
    for (label, tone, value) in rows {
        let indent = format!("{}  ", " ".repeat(width));
        let toned = theme.tone(tone, &value);
        let mut value_lines = toned.split('\n').map(str::to_string);
        let first = value_lines.next().unwrap_or_default();
        let padded = format!("{label:<width$}");
        lines.push(format!("{}  {first}", theme.label(&padded)));
        for rest in value_lines {
            lines.push(format!("{indent}{rest}"));
        }
    }
    lines.join("\n")
}

/// Renders one prefixed line such as `[BUILD] built output at ...`.
pub fn render_tagged_line(theme: &Theme, tag: &str, tone: Tone, message: &str) -> String {
    let prefix = format!("[{}]", sanitize_for_terminal(tag).to_uppercase());
    let message = sanitize_for_terminal(message);
    let toned = theme.tone(tone, &message);
    let mut lines = toned.split('\n').map(str::to_string);
    let first = lines.next().unwrap_or_default();
    let mut out = format!("{} {first}", theme.muted(&prefix));
    let indent = " ".repeat(prefix.len() + 1);
    for rest in lines {
        out.push('\n');
        out.push_str(&indent);
        out.push_str(&rest);
    }
    out
}

pub fn pluralize(count: usize, noun: &str) -> String {
    format!("{count} {noun}{}", if count == 1 { "" } else { "s" })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizes_and_renders() {
        assert_eq!(sanitize_for_terminal("a\x1b[31mb\x1b[0m\x07c"), "abc");
        let theme = Theme { color: false };
        let section = render_section(
            &theme,
            "Application",
            &[
                Row::new("App Root", "/x"),
                Row::new("Layout", "nested\nline2"),
            ],
        );
        assert_eq!(
            section,
            "Application\nApp Root  /x\nLayout    nested\n          line2"
        );
        assert_eq!(
            render_tagged_line(&theme, "build", Tone::Success, "ok"),
            "[BUILD] ok"
        );
    }
}
