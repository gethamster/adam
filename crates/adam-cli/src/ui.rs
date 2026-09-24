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
    pub fn heading(&self, text: &str) -> String {
        self.wrap("1;36", text)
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

/// Strips terminal escape sequences and unsafe control characters (`sanitizeForTerminal`).
pub fn sanitize_for_terminal(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::new();
    let mut index = 0usize;
    while index < chars.len() {
        let ch = chars[index];
        let code_point = ch as u32;
        if code_point == 0x1b {
            index = skip_esc_sequence(&chars, index);
            continue;
        }
        if code_point == 0x9b {
            index = skip_csi_sequence(&chars, index + 1);
            continue;
        }
        if is_c1_string_control_code_point(code_point) {
            index = skip_string_control_sequence(&chars, index + 1);
            continue;
        }
        index += 1;
        if !is_unsafe_control_code_point(code_point) {
            out.push(ch);
        }
    }
    out
}

/// One ESC-introduced sequence: CSI (`ESC [`), a string control (`ESC P/X/]/^/_ … ST`), or a
/// two-byte charset designation (`ESC ( B`); an unrecognized introducer just drops the ESC and
/// the following character.
fn skip_esc_sequence(chars: &[char], start: usize) -> usize {
    let next_index = start + 1;
    let Some(&next) = chars.get(next_index) else {
        return next_index;
    };
    let next_code_point = next as u32;
    if next_code_point == 0x5b {
        return skip_csi_sequence(chars, next_index + 1);
    }
    if is_esc_string_control_introducer(next_code_point) {
        return skip_string_control_sequence(chars, next_index + 1);
    }
    if is_charset_designation_introducer(next_code_point) {
        let designation_index = next_index + 1;
        return if chars.get(designation_index).is_some() {
            designation_index + 1
        } else {
            designation_index
        };
    }
    next_index + 1
}

/// A CSI sequence ends at its first final byte (`0x40..=0x7e`).
fn skip_csi_sequence(chars: &[char], start: usize) -> usize {
    let mut index = start;
    while index < chars.len() {
        let code_point = chars[index] as u32;
        index += 1;
        if (0x40..=0x7e).contains(&code_point) {
            return index;
        }
    }
    index
}

/// A DCS/OSC/PM/APC/SOS string runs until BEL, the C1 string terminator, or `ESC \`.
fn skip_string_control_sequence(chars: &[char], start: usize) -> usize {
    let mut index = start;
    while index < chars.len() {
        let code_point = chars[index] as u32;
        let next_index = index + 1;
        if code_point == 0x07 || code_point == 0x9c {
            return next_index;
        }
        if code_point == 0x1b && chars.get(next_index).map(|c| *c as u32) == Some(0x5c) {
            return next_index + 1;
        }
        index = next_index;
    }
    index
}

fn is_esc_string_control_introducer(code_point: u32) -> bool {
    matches!(code_point, 0x50 | 0x58 | 0x5d | 0x5e | 0x5f)
}

fn is_c1_string_control_code_point(code_point: u32) -> bool {
    matches!(code_point, 0x90 | 0x98 | 0x9d | 0x9e | 0x9f)
}

fn is_charset_designation_introducer(code_point: u32) -> bool {
    matches!(code_point, 0x28 | 0x29 | 0x2a | 0x2b | 0x2d | 0x2e | 0x2f)
}

fn is_unsafe_control_code_point(code_point: u32) -> bool {
    (0x00..=0x08).contains(&code_point)
        || (0x0b..=0x1f).contains(&code_point)
        || (0x7f..=0x9f).contains(&code_point)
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

/// Renders a CLI banner with an optional subtitle (`renderCliBanner`).
pub fn render_banner(theme: &Theme, title: &str, subtitle: Option<&str>) -> String {
    let sanitized_title = sanitize_for_terminal(title);
    let mut lines = vec![
        theme.heading(&sanitized_title),
        theme.muted(&"=".repeat(sanitized_title.chars().count())),
    ];
    if let Some(subtitle) = subtitle
        && !subtitle.is_empty()
    {
        lines.push(theme.muted(&sanitize_for_terminal(subtitle)));
    }
    lines.join("\n")
}

fn render_prefixed_line(theme: &Theme, prefix: &str, tone: Tone, message: &str) -> String {
    let message = sanitize_for_terminal(message);
    let toned = theme.tone(tone, &message);
    let mut lines = toned.split('\n').map(str::to_string);
    let first = lines.next().unwrap_or_default();
    let mut out = format!("{} {first}", theme.muted(prefix));
    let indent = " ".repeat(prefix.chars().count() + 1);
    for rest in lines {
        out.push('\n');
        out.push_str(&indent);
        out.push_str(&rest);
    }
    out
}

/// Renders one prefixed line such as `[BUILD] built output at ...` (`renderCliTaggedLine`).
pub fn render_tagged_line(theme: &Theme, tag: &str, tone: Tone, message: &str) -> String {
    let prefix = format!("[{}]", sanitize_for_terminal(tag).to_uppercase());
    render_prefixed_line(theme, &prefix, tone, message)
}

/// Renders one speaker-prefixed line such as `agent>` (`renderCliSpeakerLine`).
pub fn render_speaker_line(theme: &Theme, speaker: &str, tone: Tone, message: &str) -> String {
    let prefix = format!("{}>", sanitize_for_terminal(speaker));
    render_prefixed_line(theme, &prefix, tone, message)
}

pub fn pluralize(count: usize, noun: &str) -> String {
    format!("{count} {noun}{}", if count == 1 { "" } else { "s" })
}

#[cfg(test)]
mod tests {
    //! Port of `cli/ui/output.test.ts`.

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

    const OSC52: &str = "\x1b]52;c;cGFzdGU=\x07";
    const OSC_TITLE: &str = "\x1b]0;spoofed\x07";
    const OSC8_START: &str = "\x1b]8;;https://attacker.example\x07";
    const OSC8_END: &str = "\x1b]8;;\x07";
    const DCS: &str = "\x1bPqpayload\x1b\\";
    const C1_OSC: &str = "\u{9d}0;c1-title\u{9c}";

    fn assert_terminal_safe(value: &str) {
        for sequence in [
            "\x1b", "\u{9b}", "\u{9d}", "\u{9c}", "\x07", "\r", "\x00", "\x7f",
        ] {
            assert!(
                !value.contains(sequence),
                "{value:?} still contains {sequence:?}"
            );
        }
    }

    /// eve: "removes control characters while preserving tabs and newlines".
    #[test]
    fn removes_control_characters_while_preserving_tabs_and_newlines() {
        let input = "a\tb\nc\rd\x00e\x08f\x0bg\x7fh\u{85}i";
        assert_eq!(sanitize_for_terminal(input), "a\tb\ncdefghi");
    }

    /// eve: "removes ANSI, OSC, DCS, and C1 terminal controls".
    #[test]
    fn removes_ansi_osc_dcs_and_c1_terminal_controls() {
        let input = [
            format!("safe {OSC52}copy"),
            format!("{OSC8_START}linked{OSC8_END}"),
            DCS.to_string(),
            C1_OSC.to_string(),
            "\x1b[31mred\x1b[0m".to_string(),
            "\x1b[2Jclear".to_string(),
            "\x1b(Bcharset".to_string(),
        ]
        .join(" ");

        let sanitized = sanitize_for_terminal(&input);

        assert!(sanitized.contains("safe copy"));
        assert!(sanitized.contains("linked"));
        assert!(sanitized.contains("red"));
        assert!(sanitized.contains("clear"));
        assert!(sanitized.contains("charset"));
        assert!(!sanitized.contains("cGFzdGU"));
        assert!(!sanitized.contains("attacker"));
        assert!(!sanitized.contains("payload"));
        assert!(!sanitized.contains("title"));
        assert_terminal_safe(&sanitized);
    }

    /// eve: "sanitize tagged-line messages and tags before rendering".
    #[test]
    fn sanitize_tagged_line_messages_and_tags_before_rendering() {
        let theme = Theme { color: false };
        assert_eq!(
            render_tagged_line(
                &theme,
                &format!("event{OSC_TITLE}"),
                Tone::Default,
                &format!("before{OSC52}after \x1b[31mred\x1b[0m"),
            ),
            "[EVENT] beforeafter red"
        );
    }

    /// eve: "sanitize speaker-line messages and speakers before rendering".
    #[test]
    fn sanitize_speaker_line_messages_and_speakers_before_rendering() {
        let theme = Theme { color: false };
        assert_eq!(
            render_speaker_line(
                &theme,
                &format!("agent{C1_OSC}"),
                Tone::Default,
                &format!("{OSC8_START}linked{OSC8_END}"),
            ),
            "agent> linked"
        );
    }

    /// eve: "sanitize banner and section fields before rendering".
    #[test]
    fn sanitize_banner_and_section_fields_before_rendering() {
        let theme = Theme { color: false };
        assert_eq!(
            render_banner(
                &theme,
                &format!("ev{OSC_TITLE}e"),
                Some(&format!("sub{DCS}title")),
            ),
            "eve\n===\nsubtitle"
        );
        assert_eq!(
            render_section(
                &theme,
                &format!("Sec{C1_OSC}tion"),
                &[Row::new(
                    &format!("Na{OSC_TITLE}me"),
                    format!("Val{OSC52}ue")
                )],
            ),
            "Section\nName  Value"
        );
    }
}
