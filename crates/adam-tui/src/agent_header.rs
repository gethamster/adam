//! Port of eve's `cli/dev/tui/agent-header.ts`.
//!
//! Builds the startup card the dev TUI commits before the first prompt: a single title line
//! (wordmark, crate version, agent name, the `/help` hint) and, when the compiler reported
//! discovery problems, a blank separator line followed by an error/warning summary line.
//!
//! eve resolves its own version through `resolveInstalledPackageInfo()` (the running npm
//! package's `package.json`); adam's analog is this crate's own compiled-in version, since there
//! is no npm package to inspect at runtime.

use ratatui::text::{Line, Span};

use crate::terminal_text::clip_visible;
use crate::theme::Theme;
use adam_client::agent_info::AgentInfoResult;

/// The version shown after the wordmark (eve's `resolveInstalledPackageInfo().version`).
const CRATE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Input to [`build_agent_header`] (eve's `AgentHeaderInput`).
#[derive(Clone, Copy, Debug)]
pub struct AgentHeaderInput<'a> {
    /// Resolved display name used when agent inspection is unavailable.
    pub name: Option<&'a str>,
    /// Agent inspection payload, or `None` when it could not be fetched.
    pub info: Option<&'a AgentInfoResult>,
    /// The active theme.
    pub theme: &'a Theme,
    /// Available terminal width, in cells.
    pub width: usize,
}

/// eve's `buildAgentHeader`: the styled rows of the startup card.
#[must_use]
pub fn build_agent_header(input: &AgentHeaderInput<'_>) -> Vec<Line<'static>> {
    let theme = input.theme;
    let available = input.width.saturating_sub(1);
    let agent_name = input
        .info
        .map(|info| info.agent.name.as_str())
        .or(input.name);

    let mut metadata_parts: Vec<Span<'static>> = Vec::new();
    if let Some(name) = agent_name {
        metadata_parts.push(theme.dim(name.to_string()));
    }
    metadata_parts.push(theme.dim("Run /help for commands"));

    let wordmark = if theme.unicode { "☰eve" } else { "eve" };
    let mut title_spans: Vec<Span<'static>> = vec![theme.bold(wordmark)];
    title_spans.push(theme.dim(format!(" v{CRATE_VERSION} {} ", theme.glyph.dot)));
    for (index, part) in metadata_parts.into_iter().enumerate() {
        if index > 0 {
            title_spans.push(theme.dim(format!(" {} ", theme.glyph.dot)));
        }
        title_spans.push(part);
    }

    let title_line = Line::from(title_spans);
    let mut lines = vec![clip_visible(&title_line, available)];

    if let Some(info) = input.info
        && (info.diagnostics.discovery_errors > 0 || info.diagnostics.discovery_warnings > 0)
    {
        let mut parts: Vec<Span<'static>> = Vec::new();
        if info.diagnostics.discovery_errors > 0 {
            let count = info.diagnostics.discovery_errors;
            parts.push(theme.red(format!("{count} error{}", plural(count))));
        }
        if info.diagnostics.discovery_warnings > 0 {
            let count = info.diagnostics.discovery_warnings;
            parts.push(theme.yellow(format!("{count} warning{}", plural(count))));
        }

        let mut summary_spans: Vec<Span<'static>> = vec![
            Span::raw("  "),
            theme.dim(theme.glyph.warning),
            Span::raw(" "),
        ];
        for (index, part) in parts.into_iter().enumerate() {
            if index > 0 {
                summary_spans.push(theme.dim(" · "));
            }
            summary_spans.push(part);
        }

        lines.push(Line::default());
        lines.push(Line::from(summary_spans));
    }

    lines
}

/// eve's `plural`: `""` for a count of exactly one, `"s"` otherwise.
fn plural(count: u64) -> &'static str {
    if count == 1 { "" } else { "s" }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_info(name: &str, errors: u64, warnings: u64) -> AgentInfoResult {
        let owner = serde_json::json!({"kind": "application"});
        let json = serde_json::json!({
            "agent": {
                "agentRoot": "/tmp/weather-agent/agent",
                "appRoot": "/tmp/weather-agent",
                "config": {
                    "binding": {
                        "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/weather-agent/agent/agent.ts"},
                        "logicalPath": "agent.ts",
                        "owner": owner,
                    },
                    "logicalPath": "agent.ts",
                    "owner": owner,
                    "sourceId": "agent.ts",
                    "sourceKind": "module",
                },
                "model": {"id": "zai/glm-5.2", "routing": {"kind": "gateway", "target": "zai"}},
                "name": name,
                "nodeId": "__root__",
            },
            "capabilities": {"devRoutes": true},
            "channels": {"routes": [], "shadowed": []},
            "composition": {"disabled": [], "shadowed": []},
            "connections": [],
            "diagnostics": {"discoveryErrors": errors, "discoveryWarnings": warnings},
            "hooks": [],
            "instructions": {"dynamic": [], "static": []},
            "kernelEffects": [],
            "kind": "eve-agent-info",
            "memories": [],
            "mode": "development",
            "remoteAgents": {"entries": [], "total": 0},
            "sandbox": {
                "binding": {
                    "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/weather-agent/agent/sandbox.ts"},
                    "logicalPath": "sandbox.ts",
                    "owner": owner,
                },
                "hasBootstrap": false,
                "hasOnSession": false,
                "logicalPath": "sandbox.ts",
                "owner": owner,
                "sourceId": "sandbox.ts",
                "sourceKind": "module",
            },
            "schedules": [],
            "skills": {"dynamic": [], "static": []},
            "subagents": {"local": [], "total": 0},
            "tools": {"dynamic": [], "static": []},
            "version": 4,
            "workspace": {"resourceRoot": null, "rootEntries": []},
        });
        serde_json::from_value(json).expect("valid AgentInfoResult fixture")
    }

    fn strip_ansi(line: &Line<'_>) -> String {
        line.spans
            .iter()
            .map(|span| span.content.as_ref())
            .collect()
    }

    #[test]
    fn renders_a_compact_agent_card() {
        let theme = Theme::new();
        let info = test_info("Weather Agent", 0, 0);
        let lines = build_agent_header(&AgentHeaderInput {
            name: None,
            info: Some(&info),
            theme: &theme,
            width: 120,
        });
        let plain: Vec<String> = lines.iter().map(strip_ansi).collect();
        let card = plain.join("\n");
        let title_index = plain
            .iter()
            .position(|line| line.contains("Weather Agent"))
            .expect("title line");

        assert_eq!(plain.len(), 1);
        assert_eq!(
            plain[title_index],
            "☰eve v".to_string() + CRATE_VERSION + " · Weather Agent · Run /help for commands"
        );
        assert!(!card.contains("model"));
        assert!(!card.contains("instructions"));
        assert!(!card.contains("⣿"));
    }

    #[test]
    fn renders_only_known_fields_before_agent_inspection() {
        let theme = Theme::plain();
        let lines = build_agent_header(&AgentHeaderInput {
            name: Some("weather-agent"),
            info: None,
            theme: &theme,
            width: 120,
        });
        let card: String = lines.iter().map(strip_ansi).collect::<Vec<_>>().join("\n");
        assert!(card.contains("weather-agent"));
    }

    #[test]
    fn uses_ascii_separators_and_wordmark_when_unicode_is_disabled() {
        let theme = crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: true,
            unicode: false,
        });
        let info = test_info("Weather Agent", 0, 0);
        let lines = build_agent_header(&AgentHeaderInput {
            name: None,
            info: Some(&info),
            theme: &theme,
            width: 120,
        });
        let plain = strip_ansi(&lines[0]);
        assert_eq!(
            plain,
            "eve v".to_string() + CRATE_VERSION + " - Weather Agent - Run /help for commands"
        );
    }

    #[test]
    fn keeps_the_discovery_diagnostics_line_when_the_compiler_reported_problems() {
        let theme = Theme::plain();
        let info = test_info("Weather Agent", 1, 2);
        let lines = build_agent_header(&AgentHeaderInput {
            name: None,
            info: Some(&info),
            theme: &theme,
            width: 120,
        });
        let plain: Vec<String> = lines.iter().map(strip_ansi).collect();
        assert!(plain.iter().any(|line| line.contains("1 error")));
        assert!(plain.iter().any(|line| line.contains("2 warnings")));
    }
}
