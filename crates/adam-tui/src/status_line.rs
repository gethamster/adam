//! Port of eve's `cli/dev/tui/status-line.ts`.
//!
//! The live activity/status line: the model summary, the model-endpoint badge, a transient dev
//! build hint, the transient `/loglevel` hint, and (for a remote target) the connection badge.
//! Segments compose left-to-right with `·` separators and degrade gracefully as the terminal
//! narrows — the endpoint drops first, then the model, while a remote badge and the transient
//! log hint are kept as long as possible.
//!
//! `ModelEndpointStatus` / `ChatGptEndpointState` and `format_model_summary` port eve's
//! `shared/model-endpoint-status.ts` and `shared/model-summary.ts`: neither has an adam module of
//! its own (no other `cli/dev/tui` file in this crate consumes them yet), and eve's own doc
//! comment for `formatModelSummary` describes it as shared *specifically* by the status line and
//! the `/model` menu, so they are ported here, next to their one current consumer.

use std::sync::LazyLock;

use ratatui::style::Style;
use ratatui::text::{Line, Span};
use regex::Regex;

use crate::log_display_mode::LogDisplayMode;
use crate::remote_connection_types::{RemoteConnectionSnapshot, RemoteConnectionState};
use crate::setup_issues::GatewayCredential;
use crate::target::remote_host;
use crate::terminal_text::{clip_visible, strip_terminal_controls, visible_length};
use crate::theme::Theme;
use crate::vercel_status::VercelStatusSnapshot;

/// Transient authored-source build state, independent of the server log filter (eve's
/// `DevBuildStatus`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevBuildStatus {
    /// Which phase the build is in.
    pub phase: DevBuildPhase,
    /// A short description of what changed, e.g. `"agent/instructions.md changed"`.
    pub summary: String,
}

/// A dev build's phase (eve's `DevBuildStatus["phase"]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DevBuildPhase {
    /// The rebuild is in flight.
    Building,
    /// The rebuild finished.
    Complete,
}

/// eve's `formatDevBuildStatus`.
fn format_dev_build_status(status: &DevBuildStatus, theme: &Theme) -> Vec<Span<'static>> {
    let complete = matches!(status.phase, DevBuildPhase::Complete);
    let glyph = if complete {
        theme.glyph.success
    } else {
        theme.glyph.validating
    };
    let summary = if complete {
        match status.summary.strip_suffix(" changed") {
            Some(prefix) => format!("{prefix} updated"),
            None => status.summary.clone(),
        }
    } else {
        let base = [" added", " changed", " removed"]
            .iter()
            .find_map(|suffix| status.summary.strip_suffix(suffix))
            .unwrap_or(status.summary.as_str());
        format!("{base} updating…")
    };
    vec![Span::raw(format!("{glyph} {summary}"))]
}

/// How the agent reaches its model and whether it is ready, ported from eve's
/// `shared/model-endpoint-status.ts::ModelEndpointStatus` (see the module doc for why it lives
/// here).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelEndpointStatus {
    /// A direct provider endpoint, authored in the agent's own code.
    External {
        /// The provider slug, e.g. `"anthropic"` or `"codex"`.
        provider: String,
    },
    /// Routed through a ChatGPT subscription (the Codex backend).
    ChatGpt {
        /// The account's current state.
        state: ChatGptEndpointState,
    },
    /// Routed through the gateway with a resolvable credential.
    GatewayConnected {
        /// Which credential was used.
        credential: GatewayCredential,
        /// The gateway team, when known. Carried for type parity with eve's shape; the status
        /// line reads the linked project's team from `vercel` instead (see
        /// `omits raw team IDs while the slug is unavailable` in the eve test suite).
        team: Option<String>,
    },
    /// Routed through the gateway with neither a gateway API key nor an OIDC token.
    GatewayDisconnected,
}

/// A ChatGPT-backed endpoint's account state (eve's `ChatGptEndpointState`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatGptEndpointState {
    /// The account is being probed.
    Checking,
    /// Usable.
    Ready,
    /// No session.
    SignedOut,
    /// The session needs re-authentication.
    ReauthRequired,
    /// The backend could not be reached.
    Unavailable,
}

/// eve's `formatModelSummary`: the one-line model summary grammar `slug@level ↯` shared by the
/// dev TUI's status line and the `/model` menu's Change model hint.
#[must_use]
pub fn format_model_summary(
    model: &str,
    reasoning: Option<&str>,
    fast_glyph: Option<&str>,
) -> String {
    let level = reasoning
        .map(|level| format!("@{level}"))
        .unwrap_or_default();
    let fast = fast_glyph
        .map(|glyph| format!(" {glyph}"))
        .unwrap_or_default();
    format!("{model}{level}{fast}")
}

/// Input to [`build_status_line`] (eve's `StatusLineInput`).
#[derive(Clone, Copy, Debug)]
pub struct StatusLineInput<'a> {
    /// Transient authored-source build state, independent of the server log filter.
    pub dev_build: Option<&'a DevBuildStatus>,
    /// Resolved model slug, e.g. `"anthropic/claude-sonnet-5"`; absent when `/eve/v1/info`
    /// failed.
    pub model: Option<&'a str>,
    /// Authored reasoning effort, rendered bold after the model id, e.g. `(xhigh)`.
    pub reasoning: Option<&'a str>,
    /// True when the Gateway priority tier is on; renders a `»fast` marker.
    pub fast_mode: bool,
    /// Transient dev-TUI log-display mode shown after a Ctrl+L cycle, e.g. `sandbox`. Rendered as
    /// a prominent leading `logs: <mode>` segment that survives width degradation and can stand
    /// alone; `None` once the hint times out.
    pub log_level: Option<LogDisplayMode>,
    /// Model endpoint readiness: external, ChatGPT, or AI Gateway connected/not-connected.
    pub endpoint: Option<&'a ModelEndpointStatus>,
    /// Workspace-scoped Vercel state; identity absent while unlinked or still resolving.
    pub vercel: Option<&'a VercelStatusSnapshot>,
    /// Remote server identity and its current connection/authentication state.
    pub remote: Option<&'a RemoteConnectionSnapshot>,
    /// The active theme.
    pub theme: &'a Theme,
    /// Available terminal width, in cells.
    pub width: usize,
}

/// eve's `renderModel`.
fn render_model(
    theme: &Theme,
    model: Option<&str>,
    reasoning: Option<&str>,
    fast_mode: bool,
    is_remote: bool,
) -> Option<Span<'static>> {
    let model = model?;
    let fast_glyph = if fast_mode {
        Some(theme.glyph.fast)
    } else {
        None
    };

    if is_remote {
        // Sanitize the untrusted remote id before appending suffixes, so its trailing whitespace
        // is trimmed instead of collapsing into an interior space ahead of the reasoning level.
        let sanitized_model = sanitize_remote_text(model);
        let summary = format_model_summary(&sanitized_model, reasoning, fast_glyph);
        let plain = sanitize_remote_text(&summary);
        return Some(theme.dim(plain));
    }
    Some(theme.dim(format_model_summary(model, reasoning, fast_glyph)))
}

/// eve's `stripAnsi(text).replace(/\s+/gu, " ").trim()`, applied to text that may originate from
/// an untrusted remote peer.
fn sanitize_remote_text(text: &str) -> String {
    strip_terminal_controls(&remove_ansi_sequences(text))
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// eve's `stripAnsi`'s CSI/OSC removal half (the control-character half is
/// [`strip_terminal_controls`]).
fn remove_ansi_sequences(text: &str) -> String {
    static CSI: LazyLock<Regex> =
        LazyLock::new(|| Regex::new("\u{1b}\\[[0-?]*[ -/]*[@-~]").unwrap());
    static OSC: LazyLock<Regex> =
        LazyLock::new(|| Regex::new("\u{1b}\\][^\u{1b}\u{7}]*(?:\u{7}|\u{1b}\\\\)").unwrap());
    let without_csi = CSI.replace_all(text, "");
    OSC.replace_all(&without_csi, "").into_owned()
}

/// Provider slugs whose display name differs from the AI SDK's identifier (eve's
/// `EXTERNAL_PROVIDER_DISPLAY_NAMES`).
///
/// `chatgpt()` wraps the Codex backend; what the user connected is their ChatGPT subscription, so
/// the bar names that, not the transport.
const EXTERNAL_PROVIDER_DISPLAY_NAMES: &[(&str, &str)] = &[("codex", "chatgpt-sub")];

/// eve's `renderEndpoint`.
fn render_endpoint(
    theme: &Theme,
    endpoint: Option<&ModelEndpointStatus>,
    is_remote: bool,
    vercel: Option<&VercelStatusSnapshot>,
) -> Option<Vec<Span<'static>>> {
    if is_remote {
        return None;
    }
    let endpoint = endpoint?;
    Some(match endpoint {
        ModelEndpointStatus::External { provider } => {
            let display = EXTERNAL_PROVIDER_DISPLAY_NAMES
                .iter()
                .find(|(slug, _)| slug == provider)
                .map_or(provider.as_str(), |(_, name)| name);
            // The `⌝` mark stays at the terminal's default foreground — full intensity on any
            // theme — while the clause around it is dim.
            vec![
                theme.dim(display.to_string()),
                Span::raw(theme.glyph.external),
            ]
        }
        ModelEndpointStatus::ChatGpt { state } => match state {
            ChatGptEndpointState::Ready => {
                vec![theme.dim("chatgpt-sub"), Span::raw(theme.glyph.external)]
            }
            ChatGptEndpointState::Checking => vec![theme.dim("chatgpt-sub checking…")],
            ChatGptEndpointState::SignedOut | ChatGptEndpointState::ReauthRequired => {
                vec![theme.yellow(format!(
                    "{} chatgpt-sub login · /login",
                    theme.glyph.warning
                ))]
            }
            ChatGptEndpointState::Unavailable => {
                vec![theme.yellow(format!("{} chatgpt-sub unavailable", theme.glyph.warning))]
            }
        },
        ModelEndpointStatus::GatewayDisconnected => {
            vec![theme.yellow(format!("{} ai-gateway", theme.glyph.warning))]
        }
        ModelEndpointStatus::GatewayConnected { credential, .. } => match credential {
            GatewayCredential::ApiKey => clause(theme, "ai-gateway", "(api-key)"),
            GatewayCredential::OAuth => {
                let slug = vercel.and_then(|snapshot| snapshot.model_team_slug.as_deref());
                let text = match slug {
                    Some(slug) => format!("Vercel · {slug}"),
                    None => "Vercel".to_string(),
                };
                vec![theme.dim(text)]
            }
            GatewayCredential::Oidc => {
                let project_name = vercel
                    .and_then(|snapshot| snapshot.identity.as_ref())
                    .map(|identity| identity.project_name.as_str());
                let scope = match project_name {
                    Some(name) => format!("oidc:{name}"),
                    None => "oidc".to_string(),
                };
                clause(theme, "ai-gateway", &format!("({scope})"))
            }
        },
    })
}

/// `${name}${c.dim(suffix)}` (eve's inline `clause` helper).
fn clause(theme: &Theme, name: &str, suffix: &str) -> Vec<Span<'static>> {
    vec![Span::raw(name.to_string()), theme.dim(suffix.to_string())]
}

/// The sum of [`visible_length`] over `spans` (eve's `visibleLength` applied to a composed
/// segment).
fn segment_width(spans: &[Span<'static>]) -> usize {
    spans
        .iter()
        .map(|span| visible_length(span.content.as_ref()))
        .sum()
}

/// eve's `buildStatusLine`: builds model and connection segments, preserving the remote badge at
/// narrow widths.
#[must_use]
pub fn build_status_line(input: &StatusLineInput<'_>) -> Option<Line<'static>> {
    let theme = input.theme;
    let width = input.width;
    let is_remote = input.remote.is_some();

    let dev_build = input
        .dev_build
        .map(|status| format_dev_build_status(status, theme));
    let log_level = input
        .log_level
        .map(|mode| vec![theme.cyan(format!("logs: {mode}"))]);
    let model = render_model(
        theme,
        input.model,
        input.reasoning,
        input.fast_mode,
        is_remote,
    )
    .map(|span| vec![span]);
    let remote_status = input
        .remote
        .map(|snapshot| format_remote_status(snapshot, theme));
    let endpoint = render_endpoint(theme, input.endpoint, is_remote, input.vercel);

    let leading = remote_status.as_ref().map(|status| status.full.clone());
    let badge = remote_status.as_ref().map(|status| status.badge.clone());

    let compose = |target: Option<&[Span<'static>]>,
                   segments: &[Option<Vec<Span<'static>>>]|
     -> Vec<Span<'static>> {
        let mut body: Vec<Span<'static>> = Vec::new();
        let mut first = true;
        for segment in segments.iter().flatten() {
            if !first {
                body.push(theme.dim(" · "));
            }
            first = false;
            body.extend(segment.clone());
        }
        let Some(target) = target else {
            return body;
        };
        if body.is_empty() {
            return target.to_vec();
        }
        let mut out = target.to_vec();
        out.push(Span::raw(" "));
        out.extend(body);
        out
    };

    let left_variants: Vec<Vec<Span<'static>>> = vec![
        compose(
            leading.as_deref(),
            &[log_level.clone(), model.clone(), endpoint.clone()],
        ),
        compose(leading.as_deref(), &[log_level.clone(), model.clone()]),
        compose(leading.as_deref(), std::slice::from_ref(&log_level)),
        compose(badge.as_deref(), std::slice::from_ref(&log_level)),
        compose(badge.as_deref(), &[]),
    ];

    if let Some(dev_build) = dev_build {
        for left in &left_variants {
            let left_width = segment_width(left);
            let right_width = segment_width(&dev_build);
            let gap = if left_width > 0 { 2 } else { 0 };
            if left_width + gap + right_width > width {
                continue;
            }
            let mut spans = left.clone();
            spans.push(Span::raw(" ".repeat(width - left_width - right_width)));
            spans.extend(dev_build.clone());
            return Some(Line::from(spans));
        }
        return Some(clip_visible(&Line::from(dev_build), width));
    }

    if left_variants[0].is_empty() {
        return None;
    }
    for variant in &left_variants {
        if !variant.is_empty() && segment_width(variant) <= width {
            return Some(Line::from(variant.clone()));
        }
    }
    // Later variants can be empty, for example when a badge-only line has no hint. At least one
    // is guaranteed non-empty: `left_variants[0]` was checked above.
    let narrowest = left_variants
        .iter()
        .rev()
        .find(|variant| !variant.is_empty())
        .expect("left_variants[0] was already checked non-empty");
    Some(clip_visible(&Line::from(narrowest.clone()), width))
}

/// The remote badge and its full (badge + suffix) rendering (eve's inline return type of
/// `formatRemoteStatus`).
struct RemoteStatus {
    /// The badge, plus a trailing state suffix when the state has one.
    full: Vec<Span<'static>>,
    /// The badge alone.
    badge: Vec<Span<'static>>,
}

/// eve's `formatRemoteStatus`.
fn format_remote_status(snapshot: &RemoteConnectionSnapshot, theme: &Theme) -> RemoteStatus {
    let label = match &snapshot.deployment {
        None => remote_host(&snapshot.target),
        Some(deployment) => format!("{} ({})", deployment.project_name, deployment.environment),
    };
    let arrow = if theme.unicode { "↗" } else { "->" };
    let badge = format_remote_badge(&format!(" {arrow} {label} "), &snapshot.connection, theme);
    // The badge carries its own trailing pad, so one space reads as a column gap.
    let suffix: Option<Span<'static>> = match &snapshot.connection {
        RemoteConnectionState::Checking => Some(theme.dim("Checking access…")),
        RemoteConnectionState::Ready { .. } => None,
        RemoteConnectionState::AuthRequired { .. } => Some(theme.yellow("Authenticate via OIDC")),
        RemoteConnectionState::Authenticating { .. } => Some(theme.dim("Authenticating via OIDC…")),
        RemoteConnectionState::AuthFailed { .. } => Some(theme.yellow("Authentication failed")),
        RemoteConnectionState::Unavailable { .. } => Some(theme.yellow("Remote unavailable")),
    };

    let full = match suffix {
        None => badge.clone(),
        Some(suffix_span) => {
            let mut full = badge.clone();
            full.push(Span::raw(" "));
            full.push(suffix_span);
            full
        }
    };
    RemoteStatus { full, badge }
}

/// eve's `formatRemoteBadge`.
fn format_remote_badge(
    label: &str,
    state: &RemoteConnectionState,
    theme: &Theme,
) -> Vec<Span<'static>> {
    let color = match state {
        RemoteConnectionState::Checking => theme.colors.gray,
        RemoteConnectionState::Ready { .. } => theme.colors.blue,
        RemoteConnectionState::Unavailable { .. }
        | RemoteConnectionState::AuthRequired { .. }
        | RemoteConnectionState::Authenticating { .. }
        | RemoteConnectionState::AuthFailed { .. } => theme.colors.yellow,
    };
    let style = combine(theme.colors.inverse, color);
    vec![Span::styled(label.to_string(), style)]
}

/// Merges two independent style facets (a modifier-only style and a color-only style) into one
/// flat [`Style`] — the structural equivalent of eve's nested `c.inverse(c.color(text))` string
/// composition.
fn combine(modifier_style: Style, color_style: Style) -> Style {
    color_style.add_modifier(modifier_style.add_modifier)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_connection_types::{RemoteAuthChallenge, ResolvedDeploymentIdentity};
    use crate::target::{DevelopmentTargetBase, DevelopmentTuiTarget};
    use crate::vercel_status::ProjectIdentity;

    fn plain() -> Theme {
        crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    fn color() -> Theme {
        Theme::new()
    }

    fn ascii() -> Theme {
        crate::theme::create_theme(crate::theme::CreateThemeOptions {
            color: false,
            unicode: false,
        })
    }

    fn identity(project_name: &str) -> VercelStatusSnapshot {
        VercelStatusSnapshot {
            identity: Some(ProjectIdentity {
                project_name: project_name.to_string(),
            }),
            model_team_slug: None,
        }
    }

    fn connected_oidc() -> ModelEndpointStatus {
        ModelEndpointStatus::GatewayConnected {
            credential: GatewayCredential::Oidc,
            team: None,
        }
    }

    fn remote_target() -> DevelopmentTuiTarget {
        DevelopmentTuiTarget::Remote(DevelopmentTargetBase {
            server_url: "https://vpoke.playground-vercel.tools".to_string(),
            workspace_root: "/tmp/weather-agent".to_string(),
            agent_root: None,
        })
    }

    fn remote(connection: RemoteConnectionState) -> RemoteConnectionSnapshot {
        RemoteConnectionSnapshot {
            target: match remote_target() {
                DevelopmentTuiTarget::Remote(base) => base,
                DevelopmentTuiTarget::Local(_) => unreachable!(),
            },
            connection,
            deployment: None,
        }
    }

    fn deployed_remote(connection: RemoteConnectionState) -> RemoteConnectionSnapshot {
        let mut snapshot = remote(connection);
        snapshot.deployment = Some(ResolvedDeploymentIdentity {
            owner_id: "team_acme".to_string(),
            project_id: "prj_inbound".to_string(),
            project_name: "inbound".to_string(),
            environment: "production".to_string(),
        });
        snapshot
    }

    fn line_text(line: &Line<'_>) -> String {
        line.to_string()
    }

    #[test]
    fn shows_a_vercel_team_slug_without_a_local_port_or_routing_prose() {
        let theme = plain();
        let vercel = VercelStatusSnapshot {
            identity: None,
            model_team_slug: Some("acme".to_string()),
        };
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt-5.6-luna-fast"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::GatewayConnected {
                credential: GatewayCredential::OAuth,
                team: Some("team_internal".to_string()),
            }),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&line), "openai/gpt-5.6-luna-fast · Vercel · acme");
    }

    #[test]
    fn omits_raw_team_ids_while_the_slug_is_unavailable() {
        let theme = plain();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::GatewayConnected {
                credential: GatewayCredential::OAuth,
                team: Some("team_internal".to_string()),
            }),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&line), "m · Vercel");
    }

    #[test]
    fn renders_all_segments_in_order_with_dot_separators() {
        let theme = plain();
        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("anthropic/claude-sonnet-5"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(
            line_text(&line),
            "anthropic/claude-sonnet-5 · ai-gateway(oidc:my-agent)"
        );
    }

    #[test]
    fn folds_the_reasoning_level_and_fast_mode_marker_into_the_model_segment() {
        let theme = plain();
        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("xai/grok-4.5"),
            reasoning: Some("xhigh"),
            fast_mode: true,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(
            line_text(&line),
            "xai/grok-4.5@xhigh ↯ · ai-gateway(oidc:my-agent)"
        );
    }

    #[test]
    fn dims_the_whole_model_segment_reasoning_level_and_fast_marker_included() {
        let theme = color();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("xai/grok-4.5"),
            reasoning: Some("xhigh"),
            fast_mode: true,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        let model_span = line
            .spans
            .iter()
            .find(|span| span.content.as_ref() == "xai/grok-4.5@xhigh ↯")
            .expect("model span");
        assert_eq!(model_span.style, theme.colors.dim);
    }

    /// eve's "dims the model segment": with an endpoint and Vercel identity present, only the
    /// model span is dimmed (no reasoning level or fast marker in play here).
    #[test]
    fn dims_the_model_segment() {
        let theme = color();
        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("anthropic/claude-sonnet-5"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        let model_span = line
            .spans
            .iter()
            .find(|span| span.content.as_ref() == "anthropic/claude-sonnet-5")
            .expect("model span");
        assert_eq!(model_span.style, theme.colors.dim);
    }

    #[test]
    fn renders_the_fast_marker_with_ascii_glyphs_when_unicode_is_unavailable() {
        let theme = ascii();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("xai/grok-4.5"),
            reasoning: None,
            fast_mode: true,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&line), "xai/grok-4.5 >>");
    }

    #[test]
    fn strips_terminal_controls_from_a_remote_model_id() {
        let theme = plain();
        let snapshot = remote(RemoteConnectionState::Ready {
            info: None,
            warning: None,
        });
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt\u{1b}[31m-5\n"),
            reasoning: Some("high"),
            fast_mode: true,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&snapshot),
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(
            line_text(&line),
            " ↗ vpoke.playground-vercel.tools  openai/gpt-5@high ↯"
        );
    }

    #[test]
    fn folds_the_linked_project_name_into_the_connected_gateway_label() {
        let theme = plain();
        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let with_project = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&with_project), "m · ai-gateway(oidc:my-agent)");

        let no_project = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&no_project), "m · ai-gateway(oidc)");
    }

    #[test]
    fn right_aligns_monochrome_build_status_and_preserves_it_at_narrow_widths() {
        let theme = color();
        let status = |phase: DevBuildPhase, width: usize| -> Line<'static> {
            let dev_build = DevBuildStatus {
                phase,
                summary: "agent/instructions.md changed".to_string(),
            };
            build_status_line(&StatusLineInput {
                dev_build: Some(&dev_build),
                model: Some("anthropic/claude-sonnet-5"),
                reasoning: None,
                fast_mode: false,
                log_level: None,
                endpoint: None,
                vercel: None,
                remote: None,
                theme: &theme,
                width,
            })
            .unwrap()
        };

        let building = status(DevBuildPhase::Building, 120);
        let complete = status(DevBuildPhase::Complete, 120);
        assert!(line_text(&building).contains("anthropic/claude-sonnet-5"));
        assert!(line_text(&building).ends_with("▪ agent/instructions.md updating…"));
        assert!(line_text(&complete).ends_with("✓ agent/instructions.md updated"));
        assert_eq!(visible_length(&line_text(&complete)), 120);
        assert!(
            !complete
                .spans
                .iter()
                .any(|span| span.content.contains('✓') && span.style == theme.colors.green)
        );
        assert_eq!(
            line_text(&status(DevBuildPhase::Complete, 20)),
            "✓ agent/instructions"
        );
    }

    #[test]
    fn leads_with_the_transient_logs_hint_and_keeps_it_as_width_narrows() {
        let theme = plain();
        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let build = |width: usize| -> Option<Line<'static>> {
            build_status_line(&StatusLineInput {
                dev_build: None,
                model: Some("anthropic/claude-sonnet-5"),
                reasoning: None,
                fast_mode: false,
                log_level: Some(LogDisplayMode::Sandbox),
                endpoint: Some(&endpoint),
                vercel: Some(&vercel),
                remote: None,
                theme: &theme,
                width,
            })
        };

        let full = build(120).unwrap();
        assert!(line_text(&full).starts_with("logs: sandbox · "));
        assert_eq!(line_text(&build(13).unwrap()), "logs: sandbox");
    }

    #[test]
    fn renders_the_logs_hint_alone_at_a_bare_prompt() {
        let theme = plain();
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: Some(LogDisplayMode::None),
            endpoint: None,
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&line), "logs: none");
    }

    #[test]
    fn returns_none_when_every_segment_is_empty() {
        let theme = plain();
        let empty_input = StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        };
        assert!(build_status_line(&empty_input).is_none());

        let vercel = VercelStatusSnapshot {
            identity: None,
            model_team_slug: None,
        };
        let mut with_vercel = empty_input;
        with_vercel.vercel = Some(&vercel);
        assert!(build_status_line(&with_vercel).is_none());
    }

    #[test]
    fn drops_the_endpoint_then_the_model_as_the_width_narrows() {
        let theme = plain();
        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let build = |width: usize| -> Option<Line<'static>> {
            build_status_line(&StatusLineInput {
                dev_build: None,
                model: Some("anthropic/claude-sonnet-5"),
                reasoning: None,
                fast_mode: false,
                log_level: None,
                endpoint: Some(&endpoint),
                vercel: Some(&vercel),
                remote: None,
                theme: &theme,
                width,
            })
        };

        let full = build(200).unwrap();
        assert!(line_text(&full).contains("ai-gateway(oidc:my-agent)"));

        let no_endpoint = build(visible_length(&line_text(&full)) - 1).unwrap();
        assert!(!line_text(&no_endpoint).contains("ai-gateway"));
        assert!(line_text(&no_endpoint).contains("anthropic/claude-sonnet-5"));

        let no_model = build(visible_length(&line_text(&no_endpoint)) - 1).unwrap();
        assert!(!line_text(&no_model).contains("ai-gateway"));
    }

    #[test]
    fn renders_the_three_model_endpoint_states() {
        let theme = plain();

        let external = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("anthropic/claude-sonnet-5"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::External {
                provider: "anthropic".to_string(),
            }),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(
            line_text(&external),
            "anthropic/claude-sonnet-5 · anthropic⌝"
        );

        let vercel = identity("my-agent");
        let endpoint = connected_oidc();
        let linked = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&linked), "m · ai-gateway(oidc:my-agent)");

        let api_key_endpoint = ModelEndpointStatus::GatewayConnected {
            credential: GatewayCredential::ApiKey,
            team: None,
        };
        let api_key = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&api_key_endpoint),
            vercel: Some(&vercel),
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&api_key), "m · ai-gateway(api-key)");

        let chatgpt = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt-5.6-sol"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::ChatGpt {
                state: ChatGptEndpointState::Ready,
            }),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&chatgpt), "openai/gpt-5.6-sol · chatgpt-sub⌝");

        let chatgpt_login = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt-5.6-sol"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::ChatGpt {
                state: ChatGptEndpointState::ReauthRequired,
            }),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(
            line_text(&chatgpt_login),
            "openai/gpt-5.6-sol · ⚠ chatgpt-sub login · /login"
        );

        let not_connected = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::GatewayDisconnected),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&not_connected), "m · ⚠ ai-gateway");
    }

    #[test]
    fn paints_only_the_not_connected_endpoint_yellow() {
        let theme = color();
        let not_connected = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::GatewayDisconnected),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert!(
            not_connected
                .spans
                .iter()
                .any(|span| span.style == theme.colors.yellow
                    && span.content.as_ref() == format!("{} ai-gateway", theme.glyph.warning))
        );

        let endpoint = connected_oidc();
        let linked = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&endpoint),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert!(line_text(&linked).contains("ai-gateway(oidc)"));
        assert!(
            !linked
                .spans
                .iter()
                .any(|span| span.style == theme.colors.bold)
        );

        let external = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::External {
                provider: "codex".to_string(),
            }),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert!(line_text(&external).contains("chatgpt-sub⌝"));
        assert!(
            !external
                .spans
                .iter()
                .any(|span| span.style == theme.colors.bold)
        );
    }

    #[test]
    fn renders_ascii_glyphs_when_unicode_is_unavailable() {
        let theme = ascii();
        let gateway = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("m"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::GatewayDisconnected),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&gateway), "m · ! ai-gateway");

        let chatgpt = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt-5.6-sol"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::ChatGpt {
                state: ChatGptEndpointState::Ready,
            }),
            vercel: None,
            remote: None,
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(line_text(&chatgpt), "openai/gpt-5.6-sol · chatgpt-sub^");
    }

    #[test]
    fn renders_the_remote_badge_first_and_projects_each_authentication_state() {
        let theme = plain();
        let build = |connection: RemoteConnectionState| -> String {
            let snapshot = remote(connection);
            line_text(
                &build_status_line(&StatusLineInput {
                    dev_build: None,
                    model: None,
                    reasoning: None,
                    fast_mode: false,
                    log_level: None,
                    endpoint: None,
                    vercel: None,
                    remote: Some(&snapshot),
                    theme: &theme,
                    width: 120,
                })
                .unwrap(),
            )
        };

        assert_eq!(
            build(RemoteConnectionState::Checking),
            " ↗ vpoke.playground-vercel.tools  Checking access…"
        );
        assert_eq!(
            build(RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::EveOidc
            }),
            " ↗ vpoke.playground-vercel.tools  Authenticate via OIDC"
        );
        assert_eq!(
            build(RemoteConnectionState::Authenticating {
                challenge: RemoteAuthChallenge::EveOidc
            }),
            " ↗ vpoke.playground-vercel.tools  Authenticating via OIDC…"
        );
        assert_eq!(
            build(RemoteConnectionState::AuthFailed {
                challenge: RemoteAuthChallenge::EveOidc
            }),
            " ↗ vpoke.playground-vercel.tools  Authentication failed"
        );
        assert_eq!(
            build(RemoteConnectionState::Unavailable {
                failure: crate::remote_connection_types::RemoteRequestFailure {
                    code: None,
                    message: "offline".to_string(),
                },
            }),
            " ↗ vpoke.playground-vercel.tools  Remote unavailable"
        );

        let deployed = deployed_remote(RemoteConnectionState::Ready {
            info: None,
            warning: None,
        });
        let deployed_line = line_text(
            &build_status_line(&StatusLineInput {
                dev_build: None,
                model: None,
                reasoning: None,
                fast_mode: false,
                log_level: None,
                endpoint: None,
                vercel: None,
                remote: Some(&deployed),
                theme: &theme,
                width: 120,
            })
            .unwrap(),
        );
        assert_eq!(deployed_line, " ↗ inbound (production) ");
    }

    #[test]
    fn paints_the_remote_badge_from_its_connection_state() {
        let theme = color();
        let unavailable = remote(RemoteConnectionState::Unavailable {
            failure: crate::remote_connection_types::RemoteRequestFailure {
                code: None,
                message: "offline".to_string(),
            },
        });
        let disconnected = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&unavailable),
            theme: &theme,
            width: 120,
        })
        .unwrap();
        let auth_required = remote(RemoteConnectionState::AuthRequired {
            challenge: RemoteAuthChallenge::EveOidc,
        });
        let not_connected = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&auth_required),
            theme: &theme,
            width: 120,
        })
        .unwrap();
        let deployed = deployed_remote(RemoteConnectionState::Ready {
            info: None,
            warning: None,
        });
        let connected_line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&deployed),
            theme: &theme,
            width: 120,
        })
        .unwrap();

        let yellow_reversed = combine(theme.colors.inverse, theme.colors.yellow);
        let blue_reversed = combine(theme.colors.inverse, theme.colors.blue);
        assert!(
            disconnected
                .spans
                .iter()
                .any(|span| span.style == yellow_reversed
                    && span.content.contains("vpoke.playground-vercel.tools"))
        );
        assert!(
            not_connected
                .spans
                .iter()
                .any(|span| span.style == yellow_reversed)
        );
        assert!(
            connected_line
                .spans
                .iter()
                .any(|span| span.style == blue_reversed && span.content.contains("inbound"))
        );
    }

    #[test]
    fn omits_endpoint_status_for_a_remote_and_preserves_the_badge_as_width_narrows() {
        let theme = color();
        let deployed = deployed_remote(RemoteConnectionState::Ready {
            info: None,
            warning: None,
        });
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt-5.5"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: Some(&ModelEndpointStatus::GatewayDisconnected),
            vercel: None,
            remote: Some(&deployed),
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert!(!line_text(&line).contains("ai-gateway"));

        let plain_theme = plain();
        let narrow = build_status_line(&StatusLineInput {
            dev_build: None,
            model: Some("openai/gpt-5.5"),
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&deployed),
            theme: &plain_theme,
            width: 24,
        })
        .unwrap();
        assert_eq!(line_text(&narrow), " ↗ inbound (production) ");
    }

    #[test]
    fn closes_the_remote_badge_style_when_the_narrowest_variant_is_clipped() {
        let theme = color();
        let deployed = deployed_remote(RemoteConnectionState::Ready {
            info: None,
            warning: None,
        });
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&deployed),
            theme: &theme,
            width: 8,
        });
        assert!(line.is_some());
        assert_eq!(line_text(line.as_ref().unwrap()), " ↗ inbou");
    }

    #[test]
    fn keeps_dot_separators_when_unicode_is_unavailable() {
        let theme = ascii();
        let snapshot = remote(RemoteConnectionState::Checking);
        let line = build_status_line(&StatusLineInput {
            dev_build: None,
            model: None,
            reasoning: None,
            fast_mode: false,
            log_level: None,
            endpoint: None,
            vercel: None,
            remote: Some(&snapshot),
            theme: &theme,
            width: 120,
        })
        .unwrap();
        assert_eq!(
            line_text(&line),
            " -> vpoke.playground-vercel.tools  Checking access…"
        );
    }
}
