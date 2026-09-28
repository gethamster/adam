//! Port of eve's `cli/dev/tui/flow-drawer.ts`: the shared framing a transient panel (a tool
//! approval, `/help`, `/info`) opens above the footer — a dim horizontal rule, the panel's own
//! rows, a closing rule, then dim control hints — so a request that needs the user's attention
//! reads as its own bordered surface instead of one more transcript row.

use ratatui::text::Line;

use crate::theme::Theme;

/// eve's `renderTransientDrawer` — `frameDrawer`'s divider/body/divider plus the dim control
/// hints, combined into the rows a footer extends directly (eve keeps `rows`/`controls` as two
/// arrays only so a caller can place its own status line between them; every caller in this
/// crate appends both immediately, so they are combined here).
#[must_use]
pub fn render_transient_drawer(
    body: &[Line<'static>],
    controls: &[&str],
    theme: &Theme,
    width: usize,
) -> Vec<Line<'static>> {
    let divider = Line::from(theme.dim(theme.glyph.dash.repeat(width.max(1))));
    let mut rows = Vec::with_capacity(body.len() + controls.len() + 4);
    rows.push(divider.clone());
    rows.push(Line::default());
    rows.extend(body.iter().cloned());
    rows.push(Line::default());
    rows.push(divider);
    for control in controls {
        rows.push(Line::from(vec![
            theme.plain_span("  "),
            theme.dim((*control).to_string()),
        ]));
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::theme::{CreateThemeOptions, create_theme};

    fn theme() -> Theme {
        create_theme(CreateThemeOptions {
            color: false,
            unicode: true,
        })
    }

    #[test]
    fn frames_the_body_with_dividers_and_appends_dim_controls() {
        let theme = theme();
        let body = vec![Line::from("hello")];
        let rows: Vec<String> = render_transient_drawer(&body, &["Esc to close"], &theme, 10)
            .into_iter()
            .map(|line| line.to_string())
            .collect();
        assert_eq!(
            rows,
            vec![
                "──────────".to_string(),
                String::new(),
                "hello".to_string(),
                String::new(),
                "──────────".to_string(),
                "  Esc to close".to_string(),
            ]
        );
    }
}
