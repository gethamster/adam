//! Port of eve's `cli/dev/tui/traces/trace-surfaces.ts`.
//!
//! Card surfaces for the `/traces` viewer, derived from the terminal's own background color (the
//! OSC 11 probe) so they look native in any theme: a dark background gets slightly lighter
//! bands, a light background slightly darker ones, and error bands blend toward red from either
//! side. When the terminal never answers the probe, the viewer falls back to gutter rails
//! (handled by callers; this module only derives the surfaces).
//!
//! eve composes these as raw ANSI truecolor opens (`ESC[48;2;…m` for a background, `ESC[38;2;…m`
//! for a foreground) plus a `SURFACE_CLOSE` reset shared by every band. adam renders through
//! `ratatui`, where each [`Span`] carries its own [`Style`] rather than opening and closing a
//! terminal mode, so there is no Rust equivalent of `SURFACE_CLOSE` to port: nothing "closes" a
//! `Style`, the next span simply carries a different one.

use ratatui::style::{Color, Style};
use ratatui::text::Span;

use crate::terminal_background::RgbColor;

// Blend fractions chosen to reproduce the viewer's original dark palette on a black background
// (header 22/22/22, body 36/36/36, error 69/32/37 and 58/26/31) so dark terminals look unchanged.
const HEADER_BLEND: f64 = 0.086;
const BODY_BLEND: f64 = 0.141;
const ERROR_HEADER_BLEND: f64 = 0.3;
const ERROR_BODY_BLEND: f64 = 0.25;
const ERROR_ACCENT: RgbColor = RgbColor {
    r: 230,
    g: 105,
    b: 123,
};
const WHITE: RgbColor = RgbColor {
    r: 255,
    g: 255,
    b: 255,
};
const BLACK: RgbColor = RgbColor { r: 0, g: 0, b: 0 };
/// How far muted text blends from the background toward the primary.
const MUTED_BLEND: f64 = 0.55;

/// Card surfaces for the `/traces` viewer (eve's `TraceViewerSurfaces`).
///
/// `header`/`body`/`error_header`/`error_body` are background-only styles for card bands.
/// `primary_text`/`muted_text` style text drawn over those bands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceViewerSurfaces {
    /// Card title band.
    pub header: Style,
    /// Card body band, slightly more elevated than the header.
    pub body: Style,
    /// Card title band for a trace that recorded an error.
    pub error_header: Style,
    /// Card body band for a trace that recorded an error.
    pub error_body: Style,
    primary_fg: Color,
    muted_fg: Color,
}

impl TraceViewerSurfaces {
    /// Style for primary text over the surfaces (card titles, selection bar, toast): truecolor
    /// white on dark backgrounds, truecolor black on light ones. The theme's fixed bright-white
    /// primary assumes a dark terminal and washes out on light backgrounds.
    ///
    /// eve's `TraceViewerSurfaces.primaryText`.
    #[must_use]
    pub fn primary_text(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), Style::new().fg(self.primary_fg))
    }

    /// Style for secondary text (control hints, header metadata, drawer labels): a truecolor
    /// grey blended from the probed background toward the primary, so muted text keeps
    /// guaranteed contrast on any background.
    ///
    /// eve's `TraceViewerSurfaces.mutedText`.
    #[must_use]
    pub fn muted_text(&self, text: impl Into<String>) -> Span<'static> {
        Span::styled(text.into(), Style::new().fg(self.muted_fg))
    }

    /// The [`Self::primary_text`] style alone, for callers (`trace_conversation`'s card titles)
    /// that combine it with further modifiers — e.g. bold — rather than wrapping already-styled
    /// text. Not part of eve's `TraceViewerSurfaces`, whose `primaryText`/`mutedText` compose
    /// ANSI strings directly; adam's `Style` is data it can combine, so this exposes the piece.
    #[must_use]
    pub fn primary_style(&self) -> Style {
        Style::new().fg(self.primary_fg)
    }

    /// The [`Self::muted_text`] style alone. See [`Self::primary_style`].
    #[must_use]
    pub fn muted_style(&self) -> Style {
        Style::new().fg(self.muted_fg)
    }
}

/// Derives the viewer's card surfaces from the terminal's background color.
///
/// Everything — bands and text styles alike — is truecolor: palette colors and dim emphasis are
/// theme-remappable, so a terminal like ghostty can render them without contrast against the
/// very background it reported. Truecolor is exempt from palette remapping and always lands as
/// derived.
///
/// eve's `deriveTraceViewerSurfaces`.
#[must_use]
pub fn derive_trace_viewer_surfaces(background: RgbColor) -> TraceViewerSurfaces {
    let dark = relative_luminance(background) < 0.5;
    let neutral = if dark { WHITE } else { BLACK };
    let primary_fg = to_color(neutral);
    let muted_fg = to_color(mix(background, neutral, MUTED_BLEND));
    TraceViewerSurfaces {
        header: background_style(mix(background, neutral, HEADER_BLEND)),
        body: background_style(mix(background, neutral, BODY_BLEND)),
        error_header: background_style(mix(background, ERROR_ACCENT, ERROR_HEADER_BLEND)),
        error_body: background_style(mix(background, ERROR_ACCENT, ERROR_BODY_BLEND)),
        primary_fg,
        muted_fg,
    }
}

fn background_style(color: RgbColor) -> Style {
    Style::new().bg(to_color(color))
}

fn to_color(color: RgbColor) -> Color {
    Color::Rgb(color.r, color.g, color.b)
}

fn mix(from: RgbColor, to: RgbColor, amount: f64) -> RgbColor {
    let blend = |a: u8, b: u8| -> u8 {
        (f64::from(a) + (f64::from(b) - f64::from(a)) * amount).round() as u8
    };
    RgbColor {
        r: blend(from.r, to.r),
        g: blend(from.g, to.g),
        b: blend(from.b, to.b),
    }
}

fn relative_luminance(color: RgbColor) -> f64 {
    (0.2126 * f64::from(color.r) + 0.7152 * f64::from(color.g) + 0.0722 * f64::from(color.b))
        / 255.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rgb(r: u8, g: u8, b: u8) -> RgbColor {
        RgbColor { r, g, b }
    }

    fn bg(color: (u8, u8, u8)) -> Style {
        Style::new().bg(Color::Rgb(color.0, color.1, color.2))
    }

    #[test]
    fn reproduces_the_original_dark_palette_on_a_black_background() {
        let surfaces = derive_trace_viewer_surfaces(rgb(0, 0, 0));
        assert_eq!(surfaces.header, bg((22, 22, 22)));
        assert_eq!(surfaces.body, bg((36, 36, 36)));
        assert_eq!(surfaces.error_header, bg((69, 32, 37)));
        assert_eq!(surfaces.error_body, bg((58, 26, 31)));
    }

    #[test]
    fn darkens_surfaces_on_a_light_background_instead_of_lightening() {
        let surfaces = derive_trace_viewer_surfaces(rgb(255, 255, 255));
        assert_eq!(surfaces.header, bg((233, 233, 233)));
        assert_eq!(surfaces.body, bg((219, 219, 219)));
        // Error bands blend toward the red accent from the light side: a soft pink instead of a
        // dark maroon.
        assert_eq!(surfaces.error_header, bg((248, 210, 215)));
        assert_eq!(surfaces.error_body, bg((249, 218, 222)));
    }

    #[test]
    fn styles_primary_text_for_contrast_white_on_dark_black_on_light() {
        let dark = derive_trace_viewer_surfaces(rgb(0, 0, 0));
        assert_eq!(
            dark.primary_text("assistant"),
            Span::styled("assistant", Style::new().fg(Color::Rgb(255, 255, 255)))
        );
        let light = derive_trace_viewer_surfaces(rgb(255, 255, 255));
        assert_eq!(
            light.primary_text("assistant"),
            Span::styled("assistant", Style::new().fg(Color::Rgb(0, 0, 0)))
        );
    }

    #[test]
    fn anchors_muted_text_as_a_truecolor_grey_blended_toward_the_primary() {
        let dark = derive_trace_viewer_surfaces(rgb(0, 0, 0));
        assert_eq!(
            dark.muted_text("hints"),
            Span::styled("hints", Style::new().fg(Color::Rgb(140, 140, 140)))
        );
        let light = derive_trace_viewer_surfaces(rgb(255, 255, 255));
        assert_eq!(
            light.muted_text("hints"),
            Span::styled("hints", Style::new().fg(Color::Rgb(115, 115, 115)))
        );
    }

    #[test]
    fn keys_the_blend_direction_on_perceived_luminance_not_raw_channels() {
        // A saturated blue reads dark despite a maxed channel: lighten it.
        let blue = derive_trace_viewer_surfaces(rgb(0, 0, 255));
        assert_eq!(blue.header, bg((22, 22, 255)));
        // A pale yellow reads light: darken it.
        let yellow = derive_trace_viewer_surfaces(rgb(255, 255, 200));
        assert_eq!(yellow.header, bg((233, 233, 183)));
    }
}
