//! Port of eve's `cli/dev/tui/terminal-background.ts`.
//!
//! OSC 11 terminal-background probe: the query sequence and the reply parser.
//!
//! Terminals answer `ESC ] 11 ; ? BEL` with their default background color, which lets
//! full-screen views derive elevated surfaces from the user's own palette instead of hardcoding
//! one. The reply arrives on stdin as an OSC sequence (tokenized by the key reader); terminals
//! that don't support the query simply never answer, so callers must treat the color as
//! optional.

/// An sRGB color with 8-bit channels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RgbColor {
    /// Red.
    pub r: u8,
    /// Green.
    pub g: u8,
    /// Blue.
    pub b: u8,
}

/// Asks the terminal for its default background color (OSC 11 query).
pub const BACKGROUND_COLOR_QUERY: &str = "\x1b]11;?\x07";

/// eve's `parseBackgroundColorReply`: parses an OSC 11 reply payload
/// (`11;rgb:RRRR/GGGG/BBBB`) into 8-bit channels.
///
/// The X11 color spec allows 1–4 hex digits per channel; each is scaled by its own width.
/// Returns `None` for anything else.
#[must_use]
pub fn parse_background_color_reply(payload: &str) -> Option<RgbColor> {
    let trimmed = payload.trim();
    let rest = trimmed.strip_prefix("11;")?;
    let rest = rest
        .strip_prefix("rgb:")
        .or_else(|| rest.strip_prefix("RGB:"))?;
    let mut parts = rest.split('/');
    let r = parts.next()?;
    let g = parts.next()?;
    let b = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some(RgbColor {
        r: channel(r)?,
        g: channel(g)?,
        b: channel(b)?,
    })
}

/// One `[0-9a-f]{1,4}` channel, scaled from its own width to 8 bits.
fn channel(hex: &str) -> Option<u8> {
    if hex.is_empty() || hex.len() > 4 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let value = u32::from_str_radix(hex, 16).ok()?;
    let max = 16u32.pow(u32::try_from(hex.len()).ok()?) - 1;
    let scaled = (f64::from(value) / f64::from(max)) * 255.0;
    Some(scaled.round().clamp(0.0, 255.0) as u8)
}

/// Whether a background color is dark enough that light foregrounds read against it.
///
/// Relative luminance per WCAG; the TUI uses it to pick elevated-surface shades.
#[must_use]
pub fn is_dark(color: RgbColor) -> bool {
    let channel = |value: u8| {
        let normalized = f64::from(value) / 255.0;
        if normalized <= 0.039_28 {
            normalized / 12.92
        } else {
            ((normalized + 0.055) / 1.055).powf(2.4)
        }
    };
    let luminance =
        0.2126 * channel(color.r) + 0.7152 * channel(color.g) + 0.0722 * channel(color.b);
    luminance < 0.5
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_four_digit_channels() {
        assert_eq!(
            parse_background_color_reply("11;rgb:0000/0000/0000"),
            Some(RgbColor { r: 0, g: 0, b: 0 })
        );
        assert_eq!(
            parse_background_color_reply("11;rgb:ffff/ffff/ffff"),
            Some(RgbColor {
                r: 255,
                g: 255,
                b: 255
            })
        );
    }

    /// eve: "parses the common 16-bit-per-channel reply".
    #[test]
    fn parses_the_common_16_bit_per_channel_reply() {
        assert_eq!(
            parse_background_color_reply("11;rgb:1e1e/2a2a/3b3b"),
            Some(RgbColor {
                r: 30,
                g: 42,
                b: 59
            })
        );
        assert_eq!(
            parse_background_color_reply("11;rgb:0000/0000/0000"),
            Some(RgbColor { r: 0, g: 0, b: 0 })
        );
        assert_eq!(
            parse_background_color_reply("11;rgb:ffff/ffff/ffff"),
            Some(RgbColor {
                r: 255,
                g: 255,
                b: 255
            })
        );
    }

    /// eve: "scales each channel by its own hex width".
    #[test]
    fn scales_each_channel_by_its_own_width() {
        assert_eq!(
            parse_background_color_reply("11;rgb:ff/ff/ff"),
            Some(RgbColor {
                r: 255,
                g: 255,
                b: 255
            })
        );
        assert_eq!(
            parse_background_color_reply("11;rgb:f/f/f"),
            Some(RgbColor {
                r: 255,
                g: 255,
                b: 255
            })
        );
        assert_eq!(
            parse_background_color_reply("11;rgb:8/80/800"),
            Some(RgbColor {
                r: 136,
                g: 128,
                b: 128
            })
        );
    }

    /// eve: "rejects anything that is not an OSC 11 rgb reply".
    #[test]
    fn rejects_anything_that_is_not_an_osc_11_rgb_reply() {
        assert_eq!(parse_background_color_reply("10;rgb:0000/0000/0000"), None);
        assert_eq!(parse_background_color_reply("11;?"), None);
        assert_eq!(parse_background_color_reply("11;rgb:zz/zz/zz"), None);
        assert_eq!(parse_background_color_reply("11;rgb:00000/0000/0000"), None);
        assert_eq!(parse_background_color_reply(""), None);
    }

    #[test]
    fn rejects_anything_else() {
        assert_eq!(parse_background_color_reply("10;rgb:0/0/0"), None);
        assert_eq!(parse_background_color_reply("11;rgb:0/0"), None);
        assert_eq!(parse_background_color_reply("11;rgb:0/0/0/0"), None);
        assert_eq!(parse_background_color_reply("11;rgb:zz/0/0"), None);
        assert_eq!(parse_background_color_reply("11;rgb:00000/0/0"), None);
        assert_eq!(parse_background_color_reply(""), None);
    }

    #[test]
    fn dark_detection() {
        assert!(is_dark(RgbColor { r: 0, g: 0, b: 0 }));
        assert!(!is_dark(RgbColor {
            r: 255,
            g: 255,
            b: 255
        }));
    }

    #[test]
    fn query_is_the_osc_11_sequence() {
        assert_eq!(BACKGROUND_COLOR_QUERY, "\u{1b}]11;?\u{7}");
    }
}
