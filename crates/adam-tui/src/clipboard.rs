//! Port of eve's `cli/dev/tui/clipboard.ts`.
//!
//! Best-effort clipboard writes for the dev TUI: an OSC 52 escape sequence (which reaches the
//! user's terminal even over SSH, with tmux/screen passthrough) plus the platform's native
//! clipboard command as a fallback for terminals that reject OSC 52. Both paths fail silently —
//! copying is a convenience, never a hard dependency.
//!
//! eve reads `process.env`/`process.platform` directly; this crate forbids ambient environment
//! reads (rule: every such need goes through [`EnvReader`]), so [`clipboard_sequence`] and
//! [`clipboard_command`] take one explicitly, and `platform` stays a plain parameter exactly as
//! it already was in eve's own signature (`NodeJS.Platform`, e.g. `"darwin"`/`"linux"`/
//! `"win32"`) rather than something this module resolves itself.
//!
//! eve emits OSC 52 through the same raw terminal write the alt screen paints with; this module
//! never touches stdout itself; [`copy_text_to_clipboard`] hands the sequence to a
//! caller-supplied writer instead, matching eve's `writeTerminal` callback.
//!
//! `base64` is not a dependency of this crate, so the OSC 52 payload is base64-encoded by hand
//! below rather than pulling in a crate for one call site.

use std::io::Write as _;
use std::process::{Command, Stdio};

use crate::env::EnvReader;

const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard (padded) base64, matching Node's `Buffer.from(text, "utf8").toString("base64")`.
fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied();
        let b2 = chunk.get(2).copied();
        let word =
            (u32::from(b0) << 16) | (u32::from(b1.unwrap_or(0)) << 8) | u32::from(b2.unwrap_or(0));
        out.push(BASE64_ALPHABET[((word >> 18) & 0x3f) as usize] as char);
        out.push(BASE64_ALPHABET[((word >> 12) & 0x3f) as usize] as char);
        out.push(if b1.is_some() {
            BASE64_ALPHABET[((word >> 6) & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if b2.is_some() {
            BASE64_ALPHABET[(word & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// The OSC 52 sequence for `text`, wrapped for tmux/screen passthrough when present.
#[must_use]
pub fn clipboard_sequence(text: &str, env: &dyn EnvReader) -> String {
    let sequence = format!("\x1b]52;c;{}\x07", base64_encode(text.as_bytes()));
    let multiplexed = env.var("TMUX").is_some() || env.var("STY").is_some();
    if multiplexed {
        format!("\x1bPtmux;\x1b{sequence}\x1b\\")
    } else {
        sequence
    }
}

/// The native clipboard command for a platform, or `None` when unknown.
#[must_use]
pub fn clipboard_command(platform: &str, env: &dyn EnvReader) -> Option<Vec<String>> {
    match platform {
        "darwin" => Some(vec!["pbcopy".to_string()]),
        "linux" => Some(if env.var("WAYLAND_DISPLAY").is_some() {
            vec!["wl-copy".to_string()]
        } else {
            vec![
                "xclip".to_string(),
                "-selection".to_string(),
                "clipboard".to_string(),
            ]
        }),
        "win32" => Some(vec!["clip".to_string()]),
        _ => None,
    }
}

/// Copies `text` to the clipboard: emits OSC 52 through `write_terminal` (the same raw write
/// the alt screen paints with) and pipes the text into the platform clipboard command in the
/// background.
pub fn copy_text_to_clipboard(
    text: &str,
    platform: &str,
    env: &dyn EnvReader,
    write_terminal: &mut dyn FnMut(&str),
) {
    write_terminal(&clipboard_sequence(text, env));

    let Some(command) = clipboard_command(platform, env) else {
        return;
    };
    let Some((program, args)) = command.split_first() else {
        return;
    };

    // Native clipboard is a fallback; OSC 52 already went out, so any failure here is silent.
    if let Ok(mut child) = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        && let Some(mut stdin) = child.stdin.take()
    {
        let _ = stdin.write_all(text.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    #[test]
    fn encodes_the_text_as_base64_in_an_osc_52_write() {
        assert_eq!(
            clipboard_sequence("hello", &MapEnv::empty()),
            "\x1b]52;c;aGVsbG8=\x07"
        );
    }

    #[test]
    fn base64_pads_correctly_for_every_remainder() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
    }

    #[test]
    fn wraps_the_sequence_for_tmux_and_screen_passthrough() {
        let inner = clipboard_sequence("hi", &MapEnv::empty());
        let expected = format!("\x1bPtmux;\x1b{inner}\x1b\\");

        assert_eq!(
            clipboard_sequence(
                "hi",
                &MapEnv::empty().with("TMUX", "/tmp/tmux-1000/default")
            ),
            expected
        );
        assert_eq!(
            clipboard_sequence("hi", &MapEnv::empty().with("STY", "1234.pts-0")),
            expected
        );
    }

    #[test]
    fn picks_the_platform_clipboard_tool() {
        let env = MapEnv::empty();
        assert_eq!(
            clipboard_command("darwin", &env),
            Some(vec!["pbcopy".to_string()])
        );
        assert_eq!(
            clipboard_command("linux", &env),
            Some(vec![
                "xclip".to_string(),
                "-selection".to_string(),
                "clipboard".to_string()
            ])
        );
        assert_eq!(
            clipboard_command(
                "linux",
                &MapEnv::empty().with("WAYLAND_DISPLAY", "wayland-0")
            ),
            Some(vec!["wl-copy".to_string()])
        );
        assert_eq!(
            clipboard_command("win32", &env),
            Some(vec!["clip".to_string()])
        );
        assert_eq!(clipboard_command("freebsd", &env), None);
    }

    #[test]
    fn copy_always_emits_the_osc_52_sequence_even_without_a_native_command() {
        let env = MapEnv::empty();
        let mut written = String::new();
        copy_text_to_clipboard("secret", "freebsd", &env, &mut |chunk| {
            written.push_str(chunk)
        });
        assert_eq!(written, clipboard_sequence("secret", &env));
    }
}
