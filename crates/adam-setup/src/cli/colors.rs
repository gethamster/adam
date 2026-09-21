//! ANSI color helpers (eve leans on `picocolors`; adam owns the escape codes).
//!
//! `PromptColors` is a capability so the rail renderers can be exercised
//! headlessly with [`NoColors`] and asserted on plain strings, exactly as eve's
//! tests inject a stub `pc`.

/// The palette used by every rail renderer.
pub trait PromptColors: Send + Sync {
    fn dim(&self, text: &str) -> String;
    fn bold(&self, text: &str) -> String;
    fn red(&self, text: &str) -> String;
    fn green(&self, text: &str) -> String;
    fn yellow(&self, text: &str) -> String;
    fn blue(&self, text: &str) -> String;
    fn cyan(&self, text: &str) -> String;
    fn gray(&self, text: &str) -> String;
    fn inverse(&self, text: &str) -> String;
    fn hidden(&self, text: &str) -> String;
    fn strikethrough(&self, text: &str) -> String;
    fn reset(&self, text: &str) -> String {
        text.to_string()
    }
}

/// The identity palette: renders plain text. Used by tests and by any
/// non-tty output stream.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoColors;

macro_rules! plain {
    ($($name:ident),* $(,)?) => {
        $(fn $name(&self, text: &str) -> String { text.to_string() })*
    };
}

impl PromptColors for NoColors {
    plain!(
        dim,
        bold,
        red,
        green,
        yellow,
        blue,
        cyan,
        gray,
        inverse,
        hidden,
        strikethrough
    );
}

/// The real ANSI palette.
#[derive(Debug, Default, Clone, Copy)]
pub struct AnsiColors;

fn wrap(open: &str, close: &str, text: &str) -> String {
    format!("\u{1b}[{open}m{text}\u{1b}[{close}m")
}

impl PromptColors for AnsiColors {
    fn dim(&self, text: &str) -> String {
        wrap("2", "22", text)
    }
    fn bold(&self, text: &str) -> String {
        wrap("1", "22", text)
    }
    fn red(&self, text: &str) -> String {
        wrap("31", "39", text)
    }
    fn green(&self, text: &str) -> String {
        wrap("32", "39", text)
    }
    fn yellow(&self, text: &str) -> String {
        wrap("33", "39", text)
    }
    fn blue(&self, text: &str) -> String {
        wrap("34", "39", text)
    }
    fn cyan(&self, text: &str) -> String {
        wrap("36", "39", text)
    }
    fn gray(&self, text: &str) -> String {
        wrap("90", "39", text)
    }
    fn inverse(&self, text: &str) -> String {
        wrap("7", "27", text)
    }
    fn hidden(&self, text: &str) -> String {
        wrap("8", "28", text)
    }
    fn strikethrough(&self, text: &str) -> String {
        wrap("9", "29", text)
    }
}

/// Strips every ANSI escape sequence from `text` (test helper).
pub fn strip_ansi(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if next.is_ascii_alphabetic() {
                    break;
                }
            }
            continue;
        }
        out.push(ch);
    }
    out
}
