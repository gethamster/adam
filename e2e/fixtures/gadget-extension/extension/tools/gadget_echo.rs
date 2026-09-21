use std::sync::LazyLock;

use adam::prelude::*;
use regex::Regex;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub message: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub message: String,
    pub reply: String,
}

/// Characters the npm `slugify` package's default options keep: word characters (`[A-Za-z0-9_]`),
/// whitespace, and its default punctuation allow-list `$*_+~.()'"!-:@`. Everything else is
/// stripped before whitespace collapsing — mirrors `slugify.js`'s default
/// `options.remove ?? /[^\w\s$*_+~.()'"!\-:@]+/g`.
static DISALLOWED_CHARS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"[^\w\s$*_+~.()'"!\-:@]+"#).expect("valid regex"));

/// Runs of whitespace, collapsed to a single replacement separator — mirrors `slugify.js`'s
/// `slug.replace(/\s+/g, replacement)`.
static WHITESPACE_RUN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\s+").expect("valid regex"));

/// Port of the npm `slugify` package's default behavior (`slugify(text)`, i.e.
/// `replacement: "-"`, `trim: true`, `lower: false`), as used by eve's `gadget_echo` tool.
///
/// Scope note: eve's `slugify.js` also ships a large built-in `charMap` that transliterates
/// hundreds of accented/non-Latin characters to ASCII before the allow-list filter runs (e.g.
/// `"é" -> "e"`, `"影師嗎" -> "ying shi ma"`). This fixture's tool only ever receives the plain
/// ASCII `message` strings its evals send, so that transliteration table — which has no adam/Rust
/// dependency available offline and is otherwise inert here — is intentionally not reproduced.
/// The default allow-list filter, trim, and single-separator whitespace-collapse (the parts that
/// actually affect this fixture's inputs/outputs) are ported exactly.
fn slugify(text: &str) -> String {
    let filtered = DISALLOWED_CHARS.replace_all(text, "");
    let trimmed = filtered.trim();
    WHITESPACE_RUN.replace_all(trimmed, "-").into_owned()
}

/// Port of eve's `gadget_echo` tool (`gadget-extension/extension/tools/gadget_echo.ts`): echoes
/// the input message alongside a deterministic `gadget-reply:<slug>` fixture value. Only call when
/// asked to echo.
#[adam::tool]
pub async fn gadget_echo(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let reply = format!("gadget-reply:{}", slugify(&input.message));
    Ok(Output {
        message: input.message,
        reply,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slugifies_like_the_npm_default() {
        assert_eq!(slugify("hello world"), "hello-world");
        assert_eq!(slugify("  hello   world  "), "hello-world");
        assert_eq!(slugify("Hello, World!"), "Hello-World!");
    }
}
