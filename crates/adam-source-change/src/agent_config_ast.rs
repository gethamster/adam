//! Locating and parsing the `adam::agent! { .. }` invocation.

use std::ops::Range;

use proc_macro2::{Delimiter, Span, TokenStream, TokenTree};
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::{Expr, Item, Token};

/// One `key: value` entry with source byte ranges.
#[derive(Clone, Debug)]
pub struct ConfigEntry {
    pub key: String,
    pub key_range: Range<usize>,
    pub value: ConfigValue,
    /// From the key start through the end of the value (excluding the separator comma).
    pub range: Range<usize>,
}

/// A parsed value.
#[derive(Clone, Debug)]
pub enum ConfigValue {
    Object(ConfigObject),
    Str {
        value: String,
        range: Range<usize>,
    },
    /// Any other expression, kept as source text.
    Expr {
        expr: Box<Expr>,
        range: Range<usize>,
    },
}

impl ConfigValue {
    pub fn range(&self) -> Range<usize> {
        match self {
            ConfigValue::Object(object) => object.range.clone(),
            ConfigValue::Str { range, .. } | ConfigValue::Expr { range, .. } => range.clone(),
        }
    }
}

/// A braced `{ key: value, ... }` block.
#[derive(Clone, Debug)]
pub struct ConfigObject {
    /// From the opening brace through the closing brace.
    pub range: Range<usize>,
    pub entries: Vec<ConfigEntry>,
}

impl ConfigObject {
    /// The entry for `key`; `Err` when the key is duplicated.
    pub fn find(&self, key: &str) -> Result<Option<&ConfigEntry>, String> {
        let matches: Vec<&ConfigEntry> = self
            .entries
            .iter()
            .filter(|entry| entry.key == key)
            .collect();
        if matches.len() > 1 {
            return Err(format!("`{key}` is defined more than once"));
        }
        Ok(matches.into_iter().next())
    }
}

/// A parsed `agent.rs`.
#[derive(Clone, Debug)]
pub struct ParsedAgentConfig {
    pub object: ConfigObject,
    pub file: syn::File,
}

/// Failure to locate or parse the agent config.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParseBail {
    pub reason: String,
    pub line: usize,
}

fn span_range(span: Span) -> Range<usize> {
    span.byte_range()
}

pub(crate) fn line_at(source: &str, offset: usize) -> usize {
    source[..offset.min(source.len())]
        .bytes()
        .filter(|byte| *byte == b'\n')
        .count()
        + 1
}

struct EntryList(Vec<RawEntry>);

struct RawEntry {
    key: String,
    key_span: Span,
    value: RawValue,
}

enum RawValue {
    Object(Span, Vec<RawEntry>),
    Expr(Box<Expr>),
}

impl Parse for EntryList {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let mut entries = Vec::new();
        while !input.is_empty() {
            let (key, key_span) = if input.peek(syn::LitStr) {
                let lit: syn::LitStr = input.parse()?;
                (lit.value(), lit.span())
            } else {
                let ident: syn::Ident = input.call(syn::ext::IdentExt::parse_any)?;
                (ident.to_string(), ident.span())
            };
            input.parse::<Token![:]>()?;
            let value = if input.peek(syn::token::Brace) {
                let content;
                let brace = syn::braced!(content in input);
                let inner: EntryList = content.parse()?;
                RawValue::Object(brace.span.join(), inner.0)
            } else {
                RawValue::Expr(Box::new(input.parse()?))
            };
            entries.push(RawEntry {
                key,
                key_span,
                value,
            });
            if input.is_empty() {
                break;
            }
            input.parse::<Token![,]>()?;
        }
        Ok(EntryList(entries))
    }
}

fn lower(entries: Vec<RawEntry>, source: &str) -> ConfigObjectEntries {
    entries
        .into_iter()
        .map(|entry| {
            let key_range = span_range(entry.key_span);
            let value = match entry.value {
                RawValue::Object(span, inner) => ConfigValue::Object(ConfigObject {
                    range: span_range(span),
                    entries: lower(inner, source),
                }),
                RawValue::Expr(expr) => {
                    let range = span_range(expr.span());
                    match &*expr {
                        Expr::Lit(lit) => match &lit.lit {
                            syn::Lit::Str(text)
                                if source
                                    .get(range.clone())
                                    .is_some_and(|raw| raw.starts_with('"')) =>
                            {
                                ConfigValue::Str {
                                    value: text.value(),
                                    range,
                                }
                            }
                            _ => ConfigValue::Expr { expr, range },
                        },
                        _ => ConfigValue::Expr { expr, range },
                    }
                }
            };
            let range = key_range.start..value.range().end;
            ConfigEntry {
                key: entry.key,
                key_range,
                value,
                range,
            }
        })
        .collect()
}

type ConfigObjectEntries = Vec<ConfigEntry>;

fn is_agent_macro(path: &syn::Path) -> bool {
    path.segments
        .last()
        .is_some_and(|segment| segment.ident == "agent")
}

/// Locates `adam::agent! { .. }` and parses its body.
pub fn parse_agent_config(source: &str) -> Result<ParsedAgentConfig, ParseBail> {
    let file = syn::parse_file(source).map_err(|error| ParseBail {
        reason: format!("agent.rs does not parse: {error}"),
        line: error.span().start().line.max(1),
    })?;
    let item = file.items.iter().find_map(|item| match item {
        Item::Macro(item) if is_agent_macro(&item.mac.path) => Some(item),
        _ => None,
    });
    let Some(item) = item else {
        return Err(ParseBail {
            reason: "no `adam::agent! { ... }` invocation found".into(),
            line: 1,
        });
    };
    if item.mac.delimiter_span_brace().is_none() {
        return Err(ParseBail {
            reason: "`adam::agent!` must use braces: `adam::agent! { ... }`".into(),
            line: line_at(source, span_range(item.mac.path.span()).start),
        });
    }
    let body: TokenStream = item.mac.tokens.clone();
    let entries: EntryList = syn::parse2(body).map_err(|error| ParseBail {
        reason: format!("agent config does not parse: {error}"),
        line: error.span().start().line.max(1),
    })?;
    let object_range = brace_range(&item.mac);
    Ok(ParsedAgentConfig {
        object: ConfigObject {
            range: object_range,
            entries: lower(entries.0, source),
        },
        file,
    })
}

trait MacroBrace {
    fn delimiter_span_brace(&self) -> Option<Span>;
}

impl MacroBrace for syn::Macro {
    fn delimiter_span_brace(&self) -> Option<Span> {
        match &self.delimiter {
            syn::MacroDelimiter::Brace(brace) => Some(brace.span.join()),
            _ => None,
        }
    }
}

fn brace_range(mac: &syn::Macro) -> Range<usize> {
    match &mac.delimiter {
        syn::MacroDelimiter::Brace(brace) => span_range(brace.span.join()),
        syn::MacroDelimiter::Paren(paren) => span_range(paren.span.join()),
        syn::MacroDelimiter::Bracket(bracket) => span_range(bracket.span.join()),
    }
}

/// The write-guard invariant: an edited source must still parse and still carry the
/// `adam::agent! { .. }` invocation. Returns the failure reason, or `None` when sound.
pub fn check_agent_config_source(source: &str) -> Option<String> {
    parse_agent_config(source).err().map(|bail| bail.reason)
}

/// Token-level helper: whether a token tree is a group with the given delimiter.
#[allow(dead_code)]
pub(crate) fn is_group(tree: &TokenTree, delimiter: Delimiter) -> bool {
    matches!(tree, TokenTree::Group(group) if group.delimiter() == delimiter)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested_config() {
        let source = "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n    limits: { session_timeout_ms: 10 },\n}\n";
        let parsed = parse_agent_config(source).unwrap();
        assert_eq!(parsed.object.entries.len(), 2);
        let model = parsed.object.find("model").unwrap().unwrap();
        match &model.value {
            ConfigValue::Str { value, range } => {
                assert_eq!(value, "anthropic/claude-sonnet-5");
                assert_eq!(&source[range.clone()], "\"anthropic/claude-sonnet-5\"");
            }
            other => panic!("{other:?}"),
        }
        let limits = parsed.object.find("limits").unwrap().unwrap();
        assert!(matches!(limits.value, ConfigValue::Object(_)));
        assert_eq!(
            &source[parsed.object.range.clone()].chars().next().unwrap(),
            &'{'
        );
    }

    #[test]
    fn bails_without_macro() {
        let bail = parse_agent_config("fn main() {}").unwrap_err();
        assert!(bail.reason.contains("no `adam::agent!"));
        let bail = parse_agent_config("adam::agent! {").unwrap_err();
        assert!(bail.reason.contains("does not parse"));
    }
}
