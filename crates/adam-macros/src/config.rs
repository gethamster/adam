//! A small `key: value` configuration grammar shared by the function-like macros.

use proc_macro2::{Span, TokenStream};
use syn::parse::{Parse, ParseStream};
use syn::{Expr, Ident, LitStr, Token, braced};

/// One configuration value.
pub enum ConfigValue {
    /// `{ key: value, ... }`
    Object(ConfigObject),
    /// Any expression, including literals.
    Expr(Expr),
}

impl ConfigValue {
    pub fn span(&self) -> Span {
        match self {
            ConfigValue::Object(object) => object.span,
            ConfigValue::Expr(expr) => syn::spanned::Spanned::span(expr),
        }
    }

    /// The string literal when the value is one.
    pub fn as_str_lit(&self) -> Option<&LitStr> {
        match self {
            ConfigValue::Expr(Expr::Lit(lit)) => match &lit.lit {
                syn::Lit::Str(s) => Some(s),
                _ => None,
            },
            _ => None,
        }
    }

    pub fn as_bool_lit(&self) -> Option<bool> {
        match self {
            ConfigValue::Expr(Expr::Lit(lit)) => match &lit.lit {
                syn::Lit::Bool(b) => Some(b.value),
                _ => None,
            },
            _ => None,
        }
    }

    pub fn expr(&self) -> syn::Result<&Expr> {
        match self {
            ConfigValue::Expr(expr) => Ok(expr),
            ConfigValue::Object(object) => Err(syn::Error::new(
                object.span,
                "expected an expression here, not a `{ .. }` block",
            )),
        }
    }
}

/// One `key: value` entry; keys are identifiers or string literals.
pub struct ConfigEntry {
    pub key: String,
    pub key_span: Span,
    pub value: ConfigValue,
}

/// `key: value, ...`
pub struct ConfigObject {
    pub span: Span,
    pub entries: Vec<ConfigEntry>,
}

impl ConfigObject {
    pub fn get(&self, key: &str) -> Option<&ConfigValue> {
        self.entries
            .iter()
            .find(|entry| entry.key == key)
            .map(|entry| &entry.value)
    }

    /// Errors on keys outside `allowed`, naming the closest match.
    pub fn reject_unknown(&self, allowed: &[&str], what: &str) -> syn::Result<()> {
        for entry in &self.entries {
            // A workspace subagent's `name` names the peer member (eve `defineWorkspaceAgent`),
            // not the definition itself, so it lists `name` among its keys.
            if entry.key == "name" && !allowed.contains(&"name") {
                return Err(syn::Error::new(
                    entry.key_span,
                    format!(
                        "{what} definitions have no `name`; identity is derived from the file path"
                    ),
                ));
            }
            if !allowed.contains(&entry.key.as_str()) {
                return Err(syn::Error::new(
                    entry.key_span,
                    format!(
                        "unknown {what} option `{}`; expected one of: {}",
                        entry.key,
                        allowed.join(", ")
                    ),
                ));
            }
        }
        let mut seen = std::collections::HashSet::new();
        for entry in &self.entries {
            if !seen.insert(entry.key.as_str()) {
                return Err(syn::Error::new(
                    entry.key_span,
                    format!("`{}` is defined more than once", entry.key),
                ));
            }
        }
        Ok(())
    }

    pub fn require(&self, key: &str, what: &str) -> syn::Result<&ConfigValue> {
        self.get(key)
            .ok_or_else(|| syn::Error::new(self.span, format!("{what} requires `{key}`")))
    }
}

impl Parse for ConfigObject {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let span = input.span();
        let mut entries = Vec::new();
        while !input.is_empty() {
            let (key, key_span) = if input.peek(LitStr) {
                let lit: LitStr = input.parse()?;
                (lit.value(), lit.span())
            } else {
                let ident: Ident = input.call(Ident::parse_any)?;
                (ident.to_string(), ident.span())
            };
            input.parse::<Token![:]>()?;
            let value = if input.peek(syn::token::Brace) {
                let content;
                let brace = braced!(content in input);
                let mut object: ConfigObject = content.parse()?;
                object.span = brace.span.join();
                ConfigValue::Object(object)
            } else {
                ConfigValue::Expr(input.parse()?)
            };
            entries.push(ConfigEntry {
                key,
                key_span,
                value,
            });
            if input.is_empty() {
                break;
            }
            input.parse::<Token![,]>()?;
        }
        Ok(ConfigObject { span, entries })
    }
}

/// Parses a braced or bare configuration object from a macro input.
pub fn parse_config(input: TokenStream) -> syn::Result<ConfigObject> {
    syn::parse2::<ConfigObject>(input)
}

/// `Some(<expr>.into())` for an optional string-ish field.
pub fn option_into(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote::quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote::quote!(::std::option::Option::Some((#expr).into()))
        }
    })
}

/// `Some(<expr>)` for an optional field taken verbatim.
pub fn option_verbatim(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote::quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote::quote!(::std::option::Option::Some(#expr))
        }
    })
}

use syn::ext::IdentExt;
