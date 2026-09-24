//! Rust-source AST scanning shared by [`crate::capability_requirements`].
//!
//! adam-extension is a Tier-1, discovery-only producer: it cannot execute authored Rust the way
//! eve's `compileToolEntry`/`extensionUsesState` do by actually loading the authored module. As a
//! documented substitute it parses each candidate module with `syn` (the same dependency
//! `adam-source-change` already uses for its own source-editing AST scans) and walks the full
//! `syn::File` — item macros, statement macros, and macros nested inside functions and modules —
//! looking for a macro invocation matching a target name. This is strictly stronger than a raw
//! text scan: a `dynamic!(...)` (or `context_key!(...)`) that appears only inside a `//` comment
//! or a string literal is never tokenized by `syn`, so it no longer false-positives, and macro
//! calls nested inside functions or submodules are still found because `syn::visit::Visit`
//! recurses into every item, block, and statement.
//!
//! What this does *not* attempt: resolving a macro invoked under a renamed alias
//! (`use adam::dynamic as d; d!(tools { .. })`) or through a re-exporting barrel module. eve's
//! `extensionUsesState` does track ESM re-export chains, but that is tractable there because
//! ECMAScript module resolution is a well-defined, file-path-based algorithm eve already
//! implements for bundling. Mirroring it here would mean implementing Rust's `mod`/`use`
//! resolution (crate-relative paths, `pub use` re-exports, `#[path]` attributes) — effectively a
//! partial `rustc` front end — for a producer-only, best-effort signal. A conservative match on
//! the macro path's last segment (so both `adam::dynamic!` and a plain `dynamic!` match) covers
//! the overwhelmingly common authoring pattern and keeps this crate's scope to parsing, not name
//! resolution.

use syn::visit::Visit;

/// Whether `source` contains a macro invocation, anywhere in the file (including inside function
/// bodies and nested modules), whose path's last segment is `macro_name` and — when `first_arg`
/// is given — whose first token is the identifier `first_arg`.
///
/// Source that fails to parse as a Rust file scans as "not found" rather than erroring:
/// capability derivation is a best-effort signal, not a compiler, and a module that doesn't even
/// parse can't be meaningfully asked whether it calls a particular macro.
pub fn source_calls_macro(source: &str, macro_name: &str, first_arg: Option<&str>) -> bool {
    let Ok(file) = syn::parse_file(source) else {
        return false;
    };
    struct Finder<'a> {
        macro_name: &'a str,
        first_arg: Option<&'a str>,
        found: bool,
    }
    impl<'ast> Visit<'ast> for Finder<'_> {
        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            if !self.found && macro_matches(node, self.macro_name, self.first_arg) {
                self.found = true;
            }
            syn::visit::visit_macro(self, node);
        }
    }
    let mut finder = Finder {
        macro_name,
        first_arg,
        found: false,
    };
    finder.visit_file(&file);
    finder.found
}

fn macro_matches(mac: &syn::Macro, name: &str, first_arg: Option<&str>) -> bool {
    let Some(last_segment) = mac.path.segments.last() else {
        return false;
    };
    if last_segment.ident != name {
        return false;
    }
    match first_arg {
        None => true,
        Some(expected) => matches!(
            mac.tokens.clone().into_iter().next(),
            Some(proc_macro2::TokenTree::Ident(ident)) if ident == expected
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_a_top_level_dynamic_call() {
        let source = r#"adam::dynamic!(tools { "session.started": |_, _| async { todo!() } });"#;
        assert!(source_calls_macro(source, "dynamic", Some("tools")));
        assert!(!source_calls_macro(source, "dynamic", Some("skills")));
    }

    #[test]
    fn finds_an_unqualified_dynamic_call() {
        let source = r#"dynamic!(skills { "turn.started": |_, _| async { todo!() } });"#;
        assert!(source_calls_macro(source, "dynamic", Some("skills")));
    }

    #[test]
    fn finds_a_call_nested_in_a_function() {
        let source = r#"
            pub fn build() -> adam::Export {
                mod inner {
                    pub fn nested() -> adam::Export {
                        adam::dynamic!(instructions { "step.started": |_, _| async { todo!() } })
                    }
                }
                inner::nested()
            }
        "#;
        assert!(source_calls_macro(source, "dynamic", Some("instructions")));
    }

    #[test]
    fn ignores_a_call_inside_a_comment() {
        let source = r#"
            // adam::dynamic!(tools { "session.started": |_, _| async { todo!() } });
            pub fn build() -> adam::Export { unimplemented!() }
        "#;
        assert!(!source_calls_macro(source, "dynamic", Some("tools")));
    }

    #[test]
    fn ignores_a_call_inside_a_string_literal() {
        let source = r#"
            pub const NOTE: &str = "adam::dynamic!(tools { .. })";
            pub fn build() -> adam::Export { unimplemented!() }
        "#;
        assert!(!source_calls_macro(source, "dynamic", Some("tools")));
    }

    #[test]
    fn unparsable_source_scans_as_not_found() {
        assert!(!source_calls_macro(
            "not { valid rust (",
            "dynamic",
            Some("tools")
        ));
    }

    #[test]
    fn finds_a_context_key_declaration() {
        let source = r#"
            adam_context::context_key!(pub static BUDGET: Budget = "my-agent.budget");
        "#;
        assert!(source_calls_macro(source, "context_key", None));
    }

    /// eve `internal/nitro/host/extension-state-usage.integration.test.ts`: "ignores an imported
    /// defineState that is never called". In Rust a macro can't be referenced as a bare value the
    /// way a JS import can: `source_calls_macro` only matches actual invocation nodes
    /// (`syn::Macro`), so importing the macro's path without invoking it can never false-positive.
    #[test]
    fn ignores_an_imported_macro_path_that_is_never_invoked() {
        let source = "use adam_context::context_key;\npub fn build() {}";
        assert!(!source_calls_macro(source, "context_key", None));
    }
}
