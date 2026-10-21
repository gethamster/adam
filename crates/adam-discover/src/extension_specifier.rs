//! Static extraction of the package a mount file re-exports (`discover/extension-specifier.ts`),
//! for both the TypeScript mount forms eve accepts and the Rust `adam::mount!` form.

use std::sync::LazyLock;

use regex::Regex;

use crate::module_grammar::ModuleGrammar;

static RE_EXPORT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"export\s*\{[^}]*\bdefault\b[^}]*\}\s*from\s*['"]([^'"]+)['"]"#)
        .expect("valid regex")
});
static FACTORY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"export\s+default\s+([A-Za-z_$][\w$]*)\s*[(;\n]").expect("valid regex")
});
static NAMED_IMPORT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"import\s*(?:[A-Za-z_$][\w$]*\s*,\s*)?\{([^}]*)\}\s*from\s*['"]([^'"]+)['"]"#)
        .expect("valid regex")
});
static RUST_MOUNT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"mount!\s*[\(\[\{]\s*(?:&\s*)?([A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*)",
    )
    .expect("valid regex")
});
static RUST_USE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"pub\s+use\s+([A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*)\s+as\s+__adam_default\s*;").expect("valid regex")
});

/// Statically extracts the extension package specifier a mount file resolves to, without importing
/// the module.
///
/// eve mount forms: `export { default } from "@acme/crm";`, `import { crm } from "@acme/crm";
/// export default crm({ ... });`, `import crm from "@acme/crm"; export default crm();`.
///
/// adam mount forms: `adam::mount!(acme_crm, { ... })`, `adam::mount!(acme_crm::extension)`, and
/// `pub use acme_crm::extension as __adam_default;`. The specifier is the Rust path (e.g.
/// `acme_crm::extension`); its first segment names the crate.
pub fn parse_extension_mount_specifier(grammar: &ModuleGrammar, source: &str) -> Option<String> {
    match grammar.layout {
        crate::module_grammar::PackageLayout::Node => parse_typescript_mount_specifier(source),
        crate::module_grammar::PackageLayout::Cargo { .. } => parse_rust_mount_specifier(source),
    }
}

/// The TypeScript mount grammar.
pub fn parse_typescript_mount_specifier(source: &str) -> Option<String> {
    if let Some(captures) = RE_EXPORT.captures(source) {
        return Some(captures[1].to_string());
    }

    let bound_name = FACTORY
        .captures(source)
        .map(|captures| captures[1].to_string())
        .or_else(|| emitted_default_binding(source))?;

    let default_import = Regex::new(&format!(
        r#"import\s+{}\s*(?:,\s*\{{[^}}]*\}})?\s*from\s*['"]([^'"]+)['"]"#,
        regex::escape(&bound_name)
    ))
    .expect("valid regex");
    if let Some(captures) = default_import.captures(source) {
        return Some(captures[1].to_string());
    }

    for captures in NAMED_IMPORT.captures_iter(source) {
        let clause = &captures[1];
        for entry in clause.split(',') {
            let parts: Vec<&str> = split_as(entry.trim());
            let local = parts.get(1).or(parts.first()).copied().unwrap_or("").trim();
            if local == bound_name {
                return Some(captures[2].to_string());
            }
        }
    }

    None
}

/// Resolves a compiled default export's own factory/import binding. This does not evaluate
/// authored code or select another, unrelated factory call in the same module.
fn emitted_default_binding(source: &str) -> Option<String> {
    static EXPORTS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"export\s*\{([^}]*)\}\s*(?:;|$)").expect("valid regex"));
    static DEFAULT_ALIAS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^([A-Za-z_$][\w$]*)\s+as\s+default$").expect("valid regex"));
    for exports in EXPORTS.captures_iter(source) {
        for entry in exports[1].split(',') {
            let Some(alias) = DEFAULT_ALIAS.captures(entry.trim()) else {
                continue;
            };
            let name = &alias[1];
            let declaration = Regex::new(&format!(
                r"\b(?:const|let|var)\s+{}\s*=\s*([A-Za-z_$][\w$]*)\s*(?:[;(]|$)",
                regex::escape(name)
            ))
            .expect("valid regex");
            return Some(
                declaration
                    .captures(source)
                    .map_or_else(|| name.to_string(), |value| value[1].to_string()),
            );
        }
    }
    None
}

fn split_as(entry: &str) -> Vec<&str> {
    static AS_SPLIT: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\s+as\s+").expect("valid regex"));
    AS_SPLIT.split(entry).collect()
}

/// The Rust mount grammar.
pub fn parse_rust_mount_specifier(source: &str) -> Option<String> {
    if let Some(captures) = RUST_MOUNT.captures(source) {
        let path = captures[1].to_string();
        if path != "crate" && path != "self" && path != "super" {
            return Some(path);
        }
    }
    RUST_USE
        .captures(source)
        .map(|captures| captures[1].to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emitted_default_exports_resolve_the_exported_binding_only() {
        for kind in ["const", "let", "var"] {
            let source = format!(
                "import{{config}}from\"./config.js\";import code from\"eve/extensions/code\";{kind} code_default=code({{github:config()}});export{{code_default as default}};"
            );
            assert_eq!(
                parse_typescript_mount_specifier(&source).as_deref(),
                Some("eve/extensions/code")
            );
        }
        assert_eq!(parse_typescript_mount_specifier("import{crm as mount}from\"@acme/crm\";const crm_default=mount({});export{crm_default as default};").as_deref(), Some("@acme/crm"));
        assert_eq!(
            parse_typescript_mount_specifier(
                "import crm from\"@acme/crm\";const other=crm({});const exported={};export{exported as default};"
            ),
            None
        );
    }

    #[test]
    fn emitted_identifier_defaults_follow_the_import_without_executing_it() {
        for source in [
            "import b from \"@acme/b\";\nvar b_default = b;\nexport { b_default as default };",
            "import b_default from \"@acme/b\";\nexport { b_default as default };",
        ] {
            assert_eq!(
                parse_typescript_mount_specifier(source).as_deref(),
                Some("@acme/b")
            );
        }
    }

    #[test]
    fn reads_a_bare_default_re_export() {
        assert_eq!(
            parse_typescript_mount_specifier(r#"export { default } from "@acme/crm";"#).as_deref(),
            Some("@acme/crm")
        );
    }

    #[test]
    fn reads_the_factory_form_with_a_named_import() {
        let source = "import { crm } from \"@acme/crm\";\nexport default crm({ apiKey: process.env.CRM_API_KEY });";
        assert_eq!(
            parse_typescript_mount_specifier(source).as_deref(),
            Some("@acme/crm")
        );
    }

    #[test]
    fn reads_the_factory_form_with_a_default_import() {
        let source = "import crm from \"@acme/crm\";\nexport default crm();";
        assert_eq!(
            parse_typescript_mount_specifier(source).as_deref(),
            Some("@acme/crm")
        );
    }

    #[test]
    fn resolves_the_aliased_named_import_that_binds_the_exported_value() {
        let source = "import { search } from \"eve/tools\";\nimport { crm as mount } from \"@acme/crm\";\nexport default mount({});";
        assert_eq!(
            parse_typescript_mount_specifier(source).as_deref(),
            Some("@acme/crm")
        );
    }

    #[test]
    fn does_not_confuse_an_unrelated_import_with_the_mounted_one() {
        let source =
            "import { z } from \"zod\";\nimport { crm } from \"@acme/crm\";\nexport default crm();";
        assert_eq!(
            parse_typescript_mount_specifier(source).as_deref(),
            Some("@acme/crm")
        );
    }

    #[test]
    fn preserves_a_specifier_that_contains_slashes() {
        assert_eq!(
            parse_typescript_mount_specifier(r#"export { default } from "@acme/crm/mount";"#)
                .as_deref(),
            Some("@acme/crm/mount")
        );
    }

    #[test]
    fn returns_none_when_no_mount_shape_is_present() {
        assert_eq!(
            parse_typescript_mount_specifier("export const value = 1;"),
            None
        );
    }

    #[test]
    fn reads_rust_mount_forms() {
        assert_eq!(
            parse_rust_mount_specifier("adam::mount!(acme_crm, { api_key: env(\"K\") })")
                .as_deref(),
            Some("acme_crm")
        );
        assert_eq!(
            parse_rust_mount_specifier("adam::mount!(acme_crm::extension)").as_deref(),
            Some("acme_crm::extension")
        );
        assert_eq!(
            parse_rust_mount_specifier("pub use acme_crm::extension as __adam_default;").as_deref(),
            Some("acme_crm::extension")
        );
        assert_eq!(parse_rust_mount_specifier("pub fn nothing() {}"), None);
    }
}
