//! The authored-module grammar: which file extensions are modules, which files mark a project
//! root, and how packages are laid out. eve authors modules in TypeScript inside npm packages;
//! adam authors them in Rust inside cargo packages. Everything else about discovery is shared.

use std::collections::BTreeMap;

/// How mounted extension packages are located and described.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PackageLayout {
    /// `package.json` manifests resolved through `node_modules/` (eve).
    Node,
    /// `Cargo.toml` manifests resolved through a name → package-root map (adam).
    ///
    /// Keys are crate names with `-` normalized to `_`; values are absolute package roots. The
    /// build integration fills this from `cargo metadata`.
    Cargo { packages: BTreeMap<String, String> },
}

/// Module-language and package-layout parameters of the discovery grammar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModuleGrammar {
    /// Diagnostic label (`"eve"` or `"rust"`).
    pub name: &'static str,
    /// Supported authored module file extensions, in match precedence order.
    pub module_extensions: &'static [&'static str],
    /// Module extensions in the order diagnostics list them.
    pub display_extensions: &'static [&'static str],
    /// The extension diagnostics use as the canonical example (`.ts` / `.rs`).
    pub primary_extension: &'static str,
    /// Human name of the module language (`TypeScript` / `Rust`).
    pub language_name: &'static str,
    /// Files that mark a surrounding directory as an application root when paired with a
    /// top-level `agent/` directory.
    pub project_marker_file_names: &'static [&'static str],
    /// Generated directories discovery never descends into.
    pub generated_directory_names: &'static [&'static str],
    /// Package manifest file name (`package.json` / `Cargo.toml`).
    pub package_manifest_file_name: &'static str,
    /// Whether `.d.ts` declarations and `.map` source maps are recognized and ignored.
    pub ignores_declaration_files: bool,
    /// Package layout used to resolve mounted extensions.
    pub layout: PackageLayout,
}

impl ModuleGrammar {
    /// eve's grammar: TypeScript/JavaScript modules in npm packages.
    pub fn eve() -> Self {
        Self {
            name: "eve",
            module_extensions: &[".cts", ".mts", ".cjs", ".mjs", ".ts", ".js"],
            display_extensions: &[".ts", ".cts", ".mts", ".js", ".cjs", ".mjs"],
            primary_extension: ".ts",
            language_name: "TypeScript",
            project_marker_file_names: &["package.json", "vercel.json"],
            generated_directory_names: &[
                ".devtools",
                ".eve",
                ".next",
                ".output",
                ".vercel",
                "node_modules",
            ],
            package_manifest_file_name: "package.json",
            ignores_declaration_files: true,
            layout: PackageLayout::Node,
        }
    }

    /// adam's grammar: Rust modules in cargo packages.
    pub fn rust() -> Self {
        Self::rust_with_packages(BTreeMap::new())
    }

    /// adam's grammar with a crate-name → package-root map for extension resolution.
    pub fn rust_with_packages(packages: BTreeMap<String, String>) -> Self {
        Self {
            name: "rust",
            module_extensions: &[".rs"],
            display_extensions: &[".rs"],
            primary_extension: ".rs",
            language_name: "Rust",
            project_marker_file_names: &["Cargo.toml", "adam.toml"],
            generated_directory_names: &[".adam", ".devtools", ".eve", "node_modules", "target"],
            package_manifest_file_name: "Cargo.toml",
            ignores_declaration_files: false,
            layout: PackageLayout::Cargo { packages },
        }
    }

    /// Renders `"<base>.ts", "<base>.cts", ..., or "<base>.mjs"`-style lists for diagnostics.
    pub fn quoted_module_file_names(&self, base_name: &str) -> Vec<String> {
        self.display_extensions
            .iter()
            .map(|extension| format!("\"{base_name}{extension}\""))
            .collect()
    }

    /// `"<base>.ts", ..., or "<base>.mjs"` joined with an Oxford "or".
    pub fn module_file_name_alternatives(&self, base_name: &str) -> String {
        join_alternatives(&self.quoted_module_file_names(base_name))
    }

    /// `".ts", ".cts", ..., or ".mjs"` with the given leading extras (e.g. `".md"`).
    pub fn quoted_extension_alternatives(&self, leading: &[&str]) -> String {
        let mut items: Vec<String> = leading.iter().map(|item| format!("\"{item}\"")).collect();
        items.extend(
            self.display_extensions
                .iter()
                .map(|extension| format!("\"{extension}\"")),
        );
        join_alternatives(&items)
    }

    pub fn is_generated_directory_name(&self, name: &str) -> bool {
        self.generated_directory_names.contains(&name)
    }

    pub fn is_project_marker_file_name(&self, name: &str) -> bool {
        self.project_marker_file_names.contains(&name)
    }
}

impl Default for ModuleGrammar {
    fn default() -> Self {
        Self::rust()
    }
}

fn join_alternatives(items: &[String]) -> String {
    match items {
        [] => String::new(),
        [only] => only.clone(),
        [first, second] => format!("{first} or {second}"),
        _ => {
            let (last, head) = items.split_last().expect("non-empty");
            format!("{}, or {last}", head.join(", "))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_eve_alternatives_verbatim() {
        assert_eq!(
            ModuleGrammar::eve().module_file_name_alternatives("agent"),
            "\"agent.ts\", \"agent.cts\", \"agent.mts\", \"agent.js\", \"agent.cjs\", or \"agent.mjs\""
        );
        assert_eq!(
            ModuleGrammar::eve().quoted_extension_alternatives(&[".md"]),
            "\".md\", \".ts\", \".cts\", \".mts\", \".js\", \".cjs\", or \".mjs\""
        );
        assert_eq!(
            ModuleGrammar::rust().module_file_name_alternatives("agent"),
            "\"agent.rs\""
        );
    }
}
