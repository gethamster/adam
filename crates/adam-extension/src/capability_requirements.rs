//! Port of `internal/nitro/host/extension-capability-requirements.ts`'s
//! `deriveExtensionCapabilityRequirements`: the minimal set of extension-facing capabilities one
//! authored extension tree needs, mapped to their current producer version via
//! `adam_discover::extension_compatibility::extension_capability_versions()`.
//!
//! eve derives "dynamic" kinds (`dynamic-tool`, `dynamic-skill`, `dynamic-instructions`) by
//! actually COMPILING each tool/skill/instructions module (`compileToolEntry` et al., which load
//! and execute the authored module to read its `kind` field) — genuine Tier-2 work. adam-extension
//! is a Tier-1, discovery-only producer (it must not depend on `adam-runtime`/`-session`/`-host`,
//! and `build_extension.rs` never runs `cargo build` on the extension), so it cannot execute
//! authored Rust. As a pragmatic, documented substitute — the same kind of substitute the state
//! capability below uses — this parses each module with `syn` and walks the AST (see
//! [`crate::ast_scan`]) for a `dynamic!(<kind> ...)` invocation (`adam-macros`' `expand_dynamic`,
//! which any `tools/`/`skills/`/`instructions/` file can call in place of a static definition).
//! Unlike a raw text scan, a `dynamic!` call that appears only inside a comment or a string
//! literal no longer false-positives, and calls nested inside functions or submodules are still
//! found. What is still a heuristic, and shared with eve's own limits, is name resolution: an
//! indirection (a module that re-exports someone else's `dynamic!` call, or invokes it under an
//! aliased macro name) is not followed — see [`crate::ast_scan`] for why. A stale/overly broad
//! `requires` entry only ever makes a distribution look for a *newer* capability contract than it
//! needs, which fails loudly at mount time rather than silently under-declaring.
//!
//! The "state" capability mirrors eve's `extensionUsesState`: adam's extension-facing durable-state
//! primitive is `adam_context::context_key!` (`crates/adam-context/src/key.rs`, documented as
//! "adam's equivalent of eve's `defineState`" in `docs/concepts/state.md`) — the doc comment that
//! used to live here claiming adam had no such primitive was stale. Detection walks every `.rs`
//! file under the manifest's (and every subagent's) `agent_root` — not just the modules the
//! manifest declares as tools/skills/instructions, since a state key can be declared from any
//! authored module and imported elsewhere, matching eve's whole-tree scan — looking via
//! [`crate::ast_scan`] for a `context_key!(...)` invocation.
//!
//! eve `internal/nitro/host/extension-state-usage.integration.test.ts` parity: `returns false for
//! a tree without state` is `tests::returns_false_for_a_tree_without_state` below; `ignores an
//! imported defineState that is never called` is
//! `ast_scan::tests::ignores_an_imported_macro_path_that_is_never_invoked`; `detects a direct
//! aliased import` is `ast_scan::tests::detects_a_direct_aliased_import` (same-file `use ... as
//! <alias>;` tracking); `ignores an unrelated local function named defineState` is
//! `ast_scan::tests::ignores_an_unrelated_local_macro_rules_of_the_same_name` (the Rust analogue of
//! a same-named unrelated local binding is a same-named local `macro_rules!` definition, which
//! shadows the imported macro of that name). The remaining four cases — `detects usage through a
//! local re-export barrel`, `detects usage through an aliased multi-hop barrel chain`, `` detects
//! usage through an `export *` barrel and a namespace import ``, and `detects an import-then-
//! re-export barrel` — are eve-only: they exercise eve's ECMAScript import/export barrel
//! resolution *across files* (re-export chains, `export *`, namespace imports), which needs
//! mapping Rust module paths to file paths (`mod` declarations, `#[path]`, crate-relative
//! `super`/`self`/`crate` paths) — a genuinely different capability (a module-graph resolver) than
//! this crate's per-file `syn` scan. adam-extension is a Tier-1, discovery-only producer that
//! deliberately never resolves Rust's module tree elsewhere in this crate either (its whole-tree
//! scan just walks directories, with no `mod`-file mapping at all), so building one only for this
//! signal would be a scope change beyond a test-parity port — see [`crate::ast_scan`]'s module doc
//! for the same-file/cross-file boundary.
//!
//! "config" is detected by checking whether `adam-extension.schema.json` exists next to the
//! extension crate's `Cargo.toml` — the exact file `adam-build`'s `extension_with()` already reads
//! (`crates/adam-build/src/lib.rs`'s `config_schema = read_optional(&manifest_dir.join(
//! "adam-extension.schema.json"))`), so this is not a new detection rule invented here.

use std::collections::BTreeSet;

use adam_definitions::source_ref::ModuleSourceRef;
use adam_discover::extension_compatibility::extension_capability_versions;
use adam_discover::manifest::{AgentSourceManifest, SkillSourceRef};
use adam_discover::path;
use adam_discover::project_source::{ProjectSource, ProjectSourceEntryKind};
use indexmap::IndexMap;

use crate::ast_scan::source_calls_macro;

fn collect_manifests(manifest: &AgentSourceManifest) -> Vec<&AgentSourceManifest> {
    let mut all = vec![manifest];
    for subagent in &manifest.subagents {
        all.extend(collect_manifests(&subagent.manifest));
    }
    all
}

/// Whether a module's source contains a `dynamic!(<kind> ...)` invocation. See the module doc
/// comment for why this is an AST scan rather than a compiled-module inspection.
fn module_is_dynamic(source: &dyn ProjectSource, module_path: &str, kind: &str) -> bool {
    let Ok(text) = source.read_text_file(module_path) else {
        return false;
    };
    source_calls_macro(&text, "dynamic", Some(kind))
}

fn config_schema_present(source: &dyn ProjectSource, crate_root: &str) -> bool {
    source.stat(&path::join2(crate_root, "adam-extension.schema.json"))
        == ProjectSourceEntryKind::File
}

/// Whether any `.rs` file under any of `agent_roots` calls `adam_context::context_key!`. See the
/// module doc comment: this is adam's parity implementation of eve's `extensionUsesState`.
fn extension_uses_state(source: &dyn ProjectSource, agent_roots: &BTreeSet<&str>) -> bool {
    for root in agent_roots {
        if collect_rust_files(source, root).iter().any(|file_path| {
            match source.read_text_file(file_path) {
                Ok(text) => source_calls_macro(&text, "context_key", None),
                Err(_) => false,
            }
        }) {
            return true;
        }
    }
    false
}

/// Recursively collects every `.rs` file under `directory`, without any intrinsic ordering.
fn collect_rust_files(source: &dyn ProjectSource, directory: &str) -> Vec<String> {
    let mut files = Vec::new();
    let Ok(entries) = source.read_directory(directory) else {
        return files;
    };
    for entry in entries {
        let entry_path = path::join2(directory, &entry.name);
        if entry.is_directory() {
            files.extend(collect_rust_files(source, &entry_path));
        } else if entry.is_file() && entry_path.ends_with(".rs") {
            files.push(entry_path);
        }
    }
    files
}

/// Derives only the extension-facing contracts one authored tree needs
/// (`deriveExtensionCapabilityRequirements`).
///
/// `crate_root` is the extension crate's directory (where `Cargo.toml` and, optionally,
/// `adam-extension.schema.json` live) — usually different from `manifest.agent_root`, the
/// authoring source root (`[package.metadata.adam.extension].source`).
pub fn derive_extension_capability_requirements(
    source: &dyn ProjectSource,
    crate_root: &str,
    manifest: &AgentSourceManifest,
) -> IndexMap<String, u64> {
    let manifests = collect_manifests(manifest);
    let mut required: BTreeSet<&'static str> = BTreeSet::new();
    required.insert("extension");

    let module_path =
        |root: &str, module: &ModuleSourceRef| path::join2(root, &module.logical_path);

    if manifests.iter().any(|m| !m.tools.is_empty()) {
        required.insert("tool");
    }
    if manifests.iter().any(|m| {
        m.tools
            .iter()
            .any(|t| module_is_dynamic(source, &module_path(&m.agent_root, t), "tools"))
    }) {
        required.insert("dynamicTool");
    }

    if manifests.iter().any(|m| !m.channels.is_empty()) {
        required.insert("channel");
    }
    if manifests.iter().any(|m| !m.connections.is_empty()) {
        required.insert("connection");
    }
    if manifests.iter().any(|m| !m.hooks.is_empty()) {
        required.insert("hook");
    }
    if manifests.iter().any(|m| !m.schedules.is_empty()) {
        required.insert("schedule");
    }
    if manifests.iter().any(|m| !m.subagents.is_empty()) {
        required.insert("subagent");
    }

    if manifests.iter().any(|m| !m.skills.is_empty()) {
        required.insert("skill");
    }
    if manifests.iter().any(|m| {
        m.skills.iter().any(|skill| match skill {
            SkillSourceRef::Module(module) => {
                module_is_dynamic(source, &module_path(&m.agent_root, module), "skills")
            }
            SkillSourceRef::Markdown(_) | SkillSourceRef::Package(_) => false,
        })
    }) {
        required.insert("dynamicSkill");
    }

    if manifests.iter().any(|m| !m.instructions.is_empty()) {
        required.insert("instructions");
    }
    if manifests.iter().any(|m| {
        m.instructions.iter().any(|entry| {
            entry.as_module().is_some_and(|module| {
                module_is_dynamic(source, &module_path(&m.agent_root, module), "instructions")
            })
        })
    }) {
        required.insert("dynamicInstructions");
    }

    if config_schema_present(source, crate_root) {
        required.insert("config");
    }

    let agent_roots: BTreeSet<&str> = manifests.iter().map(|m| m.agent_root.as_str()).collect();
    if extension_uses_state(source, &agent_roots) {
        required.insert("state");
    }

    let versions = extension_capability_versions();
    required
        .into_iter()
        .filter_map(|capability| {
            versions
                .get(capability)
                .map(|version| (capability.to_string(), u64::from(*version)))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_definitions::source_ref::ModuleSourceRef as Module;
    use adam_discover::manifest::{CreateAgentSourceManifestInput, create_agent_source_manifest};
    use adam_discover::project_source::MemoryProjectSource;

    fn empty_manifest(agent_root: &str) -> AgentSourceManifest {
        create_agent_source_manifest(CreateAgentSourceManifestInput {
            agent_root: agent_root.to_string(),
            app_root: agent_root.to_string(),
            ..Default::default()
        })
    }

    #[test]
    fn requires_only_extension_for_an_empty_tree() {
        let source = MemoryProjectSource::from_files(Vec::<(String, String)>::new());
        let manifest = empty_manifest("/ext");
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert_eq!(requires.keys().collect::<Vec<_>>(), vec!["extension"]);
    }

    #[test]
    fn requires_tool_when_the_manifest_has_tools() {
        let source = MemoryProjectSource::from_files([(
            "/ext/tools/search.rs".to_string(),
            "adam::tool!(fn search() {})".to_string(),
        )]);
        let mut manifest = empty_manifest("/ext");
        manifest.tools = vec![Module::new("tools/search", "tools/search.rs")];
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(requires.contains_key("tool"));
        assert!(!requires.contains_key("dynamicTool"));
    }

    #[test]
    fn requires_dynamic_tool_when_a_tool_module_calls_dynamic() {
        let source = MemoryProjectSource::from_files([(
            "/ext/tools/search.rs".to_string(),
            "adam::dynamic!(tools { \"session.started\": |_, _| async { todo!() } });".to_string(),
        )]);
        let mut manifest = empty_manifest("/ext");
        manifest.tools = vec![Module::new("tools/search", "tools/search.rs")];
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(requires.contains_key("tool"));
        assert!(requires.contains_key("dynamicTool"));
    }

    #[test]
    fn requires_channel_only_for_a_channels_only_tree() {
        let source = MemoryProjectSource::from_files(Vec::<(String, String)>::new());
        let mut manifest = empty_manifest("/ext");
        manifest.channels = vec![Module::new("channels/web", "channels/web.rs")];
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        let keys: std::collections::BTreeSet<&str> = requires.keys().map(String::as_str).collect();
        assert_eq!(keys, ["channel", "extension"].into_iter().collect());
    }

    #[test]
    fn requires_config_when_the_schema_file_exists_next_to_the_crate() {
        let source = MemoryProjectSource::from_files([(
            "/ext/adam-extension.schema.json".to_string(),
            "{}".to_string(),
        )]);
        let manifest = empty_manifest("/ext/extension");
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(requires.contains_key("config"));
    }

    #[test]
    fn requires_state_when_a_declared_module_calls_context_key() {
        let source = MemoryProjectSource::from_files([(
            "/ext/tools/spend.rs".to_string(),
            [
                "adam_context::context_key!(pub static BUDGET: Budget = \"ext.budget\");",
                "pub fn spend() {}",
            ]
            .join("\n"),
        )]);
        let mut manifest = empty_manifest("/ext");
        manifest.tools = vec![Module::new("tools/spend", "tools/spend.rs")];
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(requires.contains_key("state"));
    }

    #[test]
    fn requires_state_when_an_undeclared_module_under_agent_root_calls_context_key() {
        // eve's `extensionUsesState` scans the whole authored tree, not just the modules the
        // manifest declares as tools/skills/instructions — a state key can be declared in a
        // shared `lib/` module and only imported elsewhere. Mirror that here: `lib/budget.rs`
        // is not referenced by any `ModuleSourceRef` on the manifest at all.
        let source = MemoryProjectSource::from_files([(
            "/ext/lib/budget.rs".to_string(),
            "adam_context::context_key!(pub static BUDGET: Budget = \"ext.budget\");".to_string(),
        )]);
        let manifest = empty_manifest("/ext");
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(requires.contains_key("state"));
    }

    #[test]
    fn requires_state_when_a_subagents_tree_calls_context_key() {
        let source = MemoryProjectSource::from_files([(
            "/ext/subagents/helper/lib/state.rs".to_string(),
            "adam_context::context_key!(pub static COUNT: u32 = \"helper.count\");".to_string(),
        )]);
        let mut manifest = empty_manifest("/ext");
        manifest.subagents = vec![adam_discover::manifest::create_local_subagent_source_ref(
            adam_discover::manifest::CreateLocalSubagentSourceRefInput {
                entry_path: "/ext/subagents/helper".to_string(),
                logical_path: "subagents/helper".to_string(),
                manifest: empty_manifest("/ext/subagents/helper"),
                root_path: "/ext/subagents/helper".to_string(),
                source_id: None,
                subagent_id: "helper".to_string(),
            },
        )];
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(requires.contains_key("state"));
    }

    #[test]
    fn ignores_context_key_appearing_only_in_a_comment_or_string() {
        let source = MemoryProjectSource::from_files([(
            "/ext/lib/budget.rs".to_string(),
            [
                "// adam_context::context_key!(pub static BUDGET: Budget = \"ext.budget\");",
                "pub const NOTE: &str = \"context_key!(pub static X: u8 = \\\"n\\\")\";",
            ]
            .join("\n"),
        )]);
        let manifest = empty_manifest("/ext");
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(!requires.contains_key("state"));
    }

    #[test]
    fn returns_false_for_a_tree_without_state() {
        let source = MemoryProjectSource::from_files([(
            "/ext/extension.rs".to_string(),
            "pub fn build() {}".to_string(),
        )]);
        let manifest = empty_manifest("/ext");
        let requires = derive_extension_capability_requirements(&source, "/ext", &manifest);
        assert!(!requires.contains_key("state"));
    }
}
