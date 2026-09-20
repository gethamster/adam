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
//! capability below uses — this scans each module's raw source text for a literal `dynamic!(<kind>
//! ...)` invocation (`adam-macros`' `expand_dynamic`, which any `tools/`/`skills/`/`instructions/`
//! file can call in place of a static definition). This is a heuristic: it will miss an
//! indirection (a module that re-exports someone else's `dynamic!` call) and can false-positive on
//! a `dynamic!` call appearing only in a comment or string literal; both are acceptable given the
//! producer-only, best-effort nature of this signal (a stale/overly broad `requires` entry only
//! ever makes a distribution look for a *newer* capability contract than it needs, which fails
//! loudly at mount time rather than silently under-declaring).
//!
//! The "state" capability is not detected at all: eve's `extensionUsesState` does an AST scan for
//! durable-state API usage, but adam has no extension-facing durable-state API yet (grepped
//! `crates/adam-context` for anything resembling one — only session/task/channel/memory state
//! exist, none of it an authored-extension-facing "state" primitive). `state` therefore always
//! resolves to "not required" for now. This is a documented, honest gap, not a silent stub: once
//! `adam-runtime` grows an extension state primitive, this module gets one more text-scan arm
//! exactly like the dynamic-kind ones above.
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

fn collect_manifests(manifest: &AgentSourceManifest) -> Vec<&AgentSourceManifest> {
    let mut all = vec![manifest];
    for subagent in &manifest.subagents {
        all.extend(collect_manifests(&subagent.manifest));
    }
    all
}

/// Whether a module's source text contains a literal `dynamic!(<kind> ...)` invocation. See the
/// module doc comment for why this is a text scan rather than a compiled-module inspection.
fn module_is_dynamic(source: &dyn ProjectSource, module_path: &str, kind: &str) -> bool {
    let Ok(text) = source.read_text_file(module_path) else {
        return false;
    };
    let condensed: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    condensed.contains(&format!("dynamic!({kind}"))
        || condensed.contains(&format!("adam::dynamic!({kind}"))
}

fn config_schema_present(source: &dyn ProjectSource, crate_root: &str) -> bool {
    source.stat(&path::join2(crate_root, "adam-extension.schema.json"))
        == ProjectSourceEntryKind::File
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
    // "state" intentionally omitted — see module doc comment.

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
            "adam::dynamic!(tools { \"session.started\": |_, _| async { todo!() } })".to_string(),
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
}
