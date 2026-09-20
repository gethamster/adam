//! The linked manifest a build script generates into an agent binary (`module-map.mjs` replacement).

use crate::export::Export;
use crate::extension::ExtensionPackage;

/// Everything the build script knows about one agent crate, embedded as a `static`.
pub struct LinkedManifest {
    /// `(name, version)` of the generator that produced this table.
    pub generator: (&'static str, &'static str),
    /// The discovery manifest JSON (`.adam/discovery/agent-discovery-manifest.json`) as emitted at build time.
    pub discovery_json: &'static str,
    /// The generated module map source, kept verbatim so compile metadata can hash and republish it.
    pub module_map_source: &'static str,
    /// Crate name → package root for every extension crate the agent depends on, so the
    /// compile step can resolve `extensions/<ns>.rs` mounts without invoking cargo.
    pub packages: &'static [(&'static str, &'static str)],
    /// Root node first, then every local subagent node (recursively) in discovery order.
    pub nodes: &'static [LinkedNode],
}

/// One agent node (the root or a local subagent directory).
pub struct LinkedNode {
    /// Absolute path of this node's authored root at build time (`<agent_root>` for the root
    /// node, `<agent_root>/subagents/<id>` for a local subagent package).
    pub root: &'static str,
    /// Agent-root-relative logical path of the node directory (`""` for the root,
    /// `subagents/researcher` for a child).
    pub logical_path: &'static str,
    pub modules: &'static [LinkedModule],
    pub resources: &'static [LinkedResource],
    pub extensions: &'static [LinkedExtension],
}

/// One module-backed slot and the constructor for its default export.
pub struct LinkedModule {
    /// Node-relative logical path including extension (`tools/get_weather.rs`).
    pub logical_path: &'static str,
    /// Side-effect-free constructor of the slot's definition.
    pub export: fn() -> Export,
}

/// One file the build script embedded into the binary.
pub struct EmbeddedFile {
    /// Path relative to the resource's own root.
    pub rel: &'static str,
    pub bytes: &'static [u8],
}

/// Markdown and file resources the build script froze at build time.
pub enum LinkedResource {
    /// `instructions.md`, `skills/<n>.md`, `schedules/<n>.md`, `instructions/*.md`.
    Markdown {
        logical_path: &'static str,
        content: &'static str,
    },
    /// `skills/<n>/SKILL.md` plus its sibling files.
    SkillPackage {
        logical_path: &'static str,
        skill_id: &'static str,
        files: &'static [EmbeddedFile],
    },
    /// `sandbox/workspace/**`.
    Workspace {
        logical_path: &'static str,
        files: &'static [EmbeddedFile],
    },
}

/// One mounted extension (`extensions/<ns>.rs`).
pub struct LinkedExtension {
    pub namespace: &'static str,
    pub package: &'static ExtensionPackage,
    /// Constructor of the mount export (`Export::Extension`).
    pub export: fn() -> Export,
}

impl LinkedManifest {
    pub fn root(&self) -> Option<&LinkedNode> {
        self.nodes.first()
    }
    pub fn node(&self, logical_path: &str) -> Option<&LinkedNode> {
        self.nodes.iter().find(|n| n.logical_path == logical_path)
    }
}

impl LinkedNode {
    pub fn module(&self, logical_path: &str) -> Option<&LinkedModule> {
        self.modules.iter().find(|m| m.logical_path == logical_path)
    }
    pub fn markdown(&self, logical_path: &str) -> Option<&'static str> {
        self.resources.iter().find_map(|r| match r {
            LinkedResource::Markdown {
                logical_path: p,
                content,
            } if *p == logical_path => Some(*content),
            _ => None,
        })
    }
}
