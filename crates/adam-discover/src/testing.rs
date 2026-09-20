//! In-memory project builder for discovery and compiler tests
//! (`internal/testing/memory-agent-source.ts`).

use crate::context::DiscoverContext;
use crate::module_grammar::ModuleGrammar;
use crate::path;
use crate::project_source::{MemoryProjectSource, MemoryProjectSourceInput};

/// Declarative description of an in-memory project.
///
/// Paths are authored relative to `agent/` (e.g. `"instructions.md"`, `"tools/get_weather.ts"`)
/// and materialized under a synthetic absolute root (`/memory/app/agent/…`).
#[derive(Clone, Debug, Default)]
pub struct MemoryAgentProjectInput {
    /// Files authored relative to the agent root.
    pub agent_files: Vec<(String, String)>,
    /// Empty directories relative to the agent root.
    pub agent_directories: Vec<String>,
    /// Files authored relative to the app root. Defaults to a package manifest with `package_name`.
    pub app_files: Vec<(String, String)>,
    /// Empty directories relative to the app root.
    pub app_directories: Vec<String>,
    /// Overrides the `name` written into the auto-authored package manifest (`"memory-agent"`).
    pub package_name: Option<String>,
    /// Overrides the app-root hint (`"/memory/app"`).
    pub app_root: Option<String>,
    /// When `true`, the app root **is** the agent root (flat layout).
    pub flat: bool,
    /// When `true`, no package manifest is authored automatically.
    pub omit_package_json: bool,
    /// Module grammar; defaults to eve's (the fixtures author `.ts` modules).
    pub grammar: Option<ModuleGrammar>,
}

impl MemoryAgentProjectInput {
    pub fn agent_files<I, K, V>(mut self, files: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.agent_files
            .extend(files.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    pub fn app_files<I, K, V>(mut self, files: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.app_files
            .extend(files.into_iter().map(|(k, v)| (k.into(), v.into())));
        self
    }

    pub fn agent_directories<I, S>(mut self, directories: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.agent_directories
            .extend(directories.into_iter().map(Into::into));
        self
    }

    pub fn app_directories<I, S>(mut self, directories: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.app_directories
            .extend(directories.into_iter().map(Into::into));
        self
    }

    pub fn package_name(mut self, name: impl Into<String>) -> Self {
        self.package_name = Some(name.into());
        self
    }

    pub fn app_root(mut self, root: impl Into<String>) -> Self {
        self.app_root = Some(root.into());
        self
    }

    pub fn flat(mut self, flat: bool) -> Self {
        self.flat = flat;
        self
    }

    pub fn omit_package_json(mut self, omit: bool) -> Self {
        self.omit_package_json = omit;
        self
    }

    pub fn grammar(mut self, grammar: ModuleGrammar) -> Self {
        self.grammar = Some(grammar);
        self
    }
}

/// Materialized in-memory project handed to tests.
#[derive(Clone, Debug)]
pub struct MemoryAgentProject {
    pub app_root: String,
    pub agent_root: String,
    pub source: MemoryProjectSource,
    pub grammar: ModuleGrammar,
}

impl MemoryAgentProject {
    /// A discovery context over this project's source and grammar.
    pub fn cx(&self) -> DiscoverContext<'_> {
        DiscoverContext::new(&self.source, &self.grammar)
    }
}

const DEFAULT_APP_ROOT: &str = "/memory/app";
const DEFAULT_PACKAGE_NAME: &str = "memory-agent";

/// Builds a [`MemoryAgentProject`] from a declarative [`MemoryAgentProjectInput`].
pub fn build_memory_agent_project(input: MemoryAgentProjectInput) -> MemoryAgentProject {
    let app_root = input
        .app_root
        .clone()
        .unwrap_or_else(|| DEFAULT_APP_ROOT.to_string());
    let agent_root = if input.flat {
        app_root.clone()
    } else {
        path::join2(&app_root, "agent")
    };
    let grammar = input.grammar.clone().unwrap_or_else(ModuleGrammar::eve);

    let mut files: Vec<(String, String)> = Vec::new();

    if !input.omit_package_json {
        let name = input
            .package_name
            .clone()
            .unwrap_or_else(|| DEFAULT_PACKAGE_NAME.to_string());
        let (file_name, content) = match grammar.layout {
            crate::module_grammar::PackageLayout::Node => (
                "package.json",
                format!(
                    "{{\"dependencies\":{{\"eve\":\"*\"}},\"name\":{}}}",
                    serde_json::to_string(&name).expect("json")
                ),
            ),
            crate::module_grammar::PackageLayout::Cargo { .. } => (
                "Cargo.toml",
                format!(
                    "[package]\nname = {}\n\n[dependencies]\nadam = \"*\"\n",
                    toml_string(&name)
                ),
            ),
        };
        files.push((path::join2(&app_root, file_name), content));
    }

    for (relative_path, content) in &input.app_files {
        files.push((path::join2(&app_root, relative_path), content.clone()));
    }
    for (relative_path, content) in &input.agent_files {
        files.push((path::join2(&agent_root, relative_path), content.clone()));
    }

    let mut directories: Vec<String> = Vec::new();
    for relative_path in &input.app_directories {
        directories.push(path::join2(&app_root, relative_path));
    }
    for relative_path in &input.agent_directories {
        directories.push(path::join2(&agent_root, relative_path));
    }

    MemoryAgentProject {
        agent_root,
        source: MemoryProjectSource::new(MemoryProjectSourceInput {
            root_dir: Some(app_root.clone()),
            files,
            directories,
        }),
        app_root,
        grammar,
    }
}

fn toml_string(value: &str) -> String {
    serde_json::to_string(value).expect("json string")
}
