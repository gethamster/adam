//! 1:1 port of eve's `internal/agent-workspace.integration.test.ts` (`resolveEveProjectContext`,
//! `findEveProjectContext`, and the conventional-member cases of `resolveDiscoveryProject`).
//!
//! Like eve, each case builds a real directory tree under a fresh temp dir and resolves it
//! through the disk project source with eve's module grammar (`package.json` declaring `eve`,
//! `.ts` agent files). The in-memory case uses [`MemoryProjectSource`] as eve uses
//! `createMemoryProjectSource`.

use std::fs;
use std::path::Path;

use adam_discover::context::DiscoverContext;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project::{
    DiscoveryProjectLayout, ResolvedDiscoveryProject, resolve_discovery_project,
};
use adam_discover::project_context::{
    AgentWorkspace, AgentWorkspaceMember, ProjectContext, find_project_context,
    resolve_project_context,
};
use adam_discover::project_source::{DiskProjectSource, MemoryProjectSource};
use pretty_assertions::assert_eq;
use tempfile::TempDir;

const EVE_DEPENDENCY: &str = r#"{"dependencies":{"eve":"*"}}"#;
const EVE_DEV_DEPENDENCY: &str = r#"{"devDependencies":{"eve":"*"}}"#;

struct Tree {
    _dir: TempDir,
    root: String,
    grammar: ModuleGrammar,
}

impl Tree {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path().to_string_lossy().into_owned();
        Self {
            _dir: dir,
            root,
            grammar: ModuleGrammar::eve(),
        }
    }

    /// eve's `createWorkspace()`: `agents/{support,research}/agent/` under an eve package.
    fn workspace() -> Self {
        let tree = Self::new();
        tree.mkdir("agents/support/agent");
        tree.mkdir("agents/research/agent");
        tree.write("package.json", EVE_DEPENDENCY);
        tree
    }

    fn path(&self, relative: &str) -> String {
        if relative.is_empty() {
            self.root.clone()
        } else {
            format!("{}/{relative}", self.root)
        }
    }

    fn mkdir(&self, relative: &str) {
        fs::create_dir_all(self.path(relative)).expect("mkdir");
    }

    fn write(&self, relative: &str, content: &str) {
        let path = self.path(relative);
        if let Some(parent) = Path::new(&path).parent() {
            fs::create_dir_all(parent).expect("mkdir parent");
        }
        fs::write(path, content).expect("write");
    }

    fn cx(&self) -> DiscoverContext<'_> {
        DiscoverContext::new(&DiskProjectSource, &self.grammar)
    }

    fn resolve(&self, relative: &str) -> ProjectContext {
        resolve_project_context(self.cx(), &self.path(relative)).expect("project context")
    }

    fn find(&self, relative: &str) -> Option<ProjectContext> {
        find_project_context(self.cx(), &self.path(relative)).expect("project lookup")
    }

    fn member(&self, name: &str) -> AgentWorkspaceMember {
        AgentWorkspaceMember {
            app_root: self.path(&format!("agents/{name}")),
            name: name.into(),
        }
    }

    fn standalone(&self, relative: &str) -> ProjectContext {
        ProjectContext::Standalone {
            app_root: self.path(relative),
            environment_root: self.path(relative),
        }
    }
}

fn workspace_members(context: &ProjectContext) -> &[AgentWorkspaceMember] {
    match context {
        ProjectContext::Workspace { workspace, .. }
        | ProjectContext::WorkspaceMember { workspace, .. } => &workspace.members,
        ProjectContext::Standalone { .. } => panic!("expected a workspace, got {context:?}"),
    }
}

#[test]
fn discovers_direct_agents_children_in_deterministic_order() {
    let tree = Tree::workspace();
    assert_eq!(
        tree.resolve(""),
        ProjectContext::Workspace {
            workspace: AgentWorkspace {
                members: vec![tree.member("research"), tree.member("support")],
                root: tree.root.clone(),
            },
            environment_root: tree.root.clone(),
        }
    );
}

#[test]
fn requires_the_root_package_to_declare_eve_as_a_runtime_dependency() {
    let tree = Tree::new();
    tree.mkdir("agents/support/agent");
    tree.write("package.json", EVE_DEV_DEPENDENCY);
    assert_eq!(tree.find(""), None);
}

#[test]
fn treats_agents_in_a_monorepo_that_only_develops_with_eve_as_standalone_projects() {
    let tree = Tree::new();
    tree.mkdir("agents/support/agent");
    tree.write("package.json", EVE_DEV_DEPENDENCY);
    tree.write(
        "agents/support/package.json",
        r#"{"dependencies":{"eve":"*"},"name":"support"}"#,
    );
    assert_eq!(
        tree.resolve("agents/support/agent"),
        tree.standalone("agents/support")
    );
}

#[test]
fn treats_agent_as_standalone_even_when_agents_also_exists() {
    let tree = Tree::workspace();
    tree.mkdir("agent");
    assert_eq!(tree.resolve(""), tree.standalone(""));
}

#[test]
fn allows_an_empty_workspace() {
    let tree = Tree::new();
    tree.mkdir("agents");
    tree.write("package.json", EVE_DEPENDENCY);
    match tree.resolve("") {
        ProjectContext::Workspace { workspace, .. } => {
            assert!(workspace.members.is_empty());
            assert_eq!(workspace.root, tree.root);
        }
        other => panic!("expected a workspace, got {other:?}"),
    }
}

#[test]
fn discovers_flat_workspace_members() {
    let tree = Tree::workspace();
    tree.write("agents/flat/agent.ts", "export default {};\n");
    match tree.resolve("agents/flat") {
        ProjectContext::WorkspaceMember { member, .. } => {
            assert_eq!(member, tree.member("flat"));
        }
        other => panic!("expected a workspace member, got {other:?}"),
    }
}

#[test]
fn excludes_independently_packaged_eve_projects_from_a_workspace() {
    let tree = Tree::workspace();
    tree.mkdir("agents/billing/agent");
    tree.write(
        "agents/billing/package.json",
        r#"{"dependencies":{"eve":"*"},"name":"billing"}"#,
    );
    assert_eq!(
        workspace_members(&tree.resolve("")),
        [tree.member("research"), tree.member("support")]
    );
    assert_eq!(
        tree.resolve("agents/billing"),
        tree.standalone("agents/billing")
    );
}

#[test]
fn excludes_packaged_non_eve_directories_from_a_workspace() {
    let tree = Tree::workspace();
    tree.mkdir("agents/utilities/src");
    tree.write("agents/utilities/package.json", r#"{"name":"utilities"}"#);
    assert_eq!(
        workspace_members(&tree.resolve("")),
        [tree.member("research"), tree.member("support")]
    );
    assert_eq!(tree.find("agents/utilities"), None);
}

#[test]
fn excludes_package_less_directories_without_agent_files_from_a_workspace() {
    let tree = Tree::workspace();
    tree.write("agents/Internal Helpers/helpers.ts", "export {};\n");
    assert_eq!(
        workspace_members(&tree.resolve("")),
        [tree.member("research"), tree.member("support")]
    );
}

#[test]
fn keeps_conventional_members_discoverable_without_project_metadata() {
    let tree = Tree::workspace();
    let support_root = tree.path("agents/support");
    assert_eq!(
        resolve_discovery_project(tree.cx(), &support_root).unwrap(),
        ResolvedDiscoveryProject {
            agent_root: format!("{support_root}/agent"),
            app_root: support_root,
            layout: DiscoveryProjectLayout::Nested,
        }
    );
}

#[test]
fn supports_conventional_discovery_through_an_in_memory_project_source() {
    let root = "/memory/project";
    let support_root = format!("{root}/agents/support");
    let source = MemoryProjectSource::from_files([
        (format!("{root}/package.json"), EVE_DEPENDENCY.to_string()),
        (
            format!("{support_root}/agent/instructions.md"),
            "Support users.".to_string(),
        ),
    ]);
    let grammar = ModuleGrammar::eve();
    assert_eq!(
        resolve_discovery_project(DiscoverContext::new(&source, &grammar), &support_root).unwrap(),
        ResolvedDiscoveryProject {
            agent_root: format!("{support_root}/agent"),
            app_root: support_root,
            layout: DiscoveryProjectLayout::Nested,
        }
    );
}

#[test]
fn resolves_a_workspace_member_from_any_file_in_its_tree() {
    let tree = Tree::workspace();
    tree.write(
        "agents/support/agent/tools/search.ts",
        "export default {};\n",
    );
    match tree.resolve("agents/support/agent/tools/search.ts") {
        ProjectContext::WorkspaceMember {
            workspace,
            environment_root,
            member,
        } => {
            assert_eq!(workspace.root, tree.root);
            assert_eq!(environment_root, tree.root);
            assert_eq!(member, tree.member("support"));
        }
        other => panic!("expected a workspace member, got {other:?}"),
    }
}

#[test]
fn ignores_unrelated_agents_directories_above_a_standalone_project() {
    let tree = Tree::new();
    let app = "eve/apps/fixtures/weather-agent";
    tree.mkdir(&format!("{app}/agent"));
    tree.mkdir("agents/apps");
    tree.write(&format!("{app}/package.json"), EVE_DEPENDENCY);
    assert_eq!(tree.resolve(app), tree.standalone(app));
}

#[test]
fn preserves_a_standalone_project_boundary_above_an_agents_directory() {
    let tree = Tree::new();
    tree.mkdir("agent");
    tree.mkdir("agents/support/agent");
    tree.write("package.json", EVE_DEPENDENCY);
    tree.write("agents/support/package.json", EVE_DEPENDENCY);
    assert_eq!(
        tree.resolve("agents/support"),
        tree.standalone("agents/support")
    );
}

#[test]
fn resolves_a_flat_standalone_agent() {
    let tree = Tree::new();
    tree.write("package.json", EVE_DEPENDENCY);
    tree.write("agent.ts", "export default {};\n");
    assert_eq!(tree.resolve(""), tree.standalone(""));
}

#[test]
fn keeps_a_flat_standalone_agent_above_an_unrelated_agents_directory() {
    let tree = Tree::new();
    tree.write("package.json", EVE_DEPENDENCY);
    tree.write("agent.ts", "export default {};\n");
    tree.write("agents/customer-support/index.ts", "export {};\n");
    assert_eq!(tree.resolve(""), tree.standalone(""));
}

#[test]
fn resolves_workspace_owned_paths_outside_any_member_to_the_workspace() {
    let tree = Tree::workspace();
    tree.mkdir("src");
    match tree.resolve("src") {
        ProjectContext::Workspace {
            workspace,
            environment_root,
        } => {
            assert_eq!(workspace.root, tree.root);
            assert_eq!(environment_root, tree.root);
        }
        other => panic!("expected a workspace, got {other:?}"),
    }
}

#[test]
fn stops_at_the_nearest_non_eve_package_boundary() {
    let tree = Tree::workspace();
    tree.write("packages/unrelated/package.json", r#"{"dependencies":{}}"#);
    assert_eq!(tree.find("packages/unrelated"), None);
}

#[test]
fn rejects_an_eve_package_without_agent_files() {
    let tree = Tree::new();
    tree.write("package.json", EVE_DEPENDENCY);
    let error = resolve_project_context(tree.cx(), &tree.root)
        .unwrap_err()
        .to_string();
    assert!(error.contains("found no agent files"), "{error}");
}
