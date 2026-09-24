//! `adam link` (`cli/commands/link.ts`, `cli/commands/preconditions.ts`).
//!
//! eve's `eve link` binds the agent to a Vercel project: interactive callers pick a team and
//! project, `--non-interactive` callers name the project (`--project <name-or-id>`, optional
//! `--team`). adam has no Vercel: a link binds one of adam-setup's self-host deploy targets
//! (docker, systemd, fly, ssh) in `adam.toml [deploy]`. The command shape maps 1:1 —
//! `--project` names the deployment, `--target` stands in for the (single, implicit) Vercel
//! target, and `--answer key=<JSON value>` answers the target's link questions (image tag, host,
//! region, ...) that eve's Vercel link never needs. `--team` has no adam equivalent.
//!
//! The command-level gates are eve's own: refuse outside an agent, refuse on one member of an
//! agent workspace (link from the workspace root), take the prompt-free path under
//! `--non-interactive`, and refuse without an interactive terminal otherwise, naming the
//! non-interactive form.

use std::path::Path;

use adam_discover::DiscoverContext;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_context::{ProjectContext, find_project_context};
use adam_discover::project_source::DiskProjectSource;

use crate::bridge::{LinkOptions, SetupBridge};

/// eve `NOT_AN_AGENT_MESSAGE`: the refusal agent-scoped commands print outside an agent.
pub const NOT_AN_AGENT_MESSAGE: &str = "No adam agent in this directory. Run `adam init <name>`, then run this command from inside the new project.";

/// eve's non-tty refusal, pointing at the prompt-free form.
pub const NEEDS_TERMINAL_MESSAGE: &str = "`adam link` needs an interactive terminal to pick the deploy target. Name the deployment instead: `adam link --target <docker|systemd|fly|ssh> --project <name> --non-interactive`.";

/// eve `validateWorkspaceProjectCommand`: `Err(message)` when `app_root` is not an agent, or is
/// one member of an `agents/` workspace (whose link lives at the workspace root).
pub fn validate_workspace_project_command(
    app_root: &Path,
    workspace_member_message: impl Fn(&str) -> String,
) -> Result<(), String> {
    let grammar = ModuleGrammar::rust();
    let source = DiskProjectSource;
    let context = find_project_context(
        DiscoverContext::new(&source, &grammar),
        &app_root.to_string_lossy(),
    )
    .ok()
    .flatten();
    match context {
        Some(ProjectContext::WorkspaceMember { workspace, .. }) => {
            Err(workspace_member_message(&workspace.root))
        }
        Some(_) => Ok(()),
        None => Err(NOT_AN_AGENT_MESSAGE.to_string()),
    }
}

/// eve `hasInteractiveTerminal`: stdin and stdout are both terminals.
pub fn has_interactive_terminal() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal() && std::io::stdout().is_terminal()
}

/// eve `runLinkCommand`. Returns the process exit code.
pub fn run_link_command(
    app_root: &Path,
    bridge: &dyn SetupBridge,
    options: &LinkOptions,
    has_interactive_terminal: impl Fn() -> bool,
) -> anyhow::Result<i32> {
    if !options.answers.is_empty() && !options.non_interactive {
        eprintln!("--answer requires --non-interactive.");
        return Ok(1);
    }
    if let Err(message) = validate_workspace_project_command(app_root, |root| {
        format!(
            "This agent belongs to the workspace at {root}. Run `adam link` from the workspace root."
        )
    }) {
        eprintln!("{message}");
        return Ok(1);
    }
    if !options.non_interactive && !has_interactive_terminal() {
        eprintln!("{NEEDS_TERMINAL_MESSAGE}");
        return Ok(1);
    }
    bridge.link(app_root, options)
}

#[cfg(test)]
mod tests {
    //! Ports eve `cli/commands/link.integration.test.ts`'s command-level cases; the flow itself
    //! is covered by `adam_setup::flows::link`'s own tests.

    use super::*;
    use crate::bridge::{DeployOptions, DeployTargetKind, IntegrationSetupOptions};
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingBridge {
        links: Mutex<Vec<LinkOptions>>,
    }

    impl SetupBridge for RecordingBridge {
        fn integration_setup(
            &self,
            _app_root: &Path,
            _kind: &str,
            _options: &IntegrationSetupOptions,
        ) -> anyhow::Result<i32> {
            unreachable!("link never runs an integration setup")
        }

        fn link(&self, _app_root: &Path, options: &LinkOptions) -> anyhow::Result<i32> {
            self.links.lock().unwrap().push(options.clone());
            Ok(0)
        }

        fn deploy(&self, _app_root: &Path, _options: &DeployOptions) -> anyhow::Result<i32> {
            unreachable!("link never deploys")
        }
    }

    fn agent_project() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"my-agent\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nadam = \"0\"\n",
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("agent")).unwrap();
        std::fs::write(dir.path().join("agent/agent.rs"), "adam::agent! {}\n").unwrap();
        dir
    }

    #[test]
    fn refuses_a_directory_without_an_adam_agent() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            validate_workspace_project_command(dir.path(), |_| unreachable!()),
            Err(NOT_AN_AGENT_MESSAGE.to_string())
        );
        let bridge = RecordingBridge::default();
        let code = run_link_command(dir.path(), &bridge, &LinkOptions::default(), || true).unwrap();
        assert_eq!(code, 1);
        assert!(bridge.links.lock().unwrap().is_empty());
    }

    #[test]
    fn refuses_to_link_one_member_of_a_workspace() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"host\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\nadam = \"0\"\n",
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("agents/support/agent")).unwrap();
        std::fs::write(
            dir.path().join("agents/support/agent/agent.rs"),
            "adam::agent! {}\n",
        )
        .unwrap();
        let member = dir.path().join("agents/support");
        let error = validate_workspace_project_command(&member, |root| {
            format!("belongs to the workspace at {root}; link from the workspace root")
        })
        .expect_err("member");
        assert!(error.contains("workspace root"), "{error}");
    }

    #[test]
    fn refuses_without_an_interactive_terminal() {
        let dir = agent_project();
        let bridge = RecordingBridge::default();
        let code =
            run_link_command(dir.path(), &bridge, &LinkOptions::default(), || false).unwrap();
        assert_eq!(code, 1);
        assert!(bridge.links.lock().unwrap().is_empty());
        assert!(NEEDS_TERMINAL_MESSAGE.contains("interactive terminal"));
    }

    #[test]
    fn creates_a_project_through_the_shared_flow_and_reports_success() {
        let dir = agent_project();
        let bridge = RecordingBridge::default();
        let options = LinkOptions::default();
        let code = run_link_command(dir.path(), &bridge, &options, || true).unwrap();
        assert_eq!(code, 0);
        let links = bridge.links.lock().unwrap();
        assert_eq!(links.len(), 1);
        assert!(links[0].target.is_none());
        assert!(links[0].project.is_none());
        assert!(!links[0].non_interactive);
    }

    #[test]
    fn a_non_interactive_link_skips_the_terminal_gate() {
        let dir = agent_project();
        let bridge = RecordingBridge::default();
        let options = LinkOptions {
            target: Some(DeployTargetKind::Ssh),
            project: Some("support".to_string()),
            non_interactive: true,
            ..LinkOptions::default()
        };
        let code = run_link_command(dir.path(), &bridge, &options, || false).unwrap();
        assert_eq!(code, 0);
        let links = bridge.links.lock().unwrap();
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].project.as_deref(), Some("support"));
    }

    #[test]
    fn answers_require_non_interactive() {
        let dir = agent_project();
        let bridge = RecordingBridge::default();
        let options = LinkOptions {
            answers: crate::bridge::SetupAnswers(vec![(
                "deploy.ssh.host".to_string(),
                serde_json::json!("me@box"),
            )]),
            ..LinkOptions::default()
        };
        let code = run_link_command(dir.path(), &bridge, &options, || true).unwrap();
        assert_eq!(code, 1);
        assert!(bridge.links.lock().unwrap().is_empty());
    }
}
