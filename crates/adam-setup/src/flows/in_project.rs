//! Seeding the in-project state the link and deploy flows start from
//! (eve `setup/flows/in-project.ts`).

use std::path::Path;
use std::sync::Arc;

use crate::deploy::DeployResolution;
use crate::prompter::Prompter;
use crate::state::{ResolvedProjectPath, SetupState, create_default_setup_state};
use crate::step::OutputSink;

/// Seeds the in-project [`SetupState`] the link and deploy flows start from:
/// the detected (or deliberately unresolved) link, the directory basename as
/// the agent name (it labels resolve-provisioning's "create a new deployment
/// named X" row), and the resolved in-place project path.
///
/// The channels flow seeds its own state instead — it must keep the default
/// empty agent name so the Slack app slug falls back to the crate name,
/// exactly like `adam integration add slack`.
pub fn in_project_setup_state(app_root: &Path, project: DeployResolution) -> SetupState {
    SetupState {
        project,
        agent_name: app_root
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
            .to_string(),
        project_path: ResolvedProjectPath::Resolved {
            in_place: true,
            path: app_root.display().to_string(),
        },
        ..create_default_setup_state()
    }
}

/// [`in_project_setup_state`] with extra fields seeded on top.
pub fn in_project_setup_state_with(
    app_root: &Path,
    project: DeployResolution,
    seed: impl FnOnce(&mut SetupState),
) -> SetupState {
    let mut state = in_project_setup_state(app_root, project);
    seed(&mut state);
    state
}

/// Routes runner sink output through the prompter's log.
pub struct PrompterSink(Arc<dyn Prompter>);

impl PrompterSink {
    pub fn new(prompter: Arc<dyn Prompter>) -> Self {
        Self(prompter)
    }
}

impl OutputSink for PrompterSink {
    fn write(&self, line: &str) {
        self.0.log().message(line);
    }
}

/// Builds the sink a runner writes through.
pub fn prompter_sink(prompter: Arc<dyn Prompter>) -> PrompterSink {
    PrompterSink::new(prompter)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deploy::DeployTargetKind;

    #[test]
    fn names_the_agent_after_the_directory_and_resolves_the_path_in_place() {
        let state =
            in_project_setup_state(Path::new("/tmp/my-agent"), DeployResolution::Unresolved);
        assert_eq!(state.agent_name, "my-agent");
        assert_eq!(
            state.project_path,
            ResolvedProjectPath::Resolved {
                in_place: true,
                path: "/tmp/my-agent".to_string()
            }
        );
    }

    #[test]
    fn carries_the_detected_link_through() {
        let state = in_project_setup_state(
            Path::new("/tmp/my-agent"),
            DeployResolution::Linked {
                target: DeployTargetKind::Docker,
                name: "my-agent".to_string(),
            },
        );
        assert_eq!(state.project.name(), Some("my-agent"));
    }

    #[test]
    fn a_seed_overrides_the_defaults() {
        let state = in_project_setup_state_with(
            Path::new("/tmp/a"),
            DeployResolution::Unresolved,
            |state| state.deployment_pending = true,
        );
        assert!(state.deployment_pending);
    }
}
