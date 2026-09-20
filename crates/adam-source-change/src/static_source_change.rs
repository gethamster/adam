//! The flat API for applying targeted edits to an agent's authored source
//! (`source-change/static-source-change.ts`).

use std::path::{Path, PathBuf};

use adam_discover::manifest::AgentSourceManifest;

use crate::agent_config_ast::check_agent_config_source;
use crate::apply_agent_model_settings::{
    AgentModelSetting, AgentModelSettingsEdit, AgentModelSettingsPatch,
    apply_agent_model_settings_to_source,
};
use crate::apply_model_selection::{SourceEdit, apply_model_selection_to_source};

/// Where a bail points.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BailLocation {
    pub logical_path: String,
    pub line: usize,
}

/// Outcome of a static source change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyResult {
    Applied { from: String, to: String },
    Bail { reason: String, at: BailLocation },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyModelSettingsResult {
    Applied { changed: Vec<AgentModelSetting> },
    Bail { reason: String, at: BailLocation },
}

/// Edits bound to one discovered agent's config module.
#[derive(Clone, Debug)]
pub struct StaticSourceChange {
    agent_root: PathBuf,
    config_logical_path: Option<String>,
}

impl StaticSourceChange {
    /// Binds to a discovery manifest's config module.
    pub fn from_manifest(manifest: &AgentSourceManifest) -> Self {
        Self {
            agent_root: PathBuf::from(&manifest.agent_root),
            config_logical_path: manifest
                .config_module
                .as_ref()
                .map(|module| module.logical_path.clone()),
        }
    }

    /// Binds to an explicit config module path.
    pub fn new(agent_root: impl Into<PathBuf>, config_logical_path: Option<String>) -> Self {
        Self {
            agent_root: agent_root.into(),
            config_logical_path,
        }
    }

    fn config(&self) -> Result<(PathBuf, String), BailLocation> {
        match &self.config_logical_path {
            Some(logical_path) => Ok((self.agent_root.join(logical_path), logical_path.clone())),
            None => Err(BailLocation {
                logical_path: "agent.rs".into(),
                line: 1,
            }),
        }
    }

    /// Rewrites the agent's `model` in place. Bails (no write) when the value is not a string
    /// literal or helper call; the bail carries the source location.
    pub fn update_model_name(&self, model_name: &str) -> Result<ApplyResult, std::io::Error> {
        let (absolute, logical_path) = match self.config() {
            Ok(config) => config,
            Err(at) => {
                return Ok(ApplyResult::Bail {
                    reason: "agent has no agent.rs config module to edit".into(),
                    at,
                });
            }
        };
        let source = std::fs::read_to_string(&absolute)?;
        match apply_model_selection_to_source(&source, model_name) {
            SourceEdit::Bail { reason, line } => Ok(ApplyResult::Bail {
                reason,
                at: BailLocation { logical_path, line },
            }),
            SourceEdit::Applied {
                from,
                to,
                next_source,
            } => {
                if let Some(reason) = edited_source_bail(&source, &next_source) {
                    return Ok(ApplyResult::Bail {
                        reason,
                        at: BailLocation {
                            logical_path,
                            line: 1,
                        },
                    });
                }
                write_source_if_changed(&absolute, &source, &next_source)?;
                Ok(ApplyResult::Applied { from, to })
            }
        }
    }

    /// Applies the `/model` draft in one source transform and one atomic rename.
    pub fn update_model_settings(
        &self,
        patch: &AgentModelSettingsPatch,
    ) -> Result<ApplyModelSettingsResult, std::io::Error> {
        let (absolute, logical_path) = match self.config() {
            Ok(config) => config,
            Err(at) => {
                return Ok(ApplyModelSettingsResult::Bail {
                    reason: "agent has no agent.rs config module to edit".into(),
                    at,
                });
            }
        };
        let source = std::fs::read_to_string(&absolute)?;
        match apply_agent_model_settings_to_source(&source, patch) {
            AgentModelSettingsEdit::Bail { reason, line } => Ok(ApplyModelSettingsResult::Bail {
                reason,
                at: BailLocation { logical_path, line },
            }),
            AgentModelSettingsEdit::Applied {
                changed,
                next_source,
            } => {
                if let Some(reason) = edited_source_bail(&source, &next_source) {
                    return Ok(ApplyModelSettingsResult::Bail {
                        reason,
                        at: BailLocation {
                            logical_path,
                            line: 1,
                        },
                    });
                }
                write_source_if_changed(&absolute, &source, &next_source)?;
                Ok(ApplyModelSettingsResult::Applied { changed })
            }
        }
    }
}

/// Refuses an edit whose output no longer parses as an agent config.
fn edited_source_bail(source: &str, next_source: &str) -> Option<String> {
    if next_source == source {
        return None;
    }
    check_agent_config_source(next_source)
        .map(|invalid| format!("the edit produced source adam refuses to write ({invalid})"))
}

/// Writes atomically so a crash cannot truncate the user's authored source.
fn write_source_if_changed(
    path: &Path,
    source: &str,
    next_source: &str,
) -> Result<(), std::io::Error> {
    if next_source == source {
        return Ok(());
    }
    let temporary = path.with_file_name(format!(
        "{}.{}.adam-tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("agent.rs"),
        std::process::id()
    ));
    std::fs::write(&temporary, next_source)?;
    std::fs::rename(&temporary, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edits_files_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent.rs");
        std::fs::write(
            &agent,
            "adam::agent! {\n    model: \"anthropic/claude-sonnet-5\",\n}\n",
        )
        .unwrap();
        let change = StaticSourceChange::new(dir.path(), Some("agent.rs".into()));
        let result = change.update_model_name("openai/gpt-5.6").unwrap();
        assert_eq!(
            result,
            ApplyResult::Applied {
                from: "anthropic/claude-sonnet-5".into(),
                to: "openai/gpt-5.6".into()
            }
        );
        assert!(
            std::fs::read_to_string(&agent)
                .unwrap()
                .contains("openai/gpt-5.6")
        );
        assert!(std::fs::read_dir(dir.path()).unwrap().count() == 1);
        let none = StaticSourceChange::new(dir.path(), None);
        assert!(matches!(
            none.update_model_name("x").unwrap(),
            ApplyResult::Bail { .. }
        ));
    }
}
