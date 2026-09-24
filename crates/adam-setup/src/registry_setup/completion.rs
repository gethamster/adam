//! Combining registry setup completions (eve
//! `setup/registry-setup-completion.ts`).

use crate::registry_setup::protocol::RegistrySetupCompletion;

/// Combines setup completions while preserving their facts and deployment
/// requirement.
pub fn merge_registry_setup_completions(
    completions: &[RegistrySetupCompletion],
) -> RegistrySetupCompletion {
    RegistrySetupCompletion {
        facts: completions
            .iter()
            .flat_map(|completion| completion.facts.iter().cloned())
            .collect(),
        deployment_required: completions
            .iter()
            .any(|completion| completion.deployment_required),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry_setup::protocol::{RegistrySetupFact, RegistrySetupFactKind};

    fn fact(label: &str) -> RegistrySetupFact {
        RegistrySetupFact {
            label: label.to_string(),
            value: format!("{label}-value"),
            kind: None,
        }
    }

    #[test]
    fn merges_facts_in_order() {
        let merged = merge_registry_setup_completions(&[
            RegistrySetupCompletion {
                facts: vec![fact("a")],
                deployment_required: false,
            },
            RegistrySetupCompletion {
                facts: vec![fact("b")],
                deployment_required: false,
            },
        ]);
        assert_eq!(
            merged
                .facts
                .iter()
                .map(|f| f.label.clone())
                .collect::<Vec<_>>(),
            vec!["a".to_string(), "b".to_string()]
        );
        assert!(!merged.deployment_required);
    }

    #[test]
    fn keeps_deployment_required_when_any_completion_requires_it() {
        let merged = merge_registry_setup_completions(&[
            RegistrySetupCompletion {
                facts: vec![],
                deployment_required: false,
            },
            RegistrySetupCompletion {
                facts: vec![fact("b")],
                deployment_required: true,
            },
        ]);
        assert!(merged.deployment_required);
    }

    /// eve title: "merges facts and preserves the deployment requirement".
    #[test]
    fn merges_facts_and_preserves_the_deployment_requirement() {
        let merged = merge_registry_setup_completions(&[
            RegistrySetupCompletion {
                facts: vec![RegistrySetupFact {
                    label: "Workspace".to_string(),
                    value: "Acme".to_string(),
                    kind: None,
                }],
                deployment_required: false,
            },
            RegistrySetupCompletion {
                facts: vec![RegistrySetupFact {
                    label: "Open Slack".to_string(),
                    value: "https://slack.com/app".to_string(),
                    kind: Some(RegistrySetupFactKind::Url),
                }],
                deployment_required: true,
            },
        ]);
        assert_eq!(
            merged,
            RegistrySetupCompletion {
                facts: vec![
                    RegistrySetupFact {
                        label: "Workspace".to_string(),
                        value: "Acme".to_string(),
                        kind: None,
                    },
                    RegistrySetupFact {
                        label: "Open Slack".to_string(),
                        value: "https://slack.com/app".to_string(),
                        kind: Some(RegistrySetupFactKind::Url),
                    },
                ],
                deployment_required: true,
            }
        );
    }
}
