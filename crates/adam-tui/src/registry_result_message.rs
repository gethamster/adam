//! Port of eve's `cli/dev/tui/registry-result-message.ts`.
//!
//! Renders the shared "installing registry selections" progress line and the per-outcome summary
//! `/add` and initial onboarding leave in place of their echoed command. eve imports its payload
//! shapes, `RegistryCatalogItem` and `RegistrySessionOutcome`/`RegistrySessionResult`, from
//! `#cli/commands/registry.js` and `#setup/flows/registry-session.js` — files outside this port's
//! scope (and not backed by any crate `adam-tui` depends on). The types below carry only the
//! fields this module actually reads from them; the richer originals live wherever the registry
//! setup flow is ported.

/// The subset of eve's `RegistryCatalogItem` that [`registry_item_progress`] reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryCatalogItem {
    /// The catalog entry's stable id.
    pub name: String,
    /// A human-friendly name, shown instead of `name` when present.
    pub title: Option<String>,
}

/// One `label`/`value` fact shown under an installed item (eve's inline `RegistrySetupFact`
/// shape on `RegistrySessionOutcome`'s `installed` variant).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryFact {
    /// The fact's left column, e.g. `"Agent phone number"`.
    pub label: String,
    /// The fact's right column, e.g. `"+15551234567"`.
    pub value: String,
}

/// One registry selection's settled state (eve's `RegistrySessionOutcome`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegistryOutcome {
    /// Installed successfully.
    Installed {
        /// The item's display title.
        title: String,
        /// Key facts surfaced under the item (e.g. a provisioned phone number).
        facts: Vec<RegistryFact>,
        /// Free-form setup output lines.
        output: Vec<String>,
    },
    /// Files were added, but the item's own setup was cancelled or skipped.
    Incomplete {
        /// The item's display title.
        title: String,
        /// The command that resumes this item's setup.
        resume_command: String,
    },
    /// User-facing installation error, including any actionable follow-up lines.
    Failed {
        /// The item's display title.
        title: String,
        /// Why it failed.
        message: String,
    },
    /// Stopped before anything was written.
    Cancelled {
        /// The item's display title.
        title: String,
    },
}

/// eve's `RegistrySessionResult`: every item outcome from one `/add` session, in installation
/// order.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RegistrySessionResult {
    /// Every item outcome, in installation order.
    pub outcomes: Vec<RegistryOutcome>,
    /// Setup stopped outside an individual item after preserving settled results.
    pub cancelled: Option<bool>,
}

/// The renderer surface [`registry_item_progress`] drives. eve's inline parameter type makes
/// `replaceContent`/`setNavigation` optional (not every renderer implements them) and
/// `setStatus` required; the default no-op bodies here play the same role.
pub trait RegistryProgressRenderer {
    /// Clears any transient navigation/detail panel (eve's optional `setNavigation(undefined)`).
    fn set_navigation_none(&mut self) {}
    /// Clears any previously shown content (eve's optional `replaceContent()` called with no
    /// argument).
    fn replace_content_none(&mut self) {}
    /// Sets the status line text (eve's required `setStatus`).
    fn set_status(&mut self, status: Option<&str>);
}

/// Builds the shared transient progress update for `/add` and initial onboarding: a callback
/// invoked once per registry item as it installs, driving `renderer` and producing eve's
/// `"Adding <title> · <n> of <total>"` status text.
pub fn registry_item_progress<R: RegistryProgressRenderer + ?Sized>(
    renderer: &mut R,
) -> impl FnMut(&RegistryCatalogItem, usize, usize) + '_ {
    move |item, index, total| {
        renderer.set_navigation_none();
        renderer.replace_content_none();
        let label = item.title.as_deref().unwrap_or(item.name.as_str());
        renderer.set_status(Some(&format!("Adding {label} · {} of {total}", index + 1)));
    }
}

/// eve's `outcomeDetails`.
fn outcome_details(outcome: &RegistryOutcome) -> Vec<String> {
    match outcome {
        RegistryOutcome::Installed { facts, output, .. } => {
            let labeled_width = facts
                .iter()
                .filter(|fact| !fact.label.is_empty())
                .map(|fact| fact.label.chars().count())
                .max()
                .unwrap_or(0);
            facts
                .iter()
                .map(|fact| {
                    if fact.label.is_empty() {
                        fact.value.clone()
                    } else {
                        format!(
                            "{:width$}  {}",
                            fact.label,
                            fact.value,
                            width = labeled_width
                        )
                    }
                })
                .chain(output.iter().cloned())
                .collect()
        }
        RegistryOutcome::Incomplete { resume_command, .. } => {
            vec![format!("Finish with `{resume_command}`")]
        }
        RegistryOutcome::Failed { message, .. } => format_failure_message(message)
            .split('\n')
            .map(str::to_string)
            .collect(),
        RegistryOutcome::Cancelled { .. } => Vec::new(),
    }
}

fn format_failure_message(message: &str) -> String {
    message.replace(" Try again with `", "\nTry again with `")
}

/// eve's `registryOutcomeSummary`: the one-line record of an `/add` item left in place of its
/// invocation.
fn registry_outcome_summary(outcome: &RegistryOutcome) -> String {
    match outcome {
        RegistryOutcome::Installed { title, .. } => format!("Added {title}"),
        RegistryOutcome::Incomplete { title, .. } => format!("Added {title} · setup not finished"),
        RegistryOutcome::Failed { title, .. } => format!("Couldn't add {title}"),
        RegistryOutcome::Cancelled { title } => format!("{title} not added"),
    }
}

fn has_failed_outcome(outcomes: &[RegistryOutcome]) -> bool {
    outcomes
        .iter()
        .any(|outcome| matches!(outcome, RegistryOutcome::Failed { .. }))
}

/// eve's `RegistryCommandOutcome`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryCommandOutcome {
    /// Whether any selection failed to install.
    pub failed: bool,
    /// Replaces the echoed `/add` once it settles.
    pub summary: String,
    /// Detail hung under the summary; empty when the summary says it all.
    pub message: String,
}

/// eve's `registryCommandOutcome`: summarizes an `/add` session in place of its echoed command.
/// One item folds into the summary itself; several items list one marked row each.
#[must_use]
pub fn registry_command_outcome(
    result: &RegistrySessionResult,
    notes: &[String],
) -> RegistryCommandOutcome {
    let outcomes = &result.outcomes;
    let added = outcomes
        .iter()
        .filter(|outcome| {
            matches!(
                outcome,
                RegistryOutcome::Installed { .. } | RegistryOutcome::Incomplete { .. }
            )
        })
        .count();
    let summary = match outcomes.as_slice() {
        [only] => registry_outcome_summary(only),
        _ => format!("Added {added} of {} items", outcomes.len()),
    };
    let mut lines: Vec<String> = match outcomes.as_slice() {
        [only] => outcome_details(only),
        _ => outcomes
            .iter()
            .flat_map(|outcome| {
                std::iter::once(format!("* {}", registry_outcome_summary(outcome))).chain(
                    outcome_details(outcome)
                        .into_iter()
                        .map(|line| format!("  {line}")),
                )
            })
            .collect(),
    };
    lines.extend(notes.iter().map(|note| format!("⚠ {note}")));
    RegistryCommandOutcome {
        failed: has_failed_outcome(outcomes),
        summary,
        message: lines.join("\n"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct RecordingRenderer {
        statuses: Vec<Option<String>>,
        navigation_cleared: usize,
        content_cleared: usize,
    }

    impl RegistryProgressRenderer for RecordingRenderer {
        fn set_navigation_none(&mut self) {
            self.navigation_cleared += 1;
        }
        fn replace_content_none(&mut self) {
            self.content_cleared += 1;
        }
        fn set_status(&mut self, status: Option<&str>) {
            self.statuses.push(status.map(str::to_string));
        }
    }

    fn item(name: &str, title: Option<&str>) -> RegistryCatalogItem {
        RegistryCatalogItem {
            name: name.to_string(),
            title: title.map(str::to_string),
        }
    }

    #[test]
    fn progress_prefers_the_title_and_reports_one_based_position() {
        let mut renderer = RecordingRenderer::default();
        let mut progress = registry_item_progress(&mut renderer);
        progress(&item("slack", Some("Slack")), 0, 3);
        progress(&item("notion", None), 1, 3);
        drop(progress);

        assert_eq!(
            renderer.statuses,
            vec![
                Some("Adding Slack · 1 of 3".to_string()),
                Some("Adding notion · 2 of 3".to_string()),
            ]
        );
        assert_eq!(renderer.navigation_cleared, 2);
        assert_eq!(renderer.content_cleared, 2);
    }

    fn result(outcomes: Vec<RegistryOutcome>) -> RegistrySessionResult {
        RegistrySessionResult {
            outcomes,
            cancelled: None,
        }
    }

    /// eve's `registry-result-message.test.ts` > "leaves a plain installation to its summary".
    #[test]
    fn leaves_a_plain_installation_to_its_summary() {
        let outcome = registry_command_outcome(
            &result(vec![RegistryOutcome::Installed {
                title: "connection/notion".to_string(),
                facts: Vec::new(),
                output: Vec::new(),
            }]),
            &[],
        );
        assert_eq!(
            outcome,
            RegistryCommandOutcome {
                failed: false,
                summary: "Added connection/notion".to_string(),
                message: String::new(),
            }
        );
    }

    /// eve's `registry-result-message.test.ts` > "hangs one installation's facts under its
    /// summary".
    #[test]
    fn hangs_one_installations_facts_under_its_summary() {
        let outcome = registry_command_outcome(
            &result(vec![RegistryOutcome::Installed {
                title: "channel/photon".to_string(),
                facts: vec![
                    RegistryFact {
                        label: "Agent phone number".to_string(),
                        value: "+15551234567".to_string(),
                    },
                    RegistryFact {
                        label: "Mode".to_string(),
                        value: "dev".to_string(),
                    },
                ],
                output: vec!["Configured MCP connection.".to_string()],
            }]),
            &[],
        );
        assert_eq!(
            outcome,
            RegistryCommandOutcome {
                failed: false,
                summary: "Added channel/photon".to_string(),
                message: "Agent phone number  +15551234567\nMode                dev\nConfigured MCP connection."
                    .to_string(),
            }
        );
    }

    /// eve's `registry-result-message.test.ts` > "marks unfinished setup as neutral with a resume
    /// command and flow warnings".
    #[test]
    fn marks_unfinished_setup_as_neutral_with_a_resume_command_and_flow_warnings() {
        let outcome = registry_command_outcome(
            &result(vec![RegistryOutcome::Incomplete {
                title: "channel/slack".to_string(),
                resume_command: "eve add channel/slack --skip-install".to_string(),
            }]),
            &["Wait for the Slack request to expire before retrying.".to_string()],
        );
        assert_eq!(
            outcome,
            RegistryCommandOutcome {
                failed: false,
                summary: "Added channel/slack · setup not finished".to_string(),
                message: "Finish with `eve add channel/slack --skip-install`\n\
                    ⚠ Wait for the Slack request to expire before retrying."
                    .to_string(),
            }
        );
    }

    /// eve's `registry-result-message.test.ts` > "reports a cancellation before installation
    /// without detail".
    #[test]
    fn reports_a_cancellation_before_installation_without_detail() {
        let outcome = registry_command_outcome(
            &result(vec![RegistryOutcome::Cancelled {
                title: "connection/sentry".to_string(),
            }]),
            &[],
        );
        assert_eq!(
            outcome,
            RegistryCommandOutcome {
                failed: false,
                summary: "connection/sentry not added".to_string(),
                message: String::new(),
            }
        );
    }

    /// eve's `registry-result-message.test.ts` > "splits a failure's retry hint onto its own
    /// line".
    #[test]
    fn splits_a_failures_retry_hint_onto_its_own_line() {
        let outcome = registry_command_outcome(
            &result(vec![RegistryOutcome::Failed {
                title: "channel/slack".to_string(),
                message: "Vercel CLI is not authenticated. Try again with `eve add channel/slack --skip-install`."
                    .to_string(),
            }]),
            &[],
        );
        assert_eq!(
            outcome,
            RegistryCommandOutcome {
                failed: true,
                summary: "Couldn't add channel/slack".to_string(),
                message: "Vercel CLI is not authenticated.\nTry again with `eve add channel/slack --skip-install`."
                    .to_string(),
            }
        );
    }

    /// eve's `registry-result-message.test.ts` > "lists one marked row per item when several
    /// settle".
    #[test]
    fn lists_one_marked_row_per_item_when_several_settle() {
        let outcome = registry_command_outcome(
            &result(vec![
                RegistryOutcome::Installed {
                    title: "Web Chat".to_string(),
                    facts: Vec::new(),
                    output: Vec::new(),
                },
                RegistryOutcome::Cancelled {
                    title: "Slack".to_string(),
                },
                RegistryOutcome::Failed {
                    title: "GitHub".to_string(),
                    message: "Installation failed.".to_string(),
                },
            ]),
            &[],
        );
        assert_eq!(
            outcome,
            RegistryCommandOutcome {
                failed: true,
                summary: "Added 1 of 3 items".to_string(),
                message:
                    "* Added Web Chat\n* Slack not added\n* Couldn't add GitHub\n  Installation failed."
                        .to_string(),
            }
        );
    }
}
