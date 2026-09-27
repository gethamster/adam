//! Port of eve's `cli/dev/tui/registry-result-message.ts`.
//!
//! Renders the shared "installing registry selections" progress line and the final report once
//! that transient panel closes, for both `/add` and initial onboarding. eve imports its two
//! payload shapes, `RegistryCatalogItem` and `RegistrySessionResult`, from `#cli/commands/
//! registry.js` and `#setup/flows/registry-session.js` — files outside this port's scope (and,
//! for `RegistrySessionResult`, not backed by any crate `adam-tui` depends on). The types below
//! carry only the fields this module actually reads from them; the richer originals live
//! wherever the registry setup flow is ported.

/// The subset of eve's `RegistryCatalogItem` that [`registry_item_progress`] reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryCatalogItem {
    /// The catalog entry's stable id.
    pub name: String,
    /// A human-friendly name, shown instead of `name` when present.
    pub title: Option<String>,
}

/// One `label`/`value` fact shown under an installed item (eve's inline `{label, value}` shape
/// on `RegistrySessionResult.items[].facts`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryFact {
    /// The fact's left column, e.g. `"Agent phone number"`.
    pub label: String,
    /// The fact's right column, e.g. `"+15551234567"`.
    pub value: String,
}

/// An item the registry session installed (eve's `RegistrySessionResult.items[]` element).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryInstalledItem {
    /// The item's display title.
    pub title: String,
    /// Key facts surfaced under the item (e.g. a provisioned phone number).
    pub facts: Vec<RegistryFact>,
    /// Free-form setup output lines.
    pub output: Vec<String>,
}

/// An item the registry session failed to install (eve's `RegistrySessionResult.failures[]`
/// element).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegistryFailure {
    /// The item's display title.
    pub title: String,
    /// Why it failed, possibly multi-sentence.
    pub message: String,
}

/// One entry of eve's optional, richer `RegistrySessionResult.outcomes[]`. When present it
/// takes priority over reconstructing outcomes from `items`/`failures` alone, since only
/// `outcomes` can represent a `Cancelled` selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RegistryOutcome {
    /// Installed successfully.
    Installed {
        /// The item's display title.
        title: String,
        /// Key facts surfaced under the item.
        facts: Vec<RegistryFact>,
        /// Free-form setup output lines.
        output: Vec<String>,
    },
    /// Failed to install.
    Failed {
        /// The item's display title.
        title: String,
        /// Why it failed.
        message: String,
    },
    /// The user backed out of this selection before it installed.
    Cancelled {
        /// The item's display title.
        title: String,
    },
}

impl RegistryOutcome {
    fn title(&self) -> &str {
        match self {
            RegistryOutcome::Installed { title, .. }
            | RegistryOutcome::Failed { title, .. }
            | RegistryOutcome::Cancelled { title } => title,
        }
    }
}

/// The subset of eve's `RegistrySessionResult` that this module's formatters read.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct RegistrySessionResult {
    /// Selections that installed successfully.
    pub items: Vec<RegistryInstalledItem>,
    /// Selections that failed to install.
    pub failures: Vec<RegistryFailure>,
    /// The richer per-selection outcome list, when the caller tracked one.
    pub outcomes: Option<Vec<RegistryOutcome>>,
    /// Whether the session was stopped before every selection was attempted.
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

/// The tone eve's `registryResultTone` returns as `"success" | "error" | undefined`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultTone {
    /// At least one selection installed and none were cancelled mid-session.
    Success,
    /// Every selection failed and none installed.
    Error,
}

/// Chooses the tone for the transient result banner.
#[must_use]
pub fn registry_result_tone(result: &RegistrySessionResult) -> Option<ResultTone> {
    if !result.failures.is_empty() && result.items.is_empty() {
        return Some(ResultTone::Error);
    }
    let any_cancelled = result.outcomes.as_ref().is_some_and(|outcomes| {
        outcomes
            .iter()
            .any(|o| matches!(o, RegistryOutcome::Cancelled { .. }))
    });
    if any_cancelled {
        return None;
    }
    if result.items.is_empty() {
        None
    } else {
        Some(ResultTone::Success)
    }
}

fn joined_titles(titles: &[String]) -> String {
    match titles {
        [] => String::new(),
        [only] => only.clone(),
        [first, second] => format!("{first} and {second}"),
        _ => {
            let (last, rest) = titles.split_last().expect("non-empty by the arms above");
            format!("{}, and {last}", rest.join(", "))
        }
    }
}

fn format_failure_message(message: &str) -> String {
    message.replace(" Try again with `", "\nTry again with `")
}

fn result_headline(outcomes: &[RegistryOutcome], installed_titles: &[String]) -> String {
    let failed = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, RegistryOutcome::Failed { .. }))
        .count();
    let cancelled = outcomes
        .iter()
        .filter(|outcome| matches!(outcome, RegistryOutcome::Cancelled { .. }))
        .count();
    if failed == 0 && cancelled == 0 {
        return format!("Added {}", joined_titles(installed_titles));
    }

    let installed = outcomes.len() - failed - cancelled;
    let parts: Vec<String> = [
        (installed > 0).then(|| format!("{installed} added")),
        (failed > 0).then(|| format!("{failed} failed")),
        (cancelled > 0).then(|| format!("{cancelled} cancelled")),
    ]
    .into_iter()
    .flatten()
    .collect();
    format!(
        "{} {}: {}",
        outcomes.len(),
        if outcomes.len() == 1 {
            "addition"
        } else {
            "additions"
        },
        parts.join(", ")
    )
}

/// Formats structured registry setup results after their temporary panel closes.
#[must_use]
pub fn format_registry_session_result(result: &RegistrySessionResult) -> String {
    let reconstructed;
    let outcomes: &[RegistryOutcome] = match &result.outcomes {
        Some(outcomes) => outcomes,
        None => {
            reconstructed = result
                .items
                .iter()
                .map(|item| RegistryOutcome::Installed {
                    title: item.title.clone(),
                    facts: item.facts.clone(),
                    output: item.output.clone(),
                })
                .chain(
                    result
                        .failures
                        .iter()
                        .map(|failure| RegistryOutcome::Failed {
                            title: failure.title.clone(),
                            message: failure.message.clone(),
                        }),
                )
                .collect::<Vec<_>>();
            &reconstructed
        }
    };

    let installed_titles: Vec<String> =
        result.items.iter().map(|item| item.title.clone()).collect();
    let mut lines = vec![result_headline(outcomes, &installed_titles)];

    for outcome in outcomes {
        let marker = match outcome {
            RegistryOutcome::Installed { .. } => "✓",
            RegistryOutcome::Failed { .. } => "⨯",
            RegistryOutcome::Cancelled { .. } => "–",
        };
        lines.push(String::new());
        lines.push(format!("  {marker} {}", outcome.title()));
        match outcome {
            RegistryOutcome::Cancelled { .. } => lines.push("    Cancelled.".to_string()),
            RegistryOutcome::Failed { message, .. } => {
                lines.extend(
                    format_failure_message(message)
                        .split('\n')
                        .map(|line| format!("    {line}")),
                );
            }
            RegistryOutcome::Installed { facts, output, .. } => {
                if facts.is_empty() && output.is_empty() {
                    lines.push("    Installed.".to_string());
                } else {
                    let width = facts
                        .iter()
                        .map(|fact| fact.label.chars().count())
                        .max()
                        .unwrap_or(0);
                    for fact in facts {
                        lines.push(format!(
                            "    {label:width$}  {}",
                            fact.value,
                            label = fact.label
                        ));
                    }
                    lines.extend(output.iter().map(|line| format!("    {line}")));
                }
            }
        }
    }

    if result.cancelled == Some(true) {
        lines.push(String::new());
        lines.push("Setup stopped before the remaining selections were added.".to_string());
    }
    lines.join("\n")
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

    fn installed(title: &str) -> RegistryInstalledItem {
        RegistryInstalledItem {
            title: title.to_string(),
            facts: Vec::new(),
            output: Vec::new(),
        }
    }

    #[test]
    fn formats_installed_items_and_multiline_failures_in_one_report() {
        let result = RegistrySessionResult {
            items: vec![
                installed("Web Chat"),
                RegistryInstalledItem {
                    title: "Photon iMessage".to_string(),
                    facts: vec![RegistryFact {
                        label: "Agent phone number".to_string(),
                        value: "+15551234567".to_string(),
                    }],
                    output: vec!["Configured MCP connection.".to_string()],
                },
            ],
            failures: vec![RegistryFailure {
                title: "Slack".to_string(),
                message: "Vercel CLI is not authenticated. Try again with `eve add channel/slack --skip-install`."
                    .to_string(),
            }],
            outcomes: None,
            cancelled: None,
        };

        assert_eq!(
            format_registry_session_result(&result),
            "3 additions: 2 added, 1 failed\n\n\
             \u{20}\u{20}✓ Web Chat\n\
             \u{20}\u{20}\u{20}\u{20}Installed.\n\n\
             \u{20}\u{20}✓ Photon iMessage\n\
             \u{20}\u{20}\u{20}\u{20}Agent phone number  +15551234567\n\
             \u{20}\u{20}\u{20}\u{20}Configured MCP connection.\n\n\
             \u{20}\u{20}⨯ Slack\n\
             \u{20}\u{20}\u{20}\u{20}Vercel CLI is not authenticated.\n\
             \u{20}\u{20}\u{20}\u{20}Try again with `eve add channel/slack --skip-install`."
        );
        assert_eq!(registry_result_tone(&result), Some(ResultTone::Success));
    }

    #[test]
    fn gives_an_all_failed_report_a_meaningful_headline() {
        let result = RegistrySessionResult {
            items: Vec::new(),
            failures: vec![
                RegistryFailure {
                    title: "Web Chat".to_string(),
                    message: "Dependency installation failed.".to_string(),
                },
                RegistryFailure {
                    title: "Notion".to_string(),
                    message: "Vercel Connect setup failed.".to_string(),
                },
            ],
            outcomes: None,
            cancelled: None,
        };

        assert_eq!(
            format_registry_session_result(&result),
            "2 additions: 2 failed\n\n\
             \u{20}\u{20}⨯ Web Chat\n\
             \u{20}\u{20}\u{20}\u{20}Dependency installation failed.\n\n\
             \u{20}\u{20}⨯ Notion\n\
             \u{20}\u{20}\u{20}\u{20}Vercel Connect setup failed."
        );
        assert_eq!(registry_result_tone(&result), Some(ResultTone::Error));
    }

    #[test]
    fn reports_every_installed_cancelled_and_failed_selection_in_order() {
        let result = RegistrySessionResult {
            items: vec![installed("Web Chat"), installed("Notion")],
            failures: vec![RegistryFailure {
                title: "GitHub".to_string(),
                message: "Installation failed.".to_string(),
            }],
            outcomes: Some(vec![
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
                RegistryOutcome::Installed {
                    title: "Notion".to_string(),
                    facts: Vec::new(),
                    output: Vec::new(),
                },
            ]),
            cancelled: None,
        };

        assert_eq!(
            format_registry_session_result(&result),
            "4 additions: 2 added, 1 failed, 1 cancelled\n\n\
             \u{20}\u{20}✓ Web Chat\n\
             \u{20}\u{20}\u{20}\u{20}Installed.\n\n\
             \u{20}\u{20}– Slack\n\
             \u{20}\u{20}\u{20}\u{20}Cancelled.\n\n\
             \u{20}\u{20}⨯ GitHub\n\
             \u{20}\u{20}\u{20}\u{20}Installation failed.\n\n\
             \u{20}\u{20}✓ Notion\n\
             \u{20}\u{20}\u{20}\u{20}Installed."
        );
        // A cancelled outcome withholds the success tone even though items installed.
        assert_eq!(registry_result_tone(&result), None);
    }

    #[test]
    fn a_stopped_session_appends_a_trailing_note() {
        let result = RegistrySessionResult {
            items: vec![installed("Web Chat")],
            failures: Vec::new(),
            outcomes: None,
            cancelled: Some(true),
        };
        assert!(
            format_registry_session_result(&result)
                .ends_with("Setup stopped before the remaining selections were added.")
        );
    }

    #[test]
    fn an_empty_result_has_no_tone() {
        assert_eq!(
            registry_result_tone(&RegistrySessionResult::default()),
            None
        );
    }
}
