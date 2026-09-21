//! Port of eve's `cli/dev/tui/vercel-trusted-sources-policy.ts`.
//!
//! Pure policy-planning logic: given a project's current Trusted Sources rules, compute the
//! smallest edit that lets a Development-environment token reach one more deployment
//! environment. Names kept as `TrustedSource*` (already generalized in eve's own naming); the
//! policy shape itself (`from`/`to` environment-slug rules) is Vercel's Deployment Protection
//! "Trusted Sources" contract and is kept verbatim, including the `development` /
//! `preview` / `production` system-environment defaults eve's `defaultRules` encodes.

use std::collections::BTreeMap;

/// One `customAllow` rule: an environment-slug pair a request is allowed to cross (eve's
/// `UpdateProjectCustomAllow`, imported from `@vercel/sdk`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrustedSourceEnvironmentRule {
    /// The source environment-slug set.
    pub from: EnvironmentSlugSet,
    /// The destination environment-slug set.
    pub to: EnvironmentSlugSet,
}

/// An environment-slug set: either an explicit list, or (`preset: "all-custom"`) every
/// non-system environment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EnvironmentSlugSet {
    /// Explicit environment slugs.
    pub slugs: Option<Vec<String>>,
    /// `"all-custom"`, when the set is defined by preset rather than an explicit list.
    pub preset: Option<String>,
}

impl EnvironmentSlugSet {
    /// A set containing exactly `slug`.
    #[must_use]
    pub fn of(slug: impl Into<String>) -> Self {
        Self {
            slugs: Some(vec![slug.into()]),
            preset: None,
        }
    }
}

/// One project's Trusted Sources policy (eve's `UpdateProjectTrustedSources`, the subset this
/// module touches: the per-project `customAllow` rule lists). Other top-level fields
/// (`oidcProviders`, additional per-project fields such as `label`) are preserved verbatim across
/// a plan even though this module never reads them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrustedSourcesPolicy {
    /// Per-project policy entries, keyed by project id.
    pub projects: BTreeMap<String, ProjectTrustedSourcesEntry>,
    /// Any other top-level policy fields, preserved as opaque JSON so a plan never drops fields
    /// this module does not model (eve's structural spread of the rest of the SDK object).
    pub extra: serde_json::Map<String, serde_json::Value>,
}

/// One project's entry within a [`TrustedSourcesPolicy`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProjectTrustedSourcesEntry {
    /// The explicit rule list, when the project has one. Absent means "use the system
    /// defaults for this project" (see [`plan_trusted_source_access`]).
    pub custom_allow: Option<Vec<TrustedSourceEnvironmentRule>>,
    /// The project's Trusted Sources label, when it has one. The only other per-project field
    /// the Vercel SDK contract keeps through a parse/serialize round-trip — any other field on
    /// the wire is dropped, matching `updateProjectTrustedSourcesFromJSON`'s (zod) schema
    /// validation in eve.
    pub label: Option<String>,
}

/// A project the Trusted Sources policy is being planned for (eve's `TrustedSourceProject`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedSourceProject {
    /// The project id.
    pub project_id: String,
    /// The project's custom (non-system) environment slugs.
    pub custom_environment_slugs: Vec<String>,
}

/// What [`plan_trusted_source_access`] decided to do (eve's `TrustedSourceAccessPlan`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrustedSourceAccessPlan {
    /// The existing policy already covers the requested access.
    Unchanged,
    /// The policy needs this replacement to cover the requested access.
    Update {
        /// The new policy.
        trusted_sources: TrustedSourcesPolicy,
    },
}

const SYSTEM_ENVIRONMENTS: [&str; 3] = ["development", "preview", "production"];

fn environment_set_includes(set: &EnvironmentSlugSet, environment: &str) -> bool {
    if set
        .slugs
        .as_ref()
        .is_some_and(|slugs| slugs.iter().any(|slug| slug == environment))
    {
        return true;
    }
    set.preset.as_deref() == Some("all-custom") && !SYSTEM_ENVIRONMENTS.contains(&environment)
}

fn rule_includes(
    rule: &TrustedSourceEnvironmentRule,
    source_environment: &str,
    target_environment: &str,
) -> bool {
    environment_set_includes(&rule.from, source_environment)
        && environment_set_includes(&rule.to, target_environment)
}

fn environment_rule(from: &str, to: &str) -> TrustedSourceEnvironmentRule {
    TrustedSourceEnvironmentRule {
        from: EnvironmentSlugSet::of(from),
        to: EnvironmentSlugSet::of(to),
    }
}

fn default_rules(project: &TrustedSourceProject) -> Vec<TrustedSourceEnvironmentRule> {
    let mut rules = vec![
        environment_rule("production", "production"),
        environment_rule("preview", "preview"),
        environment_rule("development", "preview"),
    ];
    for environment in &project.custom_environment_slugs {
        rules.push(environment_rule(environment, environment));
    }
    rules
}

/// Input for [`plan_trusted_source_access`].
pub struct PlanTrustedSourceAccessInput {
    /// The project the access is for.
    pub project: TrustedSourceProject,
    /// The deployment environment a Development token must be able to reach.
    pub target_environment: String,
    /// The project's current Trusted Sources policy, if it has one.
    pub trusted_sources: Option<TrustedSourcesPolicy>,
}

/// Plans the smallest policy update that lets a project's Development token reach one of that
/// same project's deployment environments (eve's `planTrustedSourceAccess`).
#[must_use]
pub fn plan_trusted_source_access(input: PlanTrustedSourceAccessInput) -> TrustedSourceAccessPlan {
    let PlanTrustedSourceAccessInput {
        project,
        target_environment,
        trusted_sources,
    } = input;

    let project_rule = trusted_sources
        .as_ref()
        .and_then(|policy| policy.projects.get(&project.project_id).cloned());
    let existing_rules = project_rule
        .as_ref()
        .and_then(|entry| entry.custom_allow.clone())
        .unwrap_or_else(|| default_rules(&project));

    if existing_rules
        .iter()
        .any(|rule| rule_includes(rule, "development", &target_environment))
    {
        return TrustedSourceAccessPlan::Unchanged;
    }

    let mut custom_allow = existing_rules;
    custom_allow.push(environment_rule("development", &target_environment));

    let mut policy = trusted_sources.unwrap_or_default();
    let entry = policy.projects.entry(project.project_id).or_default();
    entry.custom_allow = Some(custom_allow);
    if let Some(project_rule) = project_rule {
        entry.label = project_rule.label;
    }

    TrustedSourceAccessPlan::Update {
        trusted_sources: policy,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(from: &str, to: &str) -> TrustedSourceEnvironmentRule {
        environment_rule(from, to)
    }

    fn self_project() -> TrustedSourceProject {
        TrustedSourceProject {
            project_id: "prj_target".into(),
            custom_environment_slugs: Vec::new(),
        }
    }

    #[test]
    fn leaves_the_same_project_development_to_preview_default_unchanged() {
        let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
            project: self_project(),
            target_environment: "preview".into(),
            trusted_sources: None,
        });
        assert_eq!(plan, TrustedSourceAccessPlan::Unchanged);
    }

    #[test]
    fn preserves_self_access_defaults_when_adding_development_to_production() {
        let mut trusted_sources = TrustedSourcesPolicy::default();
        trusted_sources.projects.insert(
            "prj_other".into(),
            ProjectTrustedSourcesEntry {
                custom_allow: None,
                label: None,
            },
        );

        let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
            project: self_project(),
            target_environment: "production".into(),
            trusted_sources: Some(trusted_sources),
        });

        match plan {
            TrustedSourceAccessPlan::Update { trusted_sources } => {
                let entry = trusted_sources.projects.get("prj_target").unwrap();
                assert_eq!(
                    entry.custom_allow.as_ref().unwrap(),
                    &vec![
                        rule("production", "production"),
                        rule("preview", "preview"),
                        rule("development", "preview"),
                        rule("development", "production"),
                    ]
                );
                assert!(trusted_sources.projects.contains_key("prj_other"));
            }
            other => panic!("expected an update, got {other:?}"),
        }
    }

    #[test]
    fn appends_to_explicit_rules_without_restoring_removed_defaults() {
        let mut trusted_sources = TrustedSourcesPolicy::default();
        trusted_sources.projects.insert(
            "prj_target".into(),
            ProjectTrustedSourcesEntry {
                custom_allow: Some(vec![rule("preview", "preview")]),
                label: None,
            },
        );

        let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
            project: self_project(),
            target_environment: "production".into(),
            trusted_sources: Some(trusted_sources),
        });

        match plan {
            TrustedSourceAccessPlan::Update { trusted_sources } => {
                let entry = trusted_sources.projects.get("prj_target").unwrap();
                assert_eq!(
                    entry.custom_allow.as_ref().unwrap(),
                    &vec![
                        rule("preview", "preview"),
                        rule("development", "production")
                    ]
                );
            }
            other => panic!("expected an update, got {other:?}"),
        }
    }

    #[test]
    fn preserves_custom_environment_defaults_before_adding_development_access() {
        let project = TrustedSourceProject {
            project_id: "prj_target".into(),
            custom_environment_slugs: vec!["staging".into()],
        };
        let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
            project,
            target_environment: "staging".into(),
            trusted_sources: None,
        });

        match plan {
            TrustedSourceAccessPlan::Update { trusted_sources } => {
                let entry = trusted_sources.projects.get("prj_target").unwrap();
                assert_eq!(
                    entry.custom_allow.as_ref().unwrap(),
                    &vec![
                        rule("production", "production"),
                        rule("preview", "preview"),
                        rule("development", "preview"),
                        rule("staging", "staging"),
                        rule("development", "staging"),
                    ]
                );
            }
            other => panic!("expected an update, got {other:?}"),
        }
    }

    #[test]
    fn is_idempotent_when_an_existing_rule_already_covers_the_pair() {
        let mut trusted_sources = TrustedSourcesPolicy::default();
        trusted_sources.projects.insert(
            "prj_target".into(),
            ProjectTrustedSourcesEntry {
                custom_allow: Some(vec![TrustedSourceEnvironmentRule {
                    from: EnvironmentSlugSet {
                        slugs: Some(vec!["development".into(), "preview".into()]),
                        preset: None,
                    },
                    to: EnvironmentSlugSet {
                        slugs: Some(vec!["preview".into(), "production".into()]),
                        preset: None,
                    },
                }]),
                label: None,
            },
        );

        let plan = plan_trusted_source_access(PlanTrustedSourceAccessInput {
            project: self_project(),
            target_environment: "production".into(),
            trusted_sources: Some(trusted_sources),
        });
        assert_eq!(plan, TrustedSourceAccessPlan::Unchanged);
    }

    #[test]
    fn all_custom_preset_covers_every_non_system_environment() {
        let set = EnvironmentSlugSet {
            slugs: None,
            preset: Some("all-custom".into()),
        };
        assert!(environment_set_includes(&set, "staging"));
        assert!(!environment_set_includes(&set, "production"));
    }
}
