//! `--tag` / `--exclude-tag` filtering for the `adam eval` command (`evals/cli/filter.ts`).

use crate::types::Eval;

/// Applies `--tag` and `--exclude-tag` filtering.
///
/// An eval runs when it carries at least one `include_tags` entry (or no include filter is
/// given) and carries none of the `exclude_tags` entries. Exclusion wins over inclusion so
/// suite-level runs (for example a mock-model world suite excluding `real-model` evals) can
/// never pull in an excluded eval.
pub fn filter_evals_by_tags(
    evaluations: &[Eval],
    include_tags: &[String],
    exclude_tags: &[String],
) -> Vec<Eval> {
    evaluations
        .iter()
        .filter(|evaluation| {
            let tags = &evaluation.tags;
            if !include_tags.is_empty() && !tags.iter().any(|tag| include_tags.contains(tag)) {
                return false;
            }
            !tags.iter().any(|tag| exclude_tags.contains(tag))
        })
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{EvalDefinition, EvalInput};
    use std::sync::Arc;

    fn evaluation(id: &str, tags: &[&str]) -> Eval {
        let mut input = EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })));
        input.tags = tags.iter().map(|tag| tag.to_string()).collect();
        Eval {
            id: id.into(),
            definition: EvalDefinition { input },
        }
    }

    fn ids(evals: &[Eval]) -> Vec<&str> {
        evals.iter().map(|eval| eval.id.as_str()).collect()
    }

    #[test]
    fn no_filters_keeps_everything() {
        let evaluations = vec![evaluation("a", &[]), evaluation("b", &["smoke"])];
        assert_eq!(
            ids(&filter_evals_by_tags(&evaluations, &[], &[])),
            ["a", "b"]
        );
    }

    #[test]
    fn an_include_filter_keeps_only_tagged_evals() {
        let evaluations = vec![evaluation("a", &[]), evaluation("b", &["smoke"])];
        assert_eq!(
            ids(&filter_evals_by_tags(
                &evaluations,
                &["smoke".to_string()],
                &[]
            )),
            ["b"]
        );
    }

    #[test]
    fn an_exclude_filter_wins_over_an_include_filter() {
        let evaluations = vec![evaluation("a", &["smoke", "real-model"])];
        assert!(
            filter_evals_by_tags(
                &evaluations,
                &["smoke".to_string()],
                &["real-model".to_string()]
            )
            .is_empty()
        );
    }

    #[test]
    fn an_untagged_eval_survives_exclusion() {
        let evaluations = vec![evaluation("a", &[])];
        assert_eq!(
            ids(&filter_evals_by_tags(
                &evaluations,
                &[],
                &["real-model".to_string()]
            )),
            ["a"]
        );
    }
}

/// Ports of eve `evals/cli/filter.test.ts` ("filterEvalsByTags").
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::types::{EvalDefinition, EvalInput};
    use std::sync::Arc;

    fn create_eval(id: &str, tags: &[&str]) -> Eval {
        let mut input = EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })));
        input.tags = tags.iter().map(|tag| tag.to_string()).collect();
        Eval {
            id: id.into(),
            definition: EvalDefinition { input },
        }
    }
    fn evaluations() -> Vec<Eval> {
        vec![
            create_eval("untagged", &[]),
            create_eval("fast", &["fast"]),
            create_eval("real-model-only", &["real-model"]),
            create_eval("fast-real-model", &["fast", "real-model"]),
        ]
    }
    fn tags(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| value.to_string()).collect()
    }
    fn ids(evals: Vec<Eval>) -> Vec<String> {
        evals.into_iter().map(|eval| eval.id).collect()
    }

    #[test]
    fn returns_every_eval_when_no_filters_are_given() {
        assert_eq!(
            ids(filter_evals_by_tags(&evaluations(), &[], &[])),
            ids(evaluations())
        );
    }

    #[test]
    fn keeps_only_evals_carrying_an_include_tag() {
        assert_eq!(
            ids(filter_evals_by_tags(&evaluations(), &tags(&["fast"]), &[])),
            ["fast", "fast-real-model"]
        );
    }

    #[test]
    fn drops_evals_carrying_an_exclude_tag() {
        assert_eq!(
            ids(filter_evals_by_tags(
                &evaluations(),
                &[],
                &tags(&["real-model"])
            )),
            ["untagged", "fast"]
        );
    }

    #[test]
    fn applies_exclusion_after_inclusion() {
        assert_eq!(
            ids(filter_evals_by_tags(
                &evaluations(),
                &tags(&["fast"]),
                &tags(&["real-model"])
            )),
            ["fast"]
        );
    }

    #[test]
    fn returns_an_empty_list_when_exclusion_removes_every_match() {
        assert!(
            filter_evals_by_tags(
                &[create_eval("real-model-only", &["real-model"])],
                &[],
                &tags(&["real-model"])
            )
            .is_empty()
        );
    }

    #[test]
    fn treats_untagged_evals_as_excluded_by_include_filters_only() {
        assert_eq!(
            ids(filter_evals_by_tags(
                &[create_eval("untagged", &[])],
                &[],
                &tags(&["real-model"])
            )),
            ["untagged"]
        );
    }
}
