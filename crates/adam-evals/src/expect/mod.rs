//! Value-level assertion builders applied with `t.check(value, ..)` (`evals/expect/index.ts`).

pub mod levenshtein;

use std::fmt;
use std::sync::Arc;

use adam_protocol::JsonValue;
use regex::Regex;
use serde::de::DeserializeOwned;

use crate::diagnostics::{format_diagnostic_value, to_diagnostic_metadata_value};
use crate::r#match::{deep_equals, test_regexp};
use crate::types::{Assertion, AssertionEvaluation, AssertionSeverity, json_map};

pub use levenshtein::levenshtein_similarity;

/// One problem reported by an [`OutputSchema`] (eve's `StandardSchemaV1.Issue`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaIssue {
    /// Dotted path to the offending value, empty for the root.
    pub path: Vec<String>,
    pub message: String,
}

impl SchemaIssue {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            path: Vec::new(),
            message: message.into(),
        }
    }

    pub fn at(path: impl IntoIterator<Item = String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into_iter().collect(),
            message: message.into(),
        }
    }
}

impl fmt::Display for SchemaIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.path.is_empty() {
            f.write_str(&self.message)
        } else {
            write!(f, "{}: {}", self.path.join("."), self.message)
        }
    }
}

/// adam's stand-in for eve's Standard Schema (`StandardSchemaV1`): anything that can validate a
/// JSON value and report issues. Implemented for closures, and [`typed`] adapts any
/// `serde::Deserialize` type into one.
pub trait OutputSchema: Send + Sync {
    fn validate(&self, value: &JsonValue) -> Result<(), Vec<SchemaIssue>>;
}

impl<F> OutputSchema for F
where
    F: Fn(&JsonValue) -> Result<(), Vec<SchemaIssue>> + Send + Sync,
{
    fn validate(&self, value: &JsonValue) -> Result<(), Vec<SchemaIssue>> {
        self(value)
    }
}

/// A schema that accepts exactly the values that deserialize into `T`.
pub fn typed<T: DeserializeOwned>() -> Arc<dyn OutputSchema> {
    Arc::new(
        move |value: &JsonValue| match serde_json::from_value::<T>(value.clone()) {
            Ok(_) => Ok(()),
            Err(error) => Err(vec![SchemaIssue::new(error.to_string())]),
        },
    )
}

fn make_assertion(
    name: impl Into<String>,
    severity: AssertionSeverity,
    threshold: Option<f64>,
    evaluate: impl Fn(JsonValue) -> AssertionEvaluation + Send + Sync + 'static,
) -> Assertion {
    let evaluate = Arc::new(evaluate);
    Assertion::new(
        name,
        severity,
        threshold,
        Arc::new(move |value| {
            let evaluate = Arc::clone(&evaluate);
            Box::pin(async move { evaluate(value) })
        }),
    )
}

/// The string coercion eve applies before a text comparison (`String(value ?? "")`).
fn as_text(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => String::new(),
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Passes when the value (coerced to a string) contains `substring`. A hard gate by default.
pub fn includes(substring: impl Into<String>) -> Assertion {
    let substring = substring.into();
    let name = format!("includes({substring})");
    let expected = substring.clone();
    make_assertion(name, AssertionSeverity::Gate, None, move |value| {
        let text = as_text(&value);
        if text.contains(&substring) {
            return AssertionEvaluation::pass();
        }
        AssertionEvaluation::fail(format!(
            "expected {} to include {}",
            format_diagnostic_value(&JsonValue::String(text.clone())),
            format_diagnostic_value(&JsonValue::String(expected.clone()))
        ))
        .with_metadata(json_map([
            ("actual".into(), JsonValue::String(text)),
            ("expected".into(), JsonValue::String(expected.clone())),
        ]))
    })
}

/// Passes when the value (coerced to a string) matches `pattern`. A hard gate by default.
pub fn includes_regex(pattern: Regex) -> Assertion {
    let name = format!("includes({})", pattern.as_str());
    make_assertion(name, AssertionSeverity::Gate, None, move |value| {
        let text = as_text(&value);
        if test_regexp(&pattern, &text) {
            return AssertionEvaluation::pass();
        }
        AssertionEvaluation::fail(format!(
            "expected {} to include {}",
            format_diagnostic_value(&JsonValue::String(text.clone())),
            format_diagnostic_value(&JsonValue::String(pattern.as_str().to_string()))
        ))
        .with_metadata(json_map([
            ("actual".into(), JsonValue::String(text)),
            (
                "expected".into(),
                JsonValue::String(pattern.as_str().to_string()),
            ),
        ]))
    })
}

/// Passes when `predicate` returns true for the supplied value.
///
/// eve throws on a blank label; adam returns the error so the caller can decide. [`satisfies`]
/// folds it into a failing assertion, which is how the eval reports it either way.
pub fn try_satisfies(
    predicate: impl Fn(&JsonValue) -> bool + Send + Sync + 'static,
    label: impl Into<String>,
) -> Result<Assertion, String> {
    let label = label.into();
    if label.trim().is_empty() {
        return Err("satisfies() requires a non-empty label.".to_string());
    }
    let name = format!("satisfies({label})");
    Ok(make_assertion(
        name,
        AssertionSeverity::Gate,
        None,
        move |value| {
            if predicate(&value) {
                return AssertionEvaluation::pass();
            }
            AssertionEvaluation::fail(format!(
                "predicate did not hold for {}",
                format_diagnostic_value(&value)
            ))
            .with_metadata(json_map([
                ("actual".into(), to_diagnostic_metadata_value(value)),
                ("predicate".into(), JsonValue::String(label.clone())),
            ]))
        },
    ))
}

/// [`try_satisfies`], with a blank label reported as a failing assertion.
pub fn satisfies(
    predicate: impl Fn(&JsonValue) -> bool + Send + Sync + 'static,
    label: impl Into<String>,
) -> Assertion {
    match try_satisfies(predicate, label) {
        Ok(assertion) => assertion,
        Err(message) => make_assertion("satisfies", AssertionSeverity::Gate, None, move |_| {
            AssertionEvaluation::fail(message.clone())
        }),
    }
}

/// Passes when the value deep-equals `expected` (exact structural equality). Gate by default.
pub fn equals(expected: JsonValue) -> Assertion {
    make_assertion("equals", AssertionSeverity::Gate, None, move |value| {
        if deep_equals(&value, &expected) {
            return AssertionEvaluation::pass();
        }
        AssertionEvaluation::fail(format!(
            "expected {}; received {}",
            format_diagnostic_value(&expected),
            format_diagnostic_value(&value)
        ))
        .with_metadata(json_map([
            ("actual".into(), to_diagnostic_metadata_value(value)),
            (
                "expected".into(),
                to_diagnostic_metadata_value(expected.clone()),
            ),
        ]))
    })
}

/// Passes when the value validates against an [`OutputSchema`]. A hard gate by default.
pub fn matches(schema: Arc<dyn OutputSchema>) -> Assertion {
    make_assertion(
        "matches",
        AssertionSeverity::Gate,
        None,
        move |value| match schema.validate(&value) {
            Ok(()) => AssertionEvaluation::pass(),
            Err(issues) => AssertionEvaluation::fail(format!(
                "schema validation failed: {}",
                format_schema_issues(&issues)
            ))
            .with_metadata(json_map([
                ("actual".into(), to_diagnostic_metadata_value(value)),
                (
                    "issues".into(),
                    JsonValue::Array(
                        issues
                            .iter()
                            .map(|issue| JsonValue::String(issue.to_string()))
                            .collect(),
                    ),
                ),
            ])),
        },
    )
}

/// Scores normalized character-level Levenshtein similarity between the value and `expected`.
/// Soft by default — tracked unless you set a bar with `.at_least(..)`.
pub fn similarity(expected: impl Into<String>) -> Assertion {
    let expected = expected.into();
    make_assertion("similarity", AssertionSeverity::Soft, None, move |value| {
        let actual = as_text(&value);
        AssertionEvaluation {
            score: levenshtein_similarity(&actual, &expected),
            message: Some(format!(
                "expected similarity to {}; received {}",
                format_diagnostic_value(&JsonValue::String(expected.clone())),
                format_diagnostic_value(&JsonValue::String(actual.clone()))
            )),
            metadata: Some(json_map([
                ("actual".into(), JsonValue::String(actual)),
                ("expected".into(), JsonValue::String(expected.clone())),
            ])),
        }
    })
}

/// Joins schema issues the way eve's `formatSchemaIssue` does.
pub fn format_schema_issues(issues: &[SchemaIssue]) -> String {
    issues
        .iter()
        .map(SchemaIssue::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use serde_json::json;

    #[tokio::test]
    async fn includes_passes_on_a_substring_and_reports_the_actual_value() {
        let assertion = includes("Paris");
        assert_eq!(assertion.score(json!("Weather in Paris")).await, 1.0);

        let outcome = assertion.evaluate(json!("Weather in Berlin")).await;
        assert_eq!(outcome.score, 0.0);
        assert_eq!(
            outcome.message.as_deref(),
            Some(r#"expected "Weather in Berlin" to include "Paris""#)
        );
    }

    #[tokio::test]
    async fn includes_coerces_null_to_the_empty_string() {
        assert_eq!(includes("x").score(json!(null)).await, 0.0);
        assert_eq!(includes("").score(json!(null)).await, 1.0);
    }

    #[tokio::test]
    async fn includes_regex_tests_the_pattern() {
        let assertion = includes_regex(Regex::new("^Weather").unwrap());
        assert_eq!(assertion.score(json!("Weather in Paris")).await, 1.0);
        assert_eq!(assertion.score(json!("Today: Weather")).await, 0.0);
    }

    #[tokio::test]
    async fn satisfies_requires_a_non_empty_label() {
        assert!(try_satisfies(|_| true, " ").is_err());
        let folded = satisfies(|_| true, " ");
        let outcome = folded.evaluate(json!(1)).await;
        assert_eq!(outcome.score, 0.0);
        assert_eq!(
            outcome.message.as_deref(),
            Some("satisfies() requires a non-empty label.")
        );
    }

    #[tokio::test]
    async fn satisfies_runs_the_predicate() {
        let assertion = satisfies(|value| value.as_i64() == Some(3), "is three");
        assert_eq!(assertion.name, "satisfies(is three)");
        assert_eq!(assertion.score(json!(3)).await, 1.0);
        assert_eq!(assertion.score(json!(4)).await, 0.0);
    }

    #[tokio::test]
    async fn equals_is_exact_structural_equality() {
        let assertion = equals(json!({ "a": 1 }));
        assert_eq!(assertion.score(json!({ "a": 1 })).await, 1.0);
        assert_eq!(assertion.score(json!({ "a": 1, "b": 2 })).await, 0.0);
    }

    #[tokio::test]
    async fn matches_validates_against_a_typed_schema() {
        #[derive(Deserialize)]
        struct Forecast {
            #[allow(dead_code)]
            city: String,
        }
        let assertion = matches(typed::<Forecast>());
        assert_eq!(assertion.score(json!({ "city": "Paris" })).await, 1.0);
        let outcome = assertion.evaluate(json!({ "city": 3 })).await;
        assert_eq!(outcome.score, 0.0);
        assert!(
            outcome
                .message
                .as_deref()
                .unwrap()
                .starts_with("schema validation failed: ")
        );
    }

    #[tokio::test]
    async fn similarity_is_soft_and_scores_edit_distance() {
        let assertion = similarity("Paris");
        assert_eq!(assertion.severity, AssertionSeverity::Soft);
        assert_eq!(assertion.score(json!("Paris")).await, 1.0);
        assert_eq!(assertion.score(json!("Parid")).await, 0.8);
    }

    #[tokio::test]
    async fn chaining_overrides_severity_and_threshold() {
        let base = similarity("Paris");
        assert_eq!(base.at_least(0.9).threshold, Some(0.9));
        assert_eq!(base.gate(None).severity, AssertionSeverity::Gate);
        assert_eq!(base.soft(Some(0.5)).threshold, Some(0.5));
        // The original is untouched: chaining returns a new assertion, as eve's does.
        assert_eq!(base.threshold, None);
    }

    #[test]
    fn schema_issues_render_their_path() {
        assert_eq!(
            format_schema_issues(&[
                SchemaIssue::new("root problem"),
                SchemaIssue::at(["a".into(), "b".into()], "nested problem"),
            ]),
            "root problem; a.b: nested problem"
        );
    }
}

/// Ports of eve `evals/expect/index.test.ts` ("expect builders"). "makes arbitrary diagnostic
/// values safe for JSON artifacts" (bigint and circular values) has no analogue: assertion values
/// are `serde_json::Value`, which is always JSON-safe and acyclic.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn includes_scores_1_on_substring_0_otherwise_gate_by_default() {
        let assertion = includes("foo");
        assert_eq!(assertion.severity, AssertionSeverity::Gate);
        assert_eq!(assertion.score(json!("a foo b")).await, 1.0);
        assert_eq!(assertion.score(json!("bar")).await, 0.0);
        assert_eq!(assertion.score(JsonValue::Null).await, 0.0);
    }

    #[tokio::test]
    async fn includes_accepts_regular_expressions() {
        assert_eq!(
            includes_regex(Regex::new("(?i)hello").unwrap())
                .score(json!("Hello there"))
                .await,
            1.0
        );
        assert_eq!(
            includes_regex(Regex::new("(?i)missing").unwrap())
                .score(json!("Hello there"))
                .await,
            0.0
        );
    }

    #[tokio::test]
    async fn satisfies_names_and_evaluates_a_custom_predicate() {
        let assertion = satisfies(
            |value| value.as_f64().is_some_and(|n| n > 2.0),
            "greater than two",
        );
        assert_eq!(assertion.name, "satisfies(greater than two)");
        assert_eq!(assertion.score(json!(3)).await, 1.0);
        assert_eq!(assertion.score(json!(2)).await, 0.0);
    }

    #[tokio::test]
    async fn equals_deep_compares_structurally_gate_by_default() {
        let assertion = equals(json!({"a": 1, "b": [2, 3]}));
        assert_eq!(assertion.severity, AssertionSeverity::Gate);
        assert_eq!(assertion.score(json!({"a": 1, "b": [2, 3]})).await, 1.0);
        assert_eq!(assertion.score(json!({"a": 1, "b": [2, 4]})).await, 0.0);
        assert_eq!(assertion.score(json!({"a": 1})).await, 0.0);
    }

    #[tokio::test]
    async fn retains_actual_and_expected_values_for_failed_checks() {
        let evaluation = equals(json!({"city": "Brooklyn"}))
            .evaluate(json!({"city": "Queens"}))
            .await;
        assert_eq!(evaluation.score, 0.0);
        assert_eq!(
            evaluation.message.as_deref(),
            Some(r#"expected {"city":"Brooklyn"}; received {"city":"Queens"}"#)
        );
        assert_eq!(
            evaluation.metadata.map(JsonValue::Object),
            Some(json!({"actual": {"city": "Queens"}, "expected": {"city": "Brooklyn"}}))
        );
    }

    #[tokio::test]
    async fn similarity_is_soft_by_default_and_scores_1_on_an_exact_match() {
        let assertion = similarity("hello");
        assert_eq!(assertion.severity, AssertionSeverity::Soft);
        assert_eq!(assertion.threshold, None);
        assert_eq!(assertion.score(json!("hello")).await, 1.0);
    }

    #[tokio::test]
    async fn preserves_levenshtein_similarity() {
        let cases: [(JsonValue, &str, f64); 9] = [
            (json!(""), "", 1.0),
            (json!(""), "abc", 0.0),
            (json!("abc"), "", 0.0),
            (json!("kitten"), "sitting", 1.0 - 3.0 / 7.0),
            (json!("abc"), "xyz", 0.0),
            (json!("😀"), "😃", 0.5),
            (json!("é"), "e", 0.0),
            (JsonValue::Null, "", 1.0),
            (json!(42), "42", 1.0),
        ];
        for (actual, expected, score) in cases {
            assert_eq!(
                similarity(expected).score(actual.clone()).await,
                score,
                "{actual} vs {expected:?}"
            );
        }
    }

    #[test]
    fn chaining_overrides_severity_and_threshold_without_mutating_the_original() {
        let base = includes("x");

        let soft = base.soft(None);
        assert_eq!(soft.severity, AssertionSeverity::Soft);
        assert_eq!(soft.threshold, None);

        let gated = base.at_least(0.6);
        assert_eq!(gated.severity, AssertionSeverity::Soft);
        assert_eq!(gated.threshold, Some(0.6));

        let hard = similarity("x").gate(Some(0.8));
        assert_eq!(hard.severity, AssertionSeverity::Gate);
        assert_eq!(hard.threshold, Some(0.8));

        assert_eq!(base.severity, AssertionSeverity::Gate);
    }
}
