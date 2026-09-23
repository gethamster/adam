//! Validates and brands one authored eval (`evals/define-eval.ts`).

use crate::types::{EvalDefinition, EvalInput};

/// Defines one adam eval.
///
/// Each eval is an imperative `test(t)` function that drives the agent (`t.session`, `t.send`,
/// …) and asserts on what it produced (`t.succeeded()`, `t.check(..)`, `t.judge(..)`).
/// Organize related evals with directory nesting under `evals/`, or declare several
/// `#[adam::eval]` functions in one file to fan it out over a dataset.
///
/// A `judge` is optional: `t.judge(..)` assertions fall back to the `judge` declared in
/// `evals/evals.config.rs`, then the shared evaluation default. The judge model is used solely
/// for scoring, never for the agent under test. Eval identity is derived from the
/// `evals/<path>.eval.rs` file path by the discovery layer.
///
/// eve additionally rejects a removed legacy key (`input`/`run`/`checks`/`scores`/`expected`/
/// `thresholds`/`parseOutput`/`model`/`requires`/`cases`) and an authored `id`/`name`; in Rust
/// those are not fields of [`EvalInput`] at all, so `#[adam::eval]` rejects them at compile time
/// with the same guidance (see `adam-macros`). What remains to validate at runtime is the
/// timeout.
pub fn define_eval(input: EvalInput) -> Result<EvalDefinition, String> {
    validate_eval_input(&input)?;
    Ok(EvalDefinition { input })
}

fn validate_eval_input(_input: &EvalInput) -> Result<(), String> {
    // eve rejects only a negative or non-finite `timeoutMs` (zero is an immediate deadline);
    // `u64` makes both a type error, so nothing remains to check at runtime.
    Ok(())
}

/// The guidance eve attaches to each removed legacy key, kept here so `adam-macros` and the
/// docs render the same wording.
pub const LEGACY_KEY_GUIDANCE: &[(&str, &str)] = &[
    (
        "id",
        "Eval must not specify `id`. Eval identity is derived from the file path under evals/.",
    ),
    (
        "name",
        "Eval must not specify `name`. Eval identity is derived from the file path under evals/.",
    ),
    (
        "input",
        "Send the prompt inside `test`: `async fn test(t: EvalContext) { t.send(..).await?; }`.",
    ),
    (
        "run",
        "Rename `run` to `test`; it receives the same context `t`.",
    ),
    (
        "checks",
        "Assert inline inside `test` (e.g. `t.succeeded()`, `t.called_tool(..)`).",
    ),
    (
        "scores",
        "Use soft assertions inside `test`: `t.check(..).at_least(n)` or `t.judge(..)`.",
    ),
    (
        "expected",
        "Pass the reference value to the assertion (e.g. `t.check(turn.message, includes(value))`).",
    ),
    (
        "thresholds",
        "Put the threshold on the assertion: `.at_least(n)`.",
    ),
    (
        "parseOutput",
        "Read the value you want inside `test` and assert on it directly.",
    ),
    ("model", "Rename `model` to `judge = { model }`."),
    (
        "modelOptions",
        "Move it under `judge = { model, model_options }`.",
    ),
    (
        "cases",
        "Each `#[adam::eval]` function is one case; declare several in a file for datasets.",
    ),
    (
        "requires",
        "Point real-model evals at credentialed targets directly; dev-only routes are enforced from the live target.",
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn input() -> EvalInput {
        EvalInput::new(Arc::new(|_| Box::pin(async { Ok(()) })))
    }

    #[test]
    fn brands_a_valid_eval() {
        let definition = define_eval(input()).expect("valid");
        assert!(definition.input.tags.is_empty());
        assert!(definition.input.description.is_none());
    }

    #[test]
    fn accepts_a_zero_timeout_like_eve() {
        // eve only rejects a negative or non-finite `timeoutMs`; zero is an immediate deadline.
        let mut input = input();
        input.timeout_ms = Some(0);
        assert!(define_eval(input).is_ok());
    }

    #[test]
    fn accepts_an_explicit_timeout() {
        let mut input = input();
        input.timeout_ms = Some(30_000);
        assert_eq!(define_eval(input).unwrap().input.timeout_ms, Some(30_000));
    }

    #[test]
    fn keeps_eves_guidance_for_every_removed_key() {
        let keys: Vec<&str> = LEGACY_KEY_GUIDANCE.iter().map(|(key, _)| *key).collect();
        assert!(keys.contains(&"checks"));
        assert!(keys.contains(&"requires"));
        assert_eq!(keys.len(), 13);
    }
}

/// 1:1 ports of eve's `evals/define-eval.test.ts`.
///
/// Hand-checked, not portable at runtime: the authored `id`/`name`, the removed legacy keys
/// (`input`, `run`, `checks`, `scores`, `expected`, `thresholds`, `parseOutput`, `model`,
/// `modelOptions`, `cases`, `requires`) and a missing `test` are not fields of [`EvalInput`], so
/// `#[adam::eval]` rejects them at compile time with eve's "no longer supported" guidance
/// (`adam-macros/src/eval.rs` `rejects_every_removed_legacy_key`); an invalid `timeoutMs`
/// (negative or non-finite) is a `u64` type error.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::types::EvalJudgeConfig;
    use adam_model::evaluate::EvaluationModel;
    use std::sync::Arc;

    const TEST_MODEL: &str = "openai/gpt-5.4-mini";

    fn input() -> EvalInput {
        EvalInput::new(Arc::new(|t| {
            Box::pin(async move {
                t.send_text("hello").await?;
                Ok(())
            })
        }))
    }

    #[test]
    fn returns_a_tagged_eval_from_a_valid_test_function() {
        // eve's `_tag: "EveEval"` brand is the `EvalDefinition` type itself.
        let evaluation: EvalDefinition = define_eval(input()).expect("valid");
        assert!(evaluation.input.judge.is_none());
    }

    #[test]
    fn accepts_an_optional_judge_override() {
        let mut input = input();
        input.judge = Some(EvalJudgeConfig {
            model: Some(EvaluationModel::Id(TEST_MODEL.into())),
            model_options: None,
        });
        let evaluation = define_eval(input).unwrap();
        match evaluation.input.judge.and_then(|judge| judge.model) {
            Some(EvaluationModel::Id(id)) => assert_eq!(id, TEST_MODEL),
            other => panic!("unexpected judge model {other:?}"),
        }
    }

    #[test]
    fn accepts_valid_optional_fields() {
        let mut input = input();
        input.description = Some("A test eval".into());
        input.timeout_ms = Some(30_000);
        input.tags = vec!["tag1".into()];
        input.metadata = serde_json::json!({ "suite": "smoke" })
            .as_object()
            .cloned()
            .unwrap();
        let evaluation = define_eval(input).unwrap();
        assert_eq!(evaluation.input.description.as_deref(), Some("A test eval"));
        assert_eq!(evaluation.input.timeout_ms, Some(30_000));
        assert_eq!(evaluation.input.tags, vec!["tag1"]);
        assert_eq!(
            serde_json::Value::Object(evaluation.input.metadata),
            serde_json::json!({ "suite": "smoke" })
        );
    }
}
