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

fn validate_eval_input(input: &EvalInput) -> Result<(), String> {
    // eve also rejects a negative `timeoutMs`; `u64` makes that a type error.
    if input.timeout_ms == Some(0) {
        return Err("Eval `timeout_ms` must be greater than zero.".to_string());
    }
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
    fn rejects_a_zero_timeout() {
        let mut input = input();
        input.timeout_ms = Some(0);
        assert_eq!(
            define_eval(input).unwrap_err(),
            "Eval `timeout_ms` must be greater than zero."
        );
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
