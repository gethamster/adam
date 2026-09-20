//! Validates and brands the run-wide eval configuration (`evals/define-eval-config.ts`).

use crate::types::{EvalConfig, EvalConfigInput};

/// Defines the run-wide configuration shared by every eval, authored in
/// `evals/evals.config.rs` with `adam::eval_config!`.
///
/// Exactly one `evals.config.rs` is required. It supplies the optional default `judge` model for
/// `t.judge(..)` assertions (so individual evals need not repeat it), optional run-level
/// `reporters`, a default `max_concurrency` and a default `timeout_ms`. CLI flags
/// (`--max-concurrency`, `--timeout`) and per-eval values take precedence over the defaults.
///
/// eve also rejects a non-array `reporters`; that is a type error in Rust.
pub fn define_eval_config(input: EvalConfigInput) -> Result<EvalConfig, String> {
    validate_eval_config_input(&input)?;
    Ok(EvalConfig { input })
}

fn validate_eval_config_input(input: &EvalConfigInput) -> Result<(), String> {
    if input.max_concurrency == Some(0) {
        return Err("Eval config `max_concurrency` must be a positive integer.".to_string());
    }
    if input.timeout_ms == Some(0) {
        return Err("Eval config `timeout_ms` must be greater than zero.".to_string());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn brands_a_valid_config() {
        let config = define_eval_config(EvalConfigInput::default()).expect("valid");
        assert!(config.max_concurrency.is_none());
        assert!(config.reporters.is_empty());
    }

    #[test]
    fn rejects_a_non_positive_max_concurrency() {
        let input = EvalConfigInput {
            max_concurrency: Some(0),
            ..EvalConfigInput::default()
        };
        assert_eq!(
            define_eval_config(input).unwrap_err(),
            "Eval config `max_concurrency` must be a positive integer."
        );
    }

    #[test]
    fn rejects_a_zero_timeout() {
        let input = EvalConfigInput {
            timeout_ms: Some(0),
            ..EvalConfigInput::default()
        };
        assert_eq!(
            define_eval_config(input).unwrap_err(),
            "Eval config `timeout_ms` must be greater than zero."
        );
    }

    #[test]
    fn accepts_the_defaults_it_carries() {
        let input = EvalConfigInput {
            max_concurrency: Some(4),
            timeout_ms: Some(60_000),
            ..EvalConfigInput::default()
        };
        let config = define_eval_config(input).unwrap();
        assert_eq!(config.max_concurrency, Some(4));
        assert_eq!(config.timeout_ms, Some(60_000));
    }
}
