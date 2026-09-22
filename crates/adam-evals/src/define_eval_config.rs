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
    // eve rejects only a negative or non-finite `timeoutMs`; `u64` makes both a type error.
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
    fn accepts_a_zero_timeout_like_eve() {
        let input = EvalConfigInput {
            timeout_ms: Some(0),
            ..EvalConfigInput::default()
        };
        assert_eq!(define_eval_config(input).unwrap().timeout_ms, Some(0));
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

/// Ports of eve `evals/define-eval-config.test.ts` ("defineEvalConfig"). "rejects an invalid
/// timeoutMs" (negative) and "rejects a non-array reporters" are type errors in Rust.
#[cfg(test)]
mod eve_ports {
    use super::*;
    use crate::types::EvalJudgeConfig;
    use adam_model::evaluate::EvaluationModel;

    #[test]
    fn returns_a_tagged_config_from_valid_input() {
        let config = define_eval_config(EvalConfigInput {
            judge: Some(EvalJudgeConfig {
                model: Some(EvaluationModel::Id("openai/gpt-5.4-mini".into())),
                model_options: None,
            }),
            max_concurrency: Some(4),
            timeout_ms: Some(30_000),
            ..EvalConfigInput::default()
        })
        .unwrap();
        assert!(config.judge.as_ref().unwrap().model.is_some());
        assert_eq!(config.max_concurrency, Some(4));
        assert_eq!(config.timeout_ms, Some(30_000));
    }

    #[test]
    fn accepts_an_empty_config() {
        let config = define_eval_config(EvalConfigInput::default()).unwrap();
        assert!(config.judge.is_none());
    }

    #[test]
    fn allows_judge_settings_to_use_the_default_evaluation_model() {
        let config = define_eval_config(EvalConfigInput {
            judge: Some(EvalJudgeConfig {
                model: None,
                model_options: None,
            }),
            ..EvalConfigInput::default()
        })
        .unwrap();
        let judge = config.judge.as_ref().unwrap();
        assert!(judge.model.is_none() && judge.model_options.is_none());
    }

    #[test]
    fn rejects_a_non_positive_max_concurrency() {
        let error = define_eval_config(EvalConfigInput {
            max_concurrency: Some(0),
            ..EvalConfigInput::default()
        })
        .unwrap_err();
        assert!(error.contains("must be a positive integer"), "{error}");
    }
}
