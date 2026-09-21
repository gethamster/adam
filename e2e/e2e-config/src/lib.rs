//! Shared e2e model-selection helpers, ported from eve's `e2e/fixtures/e2e-config/src/index.ts`
//! (`e2eModel`/`e2eAgentConfig`/`e2eSubagentConfig`/`MOCK_MODEL_SENTINEL`) and `judge.ts`
//! (`e2eJudgeModel`).
//!
//! eve's fixtures resolve their model through these helpers so the same agent source runs three
//! ways: the deterministic mock model suite (`EVE_E2E_MODEL=mock`, adam: `ADAM_E2E_MODEL=mock`),
//! the real-model CI matrix (`EVE_E2E_MODEL=<gateway id>`), and local ad-hoc runs against any
//! model id. adam's `xtask e2e --model <id>` / `xtask conformance --model <id>` (see
//! `xtask/src/matrix.rs` and `e2e/matrix.toml`, ported from eve's `e2e/matrix.json`) forward
//! `ADAM_E2E_MODEL` into the spawned fixture the same way eve's `e2e-local.yml` sets
//! `EVE_E2E_MODEL` on the eval process.
//!
//! Unlike eve's `mockModel(responder)` (a programmatic per-call responder), adam's mock model is
//! a named, pre-recorded script read from `ADAM_MOCK_SCRIPT`/`mock.json` (see
//! `adam::models::mock`), so `e2e_model` only ever needs to pick between "this named mock
//! instance" and "this real gateway model id" — the deterministic branching logic itself lives in
//! each fixture's `mock.json`, not here.
//!
//! Per `clippy.toml`, the `disallowed-methods` ban on raw `std::env::var` only applies inside
//! `mod workflow_bodies` (see that file's header comment); ordinary configuration code such as
//! this crate, `xtask`, and `adam-evals::spawn` reads the process environment directly.

// The lint itself is warn-by-default everywhere and `-D warnings` promotes it, so — exactly like
// `xtask/src/main.rs` and `crates/adam-evals/src/spawn.rs` — this configuration crate carries the
// crate-level allow the paragraph above describes. Without it, any dependent fixture linted from
// a cold target directory (where this crate is not a cached, already-linted artifact) fails
// `cargo clippy -p <fixture> -- -D warnings` on lines 47 and 55 below.
#![allow(clippy::disallowed_methods)]

use adam::{AgentModel, Experimental, ModelSelection, StaticModel, WorkflowConfig};

/// Sentinel value for `ADAM_E2E_MODEL` that makes fixtures author a deterministic
/// `adam::models::mock(..)` instead of a real gateway model. Mirrors eve's `MOCK_MODEL_SENTINEL`.
pub const MOCK_MODEL_SENTINEL: &str = "mock";

/// The env var eve calls `EVE_E2E_MODEL`. `ADAM_E2E_MODEL=mock` (or unset) selects the mock
/// model; any other value is used as a gateway model id.
pub const ADAM_E2E_MODEL: &str = "ADAM_E2E_MODEL";

/// The env var eve calls `EVE_E2E_WORKFLOW_WORLD`. When set, it becomes
/// `experimental.workflow.world` on fixture root agents (`e2e_agent_config` only — subagents
/// don't carry root-only settings, matching eve's `e2eSubagentConfig`).
pub const ADAM_E2E_WORKFLOW_WORLD: &str = "ADAM_E2E_WORKFLOW_WORLD";

/// Mock models carry no AI Gateway metadata, so mock-mode configs must state a context window
/// explicitly for the compiler (matching eve's `MOCK_MODEL_CONTEXT_WINDOW_TOKENS`).
pub const MOCK_MODEL_CONTEXT_WINDOW_TOKENS: u64 = 1_000_000;

/// Reads `ADAM_E2E_MODEL`, trimmed, treating an unset or empty value as absent (adam's harness
/// default: unlike eve, which falls back to a hardcoded gateway id, adam's fixtures are authored
/// against the mock model first, so "unset" resolves to `mock` — the same default `xtask e2e` /
/// `e2e/matrix.toml`'s `default = true` entry use).
fn requested_model() -> Option<String> {
    std::env::var(ADAM_E2E_MODEL)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Reads `ADAM_E2E_WORKFLOW_WORLD`, trimmed, treating an unset or empty value as absent.
fn requested_workflow_world() -> Option<String> {
    std::env::var(ADAM_E2E_WORKFLOW_WORLD)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

/// Resolves the model a fixture agent (or subagent) should author: `ADAM_E2E_MODEL=mock` (or
/// unset) yields the named `adam::models::mock(name)` instance, any other value is used as a
/// gateway model id. `name` should be stable per agent/subagent so its `mock.json` script and any
/// recorded goldens stay addressable — mirrors eve's `e2eModel()`, specialized for adam's
/// named-script mock model instead of a programmatic responder.
pub fn e2e_model(name: &str) -> AgentModel {
    match requested_model() {
        Some(id) if id != MOCK_MODEL_SENTINEL => AgentModel::from(id),
        _ => AgentModel::from(adam::models::mock(name)),
    }
}

/// Like [`e2e_model`], but for a dynamic resolver's [`ModelSelection`] (e.g.
/// `adam::dynamic!(model { .. })`): sets `model_context_window_tokens` for the mock branch (mock
/// instances aren't in the gateway catalog) and leaves it `None` for a real model so the compiler
/// derives it from the gateway catalog instead.
pub fn e2e_model_selection(name: &str) -> ModelSelection {
    match requested_model() {
        Some(id) if id != MOCK_MODEL_SENTINEL => ModelSelection::from(StaticModel::from(id)),
        _ => ModelSelection {
            model_context_window_tokens: Some(MOCK_MODEL_CONTEXT_WINDOW_TOKENS),
            ..ModelSelection::from(adam::models::mock(name))
        },
    }
}

/// Harness-owned agent configuration shared by e2e fixture root agents: the matrix model from
/// `ADAM_E2E_MODEL` and the workflow-world override from `ADAM_E2E_WORKFLOW_WORLD` when set.
/// Mirrors eve's `E2EAgentConfig`/`e2eAgentConfig`.
#[derive(Debug, Clone)]
pub struct E2eAgentConfig {
    pub model: AgentModel,
    pub model_context_window_tokens: Option<u64>,
    pub experimental: Option<Experimental>,
}

/// Harness-owned configuration for fixture subagents: model identity only (no root-only settings
/// like the workflow world). Mirrors eve's `E2ESubagentConfig`/`e2eSubagentConfig`.
#[derive(Debug, Clone)]
pub struct E2eSubagentConfig {
    pub model: AgentModel,
    pub model_context_window_tokens: Option<u64>,
}

/// Returns the harness-owned configuration for fixture subagents: the matrix model (mock, plus
/// its explicit context window, when `ADAM_E2E_MODEL=mock`/unset), without root-only settings.
pub fn e2e_subagent_config(name: &str) -> E2eSubagentConfig {
    match requested_model() {
        Some(id) if id != MOCK_MODEL_SENTINEL => E2eSubagentConfig {
            model: AgentModel::from(id),
            model_context_window_tokens: None,
        },
        _ => E2eSubagentConfig {
            model: AgentModel::from(adam::models::mock(name)),
            model_context_window_tokens: Some(MOCK_MODEL_CONTEXT_WINDOW_TOKENS),
        },
    }
}

/// Returns the harness-owned configuration shared by e2e fixture root agents: the matrix model
/// from `ADAM_E2E_MODEL` (or the named mock when unset/`mock`) and the workflow-world override
/// from `ADAM_E2E_WORKFLOW_WORLD` when set.
pub fn e2e_agent_config(name: &str) -> E2eAgentConfig {
    let base = e2e_subagent_config(name);
    let experimental = requested_workflow_world().map(|world| Experimental {
        workflow: Some(WorkflowConfig {
            world: Some(world),
            ..WorkflowConfig::default()
        }),
        ..Experimental::default()
    });
    E2eAgentConfig {
        model: base.model,
        model_context_window_tokens: base.model_context_window_tokens,
        experimental,
    }
}

/// Shared fixture judge, independent of the agent matrix, until real-model evals are un-skipped.
/// Mirrors eve's `e2eJudgeModel()`: a fixed evaluation-model id resolved through the AI Gateway
/// (`AI_GATEWAY_API_KEY`), regardless of `ADAM_E2E_MODEL`.
pub fn e2e_judge_model() -> adam_model::evaluate::EvaluationModel {
    adam_model::evaluate::EvaluationModel::Id("openai/gpt-5.6-luna".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Env vars are process-global, so these tests serialize on a single mutex instead of relying
    // on cargo's `--test-threads` isolation (mirrors the pattern used by other adam crates that
    // must gate on the environment in tests).
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn with_env<T>(pairs: &[(&str, Option<&str>)], f: impl FnOnce() -> T) -> T {
        let _guard = ENV_LOCK.lock().unwrap_or_else(|poison| poison.into_inner());
        let previous: Vec<(&str, Option<String>)> = pairs
            .iter()
            .map(|(key, _)| (*key, std::env::var(key).ok()))
            .collect();
        for (key, value) in pairs {
            match value {
                Some(value) => unsafe { std::env::set_var(key, value) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
        let result = f();
        for (key, value) in previous {
            match value {
                Some(value) => unsafe { std::env::set_var(key, value) },
                None => unsafe { std::env::remove_var(key) },
            }
        }
        result
    }

    #[test]
    fn e2e_model_defaults_to_mock() {
        with_env(&[(ADAM_E2E_MODEL, None)], || {
            let model = e2e_model("fixture");
            match model {
                AgentModel::Static(StaticModel::Instance(instance)) => {
                    assert_eq!(instance.model_id, "fixture");
                }
                other => panic!("expected a mock instance, got {other:?}"),
            }
        });
    }

    #[test]
    fn e2e_model_sentinel_selects_mock() {
        with_env(&[(ADAM_E2E_MODEL, Some(MOCK_MODEL_SENTINEL))], || {
            let model = e2e_model("fixture");
            assert!(matches!(
                model,
                AgentModel::Static(StaticModel::Instance(_))
            ));
        });
    }

    #[test]
    fn e2e_model_real_id_passes_through() {
        with_env(&[(ADAM_E2E_MODEL, Some("anthropic/claude-opus-5"))], || {
            let model = e2e_model("fixture");
            match model {
                AgentModel::Static(StaticModel::Id(id)) => {
                    assert_eq!(id, "anthropic/claude-opus-5");
                }
                other => panic!("expected a gateway id, got {other:?}"),
            }
        });
    }

    #[test]
    fn e2e_subagent_config_omits_context_window_for_real_models() {
        with_env(&[(ADAM_E2E_MODEL, Some("openai/gpt-5.6-sol"))], || {
            let config = e2e_subagent_config("fixture");
            assert_eq!(config.model_context_window_tokens, None);
        });
    }

    #[test]
    fn e2e_subagent_config_sets_context_window_for_mock() {
        with_env(&[(ADAM_E2E_MODEL, None)], || {
            let config = e2e_subagent_config("fixture");
            assert_eq!(
                config.model_context_window_tokens,
                Some(MOCK_MODEL_CONTEXT_WINDOW_TOKENS)
            );
        });
    }

    #[test]
    fn e2e_agent_config_carries_workflow_world_when_set() {
        with_env(
            &[
                (ADAM_E2E_MODEL, None),
                (ADAM_E2E_WORKFLOW_WORLD, Some("postgres")),
            ],
            || {
                let config = e2e_agent_config("fixture");
                let world = config
                    .experimental
                    .and_then(|experimental| experimental.workflow)
                    .and_then(|workflow| workflow.world);
                assert_eq!(world.as_deref(), Some("postgres"));
            },
        );
    }

    #[test]
    fn e2e_agent_config_omits_experimental_when_workflow_world_unset() {
        with_env(
            &[(ADAM_E2E_MODEL, None), (ADAM_E2E_WORKFLOW_WORLD, None)],
            || {
                let config = e2e_agent_config("fixture");
                assert!(config.experimental.is_none());
            },
        );
    }

    #[test]
    fn e2e_judge_model_is_the_fixed_luna_id() {
        assert!(matches!(
            e2e_judge_model(),
            adam_model::evaluate::EvaluationModel::Id(id) if id == "openai/gpt-5.6-luna"
        ));
    }
}
