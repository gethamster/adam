//! Snippets for `docs/agent-config.md`.
//!
//! Each sample is wrapped in its own private/pub `mod` purely so more than one `adam::agent!`
//! invocation can live in this file without colliding on the generated `__adam_default` item —
//! that wrapping `mod` is snippet-crate plumbing, not part of what a real `agent/agent.rs` file
//! looks like, so the `.md` page copies only the macro invocation, unwrapped.

/// A typical `agent/agent.rs`: static gateway model id, reasoning, limits, and the experimental
/// workflow knobs. Mirrors `examples/weather-agent/agent/agent.rs`.
pub mod weather_agent_config {
    adam::agent! {
        description: "Answers weather questions and forecasts.",
        model: "anthropic/claude-sonnet-5",
        reasoning: "medium",
        limits: { session_timeout_ms: 3_600_000, max_input_tokens_per_session: false },
        experimental: { workflow: { model_calls_per_step: 1, retention: "default" } },
    }
}

/// Selecting a model through the direct-provider helpers instead of a gateway id string.
pub mod direct_provider_model {
    adam::agent! {
        description: "Uses the Anthropic API directly instead of a gateway id.",
        model: adam::models::anthropic::default(),
    }
}

/// A mock model for deterministic tests: no gateway/catalog entry exists for it, so the context
/// window must be authored explicitly. Mirrors `e2e/fixtures/hello/agent/agent.rs`.
pub mod mock_model_config {
    adam::agent! {
        description: "Greets, and echoes text through its one tool.",
        model: adam::models::mock("hello"),
        model_context_window_tokens: 200_000,
        limits: { session_timeout_ms: 3_600_000 },
    }
}

/// Compaction tuning: lower `threshold_percent` to compact sooner than the default `0.9`.
pub mod compaction_config {
    adam::agent! {
        description: "Compacts older turns earlier than the 0.9 default.",
        model: "anthropic/claude-opus-4.8",
        compaction: { threshold_percent: 0.75 },
    }
}

/// A dynamic model resolver: picks the model at `session.started` from the session's initiator
/// attributes instead of a fixed config value.
pub mod dynamic_model_config {
    adam::agent! {
        description: "Escalates to a stronger model for enterprise-plan callers.",
        model: adam::dynamic!(model {
            "session.started": |_event, ctx: adam::DynamicResolveContext| async move {
                let is_enterprise = ctx
                    .session
                    .auth
                    .initiator
                    .as_ref()
                    .and_then(|initiator| initiator.attributes.get("plan"))
                    == Some(&adam_protocol::AuthAttributeValue::One("enterprise".to_string()));
                let id = if is_enterprise {
                    "anthropic/claude-opus-4.8"
                } else {
                    "anthropic/claude-sonnet-5"
                };
                Ok::<_, anyhow::Error>(adam::ModelSelection::from(adam::StaticModel::from(id)))
            },
        }),
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn each_sample_builds_an_agent_export() {
        for build in [
            super::weather_agent_config::__adam_default,
            super::direct_provider_model::__adam_default,
            super::mock_model_config::__adam_default,
            super::compaction_config::__adam_default,
            super::dynamic_model_config::__adam_default,
        ] {
            assert!(matches!(build(), Export::Agent(_)));
        }
    }
}
