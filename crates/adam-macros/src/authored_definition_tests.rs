//! Authoring-time shape checks ported from eve's `internal/authored-definition/core.test.ts`
//! and `internal/authored-definition/schema-backed.test.ts`.
//!
//! eve validates an evaluated JavaScript object (`normalizeAgentDefinition`,
//! `normalizeToolDefinition`); adam validates the same authored shape when the slot macro
//! expands, so an invalid key or literal is a compile error instead of a build-time throw. Values
//! the Rust type system already rules out (a string where eve expects a number, a non-function
//! callback) never reach either check; those cases are noted where they occur.

use proc_macro2::TokenStream;
use quote::quote;

use crate::agent::expand_agent;
use crate::simple::{expand_dynamic, expand_instructions, expand_schedule};
use crate::tool::{ToolKind, expand_tool};

fn agent_error(input: TokenStream) -> String {
    match expand_agent(input) {
        Ok(tokens) => panic!("expected the agent config to be rejected, got {tokens}"),
        Err(error) => error.to_string(),
    }
}

fn agent_tokens(input: TokenStream) -> String {
    expand_agent(input)
        .unwrap_or_else(|error| panic!("expected the agent config to expand: {error}"))
        .to_string()
}

// -----------------------------------------------------------------------------------------------
// normalizeAgentDefinition
// -----------------------------------------------------------------------------------------------

/// eve: "normalizes agent tool visibility" (`tool: "no"` is a type error in Rust).
#[test]
fn normalizes_agent_tool_visibility() {
    let tokens = agent_tokens(quote!(model: "openai/gpt-5.5", tool: false));
    assert!(
        tokens.contains("__agent . tool = :: std :: option :: Option :: Some (false)"),
        "{tokens}"
    );
}

/// eve: "accepts provider-agnostic reasoning effort".
#[test]
fn accepts_provider_agnostic_reasoning_effort() {
    let tokens = agent_tokens(quote!(model: "openai/gpt-5.5", reasoning: "high"));
    assert!(tokens.contains("Reasoning :: parse (\"high\")"), "{tokens}");
}

/// adam: `model_options.prompt_cache_ttl` accepts the two Anthropic cache lifetimes.
#[test]
fn accepts_a_prompt_cache_ttl_in_model_options() {
    let tokens = agent_tokens(quote!(
        model: "anthropic/claude-opus-5",
        model_options: { prompt_cache_ttl: "1h" },
    ));
    assert!(tokens.contains("PromptCacheTtl :: OneHour"), "{tokens}");
    let tokens = agent_tokens(quote!(
        model: "anthropic/claude-opus-5",
        model_options: { prompt_cache_ttl: "5m" },
    ));
    assert!(tokens.contains("PromptCacheTtl :: FiveMinutes"), "{tokens}");
}

/// adam: any other `prompt_cache_ttl` literal is a compile error.
#[test]
fn rejects_an_unsupported_prompt_cache_ttl() {
    let error = agent_error(quote!(
        model: "anthropic/claude-opus-5",
        model_options: { prompt_cache_ttl: "24h" },
    ));
    assert!(
        error.contains("invalid prompt_cache_ttl \"24h\""),
        "{error}"
    );
}

/// eve: "rejects unsupported reasoning effort".
#[test]
fn rejects_unsupported_reasoning_effort() {
    let error = agent_error(quote!(model: "openai/gpt-5.5", reasoning: "maximum"));
    assert!(
        error.contains("invalid reasoning effort \"maximum\""),
        "{error}"
    );
}

/// eve: "accepts dynamic model definitions".
#[test]
fn accepts_dynamic_model_definitions() {
    let tokens = expand_dynamic(quote!(model resolve)).unwrap().to_string();
    assert!(tokens.contains("AgentModel :: Dynamic"), "{tokens}");
    assert!(
        tokens.contains("DynamicModelResult") && tokens.contains("dynamic_resolver"),
        "{tokens}"
    );
    let agent = agent_tokens(quote!(model: adam::dynamic!(model resolve)));
    assert!(agent.contains("AgentModel :: from"), "{agent}");
}

/// eve: "rejects fallback-shaped dynamic models" (`Unknown key "fallback"`).
#[test]
fn rejects_fallback_shaped_dynamic_models() {
    let error = expand_dynamic(quote!(model {
        "session.started": resolve,
        fallback: "openai/gpt-5.5"
    }))
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("expected one dynamic resolver function"),
        "{error}"
    );
}

/// eve: "accepts positive agent limits".
#[test]
fn accepts_positive_agent_limits() {
    let tokens = agent_tokens(quote!(
        model: "openai/gpt-5.5",
        limits: {
            max_input_tokens_per_session: 200_000,
            max_output_tokens_per_session: 20_000,
            max_token_cost_usd_per_session: 1.5,
            session_timeout_ms: 86_400_000,
        }
    ));
    for value in ["200_000", "20_000", "1.5", "86_400_000"] {
        assert!(
            tokens.contains(&format!("Limit :: Value ({value})")),
            "{value}: {tokens}"
        );
    }
}

/// eve: "accepts false to uncap session token limits".
#[test]
fn accepts_false_to_uncap_session_token_limits() {
    let tokens = agent_tokens(quote!(
        model: "openai/gpt-5.5",
        limits: {
            max_input_tokens_per_session: false,
            max_output_tokens_per_session: false,
            max_token_cost_usd_per_session: false,
            session_timeout_ms: false,
        }
    ));
    assert_eq!(tokens.matches("Limit :: Off").count(), 4, "{tokens}");
}

/// eve: "rejects the removed subagent max depth limit".
#[test]
fn rejects_the_removed_subagent_max_depth_limit() {
    let error = agent_error(quote!(model: "openai/gpt-5.5", limits: { max_subagent_depth: 4 }));
    assert!(
        error.contains("unknown limits option `max_subagent_depth`"),
        "{error}"
    );
}

/// eve: "rejects the removed agent-level workflow max subagents limit".
#[test]
fn rejects_the_removed_agent_level_workflow_max_subagents_limit() {
    let error = agent_error(quote!(model: "openai/gpt-5.5", limits: { max_subagents: 6 }));
    assert!(
        error.contains("unknown limits option `max_subagents`"),
        "{error}"
    );
}

/// eve: "rejects invalid session runtime limit %s=%j". Zero and negative literals are rejected
/// here; `1.5` for an integer limit, `Infinity` and string values are type errors in Rust.
#[test]
fn rejects_invalid_session_runtime_limit() {
    for (key, value) in [
        (quote!(max_input_tokens_per_session), quote!(0)),
        (quote!(max_input_tokens_per_session), quote!(-1)),
        (quote!(max_output_tokens_per_session), quote!(0)),
        (quote!(max_output_tokens_per_session), quote!(-1)),
        (quote!(max_token_cost_usd_per_session), quote!(0)),
        (quote!(max_token_cost_usd_per_session), quote!(-0.01)),
        (quote!(session_timeout_ms), quote!(0)),
        (quote!(session_timeout_ms), quote!(-1)),
    ] {
        let error = agent_error(quote!(model: "openai/gpt-5.5", limits: { #key: #value }));
        assert!(
            error.contains("a limit is a positive number or `false`"),
            "{key}={value}: {error}"
        );
    }
}

/// eve: "rejects the old subagents maxDepth config".
#[test]
fn rejects_the_old_subagents_max_depth_config() {
    let error = agent_error(quote!(model: "openai/gpt-5.5", subagents: { max_depth: 4 }));
    assert!(
        error.contains("unknown agent option `subagents`"),
        "{error}"
    );
}

/// eve: "accepts a workflow world package name".
#[test]
fn accepts_a_workflow_world_package_name() {
    let tokens = agent_tokens(quote!(
        model: "openai/gpt-5.5",
        experimental: { workflow: { world: "@workflow/world-postgres" } }
    ));
    assert!(tokens.contains("\"@workflow/world-postgres\""), "{tokens}");
}

/// eve: "accepts a positive model-call batch size".
#[test]
fn accepts_a_positive_model_call_batch_size() {
    let tokens = agent_tokens(quote!(
        model: "openai/gpt-5.5",
        experimental: { workflow: { model_calls_per_step: 4 } }
    ));
    assert!(
        tokens.contains("model_calls_per_step : :: std :: option :: Option :: Some (4)"),
        "{tokens}"
    );
}

/// eve: "rejects invalid model-call batch size %j" (`1.5`, `Infinity` and `"4"` are type errors).
#[test]
fn rejects_invalid_model_call_batch_size() {
    for value in [quote!(0), quote!(-1)] {
        let error = agent_error(quote!(
            model: "openai/gpt-5.5",
            experimental: { workflow: { model_calls_per_step: #value } }
        ));
        assert!(error.contains("modelCallsPerStep"), "{value}: {error}");
    }
}

/// eve: "rejects non-string workflow world values".
#[test]
fn rejects_non_string_workflow_world_values() {
    let error = agent_error(quote!(
        model: "openai/gpt-5.5",
        experimental: { workflow: { world: { module: "@acme/eve-world" } } }
    ));
    assert!(error.contains("expected an expression here"), "{error}");
}

/// eve: "rejects empty workflow world package names".
#[test]
fn rejects_empty_workflow_world_package_names() {
    let error = agent_error(quote!(
        model: "openai/gpt-5.5",
        experimental: { workflow: { world: " " } }
    ));
    assert!(
        error.contains("\"experimental.workflow.world\" must be a non-empty package name"),
        "{error}"
    );
}

/// eve: "accepts workflow retention %j".
#[test]
fn accepts_workflow_retention() {
    for (value, expected) in [
        (quote!(0), "WorkflowRetention :: Zero"),
        (quote!("default"), "WorkflowRetention :: Default"),
    ] {
        let tokens = agent_tokens(quote!(
            model: "openai/gpt-5.5",
            experimental: { workflow: { retention: #value } }
        ));
        assert!(tokens.contains(expected), "{tokens}");
    }
}

/// eve: "rejects invalid workflow retention %j" (`1`, `true` and `null` are type errors).
#[test]
fn rejects_invalid_workflow_retention() {
    for value in ["none", "0"] {
        let error = agent_error(quote!(
            model: "openai/gpt-5.5",
            experimental: { workflow: { retention: #value } }
        ));
        assert!(
            error.contains("\"experimental.workflow.retention\" must be 0 or \"default\""),
            "{value}: {error}"
        );
    }
}

/// eve: "rejects the removed subagentPersistentSessions flag".
#[test]
fn rejects_the_removed_subagent_persistent_sessions_flag() {
    for value in [true, false] {
        let error = agent_error(quote!(
            model: "openai/gpt-5.5",
            experimental: { subagent_persistent_sessions: #value }
        ));
        assert!(
            error.contains("unknown experimental option `subagent_persistent_sessions`"),
            "{error}"
        );
    }
}

/// eve: "rejects the removed tasks flag".
#[test]
fn rejects_the_removed_tasks_flag() {
    for value in [quote!(true), quote!(false), quote!("yes")] {
        let error = agent_error(quote!(
            model: "openai/gpt-5.5",
            experimental: { tasks: #value }
        ));
        assert!(
            error.contains("unknown experimental option `tasks`"),
            "{error}"
        );
    }
}

// -----------------------------------------------------------------------------------------------
// normalizeScheduleDefinition / normalizeInstructionsDefinition
// -----------------------------------------------------------------------------------------------

/// eve: "rejects the removed %s field" (`approval`, `needsApproval`).
#[test]
fn rejects_the_removed_schedule_approval_fields() {
    for field in [quote!(approval), quote!(needs_approval)] {
        let error = expand_schedule(quote!(
            cron: "0 9 * * *",
            markdown: "Send a digest.",
            #field: approve
        ))
        .unwrap_err()
        .to_string();
        assert!(error.contains("unknown schedule option"), "{error}");
    }
}

/// eve: "rejects invalid instructions definitions %#" (the macro-level cases: an unknown role
/// and an unknown key; the markdown/content mixes are ported in `adam-discover`).
#[test]
fn rejects_invalid_instructions_definitions() {
    let role = expand_instructions(quote!(content: "invalid", role: "assistant"))
        .unwrap_err()
        .to_string();
    assert!(
        role.contains("unknown instructions role \"assistant\""),
        "{role}"
    );
    let extra = expand_instructions(quote!(content: "unknown", extra: true))
        .unwrap_err()
        .to_string();
    assert!(
        extra.contains("unknown instructions option `extra`"),
        "{extra}"
    );
}

// -----------------------------------------------------------------------------------------------
// normalizeToolDefinition
// -----------------------------------------------------------------------------------------------

fn tool_error(attr: TokenStream) -> String {
    let item = quote! {
        /// Echo.
        pub async fn echo(input: Input) -> Result<Output, Error> { Ok(input) }
    };
    match expand_tool(attr, item, ToolKind::Inline) {
        Ok(tokens) => panic!("expected the tool to be rejected, got {tokens}"),
        Err(error) => error.to_string(),
    }
}

/// eve: "rejects authored tool exports that carry an authored `name` field".
#[test]
fn rejects_authored_tool_exports_that_carry_an_authored_name_field() {
    let error = tool_error(quote!(name = "echo"));
    assert!(error.contains("tools have no `name`"), "{error}");
}

/// eve: "rejects the removed needsApproval field".
#[test]
fn rejects_the_removed_needs_approval_field() {
    let error = tool_error(quote!(needs_approval = always));
    assert!(
        error.contains("unknown tool option `needs_approval`"),
        "{error}"
    );
}

/// eve: "rejects a defineDynamic tool export carrying a fallback".
#[test]
fn rejects_a_define_dynamic_tool_export_carrying_a_fallback() {
    let error = expand_dynamic(quote!(tools {
        "session.started": resolve,
        fallback: "not-supported-here"
    }))
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("expected one dynamic resolver function"),
        "{error}"
    );
}

/// Dynamic definitions accept one ordinary function and keep credential closures local.
#[test]
fn wraps_one_dynamic_function_without_hoisting_credentials() {
    let tokens = expand_dynamic(quote!(
        subagent
            | ctx
            | async move {
                let credential = ctx.session.id.clone();
                define_remote_agent(Input {
                    auth: Some(credential),
                    headers: None,
                })
            }
    ))
    .unwrap()
    .to_string();
    assert!(tokens.contains("dynamic_resolver"), "{tokens}");
    assert!(tokens.contains("let credential"), "{tokens}");
    assert!(!tokens.contains("inventory"), "{tokens}");
    assert!(!tokens.contains("credentials_step_id"), "{tokens}");
}

#[test]
fn accepts_an_agent_wide_request_policy() {
    let tokens = agent_tokens(quote!(model: "openai/gpt-5.5", approval: policy));
    assert!(
        tokens.contains("__agent . approval = :: std :: option :: Option :: Some (policy)"),
        "{tokens}"
    );
}
