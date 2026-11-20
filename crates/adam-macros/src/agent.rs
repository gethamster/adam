//! `agent! { .. }` → `AgentDefinition`.

use proc_macro2::TokenStream;
use quote::quote;

use crate::config::{ConfigObject, ConfigValue, option_into, option_verbatim, parse_config};

const AGENT_KEYS: &[&str] = &[
    "approval",
    "description",
    "build",
    "compaction",
    "default_tools",
    "experimental",
    "model",
    "model_context_window_tokens",
    "model_options",
    "reasoning",
    "limits",
    "tool",
    "output_schema",
];
const REASONING_VALUES: &[&str] = &[
    "provider-default",
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
];

pub fn expand_agent(input: TokenStream) -> syn::Result<TokenStream> {
    let config = parse_config(input)?;
    config.reject_unknown(AGENT_KEYS, "agent")?;
    let definition = agent_definition_expr(&config)?;
    Ok(quote! {
        pub fn __adam_default() -> ::adam::Export {
            ::adam::Export::Agent(::std::sync::Arc::new(#definition))
        }
    })
}

/// The `AgentDefinition` expression for a config object (shared with `dynamic!(subagent ..)`).
pub fn agent_definition_expr(config: &ConfigObject) -> syn::Result<TokenStream> {
    let model = config.require("model", "agent")?.expr()?;
    let approval = option_verbatim(config.get("approval"))?;
    let description = option_into(config.get("description"))?;
    let default_tools = option_verbatim(config.get("default_tools"))?;
    let tool = option_verbatim(config.get("tool"))?;
    let model_context_window_tokens = option_verbatim(config.get("model_context_window_tokens"))?;
    let output_schema = option_into(config.get("output_schema"))?;
    let reasoning = reasoning_expr(config.get("reasoning"))?;
    let limits = nested(config.get("limits"), limits_expr)?;
    let compaction = nested(config.get("compaction"), compaction_expr)?;
    let experimental = nested(config.get("experimental"), experimental_expr)?;
    let model_options = nested(config.get("model_options"), model_options_expr)?;
    let build = nested(config.get("build"), build_expr)?;
    Ok(quote! {
        {
            let mut __agent = ::adam::AgentDefinition::new(::adam::AgentModel::from(#model));
            __agent.approval = #approval;
            __agent.description = #description;
            __agent.build = #build;
            __agent.compaction = #compaction;
            __agent.default_tools = #default_tools;
            __agent.experimental = #experimental;
            __agent.model_context_window_tokens = #model_context_window_tokens;
            __agent.model_options = #model_options;
            __agent.reasoning = #reasoning;
            __agent.limits = #limits;
            __agent.tool = #tool;
            __agent.output_schema = #output_schema;
            __agent
        }
    })
}

fn nested(
    value: Option<&ConfigValue>,
    build: fn(&ConfigObject) -> syn::Result<TokenStream>,
) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote!(::std::option::Option::None),
        Some(ConfigValue::Object(object)) => {
            let inner = build(object)?;
            quote!(::std::option::Option::Some(#inner))
        }
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    })
}

fn reasoning_expr(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote!(::std::option::Option::None),
        Some(value) => match value.as_str_lit() {
            Some(lit) => {
                let text = lit.value();
                if !REASONING_VALUES.contains(&text.as_str()) {
                    return Err(syn::Error::new(
                        lit.span(),
                        format!(
                            "invalid reasoning effort {text:?}; expected one of: {}",
                            REASONING_VALUES.join(", ")
                        ),
                    ));
                }
                quote!(::adam::Reasoning::parse(#text))
            }
            None => {
                let expr = value.expr()?;
                quote!(::std::option::Option::Some(#expr))
            }
        },
    })
}

/// `prompt_cache_ttl = "5m" | "1h"`, checked at compile time; any other expression is used
/// verbatim as an `adam::PromptCacheTtl`.
fn prompt_cache_ttl_expr(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote!(::std::option::Option::None),
        Some(value) => match value.as_str_lit() {
            Some(lit) => match lit.value().as_str() {
                "5m" => quote!(::std::option::Option::Some(
                    ::adam::PromptCacheTtl::FiveMinutes
                )),
                "1h" => quote!(::std::option::Option::Some(::adam::PromptCacheTtl::OneHour)),
                text => {
                    return Err(syn::Error::new(
                        lit.span(),
                        format!("invalid prompt_cache_ttl {text:?}; expected \"5m\" or \"1h\""),
                    ));
                }
            },
            None => {
                let expr = value.expr()?;
                quote!(::std::option::Option::Some(#expr))
            }
        },
    })
}

fn limit_expr(value: Option<&ConfigValue>) -> syn::Result<TokenStream> {
    Ok(match value {
        None => quote!(::std::option::Option::None),
        Some(value) => match value.as_bool_lit() {
            Some(false) => quote!(::std::option::Option::Some(::adam::Limit::Off(
                ::adam::False
            ))),
            Some(true) => {
                return Err(syn::Error::new(
                    value.span(),
                    "a limit is a number or `false` (disabled)",
                ));
            }
            None => {
                if is_numeric_literal(value) && !is_positive_literal(value) {
                    return Err(syn::Error::new(
                        value.span(),
                        "a limit is a positive number or `false` (disabled)",
                    ));
                }
                let expr = value.expr()?;
                quote!(::std::option::Option::Some(::adam::Limit::Value(#expr)))
            }
        },
    })
}

/// A numeric literal, optionally negated (`0`, `1.5`, `-1`).
fn is_numeric_literal(value: &ConfigValue) -> bool {
    match value.expr() {
        Ok(syn::Expr::Lit(lit)) => matches!(lit.lit, syn::Lit::Int(_) | syn::Lit::Float(_)),
        Ok(syn::Expr::Unary(unary)) => matches!(unary.op, syn::UnOp::Neg(_)),
        _ => false,
    }
}

/// A numeric literal greater than zero.
fn is_positive_literal(value: &ConfigValue) -> bool {
    match value.expr() {
        Ok(syn::Expr::Lit(lit)) => match &lit.lit {
            syn::Lit::Int(int) => int.base10_parse::<u128>().is_ok_and(|n| n > 0),
            syn::Lit::Float(float) => float
                .base10_parse::<f64>()
                .is_ok_and(|n| n.is_finite() && n > 0.0),
            _ => false,
        },
        _ => false,
    }
}

fn limits_expr(object: &ConfigObject) -> syn::Result<TokenStream> {
    object.reject_unknown(&["session_timeout_ms", "session_usage"], "limits")?;
    let session_timeout_ms = limit_expr(object.get("session_timeout_ms"))?;
    let session_usage = match object.get("session_usage") {
        None => quote!(::core::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            match expr {
                syn::Expr::Lit(literal) => match &literal.lit {
                    syn::Lit::Bool(value) if !value.value => {
                        quote!(::core::option::Option::Some(::adam::SessionUsageLimit::Off))
                    }
                    _ => {
                        return Err(syn::Error::new_spanned(
                            expr,
                            "session_usage is a policy expression or `false`",
                        ));
                    }
                },
                _ => quote!(::core::option::Option::Some(#expr)),
            }
        }
    };
    Ok(quote!(::adam::Limits {
        session_timeout_ms: #session_timeout_ms,
        session_usage: #session_usage,
    }))
}

fn compaction_expr(object: &ConfigObject) -> syn::Result<TokenStream> {
    object.reject_unknown(
        &["model_context_window_tokens", "model", "threshold_percent"],
        "compaction",
    )?;
    let window = option_verbatim(object.get("model_context_window_tokens"))?;
    let model = option_into(object.get("model"))?;
    let threshold = option_verbatim(object.get("threshold_percent"))?;
    Ok(quote!(::adam::Compaction {
        model_context_window_tokens: #window,
        model: #model,
        threshold_percent: #threshold,
    }))
}

fn experimental_expr(object: &ConfigObject) -> syn::Result<TokenStream> {
    object.reject_unknown(&["workflow"], "experimental")?;
    let workflow = nested(object.get("workflow"), workflow_expr)?;
    Ok(quote!(::adam::Experimental {
        workflow: #workflow,
    }))
}

fn workflow_expr(object: &ConfigObject) -> syn::Result<TokenStream> {
    object.reject_unknown(
        &["model_calls_per_step", "retention", "world"],
        "experimental.workflow",
    )?;
    if let Some(value) = object.get("model_calls_per_step")
        && !is_positive_literal(value)
        && is_numeric_literal(value)
    {
        return Err(syn::Error::new(
            value.span(),
            "\"experimental.workflow.modelCallsPerStep\" must be a positive integer",
        ));
    }
    let calls = option_verbatim(object.get("model_calls_per_step"))?;
    if let Some(lit) = object.get("world").and_then(ConfigValue::as_str_lit)
        && lit.value().trim().is_empty()
    {
        return Err(syn::Error::new(
            lit.span(),
            "\"experimental.workflow.world\" must be a non-empty package name",
        ));
    }
    let world = option_into(object.get("world"))?;
    let retention = match object.get("retention") {
        None => quote!(::std::option::Option::None),
        Some(value) => match (value.as_str_lit(), value.expr()) {
            (Some(lit), _) if lit.value() == "default" => {
                quote!(::std::option::Option::Some(
                    ::adam::WorkflowRetention::Default
                ))
            }
            (Some(lit), _) => {
                return Err(syn::Error::new(
                    lit.span(),
                    "\"experimental.workflow.retention\" must be 0 or \"default\"",
                ));
            }
            (None, Ok(syn::Expr::Lit(lit))) if matches!(&lit.lit, syn::Lit::Int(int) if int.base10_digits() == "0") =>
            {
                quote!(::std::option::Option::Some(::adam::WorkflowRetention::Zero))
            }
            (None, Ok(expr)) => quote!(::std::option::Option::Some(#expr)),
            (None, Err(error)) => return Err(error),
        },
    };
    Ok(quote!(::adam::WorkflowConfig {
        model_calls_per_step: #calls,
        retention: #retention,
        world: #world,
    }))
}

fn build_expr(object: &ConfigObject) -> syn::Result<TokenStream> {
    object.reject_unknown(&["external_dependencies"], "build")?;
    let deps = match object.get("external_dependencies") {
        None => quote!(::std::option::Option::None),
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some((#expr).into_iter().map(::std::string::String::from).collect()))
        }
    };
    Ok(quote!(::adam::BuildConfig {
        external_dependencies: #deps,
    }))
}

fn model_options_expr(object: &ConfigObject) -> syn::Result<TokenStream> {
    object.reject_unknown(&["provider_options", "prompt_cache_ttl"], "model_options")?;
    let provider_options = match object.get("provider_options") {
        None => quote!(::std::option::Option::None),
        Some(ConfigValue::Object(options)) => {
            let json = json_object_tokens(options)?;
            quote!(::std::option::Option::Some(::adam::__private::provider_options(#json)))
        }
        Some(value) => {
            let expr = value.expr()?;
            quote!(::std::option::Option::Some(#expr))
        }
    };
    let prompt_cache_ttl = prompt_cache_ttl_expr(object.get("prompt_cache_ttl"))?;
    Ok(quote!(::adam::ModelOptions {
        provider_options: #provider_options,
        prompt_cache_ttl: #prompt_cache_ttl,
    }))
}

/// Renders a config object as a `serde_json::json!({..})` literal; keys stay verbatim.
pub fn json_object_tokens(object: &ConfigObject) -> syn::Result<TokenStream> {
    let mut entries = Vec::new();
    for entry in &object.entries {
        let key = &entry.key;
        let value = match &entry.value {
            ConfigValue::Object(inner) => json_object_tokens(inner)?,
            ConfigValue::Expr(expr) => quote!(#expr),
        };
        entries.push(quote!(#key: #value));
    }
    Ok(quote!(::adam::__private::json!({ #(#entries),* })))
}
