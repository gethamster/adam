//! `harness/semantic-errors/rules/gateway.ts`.

use crate::semantic_errors::rule::{
    LinkPredicate, RuleText, SemanticErrorRule, SemanticErrorTag, all_of, any_of, message_matches,
    name_is, pass_through_message, type_is,
};

const GATEWAY_AUTH_FAILURE_SUMMARY_NAME: &str = "AI Gateway authentication failed";

fn gateway_authentication_failure() -> LinkPredicate {
    any_of(vec![
        name_is(&["GatewayAuthenticationError"]),
        type_is(&["authentication_error"]),
        message_matches("(?i)AI Gateway authentication"),
    ])
}

pub fn gateway_rules() -> Vec<SemanticErrorRule> {
    vec![
        SemanticErrorRule {
            id: "gateway-billing-required",
            name: "AI Gateway billing setup required",
            tags: vec![
                SemanticErrorTag::Gateway,
                SemanticErrorTag::Config,
                SemanticErrorTag::Recoverable,
            ],
            when: message_matches("AI Gateway requires a valid credit card on file"),
            message: pass_through_message(),
            hint: Some(RuleText::Fixed(
                "Add a valid credit card or credits in the Vercel dashboard, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-credit-exhausted",
            name: "AI Gateway credit balance exhausted",
            tags: vec![
                SemanticErrorTag::Gateway,
                SemanticErrorTag::Config,
                SemanticErrorTag::Recoverable,
            ],
            when: any_of(vec![
                type_is(&["insufficient_funds"]),
                message_matches("(?i)A positive credit balance is required"),
            ]),
            message: RuleText::Fixed(
                "AI Gateway requires a positive credit balance to process requests.",
            ),
            hint: Some(RuleText::Fixed(
                "Add credits in the Vercel dashboard, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-budget-exhausted",
            name: "AI Gateway project budget exceeded",
            tags: vec![
                SemanticErrorTag::Gateway,
                SemanticErrorTag::Config,
                SemanticErrorTag::Recoverable,
            ],
            when: any_of(vec![
                type_is(&["quota_for_entity_exceeded"]),
                message_matches("(?i)Project budget exceeded"),
            ]),
            message: RuleText::Fixed("The AI Gateway project budget has been exceeded."),
            hint: Some(RuleText::Fixed(
                "Ask your administrator to increase the project budget, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-free-tier-model-restricted",
            name: "Model unavailable on AI Gateway free tier",
            tags: vec![
                SemanticErrorTag::Gateway,
                SemanticErrorTag::Config,
                SemanticErrorTag::Recoverable,
            ],
            when: message_matches("Free tier users do not have access to this model"),
            message: pass_through_message(),
            hint: Some(RuleText::Fixed(
                "Switch to a model available on the free tier or upgrade your Vercel plan, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-free-tier-rate-limited",
            name: "AI Gateway free tier rate limit exceeded",
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Recoverable],
            when: message_matches("Free tier requests on this model are rate-limited"),
            message: pass_through_message(),
            hint: Some(RuleText::Fixed(
                "Wait for the free-tier limit to reset or upgrade your Vercel plan, then retry.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-auth-invalid-api-key",
            name: GATEWAY_AUTH_FAILURE_SUMMARY_NAME,
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Config],
            when: all_of(vec![
                gateway_authentication_failure(),
                message_matches("(?i)Invalid API key"),
            ]),
            message: RuleText::Fixed("AI Gateway rejected the provided API key."),
            hint: Some(RuleText::Fixed(
                "Update or unset `AI_GATEWAY_API_KEY` (check your shell profile if you did not set it for this project) — manage keys at https://vercel.com/dashboard/ai/api-keys. Unsetting it falls back to OIDC via `eve link`.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-auth-invalid-oidc-token",
            name: GATEWAY_AUTH_FAILURE_SUMMARY_NAME,
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Config],
            when: all_of(vec![
                gateway_authentication_failure(),
                message_matches("(?i)Invalid OIDC token"),
            ]),
            message: RuleText::Fixed("AI Gateway rejected the OIDC token."),
            hint: Some(RuleText::Fixed(
                "Run `eve link` to refresh `VERCEL_OIDC_TOKEN` in `.env.local`, or set `AI_GATEWAY_API_KEY` — create a key at https://vercel.com/dashboard/ai/api-keys.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-auth-missing-credentials",
            name: GATEWAY_AUTH_FAILURE_SUMMARY_NAME,
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Config],
            when: gateway_authentication_failure(),
            message: RuleText::Fixed("AI Gateway received no credentials."),
            hint: Some(RuleText::Fixed(
                "Run `eve link` to populate `VERCEL_OIDC_TOKEN`, or set `AI_GATEWAY_API_KEY` — create a key at https://vercel.com/dashboard/ai/api-keys.",
            )),
        },
        SemanticErrorRule {
            id: "model-not-found",
            name: "Model not found",
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Config],
            when: any_of(vec![
                name_is(&["GatewayModelNotFoundError", "AI_NoSuchModelError"]),
                type_is(&["model_not_found"]),
            ]),
            message: RuleText::Fixed("The requested model is not available."),
            hint: Some(RuleText::Fixed(
                "Check the model id in `agent.ts` (`model:`) or switch models with `/model` in `eve dev` — browse available models at https://vercel.com/ai-gateway/models.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-rate-limited",
            name: "AI Gateway rate limit exceeded",
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Transient],
            when: any_of(vec![
                name_is(&["GatewayRateLimitError"]),
                type_is(&["rate_limit_exceeded"]),
            ]),
            message: RuleText::Fixed("AI Gateway rate-limited the request."),
            hint: Some(RuleText::Fixed(
                "Retries are automatic; if it persists, reduce request volume or review your plan limits at https://vercel.com/ai-gateway.",
            )),
        },
        SemanticErrorRule {
            id: "gateway-upstream-unavailable",
            name: "Model provider unavailable",
            tags: vec![SemanticErrorTag::Gateway, SemanticErrorTag::Transient],
            when: any_of(vec![
                name_is(&["GatewayTimeoutError"]),
                type_is(&["timeout_error", "overloaded_error"]),
            ]),
            message: RuleText::Fixed(
                "The model provider is overloaded or timing out upstream of AI Gateway.",
            ),
            hint: Some(RuleText::Fixed(
                "This is transient — retry shortly, or switch models with `/model` in `eve dev`.",
            )),
        },
    ]
}
