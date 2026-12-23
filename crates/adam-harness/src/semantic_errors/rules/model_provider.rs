//! `harness/semantic-errors/rules/model-provider.ts`.

use crate::semantic_errors::rule::{
    RuleText, SemanticErrorRule, SemanticErrorTag, all_of, any_of, code_is, message_matches,
    name_is, pass_through_message, status_code_is,
};

pub fn model_provider_rules() -> Vec<SemanticErrorRule> {
    vec![
        SemanticErrorRule {
            id: "model-context-overflow",
            name: "Model context window exceeded",
            tags: vec![
                SemanticErrorTag::ModelProvider,
                SemanticErrorTag::Recoverable,
            ],
            when: any_of(vec![
                code_is(&["context_length_exceeded"]),
                all_of(vec![
                    status_code_is(&[400, 413]),
                    message_matches(
                        "(?i)prompt is too long|exceed context limit|input is too long|maximum context length|exceeds the context window|input token count.*exceeds the maximum|exceeds the available context size|larger than the max context size|longer than the maximum model length|exceeds the context length",
                    ),
                ]),
            ]),
            message: RuleText::Fixed("The request exceeds the model's context window."),
            hint: Some(RuleText::Fixed(
                "Send a shorter message. If this repeats, shorten the agent's instructions, tools or memory, or lower the compaction threshold so history compacts sooner.",
            )),
        },
        SemanticErrorRule {
            id: "model-provider-api-key-missing",
            name: "Model provider API key missing",
            tags: vec![SemanticErrorTag::ModelProvider, SemanticErrorTag::Config],
            when: any_of(vec![
                name_is(&["LoadAPIKeyError", "AI_LoadAPIKeyError"]),
                message_matches("(?i)API key is missing"),
            ]),
            message: RuleText::Fixed("The model provider could not load an API key."),
            hint: Some(RuleText::Fixed(
                "Export the provider's API key environment variable (for example `AI_GATEWAY_API_KEY` or `OPENAI_API_KEY`) and try again.",
            )),
        },
        SemanticErrorRule {
            id: "empty-model-response",
            name: "Empty model response",
            tags: vec![SemanticErrorTag::ModelProvider, SemanticErrorTag::Transient],
            when: name_is(&["EmptyModelResponseError"]),
            message: pass_through_message(),
            hint: None,
        },
        SemanticErrorRule {
            id: "model-response-content-filtered",
            name: "Model response filtered",
            tags: vec![
                SemanticErrorTag::ModelProvider,
                SemanticErrorTag::Recoverable,
                SemanticErrorTag::Refused,
            ],
            when: name_is(&["ContentFilteredModelResponseError"]),
            message: RuleText::Fixed("The model provider filtered this response."),
            hint: Some(RuleText::Fixed(
                "Review the request and its context against your model provider's content policy.",
            )),
        },
        SemanticErrorRule {
            id: "model-request-cyber-policy-refused",
            name: "Model request refused",
            tags: vec![
                SemanticErrorTag::ModelProvider,
                SemanticErrorTag::Recoverable,
                SemanticErrorTag::Refused,
            ],
            when: code_is(&["cyber_policy"]),
            message: RuleText::Fixed(
                "The model provider refused this request for possible cybersecurity risk.",
            ),
            hint: Some(RuleText::Fixed(
                "Review the request against your model provider's usage policies.",
            )),
        },
        SemanticErrorRule {
            id: "model-request-bio-policy-refused",
            name: "Model request refused",
            tags: vec![
                SemanticErrorTag::ModelProvider,
                SemanticErrorTag::Recoverable,
                SemanticErrorTag::Refused,
            ],
            when: code_is(&["bio_policy"]),
            message: RuleText::Fixed(
                "The model provider refused this request for possible biological risk.",
            ),
            hint: Some(RuleText::Fixed(
                "Review the request against your model provider's usage policies.",
            )),
        },
        // The content and policy refusals providers answer a call with, as each one sends
        // it: OpenAI `content_policy_violation` and `invalid_prompt` usage-policy flags, Azure
        // OpenAI `content_filter`, Anthropic's output content filter and OpenRouter
        // moderation. A client error without one of these shapes is not a refusal.
        SemanticErrorRule {
            id: "model-request-content-policy-refused",
            name: "Model request refused",
            tags: vec![
                SemanticErrorTag::ModelProvider,
                SemanticErrorTag::Recoverable,
                SemanticErrorTag::Refused,
            ],
            when: any_of(vec![
                code_is(&["content_policy_violation", "content_filter"]),
                all_of(vec![
                    status_code_is(&[400, 403]),
                    message_matches(
                        r"(?i)flagged as potentially violating our usage polic|blocked by content filtering policy|content management policy|requires moderation on .*flagged",
                    ),
                ]),
            ]),
            message: RuleText::Fixed(
                "The model provider refused this request under its content policy.",
            ),
            hint: Some(RuleText::Fixed(
                "Review the request against your model provider's usage policies.",
            )),
        },
        SemanticErrorRule {
            id: "model-capability-unsupported",
            name: "Model capability not supported",
            tags: vec![SemanticErrorTag::ModelProvider],
            when: name_is(&["AI_UnsupportedFunctionalityError"]),
            message: RuleText::Fixed(
                "The selected model does not support a capability this agent uses (a tool type, modality, or feature).",
            ),
            hint: Some(RuleText::Fixed(
                "Remove the unsupported tool or switch to a model that supports it.",
            )),
        },
    ]
}
