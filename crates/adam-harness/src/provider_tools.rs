//! Provider-managed tools (`harness/provider-tools.ts`), delegating to `adam-model`.

use adam_context::keys::RuntimeModelReference;
use adam_definitions::tool::WebSearchProvider;
use adam_model::ToolSpec;

pub use adam_model::{
    WEB_SEARCH_TOOL_NAME, WebSearchBackend, resolve_framework_tool_from_upstream_type,
    resolve_web_search_activity_label, resolve_web_search_output_schema,
};

/// Determines the web search backend for a model reference.
pub fn resolve_web_search_backend(
    model_ref: &RuntimeModelReference,
    gateway_provider: WebSearchProvider,
) -> Option<WebSearchBackend> {
    adam_model::resolve_web_search_backend(
        model_ref.id(),
        model_ref.model.source.is_some(),
        gateway_provider,
    )
}

/// Constructs the provider tool spec for web search on `backend`.
pub fn resolve_web_search_provider_tool(backend: WebSearchBackend) -> ToolSpec {
    adam_model::resolve_web_search_provider_tool(backend)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_compiler::manifest::{CompiledModelSourceRef, CompiledRuntimeModelReference};
    use adam_definitions::agent::ModelRouting;
    use adam_definitions::source_ref::ModuleSourceKind;
    use adam_model::web_search;
    use serde_json::json;

    fn gateway_model(id: &str) -> RuntimeModelReference {
        RuntimeModelReference {
            model: CompiledRuntimeModelReference {
                id: id.into(),
                routing: ModelRouting::Gateway {
                    target: id.split('/').next().unwrap_or("").into(),
                    byok: None,
                },
                context_window_tokens: None,
                max_output_tokens: None,
                provider_options: None,
                prompt_cache_ttl: None,
                source: None,
            },
            reasoning: None,
        }
    }

    /// A BYO (source-backed) model instance produced by a provider helper in `agent.ts`.
    fn byo_model(id: &str, export_name: &str) -> RuntimeModelReference {
        let mut reference = gateway_model(id);
        reference.model.routing = ModelRouting::External {
            provider: export_name.into(),
        };
        reference.model.source = Some(CompiledModelSourceRef {
            export_name: Some(export_name.into()),
            source_kind: ModuleSourceKind,
            logical_path: "agent.ts".into(),
            source_id: "agent.ts".into(),
        });
        reference
    }

    mod resolve_web_search_backend {
        use super::*;

        #[test]
        fn returns_exa_for_an_openai_gateway_model_by_default() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &gateway_model("openai/gpt-5.4"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::Exa)
            );
        }

        #[test]
        fn returns_the_configured_parallel_provider_for_a_gateway_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &gateway_model("openai/gpt-5.4"),
                    WebSearchProvider::Parallel
                ),
                Some(WebSearchBackend::Parallel)
            );
        }

        #[test]
        fn returns_openai_for_a_byo_openai_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &byo_model("openai.chat/gpt-5.4", "openai"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::OpenAi)
            );
        }

        #[test]
        fn returns_exa_for_an_anthropic_gateway_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &gateway_model("anthropic/claude-opus-4.6"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::Exa)
            );
        }

        #[test]
        fn returns_anthropic_for_a_byo_anthropic_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &byo_model("anthropic.messages/claude-opus-4.6", "anthropic"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::Anthropic)
            );
        }

        #[test]
        fn returns_google_for_a_byo_google_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &byo_model("google.generative-ai/gemini-3.1-pro", "google"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::Google)
            );
        }

        #[test]
        fn returns_exa_for_a_google_model_on_ai_gateway() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &gateway_model("google/gemini-3.1-pro"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::Exa)
            );
        }

        #[test]
        fn returns_exa_for_any_other_ai_gateway_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &gateway_model("mistral/mistral-large"),
                    WebSearchProvider::Exa
                ),
                Some(WebSearchBackend::Exa)
            );
        }

        #[test]
        fn returns_none_for_a_byo_non_openai_anthropic_google_model() {
            assert_eq!(
                super::super::resolve_web_search_backend(
                    &byo_model("some-provider/some-model", "model"),
                    WebSearchProvider::Exa
                ),
                None
            );
        }
    }

    /// eve `harness/provider-tools.test.ts`: "resolves output schemas per selected backend" is
    /// consolidated here rather than ported as its own test — each `uses_*` case below already
    /// asserts `resolve_web_search_output_schema` against the expected schema constant for its
    /// backend, together covering every backend the eve case checks in one place.
    mod resolve_web_search_provider_tool {
        use super::*;

        fn provider_tool(backend: WebSearchBackend) -> (String, String, adam_protocol::JsonObject) {
            match super::super::resolve_web_search_provider_tool(backend) {
                ToolSpec::Provider { name, id, args, .. } => (name, id, args),
                other => panic!("expected a provider tool, got {other:?}"),
            }
        }

        #[test]
        fn uses_anthropic_web_search_20250305_to_avoid_the_unsupported_beta_header() {
            let (name, id, args) = provider_tool(WebSearchBackend::Anthropic);
            assert_eq!(name, WEB_SEARCH_TOOL_NAME);
            assert_eq!(id, "anthropic.web_search_20250305");
            assert!(args.is_empty());
            assert_eq!(
                resolve_web_search_output_schema(WebSearchBackend::Anthropic),
                web_search::web_search_anthropic_output_schema()
            );
        }

        #[test]
        fn uses_openai_web_search_for_the_openai_backend() {
            let (_, id, _) = provider_tool(WebSearchBackend::OpenAi);
            assert_eq!(id, "openai.web_search");
            assert_eq!(
                resolve_web_search_output_schema(WebSearchBackend::OpenAi),
                web_search::web_search_openai_output_schema()
            );
        }

        #[test]
        fn uses_google_google_search_for_the_google_backend() {
            let (_, id, _) = provider_tool(WebSearchBackend::Google);
            assert_eq!(id, "google.google_search");
            assert_eq!(
                resolve_web_search_output_schema(WebSearchBackend::Google),
                web_search::web_search_google_output_schema()
            );
        }

        #[test]
        fn uses_gateway_exa_search_for_the_exa_backend() {
            let (_, id, args) = provider_tool(WebSearchBackend::Exa);
            assert_eq!(id, "gateway.exa_search");
            assert_eq!(
                adam_protocol::JsonValue::Object(args),
                json!({ "contents": { "highlights": { "maxCharacters": 1000 } }, "numResults": 10 })
            );
            assert_eq!(
                resolve_web_search_output_schema(WebSearchBackend::Exa),
                web_search::web_search_exa_output_schema()
            );
        }

        #[test]
        fn uses_gateway_parallel_search_for_the_parallel_backend() {
            let (_, id, args) = provider_tool(WebSearchBackend::Parallel);
            assert_eq!(id, "gateway.parallel_search");
            assert!(args.is_empty());
            assert_eq!(
                resolve_web_search_output_schema(WebSearchBackend::Parallel),
                web_search::web_search_parallel_output_schema()
            );
        }
    }

    mod resolve_framework_tool_from_upstream_type {
        #[test]
        fn maps_the_anthropic_web_search_20250305_type_back_to_web_search() {
            assert_eq!(
                super::super::resolve_framework_tool_from_upstream_type("web_search_20250305"),
                Some("web_search")
            );
        }

        #[test]
        fn returns_none_for_unknown_upstream_tool_types() {
            assert_eq!(
                super::super::resolve_framework_tool_from_upstream_type("computer_20251022"),
                None
            );
            assert_eq!(
                super::super::resolve_framework_tool_from_upstream_type("some.future.tool"),
                None
            );
        }
    }
}
