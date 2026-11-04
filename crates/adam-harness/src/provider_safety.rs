//! `harness/provider-safety.ts`. [`merge_objects`] ports eve's `mergeObjects`
//! (`shared/objects.ts`).
//!
//! `shared/objects.test.ts`'s "merges `__proto__` as data without polluting object prototypes"
//! is **adapted**: `serde_json::Map`/`JsonObject` has no shared global prototype chain (unlike a
//! JS plain object), so there is no prototype-pollution concept to guard against; a `__proto__`
//! key here is ordinary map data.

use adam_context::keys::RuntimeModelReference;
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext};
use serde_json::json;

/// `invocationOwnerKey` (`internal/invocation/metadata.ts`): a stable digest of the principal
/// identity, never the raw principal. The invocation module owns it; provider safety reuses it.
pub use adam_channel::invocation::invocation_owner_key;

/// Recursively merges plain objects: nested objects merge, everything else from `overrides`
/// replaces the base value (`mergeObjects`).
pub fn merge_objects(base: &JsonObject, overrides: Option<&JsonObject>) -> JsonObject {
    let mut merged = base.clone();
    if let Some(overrides) = overrides {
        for (key, override_value) in overrides {
            let merged_value = match (base.get(key), override_value) {
                (Some(JsonValue::Object(base_value)), JsonValue::Object(override_value)) => {
                    JsonValue::Object(merge_objects(base_value, Some(override_value)))
                }
                _ => override_value.clone(),
            };
            merged.insert(key.clone(), merged_value);
        }
    }
    merged
}

/// Adds a provider-specific end-user safety identifier without disclosing the raw principal.
/// Authored provider options take precedence over the default.
pub fn merge_provider_safety_identifier(
    model_reference: &RuntimeModelReference,
    provider_options: Option<&JsonObject>,
    auth: Option<&SessionAuthContext>,
) -> Option<JsonObject> {
    let Some(auth) = auth else {
        return provider_options.cloned();
    };
    let owner_key = invocation_owner_key(Some(auth));
    let provider = model_reference
        .id()
        .split('/')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let defaults = match provider.as_str() {
        "openai" => json!({ "openai": { "safetyIdentifier": owner_key } }),
        "anthropic" => json!({ "anthropic": { "metadata": { "userId": owner_key } } }),
        _ => return provider_options.cloned(),
    };
    let defaults = defaults.as_object().cloned().unwrap_or_default();
    Some(merge_objects(&defaults, provider_options))
}

/// The authored provider options of a model reference flattened into the harness shape.
pub fn reference_provider_options(model_reference: &RuntimeModelReference) -> Option<JsonObject> {
    model_reference
        .model
        .provider_options
        .as_ref()
        .map(|options| {
            options
                .iter()
                .map(|(key, value)| (key.clone(), JsonValue::Object(value.clone())))
                .collect()
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_compiler::manifest::CompiledRuntimeModelReference;
    use adam_definitions::agent::ModelRouting;

    fn auth() -> SessionAuthContext {
        SessionAuthContext {
            attributes: [(
                "email".to_string(),
                adam_protocol::AuthAttributeValue::One("user@example.com".into()),
            )]
            .into_iter()
            .collect(),
            authenticator: "oidc".into(),
            issuer: Some("https://issuer.example.com".into()),
            principal_id: "user_123".into(),
            principal_type: "user".into(),
            subject: Some("subject_123".into()),
        }
    }

    fn model(id: &str) -> RuntimeModelReference {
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

    fn options(value: JsonValue) -> JsonObject {
        value.as_object().cloned().expect("an object")
    }

    // --- eve `shared/objects.test.ts` -----------------------------------------------------------

    /// eve: "recursively merges disjoint keys and lets overrides win conflicts".
    #[test]
    fn recursively_merges_disjoint_keys_and_lets_overrides_win_conflicts() {
        let base = options(json!({
            "a": { "b": 1, "nested": { "base": true, "shared": "base" }, "shared": "base" },
        }));
        let overrides = options(json!({
            "a": { "c": 1, "nested": { "override": true, "shared": "override" }, "shared": "override" },
        }));

        assert_eq!(
            JsonValue::Object(merge_objects(&base, Some(&overrides))),
            json!({
                "a": {
                    "b": 1,
                    "c": 1,
                    "nested": { "base": true, "override": true, "shared": "override" },
                    "shared": "override",
                },
            })
        );
    }

    /// eve: "replaces arrays, primitives, nullish values, and exotic objects". Ported over the
    /// JSON-representable subset (arrays, primitives, `null` all replace); hand-checked: the
    /// `Date`/`Map` instance-identity sub-assertions have no `serde_json::Value` equivalent,
    /// since JSON has no `Date`/`Map` types.
    #[test]
    fn replaces_arrays_primitives_and_nullish_values() {
        let base = options(json!({
            "array": [1],
            "nullish": { "default": true },
            "primitive": "default",
        }));
        let overrides = options(json!({
            "array": [2],
            "nullish": null,
            "primitive": 42,
        }));

        assert_eq!(
            JsonValue::Object(merge_objects(&base, Some(&overrides))),
            json!({ "array": [2], "nullish": null, "primitive": 42 })
        );
    }

    #[test]
    fn preserves_an_authored_openai_safety_identifier() {
        let provider_options = options(json!({
            "gateway": { "caching": "auto" },
            "openai": { "safetyIdentifier": "authored", "store": false },
        }));

        assert_eq!(
            merge_provider_safety_identifier(
                &model("openai/gpt-5.6-sol"),
                Some(&provider_options),
                Some(&auth())
            ),
            Some(provider_options)
        );
    }

    #[test]
    fn treats_an_authored_openai_null_as_explicit() {
        let provider_options = options(json!({ "openai": { "safetyIdentifier": null } }));

        assert_eq!(
            merge_provider_safety_identifier(
                &model("openai/gpt-5.6-sol"),
                Some(&provider_options),
                Some(&auth())
            ),
            Some(provider_options)
        );
    }

    #[test]
    fn sets_the_openai_safety_identifier_while_preserving_other_options() {
        let result = merge_provider_safety_identifier(
            &model("openai/gpt-5.6-sol"),
            Some(&options(json!({
                "gateway": { "caching": "auto" },
                "openai": { "store": false },
            }))),
            Some(&auth()),
        )
        .expect("merged options");

        assert_eq!(
            JsonValue::Object(result.clone()),
            json!({
                "gateway": { "caching": "auto" },
                "openai": {
                    "safetyIdentifier": invocation_owner_key(Some(&auth())),
                    "store": false,
                },
            })
        );
        assert!(!serde_json::to_string(&result).unwrap().contains("user_123"));
    }

    #[test]
    fn preserves_an_authored_anthropic_user_id() {
        let provider_options = options(json!({
            "anthropic": {
                "metadata": { "userId": "authored" },
                "thinking": { "type": "adaptive" },
            },
        }));

        assert_eq!(
            merge_provider_safety_identifier(
                &model("anthropic/claude-opus-5"),
                Some(&provider_options),
                Some(&auth())
            ),
            Some(provider_options)
        );
    }

    #[test]
    fn sets_the_anthropic_user_id_while_preserving_other_options() {
        let result = merge_provider_safety_identifier(
            &model("anthropic/claude-opus-5"),
            Some(&options(json!({
                "gateway": { "caching": "auto" },
                "anthropic": { "thinking": { "type": "adaptive" } },
            }))),
            Some(&auth()),
        )
        .expect("merged options");

        assert_eq!(
            JsonValue::Object(result.clone()),
            json!({
                "gateway": { "caching": "auto" },
                "anthropic": {
                    "metadata": { "userId": invocation_owner_key(Some(&auth())) },
                    "thinking": { "type": "adaptive" },
                },
            })
        );
        assert!(!serde_json::to_string(&result).unwrap().contains("user_123"));
    }

    #[test]
    fn does_not_add_a_safety_identifier_for_another_provider() {
        let provider_options = options(json!({ "google": { "structuredOutputs": true } }));

        assert_eq!(
            merge_provider_safety_identifier(
                &model("google/gemini-3.1-pro"),
                Some(&provider_options),
                Some(&auth())
            ),
            Some(provider_options)
        );
    }

    #[test]
    fn does_not_add_a_safety_identifier_without_an_active_caller() {
        let provider_options =
            options(json!({ "anthropic": { "thinking": { "type": "adaptive" } } }));

        assert_eq!(
            merge_provider_safety_identifier(
                &model("anthropic/claude-opus-5"),
                Some(&provider_options),
                None
            ),
            Some(provider_options)
        );
    }
}
