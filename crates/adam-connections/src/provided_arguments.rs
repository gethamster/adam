//! Application-provided connection tool arguments (`runtime/connections/provided-arguments.ts`).

use adam_definitions::BoxError;
use adam_definitions::connection::{ProvidedArgumentContext, ProvidedArgumentValue};
use adam_protocol::{JsonObject, JsonValue};

use crate::resolved::ResolvedConnection;
use crate::session_context::connection_call_callback_context;

/// Resolves and merges application-provided arguments, with application values winning.
pub async fn resolve_provided_arguments(
    args: &JsonValue,
    call_id: &str,
    connection: &ResolvedConnection,
    tool_name: &str,
) -> Result<JsonObject, BoxError> {
    let Some(args) = args.as_object() else {
        return Err(format!(
            "Tool \"{tool_name}\" in connection \"{}\" expected object arguments.",
            connection.connection_name
        )
        .into());
    };

    let definition = connection
        .tool_call()
        .and_then(|tool_call| tool_call.provided_arguments.clone())
        .unwrap_or_default();
    if definition.is_empty() {
        return Ok(args.clone());
    }

    let mut resolved = args.clone();
    for (key, configured) in definition {
        let value = match configured {
            ProvidedArgumentValue::Static(value) => value,
            ProvidedArgumentValue::Resolver(resolver) => resolver(ProvidedArgumentContext {
                session: connection_call_callback_context(&connection.connection_name,call_id)?,
                call_id: call_id.to_string(),
                tool_name: tool_name.to_string(),
            })
            .await
            .map_err(|error| -> BoxError {
                if error.is::<adam_definitions::connection::ConnectionAuthError>() {return error;}
                format!(
                    "Connection \"{}\" provided argument \"{key}\" must resolve to a JSON-serializable value: {error}",
                    connection.connection_name
                )
                .into()
            })?,
        };
        resolved.insert(key, value);
    }
    Ok(resolved)
}

/// Removes application-provided top-level properties from a remote tool schema.
pub fn omit_provided_arguments_from_schema(schema: &JsonObject, names: &[String]) -> JsonObject {
    if names.is_empty() {
        return schema.clone();
    }
    let mut projected = schema.clone();
    if let Some(JsonValue::Object(properties)) = projected.get("properties") {
        let filtered: JsonObject = properties
            .iter()
            .filter(|(name, _)| !names.iter().any(|omitted| omitted == *name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        projected.insert("properties".into(), JsonValue::Object(filtered));
    }
    if let Some(JsonValue::Array(required)) = projected.get("required") {
        let filtered: Vec<JsonValue> = required
            .iter()
            .filter(|entry| match entry.as_str() {
                Some(name) => !names.iter().any(|omitted| omitted == name),
                None => true,
            })
            .cloned()
            .collect();
        projected.insert("required".into(), JsonValue::Array(filtered));
    }
    projected
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use adam_definitions::connection::{
        ConnectionDefinition, ConnectionToolCallDefinition, McpClientConnectionDefinition,
    };
    use serde_json::json;

    use super::*;

    fn connection(provided: Option<BTreeMap<String, ProvidedArgumentValue>>) -> ResolvedConnection {
        ResolvedConnection::new(
            "linear",
            "Linear",
            Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                url: "https://mcp.linear.app/mcp".into(),
                protocol_version_discovery: None,
                forward_principal: None,
                description: "Linear".into(),
                auth: None,
                instance_key: None,
                approval: None,
                headers: None,
                tool_call: provided.map(|provided_arguments| ConnectionToolCallDefinition {
                    provided_arguments: Some(provided_arguments),
                }),
                tools: None,
            })),
        )
    }

    #[tokio::test]
    async fn returns_the_arguments_unchanged_without_a_definition() {
        let args = json!({ "query": "bug" });
        let resolved = resolve_provided_arguments(&args, "call-1", &connection(None), "search")
            .await
            .expect("resolved");
        assert_eq!(JsonValue::Object(resolved), args);
    }

    #[tokio::test]
    async fn rejects_non_object_arguments() {
        let error =
            resolve_provided_arguments(&json!("nope"), "call-1", &connection(None), "search")
                .await
                .expect_err("rejected");
        assert!(
            error.to_string().contains("expected object arguments"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn application_values_win_over_model_values() {
        let provided = BTreeMap::from([(
            "teamId".to_string(),
            ProvidedArgumentValue::Static(json!("team-42")),
        )]);
        let resolved = resolve_provided_arguments(
            &json!({ "teamId": "model-team", "query": "bug" }),
            "call-1",
            &connection(Some(provided)),
            "search",
        )
        .await
        .expect("resolved");
        assert_eq!(resolved.get("teamId"), Some(&json!("team-42")));
        assert_eq!(resolved.get("query"), Some(&json!("bug")));
    }

    #[tokio::test]
    async fn resolves_a_per_call_value_with_the_call_metadata() {
        let provided = BTreeMap::from([(
            "callId".to_string(),
            ProvidedArgumentValue::Resolver(Arc::new(|ctx: ProvidedArgumentContext| {
                let call_id = ctx.call_id.clone();
                let tool_name = ctx.tool_name.clone();
                Box::pin(async move { Ok(json!(format!("{tool_name}:{call_id}"))) })
            })),
        )]);
        let resolved =
            resolve_provided_arguments(&json!({}), "call-1", &connection(Some(provided)), "search")
                .await
                .expect("resolved");
        assert_eq!(resolved.get("callId"), Some(&json!("search:call-1")));
    }

    #[tokio::test]
    async fn surfaces_a_resolver_failure_with_the_connection_and_argument() {
        let provided = BTreeMap::from([(
            "teamId".to_string(),
            ProvidedArgumentValue::Resolver(Arc::new(|_ctx| {
                Box::pin(async { Err("boom".into()) })
            })),
        )]);
        let error =
            resolve_provided_arguments(&json!({}), "call-1", &connection(Some(provided)), "search")
                .await
                .expect_err("rejected");
        assert!(
            error.to_string().contains(
                "Connection \"linear\" provided argument \"teamId\" must resolve to a JSON-serializable value"
            ),
            "{error}"
        );
    }

    // --- omit_provided_arguments_from_schema ---

    fn schema() -> JsonObject {
        json!({
            "type": "object",
            "properties": { "teamId": { "type": "string" }, "query": { "type": "string" } },
            "required": ["teamId", "query"],
        })
        .as_object()
        .expect("object")
        .clone()
    }

    #[test]
    fn returns_the_schema_unchanged_without_names() {
        assert_eq!(
            omit_provided_arguments_from_schema(&schema(), &[]),
            schema()
        );
    }

    #[test]
    fn omits_properties_and_required_entries() {
        let projected = omit_provided_arguments_from_schema(&schema(), &["teamId".to_string()]);
        assert_eq!(
            projected.get("properties"),
            Some(&json!({ "query": { "type": "string" } }))
        );
        assert_eq!(projected.get("required"), Some(&json!(["query"])));
    }

    #[test]
    fn leaves_other_schema_keywords_alone() {
        let projected = omit_provided_arguments_from_schema(&schema(), &["teamId".to_string()]);
        assert_eq!(projected.get("type"), Some(&json!("object")));
    }
}
