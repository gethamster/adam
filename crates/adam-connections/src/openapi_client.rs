//! The OpenAPI connection client (`runtime/connections/openapi-client.ts`).
//!
//! Turns an OpenAPI 3.x or Swagger 2.0 document into connection tools. On first use it loads the
//! document (fetching it when `spec` is a URL), dereferences local `$ref` pointers, and maps each
//! operation to a tool named after its `operationId`. Tool calls reconstruct the HTTP request —
//! substituting path parameters, appending query parameters, attaching resolved auth and headers
//! — and return the response as a serializable `{ status, statusText, body }`.

use std::collections::HashSet;
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_definitions::connection::{ConnectionToolMetadata, OpenApiSpecSource};
use adam_protocol::network_address::is_loopback_hostname;
use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::client::{ConnectionClient, ConnectionToolError, ConnectionToolExecuteOptions};
use crate::mcp_client::passes_tool_filter;
use crate::openapi_operations::{
    HTTP_METHODS, OpenApiOperation, operation_description, operation_name, unique_name,
};
use crate::openapi_schema::{
    OpenApiParameter, OpenApiRequestBody, ParameterLocation, build_input_schema, deref,
    deref_schema,
};
use crate::openapi_security::{apply_security, resolve_security};
use crate::openapi_spec::{extract_server_url, parse_spec_document};
use crate::provided_arguments::{omit_provided_arguments_from_schema, resolve_provided_arguments};
use crate::resolved::ResolvedConnection;

/// Swagger 2.0 keeps parameter constraints on the parameter object itself.
const SWAGGER_PARAMETER_SCHEMA_KEYS: [&str; 15] = [
    "default",
    "enum",
    "exclusiveMaximum",
    "exclusiveMinimum",
    "format",
    "items",
    "maximum",
    "maxItems",
    "maxLength",
    "minimum",
    "minItems",
    "minLength",
    "multipleOf",
    "pattern",
    "type",
];

/// Result of executing an OpenAPI operation, returned to the model as the tool result so it can
/// react to the status and body of any response, including non-2xx responses.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenApiToolResult {
    pub status: u16,
    pub status_text: String,
    pub body: JsonValue,
}

/// The parsed document, its operations and the resolved base URL.
#[derive(Clone, Debug)]
struct OpenApiToolCache {
    metadata: Vec<ConnectionToolMetadata>,
    operations: Vec<OpenApiOperation>,
    base_url: String,
}

/// A [`ConnectionClient`] backed by an OpenAPI document.
pub struct OpenApiConnectionClient {
    connection: ResolvedConnection,
    client: reqwest::Client,
    tools: tokio::sync::Mutex<Option<OpenApiToolCache>>,
}

impl OpenApiConnectionClient {
    pub fn new(connection: ResolvedConnection) -> Self {
        Self {
            connection,
            // Every operation may carry credentials and hidden application arguments. Never
            // replay those to another URL, including a same-origin redirect destination.
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("OpenAPI HTTP client configuration is valid"),
            tools: tokio::sync::Mutex::new(None),
        }
    }

    /// Loads and parses the OpenAPI document, sharing one in-flight load.
    async fn ensure_tools(&self) -> Result<OpenApiToolCache, ConnectionToolError> {
        let mut guard = self.tools.lock().await;
        if let Some(cache) = guard.as_ref() {
            return Ok(cache.clone());
        }
        let cache = self.build_tools().await?;
        *guard = Some(cache.clone());
        Ok(cache)
    }

    async fn build_tools(&self) -> Result<OpenApiToolCache, ConnectionToolError> {
        let document = self.load_document().await?;
        let base_url = self.resolve_base_url(&document)?;
        let operations = self.extract_operations(&document);

        let filter = self.connection.tools().cloned();
        let selected: Vec<OpenApiOperation> = operations
            .into_iter()
            .filter(|operation| passes_tool_filter(&operation.tool_name, filter.as_ref()))
            .collect();

        let provided = self.connection.provided_argument_names();
        let mut metadata = Vec::new();
        let mut kept = Vec::new();
        for mut operation in selected {
            let projected = omit_provided_arguments_from_schema(&operation.input_schema, &provided);
            if let Err(error) = validate_input_schema(&projected) {
                tracing::warn!(
                    connection_name = %self.connection.connection_name,
                    tool_name = %operation.tool_name,
                    %error,
                    "omitting an OpenAPI operation with an invalid input schema"
                );
                continue;
            }
            operation.input_schema = projected.clone();
            metadata.push(ConnectionToolMetadata {
                annotations: None,
                description: operation.description.clone(),
                input_schema: projected,
                name: operation.tool_name.clone(),
                output_schema: None,
            });
            kept.push(operation);
        }

        Ok(OpenApiToolCache {
            metadata,
            operations: kept,
            base_url,
        })
    }

    /// Resolves the base URL operation paths are joined against. An explicit `base_url` on the
    /// connection definition always wins.
    fn resolve_base_url(&self, document: &JsonValue) -> Result<String, ConnectionToolError> {
        let explicit = self.connection.url();
        let base_url = if !explicit.trim().is_empty() {
            Some(explicit)
        } else {
            extract_server_url(document, self.connection.spec())
        };
        let Some(base_url) = base_url else {
            return Err(ConnectionToolError::Other(
                format!(
                    "OpenAPI connection \"{}\" has no base URL: set \"baseUrl\" or ensure the document declares an absolute \"servers\" entry or Swagger \"host\".",
                    self.connection.connection_name
                )
                .into(),
            ));
        };
        assert_secure_url(&base_url, &self.connection.connection_name, "base")
            .map_err(ConnectionToolError::Other)?;
        Ok(base_url)
    }

    async fn load_document(&self) -> Result<JsonValue, ConnectionToolError> {
        let Some(spec) = self.connection.spec() else {
            return Err(ConnectionToolError::Other(
                format!(
                    "OpenAPI connection \"{}\" is missing its \"spec\" source.",
                    self.connection.connection_name
                )
                .into(),
            ));
        };
        let url = match spec {
            OpenApiSpecSource::Inline(document) => return Ok(document.clone()),
            OpenApiSpecSource::Url(url) => url.clone(),
        };
        let name = &self.connection.connection_name;
        assert_secure_url(&url, name, "spec").map_err(ConnectionToolError::Other)?;

        let response = self
            .client
            .get(&url)
            .header("accept", "application/json, application/yaml, text/yaml, */*")
            .send()
            .await
            .map_err(|error| -> ConnectionToolError {
                ConnectionToolError::Other(
                    format!(
                        "OpenAPI connection \"{name}\" failed to fetch its spec from \"{url}\": {error}"
                    )
                    .into(),
                )
            })?;
        let final_url = response.url().to_string();
        if final_url != url {
            assert_secure_url(&final_url, name, "spec").map_err(ConnectionToolError::Other)?;
        }
        let status = response.status();
        if !status.is_success() {
            return Err(ConnectionToolError::Other(
                format!(
                    "OpenAPI connection \"{name}\" failed to fetch its spec from \"{url}\": HTTP {}.",
                    status.as_u16()
                )
                .into(),
            ));
        }
        let text = response.text().await.map_err(|error| {
            ConnectionToolError::Other(
                format!("OpenAPI connection \"{name}\" failed to read its spec: {error}").into(),
            )
        })?;
        let parsed = parse_spec_document(&text).map_err(|error| {
            ConnectionToolError::Other(
                format!(
                    "OpenAPI connection \"{name}\" spec at \"{url}\" could not be parsed as JSON or YAML: {error}"
                )
                .into(),
            )
        })?;
        if !parsed.is_object() {
            return Err(ConnectionToolError::Other(
                format!(
                    "OpenAPI connection \"{name}\" spec at \"{url}\" is not an OpenAPI document object."
                )
                .into(),
            ));
        }
        Ok(parsed)
    }

    fn extract_operations(&self, document: &JsonValue) -> Vec<OpenApiOperation> {
        let Some(paths) = document.get("paths").and_then(JsonValue::as_object) else {
            return Vec::new();
        };

        let mut operations = Vec::new();
        let mut used_names = HashSet::new();

        for (path_template, path_item) in paths {
            let Some(path_item) = path_item.as_object() else {
                continue;
            };
            let shared_params = path_item
                .get("parameters")
                .and_then(JsonValue::as_array)
                .cloned()
                .unwrap_or_default();

            for method in HTTP_METHODS {
                let Some(operation_value) = path_item
                    .get(method.as_str())
                    .and_then(JsonValue::as_object)
                else {
                    continue;
                };
                let tool_name = unique_name(
                    &operation_name(operation_value, method, path_template),
                    &mut used_names,
                );
                let mut raw_parameters = shared_params.clone();
                raw_parameters.extend(
                    operation_value
                        .get("parameters")
                        .and_then(JsonValue::as_array)
                        .cloned()
                        .unwrap_or_default(),
                );
                let parameters = resolve_parameters(document, &raw_parameters);
                let request_body = resolve_request_body(
                    document,
                    operation_value.get("requestBody"),
                    &raw_parameters,
                );

                operations.push(OpenApiOperation {
                    tool_name,
                    method,
                    path_template: path_template.clone(),
                    description: operation_description(operation_value),
                    input_schema: build_input_schema(&parameters, request_body.as_ref()),
                    parameters,
                    request_body,
                    security: resolve_security(document, operation_value),
                });
            }
        }

        operations
    }

    async fn request(
        &self,
        operation: &OpenApiOperation,
        base_url: &str,
        args: JsonValue,
        options: ConnectionToolExecuteOptions,
    ) -> Result<OpenApiToolResult, ConnectionToolError> {
        let resolved_args = resolve_provided_arguments(
            &args,
            &options.call_id,
            &self.connection,
            &operation.tool_name,
        )
        .await
        .map_err(crate::client::callback_error)?;
        let callback = crate::session_context::connection_call_callback_context(
            &self.connection.connection_name,
            &options.call_id,
        )
        .map_err(ConnectionToolError::Other)?;
        let mut headers = crate::mcp_client::resolve_request_headers_with_context(
            &self.connection,
            false,
            callback,
        )
        .await
        .map_err(ConnectionToolError::Authorization)?;

        let mut path = operation.path_template.clone();
        let mut query: Vec<(String, String)> = Vec::new();
        let mut cookies: Vec<String> = Vec::new();

        for parameter in &operation.parameters {
            let Some(value) = resolved_args.get(&parameter.name) else {
                continue;
            };
            if value.is_null() {
                continue;
            }
            match parameter.location {
                ParameterLocation::Path => {
                    let value = scalar(value);
                    // URL parsing normalizes exact dot segments even after URI encoding.
                    if matches!(value.as_str(), "." | "..") {
                        return Err(ConnectionToolError::Other(format!(
                            "Path parameter \"{}\" for tool \"{}\" in connection \"{}\" must not be \".\" or \"..\".",
                            parameter.name, operation.tool_name, self.connection.connection_name
                        ).into()));
                    }
                    path = path.replace(
                        &format!("{{{}}}", parameter.name),
                        &encode_uri_component(&value),
                    );
                }
                ParameterLocation::Query => append_query(&mut query, &parameter.name, value),
                ParameterLocation::Cookie => cookies.push(format!(
                    "{}={}",
                    parameter.name,
                    encode_uri_component(&scalar(value))
                )),
                ParameterLocation::Header => {
                    headers.insert(parameter.name.clone(), scalar(value));
                }
            }
        }

        apply_security(
            operation.security.as_ref(),
            &self.connection,
            &mut headers,
            &mut query,
            &mut cookies,
        );

        if !cookies.is_empty() {
            let existing = headers
                .remove("cookie")
                .or_else(|| headers.remove("Cookie"));
            let mut parts: Vec<String> = Vec::new();
            if let Some(existing) = existing.filter(|value| !value.is_empty()) {
                parts.push(existing);
            }
            parts.extend(cookies);
            headers.insert("cookie".into(), parts.join("; "));
        }

        let mut url = url::Url::parse(&join_path(base_url, &path)).map_err(|error| {
            ConnectionToolError::Other(
                format!(
                    "OpenAPI connection \"{}\" built an invalid request URL: {error}",
                    self.connection.connection_name
                )
                .into(),
            )
        })?;
        if query.is_empty() {
            url.set_query(None);
        } else {
            let mut serializer = url.query_pairs_mut();
            serializer.clear();
            for (name, value) in &query {
                serializer.append_pair(name, value);
            }
            drop(serializer);
        }

        let mut body: Option<String> = None;
        if let Some(request_body) = &operation.request_body
            && let Some(value) = resolved_args.get("body")
        {
            body = Some(value.to_string());
            headers.insert("content-type".into(), request_body.content_type.clone());
        }

        let method = reqwest::Method::from_bytes(operation.method.to_uppercase().as_bytes())
            .unwrap_or(reqwest::Method::GET);
        let mut request = self.client.request(method, url);
        for (name, value) in &headers {
            request = request.header(name, value);
        }
        if let Some(body) = body {
            request = request.body(body);
        }

        let response = request
            .send()
            .await
            .map_err(|error| ConnectionToolError::Other(Box::new(error)))?;
        let status = response.status();
        let status_text = status.canonical_reason().unwrap_or("").to_string();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        let text = response
            .text()
            .await
            .map_err(|error| ConnectionToolError::Other(Box::new(error)))?;

        Ok(OpenApiToolResult {
            status: status.as_u16(),
            status_text,
            body: read_response_body(&text, &content_type),
        })
    }
}

impl ConnectionClient for OpenApiConnectionClient {
    fn get_tool_metadata(
        &self,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        Box::pin(async move { Ok(self.ensure_tools().await?.metadata) })
    }

    fn execute_tool(
        &self,
        tool_name: &str,
        args: JsonValue,
        options: ConnectionToolExecuteOptions,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        let tool_name = tool_name.to_string();
        Box::pin(async move {
            let cache = self.ensure_tools().await?;
            let Some(operation) = cache
                .operations
                .iter()
                .find(|operation| operation.tool_name == tool_name)
            else {
                return Err(ConnectionToolError::Other(
                    format!(
                        "Tool \"{tool_name}\" not found in connection \"{}\".",
                        self.connection.connection_name
                    )
                    .into(),
                ));
            };
            let args = if args.is_object() {
                args
            } else {
                JsonValue::Object(JsonObject::new())
            };
            let result = self
                .request(operation, &cache.base_url, args, options)
                .await?;
            serde_json::to_value(result)
                .map_err(|error| ConnectionToolError::Other(Box::new(error)))
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            *self.tools.lock().await = None;
        })
    }
}

fn resolve_parameters(document: &JsonValue, raw: &[JsonValue]) -> Vec<OpenApiParameter> {
    let mut params = Vec::new();
    for entry in raw {
        let resolved = match entry.as_object() {
            Some(entry) => deref(document, entry),
            None => entry.clone(),
        };
        let Some(resolved) = resolved.as_object() else {
            continue;
        };
        let Some(location) = resolved
            .get("in")
            .and_then(JsonValue::as_str)
            .and_then(ParameterLocation::parse)
        else {
            continue;
        };
        let Some(name) = resolved.get("name").and_then(JsonValue::as_str) else {
            continue;
        };
        params.push(OpenApiParameter {
            name: name.to_string(),
            location,
            required: resolved.get("required") == Some(&JsonValue::Bool(true))
                || location == ParameterLocation::Path,
            schema: resolve_parameter_schema(document, resolved),
            description: resolved
                .get("description")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        });
    }
    params
}

fn resolve_parameter_schema(document: &JsonValue, parameter: &JsonObject) -> JsonObject {
    if let Some(JsonValue::Object(schema)) = parameter.get("schema") {
        return object_or_default(deref_schema(document, &JsonValue::Object(schema.clone())));
    }
    let mut schema = JsonObject::new();
    for key in SWAGGER_PARAMETER_SCHEMA_KEYS {
        if let Some(value) = parameter.get(key) {
            schema.insert(key.to_string(), value.clone());
        }
    }
    if parameter.contains_key("uniqueItems") {
        schema.insert(
            "uniqueItems".into(),
            parameter
                .get("uniqueItems")
                .cloned()
                .unwrap_or(JsonValue::Null),
        );
    }
    object_or_default(deref_schema(document, &JsonValue::Object(schema)))
}

fn resolve_request_body(
    document: &JsonValue,
    raw: Option<&JsonValue>,
    raw_parameters: &[JsonValue],
) -> Option<OpenApiRequestBody> {
    if let Some(JsonValue::Object(raw)) = raw {
        let resolved = deref(document, raw);
        if let Some(resolved) = resolved.as_object()
            && let Some(JsonValue::Object(content)) = resolved.get("content")
        {
            let content_type = if content.contains_key("application/json") {
                Some("application/json".to_string())
            } else {
                content.keys().next().cloned()
            };
            if let Some(content_type) = content_type {
                let schema = content
                    .get(&content_type)
                    .and_then(JsonValue::as_object)
                    .and_then(|media| media.get("schema"))
                    .filter(|schema| schema.is_object())
                    .map(|schema| object_or_default(deref_schema(document, schema)))
                    .unwrap_or_default();
                return Some(OpenApiRequestBody {
                    required: resolved.get("required") == Some(&JsonValue::Bool(true)),
                    content_type,
                    schema,
                });
            }
        }
    }
    resolve_swagger_body_parameter(document, raw_parameters)
}

fn resolve_swagger_body_parameter(
    document: &JsonValue,
    raw_parameters: &[JsonValue],
) -> Option<OpenApiRequestBody> {
    for entry in raw_parameters {
        let resolved = match entry.as_object() {
            Some(entry) => deref(document, entry),
            None => entry.clone(),
        };
        let Some(resolved) = resolved.as_object() else {
            continue;
        };
        if resolved.get("in").and_then(JsonValue::as_str) != Some("body") {
            continue;
        }
        let schema = resolved
            .get("schema")
            .filter(|schema| schema.is_object())
            .map(|schema| object_or_default(deref_schema(document, schema)))
            .unwrap_or_default();
        return Some(OpenApiRequestBody {
            required: resolved.get("required") == Some(&JsonValue::Bool(true)),
            content_type: "application/json".into(),
            schema,
        });
    }
    None
}

fn object_or_default(value: JsonValue) -> JsonObject {
    value.as_object().cloned().unwrap_or_default()
}

/// The model-facing input schema must stay a JSON Schema object with an object `properties` map.
fn validate_input_schema(schema: &JsonObject) -> Result<(), String> {
    match schema.get("type") {
        Some(JsonValue::String(value)) if value == "object" => {}
        _ => return Err("the input schema must declare \"type\": \"object\"".into()),
    }
    match schema.get("properties") {
        Some(JsonValue::Object(_)) | None => Ok(()),
        _ => Err("the input schema's \"properties\" must be an object".into()),
    }
}

fn scalar(value: &JsonValue) -> String {
    match value {
        JsonValue::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn append_query(query: &mut Vec<(String, String)>, name: &str, value: &JsonValue) {
    match value {
        JsonValue::Array(items) => {
            for item in items {
                query.push((name.to_string(), scalar(item)));
            }
        }
        other => query.push((name.to_string(), scalar(other))),
    }
}

fn encode_uri_component(value: &str) -> String {
    adam_protocol::routes::encode_uri_component(value)
}

fn join_path(base_url: &str, path: &str) -> String {
    let trimmed_base = base_url.strip_suffix('/').unwrap_or(base_url);
    if path.starts_with('/') {
        format!("{trimmed_base}{path}")
    } else {
        format!("{trimmed_base}/{path}")
    }
}

/// Requires a connection URL to be transport-secure. The spec body configures tool calls and
/// every operation request carries the connection's resolved auth, so both are only trusted over
/// `https`. Plain `http` is permitted for loopback hosts to keep local development ergonomic.
fn assert_secure_url(
    raw_url: &str,
    connection_name: &str,
    kind: &str,
) -> Result<(), adam_definitions::BoxError> {
    let Ok(url) = url::Url::parse(raw_url) else {
        return Err(format!(
            "OpenAPI connection \"{connection_name}\" has an invalid {kind} URL \"{raw_url}\"."
        )
        .into());
    };
    if url.scheme() == "https" {
        return Ok(());
    }
    if url.scheme() == "http" && is_loopback_hostname(url.host_str().unwrap_or_default()) {
        return Ok(());
    }
    let host = match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or_default()),
        None => url.host_str().unwrap_or_default().to_string(),
    };
    Err(format!(
        "OpenAPI connection \"{connection_name}\" must use https for its {kind} (got \"{}://{host}\").",
        url.scheme()
    )
    .into())
}

fn read_response_body(text: &str, content_type: &str) -> JsonValue {
    if text.is_empty() {
        return JsonValue::Null;
    }
    if content_type.contains("application/json")
        && let Ok(value) = serde_json::from_str::<JsonValue>(text)
    {
        return value;
    }
    JsonValue::String(text.to_string())
}

/// Builds a resolved OpenAPI connection from an inline document (used by the registry and tests).
pub fn inline_openapi_connection(
    connection_name: &str,
    description: &str,
    base_url: Option<&str>,
    document: JsonValue,
) -> ResolvedConnection {
    use adam_definitions::connection::{ConnectionDefinition, OpenApiConnectionDefinition};
    ResolvedConnection::new(
        connection_name,
        description,
        Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
            spec: OpenApiSpecSource::Inline(document),
            base_url: base_url.map(str::to_string),
            description: description.to_string(),
            auth: None,
            instance_key: None,
            approval: None,
            headers: None,
            tool_call: None,
            operations: None,
        })),
    )
}

#[cfg(test)]
#[path = "openapi_client_tests.rs"]
mod tests;
