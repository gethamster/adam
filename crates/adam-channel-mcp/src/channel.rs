//! `mcp_channel`: publishes durable agent invocations and optional compiled authored tools
//! (`public/channels/mcp.ts`).

use std::sync::{Arc, LazyLock};

use http::StatusCode;
use regex::Regex;

use adam_channel::compiled_channel::Channel;
use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::invocation::{
    WorkflowAgentInvocationExecution, WorkflowAgentInvocationExecutionInput,
};
use adam_channel::route_context::{
    AgentInfoRouteResponse, RouteInvocationRuns, RouteSessionCreator,
};
use adam_channel::routes::{
    RouteDefinition, RouteHandlerArgs, delete, get, head, options as options_route, post,
};
use adam_channel_auth::{
    AuthFn, AuthList, OAuthResourceOptions, read_oauth_resource_options, route_auth,
};

use crate::http_security::{validate_mcp_http_request, validate_mcp_metadata_request};
use crate::protected_resource::{
    McpProtectedResourceMetadataOptions, create_mcp_protected_resource_metadata,
    create_mcp_resource_challenge,
};
use crate::streamable_http_server::{
    McpStreamableHttpServerOptions, create_mcp_streamable_http_server,
};
use crate::tools::invocation_server_tools;

/// Hosted MCP clients receive this once per connection (`initialize`). Kept short: clients
/// truncate or drop long instructions, and the details live in each tool description.
const MCP_SERVER_INSTRUCTIONS: &str = concat!(
    "Each invocation is one durable agent task. ",
    "Call agent_start once per task and keep the returned invocationId. ",
    "Poll agent_get, waiting at least pollAfterMs between calls, until status is completed, failed, or cancelled. ",
    "If status is input_required, answer every entry in inputRequests in one agent_update call; repeating accepted answers is safe. ",
    "If status is authorization_required, show the user the authorization url or instructions and keep polling. ",
    "isError on a tool result means your call was rejected; a failed status means the task failed. ",
    "Persist a unique idempotencyKey before agent_start; authenticated callers can retry identical arguments with that key after a lost response. Without a key, ask the user before starting again. ",
    "Work continues after your connection drops; agent_cancel stops it, then poll until any terminal status.",
);

/// Configuration for [`mcp_channel`].
pub struct McpChannelInput {
    /// Existing eve route-auth policy. Use `adam_channel_auth::none()` for explicit public
    /// access.
    pub auth: AuthList,
    /// Override the default MCP route path (`/eve/v1/mcp`).
    pub route: Option<String>,
    /// Publish durable `agent_*` tools (absent defaults to true).
    pub agent: Option<bool>,
    /// Publish eligible compiled authored tools (absent defaults to false).
    pub tools: Option<bool>,
    /// Allows this exact verified router to assert the current user and initiator.
    pub trusted_forwarders: Option<adam_channel::forwarded_principal::TrustedForwarders>,
    /// Compiled agent name and description, normally read from the compiled manifest at
    /// runtime (`resolveInstalledPackageInfo`/agent-info route in eve); the channel definition
    /// itself has no access to that context, so the caller supplies it directly.
    pub agent_name: String,
    pub agent_description: Option<String>,
    pub server_version: String,
}

/// `mcpChannel(input)`. The route path is fixed at construction time to satisfy the OAuth
/// protected-resource metadata route's own binding. Fails closed when `auth` is empty: public
/// access must be explicit (`none()`).
pub fn mcp_channel(input: McpChannelInput) -> Result<Channel, crate::BoxError> {
    mcp_channel_with_ui(input, None)
}

/// Opt-in MCP Apps presentation for an otherwise unchanged durable-invocation channel.
pub fn mcp_channel_with_ui(
    input: McpChannelInput,
    ui_resource: Option<crate::McpUiResource>,
) -> Result<Channel, crate::BoxError> {
    mcp_channel_with_tools(input, ui_resource, Vec::new())
}

/// Publish owner-service capabilities beside the selected durable/authored tools.
/// Additional tools receive the same verified authentication context on every request.
pub fn mcp_channel_with_tools(
    input: McpChannelInput,
    ui_resource: Option<crate::McpUiResource>,
    additional_tools: Vec<crate::McpServerTool>,
) -> Result<Channel, crate::BoxError> {
    let publish_agent = input.agent.unwrap_or(true);
    let publish_tools = input.tools.unwrap_or(false);
    if !publish_agent && !publish_tools {
        return Err(
            "mcpChannel publishes nothing with agent and tools both false. Enable one.".into(),
        );
    }
    let mut names = std::collections::HashSet::new();
    for tool in &additional_tools {
        let name = tool.name();
        if matches!(
            name,
            "agent_start" | "agent_get" | "agent_update" | "agent_cancel"
        ) || !names.insert(name)
        {
            return Err(
                "Additional MCP tool names must be unique and cannot shadow invocation tools."
                    .into(),
            );
        }
    }
    if input.auth.is_empty() {
        return Err("mcpChannel requires auth. Use none() for explicit public access.".into());
    }
    let trusted_forwarders = input.trusted_forwarders;
    let path = input
        .route
        .clone()
        .unwrap_or_else(|| "/eve/v1/mcp".to_string());
    let oauth = read_oauth_resource_options(&input.auth).cloned();
    let auth = std::sync::Arc::new(input.auth);
    let agent_name = std::sync::Arc::new(input.agent_name);
    let agent_description = std::sync::Arc::new(input.agent_description);
    let server_version = std::sync::Arc::new(input.server_version);

    let mut routes: Vec<RouteDefinition> = Vec::new();
    if let Some(oauth) = &oauth {
        routes.extend(protected_resource_metadata_routes(
            oauth.clone(),
            path.clone(),
        ));
    }

    for method_route in [
        get as fn(String, _) -> RouteDefinition,
        post as fn(String, _) -> RouteDefinition,
        delete as fn(String, _) -> RouteDefinition,
    ] {
        let auth = auth.clone();
        let agent_name = agent_name.clone();
        let agent_description = agent_description.clone();
        let server_version = server_version.clone();
        let oauth = oauth.clone();
        let ui_resource = ui_resource.clone();
        let additional_tools = additional_tools.clone();
        let trusted_forwarders = trusted_forwarders.clone();
        routes.push(method_route(
            path.clone(),
            move |request: ChannelRequest, args: RouteHandlerArgs| {
                let auth = auth.clone();
                let agent_name = agent_name.clone();
                let agent_description = agent_description.clone();
                let server_version = server_version.clone();
                let oauth = oauth.clone();
                let ui_resource = ui_resource.clone();
                let additional_tools = additional_tools.clone();
                let trusted_forwarders = trusted_forwarders.clone();
                async move {
                    Ok(authenticate_mcp_request(
                        request,
                        &args,
                        &auth,
                        oauth.as_ref(),
                        &agent_name,
                        agent_description.as_deref(),
                        &server_version,
                        ui_resource,
                        additional_tools,
                        publish_agent,
                        publish_tools,
                        trusted_forwarders.as_ref(),
                    )
                    .await)
                }
            },
        ));
    }

    Ok(define_channel(ChannelDefinition::<()>::new(routes)))
}

#[allow(clippy::too_many_arguments)]
async fn authenticate_mcp_request(
    request: ChannelRequest,
    args: &RouteHandlerArgs,
    policy: &[AuthFn],
    oauth: Option<&OAuthResourceOptions>,
    agent_name: &str,
    agent_description: Option<&str>,
    server_version: &str,
    ui_resource: Option<crate::McpUiResource>,
    additional_tools: Vec<crate::McpServerTool>,
    publish_agent: bool,
    publish_tools: bool,
    trusted_forwarders: Option<&adam_channel::forwarded_principal::TrustedForwarders>,
) -> ChannelResponse {
    if let Some(failure) = validate_mcp_http_request(&request) {
        return failure;
    }
    let auth = match route_auth(&request, policy).await {
        Ok(adam_channel::http::Outcome::Value(auth)) => auth,
        Ok(adam_channel::http::Outcome::Response(response)) => {
            return match oauth {
                Some(oauth) => add_resource_challenge(response, &request, oauth),
                None => response,
            };
        }
        Err(error) => {
            return ChannelResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                &serde_json::json!({ "error": error.to_string() }),
            );
        }
    };
    let principals = match crate::forwarded_principal::resolve_mcp_request_principals(
        &request,
        &auth,
        trusted_forwarders,
    )
    .await
    {
        Ok(principals) => principals,
        Err(response) => return *response,
    };
    let Some(respond_with_agent_info) = args.extensions.get::<AgentInfoRouteResponse>() else {
        return ChannelResponse::json(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({ "error": "MCP requires agent route context." }),
        );
    };
    let agent_info_response = match respond_with_agent_info.respond().await {
        Ok(response) => response,
        Err(error) => {
            return ChannelResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                &serde_json::json!({ "error": error.to_string() }),
            );
        }
    };
    if agent_info_response.status != StatusCode::OK {
        return agent_info_response;
    }

    let mut tools = if publish_agent {
        let (Some(create_session), Some(runs)) = (
            args.extensions.get_arc::<RouteSessionCreator>(),
            args.extensions.get::<RouteInvocationRuns>(),
        ) else {
            return ChannelResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                &serde_json::json!({"error":"MCP requires agent route context."}),
            );
        };
        let execution =
            WorkflowAgentInvocationExecution::new(WorkflowAgentInvocationExecutionInput {
                create_session,
                from: args.from.clone(),
                runs: runs.0.clone(),
            });
        let public_access = auth.authenticator == "none" && auth.principal_type == "anonymous";
        invocation_server_tools(&execution, agent_description, public_access)
    } else {
        Vec::new()
    };
    if publish_tools {
        let Some(service) = args
            .extensions
            .get::<adam_channel::invoke_tool::RouteAuthoredTools>()
            .cloned()
        else {
            return ChannelResponse::json(
                StatusCode::INTERNAL_SERVER_ERROR,
                &serde_json::json!({"error":"MCP requires authored tool route context."}),
            );
        };
        let descriptions = match service.describe().await {
            Ok(descriptions) => descriptions,
            Err(error) => {
                let error_id = uuid::Uuid::new_v4().to_string();
                tracing::error!(%error,error_id,"MCP authored tool description failed");
                return ChannelResponse::json(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &serde_json::json!({"error":"MCP could not describe authored tools.","errorId":error_id}),
                );
            }
        };
        let reserved = tools
            .iter()
            .chain(additional_tools.iter())
            .map(|tool| tool.name().to_string())
            .collect();
        tools.extend(crate::published_tools::create_published_tools(
            service,
            descriptions,
            principals,
            &reserved,
        ));
    }
    tools.extend(additional_tools);
    let server = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        name: agent_name.to_string(),
        version: server_version.to_string(),
        instructions: publish_agent.then(|| MCP_SERVER_INSTRUCTIONS.to_string()),
        tools,
        authenticate: Arc::new(move |_request| {
            let auth = auth.clone();
            Box::pin(async move { adam_channel::http::Outcome::Value(Some(auth)) })
        }),
    });
    match server {
        Ok(server) => match ui_resource {
            Some(resource) => server.with_ui_resource(resource).handle(request).await,
            None => server.handle(request).await,
        },
        Err(error) => ChannelResponse::json(
            StatusCode::INTERNAL_SERVER_ERROR,
            &serde_json::json!({ "error": error.to_string() }),
        ),
    }
}

fn protected_resource_metadata_routes(
    options: OAuthResourceOptions,
    resource_path: String,
) -> Vec<RouteDefinition> {
    let metadata_path = protected_resource_metadata_path(&options, &resource_path);
    let options_for_get = options.clone();
    let resource_path_for_get = resource_path.clone();
    let options_for_head = options.clone();
    let resource_path_for_head = resource_path.clone();
    vec![
        get(metadata_path.clone(), move |request, _args| {
            let options = options_for_get.clone();
            let resource_path = resource_path_for_get.clone();
            async move {
                Ok(protected_resource_metadata_response(
                    &request,
                    &options,
                    &resource_path,
                    false,
                ))
            }
        }),
        head(metadata_path.clone(), move |request, _args| {
            let options = options_for_head.clone();
            let resource_path = resource_path_for_head.clone();
            async move {
                Ok(protected_resource_metadata_response(
                    &request,
                    &options,
                    &resource_path,
                    true,
                ))
            }
        }),
        options_route(metadata_path, |request, _args| async move {
            Ok(protected_resource_metadata_options_response(&request))
        }),
    ]
}

fn protected_resource_metadata_path(options: &OAuthResourceOptions, resource_path: &str) -> String {
    if let Some(metadata_path) = &options.metadata_path {
        return metadata_path.clone();
    }
    let path = match &options.resource {
        Some(resource) => url::Url::parse(resource)
            .map(|url| url.path().to_string())
            .unwrap_or_else(|_| resource_path.to_string()),
        None => resource_path.to_string(),
    };
    if path == "/" {
        "/.well-known/oauth-protected-resource".to_string()
    } else {
        format!("/.well-known/oauth-protected-resource{path}")
    }
}

fn protected_resource_metadata_response(
    request: &ChannelRequest,
    options: &OAuthResourceOptions,
    resource_path: &str,
    head: bool,
) -> ChannelResponse {
    if let Some(failure) = validate_mcp_metadata_request(request) {
        return failure;
    }
    let resource = options.resource.clone().unwrap_or_else(|| {
        request
            .url
            .join(resource_path)
            .map(|url| url.to_string())
            .unwrap_or_else(|_| resource_path.to_string())
    });
    let authorization_servers = &options.authorization_servers;
    let metadata = create_mcp_protected_resource_metadata(McpProtectedResourceMetadataOptions {
        authorization_servers,
        resource: &resource,
        scopes_supported: options.scopes.as_deref(),
    });
    let mut response = ChannelResponse::json(StatusCode::OK, &metadata)
        .with_header("access-control-allow-origin", "*")
        .with_header("cache-control", "no-store");
    if head {
        // `new Response(null, { headers: response.headers })`: every header, including the
        // JSON content type, without the body.
        response.body = adam_channel::http::ResponseBody::Bytes(Default::default());
    }
    response
}

fn protected_resource_metadata_options_response(request: &ChannelRequest) -> ChannelResponse {
    if let Some(failure) = validate_mcp_metadata_request(request) {
        return failure;
    }
    let mut response = ChannelResponse::new(StatusCode::NO_CONTENT)
        .with_header("access-control-allow-methods", "GET, HEAD, OPTIONS")
        .with_header("access-control-allow-origin", "*")
        .with_header("cache-control", "no-store");
    if let Some(requested_headers) = request.header("access-control-request-headers") {
        response = response
            .with_header("access-control-allow-headers", requested_headers)
            .with_header("vary", "Access-Control-Request-Headers");
    }
    response
}

/// Augments a 401/403 auth failure with the RFC 9728 `resource_metadata` parameter on its
/// `WWW-Authenticate` challenge (`addResourceChallenge`).
fn add_resource_challenge(
    response: ChannelResponse,
    request: &ChannelRequest,
    options: &OAuthResourceOptions,
) -> ChannelResponse {
    if response.status != StatusCode::UNAUTHORIZED && response.status != StatusCode::FORBIDDEN {
        return response;
    }
    let metadata_path = protected_resource_metadata_path(options, request.url.path());
    let public_base = options
        .resource
        .clone()
        .unwrap_or_else(|| request.url.origin().ascii_serialization());
    let metadata_url = join_url(&public_base, &metadata_path);
    // `Headers.get` joins repeated fields; the auth response carries one field per challenge.
    let existing_values: Vec<&str> = response
        .headers
        .get_all("www-authenticate")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    let existing = (!existing_values.is_empty()).then(|| existing_values.join(", "));
    let mut response = response;
    if response.status == StatusCode::UNAUTHORIZED {
        let merged = merge_mcp_bearer_challenge(
            existing.as_deref(),
            &metadata_url,
            options.scopes.as_deref(),
        );
        response.headers.remove("www-authenticate");
        response = response.with_header("www-authenticate", &merged);
        response
    } else {
        match augment_insufficient_scope_challenge(existing.as_deref(), &metadata_url) {
            Some(challenge) => {
                response.headers.remove("www-authenticate");
                response.with_header("www-authenticate", &challenge)
            }
            None => response,
        }
    }
}

fn join_url(base: &str, path: &str) -> String {
    match url::Url::parse(base) {
        Ok(base_url) => base_url
            .join(path)
            .map(|url| url.to_string())
            .unwrap_or_else(|_| format!("{base}{path}")),
        Err(_) => format!("{base}{path}"),
    }
}

struct ParsedAuthChallenge {
    scheme: String,
    value: String,
}

fn merge_mcp_bearer_challenge(
    header: Option<&str>,
    metadata_url: &str,
    scopes: Option<&[String]>,
) -> String {
    let challenges = parse_auth_challenges(header);
    let bearer = challenges
        .iter()
        .find(|challenge| {
            challenge.scheme.eq_ignore_ascii_case("bearer")
                && has_auth_parameter(&challenge.value, "error", None)
        })
        .or_else(|| {
            challenges
                .iter()
                .find(|challenge| challenge.scheme.eq_ignore_ascii_case("bearer"))
        });
    let canonical = match bearer {
        None => create_mcp_resource_challenge(metadata_url, scopes),
        Some(bearer) => augment_bearer_challenge(&bearer.value, metadata_url, scopes),
    };
    replace_bearer_challenges(&challenges, bearer, &canonical)
}

fn augment_insufficient_scope_challenge(
    header: Option<&str>,
    metadata_url: &str,
) -> Option<String> {
    let challenges = parse_auth_challenges(header);
    let bearer = challenges.iter().find(|challenge| {
        challenge.scheme.eq_ignore_ascii_case("bearer")
            && has_auth_parameter(&challenge.value, "error", Some("insufficient_scope"))
    })?;
    Some(replace_bearer_challenges(
        &challenges,
        Some(bearer),
        &augment_bearer_challenge(&bearer.value, metadata_url, None),
    ))
}

fn replace_bearer_challenges(
    challenges: &[ParsedAuthChallenge],
    selected: Option<&ParsedAuthChallenge>,
    replacement: &str,
) -> String {
    let mut result = Vec::new();
    let mut inserted = false;
    for challenge in challenges {
        if !challenge.scheme.eq_ignore_ascii_case("bearer") {
            result.push(challenge.value.clone());
            continue;
        }
        if !inserted && selected.is_some_and(|s| std::ptr::eq(s, challenge)) {
            result.push(replacement.to_string());
            inserted = true;
        }
    }
    if !inserted {
        result.push(replacement.to_string());
    }
    result.join(", ")
}

fn augment_bearer_challenge(
    challenge: &str,
    metadata_url: &str,
    scopes: Option<&[String]>,
) -> String {
    let mut result = challenge.to_string();
    if !has_auth_parameter(&result, "resource_metadata", None) {
        result = append_auth_parameter(&result, "resource_metadata", metadata_url);
    }
    if let Some(scopes) = scopes
        && !scopes.is_empty()
        && !has_auth_parameter(&result, "scope", None)
    {
        result = append_auth_parameter(&result, "scope", &scopes.join(" "));
    }
    result
}

fn append_auth_parameter(challenge: &str, name: &str, value: &str) -> String {
    let separator = if challenge.trim().eq_ignore_ascii_case("bearer") {
        " "
    } else {
        ", "
    };
    format!(
        "{challenge}{separator}{name}=\"{}\"",
        adam_channel_auth::escape_auth_challenge_parameter(value)
    )
}

type AuthParameterCacheKey = (String, Option<String>);
type AuthParameterCache = std::sync::Mutex<std::collections::HashMap<AuthParameterCacheKey, Regex>>;

fn has_auth_parameter(challenge: &str, name: &str, value: Option<&str>) -> bool {
    static PARAM_CACHE: LazyLock<AuthParameterCache> =
        LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let key = (name.to_string(), value.map(str::to_string));
    let mut cache = PARAM_CACHE.lock().unwrap();
    let pattern = cache.entry(key.clone()).or_insert_with(|| {
        let escaped_name = regex::escape(name);
        let regex = match value {
            None => format!(r"(?i)(?:^|[\s,]){escaped_name}\s*="),
            Some(value) => {
                let escaped_value = regex::escape(value);
                format!(r#"(?i)(?:^|[\s,]){escaped_name}\s*=\s*(?:"{escaped_value}"|{escaped_value})(?:$|[\s,])"#)
            }
        };
        Regex::new(&regex).expect("valid regex")
    });
    pattern.is_match(challenge)
}

fn parse_auth_challenges(header: Option<&str>) -> Vec<ParsedAuthChallenge> {
    let Some(header) = header else {
        return Vec::new();
    };
    let mut challenges: Vec<ParsedAuthChallenge> = Vec::new();
    for part in split_quoted_header_list(header) {
        if let Some(scheme) = read_challenge_scheme(&part) {
            challenges.push(ParsedAuthChallenge {
                scheme,
                value: part,
            });
            continue;
        }
        if let Some(current) = challenges.last_mut() {
            current.value.push_str(", ");
            current.value.push_str(&part);
        }
    }
    challenges
}

fn split_quoted_header_list(header: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut escaped = false;
    let mut quoted = false;
    let mut start = 0usize;
    let chars: Vec<char> = header.chars().collect();
    for (index, &character) in chars.iter().enumerate() {
        if escaped {
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if character == '"' {
            quoted = !quoted;
        } else if character == ',' && !quoted {
            let part: String = chars[start..index]
                .iter()
                .collect::<String>()
                .trim()
                .to_string();
            if !part.is_empty() {
                parts.push(part);
            }
            start = index + 1;
        }
    }
    let last: String = chars[start..].iter().collect::<String>().trim().to_string();
    if !last.is_empty() {
        parts.push(last);
    }
    parts
}

fn read_challenge_scheme(value: &str) -> Option<String> {
    static SCHEME_RE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"^([!#$%&'*+\-.^_`|~0-9A-Za-z]+)(?:\s+|$)").unwrap());
    let captures = SCHEME_RE.captures(value)?;
    let scheme = captures.get(1)?.as_str().to_string();
    let rest = value[scheme.len()..].trim_start();
    if rest.starts_with('=') {
        None
    } else {
        Some(scheme)
    }
}

/// Kept for symmetry with eve's `McpChannel` type alias.
pub type McpChannel = Channel;

#[cfg(test)]
#[path = "mcp_channel_tests.rs"]
mod eve_mcp_channel_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_path_defaults_to_the_well_known_route_when_resource_is_root() {
        let options = OAuthResourceOptions {
            metadata_path: None,
            resource: None,
            scopes: None,
            authorization_servers: vec!["https://issuer.example".to_string()],
        };
        assert_eq!(
            protected_resource_metadata_path(&options, "/"),
            "/.well-known/oauth-protected-resource"
        );
        assert_eq!(
            protected_resource_metadata_path(&options, "/eve/v1/mcp"),
            "/.well-known/oauth-protected-resource/eve/v1/mcp"
        );
    }

    #[test]
    fn metadata_path_prefers_an_explicit_override() {
        let options = OAuthResourceOptions {
            metadata_path: Some("/custom/metadata".to_string()),
            resource: None,
            scopes: None,
            authorization_servers: vec!["https://issuer.example".to_string()],
        };
        assert_eq!(
            protected_resource_metadata_path(&options, "/eve/v1/mcp"),
            "/custom/metadata"
        );
    }

    #[test]
    fn merges_a_fresh_bearer_challenge_when_none_exists() {
        let merged = merge_mcp_bearer_challenge(
            None,
            "https://example.com/.well-known/oauth-protected-resource",
            None,
        );
        assert_eq!(
            merged,
            "Bearer resource_metadata=\"https://example.com/.well-known/oauth-protected-resource\""
        );
    }

    #[test]
    fn augments_an_existing_bearer_challenge_with_resource_metadata() {
        let merged = merge_mcp_bearer_challenge(
            Some("Bearer realm=\"eve\""),
            "https://example.com/.well-known/oauth-protected-resource",
            Some(&["read".to_string()]),
        );
        assert!(merged.contains("realm=\"eve\""));
        assert!(merged.contains(
            "resource_metadata=\"https://example.com/.well-known/oauth-protected-resource\""
        ));
        assert!(merged.contains("scope=\"read\""));
    }

    #[test]
    fn preserves_non_bearer_challenges_alongside_the_merged_bearer_challenge() {
        let merged = merge_mcp_bearer_challenge(
            Some("Basic realm=\"eve\""),
            "https://example.com/.well-known/oauth-protected-resource",
            None,
        );
        assert!(merged.contains("Basic realm=\"eve\""));
        assert!(merged.contains("Bearer resource_metadata="));
    }

    #[test]
    fn augments_only_an_insufficient_scope_challenge() {
        let none = augment_insufficient_scope_challenge(
            Some("Bearer realm=\"eve\""),
            "https://example.com/.well-known/oauth-protected-resource",
        );
        assert!(none.is_none());

        let some = augment_insufficient_scope_challenge(
            Some("Bearer error=\"insufficient_scope\""),
            "https://example.com/.well-known/oauth-protected-resource",
        );
        assert!(some.unwrap().contains("resource_metadata="));
    }

    #[test]
    fn has_auth_parameter_matches_bare_and_quoted_values() {
        assert!(has_auth_parameter(
            "Bearer error=\"insufficient_scope\"",
            "error",
            None
        ));
        assert!(has_auth_parameter(
            "Bearer error=\"insufficient_scope\"",
            "error",
            Some("insufficient_scope")
        ));
        assert!(!has_auth_parameter(
            "Bearer error=\"invalid_token\"",
            "error",
            Some("insufficient_scope")
        ));
    }

    #[test]
    fn splits_a_multi_scheme_www_authenticate_header() {
        let challenges = parse_auth_challenges(Some(
            "Basic realm=\"eve\", Bearer realm=\"eve\", error=\"invalid_token\"",
        ));
        assert_eq!(challenges.len(), 2);
        assert_eq!(challenges[0].scheme, "Basic");
        assert_eq!(challenges[1].scheme, "Bearer");
        assert!(challenges[1].value.contains("error=\"invalid_token\""));
    }
}
