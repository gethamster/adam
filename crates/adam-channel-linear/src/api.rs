//! Ports eve's `public/channels/linear/api.ts`.
//!
//! GraphQL query/mutation documents are copied verbatim from eve so Linear sees byte-identical
//! requests. Response parsing mirrors eve's permissive `isObject` guard style over untrusted
//! upstream JSON rather than trusting a generated schema.

use adam_protocol::{JsonObject, JsonValue};
use serde::{Deserialize, Serialize};

use crate::BoxError;
use crate::auth::{LinearChannelCredentials, resolve_linear_access_token};

/// Default Linear GraphQL endpoint.
pub const LINEAR_GRAPHQL_URL: &str = "https://api.linear.app/graphql";

/// Shared Agent Session selection for the create-on-issue and create-on-comment mutations.
const AGENT_SESSION_FIELDS: &str = "
  fragment AgentSessionFields on AgentSession {
    id
    appUser { id }
    comment { id }
    creator { id }
    issue { id identifier title url }
    sourceComment { id }
    status
    url
  }
";

const AGENT_ACTIVITY_CREATE_MUTATION: &str = "
      mutation AgentActivityCreate($input: AgentActivityCreateInput!) {
        agentActivityCreate(input: $input) {
          success
          agentActivity { id }
        }
      }
    ";

const AGENT_SESSION_UPDATE_MUTATION: &str = "
      mutation AgentSessionUpdate($id: String!, $input: AgentSessionUpdateInput!) {
        agentSessionUpdate(id: $id, input: $input) {
          success
        }
      }
    ";

const AGENT_SESSION_CREATE_ON_ISSUE_MUTATION_BODY: &str = "
      mutation AgentSessionCreateOnIssue($input: AgentSessionCreateOnIssue!) {
        agentSessionCreateOnIssue(input: $input) {
          success
          agentSession {
            ...AgentSessionFields
          }
        }
      }
      ";

const AGENT_SESSION_CREATE_ON_COMMENT_MUTATION_BODY: &str = "
      mutation AgentSessionCreateOnComment($input: AgentSessionCreateOnComment!) {
        agentSessionCreateOnComment(input: $input) {
          success
          agentSession {
            ...AgentSessionFields
          }
        }
      }
      ";

const AGENT_SESSION_ACTIVITIES_QUERY: &str = "
      query AgentSessionActivities($id: String!, $last: Int!) {
        agentSession(id: $id) {
          activities(last: $last) {
            nodes {
              id
              signal
              signalMetadata
              updatedAt
              content {
                __typename
                ... on AgentActivityElicitationContent { body type }
                ... on AgentActivityPromptContent { body type }
                ... on AgentActivityResponseContent { body type }
                ... on AgentActivityThoughtContent { body type }
                ... on AgentActivityErrorContent { body type }
              }
            }
          }
        }
      }
    ";

/// Transport options for Linear GraphQL calls.
#[derive(Clone, Default)]
pub struct LinearApiOptions {
    /// Defaults to `https://api.linear.app/graphql`.
    pub api_base_url: Option<String>,
    /// Test/transport override. Defaults to a fresh [`reqwest::Client`].
    pub client: Option<reqwest::Client>,
}

/// A `select`-driven Agent Activity signal, or `auth` / `continue` / `stop`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LinearAgentActivitySignal {
    Auth,
    Continue,
    Select,
    Stop,
}

/// Body of one Agent Activity, discriminated by `type`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum LinearAgentActivityContent {
    Elicitation {
        body: String,
    },
    Error {
        body: String,
    },
    Response {
        body: String,
    },
    Thought {
        body: String,
    },
    Action {
        action: String,
        parameter: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        result: Option<String>,
    },
}

/// Input for [`create_linear_agent_activity`].
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearAgentActivityCreateInput {
    pub agent_session_id: String,
    pub content: LinearAgentActivityContent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<LinearAgentActivitySignal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_metadata: Option<JsonObject>,
}

/// Result of [`create_linear_agent_activity`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearAgentActivityCreateResult {
    pub id: String,
    pub success: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearExternalUrl {
    pub label: String,
    pub url: String,
}

/// Input for [`update_linear_agent_session`].
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearAgentSessionUpdateInput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_external_urls: Option<Vec<LinearExternalUrl>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_link: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_urls: Option<Vec<LinearExternalUrl>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removed_external_urls: Option<Vec<String>>,
}

/// The issue an Agent Session is attached to, as returned by the API.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearAgentSessionIssueRef {
    pub id: String,
    pub identifier: Option<String>,
    pub title: Option<String>,
    pub url: Option<String>,
}

/// A Linear Agent Session, normalized from a GraphQL response.
///
/// eve's TypeScript shape distinguishes an omitted relation field (`undefined`, the field was not
/// selected) from an explicitly null one (`null`, the relation genuinely has no value); adam's
/// GraphQL selections always request these relations, so both collapse to `None` here — every
/// downstream consumer (`stateFromAgentSession` in `linear_channel.rs`) already coalesces them
/// identically with `?? null`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearAgentSessionRecord {
    pub id: String,
    pub app_user_id: Option<String>,
    pub comment_id: Option<String>,
    pub creator_id: Option<String>,
    pub issue: Option<LinearAgentSessionIssueRef>,
    pub issue_id: Option<String>,
    pub source_comment_id: Option<String>,
    pub status: Option<String>,
    pub url: Option<String>,
}

/// Content of one Agent Activity, normalized from a GraphQL response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LinearAgentActivityRecordContent {
    pub body: Option<String>,
    /// eve's `content.type` (renamed to avoid clashing with the Rust keyword).
    pub content_type: Option<String>,
    pub typename: Option<String>,
}

/// One Agent Activity, normalized from a GraphQL response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearAgentActivityRecord {
    pub content: LinearAgentActivityRecordContent,
    pub id: String,
    pub signal: Option<String>,
    pub signal_metadata: Option<JsonObject>,
    pub updated_at: Option<String>,
}

/// Raised when a Linear GraphQL call fails transport-, HTTP-, or GraphQL-error-wise.
#[derive(Debug, thiserror::Error)]
#[error("Linear GraphQL {query_name} failed with HTTP {status}.")]
pub struct LinearApiError {
    pub body: JsonValue,
    pub query_name: String,
    pub status: u16,
}

fn malformed_response(query_name: &str) -> BoxError {
    format!("linearChannel: Linear GraphQL {query_name} response was malformed.").into()
}

/// Issues one Linear GraphQL call and returns its `data` object.
pub async fn call_linear_graphql(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    query: &str,
    query_name: &str,
    variables: JsonObject,
) -> Result<JsonObject, BoxError> {
    let env = crate::auth::credentials_env(credentials);
    let token = resolve_linear_access_token(
        credentials.and_then(|c| c.access_token.as_ref()),
        env.as_ref(),
    )
    .await?;
    let base_url = api
        .and_then(|options| options.api_base_url.clone())
        .unwrap_or_else(|| LINEAR_GRAPHQL_URL.to_string());
    let client = api
        .and_then(|options| options.client.clone())
        .unwrap_or_default();

    let response = client
        .post(&base_url)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json; charset=utf-8")
        .json(&serde_json::json!({ "query": query, "variables": JsonValue::Object(variables) }))
        .send()
        .await
        .map_err(|error| -> BoxError { Box::new(error) })?;

    let status = response.status().as_u16();
    let text = response
        .text()
        .await
        .map_err(|error| -> BoxError { Box::new(error) })?;
    let body: JsonValue = if text.is_empty() {
        JsonValue::Null
    } else {
        serde_json::from_str(&text).unwrap_or(JsonValue::String(text))
    };

    let has_graphql_errors = body
        .get("errors")
        .and_then(JsonValue::as_array)
        .is_some_and(|errors| !errors.is_empty());
    let is_ok = (200..300).contains(&status);
    if !is_ok || has_graphql_errors {
        return Err(Box::new(LinearApiError {
            body,
            query_name: query_name.to_string(),
            status,
        }));
    }

    match body.get("data").and_then(JsonValue::as_object) {
        Some(data) => Ok(data.clone()),
        None => Err(Box::new(LinearApiError {
            body,
            query_name: query_name.to_string(),
            status,
        })),
    }
}

fn variables_with_input<T: Serialize>(input: &T) -> Result<JsonObject, BoxError> {
    let mut variables = JsonObject::new();
    variables.insert("input".to_string(), serde_json::to_value(input)?);
    Ok(variables)
}

/// Presence-preserving acknowledgement for the default prompt sender. Missing fields do not
/// prove that the mutation failed or that retrying it is safe.
pub(crate) struct LinearActivityAcknowledgement {
    pub id: Option<String>,
    pub success: Option<bool>,
}

pub(crate) async fn create_linear_agent_activity_acknowledgement(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    activity: &LinearAgentActivityCreateInput,
) -> Result<LinearActivityAcknowledgement, BoxError> {
    let variables = variables_with_input(activity)?;
    let data = call_linear_graphql(
        api,
        credentials,
        AGENT_ACTIVITY_CREATE_MUTATION,
        "AgentActivityCreate",
        variables,
    )
    .await?;
    let payload = data.get("agentActivityCreate");
    Ok(LinearActivityAcknowledgement {
        id: payload
            .and_then(|p| p.get("agentActivity"))
            .and_then(|a| a.get("id"))
            .and_then(JsonValue::as_str)
            .map(str::to_owned),
        success: payload
            .and_then(|p| p.get("success"))
            .and_then(JsonValue::as_bool),
    })
}

/// Emits one semantic Agent Activity into a Linear Agent Session.
pub async fn create_linear_agent_activity(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    activity: &LinearAgentActivityCreateInput,
) -> Result<LinearAgentActivityCreateResult, BoxError> {
    let result = create_linear_agent_activity_acknowledgement(api, credentials, activity).await?;
    Ok(LinearAgentActivityCreateResult {
        id: result.id.unwrap_or_default(),
        success: result.success.unwrap_or(false),
    })
}

/// Updates mutable Agent Session fields such as external URLs and plan.
pub async fn update_linear_agent_session(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    id: &str,
    update: &LinearAgentSessionUpdateInput,
) -> Result<bool, BoxError> {
    let mut variables = JsonObject::new();
    variables.insert("id".to_string(), JsonValue::String(id.to_string()));
    variables.insert("input".to_string(), serde_json::to_value(update)?);
    let data = call_linear_graphql(
        api,
        credentials,
        AGENT_SESSION_UPDATE_MUTATION,
        "AgentSessionUpdate",
        variables,
    )
    .await?;
    Ok(data
        .get("agentSessionUpdate")
        .and_then(|payload| payload.get("success"))
        .and_then(JsonValue::as_bool)
        .unwrap_or(false))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateOnIssueInput<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    external_link: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_urls: Option<&'a [LinearExternalUrl]>,
    issue_id: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateOnCommentInput<'a> {
    comment_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_link: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    external_urls: Option<&'a [LinearExternalUrl]>,
}

/// Creates a proactive Agent Session attached to a Linear issue.
pub async fn create_linear_agent_session_on_issue(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    issue_id: &str,
    external_link: Option<&str>,
    external_urls: Option<&[LinearExternalUrl]>,
) -> Result<LinearAgentSessionRecord, BoxError> {
    let query = format!("{AGENT_SESSION_CREATE_ON_ISSUE_MUTATION_BODY}{AGENT_SESSION_FIELDS}");
    let variables = variables_with_input(&CreateOnIssueInput {
        external_link,
        external_urls,
        issue_id,
    })?;
    let data = call_linear_graphql(
        api,
        credentials,
        &query,
        "AgentSessionCreateOnIssue",
        variables,
    )
    .await?;
    let session = data
        .get("agentSessionCreateOnIssue")
        .and_then(|payload| payload.get("agentSession"));
    normalize_agent_session_record(session, "AgentSessionCreateOnIssue")
}

/// Creates a proactive Agent Session attached to a Linear root comment.
pub async fn create_linear_agent_session_on_comment(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    comment_id: &str,
    external_link: Option<&str>,
    external_urls: Option<&[LinearExternalUrl]>,
) -> Result<LinearAgentSessionRecord, BoxError> {
    let query = format!("{AGENT_SESSION_CREATE_ON_COMMENT_MUTATION_BODY}{AGENT_SESSION_FIELDS}");
    let variables = variables_with_input(&CreateOnCommentInput {
        comment_id,
        external_link,
        external_urls,
    })?;
    let data = call_linear_graphql(
        api,
        credentials,
        &query,
        "AgentSessionCreateOnComment",
        variables,
    )
    .await?;
    let session = data
        .get("agentSessionCreateOnComment")
        .and_then(|payload| payload.get("agentSession"));
    normalize_agent_session_record(session, "AgentSessionCreateOnComment")
}

/// Reads recent Agent Activities for reconstructing Linear-native HITL replies.
pub async fn list_linear_agent_session_activities(
    api: Option<&LinearApiOptions>,
    credentials: Option<&LinearChannelCredentials>,
    agent_session_id: &str,
    last: Option<u32>,
) -> Result<Vec<LinearAgentActivityRecord>, BoxError> {
    let mut variables = JsonObject::new();
    variables.insert(
        "id".to_string(),
        JsonValue::String(agent_session_id.to_string()),
    );
    variables.insert("last".to_string(), JsonValue::from(last.unwrap_or(20)));
    let data = call_linear_graphql(
        api,
        credentials,
        AGENT_SESSION_ACTIVITIES_QUERY,
        "AgentSessionActivities",
        variables,
    )
    .await?;

    let nodes = data
        .get("agentSession")
        .and_then(|session| session.get("activities"))
        .and_then(|activities| activities.get("nodes"))
        .and_then(JsonValue::as_array);
    Ok(nodes
        .map(|nodes| {
            nodes
                .iter()
                .filter_map(normalize_agent_activity_record)
                .collect()
        })
        .unwrap_or_default())
}

fn relation_id(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_object)
        .and_then(|object| object.get("id"))
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn normalize_issue(value: Option<&JsonValue>) -> Option<LinearAgentSessionIssueRef> {
    let object = value?.as_object()?;
    let id = object.get("id")?.as_str()?.to_string();
    Some(LinearAgentSessionIssueRef {
        id,
        identifier: object
            .get("identifier")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        title: object
            .get("title")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        url: object
            .get("url")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn normalize_agent_session_record(
    value: Option<&JsonValue>,
    query_name: &str,
) -> Result<LinearAgentSessionRecord, BoxError> {
    let object = value
        .and_then(JsonValue::as_object)
        .ok_or_else(|| malformed_response(query_name))?;
    let id = object
        .get("id")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| malformed_response(query_name))?
        .to_string();
    Ok(LinearAgentSessionRecord {
        id,
        app_user_id: relation_id(object.get("appUser")),
        comment_id: relation_id(object.get("comment")),
        creator_id: relation_id(object.get("creator")),
        issue: normalize_issue(object.get("issue")),
        issue_id: relation_id(object.get("issue")),
        source_comment_id: relation_id(object.get("sourceComment")),
        status: object
            .get("status")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        url: object
            .get("url")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

fn normalize_agent_activity_record(value: &JsonValue) -> Option<LinearAgentActivityRecord> {
    let object = value.as_object()?;
    let id = object.get("id")?.as_str()?.to_string();
    let content_object = object.get("content")?.as_object()?;
    let content = LinearAgentActivityRecordContent {
        body: content_object
            .get("body")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        content_type: content_object
            .get("type")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        typename: content_object
            .get("__typename")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    };
    Some(LinearAgentActivityRecord {
        content,
        id,
        signal: object
            .get("signal")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
        signal_metadata: object
            .get("signalMetadata")
            .and_then(JsonValue::as_object)
            .cloned(),
        updated_at: object
            .get("updatedAt")
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn credentials() -> LinearChannelCredentials {
        LinearChannelCredentials {
            access_token: Some("linear-token".into()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn create_linear_agent_activity_posts_the_exact_mutation() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/"))
            .and(header("authorization", "Bearer linear-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": {
                    "agentActivityCreate": {
                        "success": true,
                        "agentActivity": { "id": "activity_1" },
                    }
                }
            })))
            .mount(&server)
            .await;

        let api = LinearApiOptions {
            api_base_url: Some(server.uri()),
            client: None,
        };
        let activity = LinearAgentActivityCreateInput {
            agent_session_id: "agent_session_1".to_string(),
            content: LinearAgentActivityContent::Response {
                body: "Final answer".to_string(),
            },
            ephemeral: None,
            signal: None,
            signal_metadata: None,
        };
        let result = create_linear_agent_activity(Some(&api), Some(&credentials()), &activity)
            .await
            .unwrap();
        assert_eq!(result.id, "activity_1");
        assert!(result.success);

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: serde_json::Value = requests[0].body_json().unwrap();
        assert!(
            body["query"]
                .as_str()
                .unwrap()
                .contains("mutation AgentActivityCreate")
        );
        assert_eq!(
            body["variables"]["input"],
            serde_json::json!({
                "agentSessionId": "agent_session_1",
                "content": { "type": "response", "body": "Final answer" },
            })
        );
    }

    #[tokio::test]
    async fn create_linear_agent_session_on_issue_parses_the_fragment_response() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": {
                    "agentSessionCreateOnIssue": {
                        "success": true,
                        "agentSession": {
                            "id": "agent_session_2",
                            "issue": { "id": "issue_1", "identifier": "EVE-123", "title": "Linear work" },
                            "url": "https://linear.app/acme/agent-session/agent_session_2",
                        }
                    }
                }
            })))
            .mount(&server)
            .await;

        let api = LinearApiOptions {
            api_base_url: Some(server.uri()),
            client: None,
        };
        let record = create_linear_agent_session_on_issue(
            Some(&api),
            Some(&credentials()),
            "issue_1",
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(record.id, "agent_session_2");
        assert_eq!(record.issue_id.as_deref(), Some("issue_1"));
        assert_eq!(
            record.issue.as_ref().unwrap().identifier.as_deref(),
            Some("EVE-123")
        );

        let requests = server.received_requests().await.unwrap();
        let body: serde_json::Value = requests[0].body_json().unwrap();
        assert_eq!(
            body["variables"]["input"],
            serde_json::json!({ "issueId": "issue_1" })
        );
        assert!(
            body["query"]
                .as_str()
                .unwrap()
                .contains("fragment AgentSessionFields on AgentSession")
        );
    }

    #[tokio::test]
    async fn call_linear_graphql_surfaces_graphql_errors() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "errors": [{ "message": "not found" }]
            })))
            .mount(&server)
            .await;

        let api = LinearApiOptions {
            api_base_url: Some(server.uri()),
            client: None,
        };
        let error = call_linear_graphql(
            Some(&api),
            Some(&credentials()),
            "query { viewer { id } }",
            "Viewer",
            JsonObject::new(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("Viewer"));
    }

    #[tokio::test]
    async fn list_linear_agent_session_activities_normalizes_nodes() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "data": {
                    "agentSession": {
                        "activities": {
                            "nodes": [
                                {
                                    "id": "activity_1",
                                    "signal": null,
                                    "signalMetadata": null,
                                    "updatedAt": "2024-01-01T00:00:00Z",
                                    "content": { "__typename": "AgentActivityResponseContent", "body": "hi", "type": "response" }
                                }
                            ]
                        }
                    }
                }
            })))
            .mount(&server)
            .await;

        let api = LinearApiOptions {
            api_base_url: Some(server.uri()),
            client: None,
        };
        let activities = list_linear_agent_session_activities(
            Some(&api),
            Some(&credentials()),
            "agent_session_1",
            None,
        )
        .await
        .unwrap();
        assert_eq!(activities.len(), 1);
        assert_eq!(activities[0].content.body.as_deref(), Some("hi"));
    }
}
