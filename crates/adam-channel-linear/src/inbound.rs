//! Ports eve's `public/channels/linear/inbound.ts`.

use adam_protocol::{JsonObject, JsonValue, UserContent};
use http::HeaderMap;

/// Linear Agent Session webhook actions supported by the channel. Any other string is passed
/// through unchanged (eve's `"created" | "prompted" | (string & {})`).
pub type LinearAgentSessionAction = String;

/// Verified Linear webhook delivery headers.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LinearDelivery {
    pub event: Option<String>,
    pub id: Option<String>,
}

/// Linear actor projected from webhook payload user/creator fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearUser {
    pub id: String,
    pub display_name: Option<String>,
    pub name: Option<String>,
    pub email: Option<String>,
    pub url: Option<String>,
}

/// Linear issue context attached to an Agent Session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearIssueRef {
    pub id: String,
    pub identifier: Option<String>,
    pub title: Option<String>,
    pub url: Option<String>,
}

/// Linear Agent Session snapshot carried by Agent Session webhooks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinearAgentSessionRef {
    pub app_user_id: Option<String>,
    pub comment_id: Option<String>,
    pub creator: Option<LinearUser>,
    pub creator_id: Option<String>,
    pub id: String,
    pub issue: Option<LinearIssueRef>,
    pub issue_id: Option<String>,
    pub organization_id: Option<String>,
    pub source_comment_id: Option<String>,
    pub status: Option<String>,
    pub summary: Option<String>,
    pub url: Option<String>,
}

/// Linear Agent Activity snapshot carried by `prompted` webhooks.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearAgentActivityRef {
    pub body: Option<String>,
    pub content: JsonObject,
    pub id: String,
    pub signal: Option<String>,
    pub signal_metadata: Option<JsonObject>,
    pub source_comment_id: Option<String>,
    pub user: Option<LinearUser>,
    pub user_id: Option<String>,
}

/// Parsed Linear Agent Session event consumed by [`crate::linear_channel::linear_channel`].
#[derive(Clone, Debug, PartialEq)]
pub struct LinearAgentSessionEvent {
    pub action: LinearAgentSessionAction,
    pub agent_activity: Option<LinearAgentActivityRef>,
    pub agent_session: LinearAgentSessionRef,
    pub app_user_id: Option<String>,
    pub created_at: Option<String>,
    pub delivery: LinearDelivery,
    pub guidance: Option<String>,
    pub oauth_client_id: Option<String>,
    pub organization_id: Option<String>,
    pub previous_comments: Vec<String>,
    pub prompt_context: Option<String>,
    pub raw: JsonObject,
}

/// Parsed generic Linear data webhook event.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearDataWebhookEvent {
    pub action: Option<String>,
    pub delivery: LinearDelivery,
    pub organization_id: Option<String>,
    pub raw: JsonObject,
    pub r#type: String,
}

/// Parsed Linear webhook event shape consumed by the channel.
#[derive(Clone, Debug, PartialEq)]
pub enum LinearInboundEvent {
    AgentSession(LinearAgentSessionEvent),
    Data(LinearDataWebhookEvent),
}

/// Builds the continuation token for one Linear Agent Session.
pub fn linear_continuation_token(agent_session_id: &str) -> String {
    format!("agent-session:{agent_session_id}")
}

fn non_empty_string(value: Option<&JsonValue>) -> Option<String> {
    match value.and_then(JsonValue::as_str) {
        Some(text) if !text.is_empty() => Some(text.to_string()),
        _ => None,
    }
}

fn object_of(value: &JsonValue) -> Option<&JsonObject> {
    value.as_object()
}

/// Parses a verified Linear webhook body into a normalized event, or `None` when unsupported.
pub fn parse_linear_webhook_event(
    body: &str,
    headers: &HeaderMap,
) -> Result<Option<LinearInboundEvent>, serde_json::Error> {
    let raw: JsonObject = match serde_json::from_str::<JsonValue>(body)? {
        JsonValue::Object(object) => object,
        _ => JsonObject::new(),
    };
    let delivery = LinearDelivery {
        event: headers
            .get("linear-event")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string),
        id: headers
            .get("linear-delivery")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string),
    };
    let Some(webhook_type) = non_empty_string(raw.get("type")) else {
        return Ok(None);
    };

    if webhook_type == "AgentSessionEvent" {
        let Some(agent_session) = read_agent_session(raw.get("agentSession")) else {
            return Ok(None);
        };
        return Ok(Some(LinearInboundEvent::AgentSession(
            LinearAgentSessionEvent {
                action: non_empty_string(raw.get("action"))
                    .unwrap_or_else(|| "created".to_string()),
                agent_activity: read_agent_activity(raw.get("agentActivity")),
                agent_session,
                app_user_id: non_empty_string(raw.get("appUserId")),
                created_at: non_empty_string(raw.get("createdAt")),
                delivery,
                guidance: non_empty_string(raw.get("guidance")),
                oauth_client_id: non_empty_string(raw.get("oauthClientId")),
                organization_id: non_empty_string(raw.get("organizationId")),
                previous_comments: read_previous_comments(raw.get("previousComments")),
                prompt_context: non_empty_string(raw.get("promptContext")),
                raw,
            },
        )));
    }

    Ok(Some(LinearInboundEvent::Data(LinearDataWebhookEvent {
        action: non_empty_string(raw.get("action")),
        delivery,
        organization_id: non_empty_string(raw.get("organizationId")),
        raw,
        r#type: webhook_type,
    })))
}

/// Builds the user-facing message for a Linear Agent Session event.
pub fn message_from_linear_agent_session_event(event: &LinearAgentSessionEvent) -> UserContent {
    if event.action == "prompted"
        && let Some(body) = event.agent_activity.as_ref().and_then(|a| a.body.as_ref())
        && !body.trim().is_empty()
    {
        return UserContent::text(body.clone());
    }

    if let Some(prompt) = event
        .prompt_context
        .as_ref()
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
    {
        return UserContent::text(prompt.to_string());
    }

    if let Some(summary) = event
        .agent_session
        .summary
        .as_ref()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return UserContent::text(summary.to_string());
    }

    if let Some(issue) = &event.agent_session.issue
        && let Some(title) = &issue.title
    {
        let identifier = issue
            .identifier
            .as_ref()
            .map(|identifier| format!("{identifier}: "))
            .unwrap_or_default();
        return UserContent::text(format!("{identifier}{title}"));
    }

    UserContent::text("Linear agent session started.")
}

/// Formats Linear issue/session context as an eve context block.
pub fn format_linear_context_block(event: &LinearAgentSessionEvent) -> String {
    let session = &event.agent_session;
    let issue = &session.issue;
    let app_user_id = event
        .app_user_id
        .clone()
        .or_else(|| session.app_user_id.clone());

    let mut lines = vec![
        "<linear_context>".to_string(),
        format!("action: {}", event.action),
    ];
    if let Some(app_user_id) = &app_user_id {
        lines.push(format!("app_user_id: {app_user_id}"));
    }
    lines.push(format!("agent_session_id: {}", session.id));
    lines.push(format!(
        "agent_session_url: {}",
        session.url.clone().unwrap_or_default()
    ));
    lines.push(format!(
        "organization_id: {}",
        event
            .organization_id
            .clone()
            .or_else(|| session.organization_id.clone())
            .unwrap_or_default()
    ));
    lines.push(format!(
        "issue_id: {}",
        session
            .issue_id
            .clone()
            .or_else(|| issue.as_ref().map(|issue| issue.id.clone()))
            .unwrap_or_default()
    ));
    lines.push(format!(
        "issue_identifier: {}",
        issue
            .as_ref()
            .and_then(|issue| issue.identifier.clone())
            .unwrap_or_default()
    ));
    lines.push(format!(
        "issue_title: {}",
        issue
            .as_ref()
            .and_then(|issue| issue.title.clone())
            .unwrap_or_default()
    ));
    lines.push(format!(
        "issue_url: {}",
        issue
            .as_ref()
            .and_then(|issue| issue.url.clone())
            .unwrap_or_default()
    ));
    lines.push(format!(
        "comment_id: {}",
        session.comment_id.clone().unwrap_or_default()
    ));
    lines.push(format!(
        "source_comment_id: {}",
        session.source_comment_id.clone().unwrap_or_default()
    ));
    lines.push("response_medium: linear_agent_activity".to_string());
    lines.push("</linear_context>".to_string());
    lines.join("\n")
}

fn read_agent_session(value: Option<&JsonValue>) -> Option<LinearAgentSessionRef> {
    let object = value?.as_object()?;
    let id = object.get("id")?.as_str()?.to_string();
    Some(LinearAgentSessionRef {
        app_user_id: non_empty_string(object.get("appUserId")),
        comment_id: nullable_string(object.get("commentId")),
        creator: read_user(object.get("creator")),
        creator_id: nullable_string(object.get("creatorId")),
        id,
        issue: read_issue(object.get("issue")),
        issue_id: nullable_string(object.get("issueId")),
        organization_id: non_empty_string(object.get("organizationId")),
        source_comment_id: nullable_string(object.get("sourceCommentId")),
        status: non_empty_string(object.get("status")),
        summary: nullable_string(object.get("summary")),
        url: nullable_string(object.get("url")),
    })
}

/// Reads a `string | null` field, treating an absent key the same as `null` (`None`).
fn nullable_string(value: Option<&JsonValue>) -> Option<String> {
    value.and_then(JsonValue::as_str).map(str::to_string)
}

fn read_agent_activity(value: Option<&JsonValue>) -> Option<LinearAgentActivityRef> {
    let object = value?.as_object()?;
    let id = object.get("id")?.as_str()?.to_string();
    let content = object_of(object.get("content")?)
        .cloned()
        .unwrap_or_default();
    Some(LinearAgentActivityRef {
        body: read_activity_body(object.get("content")),
        content,
        id,
        signal: nullable_string(object.get("signal")),
        signal_metadata: object
            .get("signalMetadata")
            .and_then(JsonValue::as_object)
            .cloned(),
        source_comment_id: nullable_string(object.get("sourceCommentId")),
        user: read_user(object.get("user")),
        user_id: nullable_string(object.get("userId")),
    })
}

fn read_activity_body(content: Option<&JsonValue>) -> Option<String> {
    non_empty_string(content?.as_object()?.get("body"))
}

fn read_issue(value: Option<&JsonValue>) -> Option<LinearIssueRef> {
    let object = value?.as_object()?;
    let id = object.get("id")?.as_str()?.to_string();
    Some(LinearIssueRef {
        id,
        identifier: non_empty_string(object.get("identifier")),
        title: non_empty_string(object.get("title")),
        url: non_empty_string(object.get("url")),
    })
}

fn read_user(value: Option<&JsonValue>) -> Option<LinearUser> {
    let object = value?.as_object()?;
    let id = object.get("id")?.as_str()?.to_string();
    Some(LinearUser {
        id,
        display_name: non_empty_string(object.get("displayName")),
        name: non_empty_string(object.get("name")),
        email: non_empty_string(object.get("email")),
        url: non_empty_string(object.get("url")),
    })
}

fn read_previous_comments(value: Option<&JsonValue>) -> Vec<String> {
    let Some(array) = value.and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    array
        .iter()
        .filter_map(|entry| match entry {
            JsonValue::String(text) => Some(text.clone()),
            JsonValue::Object(object) => object
                .get("body")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            _ => None,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("linear-event", "AgentSessionEvent".parse().unwrap());
        headers.insert("linear-delivery", "delivery_1".parse().unwrap());
        headers
    }

    #[test]
    fn parses_agent_session_events() {
        let body = serde_json::json!({
            "type": "AgentSessionEvent",
            "action": "created",
            "appUserId": "app_user_1",
            "organizationId": "org_1",
            "promptContext": "Please handle this issue.",
            "agentSession": {
                "id": "agent_session_1",
                "creator": { "id": "user_1", "displayName": "Ada Lovelace" },
                "issue": {
                    "id": "issue_1",
                    "identifier": "EVE-123",
                    "title": "Implement Linear channel",
                    "url": "https://linear.app/acme/issue/EVE-123",
                },
                "issueId": "issue_1",
                "organizationId": "org_1",
                "url": "https://linear.app/acme/agent-session/agent_session_1",
            },
        })
        .to_string();

        let event = parse_linear_webhook_event(&body, &headers())
            .unwrap()
            .unwrap();
        let LinearInboundEvent::AgentSession(event) = event else {
            panic!("expected an agent session event");
        };
        assert_eq!(event.action, "created");
        assert_eq!(event.agent_session.id, "agent_session_1");
        assert_eq!(event.delivery.id.as_deref(), Some("delivery_1"));
        assert_eq!(
            message_from_linear_agent_session_event(&event),
            UserContent::text("Please handle this issue.")
        );
        let block = format_linear_context_block(&event);
        assert!(block.contains("<linear_context>"));
        assert!(block.contains("app_user_id: app_user_1"));
        assert!(block.contains("issue_identifier: EVE-123"));
    }

    #[test]
    fn prompted_events_use_the_activity_body() {
        let body = serde_json::json!({
            "type": "AgentSessionEvent",
            "action": "prompted",
            "agentSession": { "id": "agent_session_1" },
            "agentActivity": {
                "id": "activity_prompt",
                "content": { "body": "approve", "type": "prompt" },
                "user": { "id": "user_1" },
                "userId": "user_1",
            },
        })
        .to_string();
        let LinearInboundEvent::AgentSession(event) = parse_linear_webhook_event(&body, &headers())
            .unwrap()
            .unwrap()
        else {
            panic!("expected an agent session event");
        };
        assert_eq!(
            message_from_linear_agent_session_event(&event),
            UserContent::text("approve")
        );
    }

    #[test]
    fn falls_back_to_data_events_for_other_webhook_types() {
        let body = serde_json::json!({ "type": "Issue", "action": "create" }).to_string();
        let event = parse_linear_webhook_event(&body, &headers())
            .unwrap()
            .unwrap();
        assert!(matches!(event, LinearInboundEvent::Data(_)));
    }

    #[test]
    fn returns_none_when_type_is_missing() {
        let body = serde_json::json!({ "action": "create" }).to_string();
        assert!(
            parse_linear_webhook_event(&body, &headers())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn returns_none_when_agent_session_event_has_no_session() {
        let body = serde_json::json!({ "type": "AgentSessionEvent" }).to_string();
        assert!(
            parse_linear_webhook_event(&body, &headers())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn linear_continuation_token_is_namespaced() {
        assert_eq!(
            linear_continuation_token("agent_session_1"),
            "agent-session:agent_session_1"
        );
    }
}
