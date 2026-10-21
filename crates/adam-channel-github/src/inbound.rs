//! Ports eve's `public/channels/github/inbound.ts`.

use http::HeaderMap;
use serde_json::Map as JsonObject;
use serde_json::Value as JsonValue;

use crate::BoxError;
use crate::inbound_types::*;

/// Builds the channel-local continuation token for a GitHub conversation.
pub struct GitHubContinuationTokenInput {
    pub conversation_kind: GitHubConversationKind,
    pub issue_number: Option<i64>,
    pub pull_request_number: Option<i64>,
    pub repository_id: i64,
    pub review_thread_root_comment_id: Option<i64>,
}

pub fn github_continuation_token(input: GitHubContinuationTokenInput) -> Result<String, BoxError> {
    match input.conversation_kind {
        GitHubConversationKind::Issue => Ok(format!(
            "repo:{}:issue:{}",
            input.repository_id,
            required_number(input.issue_number, "issueNumber")?
        )),
        GitHubConversationKind::PullRequest => Ok(format!(
            "repo:{}:pull:{}",
            input.repository_id,
            required_number(input.pull_request_number, "pullRequestNumber")?
        )),
        GitHubConversationKind::ReviewThread => Ok(format!(
            "repo:{}:pull:{}:review-comment:{}",
            input.repository_id,
            required_number(input.pull_request_number, "pullRequestNumber")?,
            required_number(
                input.review_thread_root_comment_id,
                "reviewThreadRootCommentId"
            )?
        )),
    }
}

/// Returns true when a comment `@mentions` the bot and should wake the channel.
pub fn should_dispatch_github_comment(
    body: &str,
    author: Option<&GitHubUser>,
    bot_name: Option<&str>,
) -> bool {
    if is_ignored_github_comment(body, author, bot_name) {
        return false;
    }
    extract_github_comment_trigger(body, bot_name).is_some()
}

/// Extracts and strips the bot `@mention` from a comment body.
pub fn extract_github_comment_trigger(
    body: &str,
    bot_name: Option<&str>,
) -> Option<GitHubCommentTrigger> {
    let bot_name = bot_name.map(str::trim).filter(|name| !name.is_empty())?;
    let needle: Vec<char> = std::iter::once('@').chain(bot_name.chars()).collect();
    let body_chars: Vec<(usize, char)> = body.char_indices().collect();
    let needle_len = needle.len();
    if body_chars.len() < needle_len {
        return None;
    }
    for start_idx in 0..=(body_chars.len() - needle_len) {
        let matches =
            (0..needle_len).all(|i| chars_eq_ignore_case(body_chars[start_idx + i].1, needle[i]));
        if !matches {
            continue;
        }
        let match_start_byte = body_chars[start_idx].0;
        let end_idx = start_idx + needle_len;
        let match_end_byte = body_chars
            .get(end_idx)
            .map(|(byte, _)| *byte)
            .unwrap_or(body.len());
        let boundary_ok = match body_chars.get(end_idx) {
            None => true,
            Some((_, c)) => !(c.is_ascii_alphanumeric() || *c == '_' || *c == '-'),
        };
        if boundary_ok {
            let message = format!("{}{}", &body[..match_start_byte], &body[match_end_byte..])
                .trim()
                .to_string();
            let token = body[match_start_byte..match_end_byte].to_string();
            return Some(GitHubCommentTrigger { message, token });
        }
    }
    None
}

fn chars_eq_ignore_case(a: char, b: char) -> bool {
    a.to_lowercase().eq(b.to_lowercase())
}

/// Input for [`parse_github_webhook_event`].
pub struct ParseGitHubWebhookEventInput<'a> {
    pub body: &'a str,
    pub content_type: Option<&'a str>,
    pub headers: &'a HeaderMap,
}

/// Parses GitHub webhook headers and body into an eve-owned event shape.
pub fn parse_github_webhook_event(
    input: ParseGitHubWebhookEventInput<'_>,
) -> Result<Option<GitHubInboundEvent>, BoxError> {
    let raw = decode_payload(input.body, input.content_type)?;
    let event_name = read_header(input.headers, "x-github-event")
        .or_else(|| infer_github_webhook_event_name(&raw).map(str::to_string));
    let Some(event_name) = event_name else {
        return Ok(None);
    };

    let repository = normalize_repository(raw.get("repository"));
    let sender = normalize_user(raw.get("sender"));
    let (Some(repository), Some(sender)) = (repository, sender) else {
        return Ok(None);
    };

    let base = GitHubInboundEventBase {
        delivery: GitHubDelivery {
            event: event_name.clone(),
            hook_id: read_header(input.headers, "x-github-hook-id")
                .or_else(|| read_github_hook_id(&raw)),
            id: read_header(input.headers, "x-github-delivery")
                .unwrap_or_else(|| infer_github_delivery_id(&event_name, &raw)),
        },
        installation_id: read_installation_id(raw.get("installation")),
        raw: raw.clone(),
        repository,
        sender,
    };

    Ok(match event_name.as_str() {
        "ping" => Some(GitHubInboundEvent::Ping(base)),
        "issue_comment" => parse_issue_comment_event(base).map(GitHubInboundEvent::IssueComment),
        "pull_request_review_comment" => parse_pull_request_review_comment_event(base)
            .map(GitHubInboundEvent::PullRequestReviewComment),
        "issues" => parse_issue_event(base).map(GitHubInboundEvent::Issues),
        "pull_request" => parse_pull_request_event(base).map(GitHubInboundEvent::PullRequest),
        "check_suite" => parse_check_suite_event(base).map(GitHubInboundEvent::CheckSuite),
        "check_run" => parse_check_run_event(base).map(GitHubInboundEvent::CheckRun),
        "workflow_run" => parse_workflow_run_event(base).map(GitHubInboundEvent::WorkflowRun),
        _ => None,
    })
}

fn infer_github_webhook_event_name(raw: &JsonObject<String, JsonValue>) -> Option<&'static str> {
    if is_object(raw.get("hook")) && raw.get("zen").and_then(JsonValue::as_str).is_some() {
        return Some("ping");
    }
    if is_object(raw.get("comment")) && is_object(raw.get("issue")) {
        return Some("issue_comment");
    }
    if is_object(raw.get("comment")) && is_object(raw.get("pull_request")) {
        return Some("pull_request_review_comment");
    }
    if is_object(raw.get("check_suite")) {
        return Some("check_suite");
    }
    if is_object(raw.get("check_run")) {
        return Some("check_run");
    }
    if is_object(raw.get("workflow_run")) {
        return Some("workflow_run");
    }
    if is_object(raw.get("issue")) {
        return Some("issues");
    }
    if is_object(raw.get("pull_request")) && !is_object(raw.get("review")) {
        return Some("pull_request");
    }
    None
}

fn infer_github_delivery_id(event_name: &str, raw: &JsonObject<String, JsonValue>) -> String {
    let id = read_object_number(raw.get("comment"), "id")
        .or_else(|| read_object_number(raw.get("issue"), "id"))
        .or_else(|| read_object_number(raw.get("issue"), "number"))
        .or_else(|| read_object_number(raw.get("pull_request"), "id"))
        .or_else(|| read_object_number(raw.get("pull_request"), "number"))
        .or_else(|| read_object_number(raw.get("check_suite"), "id"))
        .or_else(|| read_object_number(raw.get("check_run"), "id"))
        .or_else(|| read_object_number(raw.get("workflow_run"), "id"))
        .or_else(|| read_object_number(raw.get("hook"), "id"))
        .map(|value| value.to_string())
        .unwrap_or_else(|| "unknown".to_string());
    let action = read_action(raw);
    let action = if action.is_empty() {
        "unknown"
    } else {
        &action
    };
    format!("inferred:{event_name}:{id}:{action}")
}

fn read_header(headers: &HeaderMap, name: &str) -> Option<String> {
    let value = headers.get(name)?.to_str().ok()?.trim();
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

/// Renders deterministic GitHub metadata for the model-visible turn.
pub struct FormatGitHubContextBlockInput<'a> {
    pub bot_name: Option<&'a str>,
    pub comment_url: Option<&'a str>,
    pub delivery_id: &'a str,
    pub head_sha: Option<&'a str>,
    pub issue_number: Option<i64>,
    pub is_mentioned: Option<bool>,
    pub pull_request_number: Option<i64>,
    pub repository: &'a GitHubRepositoryRef,
    pub sender: &'a GitHubUser,
}

pub fn format_github_context_block(input: FormatGitHubContextBlockInput<'_>) -> String {
    let mut lines = vec!["<github_context>".to_string()];
    lines.push(format!("repository: {}", input.repository.full_name));
    lines.push(format!("repository_id: {}", input.repository.id));
    if let Some(issue_number) = input.issue_number {
        lines.push(format!("issue_number: {issue_number}"));
    }
    if let Some(pull_request_number) = input.pull_request_number {
        lines.push(format!("pull_request_number: {pull_request_number}"));
    }
    if let Some(bot_name) = input.bot_name {
        lines.push(format!("bot_name: {bot_name}"));
    }
    if let Some(is_mentioned) = input.is_mentioned {
        lines.push(format!("is_mentioned: {is_mentioned}"));
    }
    lines.push(format!("sender: {}", input.sender.login));
    lines.push(format!("sender_type: {}", input.sender.r#type));
    if let Some(comment_url) = input.comment_url {
        lines.push(format!("comment_url: {comment_url}"));
    }
    if let Some(head_sha) = input.head_sha {
        lines.push(format!("head_sha: {head_sha}"));
    }
    lines.push(format!("delivery_id: {}", input.delivery_id));
    lines.push("</github_context>".to_string());
    lines.join("\n")
}

fn parse_issue_comment_event(base: GitHubInboundEventBase) -> Option<GitHubIssueCommentEvent> {
    let issue = base.raw.get("issue").and_then(JsonValue::as_object)?;
    let raw_comment = base.raw.get("comment").and_then(JsonValue::as_object)?;
    let issue_number = issue.get("number").and_then(JsonValue::as_i64)?;

    let pull_request_number = if is_object(issue.get("pull_request")) {
        Some(issue_number)
    } else {
        None
    };
    let action = read_action(&base.raw);
    let comment = GitHubIssueComment {
        author: normalize_user(raw_comment.get("user")),
        body: read_string(raw_comment, "body"),
        html_url: read_optional_string(raw_comment, "html_url"),
        id: raw_comment
            .get("id")
            .and_then(JsonValue::as_i64)
            .unwrap_or(0),
        issue_number,
        pull_request_number,
        raw: raw_comment.clone(),
        url: read_optional_string(raw_comment, "url"),
    };
    let conversation = GitHubConversationRef {
        issue_number: Some(issue_number),
        kind: if pull_request_number.is_none() {
            GitHubConversationKind::Issue
        } else {
            GitHubConversationKind::PullRequest
        },
        pull_request_number,
    };
    Some(GitHubIssueCommentEvent {
        base,
        action,
        base_ref: None,
        base_sha: None,
        comment,
        conversation,
        default_branch: None,
        head_ref: None,
        head_sha: None,
    })
}

fn parse_pull_request_review_comment_event(
    base: GitHubInboundEventBase,
) -> Option<GitHubPullRequestReviewCommentEvent> {
    let raw_comment = base.raw.get("comment").and_then(JsonValue::as_object)?;
    let pull_request = base.raw.get("pull_request").and_then(JsonValue::as_object);
    let pull_request_number = pull_request?.get("number").and_then(JsonValue::as_i64)?;

    let id = raw_comment
        .get("id")
        .and_then(JsonValue::as_i64)
        .unwrap_or(0);
    let in_reply_to_id = raw_comment
        .get("in_reply_to_id")
        .and_then(JsonValue::as_i64);
    let comment = GitHubPullRequestReviewComment {
        author: normalize_user(raw_comment.get("user")),
        body: read_string(raw_comment, "body"),
        html_url: read_optional_string(raw_comment, "html_url"),
        id,
        in_reply_to_id,
        pull_request_number,
        raw: raw_comment.clone(),
        review_thread_root_comment_id: in_reply_to_id.unwrap_or(id),
        url: read_optional_string(raw_comment, "url"),
    };
    Some(GitHubPullRequestReviewCommentEvent {
        action: read_action(&base.raw),
        base_ref: read_pull_request_base_ref(pull_request),
        base_sha: read_pull_request_base_sha(pull_request),
        conversation: GitHubConversationRef {
            issue_number: None,
            kind: GitHubConversationKind::ReviewThread,
            pull_request_number: Some(pull_request_number),
        },
        default_branch: read_pull_request_default_branch(pull_request),
        head_ref: read_pull_request_head_ref(pull_request),
        head_sha: read_pull_request_head_sha(pull_request),
        comment,
        base,
    })
}

fn parse_issue_event(base: GitHubInboundEventBase) -> Option<GitHubIssueWebhookEvent> {
    let issue = base.raw.get("issue").and_then(JsonValue::as_object)?;
    let issue_number = issue.get("number").and_then(JsonValue::as_i64)?;
    let action = read_action(&base.raw);
    Some(GitHubIssueWebhookEvent {
        conversation: GitHubConversationRef {
            issue_number: Some(issue_number),
            kind: GitHubConversationKind::Issue,
            pull_request_number: None,
        },
        issue: GitHubIssueEvent {
            action: action.clone(),
            issue_number,
            raw: issue.clone(),
        },
        action,
        base,
    })
}

fn parse_pull_request_event(base: GitHubInboundEventBase) -> Option<GitHubPullRequestWebhookEvent> {
    let pull_request = base.raw.get("pull_request").and_then(JsonValue::as_object);
    let pull_request_number = pull_request?.get("number").and_then(JsonValue::as_i64)?;
    let action = read_action(&base.raw);
    let head_sha = read_pull_request_head_sha(pull_request);
    Some(GitHubPullRequestWebhookEvent {
        base_ref: read_pull_request_base_ref(pull_request),
        base_sha: read_pull_request_base_sha(pull_request),
        conversation: GitHubConversationRef {
            issue_number: None,
            kind: GitHubConversationKind::PullRequest,
            pull_request_number: Some(pull_request_number),
        },
        default_branch: read_pull_request_default_branch(pull_request),
        head_ref: read_pull_request_head_ref(pull_request),
        head_sha: head_sha.clone(),
        pull_request: GitHubPullRequestEvent {
            action: action.clone(),
            head_sha,
            pull_request_number,
            raw: pull_request.cloned().unwrap_or_default(),
        },
        action,
        base,
    })
}

fn parse_check_suite_event(base: GitHubInboundEventBase) -> Option<GitHubCheckSuiteWebhookEvent> {
    let raw_check_suite = base.raw.get("check_suite").and_then(JsonValue::as_object)?;
    let check_suite_id = raw_check_suite.get("id").and_then(JsonValue::as_i64)?;
    let ci = normalize_ci_event(
        &base.raw,
        raw_check_suite,
        normalize_app(raw_check_suite.get("app")),
    );
    let conversation = ci_conversation(&ci.pull_requests);
    Some(GitHubCheckSuiteWebhookEvent {
        check_suite: GitHubCheckSuiteEvent { ci, check_suite_id },
        conversation,
        base,
    })
}

fn parse_check_run_event(base: GitHubInboundEventBase) -> Option<GitHubCheckRunWebhookEvent> {
    let raw_check_run = base.raw.get("check_run").and_then(JsonValue::as_object)?;
    let check_run_id = raw_check_run.get("id").and_then(JsonValue::as_i64)?;
    let ci = normalize_ci_event(
        &base.raw,
        raw_check_run,
        normalize_app(raw_check_run.get("app")),
    );
    let conversation = ci_conversation(&ci.pull_requests);
    Some(GitHubCheckRunWebhookEvent {
        check_run: GitHubCheckRunEvent { ci, check_run_id },
        conversation,
        base,
    })
}

fn parse_workflow_run_event(base: GitHubInboundEventBase) -> Option<GitHubWorkflowRunWebhookEvent> {
    let raw_workflow_run = base
        .raw
        .get("workflow_run")
        .and_then(JsonValue::as_object)?;
    let workflow_run_id = raw_workflow_run.get("id").and_then(JsonValue::as_i64)?;
    let ci = normalize_ci_event(
        &base.raw,
        raw_workflow_run,
        GitHubAppRef {
            slug: Some("github-actions".to_string()),
        },
    );
    let conversation = ci_conversation(&ci.pull_requests);
    Some(GitHubWorkflowRunWebhookEvent {
        conversation,
        workflow_run: GitHubWorkflowRunEvent {
            ci,
            workflow_run_id,
        },
        base,
    })
}

fn normalize_ci_event(
    webhook: &JsonObject<String, JsonValue>,
    raw: &JsonObject<String, JsonValue>,
    app: GitHubAppRef,
) -> GitHubCiEvent {
    GitHubCiEvent {
        action: read_action(webhook),
        app,
        conclusion: read_nullable_string(raw.get("conclusion")),
        head_sha: read_nullable_string(raw.get("head_sha")),
        pull_requests: read_pull_request_numbers(raw.get("pull_requests")),
        raw: raw.clone(),
        status: read_nullable_string(raw.get("status")),
    }
}

fn read_object_number(value: Option<&JsonValue>, key: &str) -> Option<i64> {
    value.and_then(JsonValue::as_object)?.get(key)?.as_i64()
}

fn normalize_app(value: Option<&JsonValue>) -> GitHubAppRef {
    GitHubAppRef {
        slug: value
            .and_then(JsonValue::as_object)
            .and_then(|app| app.get("slug"))
            .and_then(JsonValue::as_str)
            .map(str::to_string),
    }
}

fn read_nullable_string(value: Option<&JsonValue>) -> Option<String> {
    value.and_then(JsonValue::as_str).map(str::to_string)
}

fn read_pull_request_numbers(value: Option<&JsonValue>) -> Vec<i64> {
    let Some(array) = value.and_then(JsonValue::as_array) else {
        return Vec::new();
    };
    array
        .iter()
        .filter_map(|pull_request| {
            pull_request
                .as_object()
                .and_then(|pr| pr.get("number"))
                .and_then(JsonValue::as_i64)
        })
        .collect()
}

fn ci_conversation(pull_requests: &[i64]) -> GitHubConversationRef {
    GitHubConversationRef {
        issue_number: None,
        kind: GitHubConversationKind::PullRequest,
        pull_request_number: pull_requests.first().copied(),
    }
}

fn decode_payload(
    body: &str,
    content_type: Option<&str>,
) -> Result<JsonObject<String, JsonValue>, BoxError> {
    let json_text =
        if content_type.is_some_and(|value| value.contains("application/x-www-form-urlencoded")) {
            url::form_urlencoded::parse(body.as_bytes())
                .find(|(key, _)| key == "payload")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_default()
        } else {
            body.to_string()
        };
    let value: JsonValue = serde_json::from_str(&json_text)?;
    Ok(value.as_object().cloned().unwrap_or_default())
}

fn normalize_repository(value: Option<&JsonValue>) -> Option<GitHubRepositoryRef> {
    let value = value.and_then(JsonValue::as_object)?;
    let full_name = value
        .get("full_name")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    let mut parts = full_name.splitn(2, '/');
    let fallback_owner = parts.next().unwrap_or("");
    let fallback_name = parts.next().unwrap_or("");
    let owner_object = value.get("owner").and_then(JsonValue::as_object);
    let owner = owner_object
        .and_then(|owner| owner.get("login"))
        .and_then(JsonValue::as_str)
        .unwrap_or(fallback_owner);
    let name = value
        .get("name")
        .and_then(JsonValue::as_str)
        .unwrap_or(fallback_name);
    let id = value.get("id").and_then(JsonValue::as_i64).unwrap_or(0);
    if owner.is_empty() || name.is_empty() {
        return None;
    }
    Some(GitHubRepositoryRef {
        full_name: if full_name.is_empty() {
            format!("{owner}/{name}")
        } else {
            full_name.to_string()
        },
        id,
        name: name.to_string(),
        owner: owner.to_string(),
        private: value
            .get("private")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false),
    })
}

fn normalize_user(value: Option<&JsonValue>) -> Option<GitHubUser> {
    let value = value.and_then(JsonValue::as_object)?;
    let login = value.get("login").and_then(JsonValue::as_str)?;
    if login.is_empty() {
        return None;
    }
    Some(GitHubUser {
        html_url: read_optional_string(value, "html_url"),
        id: value.get("id").and_then(JsonValue::as_i64).unwrap_or(0),
        login: login.to_string(),
        r#type: value
            .get("type")
            .and_then(JsonValue::as_str)
            .unwrap_or("User")
            .to_string(),
        url: read_optional_string(value, "url"),
    })
}

fn read_installation_id(value: Option<&JsonValue>) -> Option<i64> {
    crate::installation_scope::installation_id(value?.as_object()?.get("id")?)
}

fn read_github_hook_id(raw: &JsonObject<String, JsonValue>) -> Option<String> {
    match raw.get("hook_id") {
        Some(JsonValue::Number(number)) => Some(number.to_string()),
        Some(JsonValue::String(value)) if !value.is_empty() => Some(value.clone()),
        _ => read_object_number(raw.get("hook"), "id").map(|id| id.to_string()),
    }
}

fn read_action(raw: &JsonObject<String, JsonValue>) -> String {
    raw.get("action")
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string()
}

fn read_pull_request_head_sha(value: Option<&JsonObject<String, JsonValue>>) -> Option<String> {
    let head = value?.get("head").and_then(JsonValue::as_object)?;
    head.get("sha")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn read_pull_request_head_ref(value: Option<&JsonObject<String, JsonValue>>) -> Option<String> {
    let head = value?.get("head").and_then(JsonValue::as_object)?;
    head.get("ref")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn read_pull_request_base_ref(value: Option<&JsonObject<String, JsonValue>>) -> Option<String> {
    let base = value?.get("base").and_then(JsonValue::as_object)?;
    base.get("ref")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn read_pull_request_base_sha(value: Option<&JsonObject<String, JsonValue>>) -> Option<String> {
    let base = value?.get("base").and_then(JsonValue::as_object)?;
    base.get("sha")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn read_pull_request_default_branch(
    value: Option<&JsonObject<String, JsonValue>>,
) -> Option<String> {
    let base = value?.get("base").and_then(JsonValue::as_object)?;
    let repo = base.get("repo").and_then(JsonValue::as_object)?;
    repo.get("default_branch")
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn is_ignored_github_comment(
    body: &str,
    author: Option<&GitHubUser>,
    bot_name: Option<&str>,
) -> bool {
    if body.contains("<!-- eve:github:") {
        return true;
    }
    let Some(author) = author else {
        return false;
    };
    if author.r#type == "Bot" {
        return true;
    }
    let bot_login = bot_name.map(|name| format!("{name}[bot]").to_lowercase());
    match bot_login {
        Some(bot_login) if !bot_login.is_empty() => author.login.to_lowercase() == bot_login,
        _ => false,
    }
}

fn required_number(value: Option<i64>, name: &str) -> Result<i64, BoxError> {
    value.ok_or_else(|| format!("githubContinuationToken requires {name}.").into())
}

fn is_object(value: Option<&JsonValue>) -> bool {
    matches!(value, Some(JsonValue::Object(_)))
}

fn read_string(object: &JsonObject<String, JsonValue>, key: &str) -> String {
    object
        .get(key)
        .and_then(JsonValue::as_str)
        .unwrap_or("")
        .to_string()
}

fn read_optional_string(object: &JsonObject<String, JsonValue>, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    fn base_payload(extra: serde_json::Value) -> serde_json::Value {
        let mut payload = json!({
            "installation": { "id": 55 },
            "repository": {
                "full_name": "vercel/eve",
                "id": 123,
                "name": "eve",
                "owner": { "login": "vercel" },
                "private": true,
            },
            "sender": {
                "html_url": "https://github.test/octocat",
                "id": 1,
                "login": "octocat",
                "type": "User",
                "url": "https://api.github.test/users/octocat",
            },
        });
        for (key, value) in extra.as_object().unwrap() {
            payload[key] = value.clone();
        }
        payload
    }

    fn headers(event: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-github-delivery", "delivery-1".parse().unwrap());
        headers.insert("x-github-event", event.parse().unwrap());
        headers.insert("x-github-hook-id", "77".parse().unwrap());
        headers
    }

    fn parse(event: &str, payload: serde_json::Value) -> GitHubInboundEvent {
        let body = payload.to_string();
        parse_github_webhook_event(ParseGitHubWebhookEventInput {
            body: &body,
            content_type: Some("application/json"),
            headers: &headers(event),
        })
        .unwrap()
        .unwrap()
    }

    fn parse_form_encoded(event: &str, payload: serde_json::Value) -> GitHubInboundEvent {
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("payload", &payload.to_string())
            .finish();
        parse_github_webhook_event(ParseGitHubWebhookEventInput {
            body: &body,
            content_type: Some("application/x-www-form-urlencoded"),
            headers: &headers(event),
        })
        .unwrap()
        .unwrap()
    }

    fn parse_without_github_headers(payload: serde_json::Value) -> GitHubInboundEvent {
        let body = payload.to_string();
        parse_github_webhook_event(ParseGitHubWebhookEventInput {
            body: &body,
            content_type: Some("application/json"),
            headers: &HeaderMap::new(),
        })
        .unwrap()
        .unwrap()
    }

    #[test]
    fn detects_issue_comments_versus_pr_timeline_comments() {
        let issue = parse(
            "issue_comment",
            base_payload(json!({
                "action": "created",
                "comment": { "body": "@testbot hello", "id": 10, "user": { "id": 1, "login": "octocat" } },
                "issue": { "number": 5 },
            })),
        );
        let GitHubInboundEvent::IssueComment(issue) = issue else {
            panic!("expected issue_comment");
        };
        assert_eq!(issue.comment.issue_number, 5);
        assert_eq!(issue.comment.pull_request_number, None);
        assert_eq!(issue.conversation.kind, GitHubConversationKind::Issue);

        let pr = parse(
            "issue_comment",
            base_payload(json!({
                "action": "created",
                "comment": { "body": "@testbot hello", "id": 11, "user": { "id": 1, "login": "octocat" } },
                "issue": { "number": 7, "pull_request": {} },
            })),
        );
        let GitHubInboundEvent::IssueComment(pr) = pr else {
            panic!("expected issue_comment");
        };
        assert_eq!(pr.comment.issue_number, 7);
        assert_eq!(pr.comment.pull_request_number, Some(7));
        assert_eq!(pr.conversation.kind, GitHubConversationKind::PullRequest);
    }

    #[test]
    fn infers_issue_comment_events_when_forwarded_without_github_headers() {
        let event = parse_without_github_headers(base_payload(json!({
            "action": "created",
            "comment": { "body": "@testbot hello", "id": 10, "user": { "id": 1, "login": "octocat" } },
            "issue": { "number": 5 },
        })));
        let GitHubInboundEvent::IssueComment(event) = event else {
            panic!("expected issue_comment");
        };
        assert_eq!(event.comment.issue_number, 5);
        assert_eq!(event.comment.pull_request_number, None);
        assert_eq!(event.conversation.kind, GitHubConversationKind::Issue);
        assert_eq!(event.base.delivery.event, "issue_comment");
        assert_eq!(event.base.delivery.id, "inferred:issue_comment:10:created");
    }

    #[test]
    fn infers_pull_request_and_review_comment_events_when_forwarded_without_github_headers() {
        let pull_request = parse_without_github_headers(base_payload(json!({
            "action": "opened",
            "pull_request": { "id": 777, "number": 7 },
        })));
        let GitHubInboundEvent::PullRequest(pull_request) = pull_request else {
            panic!("expected pull_request");
        };
        assert_eq!(pull_request.base.delivery.event, "pull_request");
        assert_eq!(
            pull_request.base.delivery.id,
            "inferred:pull_request:777:opened"
        );
        assert_eq!(pull_request.pull_request.pull_request_number, 7);

        let review_comment = parse_without_github_headers(base_payload(json!({
            "action": "created",
            "comment": { "body": "@testbot simplify", "id": 101, "user": { "id": 1, "login": "octocat" } },
            "pull_request": { "number": 7 },
        })));
        let GitHubInboundEvent::PullRequestReviewComment(review_comment) = review_comment else {
            panic!("expected pull_request_review_comment");
        };
        assert_eq!(review_comment.comment.id, 101);
        assert_eq!(review_comment.comment.pull_request_number, 7);
        assert_eq!(
            review_comment.base.delivery.event,
            "pull_request_review_comment"
        );
        assert_eq!(
            review_comment.base.delivery.id,
            "inferred:pull_request_review_comment:101:created"
        );
    }

    #[test]
    fn derives_inline_review_thread_roots_and_supports_form_encoded_payloads() {
        let event = parse_form_encoded(
            "pull_request_review_comment",
            base_payload(json!({
                "action": "created",
                "comment": {
                    "body": "@testbot simplify this",
                    "id": 101,
                    "in_reply_to_id": 99,
                    "user": { "id": 1, "login": "octocat" },
                },
                "pull_request": {
                    "base": { "ref": "main", "repo": { "default_branch": "main" }, "sha": "base123" },
                    "head": { "ref": "feature", "sha": "abc123" },
                    "number": 7,
                },
            })),
        );
        let GitHubInboundEvent::PullRequestReviewComment(event) = event else {
            panic!("expected pull_request_review_comment");
        };
        assert_eq!(event.comment.id, 101);
        assert_eq!(event.comment.review_thread_root_comment_id, 99);
        assert_eq!(
            event.conversation.kind,
            GitHubConversationKind::ReviewThread
        );
        assert_eq!(event.conversation.pull_request_number, Some(7));
        assert_eq!(event.base_ref.as_deref(), Some("main"));
        assert_eq!(event.base_sha.as_deref(), Some("base123"));
        assert_eq!(event.default_branch.as_deref(), Some("main"));
        assert_eq!(event.head_ref.as_deref(), Some("feature"));
        assert_eq!(event.head_sha.as_deref(), Some("abc123"));
    }

    #[test]
    fn normalizes_pull_request_webhook_refs_for_checkout_ready_state() {
        let event = parse(
            "pull_request",
            base_payload(json!({
                "action": "opened",
                "pull_request": {
                    "base": { "ref": "main", "repo": { "default_branch": "main" }, "sha": "base123" },
                    "head": { "ref": "feature", "sha": "abc123" },
                    "number": 7,
                },
            })),
        );
        let GitHubInboundEvent::PullRequest(event) = event else {
            panic!("expected pull_request");
        };
        assert_eq!(event.base_ref.as_deref(), Some("main"));
        assert_eq!(event.base_sha.as_deref(), Some("base123"));
        assert_eq!(event.default_branch.as_deref(), Some("main"));
        assert_eq!(event.head_ref.as_deref(), Some("feature"));
        assert_eq!(event.head_sha.as_deref(), Some("abc123"));
        assert_eq!(event.pull_request.head_sha.as_deref(), Some("abc123"));
        assert_eq!(event.pull_request.pull_request_number, 7);
    }

    #[test]
    fn normalizes_check_suite_and_check_run_webhook_payloads() {
        for (event_name, object_key) in [("check_suite", "check_suite"), ("check_run", "check_run")]
        {
            let parsed = parse(
                event_name,
                base_payload(json!({
                    "action": "completed",
                    object_key: {
                        "app": { "slug": "github-actions" },
                        "conclusion": "failure",
                        "head_sha": "abc123",
                        "id": 9001,
                        "pull_requests": [{ "number": 7 }, { "number": 9 }],
                        "status": "completed",
                    },
                })),
            );
            let (ci, conversation) = match parsed {
                GitHubInboundEvent::CheckSuite(event) => (event.check_suite.ci, event.conversation),
                GitHubInboundEvent::CheckRun(event) => (event.check_run.ci, event.conversation),
                other => panic!("unexpected event: {other:?}"),
            };
            assert_eq!(ci.action, "completed");
            assert_eq!(ci.app.slug.as_deref(), Some("github-actions"));
            assert_eq!(ci.conclusion.as_deref(), Some("failure"));
            assert_eq!(ci.head_sha.as_deref(), Some("abc123"));
            assert_eq!(ci.pull_requests, vec![7, 9]);
            assert_eq!(ci.status.as_deref(), Some("completed"));
            assert_eq!(conversation.kind, GitHubConversationKind::PullRequest);
            assert_eq!(conversation.pull_request_number, Some(7));
        }
    }

    #[test]
    fn normalizes_workflow_run_payloads_with_the_github_actions_app_identity() {
        let event = parse(
            "workflow_run",
            base_payload(json!({
                "action": "completed",
                "workflow_run": {
                    "conclusion": "failure",
                    "head_sha": "abc123",
                    "id": 9001,
                    "pull_requests": [{ "number": 7 }],
                    "status": "completed",
                },
            })),
        );
        let GitHubInboundEvent::WorkflowRun(event) = event else {
            panic!("expected workflow_run");
        };
        assert_eq!(event.conversation.kind, GitHubConversationKind::PullRequest);
        assert_eq!(event.conversation.pull_request_number, Some(7));
        assert_eq!(
            event.workflow_run.ci.app.slug.as_deref(),
            Some("github-actions")
        );
        assert_eq!(event.workflow_run.ci.conclusion.as_deref(), Some("failure"));
        assert_eq!(event.workflow_run.workflow_run_id, 9001);
    }

    #[test]
    fn extracts_and_strips_the_bot_mention_from_a_comment_body() {
        let trigger =
            extract_github_comment_trigger("Can you help, @testbot?", Some("testbot")).unwrap();
        assert_eq!(trigger.message, "Can you help, ?");

        assert!(extract_github_comment_trigger("no mention here", Some("testbot")).is_none());
    }

    #[test]
    fn ignores_bot_and_hidden_marker_comments_in_default_dispatch() {
        let bot_author = GitHubUser {
            html_url: None,
            id: 2,
            login: "github-actions[bot]".to_string(),
            r#type: "Bot".to_string(),
            url: None,
        };
        assert!(!should_dispatch_github_comment(
            "@testbot run",
            Some(&bot_author),
            Some("testbot")
        ));
        assert!(!should_dispatch_github_comment(
            "<!-- eve:github:status:s1:x -->\n@testbot run",
            None,
            Some("testbot")
        ));
    }

    #[test]
    fn builds_continuation_tokens_for_github_native_conversation_anchors() {
        assert_eq!(
            github_continuation_token(GitHubContinuationTokenInput {
                conversation_kind: GitHubConversationKind::Issue,
                issue_number: Some(5),
                pull_request_number: None,
                repository_id: 123,
                review_thread_root_comment_id: None,
            })
            .unwrap(),
            "repo:123:issue:5"
        );
        assert_eq!(
            github_continuation_token(GitHubContinuationTokenInput {
                conversation_kind: GitHubConversationKind::ReviewThread,
                issue_number: None,
                pull_request_number: Some(7),
                repository_id: 123,
                review_thread_root_comment_id: Some(99),
            })
            .unwrap(),
            "repo:123:pull:7:review-comment:99"
        );
    }
}
