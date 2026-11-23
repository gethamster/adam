//! Route and default-event cases ported 1:1 from eve
//! `public/channels/github/githubChannel.test.ts`.
//!
//! eve's `firePost` hands the route a mocked `send`; here
//! [`adam_channel::testing::RecordingRuntime`] records every continuation command, so eve's
//! `send.mock.calls[0][0]` address `repo:123:issue:5` is the runtime token
//! `github:repo:123:issue:5`. eve stubs `fetch`; here `api.apiBaseUrl` points at a
//! [`MockServer`]. Installation tokens are supplied directly (`installationToken`) instead of
//! seeding the process-wide cache, so parallel tests stay independent.

use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::testing::{RecordingRuntime, fire_route};
use adam_context::keys::{
    AUTH_KEY, SANDBOX_KEY, SESSION_ID_KEY, SESSION_KEY, Session as ContextSession,
};
use adam_context::sandbox_access::SandboxAccess;
use adam_definitions::BoxStream;
use adam_definitions::sandbox::{
    SandboxBackendSessionState, SandboxCommandResult, SandboxDeleteOptions, SandboxNetworkPolicy,
    SandboxProcess, SandboxReadTextFileOptions, SandboxRemovePathOptions, SandboxRunOptions,
    SandboxSession,
};
use adam_definitions::skill::SkillHandle;
use bytes::Bytes;
use http::Method;
use parking_lot::Mutex;
use serde_json::{Value, json};
use wiremock::matchers::{any, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::*;
use crate::auth::{GitHubInstallationToken, create_github_bot_name_resolver};
use crate::defaults::default_github_auth;
use crate::env::{MapEnv, map_env};
use crate::verify::{GitHubWebhookVerifierOutcome, sign_github_webhook_body};

const SECRET: &str = "github-secret";

#[path = "installation_scope_tests.rs"]
mod installation_scope_tests;

#[tokio::test]
async fn fixed_installation_rejects_cross_installation_before_dispatch() {
    let channel = github_channel(GitHubChannelConfig {
        installation_id: Some(55),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });
    for installation in [json!(56), json!("55"), json!(-1), json!(55.5)] {
        let mut payload = comment_payload("@bot act");
        payload["installation"]["id"] = installation;
        let (response, runtime) =
            fire_post(&channel, signed_request("issue_comment", &payload)).await;
        assert_eq!(response.status, http::StatusCode::NOT_FOUND);
        assert!(runtime.sends().is_empty());
    }
}

#[test]
fn fixed_installation_requires_a_positive_safe_integer() {
    for id in [0, -1, 9_007_199_254_740_992] {
        assert!(
            try_github_channel(GitHubChannelConfig {
                installation_id: Some(id),
                ..Default::default()
            })
            .is_err()
        );
    }
}

fn empty_env_api(server: Option<&MockServer>) -> GitHubApiOptions {
    GitHubApiOptions {
        api_base_url: server.map(MockServer::uri),
        // A per-test client: the shared default pools keep-alive connections across tokio test
        // runtimes, and a reused MockServer port then hits a connection whose runtime is gone.
        http_client: Some(reqwest::Client::new()),
        env: map_env(MapEnv::new()),
        ..Default::default()
    }
}

fn secret_credentials() -> GitHubChannelCredentials {
    GitHubChannelCredentials {
        webhook_secret: Some(SECRET.into()),
        ..Default::default()
    }
}

fn app_credentials() -> GitHubChannelCredentials {
    GitHubChannelCredentials {
        app_id: Some("test-app".into()),
        installation_token: Some(GitHubInstallationToken::value("ghs_test")),
        webhook_secret: Some(SECRET.into()),
        ..Default::default()
    }
}

/// eve `prContextFetch`: answers `/files` with `[]` and every other call with a PR payload.
async fn pr_context_server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(path_regex("/files$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([])))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "base": {
                "ref": "main",
                "repo": { "default_branch": "main", "full_name": "vercel/eve" },
                "sha": "base-sha",
            },
            "head": { "ref": "feature", "repo": { "full_name": "octocat/eve" }, "sha": "head-sha" },
            "number": 7,
            "title": "Add GitHub context",
            "user": { "id": 42, "login": "octocat", "type": "User" },
        })))
        .with_priority(2)
        .mount(&server)
        .await;
    server
}

fn base_payload(extra: Value) -> Value {
    let mut payload = json!({
        "installation": { "id": 55 },
        "repository": {
            "full_name": "vercel/eve",
            "id": 123,
            "name": "eve",
            "owner": { "login": "vercel" },
            "private": false,
        },
        "sender": { "id": 1, "login": "octocat", "type": "User" },
    });
    for (key, value) in extra.as_object().unwrap() {
        payload
            .as_object_mut()
            .unwrap()
            .insert(key.clone(), value.clone());
    }
    payload
}

fn request_with(event: &str, payload: &Value, signature: Option<String>) -> ChannelRequest {
    let body = serde_json::to_string(payload).unwrap();
    let signature = signature.unwrap_or_else(|| sign_github_webhook_body(&body, SECRET));
    ChannelRequest::new(
        Method::POST,
        url::Url::parse("https://example.com/eve/v1/github").unwrap(),
    )
    .with_header("content-type", "application/json")
    .with_header("x-github-delivery", "delivery-1")
    .with_header("x-github-event", event)
    .with_header("x-hub-signature-256", &signature)
    .with_body(body.into_bytes())
}

fn signed_request(event: &str, payload: &Value) -> ChannelRequest {
    request_with(event, payload, None)
}

fn comment_payload(body: &str) -> Value {
    base_payload(json!({
        "action": "created",
        "comment": {
            "body": body,
            "html_url": "https://github.test/vercel/eve/issues/5#issuecomment-10",
            "id": 10,
            "user": { "id": 1, "login": "octocat", "type": "User" },
        },
        "issue": { "number": 5 },
    }))
}

async fn fire_post_with(
    channel: &Channel,
    request: ChannelRequest,
    runtime: RecordingRuntime,
) -> (ChannelResponse, Arc<RecordingRuntime>) {
    let runtime = Arc::new(runtime);
    let response = fire_route(channel, "github", request, runtime.clone())
        .await
        .unwrap();
    (response, runtime)
}

async fn fire_post(
    channel: &Channel,
    request: ChannelRequest,
) -> (ChannelResponse, Arc<RecordingRuntime>) {
    fire_post_with(channel, request, RecordingRuntime::default()).await
}

fn message_text(send: &Value) -> String {
    let message = &send["payload"]["message"];
    match message {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn context(send: &Value) -> Vec<String> {
    send["payload"]["context"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .map(|item| item.as_str().unwrap_or_default().to_string())
                .collect()
        })
        .unwrap_or_default()
}

fn conversation_json(conversation: &GitHubConversationRef) -> Value {
    json!({
        "issueNumber": conversation.issue_number,
        "kind": conversation.kind,
        "pullRequestNumber": conversation.pull_request_number,
    })
}

fn ci_json(ci: &GitHubCiEvent) -> Value {
    json!({
        "action": ci.action,
        "app": { "slug": ci.app.slug },
        "conclusion": ci.conclusion,
        "headSha": ci.head_sha,
        "pullRequests": ci.pull_requests,
        "status": ci.status,
    })
}

fn inbound_result(auth: Option<SessionAuthContext>) -> Option<GitHubInboundResult> {
    Some(GitHubInboundResult {
        auth,
        context: None,
        title: None,
    })
}

#[tokio::test]
async fn acks_ping_deliveries_without_dispatching() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });
    let (response, runtime) =
        fire_post(&channel, signed_request("ping", &base_payload(json!({})))).await;
    assert_eq!(response.status, StatusCode::OK);
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn dispatches_mentioned_issue_comments_with_auth_context_token_and_state() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(secret_credentials()),
        on_comment: Some(Arc::new(|ctx, _comment| {
            Box::pin(async move {
                Ok(Some(GitHubInboundResult {
                    auth: Some(default_github_auth(&ctx)),
                    context: None,
                    title: Some("GitHub run".to_string()),
                }))
            })
        })),
        ..Default::default()
    });

    // No session owns the issue yet, so the title rides on the new run.
    let (_, runtime) = fire_post_with(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot help me")),
        RecordingRuntime::unowned(),
    )
    .await;

    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert_eq!(message_text(send), "help me");
    let context = context(send);
    assert_eq!(context.len(), 1);
    assert!(context[0].contains("<github_context>"));
    assert!(context[0].contains("bot_name: testbot"));
    assert!(context[0].contains("is_mentioned: true"));
    assert!(
        send["payload"]
            .get("inputResponses")
            .is_none_or(Value::is_null)
    );
    assert_eq!(token, "github:repo:123:issue:5");
    let attributes = &send["auth"]["attributes"];
    assert_eq!(attributes["conversation_kind"], "issue");
    assert_eq!(attributes["delivery_id"], "delivery-1");
    assert_eq!(attributes["issue_number"], "5");
    assert_eq!(attributes["repository"], "vercel/eve");
    assert_eq!(attributes["user_login"], "octocat");
    assert_eq!(send["auth"]["authenticator"], "github-webhook");
    assert_eq!(send["auth"]["principalId"], "github:1");
    let state = &send["payload"]["state"];
    assert_eq!(state["conversationKind"], "issue");
    assert_eq!(state["issueNumber"], 5);
    assert_eq!(state["owner"], "vercel");
    assert_eq!(state["repo"], "eve");
    assert_eq!(state["triggeringCommentId"], 10);
    assert_eq!(
        runtime.created.lock()[0].title.as_deref(),
        Some("GitHub run")
    );
}

#[tokio::test]
async fn marks_an_accepted_unmentioned_issue_comment_as_not_mentioned() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(secret_credentials()),
        on_comment: Some(Arc::new(|_ctx, _comment| {
            Box::pin(async { Ok(inbound_result(None)) })
        })),
        ..Default::default()
    });
    let (_, runtime) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("Could you investigate?")),
    )
    .await;
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let context = context(&sends[0].1);
    assert!(context[0].contains("bot_name: testbot"));
    assert!(context[0].contains("is_mentioned: false"));
}

#[tokio::test]
async fn resolves_a_lazy_botname_on_first_dispatch_and_caches_it() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::lazy(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            async { Ok("testbot".to_string()) }
        })),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });

    let (_, first) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot help me")),
    )
    .await;
    let (_, second) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot help me")),
    )
    .await;

    assert_eq!(first.sends().len(), 1);
    assert_eq!(second.sends().len(), 1);
    assert_eq!(message_text(&first.sends()[0].1), "help me");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn retries_a_failed_botname_resolver_on_the_next_delivery_instead_of_pinning() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::lazy(move || {
            let attempt = counted.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt < 2 {
                    Err("no request context".into())
                } else {
                    Ok("testbot".to_string())
                }
            }
        })),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });

    let (_, first) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot help me")),
    )
    .await;
    let (_, second) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot help me")),
    )
    .await;

    assert!(first.sends().is_empty());
    assert_eq!(second.sends().len(), 1);
}

#[tokio::test]
async fn falls_back_to_the_credentials_appslug_when_botname_is_not_configured() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(GitHubChannelCredentials {
            app_slug: Some(GitHubBotName::value("testbot")),
            ..secret_credentials()
        }),
        ..Default::default()
    });
    let (_, runtime) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot help me")),
    )
    .await;
    assert_eq!(runtime.sends().len(), 1);
    assert_eq!(message_text(&runtime.sends()[0].1), "help me");
}

#[tokio::test]
async fn keeps_github_metadata_separate_from_the_comment_text() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });
    let (_, runtime) = fire_post(
        &channel,
        signed_request("issue_comment", &comment_payload("@testbot Yes")),
    )
    .await;
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    assert_eq!(message_text(&sends[0].1), "Yes");
    let context = context(&sends[0].1);
    assert_eq!(context.len(), 1);
    assert!(context[0].contains("<github_context>"));
}

fn accepting_verifier(calls: Arc<AtomicUsize>) -> crate::verify::GitHubWebhookVerifier {
    Arc::new(move |_request, _body| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(GitHubWebhookVerifierOutcome::Accepted) })
    })
}

#[tokio::test]
async fn verifies_inbound_webhooks_via_webhookverifier_instead_of_hmac_when_supplied() {
    let calls = Arc::new(AtomicUsize::new(0));
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(GitHubChannelCredentials {
            webhook_verifier: Some(accepting_verifier(calls.clone())),
            ..Default::default()
        }),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "created",
        "comment": { "body": "@testbot help me", "id": 10, "user": { "id": 1, "login": "octocat", "type": "User" } },
        "issue": { "number": 5 },
    }));
    let (response, runtime) = fire_post(
        &channel,
        request_with(
            "issue_comment",
            &payload,
            Some("sha256=deliberately-invalid".to_string()),
        ),
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.sends().len(), 1);
}

#[tokio::test]
async fn returns_401_when_webhookverifier_rejects() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(GitHubChannelCredentials {
            webhook_verifier: Some(Arc::new(|_request, _body| {
                Box::pin(async { Err("nope".into()) })
            })),
            ..Default::default()
        }),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "created",
        "comment": { "body": "@testbot help me", "id": 10, "user": { "id": 1, "login": "octocat", "type": "User" } },
        "issue": { "number": 5 },
    }));
    let (response, runtime) = fire_post(&channel, signed_request("issue_comment", &payload)).await;
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn does_not_dispatch_unmentioned_default_issue_comments() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "created",
        "comment": { "body": "hello", "id": 10, "user": { "id": 1, "login": "octocat" } },
        "issue": { "number": 5 },
    }));
    let (_, runtime) = fire_post(&channel, signed_request("issue_comment", &payload)).await;
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn injects_default_pull_request_metadata_context_for_pr_timeline_comments() {
    let server = pr_context_server().await;
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(Some(&server))),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(app_credentials()),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "created",
        "comment": { "body": "@testbot review this", "id": 10, "user": { "id": 1, "login": "octocat", "type": "User" } },
        "issue": { "number": 7, "pull_request": {} },
    }));
    let (_, runtime) = fire_post(&channel, signed_request("issue_comment", &payload)).await;

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests[0].url.path(), "/repos/vercel/eve/pulls/7");
    let context = context(&runtime.sends()[0].1);
    assert!(context[0].contains("<github_context>"));
    assert!(
        context[1].contains("title: Add GitHub context"),
        "{context:?}"
    );
    assert!(context[1].contains("head_sha: head-sha"), "{context:?}");
}

#[tokio::test]
async fn dispatches_inline_review_comments_to_the_review_thread_token() {
    let server = pr_context_server().await;
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(Some(&server))),
        bot_name: Some(GitHubBotName::value("testbot")),
        credentials: Some(app_credentials()),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "created",
        "comment": {
            "body": "@testbot simplify this",
            "id": 101,
            "in_reply_to_id": 99,
            "user": { "id": 1, "login": "octocat", "type": "User" },
        },
        "pull_request": { "head": { "sha": "abc123" }, "number": 7 },
    }));
    let (_, runtime) = fire_post(
        &channel,
        signed_request("pull_request_review_comment", &payload),
    )
    .await;

    let sends = runtime.sends();
    assert_eq!(sends[0].0, "github:repo:123:pull:7:review-comment:99");
    let state = &sends[0].1["payload"]["state"];
    assert_eq!(state["conversationKind"], "review_thread");
    assert_eq!(state["headSha"], "abc123");
    assert_eq!(state["pullRequestNumber"], 7);
    assert_eq!(state["reviewThreadRootCommentId"], 99);
}

#[tokio::test]
async fn lets_custom_hooks_drop_comments_and_receive_pre_dispatch_context_without_state() {
    let seen: Arc<Mutex<Vec<(String, Option<String>)>>> = Arc::default();
    let seen_by_hook = seen.clone();
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        on_comment: Some(Arc::new(move |ctx, comment| {
            // `GitHubInboundContext` has no `state` field: the pre-dispatch context is stateless
            // by construction.
            seen_by_hook
                .lock()
                .push((comment.body.clone(), default_github_auth(&ctx).subject));
            Box::pin(async { Ok(None) })
        })),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "created",
        "comment": { "body": "custom", "id": 10, "user": { "id": 1, "login": "octocat" } },
        "issue": { "number": 5 },
    }));
    let (_, runtime) = fire_post(&channel, signed_request("issue_comment", &payload)).await;

    assert_eq!(
        *seen.lock(),
        vec![("custom".to_string(), Some("octocat".to_string()))]
    );
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn dispatches_opt_in_issue_webhook_hooks() {
    let seen: Arc<Mutex<Vec<(Value, Value)>>> = Arc::default();
    let seen_by_hook = seen.clone();
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        on_issue: Some(Arc::new(move |ctx, issue| {
            seen_by_hook.lock().push((
                conversation_json(&ctx.conversation),
                json!({ "action": issue.action, "issueNumber": issue.issue_number }),
            ));
            let auth = default_github_auth(&ctx);
            Box::pin(async move { Ok(inbound_result(Some(auth))) })
        })),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "opened",
        "issue": { "number": 5, "title": "Track webhook issue events" },
    }));
    let (_, runtime) = fire_post(&channel, signed_request("issues", &payload)).await;

    let seen = seen.lock();
    assert_eq!(
        seen[0].0,
        json!({ "issueNumber": 5, "kind": "issue", "pullRequestNumber": null })
    );
    assert_eq!(seen[0].1["action"], "opened");
    assert_eq!(seen[0].1["issueNumber"], 5);
    let sends = runtime.sends();
    assert_eq!(sends.len(), 1);
    let (token, send) = &sends[0];
    assert!(message_text(send).contains("Issue opened: #5 Track webhook issue events"));
    assert_eq!(token, "github:repo:123:issue:5");
    let state = &send["payload"]["state"];
    assert_eq!(state["conversationKind"], "issue");
    assert_eq!(state["issueNumber"], 5);
    assert_eq!(state["owner"], "vercel");
    assert_eq!(state["repo"], "eve");
}

fn ci_channel(event: &str, server: &MockServer, seen: Arc<Mutex<Vec<(Value, Value)>>>) -> Channel {
    fn record(
        seen: &Arc<Mutex<Vec<(Value, Value)>>>,
        ctx: &GitHubInboundContext,
        ci: &GitHubCiEvent,
    ) -> GitHubInboundResultFuture {
        seen.lock()
            .push((conversation_json(&ctx.conversation), ci_json(ci)));
        let auth = default_github_auth(ctx);
        Box::pin(async move { Ok(inbound_result(Some(auth))) })
    }
    let mut config = GitHubChannelConfig {
        api: Some(empty_env_api(Some(server))),
        credentials: Some(app_credentials()),
        ..Default::default()
    };
    match event {
        "check_suite" => {
            config.on_check_suite =
                Some(Arc::new(move |ctx, event| record(&seen, &ctx, &event.ci)));
        }
        "check_run" => {
            config.on_check_run = Some(Arc::new(move |ctx, event| record(&seen, &ctx, &event.ci)));
        }
        _ => {
            config.on_workflow_run =
                Some(Arc::new(move |ctx, event| record(&seen, &ctx, &event.ci)));
        }
    }
    github_channel(config)
}

#[tokio::test]
async fn dispatches_opt_in_event_webhook_hooks_on_the_first_associated_pr() {
    for (event, label) in [
        ("check_suite", "Check suite"),
        ("check_run", "Check run"),
        ("workflow_run", "Workflow run"),
    ] {
        let server = pr_context_server().await;
        let seen: Arc<Mutex<Vec<(Value, Value)>>> = Arc::default();
        let channel = ci_channel(event, &server, seen.clone());
        let head_sha = "c".repeat(40);
        let mut ci_payload = json!({
            "conclusion": "failure",
            "head_sha": head_sha,
            "id": 9001,
            "pull_requests": [{ "number": 7 }, { "number": 9 }],
            "status": "completed",
        });
        if event != "workflow_run" {
            ci_payload
                .as_object_mut()
                .unwrap()
                .insert("app".into(), json!({ "slug": "github-actions" }));
        }
        let payload = base_payload(json!({ "action": "completed", event: ci_payload }));

        let (_, runtime) = fire_post(&channel, signed_request(event, &payload)).await;

        let seen = seen.lock();
        assert_eq!(
            seen[0].0,
            json!({ "issueNumber": null, "kind": "pull_request", "pullRequestNumber": 7 }),
            "{event}"
        );
        let observed = &seen[0].1;
        assert_eq!(observed["action"], "completed", "{event}");
        assert_eq!(
            observed["app"],
            json!({ "slug": "github-actions" }),
            "{event}"
        );
        assert_eq!(observed["conclusion"], "failure", "{event}");
        assert_eq!(observed["headSha"], head_sha, "{event}");
        assert_eq!(observed["pullRequests"], json!([7, 9]), "{event}");
        assert_eq!(observed["status"], "completed", "{event}");
        let sends = runtime.sends();
        assert_eq!(sends.len(), 1, "{event}");
        let (token, send) = &sends[0];
        assert!(
            message_text(send).contains(&format!("{label} completed: 9001 (failure)")),
            "{event}: {send}"
        );
        assert_eq!(token, "github:repo:123:pull:7");
        let state = &send["payload"]["state"];
        assert_eq!(state["conversationKind"], "pull_request");
        assert_eq!(state["headSha"], head_sha);
        assert_eq!(state["issueNumber"], 7);
        assert_eq!(state["pullRequestNumber"], 7);
    }
}

#[tokio::test]
async fn invokes_ci_hooks_without_dispatching_when_no_pull_request_is_associated() {
    let seen: Arc<Mutex<Vec<(Value, Value)>>> = Arc::default();
    let seen_by_hook = seen.clone();
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        on_check_suite: Some(Arc::new(move |ctx, event| {
            seen_by_hook.lock().push((
                conversation_json(&ctx.conversation),
                json!(event.ci.pull_requests),
            ));
            let auth = default_github_auth(&ctx);
            Box::pin(async move { Ok(inbound_result(Some(auth))) })
        })),
        ..Default::default()
    });
    let payload = base_payload(json!({
        "action": "completed",
        "check_suite": {
            "app": { "slug": "github-actions" },
            "conclusion": "failure",
            "head_sha": "abc123",
            "id": 9001,
            "pull_requests": [],
            "status": "completed",
        },
    }));
    let (_, runtime) = fire_post(&channel, signed_request("check_suite", &payload)).await;

    assert_eq!(
        *seen.lock(),
        vec![(
            json!({ "issueNumber": null, "kind": "pull_request", "pullRequestNumber": null }),
            json!([]),
        )]
    );
    assert!(runtime.sends().is_empty());
}

#[tokio::test]
async fn ignores_issue_pull_request_and_ci_webhooks_without_opt_in_hooks() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });
    let mut deliveries = vec![
        (
            "issues",
            base_payload(json!({
                "action": "opened",
                "issue": { "number": 5, "title": "Ignored issue" },
            })),
        ),
        (
            "pull_request",
            base_payload(json!({
                "action": "opened",
                "pull_request": { "number": 7, "title": "Ignored PR" },
            })),
        ),
    ];
    for event in ["check_suite", "check_run", "workflow_run"] {
        deliveries.push((
            event,
            base_payload(json!({
                "action": "completed",
                event: {
                    "app": { "slug": "github-actions" },
                    "conclusion": "failure",
                    "head_sha": "abc123",
                    "id": 9001,
                    "pull_requests": [{ "number": 7 }],
                    "status": "completed",
                },
            })),
        ));
    }
    for (event, payload) in deliveries {
        let (_, runtime) = fire_post(&channel, signed_request(event, &payload)).await;
        assert!(runtime.sends().is_empty(), "{event}");
    }
}

// ---------------------------------------------------------------------------------------------
// Default event handlers
// ---------------------------------------------------------------------------------------------

struct EventHarness {
    channel: ChannelContext<GitHubChannelContext>,
    session: Arc<dyn adam_definitions::context::SessionContext>,
    events: ChannelEvents<GitHubChannelContext>,
}

fn event_harness(config: GitHubChannelConfig, state: Value) -> EventHarness {
    event_harness_with_sandbox(config, state, None)
}

/// As [`event_harness`], additionally binding `sandbox` under [`SANDBOX_KEY`] so
/// `SessionContext::get_sandbox()` (called from `defaults::checkout_repository_for_turn`)
/// resolves it.
fn event_harness_with_sandbox(
    config: GitHubChannelConfig,
    state: Value,
    sandbox: Option<Arc<dyn SandboxAccess>>,
) -> EventHarness {
    let mut merged = serde_json::to_value(initial_github_state()).unwrap();
    for (key, value) in state.as_object().unwrap() {
        merged
            .as_object_mut()
            .unwrap()
            .insert(key.clone(), value.clone());
    }
    let shared: adam_channel::adapter_context::SharedAdapterState = Arc::new(
        parking_lot::Mutex::new(merged.as_object().cloned().unwrap()),
    );
    let mut container = adam_context::ContextContainer::new();
    container.set(&SESSION_ID_KEY, "test-session".to_string());
    container.set(&AUTH_KEY, None);
    container.set(
        &SESSION_KEY,
        ContextSession {
            auth: adam_protocol::SessionAuth::default(),
            parent: None,
            session_id: "test-session".to_string(),
            turn: adam_protocol::SessionTurn {
                id: "test-turn".to_string(),
                sequence: 0,
            },
        },
    );
    if let Some(sandbox) = sandbox {
        container.set(&SANDBOX_KEY, sandbox);
    }
    let ctx = adam_context::share(container);
    let session = adam_channel::session::build_session_handle(ctx.clone());
    let session_context = Arc::new(
        adam_context::callback_context::build_callback_context_from(&*ctx.lock()).unwrap(),
    ) as Arc<dyn adam_definitions::context::SessionContext>;
    let bot_name = create_github_bot_name_resolver(CreateGitHubBotNameResolverInput {
        bot_name: config.bot_name.clone(),
        credentials: config.credentials.clone(),
        env: map_env(MapEnv::new()),
    });
    let events = create_default_events(GitHubDefaultEventOptions {
        api: config.api.clone(),
        bot_name: Some(bot_name),
        credentials: config.credentials.clone(),
        progress: config.progress.clone(),
    });
    EventHarness {
        channel: ChannelContext {
            channel: Arc::new(build_channel_context(&config, &shared).unwrap()),
            state: shared,
            ctx,
            session,
        },
        session: session_context,
        events,
    }
}

impl EventHarness {
    /// `ChannelContext` derives `Clone` only for a `Clone` channel context; GitHub's holds boxed
    /// handles, so each handler call gets a fresh wrapper around the same shared pieces.
    fn context(&self) -> ChannelContext<GitHubChannelContext> {
        ChannelContext {
            channel: self.channel.channel.clone(),
            state: self.channel.state.clone(),
            ctx: self.channel.ctx.clone(),
            session: self.channel.session.clone(),
        }
    }
}

fn issue_state() -> Value {
    json!({
        "conversationKind": "issue",
        "installationId": 55,
        "issueNumber": 5,
        "owner": "vercel",
        "repo": "eve",
        "repositoryId": 123,
    })
}

async fn comment_server(id: i64) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(any())
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "id": id })))
        .mount(&server)
        .await;
    server
}

fn event<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn approval_input_request() -> Value {
    json!({
        "requests": [{
            "action": { "callId": "call_1", "input": {}, "kind": "tool-call", "toolName": "deploy" },
            // eve's fixture omits `kind`; adam's InputRequest requires it.
            "kind": "question",
            "options": [
                { "id": "approve", "label": "Yes" },
                { "id": "deny", "label": "No" },
            ],
            "prompt": "Approve this change?",
            "requestId": "call_1",
        }],
        "sequence": 0,
        "stepIndex": 0,
        "turnId": "t1",
    })
}

fn bind_prompts(harness: &EventHarness, requests: Vec<adam_protocol::InputRequest>) {
    adam_channel::next_prompt::bind_prompt_view(
        &mut harness.channel.ctx.lock(),
        requests
            .into_iter()
            .map(|request| adam_channel::next_prompt::PromptViewEntry {
                owner_key: format!("native-owner:{}", request.request_id),
                request,
                event: Some(adam_channel::next_prompt::PromptEventCoordinates {
                    sequence: 0,
                    step_index: 0,
                    turn_id: "t1".into(),
                }),
            })
            .collect(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
}

async fn input_request_body(bot_name: Option<GitHubBotName>) -> Value {
    let server = comment_server(77).await;
    let harness = event_harness(
        GitHubChannelConfig {
            api: Some(empty_env_api(Some(&server))),
            bot_name,
            credentials: Some(app_credentials()),
            ..Default::default()
        },
        issue_state(),
    );
    let data: adam_protocol::InputRequestedData = event(approval_input_request());
    bind_prompts(&harness, data.requests);
    (harness.events.input_requested.clone().unwrap())(
        event(approval_input_request()),
        harness.context(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    requests[0].body_json().unwrap()
}

#[tokio::test]
async fn posts_final_messages_through_the_issue_comments_api() {
    let server = comment_server(77).await;
    let harness = event_harness(
        GitHubChannelConfig {
            api: Some(empty_env_api(Some(&server))),
            credentials: Some(app_credentials()),
            ..Default::default()
        },
        issue_state(),
    );
    (harness.events.message_completed.clone().unwrap())(
        event(json!({
            "finishReason": "stop",
            "message": "Final answer",
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "t1",
        })),
        harness.context(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].url.path(),
        "/repos/vercel/eve/issues/5/comments"
    );
}

#[tokio::test]
async fn posts_input_requests_through_the_issue_comments_api() {
    assert_eq!(
        input_request_body(Some(GitHubBotName::value("testbot"))).await,
        json!({
            "body": "Approve this change?\n\n1. Yes\n2. No\n\nAnswer by mentioning me in a reply, e.g. `@testbot Yes`.",
        })
    );
}

#[tokio::test]
async fn renders_the_mention_instruction_from_a_lazy_botname_resolver() {
    assert_eq!(
        input_request_body(Some(GitHubBotName::lazy(|| async {
            Ok("testbot".to_string())
        })))
        .await,
        json!({
            "body": "Approve this change?\n\n1. Yes\n2. No\n\nAnswer by mentioning me in a reply, e.g. `@testbot Yes`.",
        })
    );
}

#[tokio::test]
async fn omits_the_mention_instruction_when_no_bot_name_is_configured() {
    assert_eq!(
        input_request_body(None).await,
        json!({ "body": "Approve this change?\n\n1. Yes\n2. No" })
    );
}

#[tokio::test]
async fn does_not_post_an_empty_input_request_comment() {
    let server = comment_server(77).await;
    let harness = event_harness(
        GitHubChannelConfig {
            api: Some(empty_env_api(Some(&server))),
            credentials: Some(app_credentials()),
            ..Default::default()
        },
        issue_state(),
    );
    bind_prompts(&harness, Vec::new());
    (harness.events.input_requested.clone().unwrap())(
        event(json!({ "requests": [], "sequence": 0, "stepIndex": 0, "turnId": "t1" })),
        harness.context(),
        harness.session.clone(),
    )
    .await
    .unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn turn_started_adds_an_eyes_reaction_to_the_triggering_comment() {
    let server = comment_server(77).await;
    let mut state = issue_state();
    state
        .as_object_mut()
        .unwrap()
        .insert("triggeringCommentId".into(), json!(10));
    let harness = event_harness(
        GitHubChannelConfig {
            api: Some(empty_env_api(Some(&server))),
            credentials: Some(app_credentials()),
            ..Default::default()
        },
        state,
    );
    let error = (harness.events.turn_started.clone().unwrap())(
        event(json!({ "sequence": 0, "turnId": "t1" })),
        harness.context(),
        harness.session.clone(),
    )
    .await
    .unwrap_err();
    assert!(error.is::<adam_channel::ChannelBoundaryError>());
    let paths: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|request| request.url.path().to_string())
        .collect();
    assert_eq!(
        paths,
        vec!["/repos/vercel/eve/issues/comments/10/reactions"]
    );
}

// ---------------------------------------------------------------------------------------------
// turn.started sandbox checkout
// ---------------------------------------------------------------------------------------------

/// Mirrors `checkout.rs`'s test-only mock: records every shell command and answers it through an
/// authored handler, so a `turn.started` handler driven through the full route/event harness
/// (rather than `checkout_github_repository` directly) can assert the exact command sequence.
struct MockSandbox {
    run_handler: Box<dyn Fn(&SandboxRunOptions) -> SandboxCommandResult + Send + Sync>,
    command_log: Mutex<Vec<String>>,
}

impl SandboxSession for MockSandbox {
    fn id(&self) -> &str {
        "mock"
    }
    fn resolve_path(&self, path: &str) -> String {
        path.to_string()
    }
    fn run(
        &self,
        options: SandboxRunOptions,
    ) -> adam_channel::BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            let command = options.shell_command().unwrap_or_default().to_string();
            self.command_log.lock().push(command);
            Ok((self.run_handler)(&options))
        })
    }
    fn spawn(
        &self,
        _options: adam_definitions::sandbox::SandboxSpawnOptions,
    ) -> adam_channel::BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("not supported".into()) })
    }
    fn read_file(
        &self,
        _path: &str,
    ) -> adam_channel::BoxFuture<
        '_,
        Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>,
    > {
        Box::pin(async { Ok(None) })
    }
    fn read_binary_file(
        &self,
        _path: &str,
    ) -> adam_channel::BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn read_text_file(
        &self,
        _options: SandboxReadTextFileOptions,
    ) -> adam_channel::BoxFuture<'_, Result<Option<String>, BoxError>> {
        Box::pin(async { Ok(None) })
    }
    fn write_file(
        &self,
        _path: &str,
        _data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_binary_file(
        &self,
        _path: &str,
        _data: Bytes,
    ) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn write_text_file(
        &self,
        _path: &str,
        _text: String,
    ) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn remove_path(
        &self,
        _options: SandboxRemovePathOptions,
    ) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

fn mock_sandbox(
    run_handler: impl Fn(&SandboxRunOptions) -> SandboxCommandResult + Send + Sync + 'static,
) -> Arc<MockSandbox> {
    Arc::new(MockSandbox {
        run_handler: Box::new(run_handler),
        command_log: Mutex::new(Vec::new()),
    })
}

/// Minimal [`SandboxAccess`], mirroring `adam-tools/tests/common/mod.rs::FakeSandboxAccess`:
/// always resolves to the same sandbox, with no-op lifecycle operations this test never drives.
struct MockSandboxAccess(Arc<MockSandbox>, Arc<AtomicUsize>);

impl SandboxAccess for MockSandboxAccess {
    fn capture_state(
        &self,
    ) -> adam_channel::BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        Box::pin(async {
            Ok(SandboxBackendSessionState {
                backend_name: "mock".into(),
                metadata: Default::default(),
                session_key: "mock".into(),
            })
        })
    }
    fn get(
        &self,
    ) -> adam_channel::BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        self.1.fetch_add(1, Ordering::SeqCst);
        let sandbox = self.0.clone() as Arc<dyn SandboxSession>;
        Box::pin(async { Ok(Some(sandbox)) })
    }
    fn delete(
        &self,
        _options: SandboxDeleteOptions,
    ) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> adam_channel::BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn skill_handle(&self, _identifier: &str) -> Box<dyn SkillHandle> {
        unimplemented!("the checkout test never resolves a skill handle")
    }
}

/// The default handler must preserve the critical marker through its ordinary soft-failure path.
#[tokio::test]
async fn turn_started_stops_before_model_when_checkout_credential_authority_is_unverified() {
    let sandbox_restores = Arc::new(AtomicUsize::new(0));
    let head_sha = "c".repeat(40);
    let sandbox = mock_sandbox(|_| panic!("unverified checkout must not run any command"));
    let mut state = issue_state();
    state
        .as_object_mut()
        .unwrap()
        .insert("headSha".into(), json!(head_sha));
    let harness = event_harness_with_sandbox(
        GitHubChannelConfig {
            credentials: Some(app_credentials()),
            progress: Some(GitHubProgressConfig {
                reactions: Some(false),
            }),
            ..Default::default()
        },
        state,
        Some(
            Arc::new(MockSandboxAccess(sandbox.clone(), sandbox_restores.clone()))
                as Arc<dyn SandboxAccess>,
        ),
    );
    let error = (harness.events.turn_started.clone().unwrap())(
        event(json!({"sequence":0,"turnId":"t1"})),
        harness.context(),
        harness.session.clone(),
    )
    .await
    .unwrap_err();
    assert!(error.is::<adam_channel::ChannelBoundaryError>());
    assert!(
        error
            .to_string()
            .contains("verified clean credential state")
    );
    assert!(
        harness
            .channel
            .state
            .lock()
            .get("checkoutPath")
            .and_then(Value::as_str)
            .is_none()
    );
    assert_eq!(
        sandbox_restores.load(Ordering::SeqCst),
        0,
        "critical denial must precede provider restore/start"
    );
    assert!(sandbox.command_log.lock().is_empty());
}

fn queued_request(
    id: &str,
    prompt: &str,
    kind: adam_protocol::InputRequestKind,
) -> adam_protocol::InputRequest {
    event(
        json!({"requestId":id,"kind":kind,"prompt":prompt,"allowFreeform":false,
        "action":{"callId":id,"kind":"tool-call","toolName":"ask","input":{}}}),
    )
}

async fn refresh_queued_prompt(harness: &EventHarness) -> Result<(), crate::BoxError> {
    (harness.events.input_resolved.clone().unwrap())(
        event(json!({"resolutions":[],"sequence":0,"stepIndex":0,"turnId":"t1"})),
        harness.context(),
        harness.session.clone(),
    )
    .await
}

#[tokio::test]
async fn ordered_github_prompts_show_one_and_resume_after_budget_without_losing_state() {
    let server = comment_server(77).await;
    let harness = event_harness(
        GitHubChannelConfig {
            api: Some(empty_env_api(Some(&server))),
            credentials: Some(app_credentials()),
            ..Default::default()
        },
        issue_state(),
    );
    let a = queued_request(
        "a",
        "First question",
        adam_protocol::InputRequestKind::Question,
    );
    let b = queued_request(
        "b",
        "Second approval",
        adam_protocol::InputRequestKind::ToolApproval,
    );
    bind_prompts(&harness, vec![a.clone(), b.clone()]);
    refresh_queued_prompt(&harness).await.unwrap();
    // A successful acknowledgement survives the same typed state serialization used by defaults.
    let typed: crate::state::GitHubChannelState =
        serde_json::from_value(json!(harness.channel.state.lock().clone())).unwrap();
    *harness.channel.state.lock() = serde_json::to_value(typed)
        .unwrap()
        .as_object()
        .unwrap()
        .clone();
    refresh_queued_prompt(&harness).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    let budget = queued_request(
        "budget",
        "Budget permission",
        adam_protocol::InputRequestKind::SessionLimit,
    );
    bind_prompts(&harness, vec![a.clone(), b.clone(), budget]);
    refresh_queued_prompt(&harness).await.unwrap();
    bind_prompts(&harness, vec![a, b.clone()]);
    refresh_queued_prompt(&harness).await.unwrap();
    bind_prompts(&harness, vec![b]);
    refresh_queued_prompt(&harness).await.unwrap();
    let bodies: Vec<String> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| {
            r.body_json::<Value>().unwrap()["body"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        bodies,
        [
            "First question",
            "Budget permission",
            "First question",
            "Second approval"
        ]
    );
}

#[tokio::test]
async fn ordered_github_chunk_retry_never_repeats_an_acknowledged_comment() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for definite_rejection in [true, false] {
        let server = MockServer::start().await;
        let count = Arc::new(AtomicUsize::new(0));
        let sent = count.clone();
        Mock::given(any())
            .respond_with(
                move |_: &wiremock::Request| match sent.fetch_add(1, Ordering::SeqCst) {
                    1 => ResponseTemplate::new(if definite_rejection { 422 } else { 500 })
                        .set_body_json(json!({"message":"Validation Failed"})),
                    index => ResponseTemplate::new(201).set_body_json(json!({"id":index+1})),
                },
            )
            .mount(&server)
            .await;
        let harness = event_harness(
            GitHubChannelConfig {
                api: Some(empty_env_api(Some(&server))),
                credentials: Some(app_credentials()),
                ..Default::default()
            },
            issue_state(),
        );
        let body = format!(
            "{}b",
            "a".repeat(crate::limits::GITHUB_COMMENT_BODY_MAX_LENGTH)
        );
        bind_prompts(
            &harness,
            vec![queued_request(
                "long",
                &body,
                adam_protocol::InputRequestKind::Question,
            )],
        );
        assert_eq!(
            refresh_queued_prompt(&harness).await.is_ok(),
            definite_rejection
        );
        refresh_queued_prompt(&harness).await.unwrap();
        refresh_queued_prompt(&harness).await.unwrap();
        let bodies: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| {
                r.body_json::<Value>().unwrap()["body"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert_eq!(bodies.len(), if definite_rejection { 3 } else { 2 });
        assert_eq!(
            bodies[0],
            "a".repeat(crate::limits::GITHUB_COMMENT_BODY_MAX_LENGTH)
        );
        assert_eq!(bodies[1], "b");
        if definite_rejection {
            assert_eq!(bodies[2], "b");
        }
    }
}

#[tokio::test]
async fn ordered_github_unknown_or_missing_ack_stays_held_across_budget_preemption() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for missing_id in [false, true] {
        let server = MockServer::start().await;
        let count = Arc::new(AtomicUsize::new(0));
        let sent = count.clone();
        Mock::given(any())
            .respond_with(move |_: &wiremock::Request| {
                if sent.fetch_add(1, Ordering::SeqCst) == 0 {
                    if missing_id {
                        ResponseTemplate::new(201).set_body_json(json!({}))
                    } else {
                        ResponseTemplate::new(500).set_body_json(json!({"message":"uncertain"}))
                    }
                } else {
                    ResponseTemplate::new(201).set_body_json(json!({"id":9}))
                }
            })
            .mount(&server)
            .await;
        let harness = event_harness(
            GitHubChannelConfig {
                api: Some(empty_env_api(Some(&server))),
                credentials: Some(app_credentials()),
                ..Default::default()
            },
            issue_state(),
        );
        let a = queued_request(
            "a",
            "Possibly posted",
            adam_protocol::InputRequestKind::Question,
        );
        bind_prompts(&harness, vec![a.clone()]);
        assert!(refresh_queued_prompt(&harness).await.is_err());
        refresh_queued_prompt(&harness).await.unwrap();
        bind_prompts(
            &harness,
            vec![
                a.clone(),
                queued_request(
                    "budget",
                    "Budget",
                    adam_protocol::InputRequestKind::SessionLimit,
                ),
            ],
        );
        refresh_queued_prompt(&harness).await.unwrap();
        bind_prompts(&harness, vec![a]);
        refresh_queued_prompt(&harness).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }
}

#[tokio::test]
async fn ordered_github_missing_target_can_retry_after_local_configuration_repair() {
    let server = comment_server(77).await;
    let config = || GitHubChannelConfig {
        api: Some(empty_env_api(Some(&server))),
        credentials: Some(app_credentials()),
        ..Default::default()
    };
    let mut missing = issue_state();
    missing.as_object_mut().unwrap().remove("issueNumber");
    let harness = event_harness(config(), missing);
    let request = queued_request("a", "Prompt", adam_protocol::InputRequestKind::Question);
    bind_prompts(&harness, vec![request.clone()]);
    refresh_queued_prompt(&harness).await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    let mut repaired = json!(harness.channel.state.lock().clone());
    repaired["issueNumber"] = json!(5);
    let harness = event_harness(config(), repaired);
    bind_prompts(&harness, vec![request]);
    refresh_queued_prompt(&harness).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn proactive_receive_returns_delivery_and_forwards_schema_key_and_identity() {
    let channel = github_channel(GitHubChannelConfig {
        api: Some(empty_env_api(None)),
        credentials: Some(secret_credentials()),
        ..Default::default()
    });
    let schema = json!({"type":"object","properties":{"ok":{"type":"boolean"}}});
    for output_schema in [Some(schema.as_object().unwrap().clone()), None] {
        let runtime = Arc::new(RecordingRuntime::default());
        let auth: adam_protocol::SessionAuthContext = serde_json::from_value(json!({"attributes":{},"authenticator":"fixture","principalType":"user","principalId":"octocat"})).unwrap();
        let input = adam_channel::compiled_channel::ReceiveInput {
            history: Some(receive_imported_history()),
            context: Some(vec!["receiver caller context".into()]),
            title: Some("Receiver caller title".into()),
            message: "work".into(),
            target: json!({"owner":"fixture","repo":"repo","repositoryId":123,"issueNumber":5}),
            idempotency_key: Some("proactive-key".into()),
            auth: Some(auth.clone()),
            output_schema: output_schema.clone(),
        };
        let work = adam_channel::testing::fire_receive(&channel, "github", input, runtime.clone())
            .await
            .unwrap();
        assert_eq!(work.receipt().session_id, "session-1");
        let created = runtime.created.lock();
        assert_eq!(created.len(), 1);
        assert_eq!(
            created[0].input.context,
            Some(vec!["receiver caller context".into()])
        );
        assert_eq!(created[0].title.as_deref(), Some("Receiver caller title"));
        assert_eq!(created[0].input.history, Some(receive_imported_history()));
        assert_eq!(created[0].input.output_schema, output_schema);
        assert_eq!(created[0].idempotency_key.as_deref(), Some("proactive-key"));
        assert_eq!(created[0].auth, Some(auth));
        assert!(runtime.commands.lock().is_empty());
    }
}

fn receive_imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
    vec![
        adam_protocol::SessionHistoryMessage {
            id: Some("receiver-user".into()),
            role: adam_protocol::SessionHistoryRole::User,
            text: "prior receiver user".into(),
        },
        adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::Assistant,
            text: "prior receiver assistant".into(),
        },
    ]
}
