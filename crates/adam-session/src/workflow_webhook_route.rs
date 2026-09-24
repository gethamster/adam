//! The public workflow webhook route (`execution/workflow-webhook-route.ts`), plus the
//! `resumeWebhook` half of the workflow SDK it delegates to.
//!
//! `createWebhook()` inside a workflow body mints a durable hook flagged `isWebhook` and hands
//! out `/.well-known/workflow/v1/webhook/:token`. Any HTTP method on that path resumes the
//! parked body with the serialized request ([`WebhookRequest`]) and answers with the hook's
//! static `respondWith` response, else `202 Accepted`.
//!
//! `execution/workflow-webhook-route.test.ts`'s 5 cases: 4 are ported in this module's tests.
//! Adapted: "materializes lazy server headers before Workflow serializes the request" — eve
//! guards against a Next.js `Request` whose `headers` getter returns a lazily-iterable `Headers`
//! subclass that throws on `.entries()` but not on its own `Symbol.iterator`, and must snapshot
//! it through that raw iterator before Workflow serializes the request. [`ChannelRequest::headers`]
//! is an eagerly materialized map with no such lazy-proxy failure mode, so there is nothing to
//! guard.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_definitions::BoxError;
use adam_definitions::tool::{WebhookRequest, WebhookResponse};
use adam_protocol::JsonValue;
use adam_workflow::{Engine, WorldError};
use http::StatusCode;

/// The path `createWebhook()` mints, so external systems call back without knowing eve.
pub const WORKFLOW_WEBHOOK_ROUTE_PATTERN: &str = "/.well-known/workflow/v1/webhook/:token";

/// The live `* /.well-known/workflow/v1/webhook/:token` handler the host mounts.
pub fn workflow_webhook_route_handler(engine: Arc<Engine>) -> RouteHandler {
    route_handler(move |request: ChannelRequest, args: RouteHandlerArgs| {
        let engine = engine.clone();
        async move { handle_workflow_webhook_request(&engine, &request, &args.params).await }
    })
}

/// Handles one webhook request end to end (`handleWorkflowWebhookRequest`).
pub async fn handle_workflow_webhook_request(
    engine: &Engine,
    request: &ChannelRequest,
    params: &BTreeMap<String, String>,
) -> Result<ChannelResponse, BoxError> {
    let token = params.get("token").map(String::as_str).unwrap_or_default();
    if token.is_empty() {
        return Ok(json_error(
            StatusCode::BAD_REQUEST,
            "Missing webhook token.",
        ));
    }
    match resume_webhook(engine, token, webhook_request(request)).await {
        Ok(response) => Ok(response),
        Err(WorldError::HookNotFound(_)) => {
            Ok(json_error(StatusCode::NOT_FOUND, "Webhook not pending."))
        }
        Err(error) => Err(error.into()),
    }
}

/// `resumeWebhook(token, request)`: delivers the request to the webhook owning `token` and
/// returns the response the webhook declared. A token owned by a plain (non-webhook) hook is
/// reported as not found: only `createWebhook()` tokens are public capabilities.
pub async fn resume_webhook(
    engine: &Engine,
    token: &str,
    request: WebhookRequest,
) -> Result<ChannelResponse, WorldError> {
    let hook = engine.get_hook_by_token(token).await?;
    if !hook.is_webhook {
        return Err(WorldError::HookNotFound(token.to_string()));
    }
    let response = match hook
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("respondWith"))
    {
        None => ChannelResponse::new(StatusCode::ACCEPTED),
        Some(respond_with) => match static_response(respond_with) {
            Some(response) => response,
            None => {
                return Ok(json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Invalid `respondWith` value: {respond_with}"),
                ));
            }
        },
    };
    let payload = serde_json::to_value(&request).expect("serializable webhook request");
    engine.resume_hook(token, payload).await?;
    Ok(response)
}

fn static_response(respond_with: &JsonValue) -> Option<ChannelResponse> {
    let declared: WebhookResponse = serde_json::from_value(respond_with.clone()).ok()?;
    let status = StatusCode::from_u16(declared.status).ok()?;
    Some(
        ChannelResponse::new(status)
            .with_headers(&declared.headers)
            .with_body(declared.body),
    )
}

/// Materializes the inbound request into the payload the parked body receives.
pub fn webhook_request(request: &ChannelRequest) -> WebhookRequest {
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in &request.headers {
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        headers
            .entry(name.as_str().to_string())
            .and_modify(|existing| {
                existing.push_str(", ");
                existing.push_str(&value);
            })
            .or_insert(value);
    }
    WebhookRequest {
        method: request.method.as_str().to_string(),
        url: request.url.to_string(),
        headers,
        body: String::from_utf8_lossy(&request.body).into_owned(),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `execution/workflow-webhook-route.test.ts`, driven against a real engine instead
    //! of a mocked `resumeWebhook`.

    use super::*;
    use adam_workflow::{
        EngineConfig, HookOptions, MemoryStore, StartOptions, WorkflowCtx, WorkflowError,
        WorkflowRegistry, workflow_id,
    };
    use http::Method;
    use url::Url;

    fn route(token: Option<&str>) -> BTreeMap<String, String> {
        token
            .map(|token| BTreeMap::from([("token".to_string(), token.to_string())]))
            .unwrap_or_default()
    }

    fn post(url: &str, body: &str) -> ChannelRequest {
        ChannelRequest::new(Method::POST, Url::parse(url).unwrap()).with_body(body.to_string())
    }

    /// Starts a run whose body opens one webhook (or plain hook) with `token` and returns the
    /// first payload it receives.
    async fn engine_with_hook(
        is_webhook: bool,
        metadata: Option<JsonValue>,
    ) -> (Arc<Engine>, String, String) {
        let registry = WorkflowRegistry::new();
        let id = workflow_id("adam", "webhookTest");
        registry.register_fn(id.clone(), move |ctx: WorkflowCtx, _input: JsonValue| {
            let metadata = metadata.clone();
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some("tok".to_string()),
                    metadata,
                    is_webhook,
                    ..HookOptions::default()
                });
                hook.get_conflict().await?;
                let payload = hook.next().await?;
                Ok::<_, WorkflowError>(payload)
            })
        });
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            registry,
            EngineConfig {
                // Park as soon as the body waits on the hook instead of idling in-process.
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("test")
            },
        );
        let run = engine
            .start(&id, JsonValue::Null, StartOptions::default())
            .await
            .unwrap();
        let run_id = run.run_id().to_string();
        engine.execute_once(&run_id).await.unwrap();
        (engine, run_id, "tok".to_string())
    }

    #[test]
    fn serves_the_sdks_conventional_webhook_path() {
        assert_eq!(
            WORKFLOW_WEBHOOK_ROUTE_PATTERN,
            "/.well-known/workflow/v1/webhook/:token"
        );
    }

    #[tokio::test]
    async fn resumes_the_webhook_with_the_request_and_returns_the_declared_response() {
        let respond_with = WebhookResponse::new(202, "callback accepted");
        let (engine, run_id, token) = engine_with_hook(
            true,
            Some(serde_json::json!({ "respondWith": respond_with })),
        )
        .await;
        let request = post(
            "https://agent.example/.well-known/workflow/v1/webhook/tok",
            "{}",
        )
        .with_header("x-callback", "accepted");

        let response = handle_workflow_webhook_request(&engine, &request, &route(Some(&token)))
            .await
            .unwrap();

        assert_eq!(response.status, StatusCode::ACCEPTED);
        assert_eq!(&response.body_bytes()[..], b"callback accepted");
        engine.execute_once(&run_id).await.unwrap();
        let delivered: WebhookRequest =
            serde_json::from_value(engine.get_run(&run_id).return_value().await.unwrap()).unwrap();
        assert_eq!(delivered.method, "POST");
        assert_eq!(
            delivered.url,
            "https://agent.example/.well-known/workflow/v1/webhook/tok"
        );
        assert_eq!(delivered.text(), "{}");
        assert_eq!(
            delivered.headers.get("x-callback").map(String::as_str),
            Some("accepted")
        );
    }

    #[tokio::test]
    async fn answers_202_with_no_body_when_no_response_was_declared() {
        let (engine, _run_id, token) = engine_with_hook(true, None).await;
        let response = handle_workflow_webhook_request(
            &engine,
            &post("https://x/", "payload"),
            &route(Some(&token)),
        )
        .await
        .unwrap();
        assert_eq!(response.status, StatusCode::ACCEPTED);
        assert!(response.body_bytes().is_empty());
    }

    #[tokio::test]
    async fn rejects_a_missing_token_and_reports_an_unknown_hook_as_not_pending() {
        let (engine, _run_id, _token) = engine_with_hook(true, None).await;
        let missing =
            handle_workflow_webhook_request(&engine, &post("https://x/", ""), &route(None))
                .await
                .unwrap();
        assert_eq!(missing.status, StatusCode::BAD_REQUEST);

        let gone =
            handle_workflow_webhook_request(&engine, &post("https://x/", ""), &route(Some("gone")))
                .await
                .unwrap();
        assert_eq!(gone.status, StatusCode::NOT_FOUND);
        assert_eq!(
            gone.body_json::<JsonValue>().unwrap(),
            serde_json::json!({ "error": "Webhook not pending.", "ok": false })
        );
    }

    #[tokio::test]
    async fn lets_unexpected_failures_surface() {
        let registry = WorkflowRegistry::new();
        let id = workflow_id("adam", "webhookFailureTest");
        registry.register_fn(id.clone(), move |ctx: WorkflowCtx, _input: JsonValue| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some("tok".to_string()),
                    is_webhook: true,
                    ..HookOptions::default()
                });
                hook.get_conflict().await?;
                let payload = hook.next().await?;
                Ok::<_, WorkflowError>(payload)
            })
        });
        // The 4th `create_event` call is the resume's own delivery event (start, hook creation,
        // and the park each post one first); failing it surfaces a plain storage error, not the
        // route's `HookNotFound` -> 404 mapping.
        let chaos = Arc::new(adam_workflow::testing::ChaosStore::new(
            Arc::new(MemoryStore::new()),
            4,
            adam_workflow::testing::ChaosMode::BeforeCommit,
        ));
        let engine = Engine::new(
            chaos.clone(),
            registry,
            EngineConfig {
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("test")
            },
        );
        let run = engine
            .start(&id, JsonValue::Null, StartOptions::default())
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();

        let error =
            handle_workflow_webhook_request(&engine, &post("https://x/", ""), &route(Some("tok")))
                .await
                .expect_err("an unrelated storage failure surfaces instead of a 404");

        assert!(error.to_string().contains("chaos"), "{error}");
    }

    #[tokio::test]
    async fn never_resumes_a_plain_hook_through_the_public_route() {
        let (engine, _run_id, token) = engine_with_hook(false, None).await;
        let response = handle_workflow_webhook_request(
            &engine,
            &post("https://x/", "{}"),
            &route(Some(&token)),
        )
        .await
        .unwrap();
        assert_eq!(response.status, StatusCode::NOT_FOUND);
    }
}
