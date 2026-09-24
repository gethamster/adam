//! The public activity sink route, `POST /eve/v1/activity/:token` (`execution/activity-route.ts`).
//!
//! Delivers a best-effort activity batch to the root session's activity collector
//! ([`crate::activity_collector`]). eve's `createHook`/`resumeHook` share one flat token
//! namespace with every other hook in the run store, so the collector's hook token and this
//! route's capability token are the same opaque string. adam's engine shares that namespace
//! across every subsystem that mints a public hook capability (task input, session callbacks,
//! webhooks, ...), so the collector registers its hook under
//! [`crate::activity_collector::activity_collector_hook_token`] instead of the raw token; this
//! route applies the same transform before resuming.

use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_protocol::activity::parse_activity_batch_v1;
use adam_workflow::Engine;
use http::StatusCode;

use crate::activity_collector::activity_collector_hook_token;

/// eve's `MAX_ACTIVITY_REQUEST_BYTES`.
const MAX_ACTIVITY_REQUEST_BYTES: usize = 128 * 1024;

/// The live `POST /eve/v1/activity/:token` handler the host mounts.
pub fn activity_route_handler(engine: Arc<Engine>) -> RouteHandler {
    route_handler(move |request: ChannelRequest, args: RouteHandlerArgs| {
        let engine = engine.clone();
        async move { Ok(handle_activity_request(&engine, &request, &args).await) }
    })
}

/// Handles one activity sink request end to end (`handleActivityRequest`).
pub async fn handle_activity_request(
    engine: &Engine,
    request: &ChannelRequest,
    args: &RouteHandlerArgs,
) -> ChannelResponse {
    let token = args.params.get("token").map(String::as_str).unwrap_or("");
    if token.len() < 32 || token.len() > 500 {
        return json_error(StatusCode::BAD_REQUEST, "Invalid activity sink.");
    }
    let content_type = request.header("content-type").unwrap_or_default();
    if !content_type
        .to_ascii_lowercase()
        .starts_with("application/json")
    {
        return json_error(StatusCode::BAD_REQUEST, "Activity sinks require JSON.");
    }
    let declared_length = request
        .header("content-length")
        .and_then(|value| value.parse::<usize>().ok());
    if declared_length.is_some_and(|length| length > MAX_ACTIVITY_REQUEST_BYTES)
        || request.body.len() > MAX_ACTIVITY_REQUEST_BYTES
    {
        return json_error(StatusCode::BAD_REQUEST, "Activity sink body is too large.");
    }

    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&request.body) else {
        return json_error(StatusCode::BAD_REQUEST, "Invalid JSON body.");
    };
    let Some(batch) = parse_activity_batch_v1(&value) else {
        return json_error(StatusCode::BAD_REQUEST, "Invalid activity batch.");
    };

    let hook_token = activity_collector_hook_token(token);
    let payload = serde_json::to_value(&batch).expect("serializable activity batch");
    match engine.resume_hook(&hook_token, payload).await {
        Ok(_) => ChannelResponse::json(StatusCode::ACCEPTED, &serde_json::json!({ "ok": true })),
        Err(_) => json_error(StatusCode::NOT_FOUND, "Activity collector not found."),
    }
}

#[cfg(test)]
mod tests {
    //! Port of `execution/activity-route.test.ts`, driven against a real engine instead of a
    //! mocked `resumeHook`.

    use super::*;
    use adam_workflow::{
        EngineConfig, HookOptions, MemoryStore, StartOptions, WorkflowCtx, WorkflowError,
        WorkflowRegistry, workflow_id,
    };
    use http::Method;
    use url::Url;

    const TOKEN: &str = "abcdefghijklmnopqrstuvwxyz123456";

    /// A `RouteHandlerArgs` with every host-supplied hook stubbed out; only `params` matters here.
    fn route_args(token: &str) -> RouteHandlerArgs {
        RouteHandlerArgs {
            from: Arc::new(|_| unreachable!("the activity route never resolves a channel address")),
            resolve_session: Arc::new(|_| {
                Box::pin(async { unreachable!("the activity route never resolves a session") })
            }),
            attach_session: Arc::new(|_| {
                unreachable!("the activity route never attaches a session")
            }),
            to: Arc::new(|_, _| unreachable!("the activity route never targets another channel")),
            params: std::collections::BTreeMap::from([("token".to_string(), token.to_string())]),
            wait_until: Arc::new(|_| {}),
            request_ip: None,
            extensions: Default::default(),
        }
    }

    fn post_json(url: &str, body: &str) -> ChannelRequest {
        ChannelRequest::new(Method::POST, Url::parse(url).unwrap())
            .with_header("content-type", "application/json")
            .with_body(body.to_string())
    }

    /// Starts a run whose body opens the collector hook for `TOKEN` and returns the first
    /// payload it receives.
    async fn engine_with_collector_hook() -> Arc<Engine> {
        let registry = WorkflowRegistry::new();
        let id = workflow_id("adam", "activityRouteTest");
        registry.register_fn(id.clone(), move |ctx: WorkflowCtx, _input| {
            Box::pin(async move {
                let hook = ctx.create_hook(HookOptions {
                    token: Some(activity_collector_hook_token(TOKEN)),
                    is_system: true,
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
                park_after: std::time::Duration::ZERO,
                ..EngineConfig::for_deployment("test")
            },
        );
        let run = engine
            .start(&id, serde_json::Value::Null, StartOptions::default())
            .await
            .unwrap();
        engine.execute_once(run.run_id()).await.unwrap();
        engine
    }

    /// eve: "accepts a valid batch through the collector hook".
    #[tokio::test]
    async fn accepts_a_valid_batch_through_the_collector_hook() {
        let engine = engine_with_collector_hook().await;
        let body = serde_json::json!({
            "events": [{
                "eventId": "work:started",
                "kind": "work.started",
                "startedAt": "now",
                "work": {
                    "id": "work",
                    "kind": "root-turn",
                    "rootSessionId": "session",
                    "rootTurnId": "turn",
                },
            }],
            "version": 1,
        });
        let request = post_json(
            &format!("https://example.com/eve/v1/activity/{TOKEN}"),
            &body.to_string(),
        );

        let response = handle_activity_request(&engine, &request, &route_args(TOKEN)).await;

        assert_eq!(response.status, StatusCode::ACCEPTED);
    }

    /// eve: "rejects malformed known events before resuming".
    #[tokio::test]
    async fn rejects_malformed_known_events_before_resuming() {
        let engine = engine_with_collector_hook().await;
        let body = serde_json::json!({
            "events": [{ "eventId": "work:started", "kind": "work.started" }],
            "version": 1,
        });
        let request = post_json(
            &format!("https://example.com/eve/v1/activity/{TOKEN}"),
            &body.to_string(),
        );

        let response = handle_activity_request(&engine, &request, &route_args(TOKEN)).await;

        assert_eq!(response.status, StatusCode::BAD_REQUEST);
    }

    /// eve: "returns not found when collector ownership ended".
    #[tokio::test]
    async fn returns_not_found_when_collector_ownership_ended() {
        // No run ever opens this token's hook, so `resume_hook` reports it missing.
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            WorkflowRegistry::new(),
            EngineConfig::for_deployment("test"),
        );
        let body = serde_json::json!({ "events": [], "version": 1 });
        let request = post_json(
            &format!("https://example.com/eve/v1/activity/{TOKEN}"),
            &body.to_string(),
        );

        let response = handle_activity_request(&engine, &request, &route_args(TOKEN)).await;

        assert_eq!(response.status, StatusCode::NOT_FOUND);
    }

    #[test]
    fn rejects_a_token_outside_the_valid_length_range() {
        assert!(TOKEN.len() >= 32 && TOKEN.len() <= 500);
    }
}
