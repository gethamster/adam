//! Port of eve's `test/scenarios/cross-channel-receive.scenario.test.ts` ("cross-channel receive
//! end-to-end"): a two-channel agent is compiled to disk ([`common::disk_app`]), its resolved
//! bundle keeps each channel's `definition` reference, and `ctx.to(channel, target).send(...)`
//! routes to the target channel's `receive` with the target's continuation-token namespace.
//!
//! eve's webhook module imports the target channel module's default export; here the webhook
//! route captures the same linked `define_channel` value the target module exports. eve's
//! capturing runtime is `adam_channel::testing::RecordingRuntime` with no session owning any
//! address, so each send starts a run whose input it records.

mod common;

use std::sync::Arc;

use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::{ChannelSendOptions, create_channel_operations};
use adam_channel::compiled_channel::Channel;
use adam_channel::cross_channel_receive::{
    CrossChannelSendOptions, create_cross_channel_to_fn, to_cross_channel_targets,
};
use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{RouteHandlerArgs, post};
use adam_channel::runtime::SharedRuntime;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel::testing::RecordingRuntime;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_protocol::SessionAuthContext;
use adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle;
use adam_runtime::runtime_session::with_runtime_session;
use common::disk_app::App;
use http::{Method, StatusCode};
use serde_json::{Value, json};

const PACKAGE_NAME: &str = "cross-channel-receive-test-agent";

/// eve's `TARGET_CHANNEL`: an `http` channel whose `receive` starts a session at
/// `target:<sessionId>`.
fn target_channel() -> Channel {
    define_channel(
        ChannelDefinition::<()>::new(vec![post("/target", |_request, _args| async {
            Ok(ChannelResponse::text(StatusCode::OK, "ok"))
        })])
        .kind_hint("http")
        .receive(|input, ctx| async move {
            let session_id = input.target["sessionId"]
                .as_str()
                .unwrap_or("default")
                .to_string();
            ctx.from(&format!("target:{session_id}"))?
                .send_delivery(
                    input.message,
                    ChannelSendOptions {
                        context: input.context,
                        history: input.history,
                        title: input.title,
                        output_schema: input.output_schema,
                        idempotency_key: input.idempotency_key,

                        auth: input.auth,
                        ..Default::default()
                    },
                )
                .await
        }),
    )
}

/// eve's `WEBHOOK_CHANNEL`: `POST /webhook` sends the body's message to `target` through
/// `args.to(target, { sessionId })`.
fn webhook_channel(target: Channel) -> Channel {
    define_channel(
        ChannelDefinition::<()>::new(vec![post(
            "/webhook",
            move |request: ChannelRequest, args: RouteHandlerArgs| {
                let target = target.clone();
                async move {
                    let body: Value = request.json()?;
                    let auth: Option<SessionAuthContext> =
                        serde_json::from_value(body["auth"].clone()).ok();
                    let session = (args.to)(&*target, json!({ "sessionId": body["sessionId"] }))?
                        .send(
                            body["message"].as_str().unwrap_or_default().to_string(),
                            CrossChannelSendOptions {
                                history: None,
                                context: None,
                                title: None,
                                output_schema: None,
                                idempotency_key: None,
                                auth,
                                turn_policy: None,
                                task_delivery_policy: None,
                            },
                        )
                        .await?;
                    Ok(ChannelResponse::json(
                        StatusCode::OK,
                        &json!({ "ok": true, "sessionId": session.receipt().session_id }),
                    ))
                }
            },
        )])
        .kind_hint("http"),
    )
}

fn agent() -> Export {
    Export::Agent(Arc::new(AgentDefinition::new("openai/gpt-5.4")))
}

fn incident_auth() -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes": { "incidentReference": "INC-99" },
        "authenticator": "incidentio",
        "principalId": "actor",
        "principalType": "service",
    }))
    .unwrap()
}

#[tokio::test]
async fn dispatches_to_the_target_via_the_resolved_bundle_and_namespaces_the_continuation_token_to_the_target_channel()
 {
    let target = target_channel();
    let app = App::new(PACKAGE_NAME)
        .module("agent.mjs", agent())
        .file("instructions.md", "test agent\n")
        .module(
            "channels/webhook.mjs",
            Export::Channel(webhook_channel(target.clone())),
        )
        .module("channels/target.mjs", Export::Channel(target.clone()));
    app.compile();

    let source = app.source();
    let bundle = with_runtime_session(app.session(), async move {
        get_compiled_runtime_agent_bundle(&source, None)
            .await
            .unwrap()
    })
    .await;
    let channels = &bundle.graph.root.channels;
    let resolved_target = channels
        .iter()
        .find(|channel| channel.name == "target")
        .expect("the target channel");
    let webhook = channels
        .iter()
        .find(|channel| channel.name == "webhook")
        .expect("the webhook channel");
    assert!(resolved_target.definition.is_some());
    assert!(resolved_target.receive.is_some());

    let runtime = Arc::new(RecordingRuntime::unowned());
    let shared: SharedRuntime = runtime.clone();
    let to = create_cross_channel_to_fn(shared.clone(), to_cross_channel_targets(channels));
    let definition = resolved_target.definition.clone().unwrap();

    let session = to(&*definition, json!({ "sessionId": "scenario-123" }))
        .unwrap()
        .send(
            "incident triggered",
            CrossChannelSendOptions {
                history: None,
                context: None,
                title: None,
                output_schema: None,
                idempotency_key: None,
                auth: Some(incident_auth()),
                turn_policy: None,
                task_delivery_policy: None,
            },
        )
        .await
        .unwrap();

    let created = runtime.created.lock().clone();
    assert_eq!(session.receipt().session_id, "session-1");
    assert_eq!(created.len(), 1);
    // The target's raw token "target:scenario-123" is namespaced by the target channel name.
    assert_eq!(
        created[0].continuation_token.as_deref(),
        Some("target:target:scenario-123")
    );
    assert_eq!(created[0].auth, Some(incident_auth()));
    assert_eq!(created[0].adapter.kind, "http");

    // The webhook route reaches the same target through `args.to`.
    let operations = create_channel_operations(ChannelAddressInput {
        adapter: webhook.adapter.clone().unwrap(),
        channel_name: "webhook".into(),
        metadata: None,
        runtime: shared.clone(),
        turn_policy: None,
        task_delivery_policy: None,
    });
    let args = RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session,
        attach_session: create_attach_session_fn(shared, SessionHandleMetadata::default()),
        to,
        params: Default::default(),
        wait_until: Arc::new(|_| {}),
        request_ip: None,
        extensions: Default::default(),
    };
    let mut request =
        ChannelRequest::new(Method::POST, "http://localhost/webhook".parse().unwrap());
    request.body = serde_json::to_vec(&json!({
        "message": "incident follow-up",
        "sessionId": "scenario-456",
        "auth": incident_auth(),
    }))
    .unwrap()
    .into();
    let handler = webhook.handler.clone().expect("the webhook route handler");
    let response = handler(request, args).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&response.body_bytes()).unwrap(),
        json!({ "ok": true, "sessionId": "session-1" })
    );
    assert_eq!(
        runtime.created.lock()[1].continuation_token.as_deref(),
        Some("target:target:scenario-456")
    );
}

#[tokio::test]
async fn throws_when_the_passed_channel_reference_is_not_registered_in_this_agent() {
    let app = App::new(PACKAGE_NAME)
        .module("agent.mjs", agent())
        .file("instructions.md", "test agent\n")
        .module("channels/target.mjs", Export::Channel(target_channel()));
    app.compile();

    let source = app.source();
    let bundle = with_runtime_session(app.session(), async move {
        get_compiled_runtime_agent_bundle(&source, None)
            .await
            .unwrap()
    })
    .await;
    let to = create_cross_channel_to_fn(
        Arc::new(RecordingRuntime::unowned()),
        to_cross_channel_targets(&bundle.graph.root.channels),
    );
    let stranger = define_channel(ChannelDefinition::<()>::new(vec![]).kind_hint("x"));

    let Err(error) = to(&*stranger, json!({})) else {
        panic!("an unregistered channel reference is rejected");
    };
    assert!(
        error.to_string().contains("not registered in this agent"),
        "{error}"
    );
}
