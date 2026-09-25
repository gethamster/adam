//! Port of eve's `public/channels/eve-forwarded-principal.integration.test.ts`:
//! `describe("eveChannel forwarded principal → runtime principal")`. Deeper than
//! `adam-channel-eve/tests/eve_channel/forwarded.rs`: it drives the `POST /eve/v1/session` route
//! through [`support::eve_harness::Harness`] and then feeds the captured `RouteSessionInput` into
//! [`build_run_context`], [`set_channel_context`], [`build_session_attributes`],
//! `adam_context::serialize::serialize_context` and
//! `adam_connections::principal::{resolve_connection_principal_in, principal_key}` — the same
//! chain a real run walks from route to connection authorization. The harness lives in
//! `adam-session`'s own tests (see `support::eve_harness`'s doc comment) rather than in
//! `adam-channel-eve`'s: `xtask check-deps`'s `CHANNEL_FORBIDDEN` rule bars a channel crate from
//! depending on `adam-session`/`adam-runtime` even as a dev-dependency, so the route firing and
//! the run-context assertions cannot share one crate's test binary the way `adam-channel-eve`'s
//! own single-crate ports do.
//!
//! this branch: eve's `ParentTraceContextKey` getter reports a synthesized `isRemote: true` field
//! that has no adam field (the same simplification documented on the `eve-session-routes.test.ts`
//! port, `adam-channel-eve/tests/eve_channel/session_routes.rs`), so the full-object comparison in
//! "preserves origin audience and ceiling across adapter-state persistence" compares every other
//! field and skips `isRemote`. eve's "ignores forwarded instrumentation without a delegated trace
//! parent" also asserts `options.channelMetadata` is undefined; adam's `RouteSessionInput` carries
//! no `channel_metadata` field at all (the dispatcher synthesizes it later, in
//! `RouteSessionInput::into_run_input`), so that half of the assertion has no target and is
//! dropped — the `parentTraceContext` half (the case's actual subject) still ports.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_channel::forwarded_principal::trusted_forwarders;
use adam_channel_eve::EveChannelInput;
use adam_connections::errors::is_connection_authorization_failed_error;
use adam_connections::principal::{principal_key, resolve_connection_principal_in};
use adam_context::ContextReaderExt as _;
use adam_context::keys::{
    AUTH_KEY, CONVERSATION_CONTEXT_KEY, INITIATOR_AUTH_KEY, PARENT_TRACE_CONTEXT_KEY,
    SESSION_TRACE_SEED_KEY,
};
use adam_context::serialize::serialize_context;
use adam_definitions::connection::{
    Authorization, ConnectionAuthError, ConnectionPrincipal, CredentialOwner, StaticAuthorization,
    TokenResult,
};
use adam_protocol::instrumentation::{
    ForwardedTraceAssertion, InstrumentationDecision, TraceContentCeiling,
};
use adam_protocol::{AuthAttributeValue, ChannelAudience, SessionAuthContext, SessionTraceContext};
use adam_runtime::attributes::EveAttributeValue;
use adam_session::channel_context::set_channel_context;
use adam_session::eve_workflow_attributes::build_session_attributes;
use adam_session::runtime_context::build_run_context;
use serde_json::{Value as JsonValue, json};

use support::eve_harness::{Harness, auth_context, into_run_input, returning};

fn router_caller() -> SessionAuthContext {
    auth_context(json!({
        "attributes": {},
        "authenticator": "oidc",
        "issuer": "https://oidc.vercel.com/acme",
        "principalId": "https://oidc.vercel.com/acme:owner:acme:project:router:environment:production",
        "principalType": "service",
        "subject": "owner:acme:project:router:environment:production",
    }))
}

fn forwarded_current() -> JsonValue {
    json!({
        "attributes": { "user_id": "U123" },
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U123",
        "principalType": "user",
        "subject": "U123",
    })
}

fn forwarded_initiator() -> JsonValue {
    json!({
        "attributes": {},
        "authenticator": "slack-webhook",
        "issuer": "slack",
        "principalId": "slack:U999",
        "principalType": "user",
        "subject": "U999",
    })
}

/// `principal` with `eve:forwarded-by` stamped to the router's principal id.
fn stamped(principal: JsonValue) -> SessionAuthContext {
    let mut principal = principal;
    principal["attributes"]["eve:forwarded-by"] = json!(router_caller().principal_id);
    auth_context(principal)
}

fn callback() -> JsonValue {
    json!({
        "callId": "call-1",
        "subagentName": "site-ops",
        "token": "parent-token",
        "url": "https://caller.example.com/eve/v1/callback/parent-token",
    })
}

fn datadog_authorization() -> Arc<dyn Authorization> {
    Arc::new(StaticAuthorization {
        credential_owner: CredentialOwner::User,
        display_name: None,
        connector: None,
        get_token: Arc::new(|_request| {
            Box::pin(async {
                Ok(TokenResult {
                    token: "t".into(),
                    expires_at: None,
                    provider_subject: None,
                })
            })
        }),
        evict: None,
    })
}

async fn bundle() -> adam_runtime::runtime_context_keys::CompiledBundle {
    support::bundle::install_bundle().await;
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap()
}

fn trusting(harness_auth: SessionAuthContext) -> EveChannelInput {
    EveChannelInput::new(vec![returning(harness_auth)])
}

/// "preserves origin audience and ceiling across adapter-state persistence"
#[tokio::test]
async fn preserves_origin_audience_and_ceiling_across_adapter_state_persistence() {
    let calls = Arc::new(AtomicUsize::new(0));
    let input = trusting(router_caller()).trusted_forwarders(trusted_forwarders({
        let calls = calls.clone();
        move |caller: SessionAuthContext, _assertion| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(caller.principal_id == router_caller().principal_id) }
        }
    }));
    let harness = Harness::new(input);

    let options = harness
        .create(
            &json!({
                "forwardedPrincipal": {
                    "current": forwarded_current(),
                    "initiator": forwarded_initiator(),
                },
                "callback": callback(),
                "message": "check my dashboards",
                "mode": "task",
            }),
            &[
                ("baggage", "vendor=value,eve.audience=private;ceiling=i1o0"),
                ("tracestate", &format!("eve={}", "2".repeat(16))),
                (
                    "traceparent",
                    &format!("00-{}-{}-01", "1".repeat(32), "3".repeat(16)),
                ),
            ],
        )
        .await;

    let run = into_run_input(options);
    let mut ctx = build_run_context(bundle().await, &run).unwrap();

    assert_eq!(
        ctx.get(&AUTH_KEY).cloned().flatten(),
        Some(stamped(forwarded_current()))
    );
    assert_eq!(
        ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
        Some(stamped(forwarded_initiator()))
    );
    assert_eq!(
        ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap().audience,
        ChannelAudience::Private
    );
    assert_eq!(
        ctx.get(&PARENT_TRACE_CONTEXT_KEY)
            .unwrap()
            .forwarded_trace_policy,
        Some(ForwardedTraceAssertion {
            ceiling: TraceContentCeiling {
                record_inputs: true,
                record_outputs: false,
            },
            origin_audience: ChannelAudience::Private,
        })
    );

    set_channel_context(
        &mut ctx,
        run.adapter
            .with_state(json!({ "persisted": true }).as_object().cloned().unwrap()),
    );
    assert_eq!(
        ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap().audience,
        ChannelAudience::Private
    );

    ctx.set(
        &SESSION_TRACE_SEED_KEY,
        SessionTraceContext {
            decision: Some(InstrumentationDecision::Record {
                record_inputs: true,
                record_outputs: false,
            }),
            forwarded_trace_policy: Some(ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: false,
                },
                origin_audience: ChannelAudience::Private,
            }),
            span_id: "2".repeat(16),
            trace_flags: 1,
            trace_id: "1".repeat(32),
        },
    );
    let serialized = serialize_context(&ctx).unwrap();
    assert_eq!(
        serialized["eve.sessionTraceSeed"]["decision"],
        json!({ "action": "record", "recordInputs": true, "recordOutputs": false })
    );
    assert_eq!(
        serialized["eve.sessionTraceSeed"]["forwardedTracePolicy"],
        json!({
            "ceiling": { "recordInputs": true, "recordOutputs": false },
            "originAudience": "private",
        })
    );
    assert_eq!(
        build_session_attributes(&serialized)["$eve.is_trace_content_visible"],
        EveAttributeValue::Bool(false)
    );

    // eve's `isRemote: true` marker has no adam field; every other field of the original
    // (unchanged) parent trace context is compared instead.
    let parent_trace_context = ctx.get(&PARENT_TRACE_CONTEXT_KEY).unwrap();
    assert_eq!(parent_trace_context.decision, None);
    assert_eq!(
        parent_trace_context.forwarded_trace_policy,
        Some(ForwardedTraceAssertion {
            ceiling: TraceContentCeiling {
                record_inputs: true,
                record_outputs: false,
            },
            origin_audience: ChannelAudience::Private,
        })
    );
    assert_eq!(parent_trace_context.span_id, "2".repeat(16));
    assert_eq!(parent_trace_context.trace_flags, 1);
    assert_eq!(parent_trace_context.trace_id, "1".repeat(32));

    let current = ctx.get(&AUTH_KEY).cloned().flatten().unwrap();
    assert_eq!(
        current.attributes.get("eve:forwarded-by"),
        Some(&AuthAttributeValue::One(router_caller().principal_id))
    );
    assert_eq!(
        current.attributes.get("user_id"),
        Some(&AuthAttributeValue::One("U123".to_string()))
    );
    assert_eq!(current.principal_id, "slack:U123");
    assert_eq!(current.principal_type, "user");
    let initiator = ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten().unwrap();
    assert_eq!(
        initiator.attributes.get("eve:forwarded-by"),
        Some(&AuthAttributeValue::One(router_caller().principal_id))
    );

    let authorization = datadog_authorization();
    let principal =
        resolve_connection_principal_in("datadog", authorization.as_ref(), Some(&ctx)).unwrap();
    let ConnectionPrincipal::User {
        id,
        issuer,
        attributes,
    } = &principal
    else {
        panic!("expected a user principal");
    };
    assert_eq!(id, "slack:U123");
    assert_eq!(issuer.as_deref(), Some("slack"));
    assert_eq!(
        attributes.as_ref().unwrap().get("eve:forwarded-by"),
        Some(&AuthAttributeValue::One(router_caller().principal_id))
    );
    assert_eq!(
        attributes.as_ref().unwrap().get("user_id"),
        Some(&AuthAttributeValue::One("U123".to_string()))
    );
    // The audit attribute never enters Connect token-cache keying.
    assert_eq!(
        principal_key(&principal),
        r#"["user","slack","slack:U123"]"#
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// "keeps malformed or mixed-version baggage metadata-only" (`.each` over two baggage strings)
#[tokio::test]
async fn keeps_malformed_or_mixed_version_baggage_metadata_only() {
    for baggage in ["eve.audience=public;ceiling=i1", "eve.audience=public"] {
        let input = trusting(router_caller())
            .trusted_forwarders(trusted_forwarders(|_, _| async { Ok(true) }));
        let harness = Harness::new(input);
        let options = harness
            .create(
                &json!({
                    "forwardedPrincipal": { "current": forwarded_current() },
                    "callback": callback(),
                    "message": "check my dashboards",
                    "mode": "task",
                }),
                &[
                    ("baggage", baggage),
                    (
                        "traceparent",
                        &format!("00-{}-{}-01", "1".repeat(32), "2".repeat(16)),
                    ),
                ],
            )
            .await;

        let run = into_run_input(options);
        let ctx = build_run_context(bundle().await, &run).unwrap();
        assert_eq!(
            ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap().audience,
            ChannelAudience::Unknown,
            "{baggage}"
        );
        assert_eq!(
            ctx.get(&PARENT_TRACE_CONTEXT_KEY)
                .unwrap()
                .forwarded_trace_policy,
            Some(ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: false,
                    record_outputs: false,
                },
                origin_audience: ChannelAudience::Unknown,
            }),
            "{baggage}"
        );
    }
}

/// "ignores a ceiling that disagrees with unsampled trace flags"
#[tokio::test]
async fn ignores_a_ceiling_that_disagrees_with_unsampled_trace_flags() {
    let input =
        trusting(router_caller()).trusted_forwarders(trusted_forwarders(|_, _| async { Ok(true) }));
    let harness = Harness::new(input);
    let options = harness
        .create(
            &json!({
                "forwardedPrincipal": { "current": forwarded_current() },
                "callback": callback(),
                "message": "check my dashboards",
                "mode": "task",
            }),
            &[
                ("baggage", "eve.audience=private;ceiling=i1o1"),
                (
                    "traceparent",
                    &format!("00-{}-{}-00", "1".repeat(32), "2".repeat(16)),
                ),
            ],
        )
        .await;

    assert!(
        options
            .parent_trace_context
            .as_ref()
            .unwrap()
            .forwarded_trace_policy
            .is_none()
    );
}

/// "ignores public audience baggage without an accepted forwarded principal"
#[tokio::test]
async fn ignores_public_audience_baggage_without_an_accepted_forwarded_principal() {
    let input =
        trusting(router_caller()).trusted_forwarders(trusted_forwarders(|_, _| async { Ok(true) }));
    let harness = Harness::new(input);
    let options = harness
        .create(
            &json!({
                "callback": callback(),
                "message": "check my dashboards",
                "mode": "task",
            }),
            &[
                ("baggage", "eve.audience=public;ceiling=i1o1"),
                (
                    "traceparent",
                    &format!("00-{}-{}-01", "1".repeat(32), "2".repeat(16)),
                ),
            ],
        )
        .await;

    let run = into_run_input(options);
    let ctx = build_run_context(bundle().await, &run).unwrap();
    assert_eq!(
        ctx.get(&CONVERSATION_CONTEXT_KEY).unwrap().audience,
        ChannelAudience::Unknown
    );
}

/// "resolves the transport service principal (and fails Connect) without forwarding"
#[tokio::test]
async fn resolves_the_transport_service_principal_and_fails_connect_without_forwarding() {
    let input =
        trusting(router_caller()).trusted_forwarders(trusted_forwarders(|_, _| async { Ok(true) }));
    let harness = Harness::new(input);
    let options = harness
        .create(
            &json!({ "message": "check my dashboards", "mode": "task" }),
            &[],
        )
        .await;

    let run = into_run_input(options);
    let ctx = build_run_context(bundle().await, &run).unwrap();

    assert_eq!(ctx.get(&AUTH_KEY).cloned().flatten(), Some(router_caller()));
    assert_eq!(
        ctx.get(&INITIATOR_AUTH_KEY).cloned().flatten(),
        Some(router_caller())
    );

    let authorization = datadog_authorization();
    let failure = resolve_connection_principal_in("datadog", authorization.as_ref(), Some(&ctx))
        .expect_err("no user principal to resolve");
    assert!(is_connection_authorization_failed_error(&failure));
    match &failure {
        ConnectionAuthError::Failed(error) => {
            assert_eq!(error.reason.as_deref(), Some("principal_required"));
        }
        other => panic!("expected a Failed connection auth error, got {other:?}"),
    }
}

/// "ignores forwarded instrumentation without a delegated trace parent"
#[tokio::test]
async fn ignores_forwarded_instrumentation_without_a_delegated_trace_parent() {
    let input =
        trusting(router_caller()).trusted_forwarders(trusted_forwarders(|_, _| async { Ok(true) }));
    let harness = Harness::new(input);
    let options = harness
        .create(
            &json!({
                "forwardedPrincipal": { "current": forwarded_current() },
                "message": "check my dashboards",
                "mode": "task",
            }),
            &[
                ("baggage", "eve.audience=public;ceiling=i1o1"),
                (
                    "traceparent",
                    &format!("00-{}-{}-01", "1".repeat(32), "2".repeat(16)),
                ),
            ],
        )
        .await;

    assert!(options.parent_trace_context.is_none());
}
