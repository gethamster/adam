use std::collections::BTreeMap;
use std::sync::Arc;

use adam_channel::BoxError;
use adam_channel::http::ChannelRequest;
use adam_channel::invocation::{
    InvocationReadable, InvocationRun, InvocationRunError, InvocationRuns, invocation_owner_key,
};
use adam_channel_eve::{EveChannelInput, EveMessageResult};
use adam_protocol::routes::EVE_SUBAGENT_STREAM_ROUTE_PATTERN;
use async_trait::async_trait;
use http::{Method, StatusCode};
use serde_json::{Value, json};

use crate::support::{Harness, SESSION_ID, accepted_auth, override_auth, returning};

struct Runs {
    owner: Option<String>,
    unavailable: bool,
    missing: bool,
}
#[async_trait]
impl InvocationRuns for Runs {
    async fn get(&self, id: &str) -> Result<InvocationRun, InvocationRunError> {
        if self.unavailable {
            return Err(InvocationRunError::Other("store unavailable".into()));
        }
        if self.missing {
            return Err(InvocationRunError::NotFound(id.into()));
        }
        Ok(InvocationRun {
            run_id: id.into(),
            status: adam_channel::invocation::InvocationRunStatus::Running,
            attributes: self
                .owner
                .as_ref()
                .map(|owner| BTreeMap::from([("$eve.session_owner".into(), owner.clone())]))
                .unwrap_or_default(),
            created_at: "2026-09-26T00:00:00Z".parse().unwrap(),
            expired_at: None,
        })
    }
    async fn readable(&self, _: &str, _: i64) -> Result<InvocationReadable, BoxError> {
        panic!("ownership lookup must not read contents")
    }
    async fn return_value(&self, _: &str) -> Result<Value, BoxError> {
        panic!("not used")
    }
    async fn cancel(&self, _: &str) -> Result<(), InvocationRunError> {
        panic!("not used")
    }
}

async fn assert_blocked(h: &Harness, status: StatusCode) {
    assert_eq!(
        h.continue_session(json!({"message":"secret"})).await.status,
        status
    );
    assert_eq!(
        h.continue_session(json!({"inputResponses":[{"requestId":"req", "optionId":"yes"}]}))
            .await
            .status,
        status
    );
    for control in ["cancel", "compact", "clear", "reset"] {
        assert_eq!(h.control(control, None).await.status, status, "{control}");
    }
    assert_eq!(h.stream("").await.status, status);
    let params = [
        ("parentSessionId", SESSION_ID),
        ("callId", "call"),
        ("childSessionId", "child"),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect();
    assert_eq!(
        h.fire_with_params(
            Method::GET,
            EVE_SUBAGENT_STREAM_ROUTE_PATTERN,
            ChannelRequest::new(Method::GET, "https://eve.test/stream".parse().unwrap()),
            params
        )
        .await
        .status,
        status
    );
    assert!(h.runtime.commands().is_empty());
    assert!(h.runtime.stream_calls.lock().is_empty());
}

#[tokio::test]
async fn ownership_fails_closed_before_any_session_operation() {
    let owner = invocation_owner_key(Some(&accepted_auth()));
    for (runs, status) in [
        (None, StatusCode::SERVICE_UNAVAILABLE),
        (
            Some(Runs {
                owner: Some(owner.clone()),
                unavailable: false,
                missing: false,
            }),
            StatusCode::FORBIDDEN,
        ),
        (
            Some(Runs {
                owner: None,
                unavailable: false,
                missing: false,
            }),
            StatusCode::FORBIDDEN,
        ),
        (
            Some(Runs {
                owner: None,
                unavailable: false,
                missing: true,
            }),
            StatusCode::FORBIDDEN,
        ),
        (
            Some(Runs {
                owner: None,
                unavailable: true,
                missing: false,
            }),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let mut h = Harness::new(
            EveChannelInput::new(vec![returning(override_auth())]).enforce_session_ownership(true),
        );
        h.ownership_runs = runs.map(|runs| Arc::new(runs) as Arc<dyn InvocationRuns>);
        assert_blocked(&h, status).await;
    }
}

#[tokio::test]
async fn owner_can_use_session_and_on_message_cannot_transfer_ownership() {
    let mut h = Harness::new(
        EveChannelInput::new(vec![returning(accepted_auth())])
            .enforce_session_ownership(true)
            .on_message(|_, _| async {
                Ok(EveMessageResult {
                    auth: Some(override_auth()),
                    ..Default::default()
                })
            }),
    );
    h.ownership_runs = Some(Arc::new(Runs {
        owner: Some(invocation_owner_key(Some(&accepted_auth()))),
        unavailable: false,
        missing: false,
    }));
    assert_eq!(
        h.create(json!({"message":"start"})).await.status,
        StatusCode::ACCEPTED
    );
    {
        let created = h.created.lock();
        assert_eq!(created[0].audience_auth, Some(Some(accepted_auth())));
        assert_eq!(created[0].auth, Some(override_auth()));
    }
    assert_eq!(
        h.continue_session(json!({"message":"continue"}))
            .await
            .status,
        StatusCode::ACCEPTED
    );
    assert_eq!(h.control("cancel", None).await.status, StatusCode::ACCEPTED);
    assert_eq!(
        h.continue_session(json!({"inputResponses":[{"requestId":"req", "optionId":"yes"}]}))
            .await
            .status,
        StatusCode::ACCEPTED
    );
    for control in ["compact", "clear"] {
        assert_eq!(h.control(control, None).await.status, StatusCode::ACCEPTED);
    }
    assert_eq!(h.control("reset", None).await.status, StatusCode::OK);
    assert_eq!(h.stream("").await.status, StatusCode::OK);
}

#[tokio::test]
async fn bearer_and_cookie_transport_preserve_the_verified_owner() {
    use adam_channel_auth::AuthFn;
    let auth = AuthFn::new(|request| async move {
        let mut identity = accepted_auth();
        // A host authenticator verifies either credential into one stable identity.
        if request.header("authorization") == Some("Bearer verified-fixture") {
            identity.attributes.insert(
                "transport".into(),
                adam_protocol::AuthAttributeValue::One("bearer".into()),
            );
        } else if request.header("cookie") == Some("session=verified-fixture") {
            identity.attributes.insert(
                "transport".into(),
                adam_protocol::AuthAttributeValue::One("cookie".into()),
            );
        } else {
            return Ok(None);
        }
        Ok(Some(identity))
    });
    let mut h = Harness::new(EveChannelInput::new(vec![auth]).enforce_session_ownership(true));
    h.ownership_runs = Some(Arc::new(Runs {
        owner: Some(invocation_owner_key(Some(&accepted_auth()))),
        unavailable: false,
        missing: false,
    }));
    for (header, value) in [
        ("authorization", "Bearer verified-fixture"),
        ("cookie", "session=verified-fixture"),
    ] {
        let request = crate::support::json_request(
            "https://eve.test/eve/v1/session/test-session-id",
            r#"{"message":"continue"}"#,
        )
        .with_header(header, value);
        assert_eq!(
            h.fire(Method::POST, "/eve/v1/session/:sessionId", request)
                .await
                .status,
            StatusCode::ACCEPTED
        );
    }
}

#[tokio::test]
async fn operation_id_retry_checks_the_resolved_session_owner() {
    let mut h = Harness::new(
        EveChannelInput::new(vec![returning(accepted_auth())]).enforce_session_ownership(true),
    )
    .with_active_session(SESSION_ID);
    h.ownership_runs = Some(Arc::new(Runs {
        owner: Some(invocation_owner_key(Some(&override_auth()))),
        unavailable: false,
        missing: false,
    }));
    assert_eq!(
        h.create(json!({"operationId":"retry", "message":"start"}))
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(h.created.lock().is_empty());
}

fn studio_identity(namespace: &str) -> adam_protocol::SessionAuthContext {
    crate::support::auth_context(json!({
        "authenticator":format!("{namespace}-service"), "issuer":namespace,
        "principalType":"service", "principalId":format!("{namespace}:org:conversation"),
        "subject":format!("{namespace}:org:conversation"),
        "attributes":{
            format!("{namespace}_actor_id"):"actor",
            format!("{namespace}_organization_id"):"org",
            format!("{namespace}_conversation_id"):"conversation",
            "browser_tenant_id":"tenant", "browser_project_id":"project"
        }
    }))
}

const LEGACY_OWNER: &str = "c0f535dde2bd772e6b02febcc2b12276b0b23a198f14182e45b8eed8942a218f";
const LEGACY_TOKEN: &str = "eve:op:4df7ccffe68308605285b8f8b0ea9117";

#[tokio::test]
async fn studio_wire_resumes_legacy_owned_http_session_and_retries_the_original_operation() {
    use adam_channel_auth::AuthFn;
    let auth = AuthFn::new(|request| async move {
        Ok(
            (request.header("x-studio-assertion") == Some("verified-studio-fixture"))
                .then(|| studio_identity("studio")),
        )
    });
    let mut h = Harness::new(EveChannelInput::new(vec![auth]).enforce_session_ownership(true))
        .with_active_session(SESSION_ID);
    h.ownership_runs = Some(Arc::new(Runs {
        owner: Some(LEGACY_OWNER.into()),
        unavailable: false,
        missing: false,
    }));
    *h.runtime.active_token_suffix.lock() = Some(LEGACY_TOKEN.into());
    let request = crate::support::json_request(
        "https://eve.test/eve/v1/session",
        r#"{"message":"start","operationId":"operation-before-upgrade"}"#,
    )
    .with_header("x-studio-assertion", "verified-studio-fixture");
    let response = h.fire(Method::POST, "/eve/v1/session", request).await;
    assert_eq!(response.status, StatusCode::ACCEPTED);
    assert_eq!(
        crate::support::body_json(&response)["sessionId"],
        SESSION_ID
    );
    assert!(
        h.created.lock().is_empty(),
        "a lost pre-upgrade response must not create another session"
    );
    assert!(h.runtime.resolved.lock()[0].ends_with(LEGACY_TOKEN));
    let request = crate::support::json_request(
        "https://eve.test/eve/v1/session/test-session-id",
        r#"{"message":"continue","deliveryId":"operation-before-upgrade"}"#,
    )
    .with_header("x-studio-assertion", "verified-studio-fixture");
    assert_eq!(
        h.fire(Method::POST, "/eve/v1/session/:sessionId", request)
            .await
            .status,
        StatusCode::ACCEPTED
    );
    let commands = h.runtime.commands();
    let adam_protocol::SessionCommand::Send(send) = &commands[0].1 else {
        panic!("expected send")
    };
    assert_eq!(
        send.delivery_id.as_deref(),
        Some(format!("eve:browser:{LEGACY_TOKEN}").as_str())
    );
    let request = ChannelRequest::new(
        Method::GET,
        "https://eve.test/eve/v1/session/test-session-id/stream"
            .parse()
            .unwrap(),
    )
    .with_header("x-studio-assertion", "verified-studio-fixture");
    assert_eq!(
        h.fire(Method::GET, "/eve/v1/session/:sessionId/stream", request)
            .await
            .status,
        StatusCode::OK
    );
}

#[tokio::test]
async fn studio_owner_alias_rejects_foreign_or_conflicting_scope_before_dispatch() {
    for mutation in [
        "principal",
        "organization",
        "subject",
        "actor-alias",
        "grant-alias",
        "issuer",
    ] {
        let mut auth = studio_identity("studio");
        match mutation {
            "principal" => auth.principal_id = "studio:foreign:conversation".into(),
            "organization" => {
                auth.principal_id = "studio:foreign:conversation".into();
                auth.subject = Some(auth.principal_id.clone());
                auth.attributes.insert(
                    "studio_organization_id".into(),
                    adam_protocol::AuthAttributeValue::One("foreign".into()),
                );
            }
            "subject" => auth.subject = Some("studio:other:conversation".into()),
            "actor-alias" => {
                auth.attributes.insert(
                    "foundry_actor_id".into(),
                    adam_protocol::AuthAttributeValue::One("other".into()),
                );
            }
            "grant-alias" => {
                auth.attributes.insert(
                    "foundry_external_grant_id".into(),
                    adam_protocol::AuthAttributeValue::One("grant-one".into()),
                );
                auth.attributes.insert(
                    "studio_external_grant_id".into(),
                    adam_protocol::AuthAttributeValue::One("grant-two".into()),
                );
            }
            "issuer" => auth.issuer = Some("other".into()),
            _ => unreachable!(),
        }
        let mut h = Harness::new(
            EveChannelInput::new(vec![returning(auth)]).enforce_session_ownership(true),
        );
        h.ownership_runs = Some(Arc::new(Runs {
            owner: Some(LEGACY_OWNER.into()),
            unavailable: false,
            missing: false,
        }));
        assert_blocked(&h, StatusCode::FORBIDDEN).await;
    }
}
