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
