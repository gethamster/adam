//! Request-local authentication for workflow answer attribution on the capability route.
use adam_channel::http::{ChannelRequest, ChannelResponse, Outcome, json_error};
use adam_channel::route_context::AcceptedWorkflowResponder;
use adam_channel_auth::{AuthFn, route_auth_for_workflow_answer};
use adam_protocol::{JsonValue, ResponderIdentity, parse_responder_identity};
use http::StatusCode;

pub(crate) async fn authenticate_workflow_responder(
    mut request: ChannelRequest,
    auth: &[AuthFn],
) -> Result<ChannelRequest, ChannelResponse> {
    let body: JsonValue = serde_json::from_slice(&request.body)
        .map_err(|_| json_error(StatusCode::BAD_REQUEST, "Invalid JSON body."))?;
    let claimed = body
        .get("responder")
        .map(parse_responder_identity)
        .transpose()
        .map_err(|message| json_error(StatusCode::BAD_REQUEST, message))?;
    let accepted = match route_auth_for_workflow_answer(&request, auth).await {
        Ok(Outcome::Value(auth)) if auth.caller.principal_type == "anonymous" => {
            if claimed.is_some() {
                return Err(json_error(
                    StatusCode::FORBIDDEN,
                    "Anonymous callers may not assert a workflow responder.",
                ));
            }
            None
        }
        Ok(Outcome::Value(auth)) => {
            let actual = ResponderIdentity::from(&auth.caller);
            match claimed {
                Some(claim) if claim == actual => Some(actual),
                Some(claim) if auth.allow_workflow_responder_forwarding => Some(claim),
                Some(_) => {
                    return Err(json_error(
                        StatusCode::FORBIDDEN,
                        "Caller may not assert a workflow responder.",
                    ));
                }
                None => Some(actual),
            }
        }
        Ok(Outcome::Response(response)) if claimed.is_some() => return Err(response),
        Err(_) if claimed.is_some() => {
            return Err(json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Workflow responder authentication failed.",
            ));
        }
        // A bearer capability retains its original answer-only authority, without identity.
        _ => None,
    };
    request
        .extensions
        .insert(AcceptedWorkflowResponder(accepted));
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_channel_auth::AuthFn;
    use adam_protocol::SessionAuthContext;
    use serde_json::json;

    fn caller(id: &str) -> SessionAuthContext {
        serde_json::from_value(json!({"attributes":{"private":"channel-secret"},"authenticator":"verified", "issuer":"test", "principalId":id,"principalType":"user"})).unwrap()
    }
    fn make_request(body: JsonValue) -> ChannelRequest {
        ChannelRequest::new(
            http::Method::POST,
            "https://agent.test/eve/v1/task-input/token"
                .parse()
                .unwrap(),
        )
        .with_json_body(&body)
    }
    fn auth(id: &'static str, trusted: bool) -> AuthFn {
        AuthFn::new(move |request| async move {
            Ok((request.header("authorization") == Some("Bearer verified")).then(|| caller(id)))
        })
        .allow_workflow_responder_forwarding(trusted)
    }

    #[tokio::test]
    async fn verified_answerer_is_projected_without_private_attrs_and_cannot_impersonate() {
        let request = authenticate_workflow_responder(
            make_request(json!({"inputResponses":[]}))
                .with_header("authorization", "Bearer verified"),
            &[auth("alice", false)],
        )
        .await
        .unwrap();
        let accepted = request
            .extensions
            .get::<AcceptedWorkflowResponder>()
            .unwrap();
        assert_eq!(accepted.0.as_ref().unwrap().principal_id, "alice");
        assert!(
            !serde_json::to_string(&accepted.0)
                .unwrap()
                .contains("channel-secret")
        );
        let claim = serde_json::to_value(ResponderIdentity::from(&caller("bob"))).unwrap();
        let response = authenticate_workflow_responder(
            make_request(json!({"responder":claim}))
                .with_header("authorization", "Bearer verified"),
            &[auth("alice", false)],
        )
        .await
        .unwrap_err();
        assert_eq!(response.status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn forwarding_requires_the_winning_authenticators_explicit_request_local_grant() {
        let claim = serde_json::to_value(ResponderIdentity::from(&caller("bob"))).unwrap();
        let accepted = authenticate_workflow_responder(
            make_request(json!({"responder":claim.clone()}))
                .with_header("authorization", "Bearer verified"),
            &[auth("router", true)],
        )
        .await
        .unwrap();
        assert_eq!(
            accepted
                .extensions
                .get::<AcceptedWorkflowResponder>()
                .unwrap()
                .0
                .as_ref()
                .unwrap()
                .principal_id,
            "bob"
        );
        let rejected = authenticate_workflow_responder(
            make_request(json!({"responder":claim}))
                .with_header("authorization", "Bearer verified"),
            &[auth("alice", false), auth("router", true)],
        )
        .await
        .unwrap_err();
        assert_eq!(rejected.status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn bare_capability_never_grants_identity_and_malformed_claims_fail_before_delivery() {
        let accepted = authenticate_workflow_responder(
            make_request(json!({"inputResponses":[]})),
            &[auth("router", true)],
        )
        .await
        .unwrap();
        assert!(
            accepted
                .extensions
                .get::<AcceptedWorkflowResponder>()
                .unwrap()
                .0
                .is_none()
        );
        for claim in [
            json!({"principalId":"bob"}),
            json!({"authenticator":"x","principalId":"bob","principalType":"user","attributes":{"private":"x"}}),
            json!(null),
            json!({"authenticator":"x","principalId":7,"principalType":"user"}),
        ] {
            let response = authenticate_workflow_responder(
                make_request(json!({"responder":claim}))
                    .with_header("authorization", "Bearer verified"),
                &[auth("router", true)],
            )
            .await
            .unwrap_err();
            assert_eq!(response.status, StatusCode::BAD_REQUEST);
        }
        let claim = serde_json::to_value(ResponderIdentity::from(&caller("bob"))).unwrap();
        let unauthenticated = authenticate_workflow_responder(
            make_request(json!({"responder":claim})),
            &[auth("router", true)],
        )
        .await
        .unwrap_err();
        assert_eq!(unauthenticated.status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn composed_auth_keeps_forwarding_grant_local_to_answer_requests() {
        use adam_channel_auth::{OAuthResourceOptions, oauth_resource, route_auth};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = calls.clone();
        let inner = auth("router", false)
            .with_workflow_responder_forwarding(move |_, caller| {
                callback_calls.fetch_add(1, Ordering::SeqCst);
                async move { Ok(Some(caller.principal_id == "router")) }
            })
            .with_agent_info_access(|_, _| async {
                panic!("answer route must not evaluate inspection policy")
            });
        let wrapped = oauth_resource(
            vec![inner],
            OAuthResourceOptions::issuer("https://auth.test"),
        )
        .unwrap();
        let request = make_request(json!({"inputResponses":[]}))
            .with_header("authorization", "Bearer verified");
        let Outcome::Value(identity) = route_auth(&request, &[wrapped.clone()]).await.unwrap()
        else {
            panic!("authenticated")
        };
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            !serde_json::to_value(identity)
                .unwrap()
                .to_string()
                .contains("forwarding")
        );
        let claim = ResponderIdentity::from(&caller("answerer"));
        let accepted = authenticate_workflow_responder(
            make_request(json!({"responder":claim}))
                .with_header("authorization", "Bearer verified"),
            &[wrapped],
        )
        .await
        .unwrap();
        assert_eq!(
            accepted
                .extensions
                .get::<AcceptedWorkflowResponder>()
                .unwrap()
                .0
                .as_ref()
                .unwrap()
                .principal_id,
            "answerer"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn explicit_anonymous_policy_never_grants_answer_identity() {
        let auth = adam_channel_auth::none().allow_workflow_responder_forwarding(true);
        let accepted = authenticate_workflow_responder(
            make_request(json!({"inputResponses":[]})),
            &[auth.clone()],
        )
        .await
        .unwrap();
        assert!(
            accepted
                .extensions
                .get::<AcceptedWorkflowResponder>()
                .unwrap()
                .0
                .is_none()
        );
        let claim = ResponderIdentity::from(&caller("answerer"));
        let rejected =
            authenticate_workflow_responder(make_request(json!({"responder":claim})), &[auth])
                .await
                .unwrap_err();
        assert_eq!(rejected.status, StatusCode::FORBIDDEN);
    }
}
