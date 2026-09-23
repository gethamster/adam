//! Port of eve's `public/definitions/workspace-agent.test.ts` ("defineWorkspaceAgent").
//!
//! eve derives the default transport from Vercel's environment (`VERCEL_URL`, `VERCEL_ENV`) and
//! authenticates with a Vercel OIDC token; adam's self-hosted default reads its public base URL
//! from `ADAM_PUBLIC_URL`. The environment-derived cases call the pure
//! [`resolve_workspace_agent_url`] the default transport reads the environment into, so no test
//! mutates the process environment.
//!
//! Adapted (no adam equivalent), by eve title: "selects the named workspace route in a Vercel
//! environment" and "uses the local Vercel router without deployment credentials in
//! development" — both exercise Vercel's deployment URL and OIDC trusted-token auth, which adam
//! does not have.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;

#[test]
fn preserves_the_workspace_peer_tool_setting() {
    let subagent = define_workspace_agent(WorkspaceAgentDefinition {
        description: None,
        forward_principal: None,
        output_schema: None,
        name: "research".into(),
        tool: Some(false),
        transport: Some(WorkspaceAgentTransport {
            auth: None,
            headers: None,
            url: "https://research.internal".into(),
        }),
    });
    assert_eq!(subagent.tool, Some(false));
}

#[test]
fn preserves_the_caller_s_route_namespace_in_environment() {
    for (caller_route_prefix, base, expected) in [
        (
            "/eve/support",
            "http://localhost:3000",
            "http://localhost:3000/eve/research",
        ),
        (
            "/internal/agents/support",
            "https://preview.example.com",
            "https://preview.example.com/internal/agents/research",
        ),
    ] {
        assert_eq!(
            resolve_workspace_agent_url("research", Some(base), Some(caller_route_prefix)).unwrap(),
            expected
        );
    }
}

#[test]
fn requires_an_explicit_transport_outside_vercel() {
    let error = resolve_workspace_agent_url("research", None, None).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("No default workspace-agent transport is available"),
        "{error}"
    );
}

#[test]
fn uses_an_explicit_transport_instead_of_the_environment_default() {
    let auth: OutboundAuthFn = Arc::new(|| {
        Box::pin(async {
            Ok(OutboundAuth {
                headers: BTreeMap::from([(
                    "authorization".to_string(),
                    "Bearer custom".to_string(),
                )]),
            })
        })
    });
    let headers = BTreeMap::from([("x-workspace".to_string(), "custom".to_string())]);
    let subagent = define_workspace_agent(WorkspaceAgentDefinition {
        description: None,
        forward_principal: None,
        output_schema: None,
        name: "research".into(),
        tool: None,
        transport: Some(WorkspaceAgentTransport {
            auth: Some(auth.clone()),
            headers: Some(HeadersValue::Static(headers.clone())),
            url: "https://research.internal".into(),
        }),
    });
    assert!(Arc::ptr_eq(subagent.auth.as_ref().unwrap(), &auth));
    match &subagent.headers {
        Some(HeadersValue::Static(actual)) => assert_eq!(actual, &headers),
        _ => panic!("expected the explicit static headers"),
    }
    assert_eq!(subagent.url.static_url(), Some("https://research.internal"));
}
