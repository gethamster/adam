---
title: "Auth & Route Protection"
description: "The ordered auth walk, built-in verifiers, network policy, and what reaches ctx.session.auth."
---

Every channel route runs an ordered list of `AuthFn` verifiers (`adam-channel-auth`,
`crates/adam-channel-auth/src/auth.rs`) before the request reaches your agent. Each entry either
resolves a caller, defers to the next entry, or rejects outright.

## Route auth

An `AuthFn` is `Fn(ChannelRequest) -> Future<Output = Result<Option<SessionAuthContext>, AuthError>>`.
Returning `Ok(Some(auth))` accepts the request with that identity; `Ok(None)` defers to the next
entry in the list; `Err(AuthError)` rejects immediately with a specific status (a forbidden guard,
for instance, rather than a generic fall-through):

```rust
use adam_channel::http::ChannelRequest;
use adam::channels::auth::{AuthError, AuthErrorOptions, AuthFn};
use adam_protocol::SessionAuthContext;

/// Resolves the caller from an application session header, falling through when unset — put
/// this ahead of `local_dev()`/`placeholder_auth()` in a self-hosted deployment with its own
/// user/session system.
pub fn app_session_auth() -> AuthFn {
    AuthFn::new(|request: ChannelRequest| async move {
        let Some(session_id) = request.header("x-app-session") else {
            return Ok(None);
        };
        if session_id.is_empty() {
            return Ok(None);
        }
        // A real implementation looks the session up in the application's own store.
        Ok(Some(SessionAuthContext {
            attributes: Default::default(),
            authenticator: "app".to_string(),
            issuer: None,
            principal_id: session_id.to_string(),
            principal_type: "user".to_string(),
            subject: None,
        }))
    })
}

/// Rejects with a precise status instead of skipping.
pub fn reject_unless_workspace_member(is_member: bool) -> AuthFn {
    AuthFn::new(move |_request| async move {
        if is_member {
            Ok(None) // still defers to the next entry; this guard only ever forbids.
        } else {
            Err(AuthError::forbidden(AuthErrorOptions {
                message: Some("Not allowed on this workspace.".to_string()),
                ..Default::default()
            }))
        }
    })
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, functions
`app_session_auth` and `reject_unless_workspace_member`.)

## The ordered auth walk

`route_auth(request, &auth_list)` (`crates/adam-channel-auth/src/auth.rs`) walks the list in
order, accepting on the first resolved `SessionAuthContext`. If every entry defers, it returns a
`401` with the collected `WWW-Authenticate` challenges:

```rust
use adam_channel::http::{ChannelRequest, Outcome};
use adam::channels::auth::{local_dev, route_auth};
use adam_protocol::SessionAuthContext;

pub async fn ordered_walk_example(request: &ChannelRequest) -> Outcome<SessionAuthContext> {
    let auth = vec![app_session_auth(), local_dev()];
    route_auth(request, &auth).await.unwrap_or_else(|_error| {
        Outcome::Response(adam::channels::auth::create_unauthorized_response(Default::default()))
    })
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`ordered_walk_example`.)

Put app-specific authenticators ahead of `local_dev()`, the final fallback that only ever matches
inside an `adam dev`/`serve --dev` process. This same ordered list is what
`EveChannelInput::new(auth)` (`adam-channel-eve`) and `McpChannelInput { auth, .. }`
(`adam-channel-mcp`) both accept — see [the eve channel](../channels/eve.md#authentication) and
[the MCP channel](../channels/mcp.md).

## Workflow answer forwarding

The task-input capability route accepts answers without granting the bearer authority to assert
an identity. A directly authenticated caller is projected into the public `ctx.ask()` responder.
A body-supplied third-party `responder` requires the winning `AuthFn` to grant
`with_workflow_responder_forwarding` for that authenticated request. The default is deny; later
authenticators cannot add authority after an earlier one accepts the request. This grant is
request-local and never enters `SessionAuthContext` or changes the workflow's requester.

Authorize only the authenticated service that forwards answers. Applying
`allow_workflow_responder_forwarding(true)` unconditionally to a broad user authenticator
authorizes every caller it accepts to assert third-party identities. Malformed assertions and
private attributes are rejected before delivery.

The built-in static remote answer transport re-resolves the retained authored remote name, URL,
and resolver ID within the parent runtime node retained by the session's bundle context.
Missing, invalid, or ambiguous owner bindings fail before credential callbacks; a reused remote
source under another parent cannot supply its headers. It validates the exact task-input
destination before invoking credential callbacks, refuses redirects, and keeps resolved headers
out of durable state. Legacy routes
without that descriptor remain answer-only. Dynamic opening-bound remote credentials use a
separate binding contract and are not inferred from the current dynamic selection.

## Callback hook purposes

Framework callback routes require the hook's recorded purpose. Remote child replies use
`RemoteReply`; connection callbacks use `SessionInbox` or `ConnectionAuthorization`. An authored
hook, webhook, or hook registered for another purpose returns 404 on these routes.

The engine checks the exact hook token and purpose again when committing delivery. New framework
callback tokens are random and retained in the hook journal across restarts. A historical hook
with no recorded purpose keeps that state and cannot acquire callback authority during replay.

## Verifier helpers

`adam-channel-auth` ships these strategy constructors:

### `local_dev()`

Accepts requests during local development — see the note on `dev_server_auth()` in
[the eve channel](../channels/eve.md#authentication) for how adam's framework default composes it
with a dev-server-flag check instead of eve's Vercel-OIDC-first chain.

### Custom verifiers

Build a verifier from the lower-level pieces when a shipped strategy isn't a straight fit —
extract the bearer token, then verify it yourself (useful when the route needs more than the
helper alone, such as looking the subject up in an application table before accepting it):

```rust
use adam::channels::auth::{
    HmacAlgorithm, UnauthorizedChallenge, VerifyJwtHmacConfig, extract_bearer_token,
    verify_jwt_hmac, with_auth_challenges,
};

pub fn hmac_auth(secret: String) -> AuthFn {
    with_auth_challenges(
        AuthFn::new(move |request: ChannelRequest| {
            let secret = secret.clone();
            async move {
                let token = extract_bearer_token(request.header("authorization"));
                let result = verify_jwt_hmac(
                    token.as_deref(),
                    &VerifyJwtHmacConfig {
                        algorithm: HmacAlgorithm::HS256,
                        audiences: vec!["agent".to_string()],
                        issuer: "https://auth.example.com".to_string(),
                        secret,
                        clock_skew_seconds: None,
                        subjects: None,
                        claims: None,
                    },
                );
                Ok(result.into_session_auth())
            }
        }),
        vec![UnauthorizedChallenge::bearer()],
    )
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`hmac_auth`.)

The shipped `jwt_hmac(config)` strategy does the same thing in one call:

```rust
use adam::channels::auth::jwt_hmac;

pub fn hmac_auth_via_helper(secret: String) -> AuthFn {
    jwt_hmac(VerifyJwtHmacConfig {
        algorithm: HmacAlgorithm::HS256,
        audiences: vec!["agent".to_string()],
        issuer: "https://auth.example.com".to_string(),
        secret,
        clock_skew_seconds: None,
        subjects: None,
        claims: None,
    })
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`hmac_auth_via_helper`.)

HTTP Basic, for operator/service access, with a custom realm:

```rust
use adam::channels::auth::{HttpBasicAuthOptions, HttpBasicCredentials, http_basic};

pub fn basic_auth() -> AuthFn {
    http_basic(
        HttpBasicCredentials {
            username: "operator".to_string(),
            password: std::env::var("ROUTE_AUTH_BASIC_PASSWORD").unwrap_or_default(),
        },
        HttpBasicAuthOptions { realm: Some("agent".to_string()) },
    )
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`basic_auth`.)

adam also ports `oidc(config)` for generic OpenID Connect verification (discovery-URL-driven JWT
verification — `crates/adam-channel-auth/src/auth.rs`'s `verify_oidc`/`oidc`), and `none()` for
explicit anonymous access:

```rust
use adam::channels::auth::none;

pub fn anonymous_auth() -> AuthFn {
    none()
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`anonymous_auth`.)

adam has no `vercel_oidc()` helper — there is no Vercel dependency, by design (see the project
plan). Where eve documents `vercelOidc()`'s internal-deployment trust model, adam's framework
default drops that entry entirely rather than replacing it with a substitute; author your own
verifier for cross-deployment trust if you need it.

### Failure responses in custom channels

A verifier that returns `Err(AuthError)` short-circuits the walk with a specific status; a route
handler that itself needs to reject can construct the same response type
(`adam::channels::auth::create_unauthorized_response`/`AuthError::forbidden`) rather than returning
an ad hoc error.

## Declare OAuth protected-resource metadata

Wrap an existing auth list with `oauth_resource(auth, options)` to advertise RFC 9728
protected-resource metadata on top of it — see [the MCP channel](../channels/mcp.md#interactive-oauth)
for the full worked example:

```rust
use adam::channels::auth::{OAuthResourceOptions, oauth_resource};

pub fn with_oauth_resource_metadata(auth: Vec<AuthFn>) -> Result<AuthFn, adam::channels::auth::BoxError> {
    oauth_resource(auth, OAuthResourceOptions::issuer("https://auth.example.com"))
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`with_oauth_resource_metadata`.)

## Network policy

### IP allow lists

Parse a CIDR/exact-IP allow list once and check a caller IP against it, cutting a request off
before auth or model work starts:

```rust
pub fn ip_allow_list_check(caller_ip: Option<&str>) -> Result<bool, adam::channels::auth::BoxError> {
    let allow_list = adam::channels::auth::create_ip_allow_list(&[
        "10.0.0.0/8".to_string(),
        "203.0.113.7".to_string(),
    ])?;
    Ok(adam::channels::auth::is_ip_allowed(caller_ip, &allow_list))
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`ip_allow_list_check`.)

## Replace `placeholder_auth()` before production

The scaffold's `placeholder_auth()` (`crates/adam-channel-auth/src/auth.rs`) keeps a
half-configured app closed in production until you replace it with a real verifier. Deleting
`agent/channels/eve.rs` entirely selects the framework default
(`[local_dev(), dev_server_auth(), placeholder_auth()]` — see
[the eve channel](../channels/eve.md#authentication)), which also rejects all non-dev-server
production traffic. Either way, verify an unauthenticated production request gets `401` before
going live — see the [pre-production checklist](../concepts/security-model.md#pre-production-checklist).

## Accepting forwarded identity from another deployment

Only trust forwarded principals asserted by a specific named deployment. The predicate receives
the *verified* route-auth principal of the forwarder itself, never the forwarded identity it is
vouching for:

```rust
use adam_channel::forwarded_principal::{TrustedForwarders, trusted_forwarders};

pub fn trust_only_router_deployment() -> TrustedForwarders {
    trusted_forwarders(|forwarder: SessionAuthContext| async move {
        Ok(forwarder.principal_id == "router-deployment")
    })
}
```

(Compiled version: `docs/snippets/src/guides/auth_and_route_protection.rs`, function
`trust_only_router_deployment`.)

Configure this on `EveChannelInput::trusted_forwarders(..)`
(`crates/adam-channel-eve/src/types.rs`). Omitting it rejects every forwarded principal with `403`.

## What reaches `ctx.session().auth`

Once route auth resolves a `SessionAuthContext`, it becomes the session's `auth.current` (and, at
session creation, `auth.initiator` too — see [Session context](./session-context.md)). Unprotected
routes expose both as `None`. See [Session context](./session-context.md#ctxsession) for the full
field list and [State](../concepts/state.md) for durable values scoped alongside it.

## Tool and connection auth

Route auth establishes *who is calling the agent*. It is separate from **connection auth**, which
establishes what credential a tool or connection uses to call an *external* service — see
[Connections](../connections/overview.md#choose-app-vs-user-auth) for `CredentialOwner::App` vs.
`CredentialOwner::User`, and [Human-in-the-loop](../tools/human-in-the-loop.md) for gating a tool
itself on human approval, which is a third, independent axis from both of these.

A normal pending sign-in retains its original execution requester's full authenticated context
in private runtime state, keyed to the exact attempt. A callback-only resume restores that
snapshot before the session and connection providers run. Later deliveries cannot replace it
with another speaker or refreshed claims. Explicit anonymous snapshots remain anonymous;
older attempts without a snapshot do not gain an inferred identity. Approval-candidate sign-in
keeps its separate responder binding. These snapshots are excluded from model input and
public authorization events.

## What to read next

- [Connections](../connections/overview.md): app vs. user connection credentials, interactive OAuth.
- [Security model](../concepts/security-model.md): the full trust-boundary and pre-production picture.
- [Session context](./session-context.md): the `ctx.session()` accessor this page's identity flows into.
- [The eve channel](../channels/eve.md#authentication): the framework default auth chain.
