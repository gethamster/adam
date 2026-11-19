---
title: "Multi-Tenant Outbound Auth"
description: "Select tenant-scoped credentials inside authored tools, OpenAPI connections, and MCP connections from the active turn context."
---

adam carries verified inbound identity into every turn. Authored tools and
connections can use that context to select outbound credentials for the
current tenant:

- tool executors receive `ctx: &dyn ToolContext` directly;
- OpenAPI and MCP `auth` may be an async `get_token` closure (`GetTokenFn`);
- connection `headers` may be an async map or async individual values
  (`HeadersDefinition::Resolver` or `HeadersDefinition::Map` of
  `HeaderValue::Resolver`).

That is the entire pattern. Your application still owns tenant membership and
credential storage; adam ensures the model never needs to see or choose those
credentials.

The complete, compiling source for every snippet on this page is
[`docs/snippets/src/patterns/multi_tenant_auth.rs`](/docs/snippets/src/patterns/multi_tenant_auth.rs).

## Establish the tenant scope

Configure route auth so the accepted principal carries a string `tenantId`
attribute. Then centralize the runtime check:

```rust
pub fn require_tenant_caller(ctx: &dyn ToolContext) -> Result<(String, String), anyhow::Error> {
    let caller = ctx
        .session()
        .auth
        .current
        .as_ref()
        .filter(|auth| auth.principal_type == "user")
        .ok_or_else(|| anyhow::anyhow!("An authenticated tenant user is required."))?;
    match caller.attributes.get("tenantId") {
        Some(AuthAttributeValue::One(tenant_id)) => {
            Ok((tenant_id.clone(), caller.principal_id.clone()))
        }
        _ => Err(anyhow::anyhow!("An authenticated tenant user is required.")),
    }
}
```

The tenant comes from verified route auth, never a prompt, tool argument, or
remote API response.

## Authenticate with your own API key or JWT

For production apps with many customer orgs, the inbound credential is often
your own API key, session cookie, or JWT. Use that credential to authenticate
the caller before adam starts a run, then stamp the tenant onto the session:

```rust
pub struct AppCaller {
    pub user_id: String,
    pub tenant_id: String,
    pub roles: Vec<String>,
}

#[async_trait::async_trait]
pub trait AppCallerVerifier: Send + Sync {
    async fn verify(&self, request: &adam_channel::http::ChannelRequest) -> Option<AppCaller>;
}

pub fn tenant_app_auth(verifier: Arc<dyn AppCallerVerifier>) -> AuthFn {
    AuthFn::new(move |request| {
        let verifier = Arc::clone(&verifier);
        async move {
            let Some(caller) = verifier.verify(&request).await else {
                return Ok(None);
            };
            let attributes = std::collections::BTreeMap::from([
                ("tenantId".to_string(), AuthAttributeValue::One(caller.tenant_id)),
                ("roles".to_string(), AuthAttributeValue::Many(caller.roles)),
            ]);
            Ok(Some(SessionAuthContext {
                attributes,
                authenticator: "app".to_string(),
                issuer: Some("https://app.example.com".to_string()),
                principal_id: caller.user_id.clone(),
                principal_type: "user".to_string(),
                subject: Some(caller.user_id),
            }))
        }
    })
}

pub fn channel(verifier: Arc<dyn AppCallerVerifier>) -> adam_channel::compiled_channel::Channel {
    eve_channel(EveChannelInput::new(vec![tenant_app_auth(verifier), local_dev()]))
}
```

`AppCallerVerifier::verify` is application code. It can validate an API key,
verify a JWT, or read an app session, but it should return `Some` only after
the user belongs to the tenant they are claiming. Keep `principal_id` stable
for the same user, include an `issuer` when IDs can come from more than one
identity system, and put routing facts such as `tenant_id` in `attributes`.

If one user can switch between orgs, authenticate the selected org on every
session create or continue request and stamp that selected `tenant_id` onto
the current turn.

This is not connection OAuth. The user is already authenticated to your app;
adam uses that verified principal to pick the correct outbound credential.
`eve_channel`/`EveChannelInput` come from `adam-channel-eve`, adam's default
`/eve/v1/*` HTTP channel (the routes stay `/eve/v1/*` verbatim — adam never
renamed them). `AuthFn::new(...)` and `local_dev()` come from
`adam::channels::auth`; `EveChannelInput::new(auth)` walks the `auth: Vec<AuthFn>`
list in order and rejects with 401 on exhaustion, so `local_dev()` at the end
covers anonymous local development traffic without also accepting it in
production.

## Build tenant connection auth

For Bearer tokens or tenant-scoped JWTs, write one non-interactive auth helper
and reuse it across OpenAPI and MCP connections.
`.with_credential_owner(CredentialOwner::User)` tells adam to require the
authenticated user from route auth, key the step-local token cache by that
user, and pass the projected principal into `get_token`:

```rust
pub fn tenant_bearer_auth(service: &'static str) -> ConnectionAuthDefinition {
    let get_token: GetTokenFn = Arc::new(move |request: TokenRequest| {
        Box::pin(async move {
            let (tenant_id, user_id) = require_tenant_principal(&request.principal)
                .map_err(|reason| ConnectionAuthError::failed(service, Some(reason), Some(false)))?;
            let credential = tenant_credentials()
                .get_bearer(&tenant_id, service, Some(&user_id))
                .await
                .map_err(|error| {
                    ConnectionAuthError::failed(service, Some(error.to_string()), Some(true))
                })?;
            Ok(TokenResult {
                token: credential.bearer_token,
                expires_at: credential.expires_at,
                provider_subject: None,
            })
        })
    });
    let spec = AuthorizationSpec::get_token(get_token).with_credential_owner(CredentialOwner::User);
    let authorization = normalize_authorization_spec(Some(&spec), "tenantBearerAuth:", "auth")
        .expect("valid auth spec");
    ConnectionAuthDefinition::Provider(authorization)
}
```

The model never supplies `tenant_id` or sees the returned token. If the remote
service uses tenant-level credentials shared by multiple users, keep the
credential lookup keyed by `tenant_id` in your provider; user-scoped connection
auth is still useful because it rejects unauthenticated sessions and keeps
adam's token cache from crossing caller identities.

## Authenticate an authored tool call

Derive the tenant inside `execute`, fetch its credential from your
application provider, and construct the outbound request:

```rust
/// List recent invoices from the current tenant's billing account.
#[adam::tool]
pub async fn list_invoices(
    input: ListInvoicesInput,
    ctx: &dyn ToolContext,
) -> Result<Vec<Invoice>, anyhow::Error> {
    let (tenant_id, _user_id) = require_tenant_caller(ctx)?;
    let credential = tenant_credentials().get_bearer(&tenant_id, "billing", None).await?;
    billing_api()
        .list_invoices(&credential.bearer_token, &credential.external_tenant_id, input.limit)
        .await
}
```

The model controls only `limit`. Even if a prompt asks for another tenant, the
executor selects the credential from `ctx.session().auth.current`. (`billing_api()`
is a small `BillingApi` trait standing in for an HTTP client — see the
snippets file for the full definition, which keeps this sample compilable
without an HTTP client dependency.)

## Authenticate an OpenAPI connection

Attach the reusable auth helper to the connection. Generated operation tools
receive the token at call time without exposing it to the model:

```rust
pub fn billing_connection_with_bearer_auth() -> OpenApiConnectionDefinition {
    OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url("https://billing.example.com/openapi.json".into()),
        base_url: None,
        description: "Invoices and subscriptions for the current tenant.".into(),
        auth: Some(tenant_bearer_auth("billing")),
        instance_key: None,
        approval: None,
        headers: Some(HeadersDefinition::Resolver(Arc::new(|session| {
            Box::pin(async move {
                let current = session
                    .session()
                    .auth
                    .current
                    .clone()
                    .ok_or_else(|| -> adam::BoxError { "tenant is required".into() })?;
                let tenant_id = match current.attributes.get("tenantId") {
                    Some(AuthAttributeValue::One(value)) => value.clone(),
                    _ => return Err("tenant is required".into()),
                };
                let credential = tenant_credentials()
                    .get_bearer(&tenant_id, "billing", None)
                    .await
                    .map_err(|error| -> adam::BoxError { error.to_string().into() })?;
                Ok(std::collections::BTreeMap::from([(
                    "X-Account-Id".to_string(),
                    credential.external_tenant_id,
                )]))
            })
        }))),
        tool_call: None,
        operations: Some(ToolFilter::Allow(vec![
            "listInvoices".into(),
            "getInvoice".into(),
            "updateSubscription".into(),
        ])),
    }
}
```

Do not return an `Authorization` header from `headers` when `auth` is present.
adam constructs that header from `get_token` and rejects conflicting
definitions.

## Authenticate an MCP connection

MCP connections accept the same callbacks:

```rust
pub fn support_connection_with_bearer_auth() -> McpClientConnectionDefinition {
    let mut headers = std::collections::BTreeMap::new();
    headers.insert(
        "X-Workspace-Id".to_string(),
        HeaderValue::Resolver(Arc::new(|session| {
            Box::pin(async move {
                let current = session
                    .session()
                    .auth
                    .current
                    .clone()
                    .ok_or_else(|| -> adam::BoxError { "tenant is required".into() })?;
                let tenant_id = match current.attributes.get("tenantId") {
                    Some(AuthAttributeValue::One(value)) => value.clone(),
                    _ => return Err("tenant is required".into()),
                };
                let credential = tenant_credentials()
                    .get_bearer(&tenant_id, "support", None)
                    .await
                    .map_err(|error| -> adam::BoxError { error.to_string().into() })?;
                Ok(credential.external_tenant_id)
            })
        })),
    );
    McpClientConnectionDefinition {
        url: "https://support.example.com/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Support tickets and customers for the current tenant.".into(),
        auth: Some(tenant_bearer_auth("support")),
        instance_key: None,
        approval: None,
        headers: Some(HeadersDefinition::Map(headers)),
        tool_call: None,
        tools: Some(ToolFilter::Allow(vec![
            "search_tickets".into(),
            "get_ticket".into(),
            "add_internal_note".into(),
        ])),
    }
}
```

## Authenticate an API-key-only connection

If the remote server does not accept Bearer auth, omit `auth` and return the
tenant API key from `headers` instead:

```rust
pub fn support_connection_with_api_key() -> McpClientConnectionDefinition {
    McpClientConnectionDefinition {
        url: "https://support.example.com/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Support tickets and customers for the current tenant.".into(),
        auth: None,
        instance_key: None,
        approval: None,
        headers: Some(HeadersDefinition::Resolver(Arc::new(|session| {
            Box::pin(async move {
                let current = session
                    .session()
                    .auth
                    .current
                    .clone()
                    .ok_or_else(|| -> adam::BoxError { "tenant is required".into() })?;
                let (tenant_id, user_id) = match current.attributes.get("tenantId") {
                    Some(AuthAttributeValue::One(value)) => (value.clone(), current.principal_id.clone()),
                    _ => return Err("tenant is required".into()),
                };
                let credential = tenant_credentials()
                    .get_api_key(&tenant_id, "support", Some(&user_id))
                    .await
                    .map_err(|error| -> adam::BoxError { error.to_string().into() })?;
                Ok(std::collections::BTreeMap::from([
                    ("X-Api-Key".to_string(), credential.api_key),
                    ("X-Workspace-Id".to_string(), credential.external_tenant_id),
                ]))
            })
        }))),
        tool_call: None,
        tools: Some(ToolFilter::Allow(vec![
            "search_tickets".into(),
            "get_ticket".into(),
            "add_internal_note".into(),
        ])),
    }
}
```

Use the same shape for OpenAPI connections. API keys resolved in `headers` are
sent only on outbound requests; they are not model inputs or tool results.

## Supply the credential provider

The adam-facing files need only this application contract:

```rust
pub struct TenantBearerCredential {
    pub bearer_token: String,
    pub external_tenant_id: String,
    pub expires_at: Option<u64>,
}

pub struct TenantApiKeyCredential {
    pub api_key: String,
    pub external_tenant_id: String,
}

#[async_trait::async_trait]
pub trait TenantCredentials: Send + Sync {
    async fn get_bearer(
        &self,
        tenant_id: &str,
        service: &str,
        user_id: Option<&str>,
    ) -> Result<TenantBearerCredential, anyhow::Error>;
    async fn get_api_key(
        &self,
        tenant_id: &str,
        service: &str,
        user_id: Option<&str>,
    ) -> Result<TenantApiKeyCredential, anyhow::Error>;
}
```

Implement the provider with the secret system your application already
trusts: a cloud secret manager, an encrypted database table, a token broker,
or an out-of-band OAuth flow you own. adam does not prescribe that choice.

The provider must fail closed for unknown tenants, avoid returning secrets in
logs or errors, and rotate or refresh credentials before `expires_at`. Prefer
credentials that are themselves restricted to one remote tenant; treat
workspace headers as routing, not authorization.

## What the model can and cannot see

1. Route auth stamps the verified tenant onto the session.
2. Tool code reads `ctx.session().auth.current`, and connection auth receives the projected `principal`.
3. The application provider resolves the corresponding credential.
4. adam sends the resulting token and headers directly to the remote service.
5. Neither becomes a model message or tool result.

Also enforce tenant ownership for session create, continue, and stream
routes. Route authentication identifies the caller, but your application owns
the ACL that decides which session IDs that caller may access.

No framework-native tenant object is involved. The implementation is the
composition of route auth, `ctx.session()`, tool execution, and async
connection auth/header resolvers.

## Host service sessions

A host that runs adam as its harness, such as System's agent, can accept an
`x-studio-assertion` HS256 JWT signed with
`ADAM_STUDIO_SERVICE_SECRET`. The issuer is `studio`, the audience defaults to
`adam-studio` (`ADAM_STUDIO_SERVICE_AUDIENCE`), and its lifetime is at most 90
seconds. Claims bind the initiating actor, organization, conversation, tenant,
and project. The tenant and project must match the request headers and an
configured organization entry in `ADAM_STUDIO_ORGANIZATION_EXECUTION_JSON`,
including its tenant, project, application ID, and immutable application revision.
The assertion cannot be combined with browser cookies or bearer authorization.
Existing session ownership checks still apply to the conversation principal.

Application tools use verified session attributes to call
`ADAM_STUDIO_TOOLS_URL`. Studio revalidates the actor, audience, and any external
or automation grant before each operation. Writes preserve operation IDs and
current resource versions so stale or repeated requests cannot bypass policy. Message history includes
the verified initiating human as the optional `authorId` field.

For a ChatGPT subscription owned by another service, set
`ADAM_MODEL_PROVIDER=chatgpt`, optionally `ADAM_MODEL_ID` (default `gpt-6.1-sol`),
and `ADAM_CHATGPT_ACCESS_FILE` to a private, read-only absolute path. The file
contains `auth_mode: "chatgpt"` and `tokens.access_token` / `tokens.account_id`;
expiry is read from the access JWT. Adam rejects expired or rejected access and
never refreshes or writes the owner's credentials. The owner refreshes its
account normally; an operator exports only the access fields into this file.
Compile frozen Docker artifacts with build argument `ADAM_MODEL_PROVIDER=chatgpt`.
The default provider remains Anthropic. No credential file belongs in Git or the image.

Studio identity rollout: signed sessions use `studio-service` and `studio_*`
attributes. The installation supplies the issuer and subject; the principal ID
is the canonical JSON pair `[issuer, subject]`. Existing external
turns retain their original stored grant and identity; settle a turn before
switching identity namespaces. Resume a new turn with a fresh canonical assertion.
Message authors derive from the authenticated service namespace and its matching
actor attribute. Multiple actor or organization scopes fail closed. The Studio
service and agent assertion/header/configuration changes must ship together.

The Eve HTTP channel accepts an existing legacy session owner hash only through
its exact corresponding Studio service identity. The stored owner is not rewritten.
Create-operation and browser-delivery tokens retain their historical v1 derivation,
so retrying an operation after the rename resolves its original session. Foreign
conversation principals, inconsistent principal attributes, and conflicting aliases
are rejected before dispatch. Host authentication and live Studio policy continue
to enforce actor, organization, project, and grant scope.
