---
title: "Multi-Tenant Approvals"
description: "Resolve tenant policy asynchronously for authored tools, OpenAPI operations, and MCP tools."
---

adam's `approval` field is an async policy hook (`Approval::Policy`, built from an
`Arc<dyn Fn(ApprovalContext) -> BoxFuture<'static, Result<ApprovalStatus, BoxError>>>`).
It receives the active session, qualified tool name, tool input, and
previously approved tools. That is enough to ask your application whether this
tenant should allow, deny, or require human confirmation for any authored or
connection tool.

Use this with [multi-tenant outbound auth](./multi-tenant-auth.md) when your own
API key, JWT, or app session establishes the tenant and the connection
credential is selected from your credential store rather than OAuth.

The pattern has two pieces:

1. one adapter translates adam's approval context into an application policy request;
2. tools, OpenAPI connections, and MCP connections reuse that adapter.

Tenant policy storage remains yours. It might be a few columns in PostgreSQL, a
policy service, an authorization engine, or configuration in a durable KV
store.

The complete, compiling source for every snippet on this page is
[`docs/snippets/src/patterns/multi_tenant_approvals.rs`](/docs/snippets/src/patterns/multi_tenant_approvals.rs).

## Adapt tenant policy to adam approval

The current caller and initiating caller are both available on the session.
This example requires them to belong to the same tenant before consulting
policy:

```rust
pub enum Surface {
    Connection,
    Tool,
}

pub async fn decide_tenant_approval(
    surface: Surface,
    ctx: ApprovalContext,
    policies: &dyn ApprovalPolicyProvider,
) -> Result<ApprovalStatus, adam::BoxError> {
    let current = ctx.session.session().auth.current.as_ref();
    let tenant_id = tenant_id_of(current);
    let initiator_tenant_id = tenant_id_of(ctx.session.session().auth.initiator.as_ref());

    let (Some(tenant_id), true) = (
        tenant_id.clone(),
        current.is_some_and(|c| c.principal_type == "user") && tenant_id == initiator_tenant_id,
    ) else {
        return Ok(ApprovalStatus::Denied {
            reason: Some("The session is not pinned to one tenant user.".into()),
        });
    };

    if let Some(input_tenant) = ctx
        .tool_input
        .as_ref()
        .and_then(|input| input.get("tenantId"))
        .and_then(|value| value.as_str())
        && input_tenant != tenant_id
    {
        return Ok(ApprovalStatus::Denied {
            reason: Some("Tool input cannot select another tenant.".into()),
        });
    }

    let surface_name = match surface {
        Surface::Connection => "connection",
        Surface::Tool => "tool",
    };
    let resource = format!("{surface_name}:{}", ctx.tool_name);
    let user_id = current.map(|c| c.principal_id.as_str()).unwrap_or_default();

    Ok(
        match policies
            .decide(&tenant_id, user_id, &resource, ctx.tool_input.as_ref())
            .await
        {
            PolicyDecision::Allow { reason } => ApprovalStatus::Approved { reason },
            PolicyDecision::RequireApproval => ApprovalStatus::UserApproval,
            PolicyDecision::Deny { reason } => ApprovalStatus::Denied { reason },
        },
    )
}
```

For authored tools, `ctx.tool_name` is the path-derived name such as
`transfer_funds`. For connection tools, it is qualified, such as
`billing__updateSubscription` or `support__add_internal_note`. Your policy
service can match exact names, connection-wide patterns, roles, amounts,
environments, or any other tenant-owned rule.

The adapter deliberately does not treat `ctx.approved_tools` as a session-wide
grant by itself — every call still goes through `policies.decide(...)`. If
your policy supports approve-once behavior, consult `ctx.approved_tools`
explicitly after pinning the session tenant.

## Apply it to an authored tool

Approval runs before `execute`. The executor must still derive and enforce
tenancy again because approval is a gate, not authorization:

```rust
/// Transfer funds from the current tenant's account.
#[adam::tool(approval = tenant_tool_approval())]
pub async fn transfer_funds(
    input: TransferFundsInput,
    ctx: &dyn ToolContext,
) -> Result<TransferFundsOutput, anyhow::Error> {
    let tenant_id = tenant_id_of(ctx.session().auth.current.as_ref())
        .ok_or_else(|| anyhow::anyhow!("An authenticated tenant is required."))?;
    let idempotency_key = format!("{}:{}", ctx.session().id, ctx.session().turn.id);
    // ... call the application's transfer_funds with `tenant_id` and `idempotency_key`.
    Ok(TransferFundsOutput { transfer_id: "tr_1".into() })
}
```

`approval = tenant_tool_approval()` — a path to a function returning an
`Approval`, not just the built-in `"always"`/`"never"`/`"once"`/`"auto"`
strings — is how `#[adam::tool(approval = ...)]` accepts a custom policy:

```rust
pub fn tenant_tool_approval() -> Approval {
    Approval::Policy(Arc::new(|ctx| {
        Box::pin(async move { decide_tenant_approval(Surface::Tool, ctx, approval_policies()).await })
    }))
}
```

Use an application idempotency key for side effects. Human approval and replay
safety solve different problems.

## Apply it to an OpenAPI connection

The same adapter gates every generated operation. The qualified operation name
lets tenant policy distinguish reads from writes:

```rust
pub fn billing_connection() -> Arc<ConnectionDefinition> {
    Arc::new(ConnectionDefinition::OpenApi(OpenApiConnectionDefinition {
        spec: OpenApiSpecSource::Url("https://billing.example.com/openapi.json".into()),
        base_url: None,
        description: "Billing operations for the authenticated tenant.".into(),
        auth: None,
        instance_key: None,
        approval: Some(tenant_connection_approval()),
        headers: None,
        tool_call: None,
        operations: Some(ToolFilter::Allow(vec![
            "listInvoices".into(),
            "updateSubscription".into(),
        ])),
    }))
}
```

The allow-list limits what the model can discover. Approval independently
decides whether a discovered operation may run.

## Apply it to an MCP connection

```rust
pub fn support_connection() -> Arc<ConnectionDefinition> {
    Arc::new(ConnectionDefinition::Mcp(McpClientConnectionDefinition {
        url: "https://support.example.com/mcp".into(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Support tickets for the authenticated tenant.".into(),
        auth: None,
        instance_key: None,
        approval: Some(tenant_connection_approval()),
        headers: None,
        tool_call: None,
        tools: Some(ToolFilter::Allow(vec![
            "search_tickets".into(),
            "add_internal_note".into(),
        ])),
    }))
}
```

The policy receives `connection:support__search_tickets` or
`connection:support__add_internal_note` as its resource.

## Supply the policy adapter

The adam code needs only this interface:

```rust
pub enum PolicyDecision {
    Allow { reason: Option<String> },
    RequireApproval,
    Deny { reason: Option<String> },
}

#[async_trait::async_trait]
pub trait ApprovalPolicyProvider: Send + Sync {
    async fn decide(
        &self,
        tenant_id: &str,
        user_id: &str,
        resource: &str,
        input: Option<&serde_json::Value>,
    ) -> PolicyDecision;
}
```

Your provider decides the policy model. A common implementation checks active
tenant membership, finds an exact resource rule before a connection-wide
fallback, evaluates role and input thresholds, and defaults to deny. Keep
those choices in application code rather than encoding a database design into
the agent.

Policy lookup failures should return `Deny` (or the trait method should error),
never silently allow. Recheck authorization inside side-effecting executors
because membership or policy can change while a run is parked.

## Protect the approval response

An approval durably pauses the session and a later request resumes it. Your
HTTP boundary must ensure a caller cannot continue or stream a session owned
by another tenant. Persist session ownership in your application and check it
before proxying:

- `POST /eve/v1/session/:sessionId`, including input responses;
- `GET /eve/v1/session/:sessionId/stream`.

Built-in approval confirms that a human with access to the session approved
the call. It is not a four-eyes workflow that proves a different person or
role approved it. For that requirement, create an application-owned approval
request, notify eligible approvers through a channel, and have policy return
`Allow` only after that request records an authorized decision.

The complete adam integration is one async adapter reused by tools and both
connection protocols. The tenant's rule storage and governance model remain
application concerns.
