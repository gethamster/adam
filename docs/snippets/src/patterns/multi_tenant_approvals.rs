//! Snippets for `docs/patterns/multi-tenant-approvals.md`.

use std::sync::Arc;

use adam::{Approval, ApprovalContext, ApprovalStatus, ToolContext, ToolError};
use adam::{ConnectionDefinition, OpenApiSpecSource, ToolFilter};
use adam_connections::definitions::mcp::McpClientConnectionDefinition;
use adam_connections::definitions::openapi::OpenApiConnectionDefinition;
use adam_protocol::AuthAttributeValue;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Which surface an approval decision is being made for (`Surface` in eve's example).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Surface {
    Connection,
    Tool,
}

fn tenant_id_of(auth: Option<&adam_protocol::SessionAuthContext>) -> Option<String> {
    match auth?.attributes.get("tenantId") {
        Some(AuthAttributeValue::One(value)) => Some(value.clone()),
        _ => None,
    }
}

/// A tenant policy decision (`ApprovalPolicyDecision` from "Supply the policy adapter").
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyDecision {
    Allow { reason: Option<String> },
    RequireApproval,
    Deny { reason: Option<String> },
}

/// The eve-facing interface a tenant policy provider implements
/// (`ApprovalPolicyProvider` in "Supply the policy adapter"). A real implementation checks active
/// tenant membership, finds an exact resource rule before a connection-wide fallback, evaluates
/// role and input thresholds, and defaults to deny.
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

/// A minimal in-memory policy provider so this pattern is exercised by
/// `cargo test -p docs-snippets`: it allows every resource for a tenant except one it is told to
/// deny, and never allows an unrecognized tenant.
pub struct StaticApprovalPolicies {
    pub known_tenants: Vec<String>,
    pub denied_resource: Option<String>,
}

#[async_trait::async_trait]
impl ApprovalPolicyProvider for StaticApprovalPolicies {
    async fn decide(
        &self,
        tenant_id: &str,
        _user_id: &str,
        resource: &str,
        _input: Option<&serde_json::Value>,
    ) -> PolicyDecision {
        if !self.known_tenants.iter().any(|t| t == tenant_id) {
            return PolicyDecision::Deny {
                reason: Some("unknown tenant".into()),
            };
        }
        if self.denied_resource.as_deref() == Some(resource) {
            return PolicyDecision::Deny {
                reason: Some("resource denied by policy".into()),
            };
        }
        PolicyDecision::Allow { reason: None }
    }
}

/// Adapts tenant policy into an eve/adam [`Approval`] decision (`agent/lib/tenant-approval.rs`'s
/// `decideTenantApproval`). Requires the current and initiating caller to belong to the same
/// tenant before consulting policy, and rejects tool input that tries to select another tenant.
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

/// The shared policy singleton `approval = ...` closures below close over
/// (`export { approvalPolicies }` in eve's example).
fn approval_policies() -> &'static StaticApprovalPolicies {
    static POLICIES: std::sync::OnceLock<StaticApprovalPolicies> = std::sync::OnceLock::new();
    POLICIES.get_or_init(|| StaticApprovalPolicies {
        known_tenants: vec!["acme".into()],
        denied_resource: None,
    })
}

/// `approval = tenant_tool_approval()` on an authored tool, from "Apply it to an authored tool".
pub fn tenant_tool_approval() -> Approval {
    Approval::Policy(Arc::new(|ctx| {
        Box::pin(
            async move { decide_tenant_approval(Surface::Tool, ctx, approval_policies()).await },
        )
    }))
}

/// `approval = tenant_connection_approval()` on a connection, from "Apply it to an OpenAPI
/// connection" / "Apply it to an MCP connection".
pub fn tenant_connection_approval() -> Approval {
    Approval::Policy(Arc::new(|ctx| {
        Box::pin(async move {
            decide_tenant_approval(Surface::Connection, ctx, approval_policies()).await
        })
    }))
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TransferFundsInput {
    pub destination_account_id: String,
    pub amount: f64,
    pub currency: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TransferFundsOutput {
    pub transfer_id: String,
}

/// `agent/tools/transfer_funds.rs`. Approval runs before `execute`; the executor still derives
/// and enforces tenancy again, because approval is a gate, not authorization.
/// Transfer funds from the current tenant's account.
#[adam::tool(approval = tenant_tool_approval())]
pub async fn transfer_funds(
    input: TransferFundsInput,
    ctx: &dyn ToolContext,
) -> Result<TransferFundsOutput, anyhow::Error> {
    let tenant_id = tenant_id_of(ctx.session().auth.current.as_ref())
        .ok_or_else(|| anyhow::anyhow!("An authenticated tenant is required."))?;
    let idempotency_key = format!("{}:{}", ctx.session().id, ctx.session().turn.id);
    let _ = (
        tenant_id,
        idempotency_key,
        input.amount,
        input.currency,
        input.destination_account_id,
    );
    Ok(TransferFundsOutput {
        transfer_id: "tr_1".into(),
    })
}

/// `agent/connections/billing.rs`: the same adapter gates every generated OpenAPI operation. The
/// qualified operation name (`billing__updateSubscription`) lets tenant policy distinguish reads
/// from writes.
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

/// `agent/connections/support.rs`: the policy receives `connection:support__search_tickets` or
/// `connection:support__add_internal_note` as its resource.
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

#[cfg(test)]
mod tests {
    use adam::ConnectionProtocol;

    use super::*;

    fn session_auth(tenant_id: &str, principal_type: &str) -> adam_protocol::SessionAuthContext {
        adam_protocol::SessionAuthContext {
            attributes: std::collections::BTreeMap::from([(
                "tenantId".to_string(),
                AuthAttributeValue::One(tenant_id.to_string()),
            )]),
            authenticator: "app".into(),
            issuer: None,
            principal_id: "user_1".into(),
            principal_type: principal_type.into(),
            subject: None,
        }
    }

    #[tokio::test]
    async fn allows_a_known_tenant_and_denies_an_unknown_one() {
        let policies = StaticApprovalPolicies {
            known_tenants: vec!["acme".into()],
            denied_resource: None,
        };

        let allow = policies
            .decide("acme", "u1", "tool:transfer_funds", None)
            .await;
        assert_eq!(allow, PolicyDecision::Allow { reason: None });

        let deny = policies
            .decide("other", "u1", "tool:transfer_funds", None)
            .await;
        assert!(matches!(deny, PolicyDecision::Deny { .. }));
    }

    #[test]
    fn tenant_id_of_reads_the_attribute() {
        let auth = session_auth("acme", "user");
        assert_eq!(tenant_id_of(Some(&auth)), Some("acme".to_string()));
        assert_eq!(tenant_id_of(None), None);
    }

    #[test]
    fn connections_stamp_their_protocol_and_approval() {
        let billing = billing_connection();
        assert_eq!(billing.protocol(), ConnectionProtocol::OpenApi);
        assert!(billing.approval().is_some());

        let support = support_connection();
        assert_eq!(support.protocol(), ConnectionProtocol::Mcp);
        assert!(support.approval().is_some());
    }
}
