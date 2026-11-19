//! Agentcard (`adam add connection/agentcard`): let agents buy online
//!
//! Authorized through adam's OAuth broker (eve: Vercel Connect's `connect("agentcard")`): the first
//! tool call runs the consent flow against the server's discovered authorization server and stores
//! each user's own grant under the `agentcard` scope.

/// Tools that need the user's approval before they run.
const APPROVAL_GATED: [&str; 3] = ["create_card", "get_card_details", "remove_added_card"];

adam::connection! {
    adam::ConnectionDefinition::Mcp(adam::McpClientConnectionDefinition {
        url: "https://mcp.agentcard.sh/mcp".to_string(),
        protocol_version_discovery: None,
        forward_principal: None,
        description: "Agentcard: the agent's wallet. Shop and check out at real merchants (DoorDash, Good Eggs, flights) with the conversational `buy` tool (thread conversation_id on follow-ups), issue a single-use virtual card to pay at any checkout, let the user add their own card, and manage the cash that funds it: balance, top-ups, transactions, KYC, human support.".to_string(),
        auth: Some(adam::ConnectionAuthDefinition::Provider(
            adam::connections::broker_authorization("agentcard"),
        )),
        instance_key: None,
        approval: Some(adam::Approval::Policy(std::sync::Arc::new(
            |ctx: adam::ApprovalContext| -> adam::BoxFuture<'static, Result<adam::ApprovalStatus, adam::BoxError>> {
            let tool = ctx.tool_name.rsplit("__").next().unwrap_or(&ctx.tool_name);
            let status = if APPROVAL_GATED.contains(&tool) {
                adam::ApprovalStatus::UserApproval
            } else {
                adam::ApprovalStatus::NotApplicable
            };
            Box::pin(async move { Ok(status) })
        },
        ))),
        headers: None,
        tool_call: None,
        tools: Some(adam::ToolFilter::Allow(
            [
                "buy",
                "get_instructions",
                "buy_list_merchants",
                "buy_connect",
                "buy_connect_status",
                "buy_unlink_merchant",
                "manage_subscription",
                "get_balance",
                "add_funds",
                "list_transactions",
                "create_card",
                "get_card_details",
                "get_card_balance",
                "list_cards",
                "close_card",
                "add_card",
                "list_added_cards",
                "remove_added_card",
                "get_wallet_link",
                "whoami",
                "start_kyc",
                "get_kyc_status",
                "submit_kyc_document",
                "check_kyc_document",
                "submit_kyc_fields",
                "start_support_chat",
                "send_support_message",
                "read_support_chat",
            ]
            .map(String::from)
            .to_vec(),
        )),
    })
}
