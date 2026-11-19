//! Snippets for `docs/guides/dynamic-capabilities.md`.
//!
//! `adam::dynamic!(<kind> |ctx| async move { ... })` backs every dynamic slot. The kind
//! selects the return type; one ordinary function is evaluated before each model call.
//! The model form also appears in `root/agent_config.rs`.

use std::collections::BTreeMap;
use std::sync::Arc;

use adam::{
    AgentDefinition, ConnectionDefinition, DynamicConnectionResult, DynamicInstructionsResult,
    DynamicResolveContext, DynamicSkillResult, DynamicSubagentResult, DynamicToolResult,
    InstructionsDefinition, JsonValue, McpClientConnectionDefinition, SkillDefinition, ToolContext,
    ToolDefinition, ToolOutcome,
};

/// A dynamic subagent (`agent/subagents/finance/agent.rs`): exposes a local finance specialist
/// only to callers on the enterprise plan, using the parent's effective model when one has
/// already been selected. Mirrors eve's `defineDynamic` finance example.
pub mod dynamic_finance_subagent {
    use super::*;

    fn caller_is_enterprise(ctx: &DynamicResolveContext) -> bool {
        ctx.session
            .auth
            .current
            .as_ref()
            .and_then(|auth| auth.attributes.get("plan"))
            == Some(&adam_protocol::AuthAttributeValue::One(
                "enterprise".to_string(),
            ))
    }

    adam::dynamic!(subagent |ctx: DynamicResolveContext| async move {
        if !caller_is_enterprise(&ctx) {
            return Ok::<_, anyhow::Error>(DynamicSubagentResult::None);
        }
        let model = ctx
            .model
            .as_ref()
            .map(|model| model.id.clone())
            .unwrap_or_else(|| "openai/gpt-5.5-mini".to_string());
        let mut agent = AgentDefinition::new(model.as_str());
        agent.description = Some("Analyze financial and accounting data.".to_string());
        Ok(DynamicSubagentResult::Local(agent))
    });
}

/// A dynamic tool resolver (`agent/tools/query.rs`): one query tool per warehouse table. A map
/// return names each tool by its bare key (`orders`, `users`, ...), not the file slug. Unlike a
/// static `#[adam::tool]` function, a dynamic resolver builds `ToolDefinition` directly against
/// raw JSON — there is no per-call `Input`/`Output` struct to derive a schema from, because the
/// set of tools (and their schemas) is only known at runtime.
pub mod dynamic_query_tools {
    use super::*;

    fn tables() -> Vec<(&'static str, &'static [&'static str])> {
        vec![
            ("orders", &["id", "customer_id", "total"]),
            ("users", &["id", "email"]),
        ]
    }

    fn query_tool(table: &str, columns: &[&str]) -> Arc<ToolDefinition> {
        let description = format!("Query {table}. Columns: {}", columns.join(", "));
        let input_schema = serde_json::json!({
            "type": "object",
            "properties": { "sql": { "type": "string" } },
            "required": ["sql"],
            "additionalProperties": false,
        })
        .as_object()
        .cloned()
        .expect("object literal");
        let table = table.to_string();
        Arc::new(ToolDefinition::new(
            description,
            input_schema,
            Arc::new(move |input: JsonValue, _ctx: Arc<dyn ToolContext>| {
                let table = table.clone();
                Box::pin(async move {
                    let sql = input
                        .get("sql")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default();
                    // A real tool would run `sql` read-only against `table`.
                    Ok(ToolOutcome::from(
                        serde_json::json!({ "table": table, "sql": sql, "rows": [] }),
                    ))
                })
            }),
        ))
    }

    adam::dynamic!(tools |_ctx: DynamicResolveContext| async move {
        let mut out = BTreeMap::new();
        for (table, columns) in tables() {
            out.insert(table.to_string(), query_tool(table, columns));
        }
        Ok::<_, anyhow::Error>(DynamicToolResult::Map(out))
    });
}

/// A dynamic skills resolver (`agent/skills/team_playbook.rs`): serves the caller's team
/// playbook, or nothing for a caller with no matching team.
pub mod dynamic_team_playbook {
    use super::*;

    fn playbook_for(team: &str) -> Option<&'static str> {
        match team {
            "support" => Some("# Support playbook\n\nEscalate billing disputes to #billing."),
            _ => None,
        }
    }

    adam::dynamic!(skills |ctx: DynamicResolveContext| async move {
        let team = ctx
            .session
            .auth
            .current
            .as_ref()
            .and_then(|auth| auth.attributes.get("team"))
            .and_then(|value| match value {
                adam_protocol::AuthAttributeValue::One(team) => Some(team.as_str()),
                adam_protocol::AuthAttributeValue::Many(teams) => {
                    teams.first().map(String::as_str)
                }
            });
        let markdown = team.and_then(playbook_for);
        Ok::<_, anyhow::Error>(match markdown {
            Some(markdown) => DynamicSkillResult::Single(SkillDefinition {
                description: "This caller team's playbook.".to_string(),
                license: None,
                markdown: markdown.to_string(),
                metadata: None,
                files: None,
            }),
            None => DynamicSkillResult::None,
        })
    });
}

/// A dynamic instructions resolver (`agent/instructions/persona.rs`): system-role content built
/// from the caller's plan. Omitting `role` (the default) keeps it out of durable history, unlike
/// the `role: "user"` form eve uses for content that should join the conversation.
pub mod dynamic_persona_instructions {
    use super::*;

    adam::dynamic!(instructions |ctx: DynamicResolveContext| async move {
        let plan = ctx
            .session
            .auth
            .current
            .as_ref()
            .and_then(|auth| auth.attributes.get("plan"))
            .map(|value| match value {
                adam_protocol::AuthAttributeValue::One(plan) => plan.clone(),
                adam_protocol::AuthAttributeValue::Many(plans) => {
                    plans.first().cloned().unwrap_or_default()
                }
            })
            .unwrap_or_else(|| "free".to_string());
        Ok::<_, anyhow::Error>(DynamicInstructionsResult::Some(
            InstructionsDefinition::system(format!(
                "The caller is on the {plan} plan. Match the depth of your answers to it."
            )),
        ))
    });
}

/// A dynamic connections resolver (`agent/connections/accounts.rs`): one MCP connection per cloud
/// account enabled for the current user. `instance_key` is the stable, non-secret identity adam
/// hashes into durable authorization state — set it on every authenticated dynamic connection and
/// change it whenever the account or endpoint changes. A real resolver would also set `auth` (see
/// [Connections](../connections)); this example omits it to keep the sample self-contained.
pub mod dynamic_account_connections {
    use super::*;

    struct Account {
        slug: &'static str,
        label: &'static str,
        account_id: &'static str,
    }

    fn enabled_accounts() -> Vec<Account> {
        vec![Account {
            slug: "prod",
            label: "Production",
            account_id: "acct_123",
        }]
    }

    adam::dynamic!(connections |ctx: DynamicResolveContext| async move {
        if ctx.session.auth.current.is_none() {
            return Ok::<_, anyhow::Error>(DynamicConnectionResult::None);
        }
        let mut out = BTreeMap::new();
        for account in enabled_accounts() {
            out.insert(
                account.slug.to_string(),
                ConnectionDefinition::Mcp(McpClientConnectionDefinition {
                    url: "https://mcp.cloud.example.com".to_string(),
                    protocol_version_discovery: None,
                    forward_principal: None,
                    description: format!("{} ({})", account.label, account.account_id),
                    auth: None,
                    instance_key: Some(account.account_id.to_string()),
                    approval: None,
                    headers: None,
                    tool_call: None,
                    tools: None,
                }),
            );
        }
        Ok(DynamicConnectionResult::Map(out))
    });
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn each_dynamic_kind_builds_its_export() {
        assert!(matches!(
            super::dynamic_finance_subagent::__adam_default(),
            Export::Subagent(_)
        ));
        assert!(matches!(
            super::dynamic_query_tools::__adam_default(),
            Export::DynamicTools(_)
        ));
        assert!(matches!(
            super::dynamic_team_playbook::__adam_default(),
            Export::DynamicSkills(_)
        ));
        assert!(matches!(
            super::dynamic_persona_instructions::__adam_default(),
            Export::DynamicInstructions(_)
        ));
        assert!(matches!(
            super::dynamic_account_connections::__adam_default(),
            Export::DynamicConnections(_)
        ));
    }
}

/// JSON observations are keyed explicitly so the intended principal scope survives restoration.
pub mod memoized_region_subagent {
    use super::*;

    adam::dynamic!(subagent |ctx: DynamicResolveContext| async move {
        let key = adam::serde_json::json!({"lookup":"account-region","principal":ctx.session.auth.current.as_ref().map(|auth| &auth.principal_id)});
        let region = ctx.memo.get_or_init(key, |occurrence| async move {
            // A real lookup forwards these to its external request.
            let _ = (&occurrence.idempotency_key, &occurrence.abort);
            Ok(adam::serde_json::json!("us"))
        }).await?;
        if region != "us" {return Ok::<_, adam::BoxError>(DynamicSubagentResult::None);}
        let mut agent = AgentDefinition::new("openai/gpt-5.5-mini");
        agent.description = Some("Handle this region’s requests.".into());
        Ok(DynamicSubagentResult::Local(agent))
    });
}
