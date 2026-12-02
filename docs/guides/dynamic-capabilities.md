---
title: "Dynamic Capabilities"
description: "Resolve a model, subagent, connection, tool, skill, or instructions set before each model call with adam::dynamic!."
---

Everything static — `adam::agent! { model: "..." }`, a `#[adam::tool]` function, a
`define_mcp_client_connection`, a skill's markdown — has a dynamic counterpart:
`adam::dynamic!(<kind> |ctx| async move { ... })`. One macro backs every dynamic slot; the
`kind` identifier (`tools`, `skills`, `instructions`, `connections`, `subagent`, `model`) selects
the resolver’s return type. The runtime evaluates the function before each model call against
an immutable frame. There is no event map or handler precedence.

The context exposes `session` (including auth and parent), `channel`, `conversation`, `model`,
optional opening `turn`, `now`, and `position`. `ctx.messages().await` reads current model history;
`ctx.get_sandbox().await` obtains the sandbox. Both methods return errors during cold restoration,
where a resolver must use its retained frame and memo observations instead.

## Reuse work with a scoped memo

A resolver is evaluated again as the session advances. Use `ctx.memo.get_or_init(key, producer)`
for JSON observations that should be reused. The key is JSON; include the frame values that
identify the intended scope. For example, adding the opening turn id makes an observation
specific to that turn. The producer receives a stable `idempotency_key` and an `abort` token for
its external operation. Only keys used by the latest successful evaluation remain retained.

```rust
let key = adam::serde_json::json!({
    "lookup": "account-region",
    "principal": ctx.session.auth.current.as_ref().map(|auth| &auth.principal_id),
});
let region = ctx.memo.get_or_init(key, |occurrence| async move {
    // Forward occurrence.idempotency_key and occurrence.abort to the external lookup.
    Ok(adam::serde_json::json!("us"))
}).await?;
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`memoized_region_subagent`.)

## Dynamic models

Resolve the model from the current frame before each model call:

```rust title="agent/agent.rs"
adam::agent! {
    model: adam::dynamic!(model |_ctx| async move {
            Ok::<_, anyhow::Error>("anthropic/claude-sonnet-5".to_string())
        }),
}
```

(Compiled version: `docs/snippets/src/root/agent_config.rs`, function `dynamic_model_config`.)

A resolver's turn cancellation propagates through its error causes even before the cancellation
signal fires. It does not record or emit a terminal model-selection failure.

## Dynamic subagents

A subagent's `agent.rs` can resolve to different configurations — or nothing — per caller. This
example exposes a finance specialist only to callers on the enterprise plan, reusing the parent's
effective model when one has already been selected:

```rust title="agent/subagents/finance/agent.rs"
use adam::{AgentDefinition, DynamicResolveContext, DynamicSubagentResult};

fn caller_is_enterprise(ctx: &DynamicResolveContext) -> bool {
    ctx.session
        .auth
        .current
        .as_ref()
        .and_then(|auth| auth.attributes.get("plan"))
        == Some(&adam_protocol::AuthAttributeValue::One("enterprise".to_string()))
}

adam::dynamic!(subagent |ctx: DynamicResolveContext| async move {
        if !caller_is_enterprise(&ctx) {
            return Ok::<_, anyhow::Error>(DynamicSubagentResult::None);
        }
        let model = ctx.model.as_ref().map(|model| model.id.clone())
            .unwrap_or_else(|| "openai/gpt-5.5-mini".to_string());
        let mut agent = AgentDefinition::new(model.as_str());
        agent.description = Some("Analyze financial and accounting data.".to_string());
        Ok(DynamicSubagentResult::Local(agent))
    });
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_finance_subagent`.)

A `DynamicSubagentResult::None` result removes the subagent's description
and tool definition from the model-visible surface; the subagent's filesystem manifest is always
compiled. See [Subagents](../subagents/index.md#conditional-availability).

## Dynamic tools

Return a map of tools built at runtime instead of one fixed `#[adam::tool]` function — one query
tool per warehouse table, in this example. Unlike a static tool, a dynamic resolver builds a
`ToolDefinition` directly against raw JSON, since there is no per-call `Input`/`Output` struct to
derive a schema from when the set of tools is only known at runtime.

Tool selection combines static authored tools before dynamic tools and keeps the first entry
for each name. Current connection names and their `<connection>__` namespaces are reserved.
A pending approval retains the definition and policy captured for that call.

```rust title="agent/tools/query.rs"
use std::collections::BTreeMap;
use std::sync::Arc;
use adam::{DynamicResolveContext, DynamicToolResult, JsonValue, ToolContext, ToolDefinition, ToolOutcome};

fn query_tool(table: &str, columns: &[&str]) -> Arc<ToolDefinition> {
    let description = format!("Query {table}. Columns: {}", columns.join(", "));
    let input_schema = adam::serde_json::json!({
        "type": "object",
        "properties": { "sql": { "type": "string" } },
        "required": ["sql"],
        "additionalProperties": false,
    }).as_object().cloned().expect("object literal");
    let table = table.to_string();
    Arc::new(ToolDefinition::new(
        description,
        input_schema,
        Arc::new(move |input: JsonValue, _ctx: Arc<dyn ToolContext>| {
            let table = table.clone();
            Box::pin(async move {
                let sql = input.get("sql").and_then(JsonValue::as_str).unwrap_or_default();
                Ok(ToolOutcome::from(adam::serde_json::json!({ "table": table, "sql": sql, "rows": [] })))
            })
        }),
    ))
}

adam::dynamic!(tools |_ctx: DynamicResolveContext| async move {
        let mut out = BTreeMap::new();
        out.insert("orders".to_string(), query_tool("orders", &["id", "customer_id", "total"]));
        out.insert("users".to_string(), query_tool("users", &["id", "email"]));
        Ok::<_, anyhow::Error>(DynamicToolResult::Map(out))
    });
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_query_tools`.)

A map return names each tool by its bare key (`orders`, `users`, ...), not a file slug — there is
no file per dynamic tool. eve's deeper dynamic-tools material (durable-callback packaging so a
tool's closures survive redeploys — `defineDurableCallback`/`defineDurableSchema`) maps to
`adam_context`'s durable-callback support (`crates/adam-context/src/lib.rs`'s module doc comment
references `tools/durable-callbacks.ts`); this page does not reproduce that mechanism in detail —
confirm the exact API there before authoring dynamic tools meant to survive a redeploy with
in-flight sessions.

An in-flight call keeps its captured durable descriptor. A later model call can see freshly
resolved tools without changing the original call’s name or closure. Use
`ToolDefinition::new_durable` with an explicit JSON closure snapshot for values that must
survive a restart. Ordinary Rust closure captures are not serialized automatically.

## Dynamic skills

Serve a skill only for callers with a matching attribute — here, each team's own playbook:

```rust title="agent/skills/team_playbook.rs"
use adam::{DynamicResolveContext, DynamicSkillResult, SkillDefinition};

fn playbook_for(team: &str) -> Option<&'static str> {
    match team {
        "support" => Some("# Support playbook\n\nEscalate billing disputes to #billing."),
        _ => None,
    }
}

adam::dynamic!(skills |ctx: DynamicResolveContext| async move {
        let team = ctx.session.auth.current.as_ref()
            .and_then(|auth| auth.attributes.get("team"))
            .and_then(|value| match value {
                adam_protocol::AuthAttributeValue::One(team) => Some(team.as_str()),
                adam_protocol::AuthAttributeValue::Many(teams) => teams.first().map(String::as_str),
            });
        Ok::<_, anyhow::Error>(match team.and_then(playbook_for) {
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
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_team_playbook`.)

## Dynamic instructions

Build system-role content from the caller's attributes. Omitting `role` (the default) keeps it out
of durable history — unlike eve's `role: "user"` form for content that should join the
conversation, which adam's `InstructionsDefinition` also supports (see
[Instructions](../instructions.md)):

```rust title="agent/instructions/persona.rs"
use adam::{DynamicResolveContext, DynamicInstructionsResult, InstructionsDefinition};

adam::dynamic!(instructions |ctx: DynamicResolveContext| async move {
        let plan = ctx.session.auth.current.as_ref()
            .and_then(|auth| auth.attributes.get("plan"))
            .map(|value| match value {
                adam_protocol::AuthAttributeValue::One(plan) => plan.clone(),
                adam_protocol::AuthAttributeValue::Many(plans) => plans.first().cloned().unwrap_or_default(),
            })
            .unwrap_or_else(|| "free".to_string());
        Ok::<_, anyhow::Error>(DynamicInstructionsResult::Some(
            InstructionsDefinition::system(format!(
                "The caller is on the {plan} plan. Match the depth of your answers to it."
            )),
        ))
    });
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_persona_instructions`.)

## Dynamic connections

One connection per account enabled for the current caller:

```rust title="agent/connections/accounts.rs"
use std::collections::BTreeMap;
use adam::{ConnectionDefinition, DynamicConnectionResult, DynamicResolveContext, McpClientConnectionDefinition};

adam::dynamic!(connections |ctx: DynamicResolveContext| async move {
        if ctx.session.auth.current.is_none() {
            return Ok::<_, anyhow::Error>(DynamicConnectionResult::None);
        }
        let mut out = BTreeMap::new();
        out.insert("prod".to_string(), ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://mcp.cloud.example.com".to_string(),
            description: "Production (acct_123)".to_string(),
            instance_key: Some("acct_123".to_string()), // stable, non-secret — see below
            protocol_version_discovery: None, auth: None, approval: None,
            forward_principal: None,
            headers: None, tool_call: None, tools: None,
        }));
        Ok(DynamicConnectionResult::Map(out))
    });
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_account_connections`.)

### Naming and conflicts

For a single returned definition, the filename supplies the connection name. For a map, each bare
map key becomes a connection name. Every entry must build a `ConnectionDefinition::Mcp` or
`::OpenApi`. `instance_key` is the stable, non-secret identity adam hashes into durable
authorization state — set it on every authenticated dynamic connection and change it whenever the
account or endpoint changes, so durable authorization resumes cannot cross resolved instances.

### Frame and restoration

Connection resolvers use the same immutable frame and scoped memo as other dynamic definitions.
Use a stable, non-secret `instance_key` for the account or endpoint identity. History and sandbox
access are live capabilities; they are unavailable when rebuilding from a retained binding.

## Execution order

The runtime prepares the current frame and evaluates dynamic definitions before each model call.
Use the scoped memo to reuse external observations across preparations and to rebuild a retained
definition after a process restart.

## What to read next

- [Reference: Rust API](../reference/rust-api.md): the full `dynamic!` macro reference.
- [Connections](../connections/overview.md): the static connection shape dynamic connections build on.
- [Tools](../tools/overview.md): the static tool shape dynamic tools build on.
- [Session context](./session-context.md): the `ctx` accessors a resolver's `DynamicResolveContext` extends.
