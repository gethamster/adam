---
title: "Dynamic Capabilities"
description: "Resolve a model, subagent, connection, tool, skill, or instructions set per session or turn with adam::dynamic!."
---

Everything static — `adam::agent! { model: "..." }`, a `#[adam::tool]` function, a
`define_mcp_client_connection`, a skill's markdown — has a dynamic counterpart:
`adam::dynamic!(<kind> { "event": handler, .. })`. One macro backs every dynamic slot; the `kind`
identifier (`tools`, `skills`, `instructions`, `connections`, `subagent`, `model`) selects the
resolver's return type and which events are legal for it
(`crates/adam-macros/src/simple.rs::expand_dynamic`). Every kind supports `"session.started"` and
`"turn.started"`; `"step.started"` is additionally supported for tools, skills, instructions, and
connections (not for `subagent` or `model`).

## Dynamic models

Resolve the model per session — for example, routing image-containing turns to a vision-capable
model while everything else uses a cheaper text model:

```rust title="agent/agent.rs"
adam::agent! {
    model: adam::dynamic!(model {
        "session.started": |_event, _ctx| async move {
            Ok::<_, anyhow::Error>("anthropic/claude-sonnet-5".to_string())
        },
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

adam::dynamic!(subagent {
    "session.started": |_event, ctx: DynamicResolveContext| async move {
        if !caller_is_enterprise(&ctx) {
            return Ok::<_, anyhow::Error>(DynamicSubagentResult::None);
        }
        let model = ctx.model.as_ref().map(|model| model.id.clone())
            .unwrap_or_else(|| "openai/gpt-5.5-mini".to_string());
        let mut agent = AgentDefinition::new(model.as_str());
        agent.description = Some("Analyze financial and accounting data.".to_string());
        Ok(DynamicSubagentResult::Local(agent))
    },
});
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_finance_subagent`.)

`step.started` is not supported for subagents. A nullish result removes the subagent's description
and tool definition from the model-visible surface; the subagent's filesystem manifest is always
compiled. See [Subagents](../subagents/index#conditional-availability).

## Dynamic tools

Return a map of tools built at runtime instead of one fixed `#[adam::tool]` function — one query
tool per warehouse table, in this example. Unlike a static tool, a dynamic resolver builds a
`ToolDefinition` directly against raw JSON, since there is no per-call `Input`/`Output` struct to
derive a schema from when the set of tools is only known at runtime:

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

adam::dynamic!(tools {
    "session.started": |_event, _ctx: DynamicResolveContext| async move {
        let mut out = BTreeMap::new();
        out.insert("orders".to_string(), query_tool("orders", &["id", "customer_id", "total"]));
        out.insert("users".to_string(), query_tool("users", &["id", "email"]));
        Ok::<_, anyhow::Error>(DynamicToolResult::Map(out))
    },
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

When a process resumes an active parked turn, adam tries to rebuild its authored
`turn.started` tool callbacks without requiring `with_callback_rebind()`.
The persisted tool names and durable callback closure data remain authoritative;
fresh resolver output does not replace the pending call's captured data. If an
ordinary authored resolver fails or no longer returns a tool, that tool's missing
callback fails its call while other work can continue. Framework-derived
resolvers that use `with_callback_rebind()` still require successful restoration,
and selected Inline completion tools still fail their binding boundary when an
exact executor cannot be restored.

An approval keeps the requested turn tool's exact descriptor privately with its
pending call. If answering it starts a new conversation turn, only that approved
call uses its original name and closure; the next model sees the new turn's tool
definitions. The retained descriptor is removed when the call settles.

Between turns, an ordinary new-message transition skips the previous turn's
resolver and evaluates the next `turn.started` event in its new context. An
accepted earlier approval restores only the requested call at its recorded
origin. Rust closure captures are not serialized
automatically: use `ToolDefinition::new_durable` with an explicit JSON closure
snapshot for values that must survive a restart. This does not make secrets in
an arbitrary live closure durable.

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

adam::dynamic!(skills {
    "session.started": |_event, ctx: DynamicResolveContext| async move {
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
    },
});
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_team_playbook`.)

## Dynamic instructions

Build system-role content from the caller's attributes. Omitting `role` (the default) keeps it out
of durable history — unlike eve's `role: "user"` form for content that should join the
conversation, which adam's `InstructionsDefinition` also supports (see
[Instructions](../instructions)):

```rust title="agent/instructions/persona.rs"
use adam::{DynamicResolveContext, DynamicInstructionsResult, InstructionsDefinition};

adam::dynamic!(instructions {
    "session.started": |_event, ctx: DynamicResolveContext| async move {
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
    },
});
```

(Compiled version: `docs/snippets/src/guides/dynamic_capabilities.rs`, module
`dynamic_persona_instructions`.)

## Dynamic connections

One connection per account enabled for the current caller:

```rust title="agent/connections/accounts.rs"
use std::collections::BTreeMap;
use adam::{ConnectionDefinition, DynamicConnectionResult, DynamicResolveContext, McpClientConnectionDefinition};

adam::dynamic!(connections {
    "session.started": |_event, ctx: DynamicResolveContext| async move {
        if ctx.session.auth.current.is_none() {
            return Ok::<_, anyhow::Error>(DynamicConnectionResult::None);
        }
        let mut out = BTreeMap::new();
        out.insert("prod".to_string(), ConnectionDefinition::Mcp(McpClientConnectionDefinition {
            url: "https://mcp.cloud.example.com".to_string(),
            description: "Production (acct_123)".to_string(),
            instance_key: Some("acct_123".to_string()), // stable, non-secret — see below
            protocol_version_discovery: None, auth: None, approval: None,
            headers: None, tool_call: None, tools: None,
        }));
        Ok(DynamicConnectionResult::Map(out))
    },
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

### Events and recovery

Dynamic connection resolvers run at `session.started` or `turn.started`. Their resolver context
exposes authenticated session identity and channel kind, but not conversation history, delivery
payloads, tool inputs, or free-form channel metadata.

## Execution order

Dynamic resolvers run after hooks, on the same event (see
[Sessions, runs & streaming](../concepts/sessions-runs-and-streaming#dispatch-order)): channel
handler → metadata projection → hooks → dynamic resolvers. By the time a resolver runs, channel
metadata for that step is already current.

## What to read next

- [Reference: Rust API](../reference/rust-api): the full `dynamic!` macro reference.
- [Connections](../connections/overview): the static connection shape dynamic connections build on.
- [Tools](../tools/overview): the static tool shape dynamic tools build on.
- [Session context](./session-context): the `ctx` accessors a resolver's `DynamicResolveContext` extends.
