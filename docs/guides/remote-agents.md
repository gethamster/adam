---
title: "Remote Agents"
description: "Call another adam (or eve-compatible) deployment as a subagent over HTTP."
---

A remote subagent calls another running deployment's `/eve/v1/session` the same way a local
subagent calls a child session — the model sees the same `{ message, agentId?, outputSchema? }`
shape either way. Use one when the specialist lives in its own deployment: a different team owns
it, it scales independently, or it's simply not part of this agent's source tree. Because the
wire protocol stays `eve`-compatible, a remote target can be an adam deployment or an eve
deployment.

## Define a static remote subagent

```rust title="agent/subagents/weather.rs"
use std::sync::Arc;
use adam::{TokenValue, bearer};

adam::subagent_remote! {
    url: "https://weather-agent.example.com",
    description: "Answers weather, temperature, forecast, wind, rain, and snow questions.",
    auth: bearer(TokenValue::Resolver(Arc::new(|| {
        Box::pin(async { Ok(std::env::var("WEATHER_AGENT_TOKEN").unwrap_or_default()) })
    }))),
}
```

(Compiled version: `docs/snippets/src/guides/remote_agents.rs`, module
`weather_remote_subagent`.)

There is no `name` field — the tool name is derived from the file path, same as a local subagent.
`auth` is optional; omit it for an intentionally public or trusted-network target.

## Select the remote contract

Existing definitions default to `RemoteAgentProtocol::NativeUnversioned`, which preserves the
native Adam create, callback, and answer contract. Select the current Eve outbound contract
explicitly for an Eve deployment:

```rust title="agent/subagents/research.rs"
use adam::RemoteAgentProtocol;

adam::subagent_remote! {
    url: "https://research.example.com",
    description: "Researches the requested topic.",
    remote_protocol: RemoteAgentProtocol::Current,
}
```

(Compiled version: `docs/snippets/src/guides/remote_agents.rs`, module
`current_eve_remote_subagent`.)

`Current` requests remote protocol 3 and supports its question, approval, sign-in, and budget
callbacks with child-owned settlement. It accepts the earlier protocol-2 result contract and
negotiates once only after an explicit pre-admission refusal. A successful response with a
missing, malformed, or unknown version may have created a child; it never selects native mode
or authorizes another create. The selected profile, accepted version, and each invocation's
parent coordinates remain bound to that opening across retries and reloads. Changing the
profile does not upgrade an existing child handle.

Remote creates copy the parent session's `SessionCapabilities` from the native owner context.
`requestInput: true` stays true, explicit false stays false, and absent readiness sends an empty
capabilities object. The same value is retained through a clean protocol downgrade. Tool input
and remote credentials do not grant readiness or approval authority; the child still owns each
question, approval, sign-in, and its settlement.

Independent background remote work is canceled through its task owner using the existing
task-cancellation operation; retained parent-turn coordinates identify routing.

Answers use the retained remote definition's fresh credentials. When `forward_principal` is
set, an answer forwards its own accepted caller identity rather than the original run's identity.
HTTP admission alone does not approve a request; the child must settle the matching interaction.
The public native Session stream remains version 25. This outbound contract does not migrate
native clients to the current Eve stream format or change inbound remote protocol admission.

## Resolve the URL at runtime

Read an environment variable (or any other runtime source) for the target URL by passing a
`RemoteAgentUrl::Resolver` instead of a literal string:

```rust title="agent/subagents/weather.rs"
use std::sync::Arc;
use adam::RemoteAgentUrl;

adam::subagent_remote! {
    url: RemoteAgentUrl::Resolver(Arc::new(|| {
        Box::pin(async {
            Ok(std::env::var("WEATHER_AGENT_URL")
                .unwrap_or_else(|_| "https://weather-agent.example.com".to_string()))
        })
    })),
    description: "Answers weather, temperature, forecast, wind, rain, and snow questions.",
}
```

(Compiled version: `docs/snippets/src/guides/remote_agents.rs`, module
`runtime_url_subagent`.)

## Forward the caller's identity

Pass `forward_principal: true` to carry the dispatching turn's session principal across the hop,
so the remote deployment's per-user connections resolve as the real caller instead of as this
deployment:

```rust title="agent/subagents/site-ops.rs"
use adam::{TokenValue, bearer};

adam::subagent_remote! {
    url: "https://site-ops.example.com",
    description: "Executes site operations as the requesting user.",
    auth: bearer(TokenValue::Static("static-deployment-token".to_string())),
    forward_principal: true,
}
```

(Compiled version: `docs/snippets/src/guides/remote_agents.rs`, module
`forward_principal_subagent`.)

The receiving deployment must opt in with `trusted_forwarders` — see
[Accepting forwarded identity from another deployment](./auth-and-route-protection.md#accepting-forwarded-identity-from-another-deployment).
Without that, the receiver rejects the forwarded principal with `403`.

### Preserving trace content

A trusted forwarding dispatch can also forward the original audience and its trace-content
ceiling, so the receiving deployment's observability capture matches the originating channel's
classification rather than defaulting to `unknown`. This travels alongside the forwarded principal
through the same trust relationship — see
[Channels overview: Audience](../channels/overview.md#audience) for the audience model this extends.

## Static headers, and hiding a remote agent from the model

Pass `headers` for extra request headers, and `tool: false` to keep the remote agent out of the
parent model's tools while an authored workflow tool still reaches it by its path-derived name
through `ctx.agent()`:

```rust title="agent/subagents/internal-ops.rs"
adam::subagent_remote! {
    url: "https://internal-ops.example.com",
    description: "Runs internal maintenance operations.",
    headers: { "x-caller": "adam" },
    tool: false,
}
```

(Compiled version: `docs/snippets/src/guides/remote_agents.rs`, module
`headers_and_hidden_subagent`.)

## Dynamic remote agents

Resolve a remote target before each model call, exactly like a [dynamic subagent](./dynamic-capabilities.md#dynamic-subagents)
— here, available only to callers in the `"us"` region:

```rust title="agent/subagents/weather.rs"
use adam::{DynamicResolveContext, DynamicSubagentResult};
use adam_definitions::subagent::{RemoteAgentInput, define_remote_agent};

adam::dynamic!(subagent |ctx: DynamicResolveContext| async move {
        let is_us = ctx.session.auth.current.as_ref()
            .and_then(|auth| auth.attributes.get("region"))
            == Some(&adam_protocol::AuthAttributeValue::One("us".to_string()));
        if !is_us {
            return Ok::<_, anyhow::Error>(DynamicSubagentResult::None);
        }
        let remote = define_remote_agent(RemoteAgentInput {
            description: "Answers weather questions for US customers.".to_string(),
            url: Some("https://us-weather-agent.example.com".into()),
            ..Default::default()
        });
        Ok(DynamicSubagentResult::Remote(remote))
    });
```

(Compiled version: `docs/snippets/src/guides/remote_agents.rs`, module
`dynamic_remote_subagent`.)

`DynamicSubagentResult` covers both forms from one resolver: `Local(AgentDefinition)` for a
same-process copy (see [Dynamic subagents](./dynamic-capabilities.md#dynamic-subagents)) and
`Remote(RemoteAgentDefinition)` for an HTTP target, alongside `None` to omit the subagent entirely
for a given caller.

### Credentials for an existing dynamic child

A dynamic child retains the immutable parent frame and successful memo observations that selected
its opening destination. Later sends, answers, stream proxy requests, and cancellation reconstruct
the current resolver against those opening observations. Credential callbacks run freshly only
after the source, name, and URL still match that child. A later parent selection cannot supply
credentials to an older child's destination.

Use memos for observations such as tenant IDs, then construct credential callbacks outside the
memo. Memo values are data, not authorization capabilities. Reconstruction cannot run a producer
for a new memo key, read conversation messages, or access the parent sandbox; a resolver that
requires any of those must open a new child. Missing or corrupt opening records refuse delivery.
The opening record stays in private parent-run storage: resolved credentials, headers, callbacks,
and the binding itself never enter public child facts or outbound request bodies. Stream proxy
ownership is authenticated before private lookup or credential evaluation.

Remote requests refuse redirects, so credential headers stay at the validated destination. A
confirmed private start record reuses that exact child on retry without another create request.
If a request may have been dispatched but its child binding is unconfirmed, the original start
stays reserved. An authorization refusal before dispatch leaves it resumable.

## What to read next

- [Subagents](../subagents/index.md): the shared delegation model (local, remote, and workspace).
- [Auth & route protection](./auth-and-route-protection.md#accepting-forwarded-identity-from-another-deployment): trusting a forwarded principal.
- [Dynamic capabilities](./dynamic-capabilities.md#dynamic-subagents): the local dynamic-subagent form.
