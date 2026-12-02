---
title: "Linear"
description: "Reach your agent through Linear Agent Sessions, with native Agent Activities for progress, questions, and responses, and portable credentials."
---

The Linear channel uses Linear's Agent Session surface rather than ordinary comments. Users
delegate work to the agent from Linear, adam receives `AgentSessionEvent` webhooks at
`/eve/v1/linear`, and the channel replies with native Agent Activities, including `thought`,
`action`, `elicitation`, `response`, and `error`. adam has no Vercel Connect equivalent, so the
access token and webhook secret are always supplied the portable way. See
[Channels](./overview.md) for the contract this builds on.

## Set up the Linear app

`agent/channels/linear.rs` wraps `adam::channels::linear::linear_channel::linear_channel` in
`adam::export!` (there is no `channel!` macro yet — see [Custom channels](./custom.md)). Add
`adam-channel-linear` as a direct dependency alongside `adam`. To let the agent search and update
Linear through MCP, install the separate Linear connection with `adam add connection/linear`.

1. Create the Linear OAuth app and enable Agent Session events.
2. Configure the OAuth authorize URL with `actor=app` and grant the app scopes that let it appear
   as an agent in Linear, including `app:assignable` and `app:mentionable`.
3. Subscribe to the `AgentSessionEvent` webhook category so Linear sends `created` events when the
   agent is delegated or mentioned and `prompted` events when the user continues the session.
4. Point the webhook URL at `https://<deployment>/eve/v1/linear` (or your custom `route`).

```rust
pub fn linear_channel_env_credentials() -> LinearChannel {
    linear_channel(LinearChannelConfig::default())
}
```

(Compiled version: `docs/snippets/src/channels/platforms/linear.rs`, function
`linear_channel_env_credentials`.) With `credentials` left `None`, the access token resolves from
`LINEAR_AGENT_ACCESS_TOKEN`, then `LINEAR_ACCESS_TOKEN`, then `LINEAR_API_KEY`, then
`LINEAR_API_TOKEN`, and the webhook secret from `LINEAR_WEBHOOK_SECRET`.

```bash
LINEAR_AGENT_ACCESS_TOKEN=lin_api_... # posts Agent Activities and creates proactive sessions
LINEAR_WEBHOOK_SECRET=...             # verifies Linear-Signature
```

### Explicit credentials and a narrower skew window

Linear webhook signature verification accepts timestamps within 60 seconds by default, as Linear
recommends. Set `max_skew_ms` to a different window only when you intentionally accept delayed
retries — use the narrowest window that fits your retry policy:

```rust
pub fn linear_channel_explicit_credentials() -> LinearChannel {
    linear_channel(LinearChannelConfig {
        credentials: Some(LinearChannelCredentials {
            access_token: Some("lin_api_example".into()),
            webhook_secret: Some("whsec_example".into()),
            ..Default::default()
        }),
        max_skew_ms: Some(15_000),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/linear.rs`, function
`linear_channel_explicit_credentials`.) Linear sends webhook signatures in `Linear-Signature`;
adam verifies the HMAC over the raw body and rejects stale `webhookTimestamp` values. If a trusted
gateway verifies Linear before the request reaches adam, pass `credentials.webhook_verifier`
instead of a webhook secret — your custom verifier must then enforce its own timestamp policy,
since `max_skew_ms` does not apply to it.

## How the channel handles messages

### Dispatch

The default hook (`default_on_agent_session`) dispatches `created` and `prompted` Agent Session
events. The Linear context includes `app_user_id` when available, plus the agent session, issue,
comment, and organization identifiers. The session continues with `agent-session:<id>`.

### Delivery

Turn start posts an ephemeral `thought`, tool calls post ephemeral `action` activities, final
assistant text posts a durable `response`, and failures post `error` activities. When the model
emits text before a tool call, adam buffers the first non-empty line and uses it as the next
ephemeral Linear `thought`, mirroring Slack's typing-status behavior.

### Human-in-the-loop (HITL)

Human-in-the-loop (HITL) input requests render as Linear `elicitation` activities. When the user
replies to the Agent Session, the channel resolves that prompt back to the pending adam input
request and resumes.

### Connection authorization

When a user-scoped connection needs authorization, the default channel posts Linear's native
`auth` elicitation with the provider's sign-in URL, targeted to the Linear user who started the
session. URL-less device flows render their instructions and user code as a plain elicitation.
After authorization finishes, the channel posts a thought with the outcome.

### Proactive sessions

Start a session without an inbound webhook from a schedule or another channel's `to(...)` call.
See [Proactive sessions](#custom-hooks) below for the target shape.

### Attachments

Markdown images hosted at `https://uploads.linear.app` in Agent Session prompts are fetched with
the resolved Linear access token and included as image file parts. adam sends the bearer token
only to that exact HTTPS origin; images from other hosts remain markdown text. If a Linear upload
fails or returns non-image content, adam preserves its markdown reference and continues the text
turn. Other inbound file attachments are not supported on this channel today.

### API handle

Event handlers receive a Linear handle exposing `create_activity`, `list_activities`, and
`update_session` for custom Agent Activity delivery and Agent Session metadata.

## Custom hooks

Return `Ok(Some(LinearInboundDispatch { auth, context, title }))` to dispatch, or `Ok(None)` to
acknowledge without waking the agent:

```rust
pub fn linear_channel_restricted_to_ops_team() -> LinearChannel {
    linear_channel(LinearChannelConfig {
        on_agent_session: Some(Arc::new(|_ctx, event: LinearAgentSessionEvent| {
            Box::pin(async move {
                if event.action != "created" && event.action != "prompted" {
                    return Ok(None);
                }
                Ok(Some(LinearInboundDispatch {
                    auth: Some(default_linear_auth(&event)),
                    context: Some(vec![
                        "Only make reversible changes unless the issue says otherwise."
                            .to_string(),
                    ]),
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/linear.rs`, function
`linear_channel_restricted_to_ops_team`.) Restrict dispatch to a subset of Linear teams or
projects by inspecting `event.agent_session.issue` in `on_agent_session`. Add extra context by
returning `context` alongside `auth`, as above.

Override event delivery on `events` when you want more specific Agent Activities — for example, an
`input.requested` override that posts an `elicitation` activity built from the request prompts, or
a `message.completed` override that skips posting when the finish reason is `tool-calls`.

Add session-level links when your agent creates an external artifact, through the Linear handle's
`update_session` with an added external URL (`{ label, url }`).

## Proactive sessions

Use the channel's proactive target to continue an existing Agent Session or create one from a
Linear issue or root comment. The target accepts an existing `agent_session_id`, or an `issue_id`
or root `comment_id` to create a new session before sending the message. For issue or comment
targets, the channel calls Linear's proactive Agent Session mutations before starting the adam
turn. For an existing `agent_session_id`, it skips session creation and only seeds the
continuation token.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [MCP connections](../connections/mcp.md): use the Linear MCP connection when the agent needs to
  inspect or edit Linear data from another channel
