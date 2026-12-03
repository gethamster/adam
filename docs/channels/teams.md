---
title: "Microsoft Teams"
description: "Reach your agent from Microsoft Teams via the Bot Framework Activity protocol, with Adaptive Card human-in-the-loop prompts."
---

The Teams channel runs your agent inside Microsoft Teams as a bot. It takes Bot Framework Activity
POSTs, checks the Bot Connector bearer JWT on each one, and routes message activities to your
agent. Human-in-the-loop (HITL) prompts come back as Adaptive Cards, and replies go out over the
Bot Framework Connector REST API. adam has no Vercel Connect equivalent, so the bot registration
and credentials are always supplied the portable way. See [Channels](./overview.md) for the contract
this builds on.

## Add the channel

`agent/channels/teams.rs` wraps `adam::channels::teams::teams_channel::teams_channel` in
`adam::export!` (there is no `channel!` macro yet — see [Custom channels](./custom.md)). Add
`adam-channel-teams` as a direct dependency alongside `adam`.

```rust
pub fn teams_channel_env_credentials() -> TeamsChannel {
    teams_channel(TeamsChannelConfig::default())
}
```

(Compiled version: `docs/snippets/src/channels/platforms/teams.rs`, function
`teams_channel_env_credentials`.) With `credentials` left `None`, the app id, password, and tenant
id resolve from:

```bash
MICROSOFT_APP_ID=...
MICROSOFT_APP_PASSWORD=...
MICROSOFT_TENANT_ID=...   # optional, single-tenant bots
```

By default the channel mounts at `POST /eve/v1/teams`. Point your Azure Bot or Teams app messaging
endpoint at that public URL. To mount somewhere else, pass `route`:

```rust
pub fn teams_channel_explicit_credentials() -> TeamsChannel {
    teams_channel(TeamsChannelConfig {
        credentials: Some(TeamsChannelCredentials {
            app_id: Some("app-id".into()),
            app_password: Some("app-password".into()),
            tenant_id: Some("tenant-id".into()),
            token_provider: None,
            webhook_verifier: None,
        }),
        route: Some("/api/teams/activity".to_string()),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/teams.rs`, function
`teams_channel_explicit_credentials`.)

## How the channel handles messages

### Dispatch

The default `on_message` (`default_on_message_fn`) handles two cases: personal-chat messages, and
channel or group-chat messages that mention the bot directly. Ambient
resource-specific-consent messages are dropped unless you override it. Before dispatch, adam
strips the mention, adds `<teams_context>` with `user_id`, `bot_id`, and `is_mentioned`, and scopes
channel and group threads by root activity id (`reply_to_id` or, when absent, the activity `id`).

Use the contextual `is_subscribed()` helper on `TeamsInboundMessageContext` to continue active
threads without requiring another mention:

```rust
pub fn teams_channel_continue_without_mention() -> TeamsChannel {
    teams_channel(TeamsChannelConfig {
        on_message: Some(Arc::new(|ctx, message| {
            Box::pin(async move {
                if message.from.role.as_deref() == Some("bot") || message.from.id == message.recipient.id {
                    return Ok(None);
                }
                let is_direct_message = message.scope == TeamsConversationScope::Personal;
                let dispatch = is_direct_message
                    || message.is_bot_mentioned
                    || ctx.is_subscribed().await.unwrap_or(false);
                Ok(dispatch.then(|| TeamsInboundResultValue {
                    auth: Some(default_teams_auth(&TeamsMessageOrInvokeActivity::Message(
                        message.clone(),
                    ))),
                    context: None,
                    title: None,
                }))
            }) as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
        })),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/teams.rs`, function
`teams_channel_continue_without_mention`.) `is_subscribed()` checks whether the conversation has
previously involved the agent.

### Delivery

Replies post as Markdown (`text_format: "markdown"`), with oversized text split across messages
(`TEAMS_MESSAGE_TEXT_MAX_LENGTH`, via `split_teams_message_text`) and a typing indicator sent on
turn start and action requests.

### Human-in-the-loop (HITL)

A human-in-the-loop (HITL) `input.requested` event renders as an Adaptive Card. Approval cards
show the tool input in the card and fallback text. Buttons and options map to `Action.Submit`,
selects to `Input.ChoiceSet`, and freeform to `Input.Text`. Teams may return a submission as a
message or invoke; adam handles both before the normal message mention gate and resumes the thread
recorded in the card.

Prompts, tool inputs, and answered labels display literally in the cards and plain-text message
fallbacks, so a Markdown link keeps its full destination visible.

By default, submissions use the Teams identity of the user who clicked the card. If you customize
`on_message` for an allowlist, configure the same policy in `on_input_response`; adam otherwise
rejects HITL submissions rather than bypassing the message gate.

When a tool approval settles, adam replaces its Adaptive Card with the outcome and responder name.
A response rejected by an approval policy leaves the shared card unchanged.

For invokes that aren't HITL, handle them in `on_invoke`.

### Proactive sessions

Proactive sessions need an existing conversation reference, because the Bot Framework v1 surface
cannot create new chats by Azure Active Directory (AAD) user id. Pass `service_url`,
`conversation_id`, and the other reference fields to the channel's `TeamsReceiveTarget`.

### Attachments

Inbound files are off by default. Opt in to allow personal-scope downloads and public media URLs:

```rust
pub fn teams_channel_with_attachments() -> TeamsChannel {
    teams_channel(TeamsChannelConfig {
        files: Some(TeamsFilesConfig {
            enabled: Some(true),
            allowed_hosts: Some(TeamsAllowedHosts::List(vec![
                "smba.trafficmanager.net".to_string(),
                "contoso.sharepoint.com".to_string(),
            ])),
            upload_policy: None,
        }),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/teams.rs`, function
`teams_channel_with_attachments`.) adam authenticates downloads from Microsoft Bot Connector hosts
with your bot credentials. Downloads from other allowlisted hosts remain unauthenticated.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
