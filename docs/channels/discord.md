---
title: "Discord"
description: "Reach your agent from Discord HTTP Interactions, including slash commands, components, and modals."
---

The Discord channel wires your agent into Discord's HTTP Interactions: slash and application
commands, message components, and modal submissions. Discord enforces a three-second ACK deadline,
so the channel acknowledges the command right away and runs the adam work in the background.
adam has no Vercel Connect equivalent, so the application id, bot token, and public key are always
supplied the portable way — read from the environment or passed explicitly. See
[Channels](./overview.md) for the contract this builds on.

## Set up Discord

There is no `channel!` macro yet (see [Custom channels](./custom.md)); `agent/channels/discord.rs`
wraps `adam::channels::discord::discord_channel` in `adam::export!`, exactly like
`e2e/fixtures/hello/agent/channels/webhook.rs` wraps `define_channel`. Add `adam-channel-discord`
as a direct dependency alongside `adam`.

1. Create a Discord application and bot in the
   [Developer Portal](https://discord.com/developers/applications).
2. Register an application command. A string option named `message` lines up with adam's default
   prompt extraction:

   ```bash
   curl -X PUT "https://discord.com/api/v10/applications/$DISCORD_APPLICATION_ID/commands" \
     -H "Authorization: Bot $DISCORD_BOT_TOKEN" -H "Content-Type: application/json" \
     -d '[{"name":"ask","description":"Ask the adam agent","type":1,
       "options":[{"name":"message","description":"What should the agent do?","type":3,"required":true}]}]'
   ```

3. Configure the public `https://…/eve/v1/discord` route (or your [custom route](#routes)) as the
   application's Interactions Endpoint URL.
4. Set `DISCORD_APPLICATION_ID`, `DISCORD_BOT_TOKEN`, and `DISCORD_PUBLIC_KEY`, or pass
   `credentials: Some(DiscordChannelCredentials { .. })` directly.

```rust
pub fn discord_channel_env_credentials() -> DiscordChannel {
    discord_channel(DiscordChannelConfig::default())
}
```

(Compiled version: `docs/snippets/src/channels/platforms/discord.rs`, function
`discord_channel_env_credentials`.)

### Explicit credentials and a custom route

```rust
pub fn discord_channel_explicit_credentials() -> DiscordChannel {
    discord_channel(DiscordChannelConfig {
        credentials: Some(DiscordChannelCredentials {
            application_id: Some("123456789012345678".into()),
            bot_token: Some("bot-token-value".into()),
            public_key: Some("public-key-hex".into()),
            webhook_verifier: None,
        }),
        route: Some("/hooks/discord".to_string()),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/discord.rs`, function
`discord_channel_explicit_credentials`.) Each field of `DiscordChannelCredentials` also accepts a
lazy resolver (`DiscordSecret::provider(|| async { .. })`) instead of a literal value.

### Routes

The interaction route is `POST /eve/v1/discord` by default. Set `route` to mount it elsewhere.

## How the channel handles messages

### Dispatch

`on_command` decides whether to dispatch and under what auth. Return `Ok(Some(DiscordCommandResultValue { auth, .. }))`
to proceed, `Ok(None)` to acknowledge without running the agent, or `Err` to report the command
handler as failed. By default (`default_on_command`), auth comes from the invoking user via
`default_discord_auth`, which sets the authenticator to `discord-interaction`, scopes the
issuer/principal id to the guild when the interaction happened in one (else user-scoped), and sets
`principal_type` to `service` for bot actors or `user` otherwise. It copies the channel,
interaction, user, guild, and member-nick attributes.

```rust
pub fn discord_channel_with_on_command() -> DiscordChannel {
    discord_channel(DiscordChannelConfig {
        on_command: Some(discord_on_command(
            |_ctx, interaction: DiscordCommandInteraction| async move {
                Ok(Some(DiscordCommandResultValue {
                    auth: Some(default_discord_auth(&interaction)),
                    ephemeral: None,
                    context: None,
                    title: None,
                }))
            },
        )),
        on_input_response: Some(discord_on_input_response(|ctx, _interaction| async move {
            Ok(Some(DiscordInputResponseResultValue {
                auth: Some(ctx.default_auth),
            }))
        })),
        ..Default::default()
    })
}
```

(Compiled version: `docs/snippets/src/channels/platforms/discord.rs`, function
`discord_channel_with_on_command`.) `discord_on_command` is a helper that boxes an `async fn`
closure into the `OnCommandFn` trait object the config field expects.

The model-visible `<discord_context>` includes `user_id` and the receiving application's
`application_id`. Event handlers on `events` receive `(event_data, channel, ctx)`, with Discord
platform handles on `channel.discord`.

### Delivery

The default `message.completed` handler edits the deferred response for the first reply and sends
followups after that. If the interaction token is rejected, it falls back to a bot-authenticated
channel message. Long text is split to Discord's 2000-char limit
(`DISCORD_MESSAGE_CONTENT_MAX_LENGTH`, via `split_discord_message_content`), and generated messages
default to no mention parsing (`DISCORD_NO_MENTIONS`).

Typing fires on `turn.started` and `actions.requested`, but only when a bot token is present. In
custom hooks, call `channel.discord.start_typing()` yourself (`trigger_discord_typing_indicator`).

### Human-in-the-loop (HITL)

HITL renders as Discord components (`render_input_request_components`). Confirmations and options
become buttons, `select` displays become a string select, and freeform input becomes a button that
opens a modal (`build_freeform_modal_response`). When the user responds, the parked session
(paused awaiting input) resumes.

Select option IDs must fit Discord's 100-character value limit. An overlong ID fails before the
request is posted; accepted IDs return unchanged as the answer. Labels and descriptions may be
shortened for display.

Buttons, selects, and modal submissions answer as the verified Discord user who made them, using
the same guild or DM principal as commands. Approval policy still decides whether that responder
may settle the request; identifying the presser does not grant approval.

Set `on_input_response` with `discord_on_input_response` to map or reject responders. Its context
provides `default_auth` and a Discord handle. Return `Ok(Some(DiscordInputResponseResultValue {
auth: Some(ctx.default_auth) }))` to admit that identity, `Ok(None)` to drop the answer, or an error
to drop it after logging a safe failure. An accepted result with `auth: None` deliberately delivers
an anonymous answer. Rejected answers leave the pending request unchanged.

If you customize `on_command`, also configure `on_input_response` with matching identity and
admission rules. Until then, button/select answers and modal submissions are dropped, preventing
the default Discord principal from bypassing your command policy or mismatching your mapped users.

### Proactive sessions

Start a session without an inbound interaction through the channel's `DiscordReceiveTarget`
(`{ channel_id, conversation_id?, initial_message? }`) from a schedule or another channel's `to(...)`
call. Either path needs a bot token, supplied by `DiscordChannelCredentials::bot_token` or
`DISCORD_BOT_TOKEN`.

### Attachments

Inbound file attachments are not supported on this channel today.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
