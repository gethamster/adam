---
title: "Slack"
description: "Reach your agent from Slack app mentions, DMs, slash commands, and interactive callbacks."
---

The Slack channel puts your agent inside a workspace. It handles `@mentions`, DMs, slash
commands, shortcuts, and interactive callbacks; replies in threads; shows typing indicators; and
turns human-in-the-loop (HITL) prompts into buttons and modals. adam has no Vercel Connect
equivalent, so credentials are always supplied the "portable" way: a bot token and signing secret,
either read from the environment or passed explicitly. See [Channels](./overview.md) for the contract
this builds on.

## Add the channel

There is no `channel!` macro yet (see [Custom channels](./custom.md)), so `agent/channels/slack.rs`
wraps `adam::channels::slack::slack_channel::slack_channel` in the generic `adam::export!` escape
hatch, exactly like `e2e/fixtures/hello/agent/channels/webhook.rs` wraps `define_channel`. The
crate is `adam-channel-slack`; add it as a direct dependency alongside `adam`.

```rust
pub fn slack_channel_env_credentials() -> adam::channels::slack::slack_channel::SlackChannel {
    adam::channels::slack::slack_channel::slack_channel(
        adam::channels::slack::slack_channel::SlackChannelConfig::default(),
    )
}
```

(Compiled version: `docs/snippets/src/channels/platforms/slack.rs`, function
`slack_channel_env_credentials`.)

With `credentials` left at its default, the bot token resolves from `SLACK_BOT_TOKEN` and the
signing secret from `SLACK_SIGNING_SECRET` at request time. Configure the Slack app by hand in
[Slack app settings](https://api.slack.com/apps):

1. Add the `app_mentions:read` and `chat:write` bot scopes. Add `im:history` for DMs, `files:read`
   for inbound attachments, and `files:write` for explicit uploads and automatic long-response
   snippets.
2. Install or reinstall the app, copy its Bot User OAuth Token to `SLACK_BOT_TOKEN`, and copy the
   signing secret from **Basic Information** to `SLACK_SIGNING_SECRET`.
3. Set both values in the target runtime's environment, then start or deploy the agent at a public
   URL.
4. Under **Event Subscriptions**, set the Request URL to `https://your-agent.example/eve/v1/slack`
   (or your [custom route](#routes)). Subscribe to `app_mention`, plus `message.im` for DMs.
5. Under **Interactivity & Shortcuts**, use the same Request URL when the agent uses buttons,
   shortcuts, or HITL prompts.
6. Under **Slash Commands**, create each command your app handles and use the same Request URL.

### Credentials by hand

Pass `credentials` explicitly instead of relying on the environment, or supply a per-workspace
token resolver for a self-managed multi-workspace app (the resolver receives `{ team_id }` when
Slack supplies the app installation workspace):

```rust
pub fn slack_channel_with_allowlist() -> adam::channels::slack::slack_channel::SlackChannel {
    // credentials: SlackChannelCredentials::default() resolves bot_token /
    // signing_secret from SLACK_BOT_TOKEN / SLACK_SIGNING_SECRET.
    // ...
}
```

(Compiled version: `docs/snippets/src/channels/platforms/slack.rs`, function
`slack_channel_with_allowlist` — see the [allowlist](#restrict-who-can-invoke-the-agent) section
below for the full example.)

### Routes

Override the default `/eve/v1/slack` mount with `route`:

```rust
pub fn slack_channel_custom_route() -> adam::channels::slack::slack_channel::SlackChannel {
    adam::channels::slack::slack_channel::slack_channel(
        adam::channels::slack::slack_channel::SlackChannelConfig {
            route: Some("/hooks/slack".to_string()),
            ..Default::default()
        },
    )
}
```

(Compiled version: `docs/snippets/src/channels/platforms/slack.rs`, function
`slack_channel_custom_route`.)

## Audience

Slack public channels are `public`; DMs, group DMs, and private channels are `private`. When an
inbound event does not identify the conversation type, adam checks Slack and treats an ambiguous
or failed lookup as `private`. The audience controls observability content capture, not access to
the channel. See [Audience](./overview.md#audience) for the shared channel model.

## How the channel handles inbound events

### Message hooks

Message hooks return `Some(SlackMentionOutcome { auth, context, title })` to dispatch or `None`
to drop. Public conversations use the returned `title`, or the triggering message text when
`title` is `None`. DMs and private channels always use `"Private message"` so the run title does
not expose message details.

- `on_message` handles Slack `message` events. adam drops messages authored by the installed app
  before this hook runs, preventing self-reply loops. Messages from other bots remain visible;
  check `message.author.map(|a| a.is_bot)` when those should also be ignored.
  `ctx.is_bot_mentioned()` and `ctx.is_subscribed()` (both on `SlackInboundMessageContext`)
  support mention and active-thread policies.
- `on_app_mention` handles only `app_mention` and takes precedence over `on_message`. The default
  (`default_on_app_mention`) derives workspace-scoped auth and posts `"Thinking..."`.
- `on_direct_message` handles only DMs and takes precedence over `on_message`. Bot-authored
  messages and edits are filtered first; Slack requires `message.im` and `im:history`.

| Incoming event         | Handler order                                                        |
| ----------------------- | ---------------------------------------------------------------------- |
| App mention             | `on_app_mention` → `on_message` → `on_event` → built-in mention default |
| Direct message          | `on_direct_message` → `on_message` → `on_event` → built-in DM default   |
| Other Slack message     | `on_message` → `on_event` → ignore                                    |
| Other Events API event  | `on_event` → ignore                                                   |

Only the first available handler runs. A message hook returning `None` drops the message; it does
not continue down the table.

`on_interaction` separately handles user-owned `block_actions` callbacks. adam-owned HITL buttons
and modal submissions go through `on_input_response` instead. adam attaches the triggering Slack
user id to the same model message as its text, preserving speaker attribution without profile
lookups.

Use `on_shortcut` for message shortcuts and global shortcuts configured under **Interactivity &
Shortcuts**. Use `on_slash_command` for commands configured under **Slash Commands**; adam
acknowledges slash commands immediately with an empty `200 OK` and keeps the handler alive in the
background.

The model-visible `<slack_message>` includes `sender_id`, `bot_user_id` when available, and the
`is_mentioned` value from `ctx.is_bot_mentioned()`. Its `<content>` keeps `<@USER_ID>` intact while
converting other mrkdwn to Markdown; routing is unchanged.

#### Restrict who can invoke the agent

A valid Slack signature proves that Slack sent the event. It does not decide which channel or
person your agent should trust. Fail closed in the inbound handler before returning auth,
especially when the app is installed in a shared Slack Connect channel:

```rust
pub fn slack_channel_with_allowlist() -> SlackChannel {
    let allowed_conversations: Arc<HashSet<String>> =
        Arc::new(["C01234567", "D01234567"].map(str::to_string).into());
    let allowed_users: Arc<HashSet<String>> =
        Arc::new(["U01234567"].map(str::to_string).into());

    let conversations = allowed_conversations.clone();
    let users = allowed_users.clone();
    let on_app_mention = Arc::new(move |ctx, message: adam::channels::slack::inbound::SlackMessage| {
        let conversations = conversations.clone();
        let users = users.clone();
        Box::pin(async move { gate(&ctx, &message, &conversations, &users) })
            as std::pin::Pin<Box<dyn std::future::Future<Output = _> + Send>>
    });

    // ... on_direct_message mirrors on_app_mention with the same `gate` helper.

    slack_channel(SlackChannelConfig {
        credentials: SlackChannelCredentials::default(),
        on_app_mention: Some(on_app_mention),
        on_direct_message: Some(on_direct_message),
        ..Default::default()
    })
}

fn gate(
    ctx: &SlackInboundMessageContext,
    message: &SlackMessage,
    allowed_conversations: &HashSet<String>,
    allowed_users: &HashSet<String>,
) -> Result<Option<SlackMentionOutcome>, BoxError> {
    let user_id = message.author.as_ref().map(|author| author.user_id.as_str());
    let is_allowed_user = user_id.is_some_and(|id| allowed_users.contains(id));
    if !is_allowed_user || !allowed_conversations.contains(ctx.slack.channel_id()) {
        return Ok(None);
    }
    let slack_ctx = SlackContext { thread: ctx.thread.clone(), slack: ctx.slack.clone() };
    Ok(default_slack_auth(message, &slack_ctx).map(|auth| SlackMentionOutcome {
        auth: Some(auth),
        context: Vec::new(),
        title: None,
    }))
}
```

(Full source, compiled and tested: `docs/snippets/src/channels/platforms/slack.rs`, function
`slack_channel_with_allowlist`. It checks both `allowed_users` and `allowed_conversations` before
calling `default_slack_auth`, matching the channel id off `ctx.slack.channel_id()`.)

Override every enabled inbound handler; leaving `on_direct_message` out would retain the built-in
DM behavior. Apply the same policy in `on_input_response` so someone who cannot start a turn
cannot resume one through an adam-owned HITL control. Slack Connect can deliver events from
external users, so authorize the explicit user and current conversation IDs your policy expects.

Default Slack auth identifies users by the receiving app installation’s workspace plus Slack user
ID. When installation metadata is absent, it falls back to the event workspace, then an unscoped
Slack identity. Messages and interactive answers therefore keep the same principal and issuer
across Slack Connect or Enterprise Grid event-team differences. Another installation yields a
distinct principal. `team_id` auth attributes and message metadata still describe the event
workspace; custom hooks keep control of their returned auth. Private recipient mappings continue
to pair that admitted principal with the verified Slack author or responder.

Keep authorization checks inside sensitive tools too. The inbound allowlist controls who can start
a turn; tool-level checks control what that authenticated Slack principal may read or change.

`on_input_response` runs after adam decodes a built-in HITL answer but before the parked session
resumes. Return `Some(SlackInputResponseAdmission { auth })` to accept the answer. Returning `None`
or erroring rejects it, leaves the request pending, and keeps the Slack controls active.
`ctx.default_auth` identifies the Slack user who submitted the signed interaction; it does not
authorize that user by itself.

If you omit `on_input_response`, Slack accepts HITL answers with the submitting user's auth
(`default_on_input_response`), regardless of which message or event handlers you define.

#### Continue conversations without repeated mentions

Use `on_message` to handle explicit mentions and continue replies in threads with an active adam
session. `ctx.is_dm_or_private_channel()` returns `true` for DMs, group DMs, and private channels;
Slack message events identify public channels as `channel` and private channels as `group`, so
those events do not require an API lookup. Events such as `app_mention` omit the conversation
type; for those, the helper calls Slack's `conversations.info` API and checks `is_private`.
Missing scopes, API errors, and ambiguous responses return `true` so privacy-sensitive behavior
fails closed. `ctx.is_bot_mentioned()` identifies an explicit mention. `ctx.is_subscribed()` checks
whether the message belongs to a thread with an active adam session. For Vercel Connect
equivalents on other hosts, add `message.channels` (public) and `message.groups` (private) event
subscriptions plus the matching `channels:history` / `groups:history` bot scopes.

#### Load prior thread messages

You get the triggering mention by default, but not the earlier replies in the thread. Set
`thread_context` to fetch and inject them, attributed by stable Slack user id. Use
`ThreadContextSince::LastAgentReply` so repeated mentions inject only what is new:

```rust
pub fn slack_channel_thread_context() -> SlackChannel {
    slack_channel(SlackChannelConfig {
        thread_context: Some(LoadThreadContextMessagesOptions {
            since: Some(ThreadContextSince::LastAgentReply),
        }),
        ..Default::default()
    })
}
```

(Full source: `docs/snippets/src/channels/platforms/slack.rs`, function
`slack_channel_thread_context`.)

`ThreadContextSince` has three variants:

- `ThreadRoot` (the default): every prior message in the thread, on every mention.
- `LastAgentReply`: only messages after this installed agent's last reply, keeping repeated
  mentions incremental. Replies from other Slack bots do not move the boundary.
- `Predicate(Arc<dyn Fn(&SlackThreadMessage) -> bool + Send + Sync>)`: only messages after the
  last one it matches, such as "since the last message that mentioned a particular user".

`thread_context` requires the matching Slack history scope. Omit it when the agent should see
only direct mentions.

#### Control overlapping turns

Accepted Slack messages steer by default. Before assistant answer output or local tool execution
begins, steering interrupts pending model generation and continues the same turn with the
correction. Executing tools finish and checkpoint their results first; after answer output starts,
steering waits for the next committed workflow boundary. Set `turn_policy: Some(TurnPolicy::Queue)`
when every active turn should finish first:

```rust
pub fn slack_channel_queue_turn_policy() -> SlackChannel {
    slack_channel(SlackChannelConfig {
        turn_policy: Some(TurnPolicy::Queue),
        ..Default::default()
    })
}
```

(Full source: `docs/snippets/src/channels/platforms/slack.rs`, function
`slack_channel_queue_turn_policy`.)

With `Queue`, adjacent messages with matching full auth contexts can combine into one turn,
keeping their attachments and context in order. Messages from different users, or from the same
user with different authorization attributes, stay separate. Batching follows session-inbox order,
and turns still share the thread's session history.

Message hooks also receive thread-bound session operations directly on `ctx.operations` /
`ctx.thread`: `send`, `respond`, `cancel`, `compact`, `clear`, `reset`, and `resolve_session`.
`cancel` remains useful for a Stop button: it cancels without sending replacement input.

#### Reset a conversation

Reset terminally retires the session that currently owns the thread, including any in-flight turn.
The next delivered message starts a new session with fresh history, state, and a new
session-scoped sandbox. Reset returns a status of `reset` (with the previous session id) or
`no_active_session`; both outcomes are successful.

### Other Events API callbacks

Use `on_event` for subscribed events such as `reaction_added`, `team_join`, or `channel_created`.
It receives the raw, open-ended `SlackEventEnvelope` and owns control flow. Call
`ctx.send(message, options)` zero, one, or many times to start turns, using
`SlackEventSendOptions` for `target`, `auth`, `context`, `history`, `title`,
`task_delivery_policy`, and `idempotency_key`.

The optional `history` imports plain user/assistant conversation before caller context and
the new message. Both generic event sends and `receive_on_slack` validate it before address
lookup or an external `initial_message` post. App-owned history IDs remain data.

Use a stable `idempotency_key` for retries of the same intended send. Prefix it
with its source so independent senders do not accidentally reuse it. A threadless
target with no `initial_message` derives its provisional Session address from the
validated key. Same-key sends reach that Session and remembered duplicates are
ignored even if their message changes. Distinct keys choose distinct threadless
Sessions; an omitted key starts fresh. An actual `thread_ts` or an
`initial_message` post supplies its own anchor.

This send key is separate from Slack's event-ID cache, which can suppress an
already handled Events API callback before `on_event` runs. It grants no caller,
approval, or tool authority. Existing Session caller checks still apply. Each live
Session remembers its last 1,024 distinct delivery keys; duplicates do not refresh
the window. An evicted key can run again, and a retry after the Session ends and
releases its address can start another Session/thread. An unknown write outcome
is not proof that the address is free and must not trigger a blind retry or
replacement. Keys do not make outbound posts or other effects exactly once;
work before the Session send, including an `initial_message`, can repeat.

`on_event` covers JSON `event_callback` deliveries only. URL verification, slash commands, and
interactive payloads do not reach it. Slash commands reach `on_slash_command`; add every desired
event and required OAuth scope to the Slack app's Event Subscriptions configuration so other
callbacks reach their handlers.

### Slack API calls outside a handler

Inside inbound webhook handlers, `ctx.slack.request(operation, body)` (via the raw-API escape
hatch on `SlackHandle`) is the raw-API call. Outside a handler context — a schedule resolving
reactions on old messages, for example — call `adam::channels::slack::api::call_slack_api` directly
with a resolved `SlackBotToken`; `resolve_slack_bot_token` materializes a `SlackBotToken` to a
string when you need the bearer token itself. `call_slack_api` form-encodes the body, since
Slack's JSON support is partial (`conversations.replies` rejects JSON).

### Delivery

The default handlers reply in-thread and show activity. Typing indicators post automatically:
`"Thinking…"` on inbound, `"Working…"` on `turn.started`, a truncated reasoning snippet on
`reasoning.appended`, and an action label on `actions.requested`. The built-in `message.completed`
handler renders responses up to 12,000 characters inline. Longer responses are uploaded unchanged
as a Markdown snippet named `eve-response.md` with a short in-thread note, which requires the
`files:write` bot scope.

Outbound text preserves bare `@` tokens as literal text. To mention a user, embed Slack's
`<@USER_ID>` syntax directly or use `channel.thread.mention_user(user_id)`.

Slack's per-message search capability is available as `message.action_token`. The adapter reads
the first nonblank `action_token` from the event or its `assistant_thread` object. Default message
auth, including `default_slack_auth`, copies it into the `action_token` auth attribute for tools
that call Slack's Real-time Search API. A later message without a token does not reuse it.

Treat this attribute as a credential. It does not establish caller identity or grant approval;
Slack validates its lifetime and app binding alongside the bot token. Keep it out of model text,
logs, and replies.

### Human-in-the-loop (HITL)

HITL renders as Slack buttons and selects. Fixed-choice actions and freeform modal submissions
pass through `on_input_response` before the parked session resumes.

Approval and question prompts, tool inputs, and answers escape `&`, `<`, and `>` in Slack blocks
and fallback text. A model-written `<!channel>` or `<url|label>` displays as typed, keeping its
destination visible. Authored `Card(...)` text remains Slack mrkdwn; escape untrusted values
before placing them in your own cards.

Set `approval_channel` to choose where each input request appears, including tool approvals and
questions. Return `SlackApprovalChannel::DirectMessage` when the request must be visible only to
the Slack user who triggered the turn, or `SlackApprovalChannel::Thread` for the normal shared
thread. If adam cannot resolve the triggering Slack user for a direct message, it logs the
undelivered request and posts no fallback, so private delivery fails closed.

Authorization prompts split public status from private credentials. A sign-in challenge (OAuth
URL, device code) is a credential. Anyone who completes it binds their identity to the session's
connection. The default `authorization.required` handler posts a public, link-free status in the
thread, delivers the actual challenge ephemerally to the Slack user recorded for the event’s
`principal_id` (device code included), and then updates that public status when
`authorization.completed` fires. Accepted signed messages and input responses record the
application principal’s association with their verified Slack author or responder before delivery,
including the first turn. Later speakers preserve other principals’ associations. This recipient
map does not grant approval permission. An absent or unmapped event principal receives no private
challenge; the public status reports that private delivery was unavailable without exposing the
link or code. Approval candidate feedback likewise uses the event’s responder principal. The handler receives a
`SlackAuthorizationEventContext` with `post_ephemeral`, `post_direct_message` (needs the `im:write`
scope), and `state`. There is, intentionally, no public `post` and no raw API access.

Private thread sign-in prompts include a Cancel button bound to the original held turn. The
prompt is removed after cancellation is accepted or the session reports that the turn has ended.
Retryable delivery failures leave the prompt available.

### Proactive sessions

Start a session without an inbound message through `ctx.to(slack, target).send(message, auth)`
from another channel, or the equivalent from a schedule `run` handler (see
[`receive_on_slack`](https://docs.rs/adam-channel-slack) for the low-level entry point). The
proactive target (`SlackReceiveTarget`) shape is `{ channel_id, installation_team_id?, thread_ts?,
initial_message?, audience? }`. It defaults to `unknown`; pass `audience` only when the caller
already knows the destination's visibility.

To post without invoking the model, use `ctx.thread.post(...)` in an inbound Slack handler or
`channel.thread.post(...)` in an events handler. For application-managed retries and
deduplication, see
[Durable cross-channel notifications](../patterns/durable-cross-channel-notifications.md).

### Attachments

Inbound files behind authenticated Slack URLs are staged with `fetchFile`. See
[File uploads](./custom.md#file-uploads) for the contract. Private file downloads resolve credentials
from the session's app installation workspace and require the Slack bot token's `files:read`
scope.

Staged files live in the session sandbox under `/workspace/attachments`. Session history keeps a
reference to that path, not a second copy of the Slack file.

## Final replies

The default renderer posts replies as native Markdown. If Slack rejects a payload as too large
or malformed, Adam uploads the same reply as a Markdown snippet. Long replies go directly to a
snippet; this requires the bot's `files:write` scope. Other failures do not trigger an automatic
resend of the answer.

Custom renderers can use
`adam::channels::slack::reply_delivery::post_completed_slack_reply` with a string or
`SlackCompletedReply::Blocks { markdown, blocks, text }`. The helper tries the supplied blocks,
then the supplied Markdown, then a snippet. Fallbacks use only the content passed to the helper.

If a final reply still fails, Adam posts a short notice with an error ID and tells the model on
the next message that the user did not see the reply. The notice contains no answer text. The
model note is consumed once, including when posting the notice itself failed.

## What to read next

- [Channels overview](./overview.md): the channel contract and every built-in channel
- [Auth & route protection](../guides/auth-and-route-protection.md): authenticating inbound traffic
