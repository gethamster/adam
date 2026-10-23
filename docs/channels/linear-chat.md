# Linear Chat comments and sessions

`adam::channels::linear_chat` exposes a native `LinearAdapter` behind the additive
`channel-linear-chat` feature. The existing `adam::channels::linear` Agent Session
channel and its `channel-linear` feature keep their existing interfaces.

Construct `LinearAdapterConfig` with an API authorization value, webhook signing
secret, and bot display name. `api_url: None` uses
`https://api.linear.app/graphql`. API keys use their ordinary authorization value;
OAuth authorization values include `Bearer `. Secrets belong in the application's
credential resolver or environment, not generated or committed Rust. Custom bases
must use HTTPS, except explicit loopback HTTP for local tests. Requests remain on
the configured endpoint, never follow redirects, and bound JSON responses.

Register the adapter with `ChatConfig` or the existing Chat channel bridge. The
adapter accepts signed Linear comment hooks and agent-session prompts through
`Chat::webhook`. HMAC validation and the webhook timestamp check happen before
dispatch. The live receiving registration selects the adapter; a webhook cannot
select another adapter or credentials through its message fields. Keep a separate
adapter instance for each live Chat. The runtime reference is weak, and an expired
runtime causes webhook entry to fail with `NotInitialized`.

Self classification comes from the current credential's provider identity or a
freshly created comment response. A short, bounded own-post cache also recognizes
immediate webhook echoes. The generic Chat runtime drops self messages before
subscription reads or any callback; messages from other bots remain eligible.

| Thread | Scope |
| --- | --- |
| `linear:{issue}` | Issue comments. |
| `linear:{issue}:c:{comment}` | Root comment and its direct replies. |
| `linear:{issue}:s:{session}` | Agent-session history and append-only responses. |
| `linear:{issue}:c:{comment}:s:{session}` | Session history with a comment qualifier. |

`fetch_history` accepts `LinearHistoryOptions` for forward/backward paging. The
ordinary `ChatAdapter::fetch_messages` method uses backward history. Comment
history verifies the root's actual issue before reading replies or resolving
authors. Session history verifies the session's actual issue relation before
reading its comment or activities. Missing ownership never falls back to the
requested issue. Returned history uses the provider's verified issue ID. Session
activity history is oldest first and retains direction-specific cursors.

Public edits, deletes, reactions, and single-message reads retrieve the target
comment and verify the issue. A comment-qualified scope permits only its root or
one direct child. UUID comparisons ignore case. An uppercase issue identifier such
as `ENG-123` may resolve to the provider's issue UUID; other mismatches reject.
Invalid or missing ownership yields a generic error without returning the fetched
content. Other provider failures remain distinct, redacted errors. These
operations require comment read permission in addition to write permission.

Agent-session edits and deletes reject as append-only. Reactions remain guarded
comment operations; reaction removal remains an unsupported no-op. Session
streaming buffers the completed activity. Ordinary comment streaming creates its
own anchor and privately updates only that returned target, without ownership
reads on every delta. Failures propagate without an automatic retry or fallback.

`ScopedChatTools::new` binds trusted application configuration to a live Chat,
registered adapter, and fixed thread. Its invocation methods accept message IDs
and content, never replacement adapter or scope metadata. The destination fence
does not authorize a user; adapter ownership and the application's authorization
policy still apply. Never construct a tool's trusted destination from unvalidated
model arguments or serialized thread metadata.

The native adapter supports the comment/session operations covered here. This
work does not add installation OAuth storage, automatic catalog/setup wiring, or
every unchanged Linear SDK operation. Live Linear account qualification is
separate from the loopback HTTP and native Chat tests.
