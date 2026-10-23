# GitLab

GitLab comments map to native Chat threads. Merge requests and issues supply parent
metadata; comments become messages, and discussion replies retain the discussion
address. The adapter supports GitLab.com, Self-Managed, and Dedicated REST bases.

Run `adam add channel/gitlab` to configure the channel, or run
`adam integration setup gitlab` in an existing agent. Setup stores the API and
webhook tokens in Adam's encrypted channel vault and writes
`agent/channels/gitlab.rs`. The generated module reads the vault with environment
fallback and enables the facade's `channel-gitlab` feature.

Configure an access token with GitLab's `api` scope. Set the project or group
webhook URL to `https://<your-host>/eve/v1/gitlab` and enable Comments and, when
needed, Emoji events. Configure either webhook signing or a shared secret.

| Variable | Purpose |
| --- | --- |
| `GITLAB_TOKEN` | Required API access token. |
| `GITLAB_WEBHOOK_SIGNING_TOKEN` | Webhook HMAC key, optionally prefixed with `whsec_`. |
| `GITLAB_WEBHOOK_SECRET` | Shared webhook secret when signing is unavailable. |
| `GITLAB_BOT_USERNAME` | Optional explicit mention/self-detection username. |
| `GITLAB_BOT_USER_ID` | Optional positive numeric bot identity. |
| `GITLAB_API_URL` | Optional REST base, including `/api/v4`; defaults to GitLab.com. |

When both webhook tokens are configured, a supplied signature must validate;
failed signatures never fall back to the shared secret. Without a signature,
the shared secret applies. A custom verifier in an explicit Rust configuration
replaces token verification. `AsyncCustom` also supports an awaited verifier
without blocking admission; returned errors and synchronous or future panics
reject the request. API requests retain their configured origin and base
path and never follow redirects.

The adapter discovers missing bot identity through a bounded `GET /user` lookup.
Failed discovery leaves initialization available, then retries at most once per
30-second cooldown. A numeric ID takes precedence over the explicit username.
Unknown identity without an explicit username suppresses hooks, and a newly
created comment can establish the bot's numeric ID. These bot facts identify the
sender and never grant a user's authorization.

## Native API

The facade exposes the adapter and its typed extensions under
`adam::channels::gitlab`. `GitLabAdapter::from_env()` builds an adapter from the
variables above; `GitLabAdapterConfig::from_values` also accepts a vault-backed
resolver. `gitlab_bridge` exposes the ordinary Chat runtime for custom handlers,
and `gitlab_channel` supplies the scaffolded native channel. Both convenience
constructors use in-process `MemoryState` for Chat subscriptions and locks. For
persistent Chat state, construct `ChatSdkChannelConfig` with a persistent
`StateAdapter` and register `GitLabAdapter` through `chat_channel`. Durable Adam
sessions do not make the default Chat subscription store persistent.

`ChatAdapter` supplies ordinary posting, edits, deletes, reactions, message lookup,
backward history, subject lookup, and thread metadata. `GitLabThreadId::parse`
validates thread addresses before they enter API paths. Project/channel methods
separately accept the project address in this table:

| Address | Meaning |
| --- | --- |
| `gitlab:42:mr:3` | All comments on merge request 3. |
| `gitlab:42:issue:3` | All comments on issue 3. |
| `gitlab:42:issue:3:abc123` | One discussion on issue 3. |
| `gitlab:42` | Project/channel address. |

`fetch_history` adds forward paging through `GitLabFetchOptions` and
`GitLabHistoryDirection`. Both directions return messages oldest first, omit
system/internal/confidential notes, and preserve GitLab's continuation header
after filtering. Discussion reads apply the limit to the first or last messages
according to direction. Current parent visibility is checked on history and
single-note reads.

`fetch_channel_info` returns project metadata. `list_channel_threads` returns open
merge requests in descending update order, including each root message and last
reply time. Root IDs use `mr-{iid}` because descriptions are not comments;
single-message lookup returns no note for those IDs, and edits, deletes, and
reactions reject them. The existing `list_threads` subject-only API remains
available.

`GitLabCard::render` produces GLFM for titles, subtitles, styled text, fields,
sections, links, images, dividers, action/link buttons, and tables. Charts expose
their underlying data as an ASCII table, and text inputs expose their label.
Action buttons become inert labels because GitLab comments have no button
callback transport. The existing shared Chat Card shape retains its historical
wire format and uses the same renderer for its supported children.

`post_with_files` uploads files to the addressed project, appends their Markdown
references in caller order, and posts the completed comment. Markdown references
such as `~label`, `!3`, and `#3` pass through unchanged. Frozen Chat emoji
placeholders render as Unicode, and reaction names accept its normalized names
and Slack aliases. Adding an existing reaction succeeds only when a paginated
lookup proves that the bot already owns it; removal selects only the bot's award.

`request`, `request_with_query`, and `request_multipart` expose authenticated
API-relative REST calls.
They return JSON or null for HTTP 204, retain redacted status classifications
through `GitLabError::kind`, and expose numeric `retry-after` for rate limits.
Provider error bodies are not included in errors. Frozen Chat exposes readable
400/422 reasons from provider message strings, field arrays, and error strings;
the native adapter deliberately retains its body-redaction boundary and exposes
the validation classification and HTTP status instead.

| Capability | Support |
| --- | --- |
| Post, reply, edit, delete | Yes. |
| Files, GLFM cards/tables/images, mentions | Yes. |
| Add/remove reactions, user/subject lookup | Yes. |
| History, thread/project metadata, open merge-request lists | Yes. |
| Streaming | Buffered; one completed comment, with no empty placeholder. |
| Typing | No-op. |
| DMs, ephemeral/scheduled posts, channel-wide history/posts | Unsupported. |
| Interactive buttons, selects, modals, slash commands | Unsupported. |
| Message edit/delete webhook events | Ignored. |

Native qualification and immutable-source evidence are recorded in
[the GitLab completion section](../upstream-channels.md). Named live GitLab.com,
Self-Managed, and Dedicated qualification requires a configured service account;
loopback HTTP tests do not establish that qualification.
