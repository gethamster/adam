# Notion comments

`adam::channels::notion` exposes a native `NotionAdapter` behind the additive
`channel-notion` feature. Construct `NotionAdapterConfig` with the connection API
token, webhook verification token, and bot display name. `api_url: None` uses
`https://api.notion.com/v1/` with Notion version `2026-03-11`. Resolve secrets from
application credentials or the environment. HTTPS is required except explicit
loopback HTTP in local tests. Requests retain the configured origin and base path,
never follow redirects, and bound JSON responses.

Register the adapter with `ChatConfig` or the existing Chat channel bridge, and
deliver signed events through `Chat::webhook`. The configured verification token
checks `x-notion-signature` before dispatch. Comment events retrieve the actual
comment and resolve its provider parent; a webhook's page metadata cannot select
another destination. The adapter retains only an opaque weak reference to its
receiving Chat. Reusing an adapter across different live runtimes rejects; an
expired runtime causes webhook entry to fail with `NotInitialized`.

The current credential's provider identity and a bounded own-post cache identify
self events. Chat drops those messages before subscription reads or callbacks;
other bots remain eligible. These sender facts grant no user authorization.

| Thread | Scope |
| --- | --- |
| `notion:{page}` | Comments on that page. |
| `notion:{page}:{discussion}` | One discussion on that page. |
| `notion:{page}:block:{block}` | Comments whose direct parent is that whole block. |

UUIDs accept compact or hyphenated forms and normalize to lowercase hyphenated
IDs. Invalid IDs reject before HTTP. Discussion scope takes precedence when
encoding a typed address with both discussion and block fields.

Public edits, deletes, and single-message reads retrieve the comment before
returning content or writing. Discussion scope requires the actual discussion ID;
whole-block scope requires the exact direct parent block. All forms require the
comment's current containing page to match. Block-parent comments trigger a fresh
provider ancestry walk that bypasses initial and intermediate memory/state cache
entries. A successful walk repairs every visited block mapping, including when
the resulting page is foreign and the mutation rejects. Walks stop after 20 blocks
and reject cycles earlier. Cached ancestry supplies information, never mutation
authority.

Missing comments or ancestors yield a generic ownership error. Permission,
rate-limit, and transport failures stop the write and retain redacted error
classifications. If ownership succeeds but the subsequent write returns 404, the
error explains that only comments created by this connection can be changed.
Public mutations require **Read comments**; checking block ancestry also requires
**Read content**. A write grant alone is insufficient.

Posting supports page, discussion, and whole-block destinations and returns the
provider's discussion address. Posting chunks stay within 1,900 UTF-16 units
without splitting a Unicode scalar.
Whole-block history verifies current containing-page ownership before listing.
`fetch_history` adds directional pagination;
backward reads walk at most 20 provider pages. Native streaming privately updates
only the comment freshly returned by its own post, without comment or block
ownership reads on each delta. Provider failures propagate without retrying the
operation through another path.

`ScopedChatTools` binds a live Chat registration and trusted fixed destination.
Tool arguments cannot replace that binding. A forged target comment is still
checked by the adapter even when the destination fence is satisfied. Provider
visibility and destination ownership do not grant per-user authorization.

This adapter covers the native comment surface described here. Automatic
catalog/setup wiring, subscription verification-token provisioning, file upload,
and other unchanged Notion SDK surfaces are separate. Live Notion account
qualification is separate from loopback HTTP and native Chat tests.
