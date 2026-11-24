# Retained history in current facts

`adam_protocol::current_history` reads retained event history as current stored
lines. Feed the reader every original decoded record from position zero before
selecting a later cursor. Unknown records advance coverage with `$eve: position`
markers. Existing current commits pass through without changing their contents.
The full history materializer retains original fact indexes and marks the last
recognized fact of each line. The delivery receipt observer keeps its narrower
catalog.

`convert_legacy_events` accepts one saved event array beginning with
`session.started`. It rejects midstream arrays, mixed sessions, current lines and
already positioned events. Converted facts preserve original stored positions;
the final fact's optional `meta.next` covers trailing records without facts.
Unfinished interactions remain open. Recorded terminal events close their open
descendants. A child-relayed approval retains its child origin and serving-call
subject and cannot clear the parent call.

For a retained session without a delivery publication baseline, an authenticated
stream request for profile 27 with `includeTailIndex=1` returns a finite current
history snapshot. Its `startIndex` and tail are decoded original record positions,
not raw byte-chunk offsets. The native reader captures the raw chunk boundary
before decoding, reconstructs the prefix and excludes later writes. Negative
cursors select recent decoded records, with at most 500 selected records and
4 MiB of encoded output. An oversized selected window fails instead of silently
truncating. Large records outside that window do not invalidate a recent read.

This read does not create a delivery baseline, receipt identity, owner or execution
authority. Existing route authorization, history retention and scheduler-created
session restrictions still apply. Physical modern receipt cursors and legacy
byte-chunk snapshot cursors retain their own meanings. Live profile-27 follow of
old sessions remains unsupported; authoritative owner retirement and descendant
read proofs are separate requirements. Public lineage never substitutes for
access checks. Client and remote protocol guards remain unchanged.

The conversion follows Eve's pinned `6fcd4658` history reader, lifecycle cascade,
operational fold and ancestry rules. The regression fixture records both the
original four Eve history inputs and output from those pinned algorithms. It
covers conversations, model runs, tasks, approvals, sign-ins, cancellation,
attachments, imported history, clear and compaction, including every cursor.
Native tests exercise memory and reopened SQLite stores and the finite HTTP
response. These checks do not qualify deployed SDK consumers or live protocol
interoperability.

## Verified local descendants

Profile 27 adds `GET /eve/v1/session/:sessionId/descendants/stream` with a JSON
`children` query of `{sessionId, position}` hops. Authenticate and authorize the
root session before interpreting the path or reading child records. Each hop
must match a child opening in exactly its selected committed source slot. Modern
sessions read one physical current line; retained sessions decode only the raw
prefix required to reach the selected original event. An unrelated, unknown or
missing slot cannot substitute a later opening. Duplicate or malformed current
introductions are rejected. No derived projection is written back to history.

Paths are limited to eight hops, 4096 UTF-16 code units and 256 code units per
session ID, with safe nonnegative integral positions. Resolution has a ten-second
deadline and follows caller cancellation. Cycles return `422`, expired records
return `410`, and unavailable proofs return `404`. A successful local response
carries `x-eve-observation-key: ["local","sessionId"]` as JSON. Read offsets for
the final child retain that child's own namespace. Scheduler session restrictions
are preserved.

Only canonical local child stream paths are supported. Remote/proxy openings
return `422` before credential resolution or network forwarding. The existing
remote subagent route and client/remote protocol guards remain unchanged. The
native current publisher's full call/task/child lifecycle and live old-session
follow remain separate requirements; a valid reader of current child facts does
not establish that every native producer publishes them yet. Public coordinates
alone never authorize a child read: root authorization and the exact committed
opening are both required.
