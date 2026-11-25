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
byte-chunk snapshot cursors retain their own meanings. Live profile-27 retained
history uses the distinct observation path described below. General owner recovery
and current client/remote interoperability remain separate requirements. Public
lineage never substitutes for access checks. Client and remote protocol guards
remain unchanged.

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


## Native model production

Modern native sessions publish `model.requested` and `model.started` in one
owned commit before the actual provider branch runs. The opaque native attempt
supplies the stable run ID and selected model reference. Its native turn identity
is distinct from the published turn; the owning session writer binds that turn.
Public events, context values and model-provided identifiers cannot create this
observation or grant writer authority.

Observed completed and failed attempts publish `model.settled` before a later
provider attempt can start. A retry retains the failed outcome of its predecessor.
Turn settlement closes any still-open known model before closing its turn;
unknown owner retirement is not inferred. These commits use the existing private
source journal, serialized publication ordinal and step/attempt writer fence.
Reading history never backfills missing model introductions.

Model lifecycle is independent of paid usage: draining a verified usage receipt
does not close the model observation, and a missing receipt remains unknown spend.
The publisher preserves the instrumentation observer's separate start claim.
Actual native session tests cover completion, nonretryable failure, retry ordering,
provider cancellation and SQLite reopen without republication. Admission tests
verify rejection before the provider effect and preservation of observer claims.
Full call/task/child production and current client/remote interoperability remain
open; these model facts do not establish those broader P1 requirements.


## Native ordinary tool calls

Modern native sessions introduce ordinary inline calls with `call.requested`
from the actual admitted model attempt. The native allocated call ID remains
stable across the approval wait and cold reopen. Public model/history data
cannot create the opaque runner observation used by the session writer.
Provider-managed ownership remains separate.

The actual cleared executor waits for its owned `call.started` commit before
running. A human-approved start commits `interaction.settled` with the start and
references that interaction in `clearedBy`. A request-time policy approval uses
`clearedBy: {"policy":"request"}`; calls needing no approval omit it. A denied
request-time recheck does not start the executor. Explicit human decline commits
the interaction outcome and a rejected call without starting execution.

Native approval replay retains the original verified response, including the
ACP `deny` spelling and its note. Its request identity and decision must agree
with the recorded settlement; the existing exact source-coordinate check still
runs. Idempotent delivery replay reuses its original acceptance.

Actual executor completion or failure settles the call after any required native
completion acknowledgement. A retained typed authorization interrupt stays open;
checking it uses the captured call context. Observed model interruption and turn
closure close only their known open calls. Completed models leave pending calls
with their turn, retaining the original model identity. Global owner retirement
is not inferred.

This slice covers ordinary inline executors. Framework controls, skill and agent
calls, workflow/task dispatch, nested calls and provider-managed current-call
production remain separate work. Public argument and output projections retain
their existing adapter path; this slice publishes lifecycle and capability
metadata without copying raw arguments, output, principals or credentials into
new public facts. Full current human-interaction and client/remote contracts
remain open.


## Native authored background tasks

An authored background tool is distinct from an inline executor. Its initial
receipt does not settle its call. The actual runner retains cleared execution
privately; the session publishes `task.started` and its initiating `call.started`
in one commit after the native turn result has committed the task index and
before sending Ready. An approved start settles its known interaction in that
same commit. The original execution caller remains independent of the verified
approval responder.

The task is an independent root. Its originating model and turn may end while
its call remains task-owned. Completion, failure and cancellation come from a
terminal record written by the native task owner before its notification. The
private record binds the complete terminal view, including output and usage;
its digest is drift evidence, never execution or caller authority. A premature
public terminal view cannot end known native work. Observed terminal sources
are retained on the parent before publication, so cold replay does not require
inventing an introduction or deriving completion from a missing worker.

Source validation, the physical publication journal and step/attempt writer
fences remain in force. Parsing is reused only within one immutable native read,
with exact bytes checked before reuse. Unknown historical task prefixes are not
backfilled. Public task facts expose lifecycle metadata; raw results, arguments,
principals and credentials stay out of these new facts.

This slice covers compiled authored background tools at the root agent. Blocking,
framework, agent, nested and provider-managed call production, task references,
full human interactions, authoritative retirement and current remote/client
interoperability remain open. The inherited multi-task fixture's debug coordination
timeout is retained as a verification limit, with the same failure reproduced on
canonical source. Native producer proof and component CLI publication do not
qualify a deployed SDK consumer or tenant.


## Native blocking workflow calls

Compiled authored blocking workflows receive `call.requested` from the actual
model admission. The native request-time gate or verified approved continuation
retains its exact compiled clearance privately. Before creating the workflow run,
the owner checks that clearance's completed native turn result, committed
coordination task, workflow/input and original requester. It commits
`call.started` first; a human-approved start settles its known interaction and
references it in the same physical commit. The workflow body cannot execute
before this acknowledgement.

A workflow owner records its exact terminal outcome before notifying the parent.
The record binds the full typed message with a private digest; new current facts
contain only lifecycle metadata. An inbound message cannot synthesize that native
record, change its output, or release owned work prematurely. Completion, failure
and native cancellation settle the known call once, preserving original identities
and the physical prefix across SQLite reopen. Caller identity remains the original
requester's when a separately permitted responder approves the action.

Native publication failures remain critical through coordination dispatch. An
uncertain native start is not converted into an ordinary tool error that invites
another model admission; a retried uncertain start refuses another body launch.
Actual SQLite/ChaosStore controls refuse a before-commit `call.started` write
with zero workflow launches or effects and no autonomous model retry. A lost
acknowledgement after commit recovers the exact owned framing, starts one workflow
and publishes one terminal result, including after cold reopen.
Admission hashes remain integrity data, not execution or caller authority.
Unknown historical call prefixes are not backfilled. Constructors default the
optional `ModelTool.blocking_workflow` metadata to None; direct Rust struct
literals must include that field.

This slice covers compiled root authored blocking workflows. Agent, nested,
framework and provider-managed production, task references, the full human and
current client/remote contracts and authoritative retirement remain open. The
older manual engine-driver stack aborts are retained as unqualified setup evidence;
worker-backed native SQLite journeys use default stacks. The inherited multi-task
debug timeout also remains outside qualification. Native proof and CLI publication
do not establish a deployed SDK consumer or tenant.


## Native task-owned questions

A compiled root authored background workflow may ask after its originating turn
ends. The actual task owner records each own `ctx.ask()` request before forwarding
it. A parent observes that exact completed source at a finite child journal cut
before introducing the question. Copied task IDs, source strings, request cards
and notifications cannot replace that native producer record. Current interaction
facts use task scope; the private transition retains original turn lineage and an
optional task owner independently. Ending a turn does not retire a live task's
question. Older turn-owned transitions omit that optional field unchanged.

The task owner records its own accepted answer after the native delivery step
acknowledges the one-shot hook, before its body can finish. The parent verifies
that exact completed owner record before an existing proxy callback may retire
the prompt and before current answer settlement. The verified responder remains
the answerer; the workflow keeps its original execution caller. Forwarding to a
task controller is not this acknowledgement. Native question withdrawal and task
termination settle their known questions once. Cold SQLite reopens preserve the
committed prefix and original ownership.

New current question facts contain presentation and the accepted response, not
the original tool action, arguments, raw result, credentials or principal context.
Unknown historical tasks do not acquire introductions. This slice does not qualify
all individual-signal/multiple-question combinations, claimed descendant prompts,
remote/current-client interoperability or authoritative global retirement. Source
qualification and component CLI publication do not establish a deployed SDK or
tenant.


A standing approval may settle while another approval in the same batch remains
pending. The actual harness still rechecks the retained workflow and arguments
before dispatch. Current call publication then references the original private
allowed-response receipt and preserves its existing settlement rather than
requiring a second response or settling that interaction again. A public approved
fact does not authorize execution.

The native journal retains its existing bytes and framing. Its encoder's
discriminator-first records deserialize directly into their strict record type,
avoiding Serde's intermediate buffers for large private byte arrays. Other field
orders and malformed inputs use the canonical deserializer. Native indices,
ranges, source bytes, receipts and writer ownership are revalidated as before;
there is no global state cache or new journal format.


## Native task-owned sign-ins

A root authored background workflow records its own authorization event before
notifying the parent and acknowledging the existing report barrier. The parent
checks its admitted native task, original body coordinates, completed owner
marker and finite child event cut before invoking a known task's sign-in proxy.
Copied openings and completions, missing attempt IDs and changed coordinates
cannot introduce or retire that task's current prompt. The original provider
callback and requester authorization still own token exchange and execution;
notifications, public history and task IDs grant neither.

A completed parent observation precedes current interaction publication. The
interaction retains the exact attempt ID and task scope even after the parent
turn settles. Current presentation carries the prompt, connection name,
attempt ID and applicable principal audience; it does not copy bearer tokens,
raw tool results or private principal claims. Existing native callback/reveal
behavior remains separate from the incomplete current client/link contract.

Task-view refresh can observe the owner's end before its queued authorization
notification. The native terminal observation therefore also retains exact
sign-in completion sources committed before its terminal marker, using the
same finite event cut. Task-end publication applies those outcomes to known
open interactions before withdrawing the remainder. Native authorization
success, decline, timeout and failure retain their reported meanings; an
unknown historical attempt is never introduced. Current facts and their private
terminal delta commit together. A late duplicate notification does not settle
an already settled interaction again.

Real worker/SQLite controls cover a sign-in after the original turn, an idle
cold reopen, copied notifications, the real native callback with a deterministic provider fixture, original Human
execution, cancellation without an exchange, and a second stable cold prefix.
Earlier fixture/compile/observation failures remain unqualified. A stop during
an active parent notification exposed a separate unqualified usage-handoff
failure; this increment does not claim that recovery path or an OS-process
restart. Broader descendant, framework and provider-managed interactions,
current links/clients/remotes and authoritative retirement remain open.

The measured source-validation path avoids constructing a second private JSON
value tree for canonical publication bindings. Core still folds and validates
the entire terminal transition first. Canonical bytes come from the typed
binding serializer; reordered or differently spaced sources retain the same
semantic comparison. Typed default normalization and numeric semantics remain exact. Unknown, duplicate and noncanonical default claims keep
their refusal behavior. There is no persistent/global cache or writer-fence bypass.


## Private channel sign-in reveals

The shared recent pending-authorization lookup retires every known prompt when
its exact Session fails or completes in the captured window. A later requirement
in that window cannot reopen a private link in the ended Session. A foreign Session failure does not retire its prompts,
and a turn completion, failure or cancellation does not end a live background
task's sign-in. The finite captured snapshot, five-second timeout, event budget,
complete parse and exact connection/attempt completion rules still apply.

Telegram's signed group callback compares the verified presser's full identity
with the original pending challenge: authenticator, issuer, principal ID and
principal type, as well as the separate principal ID field. The button's user ID
alone cannot select another requester's private prompt. An older matching own
attempt remains available when a different requester has a newer one. Missing
identity bindings and approval-candidate prompts cannot authorize this reveal.
Teams retains its existing full-identity check and exact attempt selection.
These checks reveal presentation only; provider callbacks remain the token
exchange authority. Current fact audience IDs do not grant private disclosure.

Native Channel and actual Teams/Telegram route controls cover terminal retirement,
late requirements, foreign Session failure, turn-only settlement and identity
mismatches. Telegram uses a signed webhook fixture and local Bot API; Teams uses
its configured verifier and local Connector fixture. Live platform/provider,
current-client/remote and active-model cold recovery remain separate work.


## Current task settlement in private sign-in lookup

Private channel reveal still requires its original retained challenge and full
verified principal. A recent committed current interaction settlement can further
retire that exact attempt even when its legacy completion notification has not
arrived. Current facts never supply a challenge, bearer, callback or identity grant.

The lookup captures the modern physical tail and reads at most its most recent 500 lines
and 4 MiB inside the existing five-second deadline. It stops at the captured tail,
ignores preview progress and unknown fact types, and validates the complete selected
window before returning. All candidate attempts share that one window; an older own
active prompt remains selectable behind a newly settled sibling. Read failures,
malformed settlement records, truncated
snapshots and exceeded budgets refuse disclosure. Only explicit unsupported current
profile/session keeps the existing legacy path. This bounded observation is not an
authoritative global retirement index; settlements outside the recent window and
broader current-client/remote contracts remain separate work.

Actual worker/SQLite journeys exercise an open task sign-in after the parent turn,
idle cold reopen, copied-notification refusal, native completion or cancellation,
and a second stable cold lookup. Provider callbacks remain the token authority.
Live platforms/providers, active-parent-notification recovery, OS-process restart
and a deployed SDK are not claimed.

## Native blocking-workflow sign-ins

An own sign-in from a compiled blocking workflow retains its original receiving
call and turn. Before forwarding, the child commits the authorization event with
its original private acknowledgement. The parent verifies the admitted workflow
input, actual started run, original body coordinates, exact attempt and completed
child event at a finite journal cut before proxying or acknowledging it. Copied
reports, missing attempts and foreign coordinates cannot introduce or retire the
known prompt. A removed own workflow cannot use historical evidence to receive a
credential acknowledgement.

Current introduction and completion follow the actual completed native proxy
and checked admission. Opening the prompt atomically pauses the original turn
and settles its conversational delivery awaiting input. The presentation contains
the sign-in name, prompt, attempt and audience IDs. Bearers, callback URLs and
private principal claims stay outside current facts. Callback token validation,
provider completion and the original execution caller retain their existing
owners.

Cancellation retirement follows the completed native `settleCancelledTurn` step,
including its recorded native turn and before/after state. Its known current turn
and non-task interactions retire together; existing call/model closure records
interrupted receiving work. Independently owned task prompts remain independent.
An applied public cancellation receipt cannot establish a child or provider
terminal outcome. Historical settlement outputs without a recorded native owner
do not acquire retrospective facts.

Real worker/SQLite checks run a compiled workflow through two provider-fixture
sign-ins, partial questions, a held-call cold reopen and a stable final reopen.
The exact current call and turn remain open until native settlement. Four copied
or malformed reports refuse before effects. Exact-turn cancellation withdraws the
original attempt, interrupts its current call, cancels its current turn, performs
no provider completion and remains retired after cold reopen. The complete
owning suites also cover approval, steering, task and nested-child behavior.

This increment covers the root authored blocking-workflow producer. Broader
agent/nested/provider-managed current sign-in producers, current client/remote
interoperability, historical owner reconstruction and authoritative global
retirement remain open. Deterministic provider fixtures and SQLite close/reopen
do not establish a live external provider or OS-process restart. Component source
and standalone CLI publication do not establish a deployed SDK consumer or tenant.

The final scoped checks pass645 distinct cases, with two existing fresh-process
library probes ignored and no filtered cases. Native multi-task settling also
reuses source bindings already typed and validated within the same immutable
native read; fallback decoding and full source checks remain. The earlier owning
aggregate and isolated candidate timeout are retained outside qualification.
The final complete13-case owning suite passes at the original deadlines.


## Native nested workflow sign-ins

A compiled blocking workflow may invoke a local child Session whose own blocking
workflow signs in. Before the root proxies a report, it verifies its actual
recorded parent body and input, the live claimed child handle, and the child's
completed native authorization admission at a finite child journal cut. The
complete original authorization event must match that admission. Current opening
and completion retain the root receiving call and turn, while the child retains
its callback, execution caller and provider authority. A nested report receives
no own-workflow credential acknowledgement from the root.

An unknown authored-call lookup may retain a framework path only for the exact
recorded parent body, actual stored workflow input, original Session and full
body reference. A copied parent call cannot select legacy handling. Forged child
session/name, parent run/call, attempt, completion and coordinates refuse before
the private proxy. Historical child settlements and ended calls cannot introduce
a required attempt. Cancellation withdraws the known root prompt once; a copied
original report cannot reopen it. Current facts omit credentials, callback URLs
and private principal claims.

The scoped checks pass647 distinct cases with two existing library probes ignored
and no filtered cases. Real worker/SQLite journeys cover two child sign-ins,
partial questions, both current question introductions, held/final cold reopens,
eight forged-report controls and cancellation with a copied retired opening.
The candidate copied-parent test exposes one false legacy authorized notice with
zero provider completions before the caller check is fixed. The final complete
owning suites and strict/consumer/format checks pass at unchanged deadlines.

This sign-in packet preserves the stronger failed partial-question candidate,
which is repaired by the following native acknowledgment increment. Broader
producer families, remote/current-client interoperation, historical reconstruction
and global retirement remain separate work. Native fixtures and standalone CLI
publication do not establish a live provider, OS-process restart or deployed SDK
consumer or tenant.

## Native nested question acknowledgments

An incoming nested question resolution is checked in the recorded workflow
namespace before the legacy proxy may retire its request. Its original descriptor,
recorded blocking body and complete input identity, live claimed local child and
actual completed child `routeProxiedDeliver` acknowledgment must agree. Copied
answer text, child identity, parent call and response request identity refuse
before effects. Presentation events do not supply acknowledgment authority.

Current interaction settlement also verifies the actual parent forwarding source
and original receiving turn. Forwarding alone cannot settle the response receipt
or publish a remaining-question pause. The child acknowledgment retires exactly
its original interaction and response. A typed `Respond` carrying several answers
waits for every submitted answer's acknowledgment before returning its open
siblings; the last answer waits for actual parent completion. A legacy `Send`
does not gain response-only completion. Callback, credential and execution
principals stay with their original native owners.

All648 complete affected cases pass, with two existing library probes ignored
and zero filtered cases, plus strict owning lint, Adam/CLI compilation and format.
Real worker/SQLite journeys cover direct and nested workflows, two sign-ins,
partial typed answers, one response containing both answers, cancellation, held
cold reopen and stable final reopen. A partial result returns only the second
question; the final result is completed with no interactions, one original turn
and receiving call, and one answered fact per question. Current facts exclude
credentials and private callback data. Failed canonical, source-namespace and
premature-result diagnostics remain preserved and excluded from the final count.

The native same-turn human-wait P1 is qualified by accepted Source7a95eab0 and
its original automatic4defa237/signed8385 publication. Exact source/tree/recipe,
remote and saved signatures, archive binding and fresh Linux CLI pass in8m20s.
The delivered source also verifies SQLite reopen after a partial typed answer;
its complete27-case child suite replaces the earlier26, for649 relevant composed
cases within746 delivered-source cases. The earlier63554eeb build was superseded
while queued and has no own artifact. Broader current-fact production and
remote/retired-owner contracts retain their own open gaps. No SDK-consumer,
System, tenant or Hamster deployment is included.

## Native blocking-workflow local child facts

A blocking compiled workflow that actually dispatches a local Session child publishes current `call.requested`, `call.started` and `child.opened` facts from its completed native dispatch. The private observation checks the original admitted workflow input, recorded body start and full body identity, the returned claimed local handle, and the actual child workflow. The child invocation has its own call ID while retaining the root public turn and model-run scope. The outer receiving call remains the owner of the workflow's mirrored questions and sign-ins. A child session receives one current opening, with its encoded local stream route and original invocation owner.

Successful or failed child-call settlement requires the exact result computed by the native child runtime and recorded after caller delivery. Before releasing a current child handle, the parent checks the completed child notification step, session, full caller identity, original reply hook and full result. A public result, copied caller, changed hook or repeated settlement cannot supply this authority. A completing native notification retries at its existing durable step boundary. Parent-turn cancellation instead retires outstanding calls as interrupted from the actual native cancellation settlement; it does not invent a successful child result.

Existing native step names, input shapes and order remain intact. New executions add private output observations; completed historical steps without those observations do not gain current introduction or settlement authority. Public facts contain no child credentials or callback tokens. Exact-position descendant observation still requires the root's existing authorization and the committed opening at the selected position.

Verification covers real worker/SQLite execution, nested sign-ins and questions, held and partial-answer reopen, successful completion, cancellation, copied result/body/name/hook controls, repeated settlement, and exact native history-position lookup. This is a scoped producer increment. Ordinary direct-agent, background and remote producer families and broader history/client migration remain open; no whole-gap closure or deployed SDK claim follows from this increment.

The final source passes 664 distinct cases: 622 Session/workflow cases, all 28 child-session cases, and 14 native history-snapshot cases. Two existing Session probes remain ignored and excluded. Strict owning Session/Subagents checks and Adam/CLI compilation pass. Focused development runs are retained and excluded from the final count.

## Live retained-history current facts

Retained pre-upgrade sessions support read-only current-profile live history as well as finite snapshots. An explicit Runtime history-follow method keeps this observation separate from modern receipt publication. Its default is unsupported; the native implementation rechecks history readability and refuses modern baselines on this retained-only path. Root authentication, ownership and scheduler restrictions still precede ordinary and descendant routes. Native modern get_session_lines and delivery ingress do not acquire a baseline from history observation.

Every follow reconstructs the original immutable prefix before its requested decoded-record cursor. Unknown original records advance with the existing position marker. Physical byte chunks, including split UTF-8 and incomplete lines, never redefine source positions. Recent cursors are captured from complete original records and retain the existing 500-record/4MiB selected-window limits; a large older prefix does not reject a valid recent window. Public history remains evidence of recorded work and never grants execution, caller, credential, successor or recovery authority.

A follow waits for new bytes while its actual durable source run is nonterminal, regardless of local worker availability. It wakes on relevant native store notices with the existing 500ms fallback poll. Once that exact source is durably terminal, the reader captures its final physical tail and drains only that prefix, including when the legacy owner omitted StreamClosed. Missing committed chunks and malformed final partial records fail instead of producing a successful ending. Explicit source-stream closure also ends the observation. Dropping or aborting one observer drops its own subscription without changing the owner or another observer. Existing stream lease and heartbeat behavior remain.

Native memory/SQLite and actual HTTP response tests cover from-zero, midstream and recent cursors, live split writes, unknown-slot progress, independent abort, durable terminal-tail ending, malformed final data, partial recent tails, selected-window budgets and cold SQLite reconnect. Full owning protocol/history/route evidence remains the basis for saved-array validation, reasoning/tool/approval/sign-in/child/clear/compaction conversion, child origin and trace preservation. Component CLI packaging cannot establish a deployed SDK. No consumer/System/tenant/Hamster deployment is included.

The retained-history P1 acceptance is qualified by accepted Source1b249ccb and
its original automatic f5e192dd/signed8436 publication. The delivered scope has
1227 composed cases (1036 fresh and191 unchanged Protocol), both signature checks,
source/tree/recipe/archive binding and a fresh Linux CLI pass in14m21s. Broader
current producer/client/remote contracts and general owner recovery remain open.
No SDK-consumer, System, tenant or Hamster deployment is included.
