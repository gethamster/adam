# Approval response, resource restoration, and workflow dispatch adaptations

This candidate adapts three pinned Eve changes to Adam's native client, harness,
connection lifecycle, and workflow runtime. The local behavior proofs below are
source-specific. Local native behavior and complete-function coverage are
qualified. Required remote CI, protected delivery, immutable publication, and
exact System consumer qualification remain pending.
The proposed workspace version is `0.1.29`; no release is claimed here.

| Upstream change | Immutable source | Native behavior |
| --- | --- | --- |
| [Eve #3762](https://github.com/vercel/eve/pull/3762) | [`bd71df906502a2b2a1c722ff93f500abf3b3d030`](https://github.com/vercel/eve/commit/bd71df906502a2b2a1c722ff93f500abf3b3d030) | A submitted response remains pending until authoritative settlement; refused attempts return an idle session to waiting, and expired authorization challenges complete explicitly. |
| [Eve #3763](https://github.com/vercel/eve/pull/3763) | [`83c5fe2dc9d2ce17e6019839795288ed8de049df`](https://github.com/vercel/eve/commit/83c5fe2dc9d2ce17e6019839795288ed8de049df) | Approval authorization and replay restore the original connection scope using current authenticated context, including cold callbacks and sign-in continuations. |
| [Eve #3983](https://github.com/vercel/eve/pull/3983) | [`bb70743186612e13bd0b05c58d37e5b024d17a76`](https://github.com/vercel/eve/commit/bb70743186612e13bd0b05c58d37e5b024d17a76) | Pending or denied workflow calls do not dispatch; approved calls resume alongside their original local siblings without duplicating completed workflow results. |

## Response submission and retry

The default Rust reducer and TUI retain a pending approval, question, or session-limit
request after submission. `input.resolved`, `approval.settled`, or the matching
authoritative terminal tool result retires its control; a submission notification
alone cannot manufacture an accepted value. Controls remain disabled during an
in-flight response. Session changes clear another session's controls, while each
new turn builds its visible controls from actual events rather than replaying every
retained request.

The harness distinguishes a finished response attempt from a settled request.
Rejected, failed, and timed-out candidates preserve the original request and permit
a fresh eligible answer. A completed idle attempt emits `session.waiting`; an
outstanding authentication challenge retains its own park. Challenge expiry uses
challenge IDs and emits `authorization.completed`. These changes preserve ordinary
background turns and the server's original caller identity checks.

Owning source and assertions:

- `crates/adam-harness/src/approval_delivery_coordinator.rs` and
  `crates/adam-harness/src/tool_loop.rs` implement the response boundary;
  `tool_loop/tests/ported/historical_approval_continuation/response_lifecycle.rs`
  exercises refusal, expiry, fresh candidates, retry, and unrelated background work.
- `crates/adam-client/src/message_reducer.rs`, `message_reducer_eve_ports.rs`, and
  `crates/adam-client/tests/eve_agent_store.rs` cover authoritative settlement and
  unchanged request/call/result merging. `crates/adam-tui/src/client_turns.rs` and
  `crates/adam-tui/tests/approval_response_lifecycle.rs` cover pending controls.
- `crates/adam/tests/native_client_approval_retry_reload_3762.rs` runs the real Rust
  store and HTTP client against native SessionRuntime and file-backed SQLite. Two
  actual functions cover refusal, client reload, and final Approve or Cancel on
  the original call, with one or zero body effects respectively. The model and
  external action are local fixtures; this does not qualify a browser or provider.

Response-only submissions use the same delivery ownership as messages. The client
retains the server's accepted response ID and waits for that delivery's events;
a previous attempt's late `session.waiting` cannot finish a newer answer. Older
endpoints that omit the ID retain the existing fallback. The server stamps
nonempty response deliveries before approval processing, preserving ignored
active deliveries, caller restoration, and the existing ID merge rules.

The four client transport regressions cover modern correlation, legacy fallback,
wrong-session acceptance, and the required ID on regular messages. The added
`native_client_approval_retry_reload_3762/response_delivery.rs` function obtains
the real HTTP acceptance ID and verifies matching pending/rejected/waiting events,
unchanged history, no tool effect or model recall, and an answerable approval
after reload. The original native Approve/Cancel journeys and the process-hosted
`hitl/text-approve` eval also pass with the current client and server together.

## Proxied answers and workflow progress

A fully forwarded child answer still belongs to the parent's accepted delivery.
`crates/adam-subagents/src/proxied_deliver.rs` copies the parent's serialized
context and joins only successfully forwarded payloads' delivery IDs in stable,
deduplicated order. Unreachable, unowned, and failed routes do not gain ownership;
partial parent payloads retain their metadata and current caller. A task-completion
notification without its own public delivery IDs preserves this inherited
ownership in `run_session_step`; an ordinary ID-less message still clears stale
ownership. These are native typed-response adaptations: the pinned Eve source's
text-answer join does not itself establish equivalent generic typed behavior.

`SessionStateCursor::emit_session_event_step` stamps durable workflow progress
with the current typed delivery IDs. The durable step name, original event input,
null output, and cached replay remain unchanged. Missing or empty IDs keep their
legacy behavior; malformed typed IDs fail before writes. The native HTTP client
continues filtering by the actual accepted delivery instead of consuming another
attempt's events.

Six proxy-routing unit functions cover forwarding, retries, partial payloads,
stable deduplication, and malformed context. One native HTTP/SQLite function runs
both background and generated-program parent paths with the original authenticated
requester, a different responder, exact parent/child history, one body effect,
and matching waiting/checkpoint ownership. A separate turn-step function
checks three task-notification/message modes. Two workflow-report functions cover
three valid and two malformed-context cells, including exact progress payloads and
the original durable null result. Parameter cells are not extra Rust functions.

The original HITL golden changes only ten events' accepted-delivery metadata;
payloads, ordering, normalizer, assertions, and timeouts remain unchanged.

## Origin resources and current approval authority

The harness selects each pending call's original turn before restoring its
connections. Restoration does not fabricate a public turn event. Policies receive
the current responder and resources while retaining the original requester,
request ID, call ID, and connection instance. An early changed-instance refusal
runs no foreign actor's policies. A later destination change remains distinct
from that early identity fence.

The native implementation also restores session-scoped connections before approval
work. An approval-owned cold sign-in completes its exact attempt before opening
a resumed turn; an ordinary tool-hosted authorization opens its turn before
announcing completion. Cold
and warm discovered tools rebuild callbacks using the harness's two-argument
durable callback ABI. Warm registry presence alone cannot preserve a previous
caller's captured resource. A tool absent from the latest persisted descriptor
set cannot be silently resurrected from older metadata.

Each existing durable approval pin records whether that call originally required
a response policy. If its required current callback disappears, the candidate
fails without settling the request or executing the tool. An explicit request-only
call remains valid in a mixed context. Older pins without the optional field use
the existing phase metadata conservatively. Original connection/tool/instance
identity checks still precede policy work.

Owning source includes `crates/adam-harness/src/types.rs`,
`approval_delivery_coordinator.rs`, and `tool_loop.rs`;
`crates/adam-runtime/src/lifecycles/session_lifecycles.rs`,
`dynamic_connection_lifecycle.rs`, and `dynamic_tool_lifecycle.rs`;
`crates/adam-session/src/session/turn_step.rs`; and
`crates/adam-tools/src/tools/connection_search.rs` and
`connection_tools_approval.rs`.

`crates/adam-session/tests/approval_resource_process_cold.rs` retains its child
reports and SQLite evidence across real OS-process exit. The accepted six-cell
parent covers origin restoration, ordinary continuation, early identity refusal,
late-turn destination changes, and missing required policies. Its 15 child
invocations are not 15 Rust test functions. Four separate policy-presence controls
cover required loss and request-only compatibility for current and legacy pins.

The additional `approval_resource_process_cold/whole_followthrough.rs` parent
passes seven resource cells using 11 unique child processes: SessionStarted-only
cold restoration, warm/cold discovered resources, warm/cold missing older
metadata, and warm/cold original request-only calls. Missing older metadata leaves
that old request pending while a newer available call can succeed. A legitimate
request-only caller whose connection is absent receives the original failed tool
result without a response policy or remote effect.

A separate strict cold sign-in function passes one cell with four child processes.
A stale callback changes nothing; the exact original name and attempt complete
once for the current responder, then the original approval settles before the
single resumed turn. The existing pre-session unit passes both between-turn modes
without calling a resolver or registry before a session exists. Together these
are three Rust functions and ten parameter modes, not ten additional tests.

The existing mixed-batch function now passes the exact
`restoredTurns == [independentTurn]` assertion and full retained
`PendingInputBatch` equality. Only the complete independent batch restores its
origin; the partially answered batch retains its requests, caller, and withheld
body. The original model-call, body-effect, and final pending-state assertions
also pass. This augments one existing Rust function rather than adding a test.

## Approval-gated workflow dispatch

The harness filters pending, denied, and already answered calls before native
workflow admission. An actual approval starts the original workflow in that step;
usage limits can still block the next model call. Completed workflow results join
the approval exchange, allowing the remaining local sibling to continue without
replaying workflow work. Approved-provider continuations use the existing result
extractor for both assistant and tool messages. Cancellation answers approved
siblings still waiting behind a workflow without running them.

Owning source lives in `crates/adam-harness/src/tool_loop.rs`, `coordination.rs`,
and `input_requests.rs`, and
`crates/adam-session/src/settle_cancelled_turn_step.rs`. The 14-function owning
target `crates/adam-session/tests/deferred_workflow_approval_3983.rs` includes
three native SessionRuntime cells in its runtime test. Actual assertions cover
zero admission and body effects before approval or after denial, one approved
body, real SQLite recovery, queued messages, budget boundaries, dynamic resume
instructions, cancellation, current response policies, and completed-provider
result exclusion. Runtime progress keeps exactly the authored two partials and
one matching workflow-start marker; it does not weaken the stream to a total of
one partial. Provider failure after an approval resume remains outside the
upstream #3983 fix, as it was in the pinned source.

The required cold journeys exposed a supporting SQLite cancellation defect.
`crates/adam-workflow/src/sqlite_store.rs` keeps transaction initialization and its
FIFO permit in an owned task, so dropping the public append future does not strand
the SQLx transaction acknowledgement. The strict public Store regression proves
two controls plus cancelled-append continuity, no cancelled event commit, dense
history, and a successful next writer. The separate SQLx primitive experiment
establishes a mechanism without retroactively attributing an older failure to a
specific interleaving.

The cold-process tests use Rust's normal temporary-directory selection, supporting
both an explicit `TMPDIR` and the operating-system default. All three owning
functions pass in both modes with their original child/history assertions.

The cancellation mock catalog accounts for the canonical result that closes a
cancelled workflow call. The real result and child handle remain in history;
only the scripted reply positions change. Three real-catalog regressions preserve
the typed cancellation result and exclude framework context from authored user
messages. Both original native cancellation journeys pass, including the same
child's explicit resume and the authenticated remote-child boundary.

## Retained local proof and remaining delivery

Independent retained review digests bind the actual source, native binary, raw
outcomes, child identities, and closed execution controls:

| Proof | SHA-256 | Accepted scope |
| --- | --- | --- |
| Initial response follow-through | `842cd9e41b03dd94908ed75c6b55809577aabbc544ca188b32ab472c4bb49445` | 11 response functions / 27 authored cells; the separate original cold Storage failure remains unqualified. |
| Combined native follow-through | `0af1c6d4ee32c4e41cd44f96e838934b4eb63b826d754fa490d611c2c6aa99d3` | Six-cell parent, 14 workflow functions, and two HTTP/SQLite client functions; four focused policy passes are reused separately. |
| Corrected workflow runtime | `e715dce6944cc636e65dd2c3b39ab23dc3d220d8c639915d58f33670f6426e6e` | 14 owning functions, including the three native runtime cells. |
| Resource restoration | `181d89207f76ad53a72101c69da6c39aac8e9b0abbea710d8aa835e011cb14f6` | One resource parent, seven cells, 11 unique children. |
| Exact cold sign-in | `d318a6de4df16ad8d9bd8ab64bbfd18417ae6cbe2c06cf71adf8938f14983f71` | One sign-in function, one cell, four children. |
| Exact mixed-batch origin | `9c18743130be153be9faa276259ca2f06fbe8213d57e40130e1a95a14cc3673a` | One existing Rust function; only the independent origin and the full retained partial batch. |
| Public Store continuity | `8c5194825926067c6710bde46dea931f3f32ba915e29ac27d66959e9f766f164` | Two controls and the cancellation-continuity cell. |
| Base candidate local qualification | `d08be3070dbc846e7e585c5fa82b41eb7c2383c7ade2ef734a2913aef70e62d3` | Verified composite of 3,476 ordinary and 3,476 instrumented tests, with original producer identities retained for unchanged targets. |

The base qualification passes all 38 complete handwritten parent functions and 16
measurable changed groups at both 80% mapped lines and 80% code regions. Full
JSON/LCOV maps agree across all fourteen selected source files. Async roots,
closures, inherited instances, zero-call instances, and four declarations remain
in the evidence. Three primitive field projections have no independently emitted
compiler metrics; their rows retain null metrics and use actual current/legacy
policy-presence tests plus their complete owning parents. This is not a claim
that nineteen standalone closures each have measurable 80% coverage.

The supporting client and server corrections have separate current-source proofs:

| Proof | Independent review SHA-256 | Accepted scope |
| --- | --- | --- |
| Client response correlation | `532891bc17cc65de7d13dc853a3d3a248dcfcbc3d8e66cc60f6ca8cf7e1df2e1` | 244 client unit functions in each ordinary/instrumented mode; 49 unchanged Store functions per mode retain their separate producer. Complete `send_internal` coverage is 24/24 mapped lines and 39/41 code regions, with all emitted roots and zero-call instances retained. |
| Portable cold parents | `8b6e872e7763e2c0732bd6a0a39e93f646a4d29f57d63c91b80d13656042d213` | Three owning functions executed in each of two temporary-directory modes; existing production coverage keeps its original source identity. |
| Catalog and cancellation follow-through | `a28f96ded5450901382169e91eb9629b8a0f898d78d9f3cc04565e91a03892ff` | A separate 60-function ordinary Adam/lib target and two native evals with 39 unchanged assertions; their recorded producer precedes the response-only ownership correction. |
| Pre-proxy HTTP and HITL boundary | `fd4a698a9501bc327225f294bfc5be044b1f6ea325fa62a48e18f935d021f67a` | The earlier producer passes all three native HTTP/SQLite functions and all five original process-hosted HITL assertions on its response-only server correction; it predates the proxy and workflow-progress repairs below. Refused and authorized responses have distinct matching delivery IDs; approval executes once. |
| Pre-proxy complete Session parents | `af1f91f882d6fd5e9d5b2d32b4fcb0c0a8d59950dbe30bec566e0292ae7dc8d5` | The earlier producer executes 365 functions in three instrumented targets; it predates the proxy and workflow-progress repairs below. Complete `run_session_step` reaches 86.78% mapped lines / 85.15% code regions; complete `resume_authorization_turn` reaches 98.75% / 97.41%. All seven complete logical groups meet both 80% thresholds; all emitted roots and zero-call instances remain. |

The final proxy and workflow-progress repairs have their own source-bound proof:

| Proof | Independent review SHA-256 | Accepted scope |
| --- | --- | --- |
| Final normal and native repair qualification | `b650780e9d7fa09cb35c8ebb7bd1e065d2d090f8d704b49e683a746488f05303` | 679 ordinary Rust functions across five affected targets; strict all-target Clippy and formatting; all twelve original process-hosted evals and 96 authored assertions pass across 25 retained durable streams. These use local mock models, SQLite, and actual native processes. |
| Final complete repair-parent coverage | `64b2177a13e98a8c638f6285f109fb8fb4e6ee278f2a4342d1434f76503e685a` | The same five instrumented targets pass 679 functions. Complete `route_proxied_deliver`: 204/209 mapped lines and 334/354 regions; complete `run_session_step`: 501/577 lines and 795/933 regions; complete `emit_session_event_step`: 32/32 lines and 50/60 regions. All six closure groups exceed both 80% thresholds; all 180 parent instances, including 111 zero-call instances, remain. Full JSON/LCOV agrees, including both Session feature layouts. |

These supplements replace only their affected source scopes. They do not relabel
all retained base binaries as freshly rebuilt or add the same functions twice.

Additional behavioral regressions cover text/reasoning completion and replay,
matching approval/question retirement without removing unrelated controls,
ordinary sign-in preambles with and without memory, and an unchanged open-turn
continuation. The public SQLx acquisition callback also causes a real panic in
the Store's owned BEGIN task: the test observes its typed storage error,
unchanged journal, released permit, and a successful following append. Relevant
tests live in `crates/adam-tui/src/client_turns_tests.rs`,
`crates/adam-session/tests/session_turn_step.rs`, and the test-only module in
`crates/adam-workflow/src/sqlite_store.rs`. These are local fixtures, not real
provider, scheduled Horde, or external MCP qualification.

The portable source assertions now have local source-bound proofs, including the
previously pending mixed-batch origin check. The remaining delivery gates are
required remote CI and normal protected integration. The broader delivery still
requires a qualified immutable component release, an exact qualified System consumer,
and a supported preserved-state upgrade. Existing SDK27, whole #3565, and AI #22466 receipts remain evidence for
released `8f1527e09477d4bc0e516dd4e9ce1e551705e330` and System 0.1.11; they do not
qualify these later source changes. This partial candidate receipt leaves the
canonical 1,710 / 333 / 1,377 / 98 collection/evidence/pending/release counts intact.
External authenticated MCP/Horde, natural nightly protected-PR delivery, and its
completion report remain separate unqualified journeys.
