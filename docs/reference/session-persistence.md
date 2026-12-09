# Session persistence and recovery

Native Sessions resume from a versioned current cursor and indexed effect evidence.
The transcript remains an append-only audit record; it is not the program that a
restarted Session executes. Authored workflows continue to use deterministic replay.

The execution working set consists of the selected model context, pending work,
and the current step's new content. Increasing the historical transcript must not
increase the amount read, copied, or written for an otherwise equivalent step.
Selecting a larger model context or delivering a larger answer is an explicit
content cost, separate from persistence and recovery.

## Storage ownership

`SessionCursor` identifies the current state and continuation by immutable content
references. Its revision changes through a lease-fenced compare-and-swap transaction.
The continuation includes the Session program position, inbox, queue, active turn,
and the workflow executor's active operations and event position. Recovery restores
that position and reads the remaining event suffix; it does not re-evaluate completed
turn steps.

History is stored as immutable linked segments. A normal append writes only its new
messages and predecessor reference. Turn inputs, results, publication bindings, and
completion receipts carry content identities instead of repeated history snapshots.
SQLite shares the same content nodes with its step and event storage. Exact original
content remains available for audit and replay validation; compact execution metadata
is not substituted for original receipt bytes.

Current delivery, model, call, and interaction projections are committed with their
owning publication. Execution selects unfinished entries and explicitly referenced
sources. An approval candidate keeps its admission source current while pending;
an accepted decision remains addressable by request identity when execution later
needs its proof. Neither selection requires a transcript scan. Provider call names
use an indexed reservation set and collision suffix counter.

Per-run caches retain bounded individual entries. Crossing the byte budget evicts
entries rather than switching the run to repeated full-history rebuilds. Correctness
does not depend on a warm cache. Public transcript and private receipt inspection
use bounded pages.

## Effects, usage, and interruptions

Each native turn evaluation has one indexed effect record. Its input and completed
result are immutable references; usage observations and diagnostic partial state
belong to that record. Inline tools, channel operations, and authorization operations
also record admission and acknowledgement by stable identity. Their previous
completion streams are read during verified import, not appended for new native
attempts.

| Last durable evidence | Recovery |
| --- | --- |
| Prepared, never admitted | Retire that preparation and admit a new attempt. |
| Admitted, result unconfirmed | Stop with an explicit recovery error and preserve evidence; do not repeat the operation. |
| Usage known, result unconfirmed | Preserve the measured usage; it does not authorize replay. |
| Completed result, executor acknowledgement lost | Adopt the exact saved result without invoking the model or tool again. |
| Cursor commit acknowledged ambiguously | Verify the immutable commit receipt and current lease before continuing. |

`Unknown` usage is distinct from `NotApplicable` and measured usage. A restart never
manufactures zero cost. A sealed usage observation cannot change. An unconfirmed
effect reports `SESSION_EFFECT_OUTCOME_UNKNOWN` so the host can explain the interrupted
request on the person's original channel. An administrator must reconcile that
operation before it is safe to continue.

## Format transition

SQLite and MemoryStore support format 2. A Session without a current cursor follows
the retained replay reader until a verified checkpoint boundary. Import refuses an
unconfirmed earlier inline operation. A legacy attempt missing its final usage receipt
also reports an unconfirmed operation; upgrading storage does not authorize retry.
Existing format-1 source bindings remain
readable. Once a format-2 cursor exists, a missing or invalid current projection is
an error, not permission to fall back to history replay.

SQLite records writer capability with the execution lease and rejects an older
writer acquiring a format-2 Session. A worker that does not understand a cursor
cannot replay its original input. Stores without current-cursor support retain their
existing workflow path rather than advertising unsupported atomic operations.

## Regression proof

The normal Session integration suite includes 100 actual model/tool steps with growing
audit history, a question, a cold reopen, and an answer. It exercises warm caches,
forced eviction, and periodic process-state reconstruction. Every step reports elapsed
time, resident memory, live allocations, selected context, and logical bytes read and
written. Steady-state guards compare early and late windows; settlement and reopen
also have memory bounds. The test checks exact tool outputs and the ordered final reply.

Four subprocess tests inject actual `SIGKILL` before admission, after model admission,
after a tool result and usage observation, and after the completed-result commit but
before acknowledgement. They check whether recovery resumes or reports an unconfirmed
effect, including model/tool invocation counts. A separate test imports a verified
legacy question and preserves the exact reply after reopening.

```sh
cargo test -p adam-session --test sqlite_cache_cliff_repro -- --nocapture
cargo test -p adam-workflow --test session_cursor --test session_continuation
```

The explicit ignored benchmark accepts `REPRO_STEPS` and `REPRO_PAYLOAD_BYTES` for
larger payload investigations. It complements the normal guard; it does not replace it.
