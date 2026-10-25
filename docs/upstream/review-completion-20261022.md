# Frozen upstream review reconciliation, October 22

The frozen inventory still contains 1,710 identities: 992 AI items, 69 Chat
items and 649 Eve items, at the original heads and cutoff. Applying the prior
receipts produced 233 complete reviews and 1,477 pending reviews. The new
[receipt](receipts/ledger-completion-20261022.json) completes 63 whole-source
reviews and preserves six concrete partial reviews. The resulting inventory
contains 296 complete reviews and 1,414 pending reviews. Collection, review and
shipping watermarks remain unset; no release field is added.

The [source report](review-completion-20261022.json) binds each reviewed source
to its exact frozen merge or direct-commit identity, every changed path,
additions/deletions and SHA-256 of the complete patch strings. These hashes use
the GitHub connector's UTF-8 per-file patches and concatenated diff, without Git
full-index framing. They are not interchangeable with earlier full-index hashes.
The complete source responses and verification scripts are retained privately
under the existing upstream-maintenance source-reviews directory. They contain
public source and qualification references only.

## Whole-source decisions

All 59 selected Gateway/xAI model-ID rows were reviewed independently. Their
complete source changes update TypeScript union literals and changesets;
AI #21234, #21235 and #21236 also replace existing Grok 4.6 documentation and
example IDs with 4.7. They add no executable provider, option schema, routing,
catalog request or model policy. Native `GatewayModel::new` accepts an owned
string, `OpenAiChatModel::new` retains it, and `prepare_body` writes it directly
to `body.model`. Existing qualified native HTTP fixtures exercise the open
`private/model` boundary and preserve arbitrary options and opaque tool history.
The source report records every added and removed literal separately.

Those compiler-only changes are inapplicable to Rust's existing open model-ID
representation. This decision does not exclude missing provider, media,
server-side-tool or live model capabilities. Removed autocomplete literals do
not become a native runtime denylist. No default model or native example is
changed merely because an upstream README uses a newer example ID.

Ten original PR deltas differ from their merge deltas: AI #21237, #21238,
#21239, #21388, #21389, #22161, #22162, #22163, #22460 and #23457.
Their exact frozen source head commits reconstruct every original path and line
count. The original and merged production patches were both reviewed. In three
cases the merge changes only the changeset; native status never follows from
that changeset-only view. Head and merge blobs also differ because the base
advanced, so this review does not claim blob equality or full-PR duplication.
Each backport retains its own reason and source identity.

The sole direct commit,
[`ab8eb61b`](https://github.com/vercel/ai/commit/ab8eb61bb228d7bb3b12cd3c71ab9c84acb40089),
changes six TypeScript mapped types by adding `-?`, adds a 101-line compile-time
inference test and adds a changeset. It changes no executable JavaScript.
Native tool maps contain defined tool definitions, while call/result enum
variants require owned call IDs and names. An absent tool-map entry cannot
inject an undefined member into those Rust variants. The correction is
inapplicable to that representation; no broader typed tool/context capability
is certified. Its frozen direct-commit identity remains intact, without an
invented PR #23473 inventory row.

Three Eve behaviors were already implemented in the qualified Adam 18 source:

| Frozen PR | Native behavior and actual assertion | Decision |
|---|---|---|
| [#3561](https://github.com/vercel/eve/commit/b333e7deace4831b58797639c4aed20649e4a0ae) | `start_resume` retains its subscription, disposes it after `run_resume`, and finishes the turn; `ReaderInner::Drop` also ends and unregisters it. The settled replay fixture seeds session/index state, serves exact events plus a held tail probe, and asserts the full events and Ready. The hydrated fixture asserts Resuming/Ready and the retained cursor, with no Submitted/Streaming state. No JS `using` or Symbol lookup participates. | Adapted |
| [#3453](https://github.com/vercel/eve/commit/d88aedeef375c654a04da7e81bb06e7098478306) | `run` filters/list-checks before setup; an `Arc<dyn Any + Send + Sync>` passes by reference through every runner/context seam to teardown. The actual two-eval database fixture observes count 3 in teardown. Acquisition/release assertions require setup/acquire/release/teardown order; failure assertions cover setup, startup, eval, release and teardown, including the original setup error surviving a second cleanup error. | Adapted |
| [#3625](https://github.com/vercel/eve/commit/b210e392cb0d4be30cb01a0882db1ab7d930ff58) | The complete upstream delta adds eight test lines preventing a dispatcher-owned duplicate banner. Native main dispatches directly to init; `run_init` owns one print. The real CLI subprocess fixture runs `init my-agent`, requires success and counts exactly one banner in stdout. | Already present |

For #3453, Rust callback types and explicit typed downcasts adapt TypeScript
generic inference and nonfunction validation. Native target process ownership
adapts the upstream runner's in-process sandbox-handle registry. Setup and
teardown remain outside individual eval timeout scopes. Local and remote
targets retain their distinct release ownership, and listing or excluding every
eval does not start lifecycle callbacks.

These decisions reuse the successful `qualified-workspace-test` result at
`72e35c13d60d88f30161eaf115051c611a5b4810`, whose tree equals qualified release
source `95fde1aedb94ae28360b797cb08ec44f8d270bb5`. The corresponding test bodies
were read, their assertions traced through production, and their passing lines
verified in the successful log. The earlier failed workspace attempt is not
used as a passing result. The source report binds the exact qualification-file
hashes and native file hashes. All relevant client, eval, macro and CLI blobs
are unchanged at the PR222 base. The generic Chat model's ID construction/body
boundary is unchanged; its later native Mistral parser changes are separate.
No tests or heavy build targets were rerun for this documentation-only review.

The three implementation receipts name the public qualified native source
commit and leave release attachment to the integration owner. A passing native
fixture, component release or integrity report does not establish assembled
System consumer qualification.

## Implementation batches with reviewed gaps

The partial receipts preserve earlier full immutable reviews and reconcile
their native boundaries at the PR222 base. They do not claim new execution or
implementation. These scopes can be assigned directly:

| Source | Native ownership | Required next work and dependency |
|---|---|---|
| Eve #3564 | `adam-harness`: approval delivery coordinator, input requests, pending batches, tool loop and tests | Distinguish runnable deferred work from retained partial answers. Exclude still-pending IDs from settled deduplication and suppress duplicate direct/attributed appends. Prove partial A+B answers around an unrelated turn, late B, exact-once execution, no extra model call, responder authority, same-turn parking and session limits. |
| Eve #3565 | `adam-subagents` and `adam-session` workflow tool settlement | The bounded [background completion hook port](../TEST-PARITY.md#eve-3565-background-completion-hooks) hydrates authored parent hooks, preserves old JSON-null journals and passes real SQLite replay controls. Required CI exposed raw/default writes outside the durable boundary; the cursor now owns that boundary for raw and wrapped runtimes. The repair passes 346 normal and 30 instrumented cases plus strict lint; old 323-case evidence is historical. The test/fixture follow-through passes the full twelve-cell subscription/failure matrix and all three native authored delegation-mode audit journeys (24 gates), including durable exact actual child callId/output and parent message checks; strict affected-package all-target lint passes. All nine repair-head CI checks passed. Later full fixture CI exposed cancellation's missing virtual session projection; the bounded conditional hydration repair passes all five owning tests and all 18 native mock fixture evals/106 gates. Current e39 required CI passes eight checks, including all five cancellation tests and the existing diagnostic unit remotely; only the sandbox CLI result matcher fails while hook-stop passes. Its cause remains undiagnosed; exact-command failed-matcher metadata preserves assertions and behavior, with four new helper controls awaiting execution. New cancellation LLVM coverage remains capacity-held, so final candidate CI, protected integration, publication and consumer qualification remain pending; whole #3565 and ledger counts stay pending/unchanged. |
| Eve #3607, then #3608/#3610 | `adam-session` and `adam-workflow` | Define native successor/anchor ownership, deployment compatibility and stale-owner fencing before implementation. Prove A→B→C→D on one session/stream with only the final terminal reporter, then rejected-claim-first admission with no retries and fresh/recovery contention logging. Current single-owner leases do not implement that protocol. |
| Eve #3596 | `adam-cli` parser, init handoff and integration fixtures | Add the actual `-n` alias and prove explicit noninteractive operation with interactive=true at the terminal/spawn seam. Existing long option and no-spawn branch remain useful; null stdin with no flag does not prove the source regression. The immutable merge does not add `--scaffold-only`. |
| Eve #3632 | `adam-model`, `adam-harness`, eval and instrumentation | Design typed warning diagnostics at construction and delivery, including kind, severity, model/provider and full object. Preserve serialized string warnings and existing custom/disabled policy. The harness currently drops StreamStart warnings; absence of an npm global hook does not exclude the portable behavior. |

## Exhaustive unfinished routing

The [remaining batch file](remaining-review-batches-20261022.json) assigns every
one of the 1,414 pending frozen identities to exactly one primary source-module
batch, retaining all other affected scopes and existing partial receipts.
Its 120 batches are exhaustive routing from the frozen changed-path sets;
the routing itself supplies no source-review or implementation disposition.
Missing native module paths explicitly remain prerequisites for portable work.
Mixed PRs still require review of every affected module before completion.

Mistral native Chat, terminal decoding and GitLab #1006 remain with their active
implementation owners. The file records the concrete reviewed gaps above
separately from rows still needing full immutable review. Version-package rows
remain under dependency reconciliation; they cannot hide earlier omitted
capabilities or certify whole-source parity.

The same file preserves the three reversion dependencies. AI #22352 must be
reconciled with #22342; Eve #4523 must be reconciled with #3780 and #3969;
Eve #3642 must be reconciled with bundled-development-extension source #3541
at `2c983be78ff6ce9b64e4c2c5e42a7eb9088adba9`. Their fetched source alone
confers no disposition, and a revert title does not erase an original row.

Earlier omissions retain their original immutable identities outside the
frozen inventory. The completed bounded-grep adaptation remains bound to its
published v0.1.17 source map. Earlier Gateway-filter gap notes must be reconciled
with the later implementation and real HTTP/harness evidence in the existing
Gateway prebaseline review. Remaining Claude bridge, async tool repair,
Bedrock foundation, failed UI metadata replay, encoding regression and reactive
publication gaps remain explicit. No new collection cutoff or scan watermark
conceals this unfinished work.
