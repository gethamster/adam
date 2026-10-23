# Historical approval continuation

Eve [#3564](https://github.com/vercel/eve/commit/e110eb2af4e4611bf12309960085b1eff79648a4) allows a current turn to finish while an older turn still has unanswered human input. Partial approval answers remain available until their batch can resolve. They neither block an unrelated reply nor trigger an additional model call after that reply.

The complete immutable 67-file change was reviewed. Its five production-file deltas, documentation, scripted continuation fixtures, adversarial tests and controls are accounted for below. The Rust adaptation is code commit `4fc6b31fca62a1d7f6ee48fca3f9770488d4c20b`; integration and verified-release progress remain separate.

## Native implementation

`approval_delivery_coordinator.rs` now treats a settlement as a duplicate only after its request leaves pending input. A recorded partial settlement remains useful while its sibling waits. Reconstructing a settled batch checks both direct and attributed responses, so it preserves the original response note, request identity and attributed principal instead of appending a second plain answer.

`input_requests.rs` distinguishes retained deferred data from runnable work. A partial response-only delivery waits; a complete approval batch or answered question can run. A message, context, client context, output schema or runtime result remains actionable. Classification uses the existing throwing pending-batch validator and routing rules. Session-limit requests retain their priority. Historical continuation checks owning turns and answered approval/question routes separately.

`tool_loop.rs` uses that predicate at its two scheduling boundaries and emits the preamble from effective/coordinated input. Existing native coordination-owner selection, active-turn checks, public deferred-input accessor and answered-batch predicate already provide the other upstream production changes. Their Rust API shapes are retained. Durable state keys, request IDs, turn IDs and approval authorization are unchanged.

## Behavioral evidence

The new `tool_loop/tests/ported/historical_approval_continuation.rs` fixture invokes the real public harness step with a scripted model and actual tool closures. Every step serializes and restores the returned `HarnessSession`; the independently settled-answer tests also restore after recording the settlement. Assertions inspect owning turns, tool/model invocation counts, exact response carriers and persisted history. This exercises session encoding recovery, not a database or process restart.

The eight child modules contain 34 tests with both pending-history and ordinary controls, and variant matrices where applicable:

| Frozen upstream behavior | Native regression evidence |
| --- | --- |
| Partial A/B approval plus unrelated text or tool work finishes; late B executes each approved tool once without another model call. | `scenarios.rs`: partial text/tool tests; `settlements.rs`: settled pending arrival order; `batches.rs`: partial and complete independent batches. |
| Several batches resolve in durable order, together or separately; cancellation and a stale answer do not authorize an old call. | `batches.rs`: both-at-once and independent approval/cancellation tests; `scenarios.rs`: stale cancelled sibling alone while A remains pending. |
| Older/newer authorized batches remain independent, including mixed ordinary/authorized orders. | `authorization.rs`: both orders, mixed policy matrix and new tool turn while an authorized request waits. |
| Wrong responders cannot consume or execute a request; attributed answers use their own principal. | `authorization.rs`: wrong responder and opposite ambient/attributed principal controls. |
| Settled answers preserve notes, attributed wrappers and IDs without duplicate plain injection. | `settlements.rs`: exact direct note and attributed vector, zero duplicate plain answers, one settlement, serialized recovery. |
| Questions are answered independently; unrelated historical questions do not silence active work; same-turn questions still park. | `questions.rs`, `scenarios.rs` and `settlements.rs`: answered/multiple/sole questions and approval-plus-question continuations. |
| Reads/writes, parallel tools, invalid inputs, tool errors and final output continue normally beside an old approval. | `ordinary.rs`: success/error/invalid/final-output matrices, plus partial tool and multi-tool batch journeys. |
| Workflow and runtime-control results finish the current turn; same-turn parallel approval still parks. | `runtime.rs`: real persisted coordination receipts and the same-turn workflow/approval control. |
| Provider-executed results and background admission receive a reply without executing a local substitute. | `runtime.rs`: exact provider result in history and background executor admission marker. Background completion or a later wake is not claimed. |
| Session-budget grants run once and repark; declining the limit cancels without another model/tool call. | `scheduling.rs`: grant matrix and typed `session_limit_declined` control. |
| Deferred partial data does not spin; actual non-answer input remains runnable; corrupt pending kinds fail closed. | `scheduling.rs`: direct/attributed batch classification, each non-answer carrier, answered-question route and duplicate/unknown persisted-kind errors. |

The upstream fixture/package configuration and TypeScript helper mechanics are represented by the existing Rust harness and its test fixtures. No JavaScript is added to the product. Optional live-model siblings are not used as proof of vendor behavior. The upstream HTTP-delivery fixture surface is represented here by actual native harness/session journeys; this change does not claim a new HTTP, SQLite/PostgreSQL, installed-consumer or live-provider qualification.

## Validation and assertion provenance

Actual baseline regressions failed before the production repair: nine of the initial eleven tests failed, including extra model calls, lost pending responses and replacement of an attributed answer with a plain duplicate. The initial repaired run retained one new-test representation mismatch. Existing native `project_nonapproval_responses` already normalizes an empty plain carrier to `Some([])`. The corrected assertion still requires the exact attributed wrapper, no plain answers and one settlement, so both substantive baseline defects remain rejected.

An extended test run exposed two further new-test assumptions. The immutable upstream `messages.ts` blob `2c02080cbb56a5e790b47324f2b77af1fd77f7ce` and unchanged native coalescer intentionally do not retain internal attributed carriers across separate queue calls; the corrected case checks its actual direct accumulation and same-delivery attributed behavior. A session-limit decline already returns typed cancellation, as existing native controls require. The test now checks that exact result and no extra execution. All original failed outputs are retained in the private qualification record; no production behavior was changed to satisfy these assumptions.

Final ordinary validation on exact committed code passed all 34 new tests and the complete owning package: 936 library tests plus 40 tests across its five integration binaries, zero failures/ignored tests, and zero doctests. Strict all-target harness Clippy, formatting and diff checks pass. Independent primary-source/security review and Root's final exact source/execution review clear the repair and those assertion adjustments.

Instrumented validation on those same source bytes passes all 936 owning library tests. Added executable lines measure 67/69 (97.10%); complete touched-function lines measure 1398/1547 (90.37%), including their async and nested closure regions. Touched function groups measure 68/83 (81.93%); all 13 added groups execute. The full changed production files measure 3272/3633 mapped lines (90.06%). LLVM JSON and LCOV agree for all scoped files. Only the exact successful archived harness executable and its one fresh harness profile enter the export; a separate two-function compiler build-script profile is retained and excluded. No source or function exclusions are applied.

Per-file metrics and uncovered lines are in the [qualification record](integration/eve-approval-continuation-3564-evidence.json). In particular, `tool_loop.rs` touched groups measure 41/52 (78.85%); its touched lines measure 1101/1208 (91.14%). These are measured coverage results, not a branch-coverage claim. The unique [receipt](receipts/eve-approval-continuation-3564.json) records the whole portable source contract as complete/adapted, while publication and consumer gates remain open.

Source review and local validation do not imply verified publication. The receipt's release remains null until integration-owner qualification. No model, owner credentials or live installation was used.
