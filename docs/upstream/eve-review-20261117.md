# Adam and current Eve: November 17, 2026

Adam remains behind current Eve in its protocol, session model, and several agent capabilities. Current Eve emits stream version **27**; Adam emits **25** and accepts versions 21–25. Keeping `/eve/v1` does not make Adam compatible with current Eve clients. The next substantial parity work needs to update the protocol, session runtime, and clients together.

This assessment compares Adam `5122f60d` with Eve `6fcd4658b00d009177bb6bda352ccecf8cc7b685`. The inventory is frozen through **2026-11-17 19:46:46 UTC** (11:46:46 a.m. PST). It inventories changes across target branches; current-gap findings additionally check whether the relevant behavior survives on that frozen Eve default branch.

The [machine-readable assessment](eve-review-20261117.json) contains every reviewed record, source hashes, current upstream and native evidence, and remaining review scope. The [receipts](receipts/eve-review-20261117.json) update only dispositions supported by that evidence. Source inspection does not establish runtime or release qualification.

## Inventory and review coverage

| Repository | Previous records | Refreshed records |
| --- | ---: | ---: |
| `vercel/eve` | 649 | 1,305 |
| `vercel/ai` | 992 | 1,772 |
| `vercel/chat` | 69 | 117 |

The Eve inventory has 1,304 merged PRs and one direct commit. This review assessed all **1,231 Eve records that were pending** after applying existing receipts. The other 74 retained their prior dispositions. AI and Chat received inventory refreshes; their pending changes were not included in this Eve review.

| Assessment of pending Eve records | Records |
| --- | ---: |
| Missing current behavior | 328 |
| Partial implementation or scoped remaining work | 273 |
| Native adaptation | 120 |
| Already present | 28 |
| Inapplicable to the native implementation | 343 |
| Unresolved current equivalence | 139 |

**592 records meet the full source-review completion criteria.** The other **639 remain scoped or unresolved**, including 78 whose original delta was read but whose complete native equivalence was not established. These counts describe source records, not distinct missing features or a percentage of feature parity. Several records concern the same capability; a scoped finding does not close the entire PR.

## Substantial remaining work

The following groups summarize source-backed gaps. The JSON records preserve narrower conclusions and exclusions for each change.

| Area | What current Adam lacks or still handles differently | Representative evidence |
| --- | --- | --- |
| Protocol and clients | Eve 27 delivery receipts, inbox/session projections, and the current client/control contracts. Adam's stream parser rejects versions 26 and 27. | [Native versions](../../crates/adam-protocol/src/stream_version.rs#L7); [current Eve protocol](https://github.com/vercel/eve/blob/6fcd4658b00d009177bb6bda352ccecf8cc7b685/packages/eve/src/protocol/session-http.ts#L1); records #4937, #5281, #5479. |
| Durable sessions and tasks | Current successor/handoff behavior, several cancellation and approval-resume ownership rules, and task-mode waiting for unfinished work. Native deployment compatibility remains explicitly operator-admitted. | [Deployment contract](../concepts/execution-model-and-durability.md#production-deployment-compatibility); records #3607, #3647, #4515, #5104. |
| Sandbox and tool execution | Terminal-session sandbox release, image-aware `read_file`, the current background shell-job contract, and portions of the public provider/connection lifecycle. Existing crash replay and development cleanup do not close these gaps. | [Native file tool](../../crates/adam-tools/src/tools/read_file.rs); records #4328, #4300, #4511, #5241, #5284. |
| Approval and credential boundaries | Typed authorization results, destination-bound channel authentication, callback transport restrictions, and several distinctions between requester, approver, and responder. These are source findings, not claims of a demonstrated production exploit. | Records #5790, #5450, #5364, #4515, #5233; exact paths and current upstream comparisons are in the assessment. |
| Dynamic capabilities and MCP | Creator-owned schedule collections/occurrences, dynamic resolver sandbox access, managed MCP events, public direct-tool invocation, and skill resources. Static cron schedules and ordinary MCP tool calls already exist. | Records #3566, #4487, #4139, #4234, #5802, #6311. |
| Context and memory | Several compaction/history ordering and usage rules, attachment integrity checks, and settled-turn memory capture. Some historical event-specific fixes were superseded and are not counted as current gaps. | Records #4288, #4289, #3985, #5199, #5028. |
| Channels and authoring | Reliable typed answers through channel wrappers, portions of approval retirement and private delivery, current task/question UI, setup flows, and ready-made browser/desktop/Git integrations. | Records #4150, #4257, #4376, #5176, #5810, #4919; see also the scoped registry and extension records. |
| Diagnostics and evaluations | Structured provider warnings through the harness, current approval/responder and decision spans, selected timing/usage fields, and some evaluation lifecycle controls. | [Harness drops stream-start warnings](../../crates/adam-harness/src/model_call.rs#L754); records #3632, #3756, #4268, #5322. |

The protocol/session migration should precede dependent client and control fixes. Sandbox lifecycle and authorization differences deserve their own bounded implementation work. Registry additions and developer-interface improvements can then be scheduled independently rather than treated as evidence that the runtime is at parity.

## Corrections to the old checklist

The September checklist is historical. Model-login persistence, Gateway evaluation models, workspace WebSocket proxying, development sandbox cleanup, and several approval-continuation fixes now have native implementations. They should not be carried forward as absent features.

Rust authoring, self-hosted deployment, and Leptos/WASM instead of JavaScript frontend bindings are intentional adaptations. Conversely, a different native API name or implementation language does not establish equivalent behavior. The review checks the relevant consumer and effect before making that distinction.

Current Eve also removed or replaced some historical interfaces. For example, old `turn.waiting`, keyed `once({key})`, and `apply_patch` changes cannot be copied into a current-gap list without checking their successors. These cases retain explicit scoped or superseded conclusions in the assessment.

## Inventory integrity and remaining uncertainty

The refreshed collector preserves the original baseline and prior receipts, reconciles search against the complete merged-PR connection, and enumerates default-branch commit associations. It recovered search omissions, including Eve #6045.

Two provider limits required repairs:

- GitHub can terminate a PR commit connection at 250 entries while declaring a larger total. The collector now reads every page of a comparison between the captured base and head, verifies the total and observed commit identities, and refuses contradictory evidence.
- A file connection can declare 3,000 entries when `changedFiles` reports more. The collector now records `source_file_count` and blocks incomplete lists. A prior behavioral review cannot erase that block. A previously recovered full inventory is reused only for unchanged source identities when every newly returned file agrees.

The three affected Eve file inventories were recovered from their captured Git objects: **#4855: 3,163 files; #4275: 4,831; #4892: 4,205**. Every provider-returned path, status, and line count was checked against the full inventory. #4855 additionally required representing seven Git-detected renames as the deletion/addition pairs reported by GitHub. Their bases, hashes, and recovery methods are retained in `file_inventory_recoveries` in the assessment. Recovering their inventory does not complete review of their large original deltas.

Unresolved rows identify the actual uncertainty: a changed current protocol, a different native ownership model, an unverified consumer path, or incomplete ancillary-source review. They remain pending; they are not counted as absent behavior. Neither the overall review nor shipping watermark advances past that work.

## Verification

The native collector's 38 focused tests pass, including pagination, truncation, preserved recovery, and refusal of unsupported completion claims. Clippy passes with warnings denied using the repository's locked dependency versions. The previous collector fails the new truncated-commit regression. Ledger integrity, source identities, assessment coverage, source hashes, and cited file locations were checked.

No live-provider or tenant parity claim follows from this source review. Existing release evidence is retained unchanged; the report does not certify a current release or deployment.
