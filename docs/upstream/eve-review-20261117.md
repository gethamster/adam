# Adam and current Eve: November 17, 2026

The remaining **639 records are reviewed**. All **1,231 records covered by this assessment** now have completed current-effect dispositions, and the other 74 Eve records retain their existing completed receipts. There are **no pending Eve source reviews** in the frozen inventory. The [prioritized gap list](eve-gaps-20261117.md) contains the confirmed missing behavior from both review passes; its [JSON](eve-gaps-20261117.json) includes requirements, consequences, acceptance criteria, dependencies and evidence.

Adam remains behind current Eve in its protocol, durable session model and several capabilities. Eve emits stream version **27**; Adam emits **25** and accepts 21–25. Keeping `/eve/v1` does not provide current-client compatibility. Completing this review identifies implementation work; it does not complete that work or certify a release.

The comparison pins Adam runtime `5122f60db1a0a093db8da0a433d20a64fd439d47` and Eve `6fcd4658b00d009177bb6bda352ccecf8cc7b685`. The inventory is frozen through **November 17, 2026, 19:46:46 UTC** (11:46:46 a.m. PST). It includes changes across target branches; current-gap findings check whether the relevant effect survives on that frozen default branch.

## Complete inventory coverage

| Repository | Refreshed records | Review scope |
| --- | ---: | --- |
| `vercel/eve` | 1,305 | Completed dispositions for every record: 1,304 merged PRs and one direct commit. |
| `vercel/ai` | 1,772 | Inventory refreshed; pending review remains separate. |
| `vercel/chat` | 117 | Inventory refreshed; pending review remains separate. |

The [per-record assessment](eve-review-20261117.json) covers the 1,231 records that were pending when this review began. The other 74 have 45 inapplicable, 23 adapted, five implemented and one already-present disposition in retained receipts.

| Assessment disposition | Records |
| --- | ---: |
| Missing current behavior | 375 |
| Partial native implementation; review complete | 302 |
| Already present | 28 |
| Native adaptation | 133 |
| Outside the native framework contract | 385 |
| Superseded historical behavior | 8 |

These are source-record counts, not counts of independent missing features or a percentage of parity. Multiple historical fixes can contribute requirements to the same current contract. The backlog coalesces shared contracts while preserving every contributing requirement and source record.

**Partial implementation and unfinished review are separate.** A completely reviewed change can still require a partial or full implementation. Its receipt is `blocked`, with concrete missing behavior, rather than `pending`.

The assessment records **884 complete original-delta textual reviews**. Other records close through inspected material effects, exact content identity, branch ancestry, typed-language adaptation, or demonstrated application/platform boundaries. Every newly completed record enumerates source paths and its review basis. Structural closure does not claim that every repeated fixture, comment or generated line was read independently. No size- or context-only deferral remains.

## Priorities

| Priority | Work | Why it comes first |
| --- | --- | --- |
| P1 | Caller, answer and credential boundaries | Preserve requester/responder authority, destination-bound authentication, private sign-in provenance and credential scope across local, remote and channel paths. Several redaction and callback differences also need bounded fixes. These are static findings, not demonstrated production exploits. |
| P1 | Protocol 27 with session and client migration | Coordinate current delivery/inbox receipts, session projections, client controls and compatibility handling. Update producer and consumers together. |
| P1 | Durable ownership and recovery | Add automatic successor/handoff behavior, bounded durable state, turn-local failure recovery, correct cancellation/approval ownership and late-result settlement. Existing operator-admitted deployment compatibility does not supply automatic handoff. |
| P1/P2 | Sandbox, shell and media | Complete terminal release/resume/provider contracts, bounded bash output and background waits, brokered Git credentials, cancellation and staged-media integrity/degradation. |
| P2 | Dynamic capabilities | Complete creator-scoped schedule collections/occurrences, managed events, dynamic sandbox access, current tool catalogs/definitions, skills and MCP control contracts. Existing fixed cron and ordinary MCP calls remain credited. |
| P2 | Models, history and supported channels | Finish provider capability/retry contracts, compaction/history ordering, memory capture, reliable final delivery, typed/private interactions and attachment handling. |
| P2/P3 | Authoring, integrations, diagnostics and evaluations | Complete portable setup/client/terminal behavior, reusable registry resources, lifecycle/usage/capture diagnostics and evaluation correctness. Standalone product example apps are excluded. |

The [full prioritized list](eve-gaps-20261117.md) breaks these workstreams into specific requirements. Caller and credential fixes can proceed independently. The protocol/session/client foundation should precede its dependent control and presentation work. Registry resources and developer improvements can then be scheduled against their actual prerequisites.

## Corrections and exclusions

The September checklist is historical. Existing model-login persistence, Gateway evaluation models, workspace proxying, development sandbox cleanup and several approval-continuation implementations remain credited. Rust authoring, self-hosted deployment and Leptos/WASM are evaluated as native adaptations against effects and consumers.

Old `turn.waiting`, keyed `once({key})` and `apply_patch` changes were checked against current successors. End-turn predicates use current successful-tool semantics rather than a superseded all-tools rule. Historical changes are not independent current requirements when the owning behavior was removed or replaced.

Two current-successor details were also corrected. #5011 contributes the inherited total/window session-usage predicate and uncached-input default; removed numeric delegated quotas are excluded. Hook failures allow subscriber fan-out before controlled turn failure; the backlog does not require ordinary work to succeed after a throwing handler.

Native `evaluate` already supplies public typed questions, default authentication, cancellation, provider options and usage. Rename-only decision requirements were removed. The remaining decision entries describe concrete state/rubric/answer/retry semantics, the current Gateway transport and a narrow public-result boundary. Persistent workflow serving is tracked as a current lifecycle foundation, without attributing its later API to an earlier patch that never introduced it.

Standalone example application UI, branding and product policy are outside Adam framework parity. The earlier #4742 browser voice-transcript gap was corrected: its three paths belong entirely to a private template app. Reusable framework setup, registry templates and runtime home-page interactions remain in scope where applicable. Mixed changes retain their actual portable runtime effects.

Large branch-sync PRs were checked using ancestry and tree/blob identities. #4275 and #4892 are off-default reproduction branches, not new default-branch runtime migrations. The genuine #4855 migration and other public client/session changes retain their concrete missing contracts. #6543's repeated comments/formatting were checked structurally, including declaration markers and actual policy-script effects.

## Evidence integrity and verification

The collector's recovered inventories remain unchanged: #4855 has 3,163 paths, #4275 has 4,831 and #4892 has 4,205. Prior provider pagination/count reconciliation, immutable identities and file-inventory recovery evidence are retained. This final pass additionally reconstructed original deltas for #4487, #3998, #5055 and #5765 from captured provider bases, reconciling every original path and line count before review.

The repository-native upstream integrity check passes. Integration checks cover all 639 assigned IDs exactly once, immutable source identities and patch hashes, complete source-path coverage, final disposition/gap consistency, backlog coverage and dependencies, and cited native/current source locations. The previous collector's 38 focused tests and warnings-denied Clippy evidence remain valid because collector code did not change in this pass. Local document links and the final diff were checked.

Review receipts advance Eve's **review watermark** to the frozen head. The **shipping watermark remains unset**. Existing release receipts and AI/Chat review watermarks are preserved. No product code changed, and this review does not claim live-provider or tenant qualification.

Immutable patches, source-recovery records, coverage proofs and completion outputs are retained in the local evidence archives identified by filename, size and SHA-256 in the assessment. Credentials, runtime state and worker transcripts are not committed.
