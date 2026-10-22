# Frozen OpenAI cohort source-review handoff

Integration follow-up: the preserved source-review snapshot below predates the
qualified [native Chat and shared-error repair](openai-error-integration-20261022.md).
The reconciled receipts now complete #21348 and #22427 at `6633f973`; use
`cargo xtask upstream report` for effective progress. Publication and assembled
consumer qualification remain separate.

All 46 assigned immutable PR deltas have been read in full. The
[source index](openai-cohort-source-index-20261022.json) binds every original
PR head, merge SHA, full diff hash, changed-path count and exact additions and
deletions to its detailed report. This closes the assigned source-reading
partition. It does not complete the remaining native implementation work.

The index records 12 complete dispositions and 34 pending rows after Root's
interim hold on both error rows. The six lazy-schema import-allocation rows,
three schema/search-replay rows and three model-family rows have complete
source and qualified native evidence. Every other row has a full source review
and a concrete native qualification or implementation prerequisite. Counts are
for this exact cohort; they do not describe Root's concurrent integrations.

The earlier error report overstated whole-PR qualification. The immutable
Chat caller also invokes the changed shared helper. The
[correction audit](openai-error-chat-scope-correction-20261022.json) binds that
caller and separates the retained Responses classifier qualification from the
missing Chat/shared-error metadata contract. Root has placed both integrated
error receipts on a partial/pending hold; model_ports owns the repair and final
qualification. An additive partial receipt cannot downgrade a complete one,
so this handoff adds no conflicting correction receipt.

The linked reports contain the exact remaining implementation partitions:

| Module responsibility | Rows and prerequisites | Detailed scope |
| --- | --- | --- |
| Shared stream errors and native Chat | #21348, #22427 interim hold; model_ports owns native Chat/helper integration and retry metadata | [Correction](openai-error-chat-scope-correction-20261022.json) |
| Native Decisions API | #22192 before #22287 image option; additive probability/distribution contracts alongside legacy evaluation | [API foundations](openai-api-foundation-review-20261022.json) |
| Azure provider and model identity | #23463 foundation before #21178, #21421, #22475 and Azure branch of #23291; deployment/capability identities, routing and legacy Completion | [API foundations](openai-api-foundation-review-20261022.json) |
| Ordered Responses tools | #23291; strict per-result definitions, eager-wire omission with full local executable registry, choice restrictions and exact replay | [API foundations](openai-api-foundation-review-20261022.json) |
| Hosted Responses shell | #23441; shell item/output JSON/SSE projection and replay before optional execution controls; separate from native terminal owner | [API foundations](openai-api-foundation-review-20261022.json) |
| Custom tools and tool output shaping | #21353, #22209 before #22535/#22536/#23407 final raw-text encoding/persist/resume; reuse existing ModelTool output_schema | [Portable prerequisites](openai-portable-prerequisites-20261022.json), [custom input](openai-custom-input-review-20261022.json) |
| Reasoning and authored option normalization | #21418/#21421/#21422, #21518, #22304; post-system-removal deduplication, continuation filtering, invalid effort rejection and logprobs mapping | [Reasoning](openai-reasoning-review-20261022.json) |
| Compatible content/files and image API | #21857, #22466, #23403/#23405; lossless default output, file-reference resolver, image transport and full redirect/header isolation controls | [Compatible providers](openai-compatible-review-20261022.json) |
| Schema and function preparation | #15889 explicit strict option, #21678/#21913 empty definition-key reference witness, #23452 hosted forced-choice mapping | [Portable prerequisites](openai-portable-prerequisites-20261022.json) |
| Missing speech/transcription/batch APIs | #21081, #23589, #22330; native endpoint/model vocabulary before option or batch output qualification | [Portable prerequisites](openai-portable-prerequisites-20261022.json) |
| Remaining exact behavior controls | #21883 exact ultrafast tier/model fixture; #21378 delivered-prefix-before-abort; #23566/#23568 cross-provider reasoning/text/tool order | [Portable prerequisites](openai-portable-prerequisites-20261022.json), [model family](openai-model-family-review-20261022.json), [compatible providers](openai-compatible-review-20261022.json) |

Except for the explicitly owned error repair, Root must assign these scopes
with exclusive paths before implementation. The detailed reports identify
actual existing modules and source-derived request/output/ordering controls;
missing providers and APIs remain applicable work. Backports were read
separately, including broader backport deltas. The custom-input replacement
relationship remains pending until the final native contract qualifies it.

No new cohort was started. This final source-only partition ran no tests,
builds, provider calls or cache operations. Earlier focused classifier
qualification is retained in its own report. Frozen identities, original
collection fields and review/shipping watermarks are unchanged. Root retains
final integration, release and assembled-consumer qualification.
