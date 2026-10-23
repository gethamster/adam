# Positioned reasoning and effective-sampling review

The complete immutable patches for #21418, #21421, #21422, #21518 and #22304
have been read: 55 file occurrences and 49 distinct exact patches. All five
remain pending. The [source report](openai-reasoning-review-20261022.json) binds
every path/hash and the existing qualified native portions; the
[partial receipts](receipts/openai-reasoning-review-20261022.json) retain null
implementation/release fields. No missing witness was executed or called a
native failure.

Existing actual native assertions qualify ordinary update positioning and
caller immutability, matching first-update dedupe, request/message `none`
behavior, historical rejection versus request warnings, strict empty update
content, last-update sampling decisions and native-wire logprob include
pruning. An actual HTTP fixture also checks positioned updates and async tools
on JSON and streaming Responses requests. These successful Adam 18 executions
are retained, rather than replaced by test-name claims.

Full source review exposes remaining serialized-control behavior. Native
`input()` deduplicates and checks adjacency before `common()` removes ordinary
system text. The source checks the serialized result after removal/filtering.
For a request containing ordinary system text, a first positioned `high`
update and a request-level `high` update with `systemMessageMode:remove`, native
code can prepend a second update, then remove the separator and send adjacent
controls. The source suppresses the duplicate. The same ordering must account
for stored reasoning removed by continuation. Source fixtures explicitly cover
these cases, not just ordinary adjacent authoring input.

The complete source tests also cover Azure namespace presence, precedence and
fallback: explicit empty Azure options suppress the OpenAI fallback. Native
reasoning input reads only `openai`, and the Azure Responses transport/API
foundation remains applicable work. Authored `previousResponseId` wire mapping
and stored-item filtering are missing in the reviewed native projection;
passing an arbitrary wire option does not establish those behaviors. Main
also requires explicit `compaction_trigger` item projection and its automatic
compaction restrictions. Those main-only requirements are not attributed to
the v5/v6 backports, whose option and core-test contracts differ.

#21518 adds an important validity distinction. The source schema rejects
`minimal` for either update carrier before dispatch. Native request-level
`update_error` instead turns that invalid value into a warning and omits the
update. Separate schema-invalid input from valid-but-model-unsupported input;
preserve request warning/omission and historical rejection for the latter.
Sol/Luna support `none`, while Astra rejects it historically and warns/omits
it at request level. The source includes all those exact controls.

#22304 tests six combinations of request and positioned updates in JSON and
streaming requests, preserving the initial effort while the last serialized
update controls sampling. Its authored `openai.logprobs:2` becomes
`top_logprobs`. Native copies that authored key unchanged and fences only
`top_logprobs`; the canonical option can therefore escape effective-effort
filtering. Normalize before filtering, retain unrelated includes and verify
the full carrier/precedence matrix with actual native request assertions.

The report separates three concrete ownership scopes: serialized-control and
schema validation; coordinated Azure/continuation/compaction foundation; and
logprob projection/effective sampling. Each names existing native files and
source-derived prerequisites. Shared request/parser ownership must be assigned
before implementation. No new build, test, cache, credential or provider call
was used. Frozen identities, the existing queue and all collection/review/
shipping watermarks remain unchanged.
