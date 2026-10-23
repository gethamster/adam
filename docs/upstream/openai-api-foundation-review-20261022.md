# OpenAI native API and ordered-tool foundation review

The complete immutable patches [#22192](https://github.com/vercel/ai/commit/99bdcd29998a3cd42592e552766e897f0f2f3f5c),
[#23291](https://github.com/vercel/ai/commit/fa98094401a7318eec5d4005d427579150f970aa),
[#23441](https://github.com/vercel/ai/commit/3cb1dae6af24966f23a0de1447db9f81220b0530)
and [#23463](https://github.com/vercel/ai/commit/acbc819380788fc71137fb9117a8a00084743205)
have been read, including all 45 changed file occurrences, tests, snapshots,
examples and documentation. The portable #23291 and #23441 contracts are now
adapted; #22192 and #23463 remain pending. Publication is tracked separately. The
[source report](openai-api-foundation-review-20261022.json) records exact
immutable source and per-path patch hashes, frozen path/count checks, native
bindings, existing assertion evidence and four concrete implementation scopes.
The [partial receipts](receipts/openai-api-foundation-review-20261022.json)
retain null implementation and release fields.

The Decisions change replaces a Responses structured-output adapter with a
native `/decisions` client. It requires probability distributions, confidence,
rounded score/distribution validation, predicate probabilities, exact answer
names and atomic refusal handling. The native `evaluate` helper already
supports structured questions and Gateway evaluation, but its Boolean stores a
boolean, Score clamps bounds and Choice permits case/whitespace matching. Those
contracts cannot silently stand in for native Decisions semantics. An additive
native API must preserve existing evaluation behavior while implementing the
source request, validation, usage, metadata, safety-identifier, cancellation
and serialization controls. The later Decisions image option depends on it.

The ordered-tools change preserves an ordinary tool result and immediately
follows it with `additional_tools`. Definitions remain at their original
insertion points through automatic steps and manual replay. The source tests
exercise generate/stream and both storage modes; malformed definitions fail,
empty definitions emit no item and invalid tool inputs never execute. Native
tool/result options and the complete local executable tool registry already
exist. Responses currently ignores result options and advertises all function
tools. Implement provider-only omission and strict ordered definitions while
retaining local lookup/schema validation. Forced and allowed tool choices need
the source restrictions. Do not delete a history-loaded tool from the harness
registry merely because it is absent from the eager wire list.

The October 23 follow-up at `b30d49c6aae2ae273ce2a27a8e8fe445001174f0`
implements that bounded history/omission scope and the shared `allowedTools`
selection prerequisite. Actual JSON/SSE requests cover both storage modes;
serialized replay preserves the definition block, Azure keeps the selected part
namespace, and Foundry preserves typed history items. The native model-step
journey executes two valid history-loaded calls across continuation and recovery,
then refuses invalid arguments without another effect. Thirteen new model
regressions, 54 affected controls, 238 instrumented model unit tests and the native
harness journey pass, as do the affected strict Clippy checks. Independent review
verified 94.25% added-line and 93.47% complete changed-function line coverage;
all 15 changed functions individually exceed 80%, including deletion-only Azure
option handling. Exact source, executable/profile and validation hashes are in the
JSON report's `scoped_follow_ups` entry.

The #23291 receipt stays partial/pending. The pinned helper registers an omitted
function's `outputSchema` before omission; native output-schema result encoding
and inherited hosted declaration schemas still need qualification. The explicit
two-insertion-point regression and the example's search-execution/prepare-history
journey also remain to be demonstrated. The completed seeded-history journey
supports the bounded implementation claim. It does not certify those remaining
contracts, the positioned-update rows, file passthrough, hosted shell, publication
or consumer adoption.

The shell change carries optional timeout/output-length controls through JSON,
SSE and replay, with camelCase/native wire-name mapping, null omission and
provider execution/item/call identity. Native generic provider preparation can
advertise a shell tool, but SSE ignores shell items and JSON explicitly rejects
unsupported hosted projections. Hosted shell input/output vocabulary,
projection and store-mode replay are prerequisites. The existing native
terminal and jailed-path work has separate ownership and does not supply this
hosted Responses contract.

The Azure change separates deployment identity from the model used for
capability detection and reporting. Outgoing body and deployment/v1 routing
retain deployment identity; response metadata retains the actual returned
model. The full tests cover JSON/SSE for Chat, Responses and legacy Completion
in both URL modes and preserve omitted/empty settings behavior. Native model
configuration has one model ID and no Azure OpenAI factory. A generic custom
Chat endpoint does not supply the missing Azure namespace, routing, Responses
or legacy Completion contract. Add the typed identity/factory foundation and
coordinate the earlier Azure warnings, reasoning and replay rows. Existing
wire response metadata can be reused.

The report binds reusable native behavior to successful Adam 18 qualification:
mock evaluation verifies returned choices and rejects unknown ones; harness
assertions inspect advertised tool order; actual Responses HTTP fixtures
inspect ordered metadata/function output; hosted-search fixtures serialize and
restore messages before inspecting a second actual request. None executes
Decisions, additional tools or hosted shell. The bound resolver blob differs
in the current worktree through later Mistral dispatch, so no new qualification
is inferred from it. No missing regression was executed or described as a
native failure. No test, build, cache, provider or credential action was used.
Frozen identities and review/shipping watermarks remain intact.

The next bounded follow-up at `695771ec931de5091eb437d00c8dc8551169a477`
implements Responses user-file projection from the immutable `acbc819` source
snapshot. OpenAI and Azure select their own reference keys and file-ID prefixes;
URLs, inline data and explicit references retain their distinct wire shapes.
The optional `passThroughUnsupportedFiles` policy is validated and consumed before
HTTP. Selected image/cache metadata, indexed filenames and bounded source media
detection survive JSON/SSE requests and serialized replay. The exact encoded
payload stays unchanged, including source-compatible omitted padding and unused
bits; malformed existing padding fails before HTTP. Legacy native Image parts
without a media type retain their existing PNG default. Tool-result files remain
explicitly rejected.

Fifteen new file regressions, 102 affected controls and 238 model unit tests pass
both normally and under instrumentation; strict all-target model Clippy passes.
Independent review verified 97.63% added mapped lines (206/211) and 95.23% complete
changed-function lines (639/671), with each of the 18 surviving functions and
deletion-anchor scopes above 80%. The JSON follow-up binds the actual REDs,
source, 15 archived objects, fresh profiles and review. This completes the
user-file prerequisite only. Whole positioned-update PRs, hosted declaration
baselines, file uploads, tool-result file conversion and hosted shell remain
pending; no release, consumer adoption or watermark advancement is claimed.

The hosted shell follow-up at `49e0574cf299f0af455ad9bd9d0db4889499cfa2`
implements the bounded #23441 provider foundation. Native declarations validate
and project the source environments, network/skill settings and references.
Actual JSON/SSE requests and responses preserve call/item/custom-name identity,
provider execution origin, timeout/output-length controls and output outcomes.
Stored and stateless history keep shell outputs separate from call-item
references, including generated output serialized into a second actual request.
Known aliases follow the pinned last-known mapping; forced shell choice retains
the source function-name fallback, separately from allowed-tools shell kinds.
This serializes hosted shell vocabulary without adding native command execution.

Twelve new regressions, 117 affected controls and 238 model unit tests pass
normally and under instrumentation; strict all-target model Clippy passes.
Independent review verified 97.46% added mapped lines (346/355) and 95.85% complete
changed-function lines (946/987), with all 27 functions above 80%, including the
full request, history, SSE-event and JSON-completion dispatch functions. An early
mock transport failure is retained; a test-only server-lifetime repair preserves
the assertions and the final gate passes without retries. The JSON follow-up
binds all REDs, exact objects/profiles and review. The initial scoped review left
#23441 partial/pending; the whole-source reconciliation below closes that source
review gate.
Other positioned-update and hosted-tool baselines, publication and consumer
qualification remain separate unfinished work; no watermark advances.

The final #23291 follow-up at `756dd39e9948d7c47b1d49314d2a8e749818be58`
closes the earlier output-schema and journey gaps. Function output schemas are
registered before omission, normalized only for advertised declarations, and
used to JSON-encode scalar text/denial results even when the function is hidden
from the eager wire list. Existing error encoding and native schema normalization
are reused; explicit function strictness and selected result-cache metadata follow
source without changing authored validation or the tagged tool-file fence.

The new native journey executes search, prepares definitions from its real
result, executes the discovered function, manually restores serialized history
and reuses the function without another search. A second actual search inserts a
different definition at a second stable position. Both store modes preserve the
prefix and avoid duplicate definitions. Independent review reconciled the combined
B1/B4 behavior with all 13 immutable #23291 paths and qualified the portable
feature as a native adaptation. The example's Next.js packaging and typed exports
use existing Rust model/message APIs; this does not claim UI or database-session
persistence, live cloud execution or complete inherited helper parity.

All 392 affected tests (390 model tests and two native harness journeys) pass
normally and instrumented, along with strict model and harness-fixture Clippy.
Canonical added-line coverage is 43/44 (97.73%); complete changed-function coverage
is 421/433 (97.23%), with all five functions above 80%. A conservative initial
brace alignment counted 42/44; its original evidence is retained and the full
function result is unchanged. Exact objects, fresh profiles, source and review
bindings appear in the JSON follow-up. The complete portable contract now has an adapted receipt bound to implementation
commit `756dd39e9948d7c47b1d49314d2a8e749818be58`. Its component publication is recorded by the owning v0.1.21 release receipt;
source qualification and consumer adoption remain separate.

The whole-source #23441 review now reconciles all eight immutable files and both
source commits at upstream `3cb1dae6af24966f23a0de1447db9f81220b0530` with native
implementation `49e0574cf299f0af455ad9bd9d0db4889499cfa2`, preserved in protected
Adam `8913183f3aac1e5a48abc82bd810730c7d8d82ce`. The JSON report records every
immutable source URL, Git blob and patch hash, alongside the Rust control-flow
and assertion links. The complete/adapted source disposition is separate from
component publication. The owning receipt gains a release binding only from
actual immutable release qualification.

The [wire schemas](https://github.com/vercel/ai/blob/3cb1dae6af24966f23a0de1447db9f81220b0530/packages/openai/src/responses/openai-responses-api.ts#L1057-L1092)
retain optional numeric timeout and output-length controls in added, done and JSON
response items. Rust's [shared converter](https://github.com/gethamster/adam/blob/8913183f3aac1e5a48abc82bd810730c7d8d82ce/crates/adam-model/src/providers/openai_shell.rs#L232-L279)
projects them in both directions. The [actual HTTP matrix](https://github.com/gethamster/adam/blob/8913183f3aac1e5a48abc82bd810730c7d8d82ce/crates/adam-model/tests/upstream_openai_shell.rs#L60-L178)
compares complete values: timeout 750.5 and maximum 2048 survive JSON and SSE,
including done-only streams; null controls produce commands-only input and no
output maximum. It checks exactly two generated parts, custom names, distinct
item/call identity, provider execution origin, exit 0 and timeout outcomes.

Both [assistant replay](https://github.com/vercel/ai/blob/3cb1dae6af24966f23a0de1447db9f81220b0530/packages/openai/src/responses/convert-to-openai-responses-input.ts#L1210-L1248)
and [tool-role replay](https://github.com/vercel/ai/blob/3cb1dae6af24966f23a0de1447db9f81220b0530/packages/openai/src/responses/convert-to-openai-responses-input.ts#L1560-L1594)
map the optional output maximum. The [native request assertions](https://github.com/gethamster/adam/blob/8913183f3aac1e5a48abc82bd810730c7d8d82ce/crates/adam-model/tests/upstream_openai_shell.rs#L259-L313)
inspect the exact separate `shell_call_output` with maximum 64 under both roles
and storage modes. A [second actual request](https://github.com/gethamster/adam/blob/8913183f3aac1e5a48abc82bd810730c7d8d82ce/crates/adam-model/tests/upstream_openai_shell.rs#L385-L446)
restores serialized generated JSON/SSE output and preserves that output separately
from the stored call reference. The optional output schema/type uses native JSON
validation; captured snapshot maxima 9907/8912 correspond to the same behavior
proved with a distinct nondefault value. The npm changeset maps to the owning
Rust release workflow.

No dedicated tool-role missing-max HTTP assertion was executed. Its omission is
source-qualified: the shared converter creates an output-only map and inserts
`max_output_length` only for a present number; nullable-wire omission corroborates
that converter. This forwards controls through existing native callback input;
it adds no executor and promises no automatic local timeout enforcement. No local
command/callback, live provider, UI/database or System adoption is newly qualified.

The existing focused command `cargo +1.98.0 test --locked --offline -p adam-model
--test upstream_openai_shell` passed all 12 tests (log SHA256
`93ffa522a1d61502a9b8cab7ddc3f37e4c1673c37156bd2a238ef4dd4e88aed8`).
All 12 passed again in final B4 controls (log SHA256
`d5acdf5017276e91c61eed31a1f034b28b8d09268be7cd764b1569be16592af7`;
archived shell executable SHA256
`811414793b20846a23173f3ec5b83721a231e6835d26a826fa720d898127c1d0`).
The previously qualified 367 B3 and 392 final B4 normal/instrumented tests, strict
Clippy and source-bound coverage remain the execution evidence; this whole-source
review runs no new tests. Independent reviews `a42da0e8` and `c78e4527` close the
remaining source gate. The controls persist through the frozen upstream head;
#23572 is a release-note/version back-reference, not another implementation.
This source review changes no other upstream items or watermarks. Component
publication is recorded separately by the owning release receipts.
