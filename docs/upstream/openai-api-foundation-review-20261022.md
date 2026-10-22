# OpenAI native API and ordered-tool foundation review

The complete immutable patches [#22192](https://github.com/vercel/ai/commit/99bdcd29998a3cd42592e552766e897f0f2f3f5c),
[#23291](https://github.com/vercel/ai/commit/fa98094401a7318eec5d4005d427579150f970aa),
[#23441](https://github.com/vercel/ai/commit/3cb1dae6af24966f23a0de1447db9f81220b0530)
and [#23463](https://github.com/vercel/ai/commit/acbc819380788fc71137fb9117a8a00084743205)
have been read, including all 45 changed file occurrences, tests, snapshots,
examples and documentation. All four remain pending. The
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
