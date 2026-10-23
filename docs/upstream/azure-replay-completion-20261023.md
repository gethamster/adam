# Azure model identity and Responses replay

The native Azure factory now separates deployment identity from the reported
model and its capabilities. Default, language-model, Responses, Chat and legacy
Completion factories preserve an omitted, nullish or explicitly empty model
setting through authoring, compilation, resolution and actual HTTP. Requests
retain their deployment in URLs and the service `model` field; response metadata
uses the service's returned model. Existing model API wire values remain intact;
`completions` is an additive wire value. Downstream exhaustive Rust matches must
handle the new enum variant during consumer qualification. Unsupported provider/API pairs fail before
falling back to another protocol.

This implements the changed factory contracts in
[#23463](https://github.com/vercel/ai/commit/acbc819380788fc71137fb9117a8a00084743205),
the Azure consumer of
[#21178](https://github.com/vercel/ai/commit/5b8e63bad8209a8e86c1de8d352daaf3c14e2671),
and namespace-aware hosted search replay from
[#22475](https://github.com/vercel/ai/commit/b399a1d566cf3202c3390877a3d10158d3d5f64c).
The [source and qualification report](azure-replay-completion-20261023.json)
binds the complete 33 changed file occurrences, pinned primary helpers, native
source and actual regression evidence. It makes no claim of entire Azure or
Responses provider parity.

Responses selects Azure options when present; an absent or nullish Azure
namespace falls back to OpenAI, while an explicit empty object suppresses that
fallback. Ordinary part metadata is Azure-owned. Chat retains its OpenAI option
and metadata contract; legacy Completion validates both namespaces before the
ordered OpenAI-then-Azure merge. Configuration and internal SDK controls never
replace typed history or cross the service boundary unchanged. Azure Responses
retains the source's default storage behavior without changing Adam's existing
OpenAI default.

API-key and per-request Entra authentication use the existing guarded HTTP
boundary. Explicit authorization can avoid resolving an unnecessary token;
rejected credentials receive the existing bounded refresh policy. Redirects,
server and credential-source errors, cancellation before sending and a stalled
body after headers are covered without exposing credential material. Endpoint
controls cover deployment URLs, Azure v1 prefixes, versioned/custom endpoints,
Foundry message item types, encoded deployment components and valid resource
labels. The authored descriptor stores credential variable names rather than
credential values.

Legacy Completion uses text prompts and text chunks rather than Chat wire
messages. It preserves prompt stops, supported sampling/options, usage and
metadata through JSON and SSE. Truncation or any stream error prevents a
verified terminal usage receipt, including when a later chunk reports `stop`.
Mathematically integral JSON token counts are accepted into Adam's native
nonnegative integer usage fields; fractional-token compatibility is not claimed.

Responses replay now keeps encrypted reasoning without an item ID through
storage modes and both conversation continuation forms. Identified reasoning
is filtered only when the existing server chain owns it. Within each assistant
message, separated parts sharing an ID merge at the first item's position;
stored references deduplicate. Empty appended summaries and unsupported or
unencrypted stateless reasoning retain source warnings. Stored text references
respect the underlying model's reasoning capability and `forceReasoning`.
Conversations own hosted search history, while plain previous-response function
calls remain paired with their outputs. The native stateless wire continues to
omit reasoning IDs; the pinned source independently supports encrypted items
without IDs. Internal grouping IDs and stored references remain intact.

The three positioned-update rows (#21418, #21421 and #21422) are not certified as
whole-helper parity by this batch. The earlier Azure and no-ID reasoning gaps
have narrowed; remaining provider-hosted baseline work stays applicable. In
particular, native `allowedTools` and `passThroughUnsupportedFiles` behavior
remains unimplemented. Explicit use fails before HTTP rather than forwarding
internal SDK keys. This rejection does not count as implementing those portable
capabilities or make their upstream changes inapplicable.

Sixty final normal integration tests pass, including actual authored/compiler
HTTP requests, existing reasoning and hosted-search controls. Four current library controls also pass under instrumentation, including native
factory aliases and URL/config validation. Strict all-target Clippy
passes for the four affected packages. Independent source/security review
verified all 19 source hashes, seven archived normal executables and the repaired
findings. Earlier actual failures remain bound separately from setup failures.
The final instrumented runs pass 58 model integration tests and all 238 existing
model-library tests, including the four Azure controls. The full library used
its already-built archived executable; no production or test source changed.
Seven exact successful executables and eight fresh owned profiles are archived. Independent LLVM JSON segment and LCOV extraction agree
on physical line hits for all ten instrumented source files. Added mapped
production lines are 1,144/1,281 (89.31%). Complete touched functions, including
legacy resolver and compiler branches, are 1,422/1,727 (82.34%); every scope,
closure group and uncovered line is retained in the report. These are distinct
measures. The initial narrower run and its lower coverage remain recorded
separately. Some narrow projection/error helpers are lower or unexecuted; the
public authored facade has its actual normal HTTP tests but no numerical LLVM
measurement. No branch, whole-provider, whole-workspace, live Azure, assembled
consumer, release or collection-watermark claim is made here.
