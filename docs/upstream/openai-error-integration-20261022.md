# OpenAI error integration qualification

The native OpenAI Chat adapter now uses the shared early-stream error helper
before nonempty content, tool calls, or annotations arrive in any choice.
Metadata and empty deltas leave detection active. After an output boundary,
errors retain their existing `Other` projection. The public compatible Chat
parser and adapters with a different provider identity retain their behavior.

The source contract is AI SDK
[#21348](https://github.com/vercel/ai/commit/57256a0e136d37905ab44b5c8a4a57cdc58dbf43),
including the pinned
[Chat caller and output predicate](https://github.com/vercel/ai/blob/57256a0e136d37905ab44b5c8a4a57cdc58dbf43/packages/openai/src/chat/openai-chat-language-model.ts).
The helper computes status and retryability from the same normalized error.
Responses retains the complete error frame; Chat retains the inner error object
passed by the upstream caller. Malformed early errors retain the helper's
500/retryable fallback.

`ModelError::ApiCall.retryable` carries that origin decision as `Some(bool)`.
`None` uses exactly the v0.1.18 status/quota inference, including message-less
privacy projections and the stream-only 409 rule. Ordinary HTTP and native
Mistral errors use `None`. Gateway redaction preserves the optional decision
while withholding remote diagnostics. The native OpenAI helper retains its
received payload. Privacy projections need no synthetic diagnostic message to
drive classification.

The harness retains the
[frozen Eve retry policy](https://github.com/vercel/eve/blob/8aba0f6a6ee3c719bd4465e5849b9a53011c126a/packages/eve/src/harness/model-call/errors.ts).
A true model flag requests retry; a false flag still permits the harness's
semantic/status inference. The native regression verifies that false at 429 or
500 can still classify as runtime retry. Model-level quota classification does
not establish terminal runtime behavior.

## Rust consumer compatibility

The candidate's model APIs contain three source additions since v0.1.18:

| Public type | Required update for complete literals |
| --- | --- |
| `ModelError::ApiCall` | Supply `retryable: None` for legacy inference, or an explicit origin decision. This error enum is not serialized. |
| `ModelRequest` | Supply `top_p`, `top_k`, `frequency_penalty`, `presence_penalty`, `stop_sequences`, and `seed`, or use `ModelRequest::new`/`Default`. All six default to `None`. |
| `ToolSpec::Function` | Supply `strict: None`, or use `ToolSpec::function`. Deserialization defaults a missing field and serialization omits `None`. |

Existing protocol identifiers and durable histories remain valid. Consumer
compilation and final combined release checks remain integration gates.

## Validation

Integrated code: `6633f973c22a77dc2aec6350284c86f57998e96f`, corresponding to
worker snapshot `4fb7b9c0219aa174a9960dfd34c8bcb5efa957bb` from base
`06d0cc29ba0349503ff603e8b32a2eea3934db25`. Final publication must bind the
qualified merged commit. No publication or consumer qualification is claimed
here.

Actual behavioral REDs covered native HTTP early errors, metadata-only prefixes,
the legacy message-independent classifier, explicit origin overrides, and the
existing Gateway/Mistral quota/privacy controls. The final ordinary run passed
all 509 model-package tests, 66 tests across the seven focused integration
binaries, and 15 harness classifier controls. Strict all-target Clippy passed
for `adam-model` and `adam-harness`; formatting and diff checks passed.

Instrumentation used Rust 1.98.0 and the owning `cargo llvm-cov` wrapper. All 509
model tests passed with 39 fresh profiles from 39 archived test executables.
LLVM JSON segments and LCOV physical line statuses agree across all seven
changed production files. Only test modules are outside production denominators;
production entrypoints, generated functions, and closures remain included.

| Scope | Lines | Function groups |
| --- | --- | --- |
| Added mapped production code | 67/67 (100%) | 19/19 (100%) |
| Complete changed function envelopes, including nested groups | 315/338 (93.20%) | 35/38 (92.11%) |
| Whole seven production files | 964/1035 (93.14%) | 120/129 (93.02%) |

Function groups coalesce identical source coordinates across monomorphizations.
The entire Gateway redaction envelope is 15/24 lines (62.5%); its unchanged
Network/Parse/Config branches remain uncovered, while the changed optional
decision propagation is covered. Other uncovered changed-envelope lines are
existing abort, stream-error, malformed-JSON, and diagnostic fallback paths.
No production entrypoint or uncovered branch was removed from these figures.
These are scoped line/function measurements, not branch-coverage or
whole-workspace claims. All model journeys used synthetic loopback fixtures;
no live model or tenant data was used.
