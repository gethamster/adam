# OpenAI validation-schema initialization review

The full frozen OpenAI and compatible-provider schema-initialization changes
[#23667](https://github.com/vercel/ai/commit/c787919a961bf20301d2b1284e6d5548e62a36de),
[#23668](https://github.com/vercel/ai/commit/e61965514794df440ce137b02e3674a4e59e7971),
[#23716](https://github.com/vercel/ai/commit/6afa8a8e5e3b2ee845627bd3b2abbdb7da01c31e),
[#23717](https://github.com/vercel/ai/commit/81df03902eb2b583599926f08b6dfb927db4cd03),
[#23745](https://github.com/vercel/ai/commit/2d22edbf8d641e1df22caf028fe950ac782cc6fe)
and [#23746](https://github.com/vercel/ai/commit/994464988e09b6cb099fd038ad4071778086eb9d)
change JavaScript import-time allocation. Their complete patches preserve schema
fields, constraints and protocol behavior while wrapping construction in
`lazySchema`/`zodSchema` factories, deferring helper calls, caching recursive
schema objects and updating inferred types and callers. The
[source report](openai-lazy-schema-review-20261022.json) records every path and
patch hash. For each of the six identities, the original head and frozen merge
have identical complete connector diffs and per-file patches. Each backport
was read in full; identity or title similarity did not substitute for review.

The main OpenAI delta includes Decisions probability/answer validation,
Realtime WebRTC response validation, batch error callers, Responses usage,
computer/program/local-shell/error chunks, image options, reasoning metadata,
computer actions, file-search filters, MCP JSON and shell skills. The v6
backport has its own smaller Responses vocabulary and `skillId` shell shape;
the v5 backport uses `lazyValidator` for existing Chat/completion/image
validators while its newly wrapped reasoning schema uses `lazySchema`.
These differences are preserved in the source report. No schema field is
added, removed or relaxed by these six deltas.

The three compatible-provider versions defer their existing Chat/completion
response and usage schemas, completion/embedding options and embedding/image
responses. Main additionally wraps image options and retains its existing
URL/base64 alternative and image usage. The v6 image schema retains its
existing URL/base64 alternative; v5 retains its base64-only schema. This
review does not import a newer version's image behavior into the older patch.

The added upstream assertions count calls to actual Zod factories. OpenAI
imports must make zero calls; after warming recursive file-search validation,
one deeper filter must make zero new factory calls. Main/v6 also check deeper
MCP JSON reuse. Compatible-provider tests require no construction on options
import, construction on first `asSchema`, identical validator identity on the
second call and an unchanged construction-call count. These assertions measure
schema construction and reuse, not provider output or end-to-end latency.

Adam compiles its Rust parser functions. `OpenAiChatModel::new` and
`OpenAiResponsesModel::new` store model, auth, endpoint and headers; they do not
construct a validation-schema graph. The request methods build JSON only when
called. The stream handlers call `serde_json::from_str` when an SSE event is
consumed, and bounded JSON response reading calls `serde_json::from_slice`
after collecting the requested response. `openai_schema::normalize_body`
walks an owned provider copy during a request; it does not install recursive
runtime validator objects at module load. The dependency manifest and crate
module exports confirm the native parser representation. Existing lazy HTTP
clients are separate first-use resources and are not Zod schema factories.

Qualified source `95fde1aedb94ae28360b797cb08ec44f8d270bb5` and seven exact
blob hashes bind this representation to existing successful native execution.
The actual corroborating HTTP fixtures create both adapters, exercise streaming
and JSON responses, inspect the endpoint/auth/body and assert output `OK`,
verified usage and provider-option precedence. They support the native
request-time parser explanation; they are not claimed as an import benchmark
or a native execution of the JavaScript factory-counter tests. This review
runs no new tests or benchmark and makes no latency claim.

The [receipt](receipts/openai-lazy-schema-review-20261022.json) therefore marks
these bounded JavaScript initialization optimizations inapplicable to Adam's
native representation. Missing native image, embedding, legacy completion,
Decisions, Realtime and batch contracts remain applicable portable work under
their introducing changes. Their absence is not a reason for this disposition,
and their schemas or behavior are not certified here. Release fields remain
null; the frozen collection, remaining queue and review/shipping watermarks
are unchanged.
