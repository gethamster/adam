# Model upstream port evidence

> Records marked "upstream ledger" are the maintainers' source-review evidence. They are kept outside this repository and are not published.

This records bounded native behavior reviewed against `vercel/ai` at frozen commit
`4022ccf683bbfd7795f79fc7e4aa0716d83f80dc`. It does not establish exhaustive
coverage or release qualification. The upstream ledger owns collection, whole-PR
disposition, and publication progress. Unlisted changes remain unreviewed here;
missing providers and APIs remain implementation work.

## Source review and publication are separate

Full pinned-diff review, native regression evidence and independent peer review
support source-complete reconciliation for the twenty-one narrow changes below with
the stated native architecture adaptations. Their existing machine receipts are updated in place;
there are no duplicate complete receipts and every `review.release` remains null.
This closes source review for these changes only. It does not certify a released
artifact, assembled consumer, tenant canary, or unrelated provider foundation.

| Source PRs | Source disposition | Code and integration prerequisites |
|---|---|---|
| #21338, #21377 | adapted | Native JSON Chat/audio behavior uses explicit `generate_nonstream`/`stream:false`; ordinary generation retains SSE collection. Future source-only commit `8a706508dbae80cb24ab2cbc089b18202ad66632` includes the implementation/shared-reader fixes and must be mapped to its actual integration merge before publication. |
| #21354 | already_present | Native incomplete function-call behavior and its regression are integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. The v5 diff does not include the still-missing custom-call case from #21353. |
| #21362 | implemented | Null-code retry classification is integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`; native errors travel through the Rust part stream. |
| #22007 | implemented | Chain-less fallback beta and actual two-POST serialized recovered-harness evidence are integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. |
| #22149 | implemented | Future source-only tracker commit `5c0fa4e31e18e9f13b90226b4791f88a0151caec` and its regressions require integration and merge-SHA mapping before publication. |
| #22440 | already_present | Native none preserves prepared definitions; the source-derived two-model regression is integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. |
| #21979 | implemented | Unconditional observational initial-usage snapshot is integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. Future regression `885f578d3e475833565e114fa7b783be6257d78a` adds the exact present/zero/absent initial-output source matrix. |
| #23332 | adapted | Native generation collects the SSE adapter. Future projection `441fb2e60e1179562fd7e248e3590b36ac51f4c6` plus exact source matrix `dea8e12b7577fa5777b2f8f7becceed370f28f86` require integration and merge-SHA mapping before publication. |
| #22493, #22517, #22519 | implemented | Future source-only `7e94d17ce7539287c19af67fda2c1b93f5c2efb9` ports the shared DeepSeek reasoning predicate and affected request/history behavior, including Azure caller distinctions; source-reviewed and awaiting integration/merge-SHA mapping. |
| #21811, #21812, #21817 | adapted | Source-only `fa8920cb73065afdee2239533b2648091d0c3a50` applies normalized counters to native typed usage across both identities/transports; security peer source-cleared, awaiting integration/merge-SHA mapping. |
| #21815 | duplicate/superseded | Its temporary Azure activation is removed by #21817. The final shared fallback and branch-specific metadata are ported in the same cache batch. |
| #23335 | implemented | Referenced image/document conversion, typed normalization and Files beta are integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. Upload lifecycle is outside this conversion-only diff. |
| #22214, #23123 | adapted | Native always-inline text/client calls avoid duplicate and orphan stored IDs. Code/regressions are integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`; the stored-reference payload optimization is intentionally not introduced. |
| #23127, #23129 | adapted | The same inline behavior is integrated in `4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. Future regression commit `61a6255994bc2996dcdc14c354a32c8ca41d8809` adds the six-case branch-specific text/client-call matrix and must join the next qualified candidate. |

The older bounded implementation tables below retain historical context; the
machine receipts govern source disposition. Generic live-provider or publication
qualification is not by itself a reason to leave changed source behavior pending.
Concrete missing portable behavior remains partial: #15889 lacks explicit per-tool
strict opt-in and #21353 includes incomplete custom calls. The #23332 general
JSON-tool result projection is now implemented and independently reviewed in a
future batch awaiting integration, as documented below. Azure resolver/options reuse remains unfinished for the
shared OpenAI schema/warning changes. These are implementation gaps, rather than
requests for unrelated vendor canaries.

The regressions below were derived from the upstream request builders, stream
parsers, converters, and regression diffs. Assertions inspect native request
bodies, errors, model results, and durable message projections. Similar test
names alone are not evidence. Provider code is under `crates/adam-model/src/providers`;
regressions are under `crates/adam-model/tests`, with durable projection coverage
under `crates/adam-harness/src/tool_loop/tests/ported`.

| Upstream source | Native behavior and evidence | Scope still pending |
|---|---|---|
| [#21362](https://github.com/vercel/ai/pull/21362), `4cf5a99287d33cdf3c3e0d5f55102f460236f7ad` | `openai_stream_error.rs` accepts null error codes and classifies early errors. `upstream_provider_errors.rs` checks retryable early failures, quota refusal, and irreversible output preventing retries after item completion. | Whole-provider/release qualification; these tests use synthetic Responses frames. |
| [#22209](https://github.com/vercel/ai/pull/22209), `32ff7ad300654f82d44e5519e9d42fe95b55a38f` | Native Chat and Responses function outputs encode error text/JSON with an error marker; successful output is unchanged. `upstream_provider_errors.rs` compares both wire shapes. | Google, custom-tool outputs, and omitted provider surfaces. |
| [#21286](https://github.com/vercel/ai/pull/21286), `49295bbf5f34dd4d249388fa2e6135d6a1bc1f3c`; [#21631](https://github.com/vercel/ai/pull/21631), `e361d39285adf56f6a50ce112156513710a1af0a`; [#22239](https://github.com/vercel/ai/pull/22239), `866e884645407d17aa439d7ffa92c5283e677f69` | `anthropic_reasoning.rs` selects adaptive/between-tools/disabled thinking, removes rejected sampling, converts manual budgets, preserves explicit effort, lowers unsupported disabled/between-tools effort, and adapts forced tools/native JSON. `upstream_anthropic_reasoning.rs` inspects all three 5.5 families, provider overrides, invalid options, and warnings from an HTTP stream. | Computer toolsets, effort-update controls, other provider adapters, batches, model-default output ceilings, and complete model-capability coverage. Existing native default output budgets are retained. |
| [#23332](https://github.com/vercel/ai/pull/23332), `40a4ce1c661c82db41e4d27abb7fd13e587a3e24` | Manual Anthropic thinking falls back to automatic choice; a named forced tool restricts the advertised tool set. Tests exercise typed and raw budgets, JSON-tool request bodies, parallel-use flags, and emitted warnings. | The future JSON projection/source-matrix batch below is source-reviewed and awaits integration. Native SSE collection adapts the generate path; unrelated model capability defaults do not establish parity for other source items. |
| [#22045](https://github.com/vercel/ai/pull/22045), `268225c9657606a1f625b29617f4d55557ae0239` | `Reasoning::Max` retains the `max` wire spelling and sends a distinct effort to native Anthropic/OpenAI. Manual Anthropic max reasoning uses a model-specific 95% budget. `upstream_anthropic_reasoning.rs` verifies parsing, serialization, and request output. | All other providers, batch APIs, and the full upstream reasoning matrix. |
| [#21418](https://github.com/vercel/ai/pull/21418), `ca31b890a6a55f1f084bc807266bcdd2663a06e1`; [#21518](https://github.com/vercel/ai/pull/21518), `94d5d6d3e607f5cdaf112ca8674a86f1da03f8b7`; [#22304](https://github.com/vercel/ai/pull/22304), `6c59fb1d65b0d39cf96acc991733642579e7749a` | `openai_reasoning.rs` preserves positioned configuration updates, the initial effort, request-level deduplication, supported `none`, and sampling based on the final effective effort. `upstream_openai_reasoning.rs` checks ordering, rejection of invalid controls/modes/adjacency, unsupported-model warnings, and malformed options. | Azure capability/deployment handling and full other-provider parity. Codex retains its existing final wire-body normalization. |
| [#21037](https://github.com/vercel/ai/pull/21037), `411b3f295e525c8722ccc2724455a47f7d77da1d`; [#21678](https://github.com/vercel/ai/pull/21678), `4e94782655bfd581ae1e27103cc9d42fa4de0d0d` | `openai_schema.rs` removes unsupported regex lookaround and string property-name constraints, preserves literal/escaped patterns and instance data, and unwraps singleton reference `allOf` schemas. `upstream_openai_schemas.rs` checks Chat/Responses tools and output schemas, nested recursion, reference resolution, untouched gateway behavior, and warnings through Codex. Caller schemas are not mutated. | Live-provider qualification and broader schema compatibility beyond these changes. |
| [#21264](https://github.com/vercel/ai/pull/21264), `154221fd0a12b42d79e82da76e6501bf212c5c23` | `anthropic_compaction.rs` validates on-demand options, rejects context-management conflicts, and adds the beta for generation/signed replay. The Anthropic parser emits complete signed blocks and streaming compaction deltas. `GeneratedPart::Text` and harness projections retain provider metadata. `upstream_anthropic_compaction.rs` verifies exact content/signature replay, header merging, old serialized-text compatibility, and compaction token accounting; helper tests cover advisor/fallback totals and overflow rejection. `signed_compaction.rs` round-trips a native session through serialization and verifies metadata in the following model request. | Message Batches, raw finish reasons, UI qualification, live server continuation with history replacement, and full compaction workflow semantics. A caller must preserve the signed text and remove the history it summarizes before replay. |
| [#21254](https://github.com/vercel/ai/pull/21254), `3733d6edb2414ce098715a2c155dfee48a37ea28` | Empty assistant text was already omitted during native replay. Collection and durable projection now also omit empty/null compaction results. `upstream_anthropic_compaction.rs` and `signed_compaction.rs` pin both directions, ordinary empty text from other providers, and omission of empty assistant blocks. | Batch conversion and verified release. |
| [#21247](https://github.com/vercel/ai/pull/21247), `f7b7b2a6654091088893933cb791f5d93408ab17` | `anthropic_safeguards.rs` validates classifier configuration, maps `classifierContext`, and merges the automatic classifier beta with authored betas. The stream retains the last non-null verdict with extra wire fields intact. `upstream_anthropic_safeguards.rs` checks outgoing HTTP, final metadata, malformed configuration, and the empty/no-verdict case. These verdicts are metadata; they do not replace existing execution authorization. | Other Anthropic host adapters and live classifier qualification. |
| [#15889](https://github.com/vercel/ai/pull/15889), `2abd503e955cc44b2147fe6621894f535ef67418`; [#22214](https://github.com/vercel/ai/pull/22214), `bccc1b7b77ff9d97b05746f8ce532245dd8a21e6`; [#23123](https://github.com/vercel/ai/pull/23123), `216e2c90b1fa4955c11cbb18709052a2d50a0451`; [#21353](https://github.com/vercel/ai/pull/21353), `ad8de8d3e98678dd0ea7d0fbf4caf13ac732d2d9` | `upstream_openai_history.rs` pins existing native behavior: `strict:false` leaves optional properties optional; stored assistant text is replayed inline without duplicate/orphan references; incomplete function-call status preserves partial arguments as an invalid call and terminates with length. | Stored-item-reference optimization and omitted custom-tool variants remain separate work; no provider capability is inferred from their absence. |
| [#21178](https://github.com/vercel/ai/pull/21178), `5b8e63bad8209a8e86c1de8d352daaf3c14e2671` | Direct Chat Completions omits the Responses-only `reasoningSummary` option and emits an actionable warning when non-null. `upstream_openai_chat_options.rs` verifies outgoing HTTP and warning/null behavior. | Native configured Azure uses the generic identity and skips the direct OpenAI warning branch; the source explicitly includes Azure shared-class reuse. Azure foundation/options remain unfinished. |
| [#21484](https://github.com/vercel/ai/pull/21484), `67f800090a9c3fdd3e9e97242066272dd807500f` | `anthropic_system.rs` preserves ordered initial and later effort-only controls, hoists initial instructions, retains positioned system instructions/turn reminders, and adds documented beta headers. `upstream_anthropic_effort_updates.rs` covers the five initial arrangements from upstream, consecutive later updates, request-level effort independence, and ignored initial control warnings over HTTP. | Tool-change controls, other Anthropic adapters, batch paths, and live cache/server qualification. |

Model tests use local mocks and synthetic provider events. They establish no
production provider availability, tenant canary, or System consumer qualification.
These evidence receipts must not advance the verified-release cursor until the
integration owner completes required CI, immutable publication, and consumer checks.

Pending work includes the remaining upstream ledger, Anthropic tool-change controls,
signed fallback blocks, toolset replay and provider-referenced files; OpenAI hosted
and custom tools, ordered additional tools, Decisions, audio and media APIs;
embeddings; absent provider implementations; and broader AI/harness behavior.
Backports require source comparison before a duplicate disposition. Package/build
changes may need a native adaptation; they are not excluded by this document.

The next source review queue includes these known gaps, without assigning final
dispositions to any of them:

- Anthropic: #21623 orphaned callers; #21736/#22007 signed fallback replay;
  #21875 invalid toolsets; #21979 initial usage events; #22440 server-tool
  definitions under tool choice none; #22438 tool-search errors; #23335 files.
- OpenAI: #21338 audio transcripts; #21574 unreliable stream IDs/indices;
  #22192 Decisions; #22330 failed searches; #22346 stateless search replay;
  #22535/#23407 custom-tool input encoding; #23291 additional tools;
  #23441 shell execution controls.
- AI/harness: #21245 tool-choice execution enforcement; #21246 local-only callees;
  #21130 transformed approvals; #21104 repaired-input callbacks; #21121/#21732/
  #23128 pruning; #21796 deleted-tool outputs; #22135 tool concurrency;
  #22184 pending-stream cancellation; #22329 step-limit warning; #22341 chunk
  timeout suspension; #22449 unresolved approved calls; #22528/#23555 single
  consumer streaming; #23567/#23627 buffered parts after stop.
- Provider APIs: #19230 image input capabilities; #22335/#22338 embedding
  dimensions; all other provider-specific entries in the exhaustive ledger.

This list prioritizes observed omissions; it does not replace or reduce the
complete upstream inventory. Every other unreviewed ledger item remains open.

## OpenAI-compatible opaque tool signatures

The native Chat Completions adapter preserves each tool call's entire opaque
`extra_content` JSON value as `provider_metadata.openaiChat.extraContent`, then
replays it at the original wire location. Argument-only continuation chunks do
not erase it. The reserved adapter namespace is independent of the configured
provider name, so native gateways can retain Google's signatures without
interpreting, fabricating, or exposing them as tool arguments. Other protocol
fields cannot be overridden by this metadata.

The primary [Google thought-signature wire documentation](https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures)
requires `tool_calls[i].extra_content.google.thought_signature` to survive tool
result turns. [Tuara's Chat Completions documentation](https://tuara.com/docs/buy/chat-completions/)
describes forwarding upstream tool calls and extensions. This is a compatibility
repair discovered during consumer qualification, not a disposition for an
unreviewed upstream PR.

`openai_chat_opaque_tool_metadata.rs` first failed on the absent metadata and
then passed against a two-POST fixture, including parallel unsigned calls,
opaque unknown fields, later argument chunks, history serialization, and old
serialized generated-call compatibility. The harness test
`persists_opaque_chat_tool_signatures_and_replays_them_after_recovery` checks
stream collection into step tool calls and serialized model-visible response
messages, then inspects the replay request. `GeneratedPart::ToolCall` gains an
optional serde-default field; old absent fields retain their existing encoding.
These local fixtures do not qualify a live Tuara/Argon consumer or database
recovery journey.

## Native Google/Vertex GenerateContent foundation

`GoogleModel` adds a native GenerateContent request/stream implementation and
resolver route. Developer API authentication uses `x-goog-api-key`, with
`GOOGLE_GENERATIVE_AI_API_KEY` or the `GOOGLE_API_KEY` alias. Vertex requires an
explicit endpoint containing the caller's project/location/publisher and a
bearer credential (`GOOGLE_VERTEX_ACCESS_TOKEN`, or `api_key_env`). Renewable
`ModelAuth::Source` credentials are resolved for each HTTP request. No project,
credential, or Google Cloud authentication flow is inferred. Explicit gateway
credentials and local-gateway ownership retain their existing precedence;
Google instances explicitly choosing Chat Completions retain that adapter.

The following are **bounded partial receipts**, not whole-PR dispositions:

| Reviewed source | Native evidence | Remaining behavior |
|---|---|---|
| #21267 `ffb0e762cf51acf15972eda8960b57307757c6c6`; #21279 `bc49f786f0547e97753138e0a55233886120d78c` | `google_messages.rs` and `vertex_preserves_literal_gcs_files_and_omits_function_ids` retain literal GCS strings and modern Vertex function-result file allowlists. | Backport reconciliation; remote result downloading and unsupported media shapes. |
| #21402 `2db56211b0906aa6c86baa784357dac797ef5ba8`; #21459 `8beac3e3adc24c02fbebf4a6ee89bc3008f9b769`; #22209 `32ff7ad300654f82d44e5519e9d42fe95b55a38f` | Native code input/result schemas accept object or serialized input, strip unknown fields, and replay provider parts. Recursive `$ref` result values are stringified; errors/denials use the error slot. Message tests inspect actual wire parts. | Full hosted-tool naming/replay and media surfaces. |
| #21989 `59116e6952784647bcf50f493319b52fc9463417` | Forced tools plus JSON output use a collision-free synthetic JSON response tool. Ordinary JSON output sanitizes schema-position `const`, including nested definitions/tuple schemas, while preserving instance data. `structuredOutputs:false` omits the schema. | Full hosted-tool/strict-tool combinations and all model families. |
| #22045 `268225c9657606a1f625b29617f4d55557ae0239`; #22394 `2060ab96f9d39490b19115146be42358c0e0a6bf` | Regional/forward Gemini classification, exclusive explicit budget/level precedence, modern minimum levels, legacy max budgets and Gemini 2.5 penalty omission. Integer version components avoid treating `3.10` as `3.1`. | Complete option warning parity and unsupported-family coverage. |
| #22175 `8c0e6990b1a31a1215a8224a527195468e3d9448`; #23261 `bdbeba367da761c7150ca44cf2fae9e5554e68d7`; #23271 `d86a7b05fcdbdb5e6dfd02c9695fe64007330342`; #23513 `d08bb664284fefe1201076626781dfe4e416a9b9` | Automatic continuation requires `CONTINUATION` plus a token. Requests retain the original prompt/output budget; MAX_TOKENS exposes a resume token without expanding the budget. Scalar and modality usage totals are checked; per-hop cache receipts are validated. Grounding snapshots preserve null positions, repeated queries, and zero/empty custom metadata. Failure/repeated-token tests retain accounting and stop additional requests. | Dedicated nonstream GenerateContent semantics, full source events, generated media, rich/signed server-tool-result metadata, and live long-decode qualification. |
| #23459 `ae426997b00a947b1bfc551390cfd66ea132d142` | Stream errors preserve preceding parts, emit an error, prevent a later STOP from changing the terminal error, and do not certify usage. Cancellation fences queued parts, including a queued Finish. | Native typed midstream error code/retry semantics; the current shared error vocabulary retains message/status only. |

Request and stream code were also compared directly with the frozen
`packages/google/src/{convert-to-google-messages,google-language-model,google-model-capabilities,google-prepare-tools,convert-google-usage,sanitize-response-json-schema}.ts`
sources. No upstream JavaScript is vendored. The native `generate()` retains
Adam's stream-collection architecture: it therefore uses streaming grounding
selection and propagates error events as errors, including a failed continuation.
This differs from the upstream dedicated nonstream path and remains unfinished.

`upstream_google_messages.rs` and `upstream_google_stream.rs` exercise local
request bodies and HTTP SSE journeys. The foundation's first six message cases
failed against an unsupported stub; implementation made them pass. Subsequent
RED cases exposed dropped collected tool metadata, incorrect legacy media,
serialized code replay, response-schema conversion, decimal version comparison,
queued-Finish cancellation, modality totals, sticky errors, and failed-hop
snapshot accounting. Resolver tests first failed for Google/Vertex and now pass.
The adapter does **not** advertise strict token-budget capability: exact input
counting and a qualified all-output ceiling remain required before System can
admit it through a strict provider budget boundary.

The following remain implementation/qualification work: generated media and
image/audio/video APIs; embeddings/dimension alignment; Interactions; Live/realtime
transcription/thinking; Gemma-specific conversation conversion; complete hosted
provider tools and download policy; Vertex partial function-argument accumulation;
Vertex ADC/environment endpoint discovery, label/header extensions and Anthropic
adapter variants; source/document vocabulary; signed provider-tool results;
structured error retry metadata; strict budgets; and live consumer qualification.
Generated media, partial Vertex argument mode, and signed or standalone server-tool-result
frames fail explicitly instead of silently losing their unsupported data.

All 125 frozen ledger PRs touching `packages/google/` or
`packages/google-vertex/` still require a whole-item disposition, including the
partially reviewed receipts above and all backports. This foundation does not
advance any item to verified release or mark absent surfaces inapplicable.

The foundation's independent security review found and corrected redirect and
signed-history gaps before integration. The Google-only HTTP client refuses
redirects: reqwest's default redirect policy could otherwise retain a custom
`x-goog-api-key` header and forward the conversation. A cross-origin 307 fixture
first observed an unauthorized second-server request, then passed with zero
requests reaching that server for both Developer and Vertex variants.

Additional RED-to-GREEN fixtures preserve standalone empty signed text/reasoning
and signed executable-code calls through collection/replay. The official
[Part schema](https://ai.google.dev/api/generate-content#Part) permits signatures
on code parts; the [thought-signature guide](https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures#faqs)
documents signed empty parts that should be retained. Signed code-result frames currently fail
explicitly because the shared streaming tool-result vocabulary cannot retain
their metadata; authored durable code-result metadata remains replayable. This
is still a bounded foundation, with full provider-tool result metadata pending.

## Bounded live Chat/Tuara connection qualification

At `2026-10-20 23:56:59 UTC`, `qualify_tuara_stream` passed two actual streamed
native Adam Chat requests against Tuara's fixed router and
`google/gemini-4-argon`. The first forced `ping(value=ok)` and received a Google
opaque thought signature. The history was serialized to an owner-only temporary
file, synced, reloaded, and compared; the next request retained the entire
original `extra_content`. The second request supplied the `ok` tool result and
completed without another tool call. Both HTTP requests were accepted. No
credential, signature, model text, or raw response was logged or saved in the
receipt.

The explicitly authorized direct connection scope allowed exactly two requests,
`max_tokens:128` each, with a 60-second timeout per request and no automatic
retry. An initial credential-selector mismatch stopped before any request; the
corrected run consumed the two authorized requests. The example reads an
owner-managed JSON file with root fields `kind: api_key` and `secret`; no secret
is accepted on the command line or copied into the repository.

This qualifies the native streaming Chat signature/codec/replay seam using
`1206a5e`'s implementation. It does not qualify System's supervised invocation,
strict provider budgets, the persistent session Store/database recovery path,
Horde execution, or an assembled application. The test neither invokes nor
weakens those admission boundaries. The opt-in example must run only under its
own valid connection-test authorization and budget; it is not a scheduled job.

## Credential-bearing HTTP redirect audit

The release-candidate audit at `8f28ada4f60dfe513781224db39dc648b23fa695`
found the existing Anthropic client also followed redirects while carrying
`x-api-key` and private conversation bodies. A synthetic cross-origin 307
regression reproduced forwarding both the API key and prompt. Compatible Chat
with a custom Azure-style `api-key` header and the Responses input-count endpoint
also reproduced forwarding a private request. No real credentials or provider
calls were used.

A separate pooled `http::credential_client()` now refuses all redirects and
retains the existing user agent and connect timeout. Anthropic, Chat,
Responses, exact input counting, ChatGPT/Codex, gateway evaluation, and keyed
model catalogs use this client. There is no native Azure adapter here; arbitrary
custom API-key headers on compatible model routes receive the same protection.
Google/Vertex and auth JSON/broker/provider-discovery clients already refuse
redirects. The remaining shared `http::client()` uses are unkeyed catalog
requests and the public gateway listing. The unauthenticated client and media
fetch clients are unchanged. Other crates reference this module's user-agent
constant but do not use its shared client for additional credential requests.

The redirect fixtures pass with zero foreign-origin requests and HTTP 307
reported to the caller. First-hop Bearer/custom headers remain intact. All 12
native development-broker tests pass, including current-host credentials,
team switching, token refresh, and exactly one retry after a 401. The patch does
not alter the authentication source, retry decision, provider budgets, or
terminal usage receipts. It is security hardening discovered during this audit,
not a disposition for an unreviewed upstream PR.


## Anthropic caller, computer-toolset, and search history batch

This batch reviews the complete source and regression diffs of
[AI #21623](https://github.com/vercel/ai/pull/21623)
(`8373a22603caa4b5e71df0540d1c86f7c231a188`),
[#21875](https://github.com/vercel/ai/pull/21875)
(`c35458eac5b6178c65fbaed89a2f7557c565476c`),
[#22438](https://github.com/vercel/ai/pull/22438)
(`c91c8576372e80757ed90bb4c3329c4061c4d937`), and
[#22440](https://github.com/vercel/ai/pull/22440)
(`1ccc7fb8c38ccd76fc7c0a24a3a2e98d6db8a352`). The native adaptation
extracts Anthropic history and SSE conversion into focused modules.

For #21623, historical programmatic caller references are removed only when
no emitted code-execution source exists and a later actual user turn has
started. Active-turn and direct callers remain intact. Normalization operates
on converted request copies, preserves cached blocks, resolves custom tool
names against emitted wire blocks, and emits one warning per affected call.
Both upstream code-execution versions have native regressions.

For #21875, malformed computer-toolset calls retain their input and matching
error result; absent actions use the toolset name, and primitive inputs are
wrapped as `rawInvalidInput`. Native computer configuration validates member
names and boolean flags. Streamed members map back to the configured native
tool name and action, including upstream's input action precedence.

For #22438, regex and BM25 tool-search errors retain their error code across
stream collection and subsequent request replay. Both serialized string
`error-json` and persisted object results are supported; absent error codes
use upstream's `unavailable` fallback. Custom tool aliases map to provider wire
names. #22440's `none` behavior was already present: its regression confirms
that native requests retain client and server definitions for replay while
sending `tool_choice: none`, for both tested model families.

The 11 focused regressions pass, as do the two model redirect regressions after
restoring this batch onto the hardened credential transport. All new behavior
was exercised RED before implementation; the existing `none` case was GREEN
from the start. Before the security split, the nine compaction, three effort,
eight reasoning, and three safeguard tests and model all-target clippy passed.
The parent integration must run its required checks on its assembled head.

These are behavior-level receipts for the four source fixes, not a claim of
complete Anthropic provider parity. Native batch/nonstream response paths,
prepopulated `message_start.content`, complete result metadata, additional
provider tools, fallback custom boundaries, initial-usage observation, and
referenced file results remain separate unfinished work. The full-PR ledger
must retain any such unmet source paths rather than infer parity from these
test names.


## Anthropic custom fallback and initial-usage observations

The complete pinned source diffs for #21736
(`a587f554f79c46f45e405b9d62ded0a18413b0f5`), #22007
(`686cca923dcb037eb2d7ef6a6ba03e3172bdd3d0`), and #21979
(`b5dfea15a5f63079ed86f05591fd9be6e6f30004`) establish distinct custom kinds:
`anthropic.fallback` is an ordered signed-history boundary;
`anthropic.message_start` is an observational raw initial-usage snapshot.
The #21979 PR description suggested an opt-in, but its actual merged source,
tests, and frozen implementation emit the observation unconditionally. Adam
follows that actual behavior; there is no invented opt-in flag.

The additive stream/generated/protocol Custom variants preserve unknown kinds
and metadata in serialized history. Anthropic emits only recognized, validated
fallback fields; unknown kinds and initial-usage observations are omitted from
provider replay. Malformed recognized fallback history returns Config rather
than silently corrupting signed reasoning, an explicit native adaptation of
upstream's warning/omission behavior. No custom metadata can inject tool or
authorization fields. Other model adapters omit custom kinds explicitly or
through their existing unsupported-content projection.

A two-POST synthetic journey collects signed primary reasoning, a fallback,
and signed rescue reasoning, serializes and reloads the history, and compares
the exact second request ordering. Replay selects
`server-side-fallback-2026-06-01` without requiring a new fallback chain and
never attaches cache control to a boundary, including a trailing message-level
cache marker. Initial usage retains raw unknown/nested fields without becoming
a terminal receipt, altering final accounting, or being resent to Anthropic.
The custom regression tests first failed on dropped boundary/initial usage;
they now pass. Existing tests select their intended text/tool parts around the
new unconditional observation, while preserving their original assertions.

This model-side batch passes the 39 focused Anthropic/custom cases, all 220
model library tests, and model all-target clippy. Harness projection and its
durable encounter-order regression are owned by the runtime lane and must land
with these enums before integration. Dedicated nonstream and batch response
conversion, prepopulated message-start content, live server fallback, database
recovery, and consumer qualification remain unfinished. Old histories retain
their encoding; binaries predating the additive Custom variant cannot read
new custom records, which constrains rollback after such records are persisted.


## Anthropic provider-referenced tool files

[AI #23335](https://github.com/vercel/ai/pull/23335), exact source
`e254e96c12faffcaa9348e59fb5b8d208ad74960`, was reviewed in full, including
the provider converter, document regression, and Files API beta requirement.
Native protocol content adds `File { data: FileData, media_type, filename }`
while retaining all existing `text`, `media`, and `file-data` encodings. The
additive authored `ToolModelOutputPart::ReferenceFile` and `reference_file`
builder serialize to upstream `type:file`/`data.type:reference`; existing Rust
`File { data: Base64FileData }` fields and inline helper wire remain unchanged.
The normalizer validates nonempty string references or nonempty provider maps
of nonempty string IDs, preserves filename/media type, and retains its rejection
of raw bytes and unsupported authored URL/text tags. IDs are never included in
validation errors.

Anthropic resolves its own file ID from the reference string/map, emits image
or document according to media type, and merges `files-api-2025-04-14` whenever
a tool-result file reference is emitted. Missing/wrong-provider IDs fail before
HTTP. Referenced documents and images produce no unsupported-content warning.
Modern Google projects its own provider reference; Vertex provider references
and legacy Google tagged results fail explicitly. Chat and Responses explicitly
reject the new tagged tool-file surface pending native support, rather than
silently replacing it with success text. Provider-executed Anthropic tagged-file
results likewise fail explicitly pending their separate metadata/output path.
No local adapter fetches a reference or treats it as a credential.

File compaction projects attachment identity without exposing provider IDs or
inline payloads to the compaction prompt; the original durable result is retained.
System's existing strict-budget content guard accepts only Text parts, so this
new variant remains rejected there. New file records require a reader supporting
the additive protocol variant; rollback to an older binary cannot deserialize
them. The local model, normalizer, serde, and compaction fixtures do not qualify
file upload/lifecycle, live Anthropic Files API, databases, or assembled consumers;
those remain explicit whole-PR/consumer qualification work.


## Chat streaming tool identity

The native Chat transport now correlates streamed tool calls using the frozen
shared-tracker behavior from AI #18445
(`e3605f637ac1725466adaebeacd88844747630c1`), its V6 branch port #21574
(`29dc427b16bbf1339d92ef5817fe8c9260f384ef`), and follow-up #22149
(`5094ebda22dfc4f82b2eb5e53ab4cd869e71c0ae`). Complete source diffs and tracker,
argument-state, OpenAI, and compatible-provider regression changes were read.
The frozen helper was compared with the V6 patch so later empty-opening and
unlabeled-continuation behavior is included once rather than duplicated.

`chat_tool_tracker.rs` combines wire ID aliases, index sets, exact nonblank
names, structural argument completeness, and fresh-start evidence. Reused
labels cannot overwrite an already issued call ID. Missing/repeated IDs receive
usable unique native IDs; a bounded suffix search also handles generator
collisions. Fully indexed calls sort by their initial index; mixed streams keep
insertion order. Ambiguous deltas are omitted as upstream specifies, while a
sole incomplete candidate receives an unlabeled continuation. Compatible routes
buffer indexed argument/signature fragments until a name arrives; missing names
at stream completion fail explicitly. Native direct Chat validates new call
types when supplied, while compatible routes retain their extension behavior.

Incremental structural tracking handles nested arrays/objects, quotes and
escapes across fragments; scalars and parsable prefixes never trigger early
execution. Complete calls finalize only at stream end. Existing opaque
`extra_content` preservation also survives initial buffered fragments and later
argument chunks without weakening the private credential transport.

All eight source-derived scenario functions first failed against native index-
only aggregation (merged inputs, duplicated names, lost IDs, and arbitrary
continuation attribution), then passed. Their matrices cover absent/blank/
changed/repeated IDs and names, complete and partial starts, empty openings,
reused/missing indices, ambiguity, ordering and buffered names. Five helper
regressions cover structural boundaries, deterministic ID collisions, type
validation, no early/double completion, and buffered progress/metadata. The two
existing opaque-signature tests also pass; model all-target Clippy is clean.
These are local stream/codec regressions, not live gateway or durable database
qualification. Dedicated Groq, DeepSeek, Alibaba, Mistral, and Moonshot provider
surfaces affected through upstream's shared utility still need whole-provider
review and implementation; their absence is not an inapplicable disposition.


## Chat JSON audio transcript fallback

AI #21338 (`6d1f88113f9d5805aaa46343cfa7df5499e8a9ea`) was reviewed in full:
the response schema adds nullable `audio.transcript`, and its nonstream
converter uses that transcript only when regular message content is absent or
empty, retaining coexisting tool calls. Its regression sends a complete JSON
response rather than SSE. Adam previously had no JSON Chat generation path;
that absence is implementation work, not a reason to exclude this behavior.

Native `OpenAiChatModel::generate_nonstream(request)` now executes and validates
that actual JSON endpoint. `LanguageModel::generate` also selects it when the
adapter's provider options explicitly contain `stream:false`. Ordinary native
generation retains Adam's existing stream-collection architecture; explicit
`stream()` always requests SSE. JSON generation removes stream-only options,
retains model parameters/tool definitions/authentication, and shares the same
no-redirect, per-request credential and one-401-refresh transport as streaming.
The retained response is bounded to 64 MiB (including any encoded audio), and
body reading observes cancellation. It preserves exact opaque tool extensions,
regular nonempty text wins over a transcript, and malformed choices/message/
transcript/tool fields fail explicitly instead of producing silent empty text.
Audio bytes are not advertised as a generated-media capability.

Both source-derived JSON regression functions first failed: valid transcripts
were lost and malformed JSON completion shapes silently succeeded. They now
pass across null/empty/regular content, coexisting tool calls/signatures, and
actual outgoing JSON request options. An additional explicit-entry regression
checks cross-origin redirects reach no foreign server and preflight cancellation
makes no extra request. The 12 development-broker regressions still pass after
sharing the transport helper; the identity, opaque-metadata, and redirect suites
also passed. Model all-target Clippy is clean. No real audio provider call or
strict input/output budget capability was added or qualified. The provider's
broader speech, generated-media, realtime and consumer journeys remain open.


## Responses hosted web-search status and stateless context

AI #22330 (`fb933f9b189bffbeb26ae831e8bf70d6f7c0bc08`) and #22346
(`6aedb07c54c2af2ce6b7b50825f3d1be0e98c12c`) were reviewed in full, including
stream/nonstream/batch status regressions and search/preview/page-action prompt
replay cases. The pinned web-search output/argument schemas, mapping helper,
and provider tool preparation were also read to establish native dependencies.

Responses now emits a provider-executed empty-input search call and its actual
result. Failed and incomplete statuses become error results containing their
status, regardless of action presence; completed results retain mapped search,
openPage, or findInPage actions and validated URL/API sources. Configured custom
names survive both Responses and Codex parsing. A completed item without its
added frame still fences retry classification, preventing later failure from
being treated as a retryable before-output error after a search result was emitted.

Stateless prompt conversion reconstructs validated completed web_search_call
items from native JSON search results at their original history positions,
including sources and page-action wire spellings. Stored mode uses the provider
item ID (or call ID) as an item_reference. Invalid/missing actions and error
outputs are warned and omitted instead of being replayed as a successful search.
Unknown output fields cannot inject protocol items. A two-POST native model
fixture collects a real search result, serializes/reloads the message history,
and inspects the next actual request's restored context. It does not claim a
database or full session-runtime recovery journey.

The native provider definitions validate/map search options and strip unknown
fields; the previously accepted native snake_case spellings remain compatible
alongside source camelCase spellings, with conflicting values rejected. The
provider's tool type cannot be overwritten through arbitrary arguments. The
existing strict-budget validator continues to reject hosted search definitions,
reconstructed search calls, and opaque stored references, verified by a dedicated
regression. No budget capability or provider-execution authorization is expanded.

All seven focused regressions pass. The initial three source regressions,
option-mapping/compatibility cases and standalone-done retry fence were each
observed RED before implementation. Existing history/reasoning/error suites
(3/6/4 tests), the strict-budget guard, eleven Codex model transport cases, and
model all-target Clippy pass. The following batch adds dedicated JSON Responses;
whole-PR #22330 coverage remains partial until batch result conversion is implemented
and qualified; absent APIs are not excluded. Full source events, every hosted
tool/control, removed custom-tool mappings, live provider searches, assembled
consumers and immutable publication remain separate pending work.

### Native JSON Responses continuation

The same immutable #22330 source's `doGenerate`, full response schema and shared
web-search mapper were read to implement `OpenAiResponsesModel::generate_nonstream`.
An explicit `openai.stream:false` also selects JSON generation; ordinary generation
continues collecting SSE, and explicit `stream()` always requests SSE. This follows
Adam's established generation architecture while exposing the upstream JSON behavior.
The existing credential transport is shared unchanged, including redirect refusal,
per-request credentials and at most one refresh after a 401. Chat and Responses now
share the bounded, cancellable 64 MiB JSON body reader.

Failed/incomplete search results retain `is_error` and `{status}` in JSON generation
for both custom search variants, with and without actions. Following assistant text
survives. The native projection also preserves ordered reasoning summaries (including
an empty encrypted block), function calls and item/phase/caller metadata. Validated
URL/file/container/path annotations remain text provider metadata; requested logprobs,
response identity, service tier and reasoning context remain response metadata. The
shared actual-terminal usage validator still withholds its verification marker from
malformed accounting; these observations cannot manufacture budget credit. No new
strict-budget capability is advertised.

The initial three `upstream_responses_json.rs` regression functions were RED: the old
SSE-only path silently returned empty success for JSON, losing search/text/reasoning
and accepting malformed/missing output. All seven functions now pass, covering the
12-case search matrix, ordered metadata, malformed/error bodies, empty signed reasoning,
all annotation forms, incomplete finishes, invalid usage, refused cross-origin redirects,
preflight cancellation and forced streaming. The seven search, three Chat audio,
12 credential-broker and two redirect regressions still pass; model all-target Clippy
is clean. Independent runtime-lane source review of the coherent JSON/search batch
is clear after the two additional receipt/cancellation regressions below.

Peer review identified explicit nonterminal JSON statuses being treated as completion
and an already-cancelled read competing with ready EOF. Both were reproduced RED.
Explicit queued/in-progress/cancelled/unknown/null/malformed statuses now fail before
projection. Completed/incomplete states are validated against incomplete details, and
an explicit incomplete state never becomes a completed finish when details are absent.
Legacy status-less JSON remains supported because the pinned source schema permits it.
The shared JSON reader checks cancellation before/after reading and gives cancellation
priority when both futures are ready; Responses additionally checks after reading and
before its final projection, including empty output. The seven JSON functions and
the 32-iteration ready-EOF reader unit regression pass, along with all preceding
focused search/audio checks and all-target model Clippy. The peer inspected the final
fix commit and reported no remaining blocker in the reviewed scope.

Unknown hosted output types and undeclared parallel wrappers fail explicitly until
their native projections are implemented. Batch API conversion, full emitted URL/document
source events, other hosted tools, parallel-wrapper expansion, live provider execution,
database/assembled consumer qualification and immutable publication remain pending.

### Search release-branch reconciliation

The complete code/test/schema/changeset diffs for AI #22454
(`ce4202b9aacb860dc47619bc87304537451059b5`, v6) and #22475
(`b399a1d566cf3202c3390877a3d10158d3d5f64c`, v5) were reviewed separately.
Their stateless page-action/source reconstruction, stored provider-item IDs,
non-JSON warning/omission and configured search-name behavior share the existing
native implementation. The v5 backport's explicit custom-name plumbing is handled
by Adam's provider-tool resolver rather than a separate branch implementation.

That review also exposed a native prerequisite: retrieved search sources were not
automatically requested. `include_sources` now merges
`web_search_call.action.sources` into authored includes for either configured
search variant without duplicates, and rejects non-array/non-string options before
sending. Its regression was RED before implementation. A separate actual two-POST
JSON fixture serializes/reloads generated results and verifies restored custom-name
search context for both variants. All nine focused search and seven JSON regressions
plus model all-target Clippy pass. Independent runtime-lane source review is clear
for both the narrow include/replay follow-on and the preceding search/JSON batch.

Both backport ledger receipts remain partial/pending, with no release identity.
Dedicated Azure provider-option namespaces, live provider and assembled consumer
qualification are still unfinished portable work, rather than exclusions.

### Chat release-branch reconciliation and Moonshot positional calls

The complete diffs for AI #21377 (`a3e970be92754423e4386e0319bc2c8a90591015`)
and #21378 (`1c05ff4fa09661743bec22640d8381db7dfecb5c`) were compared against
the original #21338 port. Both transcript schema/converter regressions share the
native JSON Chat implementation and actual HTTP audio/tool fixture. The v5 PR also
synchronizes stream-abort tests with observed text/tool output; that portable native
observation-before-abort journey remains pending rather than being inferred from the
audio test or excluded as package mechanics.

AI #21618 (`14810cbb3fac410597594c0f7c409c7530a26df5`) was reviewed in full,
including both adapters, tracker/structural parser, all helper tests and snapshot
ordering changes. The shared tracker port already covers repeated/missing IDs,
reused indices, unique generated IDs, structural completion and finalization at stream
end. The v5 compatible adapter additionally supplies array positions for missing/null
indices. Frozen main's generic adapter deliberately does not, while its dedicated
Moonshot adapter still supplies positions (`moonshotai-chat-language-model.ts`, lines
741–749 at the frozen cutoff).

Adam's `moonshotai.chat` path now retains that provider-specific behavior. The actual
HTTP regression was RED with lost arguments, then passed for both missing and null
indices after positional correlation. Direct OpenAI and generic compatible negative
controls retain their existing ambiguity handling. All nine identity, two opaque-tool
metadata, three Chat audio tests and model all-target Clippy pass. The narrow Moonshot
implementation is independently MCP-peer source-reviewed. It does not advertise a full native
Moonshot provider: the broader API/options/media/hosted-tool vocabulary and live
consumer qualification remain unfinished. The v5 generic positional policy also
remains separately unqualified; it is not silently applied to modern generic streams.

### Existing native Responses backport behavior

Full immutable diffs for #21354 (`0f8e4fed74b5274aaa81b87a7f056ef98baf4075`),
#21913 (`d131a3bb06cf44c33c6826e57c59e71a9a33d12a`), #23127
(`347b939171ad656150416dcecbf488d6f3f51c30`) and #23129
(`c883c476963d56218ee177ffe52c31bd1c2311d4`) were reconciled independently,
including examples and branch-specific text/function-call ID rules. No new provider
mutation was needed: incomplete function-call items preserve raw partial arguments,
report invalid JSON and finish with length; singleton recursive `allOf` wrappers
are rewritten on provider copies while local schemas/defaults remain intact.

Adam replays assistant text and client calls inline without stored item IDs, including
when reasoning has been pruned. That native adaptation avoids both message and function
orphan-reference failures across store modes; the stored-ID payload optimization remains
separate work. A new six-case matrix explicitly verifies the v5 function-call difference
and text together for GPT-5.1/5.5/6-Sol with storage enabled/disabled. It was GREEN on
existing native code; no RED or new implementation is claimed. All four history and
seven schema regression functions plus model all-target Clippy pass. Live equivalent
examples, recovered runtime/database journeys, assembled consumers and verified release
qualification remain pending in each backport receipt.

### Moonshot future structured output

Full diffs for #22497 (`c3b03a229919649bdbca4940dcb02f876046cf26`), #22523
(`a8b07a4a37a6d7db1ec21adea8080adb7b759b83`) and #22525
(`655c6397cce0b22dfb070155fdfebad5d0784f07`) were reviewed separately, along
with frozen model/options/tool preparation and the complete MFJS normalizer/tests.
`c248900730504050198dc877b44ea1df5c2989cd` adapts the native `moonshotai.chat`
path: arbitrary future model IDs retain schema output, strict validation defaults
to true (or a validated explicit boolean), and schema-free JSON stays object mode.
The source-only `strictJsonSchema` option is consumed rather than leaked to the wire.

The MFJS dependency adapts provider copies of output/tool schemas, preserving
positional tuple order/min/max bounds, moving sibling types into untyped anyOf
branches, and recursively traversing only the source's schema-valued keyword
positions. Output schemas drop top-level `$schema`; original local schemas,
instance defaults and unrelated compatible-provider behavior remain intact.
Invalid roots/options fail before I/O, and native recursion is bounded. This
does not change credential transport, wire identifiers or strict-budget support.

All three source-derived scenario functions were observed RED (wrong strict
default, unnormalized tuples and accepted invalid roots). They pass, including
nine actual HTTP future-ID/strict combinations. Nine identity, two opaque-tool
metadata, three Chat audio functions and model all-target Clippy also pass.
The bounded batch is independently MCP-peer source-reviewed; its integration SHA
awaits integration; full Moonshot reasoning/options/media/provider foundations, live
execution and consumer/publication qualification remain separately unfinished.

### Anthropic internal JSON response tool

The complete immutable [#23332 diff](https://github.com/vercel/ai/commit/40a4ce1c661c82db41e4d27abb7fd13e587a3e24)
changes the forced-tool rejection condition to include effective manual thinking.
Its regressions also require the internal JSON response tool to yield text and a
stop finish reason. Request-body parity alone previously missed that result path.
Future source-only commit `441fb2e60e1179562fd7e248e3590b36ac51f4c6` makes
the request-aware native parser emit text for the internal tool, ignore explanatory
ordinary text, preserve progressive JSON deltas and truncation, and retain terminal
usage. Seeded complete and empty objects are supported without generating a tool
execution. Ordinary user tools named `json` and the context-free raw parser retain
their existing tool-call semantics.

`upstream_anthropic_json_tool.rs` contains six actual HTTP scenario functions.
The initial general-generation and streaming scenarios were semantic RED before
implementation: explanatory prose was returned instead of JSON, and JSON arrived
as executable tool parts. Both are now GREEN. The additional source matrix checks
required/named choice through raw/typed manual thinking, disabled/adaptive controls,
and Haiku 5.5 manual-to-adaptive normalization. Native output-format mode retains
ordinary text; invalid mode options fail before I/O and malformed tool data errors
without executable output. The existing evaluator accepts projected JSON text.
All six scenarios, 41 existing Anthropic regressions, five evaluator unit tests and
model all-target Clippy pass in the owned cache.

Independent MCP-lane source review clears the projection and exact forced-choice
matrix. The source-complete adapted receipt retains `release:null`; integration and
publication remain pending. Native generation collects the SSE adapter, an explicit
architecture adaptation of upstream generate/stream rather than a second parser.
Broader preexisting auto/native structured-output model defaults remain separately
unimplemented provider foundation; they are outside this narrow forced-choice
change. No live model, database, assembled consumer or publication is qualified by
these fixtures.

### Initial usage source-scope reconciliation

Full reread of [#21979](https://github.com/vercel/ai/commit/b5dfea15a5f63079ed86f05591fd9be6e6f30004)
confirms that its only provider insertion is the unconditional initial-usage Custom
part. Processing pre-populated `message_start.content` is unchanged context outside
this diff; it remains separate provider work. The existing native snapshot and
coherent harness projection are already integrated in
`4744cae8e1a94b7d096ab18d97a45d84fe68db6b`. The source-specific supplemental
regression `885f578d3e475833565e114fa7b783be6257d78a` tests initial output tokens
present as two, present as zero, and absent. Actual HTTP generation preserves the
exact initial raw id/model/usage after terminal input/output/cache counters change;
serialized results retain the snapshot, and Custom never yields verified terminal
usage. All four Custom scenarios and model all-target Clippy pass. MCP peer source
review clears the supplemental matrix and changed-source scope, in addition to the
earlier coherent Custom review. Source disposition is implemented and complete,
with `release:null` and the future regression integration prerequisite explicit.

### DeepSeek current and future reasoning protocol

The complete immutable code/tests/changeset diffs for
[#22493](https://github.com/vercel/ai/commit/7b33cb0987a225b8996cdd562781da73a2fcb478),
[#22517](https://github.com/vercel/ai/commit/fd1b82b5fa547dab03525458a4657c0572e155d4)
and [#22519](https://github.com/vercel/ai/commit/e2e6cc67dc7ce38f620825c9b0aa77745726e2c1)
were reviewed separately. All three replace an allowlist with known legacy
exceptions. Unknown model IDs inherit the current reasoning protocol; known
chat/reasoner aliases and pre-V4 versions retain their earlier turn handling.
The same helper affects thinking-default sampling. Azure uses the message
conversion but explicitly disables thinking configuration.

Future source-only commit `7e94d17ce7539287c19af67fda2c1b93f5c2efb9` adds
`DeepSeekModel`, direct `DEEPSEEK_API_KEY` resolution, and an explicit-base Azure
API-key constructor/resolver retaining `azure.deepseek` and the `azure` options
namespace. Existing generic Azure/OpenAI identities are unchanged. The shared
Chat converter preserves concatenated reasoning and backfills required empty
fields only for the dedicated identities. Legacy history strips reasoning before
the latest user turn while retaining active tool-continuation reasoning. No
authored history is mutated. Azure sends `api-key`; direct DeepSeek sends bearer
auth. Both retain shared credential lookup/retry and deny redirects.

`upstream_deepseek_reasoning.rs` contains seven scenario functions: 34 direct/Azure
model-ID cases, thinking/sampling overrides and Azure suppression, mapped portable
effort and invalid options, native constructor/resolver/API/header separation,
a generic negative control, actual two-POST serialized generated-reasoning recovery,
and synthetic foreign-origin redirects receiving zero requests. Initial missing
reasoning, unremoved sampling and missing direct resolution were observed semantic
REDs before implementation. All seven are GREEN. Nine identity, two opaque-call,
three Chat audio, three Moonshot schema, two credential redirect and twelve broker
regressions plus six resolver unit tests and all-target model Clippy pass.

Independent MCP-lane source review clears the exact three diffs and affected native
request/history cases. All three source-complete implemented receipts retain
`release:null`; code integration and merge-SHA mapping remain pending. This is a
bounded foundation, with no strict-token-budget claim. Direct DeepSeek structured
JSON defaults, richer media/reference-file and message options, complete dedicated
usage/error metadata, beta prefixes/strict tools and model-auth login integration
remain unfinished. Azure resource/deployment URL discovery and Entra bearer auth
are unimplemented; its constructor requires an explicit Chat API root before
`/chat/completions`. Images from tools (#21177), Azure/legacy cache normalization
(#21811/#21812/#21815/#21817), and other ledger entries retain their own review/port
work. No live hypothetical-model, database, assembled-consumer or immutable-release
qualification follows from the local fixtures.

### Shared DeepSeek and Azure cache counters

The full diffs for [#21811](https://github.com/vercel/ai/commit/ea54a1078605ca3fb180e670dc8b97726d08d407),
[#21812](https://github.com/vercel/ai/commit/f6a20b42b71f721c3337cb03cb67fef75b7eb054),
[#21815](https://github.com/vercel/ai/commit/e2831de4afdb0faafa06625b4469f007abf3cadb)
and [#21817](https://github.com/vercel/ai/commit/8bcc957e63c94c68812f3c0830786c826f2786f9)
were reviewed, including code, schemas, tests and changesets (711 diff lines). The
main/v6 helper prefers native `prompt_cache_hit_tokens` and falls back to OpenAI's
`prompt_tokens_details.cached_tokens`. The first v5 backport temporarily activates
that fallback only through an Azure config flag; #21817 removes the flag and
restores shared direct/Azure behavior. Final native behavior follows that unified
policy rather than reintroducing the superseded activation switch.

Future source-only commit `fa8920cb73065afdee2239533b2648091d0c3a50`, depending
on `7e94d17ce7539287c19af67fda2c1b93f5c2efb9`, normalizes the chosen cache counter
for both identities and both native transports. Explicit zero wins; native
null/absence falls through. The v5 normalized cache observation is retained under
`deepseek` or `azure` metadata with no new protocol variants. ModelUsage preserves
its established output total, which includes the separately reported reasoning
subset. Generic Chat counter interpretation is unchanged.

Three new scenario functions cover 20 actual HTTP identity/transport/counter
combinations, a generic negative control, malformed/inconsistent cache counters,
and sticky invalidity across usage frames. Native60 previously lost to compatible80;
malformed native101 previously received the verified-usage marker. Both semantic
REDs are now GREEN. Invalid counters remain observable but never certify terminal
usage, consistent with native accounting and admission boundaries. The complete
HTTP JSON response and SSE terminal controls retain their existing receipt gates.
All three scenarios, seven DeepSeek foundation, sixteen cache-accounting, two
terminal-usage, two opaque-signature and three Chat audio regressions plus model
all-target Clippy pass.

Independent security-lane source review clears the coherent cache batch against all
four full source diffs. Three receipts are source-complete adapted and the temporary
#21815 activation is source-complete duplicate/superseded. All retain `release:null`;
integration and source-to-merge SHA mapping remain pending. Their source comparisons distinguish the intermediate v5
activation change from its later removal. Broader raw usage/error metadata and
provider/media/options foundations remain unfinished; no database, live-model,
assembled-consumer or immutable-publication qualification is inferred.

### Historical DeepSeek tool-image work deferred from this batch

The entire 379-line [#21177 diff](https://github.com/vercel/ai/commit/7bed0ef10a0ec27d9be7e2ade5ca1660ef7de456)
was reviewed, including its converter, API type, regression and changeset. Inline,
URL and own-provider referenced images in content tool results must become ordered
text/image_url/file_id parts. Non-image content must remain JSON text. The source
shares user-image MIME/URL validation and preserves per-file imageDetail.

At that frozen revision, tagged files were rejected by the generic Chat guard,
and legacy tool media became string output. File parts lacked the per-part
provider-options slot needed by the exact source regression. The integration
owner deferred shared protocol expansion from this historical batch; its pending
receipt recorded those dependencies. The later
[Multipart tool results](#multipart-tool-results-deepseek-and-compatible-chat)
section qualifies the implemented behavior and its explicit native adaptations.

### Frozen next integration handoff

Production is frozen through `5dce9b87af4d456a2f95a979d55292180418423f`. The
next-candidate integration owner starts from first-publication merge
`4744cae8e1a94b7d096ab18d97a45d84fe68db6b` and applies the 27 linear model-lane
commits after `c7e0f5f2ebfa3fc85a9622503477b678fef76786`, beginning with
`5c0fa4e31e18e9f13b90226b4791f88a0151caec`. Earlier model commits are already
in the first candidate and must not be reapplied as a whole branch diff. This
documentation-only final reconciliation follows separately.

Runtime peer source review covers Chat tracker/JSON audio, hosted search/JSON
Responses and terminal/cancellation corrections, and automatic source includes.
MCP peer source review covers Anthropic JSON/forced-choice and initial-usage
snapshots; MCP and security peers independently clear DeepSeek reasoning
foundation, and security peer clears cache normalization. Peer reviewers performed
read-only source review; all reported test runs belong to this model worktree.
MCP peer exact source review also clears both Moonshot follow-ons
(`9a46b59e66acae4420a4e544ca0f8602eeca848a` and
`c248900730504050198dc877b44ea1df5c2989cd`), including the positional loop and
main/v6/v5 schema diffs/MFJS dependency. Their receipts remain partial for the
separately unfinished provider foundations, rather than peer review.

This source handoff is not next-candidate CI, publication or consumer qualification.
All release receipts stay null until the integration owner qualifies the assembled
head and records its immutable artifact identity. No further production mutations
are made in this lane while the integration owner assembles the candidate.

### Final read-only provider audit before next-candidate assembly

The following full pinned diffs were inspected, including changesets, runtime
code, tests, examples and documentation. This follow-on changes documentation
only. These receipts remain partial/pending, with no release qualification. New
read-only receipts have no implementation commit; the existing #21989 receipt
retains its earlier Google foundation attribution. The integration owner owns
next-candidate testing and the mapping from worker commits to merge commits.

#### Groq empty choices and browser search

[#21186](https://github.com/vercel/ai/commit/c0fd23be76fa8af8240a67b6da2cdf20f80541e3)
replaces an accidental exception for empty nonstreaming choices with a typed
invalid-response error. The native shared JSON Chat parser already rejects empty
choices with `ModelError::Parse`, and its actual HTTP malformed-choice regression
exists in `upstream_chat_audio.rs`. That fixture exercises OpenAI identity; an
exact Groq identity fixture and the dedicated Groq constructor/resolver remain
pending. The JSON transport prerequisite is worker commit
`935983eb404b5f3332f18b8ebcf5f3a0056fb0d6`, awaiting assembled-candidate
qualification. Shared parser behavior alone does not complete the Groq PR.

The complete diffs for [#22496](https://github.com/vercel/ai/commit/3569885e0f158126efb23bd5a79fd6d9339f9fc3),
[#22522](https://github.com/vercel/ai/commit/976a7d747ae06993d2a5beea496572570e4c0cf1)
and [#22524](https://github.com/vercel/ai/commit/a55a6d3e54516c448aa0b700d2c51830cbcee275)
replace the two-model browser allowlist with known unsupported-model exceptions.
Unknown IDs, including `openai/gpt-oss-240b`, `future/browser-model` and `new-model`,
must retain browser search alongside application tools and required choice. The
backports differ in their known Qwen identifier (`qwen/qwen3.6-27b` versus
`qwen/qwen3-32b`) and warning vocabulary. Native reconciliation must preserve both
known exceptions and the applicable warning behavior. Native generic Chat only
recognizes `openai.*` provider tools, so `groq.browser_search` is currently omitted.
Dedicated identity/key/API defaults, hosted-tool projection/results and exact
unknown/known-ID request matrices remain implementation dependencies. Missing
provider support is unfinished portable work.

#### Google and Groq structured output with tools

The entire 1,277-line [#21989 diff](https://github.com/vercel/ai/commit/59116e6952784647bcf50f493319b52fc9463417)
was inspected. Native Google already injects a collision-safe internal response
tool for forced-choice configurations and converts its arguments to text. Existing
foundation tests cover a user tool named `json`, generated `json_1` and removal of
native response formatting. These earlier implemented portions retain their code
receipt; the broader PR remains partial.

The exact source adds fallback for Groq JSON-with-schema plus function tools, and
for pre-Gemini-3 or forced-choice Gemini configurations. Gemini 3+ auto choice,
including future model IDs, keeps native structured output. Named choice is
retained, None permits only the internal tool, and Groq disables parallel calls.
Its shared converter suppresses explanation text, handles empty argument deltas
using complete input, preserves thought signatures/metadata and application tools,
and maps ToolCalls to Stop only when an internal response was emitted without a
local application call. Provider-executed calls do not count as local application
calls; truncation remains Length. Native Google currently emits ordinary text
parts alongside converted JSON arguments; the full suppression, finish-reason,
application-tool ordering, empty-input and metadata matrix remains unqualified.
Groq fallback is absent. A reusable request-scoped converter and native two-step
HTTP/harness regression are dependencies; the separate Anthropic conversion does
not establish this cross-provider parity.

#### GPT-6 Sol/Luna and GPT-6.1 Sol capability changes

The complete main/v5/v6 [#21305](https://github.com/vercel/ai/commit/618dc1148169a41644c1a82d8726c51ad9792a29),
[#21306](https://github.com/vercel/ai/commit/391ad4a4143c35d52a60c913f806f32832000950)
and [#21307](https://github.com/vercel/ai/commit/0b9d00b9d40edff5ea99140f3308a5b756dbf5e3)
diffs add Sol/Luna IDs and gateway variants, plus capability exceptions and actual
Chat/Responses request tests for raw `openai.reasoningEffort:"none"`. Native model
IDs are strings, and Responses has Sol/Luna normalization. Native Chat converts
typed reasoning but copies raw namespace options without normalizing this alias;
`reasoningEffort` can remain camelCase instead of `reasoning_effort`. Exact raw
option/request matrices for both APIs and branch identities remain pending.
Identifier acceptance alone does not implement the behavioral changes.

The complete [#21747](https://github.com/vercel/ai/commit/040033b608900c065c9f7ce02e3fc42eb2a71480),
[#21748](https://github.com/vercel/ai/commit/07e394b34d09bd1edff61531b9a19c1d5d7e16e9)
and [#21749](https://github.com/vercel/ai/commit/4972874a2c416f08a92440beedd8e57e92dda062)
diffs add GPT-6.1 Sol with developer-system mode, flex/priority processing,
configuration updates, async tool calling and low/medium/high/xhigh/max reasoning.
It does not support nonreasoning sampling parameters. Native free-form IDs and
major-version configuration-update gates cover only part of this contract.
Request-level unsupported None/Minimal effort is not dropped or warned merely
because update validation rejects it. Developer-role adaptation, flex/priority
option aliases and async function fields require source-derived request evidence
and any missing implementation. These model IDs remain pending as whole PRs.

#### xAI Grok 4.7 foundation dependencies

The complete [#21234](https://github.com/vercel/ai/commit/7cf7ceeb7a11d10b122fd57075b51a5ee557a1f1),
[#21235](https://github.com/vercel/ai/commit/1096a2742d41548bfef8295cdbd41669b06a7486)
and [#21236](https://github.com/vercel/ai/commit/d3e1726872b73980bb7430b2da133e5c74c812fc)
diffs add model/gateway identifiers and documentation/examples. Main documents a
Responses default; the release branches retain Chat defaults while adding the
relevant IDs. Native string IDs can represent `grok-4.7`, but there is no dedicated
xAI Responses-default factory or complete xAI resolver/server-tool foundation.
Generic Chat fallback does not establish these branch-specific contracts. The
provider foundation, identity/default-API fixtures and relevant examples' native
behavior remain pending; no missing adapter is classified inapplicable.

#### Standards-compliant User-Agent audit

The complete 3,141-line, 148-file [#21344 diff](https://github.com/vercel/ai/commit/c2511c1d65c1756ef70887de0c8baae4bcc77bf8)
was audited: 138 file blocks are exact SDK product-identifier replacements from
`ai-sdk/<package>` to `ai-sdk-<package>`; the remaining ten changeset/runtime/test
blocks were read in full. Runtime products use lowercased browser user-agent data,
remove the `runtime/` prefix, use a single slash for Node, retain `vercel-edge` and
omit an unknown runtime product. Source tests also preserve header/auth forwarding.

Adam's established native identifier is `eve/<version>` and remains unchanged.
The shared public and redirect-disabled credential clients, Google client and auth
JSON client use that single-slash product. `append_user_agent_product` preserves
existing products and appends idempotently. No native multi-slash AI SDK product or
unknown-runtime product was found in these constructors. This is a candidate
native adaptation, held partial pending an exact native HTTP/independent peer
fixture and audit of the separately missing provider/client-app adapters. Existing
helper unit tests are evidence of its contract, not a new run in this read-only
follow-on. No source, build, cache or live-provider action accompanies this audit.

### Isolated Groq follow-on after the 0.1.16 candidate freeze

This batch starts from exact candidate
`0fabccd55d458bf09547b5bc7ddd0f83156540fa` on a separate branch. It does not
change that candidate or its publication receipts. The full immutable
[#21186](https://github.com/vercel/ai/commit/c0fd23be76fa8af8240a67b6da2cdf20f80541e3)
and [#21989](https://github.com/vercel/ai/commit/59116e6952784647bcf50f493319b52fc9463417)
diffs were inspected again before porting their actual Groq regression scenarios.
The latter's pinned Groq constructor, request options, tool preparation, usage
handling and shared response-tool converter were also read for dependencies.

`GroqModel` introduces native `groq.chat` identity with the source default
`https://api.groq.com/openai/v1`. Direct resolution reads `GROQ_API_KEY`, preserves
an explicit `api_key_env` selection, rejects incompatible APIs, and retains gateway
precedence for gateway-routed IDs. It reuses the existing redirect-disabled Chat
credential transport and bounded JSON reader. The only shared Chat edits expose
two existing helpers within the provider module; existing provider semantics stay
unchanged. Strict budget capability remains false.

#21186 concerns a nonstreaming response with no choices. Native JSON generation
now returns `ModelError::Parse` with provider `groq.chat` and the exact source error
message. This is a native typed-error adaptation, with no raw-response transcript
added to the shared error vocabulary. A streamed empty choices array remains
valid for Groq's `x_groq.usage` frames. The common parser validates those nested
counters and certifies them only after an actual terminal receipt; malformed
counters and an absent terminal marker remain unverified.

The Groq portion of #21989 injects a request-scoped, collision-safe internal JSON
function only when JSON schema output and application functions coexist. It
removes native output formatting, forces parallel calls off, preserves named
choice, maps None to the response function alone, and otherwise requires a tool.
Without application functions, native JSON formatting remains available. Plain
caller functions named `json` remain ordinary executable functions. Unknown raw
provider options cannot replace the authored model, messages, tools or counters.

The Groq-local converter suppresses conversational text, emits internal function
arguments as text, retains metadata at text completion, and passes through
application calls, reasoning and errors. Empty argument-delta sequences use the
complete input. A response-only ToolCalls finish becomes Stop; application calls
before or after it retain ToolCalls, and truncation retains Length. Cancellation
also fences already queued projected parts. The converter does not authorize or
execute tools and does not create usage receipts.

Six original semantic REDs exposed explanation text, unstripped internal tools,
missing request injection, wrong strict-schema default, and the unadapted empty
choice error. All are now GREEN. Ten actual HTTP scenario functions cover the
upstream choices/models/transport matrix, collisions, mixed calls, partial
fragments/empty objects, native output controls, exact identity/credential
selection, redirects, cancellation, option validation and receipt boundaries. A
two-request application-tool then JSON-output journey runs separately over JSON
and SSE, serializing/reloading native model history before the second POST and
checking opaque call metadata replay. This is a native model journey; it does not
claim a durable harness/database or live Groq canary.

Two converter unit scenarios cover complete-input fallback, metadata,
provider-executed versus application calls, error/reasoning pass-through and
queued cancellation. Existing two opaque-history, three JSON audio, seven
DeepSeek foundation, six resolver and two shared Chat unit regressions also pass. Model all-target
Clippy passes with warnings denied. Tests use only synthetic local HTTP servers
and a new private scoped target; the integration owner's cache remains untouched.

#21989 stays partial for its unfinished Google and cross-provider facets. This
batch does not implement Groq browser search, transcription, complete message/media
conversion, richer raw/error metadata, strict tool options, or the remaining
provider catalog. Unsupported provider tools produce explicit warnings rather
than being silently accepted. No live-provider, System consumer, immutable-release
or full workspace qualification follows from this isolated batch.

Independent MCP-lane source/security review clears this bounded Groq slice against
the exact pinned sources. The reviewer read source and fixtures without running
builds or writing caches. Source code commit
`64e9215b753eaf996739ebc3167b82ce7f7a7fe5` awaits integration and immutable
publication qualification. The new `models-followup.json` overlay records #21186
as source-complete adapted and #21989 as partial/pending, both with `release:null`.

### Google and common JSON-tool follow-on for #21989

This isolated batch starts at `f97366309a9b02593b5b2d0b4f7502739a0bcf33`,
which includes the earlier Groq follow-on. The complete immutable ten-file
[#21989 diff](https://github.com/vercel/ai/commit/59116e6952784647bcf50f493319b52fc9463417)
was reviewed, including both provider implementations/regressions, the shared
converter and its tests/export, the two examples and the changeset. It changes no
published release or existing complete receipt.

Google's prior direct conversion merged explanation text with JSON and replaced
provider response-call IDs with generated text IDs. Both the provider and actual
harness regressions reproduced the text leak before implementation. The native
Google parser now emits its normal function-call stream, and the common converter
performs the response-tool conversion exactly once. The former Groq converter,
including its tests, moves byte-for-byte apart from its module comment into
`json_response_tool.rs`; `groq_json.rs` remains a compatibility/evidence shim.
Native provider modules link this shared primitive directly, adapting the source
provider-utils barrel registration to Rust module composition.

The request condition now matches the source Gemini-name boundary: only a model
segment starting with `gemini-` participates. Pre-Gemini-3 falls back with function
tools; modern/future models keep native JSON under automatic choice and use the
response tool for required or named choice. Collision handling, None/name choice,
native JSON without functions and ordinary caller functions named `json` retain
their distinct contracts. Custom non-Gemini IDs do not acquire this fallback.

A dedicated bounded JSON GenerateContent route now complements the existing SSE
route. `generate_nonstream` selects it explicitly; namespace `stream:false` also
selects it for native generation. Ordinary generation continues collecting SSE.
Both routes use the same redirect-disabled credential client, Google API-key or
Vertex bearer selection, request cancellation, validated usage parser and common
response-tool converter. JSON reads reuse the bounded/cancellable native reader.
The existing exact-input/all-output budget capability stays false.

The common converter suppresses explanation text, preserves internal response-call
IDs as text IDs and retains the signature/opaque metadata on completed native text.
Native ToolInputStart has no metadata field, so completion metadata is the durable
boundary; no shared protocol shape changes are introduced. String, object, empty
and array inputs preserve their JSON representation. Application calls before or
after the response remain executable calls and retain ToolCalls; hosted calls do
not force that finish reason. Length, reasoning, provider errors, terminal usage
metadata and cancellation retain their existing controls. No synthetic internal
call reaches harness tool execution.

Five provider scenario functions and a real two-request harness journey were
semantic REDs before the fix. Eight Google HTTP scenario functions now pass,
covering 50 model/choice/transport combinations, collision/order/truncation,
empty input/IDs/signatures, plain-tool/native-output controls, string/array/hosted
calls, error/reasoning pass-through and JSON redirect/cancellation/receipt fences.
The new JSON route is exercised over actual HTTP rather than a constructed stream.
All 29 previous Google regressions and all ten Groq HTTP scenarios also pass.

Both added upstream example behaviors run through the public native harness:
a caller-owned model wrapper supplies array output and per-step choice, while
`run_model_step` receives actual provider wire data, executes the application tool
exactly once, serializes/restores its response messages, sends a second actual POST,
and returns only the expected JSON array. Google thought signatures and Groq
opaque call metadata survive recovered history; internal response metadata survives
on durable assistant text. Two harness journeys and the two unchanged common
converter units pass. Model and harness all-target Clippy pass with warnings denied.
No production harness code or dependency manifest changes were needed.

These are local source-derived qualifications. They do not qualify database-backed
session recovery, live vendor models, assembled System consumers or an immutable
release. Broader Google/Groq media, tool-result metadata, catalog, transcription
and other ledger rows retain their separate unfinished work and are not promoted
by this batch. The integration owner must record the assembled merge SHA and
release identity after their gates pass.

Independent MCP-lane source/security review clears the full ten-file #21989 scope
against the combined Groq baseline and this Google/common-converter batch. The
public TypeScript utility export is adapted to an internal shared Rust module
consumed by both native providers; no new public Rust converter API is claimed.
The reviewer read the source and fixtures without running builds or writing caches.
Source code commit `5cc7b7393c4730a8d38ce70a20da7f4755fcbde3` is recorded as
source-complete adapted in the new `models-google-followup.json` overlay, with
`release:null`. Integration, required CI, consumer qualification and immutable
publication remain the delivery owner's responsibility.

### OpenAI Sol/Luna catalog and direct capability request follow-on

This isolated batch starts at `893b32d9f442084bd75ef8f104e9295ae54fc0e6`.
It reviews the full primary and branch-backport diffs for
[#21305](https://github.com/vercel/ai/commit/618dc1148169a41644c1a82d8726c51ad9792a29),
[#21306](https://github.com/vercel/ai/commit/391ad4a4143c35d52a60c913f806f32832000950),
[#21307](https://github.com/vercel/ai/commit/0b9d00b9d40edff5ea99140f3308a5b756dbf5e3),
[#21747](https://github.com/vercel/ai/commit/040033b608900c065c9f7ce02e3fc42eb2a71480),
[#21748](https://github.com/vercel/ai/commit/07e394b34d09bd1edff61531b9a19c1d5d7e16e9), and
[#21749](https://github.com/vercel/ai/commit/4972874a2c416f08a92440beedd8e57e92dda062).
The review includes the actual request tests, capability assertion, examples,
model IDs, documentation and package change notes. The frozen capability helper
and its Chat/Responses callers establish the native request dependencies.

The new direct-OpenAI helper projects authored `reasoningEffort` into each API's
native field, with provider-option precedence over typed reasoning. Exact GPT-6
Sol/Luna IDs retain `none`; other recognized GPT-6 and later models omit unsupported
`none`/`minimal` with warnings. ASCII numeric family parsing matches the upstream
version predicate, including accepted nonempty variant suffixes; fine-tuned,
provider-qualified and malformed model IDs do not acquire invented capabilities.
Developer-role defaults, explicit system-message modes, service-tier aliases and
flex/priority gates now apply at the direct Chat/Responses request boundary.
Sampling follows the effective positioned effort and exact source exceptions.
Responses Function tools project the native OpenAI `async` option, warning and
omitting unsupported true values while retaining explicit false.

Five source-derived semantic regressions failed before implementation: raw Chat
reasoning alias, unsupported request effort, developer-role projection, service-tier
alias and reasoning-model sampling. Nine scenario functions now pass across both
APIs and local JSON/SSE responses. These include the source Sol/Luna disabled
reasoning examples with output limit 128 and observed usage, all effort values
against four model IDs, positioned configuration plus async Function dispatch,
invalid-option rejection before I/O, exact role/tier/name boundaries, and unchanged
Tuara opaque Google tool-signature history. Five Gateway IDs reach an actual local
Chat endpoint unchanged; all three new direct IDs retain existing inline image,
JSON-schema and function-tool request conversion. The latter validates wire
projection only and does not claim that the synthetic text fixture conforms to a
requested JSON schema or that a live vendor accepts every modality.

The six existing reasoning, two opaque-history, three JSON audio, seven DeepSeek
and ten Groq integration scenarios pass, as do seven Responses budget/receipt
units. Model all-target Clippy passes with warnings denied. Tests use synthetic
local servers and the lane-owned scoped target; no live models, credentials,
shared protocol, authorization, budget capability or transport changes are part
of this batch. Direct OpenAI rules do not rewrite compatible-provider requests;
existing Tuara identity and signed history remain separate controls.

The Sol/Luna primary and its two backports have source-complete native behavior:
Rust's existing string model IDs adapt the TypeScript literal additions, the exact
request regressions are implemented, and the changed catalog features use existing
native converters. GPT-6.1 Sol and its backports remain partial: Function async
and the observed request capability matrix are implemented, but custom-provider
tool async preparation/name/defer semantics are not qualified by this batch.
Host `ModelRequest.system` retains native Responses `instructions`; the explicit
system-message mode controls typed history entries. This does not certify every
broader source system-prompt/custom-tool surface. No new complete #21989 receipt
is added; that earlier combined Google/Groq disposition remains authoritative.

Independent security-lane source review clears the stable batch against all six
full immutable diffs, regenerated from the pinned reference clone. The reviewer
read production and fixtures without running builds or writing caches. Source
commit `46c018865af09bb0de25e726d77fff1561d9bda7` and the new
`models-openai-capabilities.json` overlay record three source-complete adapted
Sol/Luna rows and three partial GPT-6.1 Sol rows. All retain `release:null`;
assembled CI, System consumer and immutable release qualification belong to the
integration owner.

### Explicit Vercel Gateway capability-filter wire contract

This batch starts at `12b7d7c1`. Full earlier source deltas `20dd00abba618d5a516e0fee40ccd3e18a2bd1fb`,
`5f2d0789d231c0415cab8ffbd400d4f6467e427c` and
`d22c28b788a277b7ee478eaae78aba220ebfe06f` add reasoning/tool-use filters;
the main branch delta is a TypeScript type/doc/example change, while the two
backports also change runtime schema validation. Their version-consuming ledger
rows remain umbrella reviews; this source-specific work does not complete all
other changes consumed by those releases. The new
`upstream ledger: gateway-prebaseline-review.md` records exact source hashes and
native evidence without fabricating pre-cutoff PR rows.

Full frozen #18960/#21409/#21415 quantization and #21467/#21473/#21477
structured-output diffs were also reviewed, including every example, schema/type,
changeset and type-level regression. This dependency review prevents a four-tag
validator from rejecting later frozen capabilities. The native validator accepts
all five frozen tags and positive/negative weight-format conditions with the
source's documented ASCII format bound, preserving the original spelling. A
service, rather than Adam, interprets intersections, case-insensitive weight
comparison, missing recorded formats and credential eligibility. Native validation
is bounded to these frozen capabilities; it does not predict every newer
service-owned extension.

Upstream's SDK transport sends call options to `/language-model` with model headers.
That is not Adam's Chat-compatible wire. Vercel's official
[REST examples](https://vercel.com/docs/ai-gateway/sdks-and-apis/openai-chat-completions/rest-api),
[model filtering reference](https://vercel.com/docs/ai-gateway/models-and-providers/model-filtering)
and [BYOK examples](https://vercel.com/docs/ai-gateway/authentication-and-byok/byok)
independently establish the Chat endpoint's `providerOptions.gateway` envelope.
The Vercel-native adapter now moves authored `has` and `byok` into that envelope,
validates both canonical and pre-existing raw-envelope locations before I/O, and
rejects conflicting duplicates. It retains existing native Chat body controls and
an explicitly authored raw `providerOptions` object. This is a narrow projection,
not a migration of all Gateway or provider-specific options.

Wire selection is explicit. `GatewayModel::new` remains generic even at the Vercel
hostname; `::vercel` and the additive `with_vercel_options` builder select Vercel.
Bare-model resolution using AI Gateway credentials/local Vercel authentication,
and a Gateway instance without its own `base_url`, use that selection. Their
`ADAM_GATEWAY_URL`/global endpoint override remains a Vercel proxy/test override.
An explicit instance `base_url` retains generic behavior; custom constructor users
can opt in with the builder. No hostname/model-ID heuristic, new credential lookup,
provider wire identifier or strict-budget capability is introduced.

Filters and explicit BYOK records travel together, retaining the existing outer
Gateway bearer credential. Invalid native capabilities, malformed credential-record
shapes and ambiguous duplicates fail with static errors before effects. Credential
values remain opaque. The adapter never determines eligible providers locally,
chooses alternate credentials, or retries with the filter removed. Representative
HTTP denials remain failures with the original status; synthetic fixture error
shapes are not advertised as a live Vercel response contract.

Vercel BYOK errors can reflect secrets. On that path, the adapter withholds all
untrusted diagnostic bodies/messages/parameters/IDs/provider attempts and retains
only fixed public error/quota discriminators through a bounded projection. This
preserves HTTP error variant, status and existing retry classification, including
409 and insufficient-quota controls. SSE Chat provider errors remain terminal
`Other` errors; this batch adds no SSE transient classification. Cancellation keeps
`Aborted`. Without request-scoped credentials, existing diagnostic behavior stays
unchanged. No shared parser, authentication or HTTP implementation is modified.

Six model HTTP scenarios failed before projection, validation or privacy handling;
an additional RED caught a first privacy draft changing HTTP retry classification.
Eleven HTTP scenario functions now pass, covering exact valid/invalid filters,
canonical/raw options, credential modes, conflict/error privacy, explicit resolver
selection, foreign-origin 307, cancellation, strict-budget refusal and unchanged
Tuara signed history. Three Gateway units pass. Twenty-nine existing direct OpenAI,
opaque-history, Groq and Google JSON scenarios pass, and model all-target Clippy
passes with warnings denied.

Two new public-harness journeys initially rejected the old generic request envelope,
then passed with explicit Vercel construction. Actual local HTTP supplies a weather
call; the real native executor runs once, response messages serialize and restore,
and a second POST retains the filter, optional BYOK, signed call and tool-result
identity. Credential options never enter that serialized history. The fixture
checks wire shape, not actual provider eligibility. Both journeys and their test
target Clippy pass. This qualifies serde-history recovery, not database/process
restart recovery. No production harness, manifests, versions, live provider calls
or credentials are changed.

Independent OAuth-lane source/security review clears the stable production,
model tests and both final harness journeys against all nine source deltas. The
three quantization rows are source-complete native adaptations; the three
structured-output rows remain partial because the added typed incremental object
output example is not qualified by wire-only support. Modern service selection,
assembled consumer validation, required integrated CI and immutable release remain
separate qualification stages. Code commit
`688965c9254cb8503924813e31c75d838c155c58` and `release:null` are recorded in
the new `models-gateway-filtering.json` receipt.

### Mistral Chat completion, schema fallback and error finishes

The full three-file diffs for AI [#21744](https://github.com/vercel/ai/commit/5fa97cd0afb7091eb5883b31c35d02b038162cc2)
and [#21745](https://github.com/vercel/ai/commit/c636bb4453ef315e008907a8b01e9845b163412c)
were reviewed, including their source regressions and changesets, against frozen
Mistral Chat source `4022ccf683bbfd7795f79fc7e4aa0716d83f80dc`. The native
`MistralChatModel` now projects the complete portable Chat request, history and
result behavior needed by these ports. The earlier text foundation remains
recorded in `models-mistral-chat-followup.json`; the completion receipt records
the additional work and qualification separately. Release qualification remains
owned by the combined upstream integration.

Native JSON schema mode defaults to enabled and non-strict. Disabling structured
outputs retains the authored schema in a JSON instruction on the first system
message, or inserts a system message when needed, and selects `json_object`.
Existing system text precedes the instruction with one blank line. Schema-less
JSON receives the generic JSON instruction; schema mode retains the name,
description, schema and requested strictness. Reusing a request never mutates its
durable history or accumulates instructions. JSON and SSE finishes preserve
`error` as the existing `FinishReason::Error`; unknown and null finishes use
`Other`, while stop, length, model_length and tool_calls retain their mappings.

Every portable request setting has a native projection: `max_tokens`, temperature,
`top_p`, frequency/presence penalties, stop sequences and `random_seed`. Floating
settings must be finite. Mistral does not support topK, so the result reports a
warning and omits that field. Function tools preserve descriptions, schemas and
optional strictness. Required choice maps to `any`; named choice filters the
advertised functions and uses `any`. Provider tools produce unsupported warnings.
The typed namespace accepts safePrompt, documentImageLimit, documentPageLimit,
structuredOutputs, strictJsonSchema, parallelToolCalls, promptCacheKey and
reasoningEffort; unknown keys cannot replace model, messages or other authority.
Parallel configuration is sent only with function tools. Provider reasoning effort
wins over the portable level; supported models map none to none and other custom
levels to high. Frozen non-reasoning model IDs omit effort and warn for a custom
portable level, while unknown model IDs retain reasoning support.

User text uses an array of text parts. Wildcard and top-level inline media types
resolve through the frozen image/PDF signature tables. Materialized image/PDF bytes and HTTP(S)
URLs become `image_url` or `document_url`; provider references, explicitly tagged
text files and unsupported media fail before network I/O. Assistant history
preserves ordered thinking/text, closed thinking blocks, tool IDs and JSON inputs.
Only a final original assistant message receives the prefix flag. Tool results
retain text/error text, execution-denied reasons and JSON/content output; approval
records are omitted from provider requests. JSON and SSE results support legacy
text and validated text/thinking/image/reference arrays, preserve tool calls and
reasoning, and retain text/reasoning sequence when modes change. The native SSE
projection deliberately retains original within-frame order; frozen upstream
streaming instead groups thinking before concatenated text in a frame. Ignored
image/reference output still receives full structural validation.

Native JSON responses require the upstream object tag, assistant message, choice
index and complete usage shape. SSE validates each delta, index, optional metadata,
content, tool-call fields and optional usage before updating state. Cache accounting
uses num_cached_tokens before plural and singular prompt-token detail aliases.
Invalid token counts and excessive cache/reasoning counts cannot certify usage. Missing usage,
missing finish, malformed/interrupted streams and EOF without the terminal marker
cannot manufacture a verified receipt. Strict token counting and output ceilings
remain unsupported. No arbitrary worker, task or tool-call cap is introduced.

Selection retains the existing compatibility contract: explicit-base Mistral
descriptors keep their generic adapter, selected credentials, opaque tool history
and wire projection. Native no-base instances accept mistral or mistral.chat and
the default/ChatCompletions API. Explicit-key and local-gateway routes keep
precedence over the native direct fallback. Model identity, wire enums, durable
message fields and old serialized tool specs remain unchanged. Newly optional
request settings default to None, and absent ToolSpec strictness stays absent on
serialization; other provider projections retain their existing behavior.

The existing credential boundary still rejects empty credentials, refreshes an
eligible 401 once, observes cancellation during credential resolution and uses
the no-redirect client. Error bodies remain bounded to 64 KiB, static and private;
only existing retry/quota markers survive. Native SSE retains fragmented UTF-8,
mixed newlines, the 1 MiB frame bound and cancellation while peers stall. A
cancelled stream emits one abort error and then ends.

The completion regressions exercise native wire bodies, malformed required and
ignored fields, serialized history replay, fragmented parallel tools, cache
aliases, cancellation, compatibility routes, schema guidance and Error finishes.
The two-call loopback journey receives a tool call over SSE, saves and reopens the
result, replays the exact call ID and reasoning with its tool result, and receives
a native JSON answer. Local qualification and coverage totals are recorded in
`models-mistral-chat-completion.json`; no paid provider was called. The exact final
model package passes 499 tests across 39 all-target executables with no failures
or ignored tests, and strict all-target Clippy and formatting pass. The initial
baseline ran 12 scenarios: ten failures exposed missing behavior, one failure
came from a test-only error-classification mistake, and one scenario passed.
Separate portable-setting and MIME regressions also failed before their
corresponding implementation changes. Compile-only failures and test assertion
corrections are retained separately.

All 39 successful final objects and profiles are archived with exact source
hashes. Added production coverage is 680/700 mapped lines (97.14%) and 78/80
function groups (97.50%). Complete touched function envelopes, including nested
groups and unmapped changed syntax, cover 1011/1066 lines (94.84%) and 96/102
groups (94.12%). Whole production coverage across all eight affected files is
2048/2209 lines (92.71%) and 196/218 groups (89.91%). Whole types.rs coverage is
75.27%, a disclosed legacy deficit; its touched constructor is fully covered.
Only actual cfg(test) ranges are omitted; production entrypoints, generated
functions and source paths are retained. LLVM JSON segments and LCOV agree.
These metrics measure mapped lines and function groups; they make no branch,
performance or live-provider claim. Code commit
`18c5426ea266a1a2fa53ef5ae34518f5daf8799d` contains the exact tested source, followed by this
documentation and release-null receipt.

Conversations remains a separate API under [#22237](https://github.com/vercel/ai/pull/22237).
It requires `/conversations`, store:false, inputs/instructions/completion_args,
entry replay filtering, hosted standard/premium search, citations, stateless
per-call stream state and executed-tool metadata. Chat completion does not certify
those requirements or the package-wide lazy-schema change #23665. Full product
harness, database/process recovery, real-provider journeys, required integration
CI, assembled consumers and immutable publication remain separate gates.

## Multipart tool results: DeepSeek and compatible Chat

The changed contracts are pinned separately to AI
[#21177](https://github.com/vercel/ai/commit/7bed0ef10a0ec27d9be7e2ade5ca1660ef7de456)
(four changed files) and
[#21857](https://github.com/vercel/ai/commit/04be48fbf36816b272948e8af785a4d8899321ae)
(nine changed files). Their complete file deltas, documentation, constructor
plumbing, API types and regression scenarios were reconciled against the frozen
AI head `4022ccf683bbfd7795f79fc7e4aa0716d83f80dc`. This is a port of the changed
tool-content contracts; it does not certify every inherited provider feature.

DeepSeek automatically emits an ordered structured result when an image file
selects the image-aware branch. Text, inline images, URL images and DeepSeek
provider references retain their order. Non-image content arrays become complete
JSON text. In the image branch, unsupported file parts are omitted with warnings.
GIF/JPEG/PNG/WebP are admitted; image/jpg inline data becomes image/jpeg. Detail
options belong to deepseek (azure for the existing Azure deployment adapter),
while reference maps select only deepseek. Reference projection precedes image
MIME/options validation. Adam retains its existing nonempty reference-ID admission
and legacy direct-string compatibility: the
[pinned resolver](https://github.com/vercel/ai/blob/7bed0ef10a0ec27d9be7e2ade5ca1660ef7de456/packages/provider-utils/src/resolve-provider-reference.ts)
accepts the map `{deepseek: ""}`, while native Adam rejects that empty ID, consistent with the
authored-output normalizer and existing Anthropic/Google boundaries. This is an
explicit native adaptation rather than an upstream rejection rule. A null
namespace means no options; supplied null detail or fileData fields remain invalid. Tool-image fileData:true retains image_url,
matching the tool branch rather than borrowing the separate user-file mode.
Image URLs have the source 8192-UTF-16-unit limit and are never fetched.

Compatible Chat defaults to complete ordered JSON text. Direct Rust construction
opts in with `with_compatible_tool_content(true)`. Authored instances opt in via
`providerOptions.<provider>.supportsMultiPartToolContent: true`; the resolver
validates this factory setting as a boolean and limits it to Chat. Request options
cannot activate, deactivate or forward the capability. Model names confer no
capability. Native OpenAI, Responses, Groq, Gateway and Mistral retain their
existing tool-result behavior and reference fences.

Opt-in compatible content supports text, image/video URLs or inline data,
inline WAV/MP3 audio, inline PDF (default filename document.pdf), and text files.
At that pinned revision, provider references and tagged text-file sources were
unsupported. The bounded #22466 reference extension is qualified below; tagged
text-file sources remain unsupported.
The pinned converter passes image/video URLs without resolving incomplete MIME;
inline incomplete MIME resolves through the source signature tables. Complete
MIME strings are retained. Audio/PDF URLs fail before HTTP. Base64 text decoding
follows the [pinned base64 helper](https://github.com/vercel/ai/blob/04be48fbf36816b272948e8af785a4d8899321ae/packages/provider-utils/src/uint8-utils.ts)
and atob's URL-safe alphabet, whitespace, padding and trailing-bit behavior;
UTF-8 decoding replaces malformed bytes and strips one leading BOM. Content-part
and tool-result metadata read only openaiCompatible and spread after projected
fields, retaining the upstream precedence. Ordinary text/JSON/error/denied output
keeps Adam's established formatting.

The durable protocol adds optional providerOptions without renaming existing
text/file/media/file-data tags. Old metadata-free history still roundtrips.
The authored-output normalizer now preserves metadata and valid URL sources,
while retaining raw-binary, malformed-reference and tagged-text rejection. Legacy
media/file-data aliases project to source-shaped file/data objects at the provider
boundary; their stored tags, payloads, filenames and metadata remain intact.
Mistral's existing image signature matcher is extracted unchanged for reuse.
No dependency, downloader, upload service or credential path is added.

Source-backed regressions live in upstream_tool_content_metadata,
upstream_tool_content_normalization, upstream_deepseek_tool_content and
upstream_compatible_tool_content. The owning adam-session journey executes the
real authored tool callback and normalizer, checkpoints through SQLite, closes
and reopens the store, hydrates through the session API, and verifies the second
actual local HTTP request for opt-in and default policies. Its old-history control
retains metadata-free legacy tags. `upstream_tool_content_admission_controls`
also preserves inherited native attachment projections, Mistral's bounded ID3
scan, Chat's existing owned provider-tool projection, and fixture-only resolver
admission. Its base64url text control verifies the actual local HTTP body; the
resolver cases construct clients using static fake credentials and send no
requests. Compaction tests preserve text metadata while removing attachment
payloads and metadata from file stubs.

Compiled regressions before implementation exposed protocol metadata loss,
authored URL rejection, DeepSeek image-file rejection and compatible multipart
flattening. Test-setup and compile-only failures were kept separate. A prior full
normal command passed 1,817 tests; a later 19-case compatible target replaced its
18-case version, with two SQLite restore tests run separately. After removing an
unreachable `Vec<Value>` serialization error closure through wire-equivalent
compact `Value::Array` serialization, 59 focused regressions and both restore
tests passed on the final source. Four-package all-target strict Clippy, rustfmt
and diff checks passed. These focused runs do not imply a new full-suite run.

Fresh instrumented execution passed 1,445 tests across 18 objects plus the two
restore tests in a nineteenth object. All 19 profiles come from those successful
test executables; an independent profile merge reproduces both exports exactly.
All 104 complete touched function and closure groups were called and reached at
least 80% mapped line coverage. Added production lines cover 555/559 (99.28%);
complete touched functions cover 1104/1129 unique physical lines (97.79%). Whole
production coverage across the 14 affected files is 2428/2889 (84.04%). Nested
group envelopes are not added to that physical-line union. LLVM JSON and LCOV
agree on every mapped line's hit state. Only actual cfg(test) ranges are removed;
no uncalled closure, inherited error path or low-coverage group is excluded.
These are line and call measurements, with no branch-coverage claim. Code commit
`602c733b3327f20742658eeca7e7c374e9ed517a` contains the exact tested production and
regressions, followed by this documentation commit. Source-derived primary
contracts, explicit native adaptations and regression expectations are recorded
above; this does not infer parity from test names.

The SQLite fixture does not qualify PostgreSQL, process-crash recovery or paid
providers. Required integration CI, native consumers and immutable publication
remain the integration owner's gates. This historical qualification does not close inherited provider features; the
bounded later reference qualification follows.

### Compatible uploaded-file reference projection

The bounded converter extension is pinned to AI
[#22466](https://github.com/vercel/ai/commit/2c6996ec621b677e902038b1b834d8ffaa0b307d),
including all nine changed files: converter and converter tests, Chat model and
JSON/SSE tests, API types, provider documentation, two generate/stream examples,
and changeset. The [converter](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/openai-compatible/src/chat/convert-to-openai-compatible-chat-messages.ts)
and [Chat factory](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/openai-compatible/src/chat/openai-compatible-chat-language-model.ts)
resolve the configured provider name independently from provider-option keys.
The native implementation follows that identity boundary, preserving hyphens,
using the first dot-separated provider component with surrounding whitespace
trimmed. A request's camelCase options cannot select another provider's file ID.

Compatible user files/images and opted-in multipart tool results now project
preuploaded references as `{"type":"file","file":{"file_id":"..."}}` before
MIME dispatch. Image, PDF and unknown MIME references therefore share that wire
shape; filenames are omitted. Existing `openaiCompatible` part metadata spreads
last, including replacement of generated file fields. Missing/wrong-provider IDs
fail locally without exposing supplied IDs. Adam retains its existing nonempty-ID
admission and legacy direct-string compatibility as explicit native adaptations:
the pinned upstream resolver accepts an empty map-selected string. Existing
history tags, durable reference payloads, inline/URL policy and provider wire IDs
remain unchanged. Default-off tool content still serializes the complete original
array, including references and metadata. Native OpenAI, Groq, Mistral, Gateway
and DeepSeek continue through their existing owning routes.

The [pinned converter assertions](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/openai-compatible/src/chat/convert-to-openai-compatible-chat-messages.test.ts)
and [model assertions](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/openai-compatible/src/chat/openai-compatible-chat-language-model.test.ts)
map to `upstream_compatible_file_references`: actual local JSON and SSE requests,
user image/PDF/unknown-MIME references, ordered mixed tool parts, metadata
precedence, configured dotted/hyphenated provider identity versus camelCase
options, default/false capability controls and safe invalid-reference errors.
The existing compatible rejection fixture now uses only a foreign provider key;
its other invalid-source/media controls remain. The owning Session journey adds a
reference to its real authored callback, normalization, SQLite close/reopen,
restored session and subsequent HTTP body. Its old metadata-free checkpoint
control remains byte-identical. No protocol migration or uploader is introduced.

The compiled preimplementation run failed all six new positive contracts with
the old unsupported-reference error and passed both negative/default controls.
Final source `f5674088eab76f160970f124632f5a75aba4da6b` passed 365 model cases through its unit suite and
13 complete selected integration targets, plus the two owning SQLite restore
cases. Strict model/Session all-target Clippy, workspace formatting and diff
checks passed. These are 367 distinct affected cases; the eight focused tests
are already included. No unrelated full-workspace run is implied.

Fresh instrumentation ran the same 367 cases through 15 successful objects and
15 fresh profiles. All five complete changed functions and five changed closures
were called and reached at least 80% mapped line coverage. `convert_messages`
covers 101/107 mapped lines (94.39%); its changed user-part closure covers 4/5
(80%); the other changed groups cover 100%. The unique complete changed physical
line union covers 202/208 (97.12%), separately from overlapping nested envelopes;
added mapped production lines cover 18/18. LLVM JSON and LCOV agree on every
mapped line's hit state in both touched files. All 51 production groups remain
in the inventory, including four inherited zero-call groups; this bounded
qualification does not claim those inherited gaps are fixed. Exact successful
objects are retained as lossless, decompression-verified archives alongside raw
profiles, exports, logs and source hashes.

The upload foundation below completes the portable behavior of all nine changed
files in #22466. The two source examples are qualified through public native
upload and model APIs, actual JSON/SSE requests and ordered prompt composition;
their Node filesystem/console wrappers need no separate Rust runtime surface.
The npm changeset is platform-specific release bookkeeping. Optional Files
metadata/download/delete and other providers' Files adapters were unchanged by
this nine-file delta; they remain applicable earlier omissions, tracked
separately. Whole-PR semantic coverage is complete with disposition adapted;
verified release remains null until the owning publication and consumer gates.

### Owned Files upload foundation

The examples' inherited upload dependency is pinned to the same `2c6996ec`
source: [generic upload](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/ai/src/upload-file/upload-file.ts),
[Files contract](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/provider/src/files/v4/files-v4.ts)
and [OpenAI Files](https://github.com/vercel/ai/blob/2c6996ec621b677e902038b1b834d8ffaa0b307d/packages/openai/src/files/openai-files.ts),
including their upload tests, options, results and multipart helpers. Native
`adam_model::files::upload_file` accepts an explicit `FilesApi` or optional
`FilesProvider` capability. `UploadData` owns bytes, base64, text or a one-shot
stream; streams and calls cannot be cloned or replayed. Source-ordered bounded
signature detection and likely-text fallback infer buffered MIME; an explicit
MIME is required for streams. Provider warnings retain structured JSON values.
These upload inputs do not replace durable attachment wire types.

`OpenAiFiles` resolves `ModelAuth` at request time and POSTs to `/files`. Its
provider is `openai.files`, and returned references use the `openai` key, matching
both source examples' explicit compatible provider name. Purpose defaults to
`assistants`; arbitrary string purposes and finite numeric expiry options retain
the source contract. Upload results preserve optional filename, size, timestamps
and selected provider metadata with its source numeric timestamps. Native times
have millisecond precision; timestamps
outside JavaScript's TimeClip range are rejected because Rust has no Invalid
Date value. This is an explicit native adaptation.

Buffered Blob/FormData and streaming multipart paths retain their distinct
source filename, MIME and scalar normalization rules. The generated boundary
replaces caller/configured Content-Type values without duplicate headers; other
per-call headers take precedence and Adam's existing User-Agent product remains.
The one-shot authenticated transport never retries a 401 and uses the existing
credential client with redirects disabled. Cancellation and future drop dispose
owned stream sources during pending authentication, body writing and response
reading; a separate disposal handle also releases a source retained inside a
failed provider's wrapper and wakes a pending writer. Debug output redacts input
content. No downloader, lifecycle operation or provider registry is added.

`upstream_file_upload` covers public inputs, MIME/base64 behavior, capability
admission, exact option/result forwarding and owned-source cleanup.
`upstream_openai_file_upload` and its streaming cases inspect actual local HTTP
multipart bodies, headers and response shapes, late authentication, 401
non-replay, credential redirect fences, pending-auth cancellation/future drop,
writer wakeup, source errors and early-response disposal. Its joined example
journey takes the actual upload result into compatible JSON and SSE requests,
asserting one upload and two model requests. Separate executed buffered-byte/PDF
cases establish the filesystem-byte equivalent. Existing public user-part wire
assertions and the shared pure ordered mapper establish leading text plus the
uploaded file; enabled tool-result wire assertions independently verify mixed
text/reference/image order. This is scenario composition, not a claim that one
fixture reproduces every literal TypeScript statement. Native public `generate`
collects the same public stream path.

`upstream_uploaded_file_reference_journey` uploads inside the real authored tool
output callback, checkpoints the normalized reference, closes and reopens SQLite,
hydrates the session, and checks the subsequent actual HTTP request under both
structured and default JSON policies. Upload, tool and projection each run once;
existing session and continuation identities survive restoration.

Compiled behavioral failures preceded implementation; later wire/header and
pending-writer disposal defects each received failing public-API controls before
their fixes. A historical broad normal run passed 690 model cases across 56
targets, with three affected Session cases run separately. Final-source normal
qualification passed eight core upload cases, 19 provider upload cases and the
one new SQLite journey, plus strict model/Session all-target Clippy, workspace
formatting and diff checks. The historical broad count is not a new full-suite
run on the final source.

Fresh final instrumentation passed 275 cases through five successful objects:
239 model unit cases, eight core upload, 19 provider upload, eight compatible
reference and one SQLite case. All 71 complete changed functions, methods and
closures were called and reached at least 80% mapped line coverage; the lowest
was 81.82%. The unique changed physical-line union covers 486/496 (97.98%). LLVM
JSON and LCOV agree on every mapped line in all six changed production files.
No dead/error closure or low-coverage group was excluded; exact successful
objects and fresh profiles remain bound to the final source. The earlier
367-case reference qualification above remains separate and its five code/test
files are byte-identical. These counts overlap and must not be added together.

Upload code `a5c0bd0cc14a6d23e74f005052b12f1b1a947a05` is integrated as
`5d55346d8314d1261c8a97b955f4bdef79850027`. Independent source/security and
qualification reviews cleared the final cohort. This closes #22466's semantic
review, with its reference privacy/history adaptations retained above. It does
not qualify optional Files metadata/download/delete, other Files adapters,
PostgreSQL, process-crash recovery, live providers or branch coverage. Required
integration CI, consumer adoption and verified immutable publication remain the
integration owner's gates; release is null.
