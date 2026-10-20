# Model upstream port evidence

This records bounded native behavior reviewed against `vercel/ai` at frozen commit
`4022ccf683bbfd7795f79fc7e4aa0716d83f80dc`. It does not establish exhaustive
coverage or release qualification. The upstream ledger owns collection, whole-PR
disposition, and publication progress. Unlisted changes remain unreviewed here;
missing providers and APIs remain implementation work.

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
| [#23332](https://github.com/vercel/ai/pull/23332), `40a4ce1c661c82db41e4d27abb7fd13e587a3e24` | Manual Anthropic thinking falls back to automatic choice; a named forced tool restricts the advertised tool set. Tests exercise typed and raw budgets, JSON-tool responses, parallel-use flags, and emitted warnings. | Broader provider and live-model qualification. |
| [#22045](https://github.com/vercel/ai/pull/22045), `268225c9657606a1f625b29617f4d55557ae0239` | `Reasoning::Max` retains the `max` wire spelling and sends a distinct effort to native Anthropic/OpenAI. Manual Anthropic max reasoning uses a model-specific 95% budget. `upstream_anthropic_reasoning.rs` verifies parsing, serialization, and request output. | All other providers, batch APIs, and the full upstream reasoning matrix. |
| [#21418](https://github.com/vercel/ai/pull/21418), `ca31b890a6a55f1f084bc807266bcdd2663a06e1`; [#21518](https://github.com/vercel/ai/pull/21518), `94d5d6d3e607f5cdaf112ca8674a86f1da03f8b7`; [#22304](https://github.com/vercel/ai/pull/22304), `6c59fb1d65b0d39cf96acc991733642579e7749a` | `openai_reasoning.rs` preserves positioned configuration updates, the initial effort, request-level deduplication, supported `none`, and sampling based on the final effective effort. `upstream_openai_reasoning.rs` checks ordering, rejection of invalid controls/modes/adjacency, unsupported-model warnings, and malformed options. | Azure capability/deployment handling and full other-provider parity. Codex retains its existing final wire-body normalization. |
| [#21037](https://github.com/vercel/ai/pull/21037), `411b3f295e525c8722ccc2724455a47f7d77da1d`; [#21678](https://github.com/vercel/ai/pull/21678), `4e94782655bfd581ae1e27103cc9d42fa4de0d0d` | `openai_schema.rs` removes unsupported regex lookaround and string property-name constraints, preserves literal/escaped patterns and instance data, and unwraps singleton reference `allOf` schemas. `upstream_openai_schemas.rs` checks Chat/Responses tools and output schemas, nested recursion, reference resolution, untouched gateway behavior, and warnings through Codex. Caller schemas are not mutated. | Live-provider qualification and broader schema compatibility beyond these changes. |
| [#21264](https://github.com/vercel/ai/pull/21264), `154221fd0a12b42d79e82da76e6501bf212c5c23` | `anthropic_compaction.rs` validates on-demand options, rejects context-management conflicts, and adds the beta for generation/signed replay. The Anthropic parser emits complete signed blocks and streaming compaction deltas. `GeneratedPart::Text` and harness projections retain provider metadata. `upstream_anthropic_compaction.rs` verifies exact content/signature replay, header merging, old serialized-text compatibility, and compaction token accounting; helper tests cover advisor/fallback totals and overflow rejection. `signed_compaction.rs` round-trips a native session through serialization and verifies metadata in the following model request. | Message Batches, raw finish reasons, UI qualification, live server continuation with history replacement, and full compaction workflow semantics. A caller must preserve the signed text and remove the history it summarizes before replay. |
| [#21254](https://github.com/vercel/ai/pull/21254), `3733d6edb2414ce098715a2c155dfee48a37ea28` | Empty assistant text was already omitted during native replay. Collection and durable projection now also omit empty/null compaction results. `upstream_anthropic_compaction.rs` and `signed_compaction.rs` pin both directions, ordinary empty text from other providers, and omission of empty assistant blocks. | Batch conversion and verified release. |
| [#21247](https://github.com/vercel/ai/pull/21247), `f7b7b2a6654091088893933cb791f5d93408ab17` | `anthropic_safeguards.rs` validates classifier configuration, maps `classifierContext`, and merges the automatic classifier beta with authored betas. The stream retains the last non-null verdict with extra wire fields intact. `upstream_anthropic_safeguards.rs` checks outgoing HTTP, final metadata, malformed configuration, and the empty/no-verdict case. These verdicts are metadata; they do not replace existing execution authorization. | Other Anthropic host adapters and live classifier qualification. |
| [#15889](https://github.com/vercel/ai/pull/15889), `2abd503e955cc44b2147fe6621894f535ef67418`; [#22214](https://github.com/vercel/ai/pull/22214), `bccc1b7b77ff9d97b05746f8ce532245dd8a21e6`; [#23123](https://github.com/vercel/ai/pull/23123), `216e2c90b1fa4955c11cbb18709052a2d50a0451`; [#21353](https://github.com/vercel/ai/pull/21353), `ad8de8d3e98678dd0ea7d0fbf4caf13ac732d2d9` | `upstream_openai_history.rs` pins existing native behavior: `strict:false` leaves optional properties optional; stored assistant text is replayed inline without duplicate/orphan references; incomplete function-call status preserves partial arguments as an invalid call and terminates with length. | Stored-item-reference optimization and omitted custom-tool variants remain separate work; no provider capability is inferred from their absence. |
| [#21178](https://github.com/vercel/ai/pull/21178), `5b8e63bad8209a8e86c1de8d352daaf3c14e2671` | Direct Chat Completions omits the Responses-only `reasoningSummary` option and emits an actionable warning when non-null. `upstream_openai_chat_options.rs` verifies outgoing HTTP and warning/null behavior. | Verified release and live-provider qualification. |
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
