# Custom-tool input encoding and persistence review

The full immutable custom-input patches
[#22535](https://github.com/vercel/ai/commit/1f7e5ad1f5cefbfc6948ade2cfa8454bf44b7bc2),
[#22536](https://github.com/vercel/ai/commit/e8ce4544375b82183366ce9748c9d3f4704b6af5)
and [#23407](https://github.com/vercel/ai/commit/130e871a27992c1b5425439503002830110e272b)
have been read. All three remain pending. The
[source report](openai-custom-input-review-20261022.json) binds all 21 changed
file occurrences and exact patches; the
[partial receipts](receipts/openai-custom-input-review-20261022.json) have null
implementation/release fields.

The first main/v6 patches wrap streamed custom text in JSON quotes and escape
its deltas. The later main patch directly removes that quoting/escaping and
marks the raw stream `inputEncoding:text`; the final call remains a
JSON-encoded string. That is an exact source relationship, not a completed
native superseded disposition. The preferred native implementation should
follow the final raw-text/explicit-encoding contract, then qualify how it
supersedes the earlier behavior. Implementing both encodings at once would
corrupt input.

The fifteen-file final patch also changes core stream parts, UI chunk/schema
projection, static/dynamic tool state, persisted-message validation and seeded
resume state. Its actual assertions cover raw quotes, backslashes/control
characters, empty input, split UTF-16 surrogate halves, input-end-before-final
call ordering, interleaved JSON/text calls and static/dynamic persistence and
resumption. Default/explicit JSON inputs must retain partial JSON parsing;
only text-encoded input uses direct string accumulation.

Native Responses currently recognizes function calls without the typed custom
call/input/output vocabulary. `ModelStreamPart` and `HarnessStreamPart` input
starts contain no encoding; harness projection carries only id/name/provider
status. Emission forwards raw deltas through `ActionInputAppendedData` without
an encoding attribute. A `raw_input:String` on a complete call does not supply
the missing progressive/persisted/resumed contract. Existing function-call
assertions are not treated as execution evidence for this absent behavior.

The portable implementation scope therefore spans typed custom tools, model
and harness stream encoding, emission/protocol projection and persisted partial
consumer state. Coordinate it with #21353 and #22209 custom/output-shaping
foundations. Define an explicit native policy for source deltas containing
isolated UTF-16 halves: Rust strings require valid UTF-8, so silently rejecting
or dropping that source fixture is not parity. Preserve completed JSON-string
input, ordinary JSON consumers, tool metadata and per-call isolation.

The report binds inspected native vocabulary to qualified source and retains
exact source-derived implementation prerequisites. No missing custom/encoding/
persistence regression was executed or called failing. No new test, build,
cache, credential or provider call was used. Original frozen identities and
the existing queue remain intact; no review/shipping watermark advances.
