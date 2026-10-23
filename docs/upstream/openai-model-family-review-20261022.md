# GPT-6.1 Sol and audio-backport source review

The complete nine-file GPT-6.1 Sol deltas
[#21747](https://github.com/vercel/ai/commit/040033b608900c065c9f7ce02e3fc42eb2a71480),
[#21748](https://github.com/vercel/ai/commit/07e394b34d09bd1edff61531b9a19c1d5d7e16e9)
and [#21749](https://github.com/vercel/ai/commit/4972874a2c416f08a92440beedd8e57e92dda062)
are adapted by existing qualified native behavior. The
[receipt](receipts/openai-model-family-review-20261022.json) and
[source report](openai-model-family-review-20261022.json) bind all paths,
patch hashes, actual assertions/executions and seven native source/test blobs.
All three full patches were read independently, including catalog types,
capability tests, documentation tables and generate/stream examples.

The complete immutable capability helper was also read at each version.
Main and v6 helper blobs match; v5 additionally recognizes its existing
`codex-mini-latest` and `computer-use-preview` aliases. Those legacy aliases
are unchanged by this source delta and do not establish whole-provider
capability equivalence. The new GPT-6.1 Sol capability set is the same in all
three: reasoning/developer role, flex and priority processing, positioned
configuration updates, async tool calls, five supported efforts and no
nonreasoning sampling parameters.

Actual native HTTP/body assertions exercise that new model through both
OpenAI APIs. They forward low/medium/high/xhigh/max, omit none/minimal with
warnings, preserve developer role behavior, project flex/priority tiers and
async tool options, and omit unsupported sampling. A request/response fixture
checks positioned configuration and async execution controls on the actual
Responses endpoint in both JSON and stream modes. Gateway fixtures inspect
`openai/gpt-6.1-sol` on the actual outgoing body. Image/schema/tool fixtures
inspect image encoding, JSON-schema output and function-tool advertisement
through both native APIs. Rust's open string IDs adapt compiler-only model-ID
unions; native request/stream APIs adapt the examples.

Qualified source `95fde1aedb94ae28360b797cb08ec44f8d270bb5` and actual successful
Adam 18 test execution bind these results. No new test, build or provider call
was needed. The receipts close the complete three new-model deltas, without
certifying legacy aliases, unrelated media/APIs, real-model availability,
assembled consumers or release.

The five-file audio backport
[#21378](https://github.com/vercel/ai/commit/1c05ff4fa09661743bec22640d8381db7dfecb5c)
remains partial. Its native audio path is qualified: actual JSON fixtures check
null/empty-content transcript fallback, nonempty text precedence, preserved
parsed tool call and opaque metadata, usage, JSON request options and malformed
transcript rejection. Preflight cancellation and redirects are also tested.
The source PR additionally changes three core `streamText` abort fixtures:
they explicitly await delivery of a text/tool-call chunk before cancellation
and assert the already-observed prefix remains visible. Those full test patches
were read; they are not omitted because they lie outside the audio provider.
The reviewed native audio target does not qualify those three delivered-output
controls. Its partial receipt therefore names bounded native stream/harness
fixture qualification, without claiming a native failure or executed missing
regression. Existing CI reporter-drain ownership must be coordinated.

Every release field stays null, and the partial audio receipt has no
implementation commit. Frozen identities, the existing queue and all
collection/review/shipping watermarks are unchanged.
