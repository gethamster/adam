# OpenAI reasoning and option qualification

This batch completes the changed native contracts from
[#21518](https://github.com/vercel/ai/commit/94d5d6d3e607f5cdaf112ca8674a86f1da03f8b7)
and [#22304](https://github.com/vercel/ai/commit/6c59fb1d65b0d39cf96acc991733642579e7749a).
The positioned-update main change [#21418](https://github.com/vercel/ai/commit/ca31b890a6a55f1f084bc807266bcdd2663a06e1)
and its [v6](https://github.com/vercel/ai/commit/0fb3a2241334c3e9df9aa15c86cb26c1cee9ba3a)
and [v5](https://github.com/vercel/ai/commit/f912d4ac1f533e13ce1638da2d9dd49e75228095)
backports remain partial. All 55 changed file occurrences were read, including
Azure consumers, examples, core normalization and independently differing
backport patches. The [source report](openai-reasoning-options-completion-20261022.json)
binds immutable patches, complete source helpers, native bytes, actual failures
and qualification. The [receipts](receipts/openai-reasoning-options-completion-20261022.json)
retain null release fields and do not alter the frozen collection or watermarks.

Request-level effort updates now deduplicate against the first serialized
item after ordinary system messages and stored continuation items are projected.
Adjacency validation runs on that final sequence. Invalid enum values, including
`minimal`, null and wrong types, fail before HTTP. Valid unsupported request
updates warn and are omitted; unsupported historical updates fail before HTTP.
Sol and Luna accept `none` in both carriers, while Astra retains its different
policy. Initial effort and caller history remain unchanged. Actual JSON and SSE
requests verify these decisions, including removal warnings, continuation wire
identity and plain function call/output pairing with `previousResponseId`.

Main-only `contextManagement` maps compaction thresholds to native wire keys;
any nonnull context management, including an empty array, prevents positioned
updates. An explicit `compactionTrigger` appends the final input item after the
complete history. These main contracts are not attributed to the v5/v6 patches.
Native `ModelMessage` authoring directly represents positioned system messages;
it has no separate JavaScript `allowSystemInMessages` switch.

Effective Responses sampling follows the last serialized update, falling back
to initial effort. Six source carrier/precedence cases run for each of Sol and
Luna through both transports. Temperature, top-p, logprobs counts and includes
are checked together. Authored logprobs uses each endpoint's boolean/count
projection; unrelated includes retain their order, null includes behave as
absent when appending, and unsupported logprobs leave neither a count nor an
empty include list. Legacy GPT-5.1, o-series and forced custom reasoners retain
logprobs even when temperature and top-p are unsupported. That removal fence
applies only to the source model families with explicit supported effort sets.
Chat retains its separate source restriction on `top_logprobs`, including at
`none`; the batch does not infer identical Chat and Responses behavior.
Fractional counts follow the source option schema's number range, without a
claim that a live provider accepts them.

The three positioned-update rows remain pending for concrete native work.
Azure needs a Responses factory/resolver route, deployment and capability
identity separation, exact endpoint/auth/header behavior, namespace precedence
and absent-only OpenAI fallback. Broader replay prerequisites remain too:
no-ID encrypted reasoning fallback and complete stored/provider-hosted
conversation rules are not certified by the identified-item filters added here.
The report assigns those modules and qualification prerequisites explicitly.
An absent provider remains applicable implementation work. The two completed
rows certify their changed OpenAI contracts, not inherited full-provider parity.

The initial target produced nine actual failures before implementation.
Additional source checks reproduced empty-include omission, legacy logprobs
removal and null-include rejection before their fixes. Sixteen final normal
tests and strict package Clippy pass. The final instrumented run passes those
16 tests plus 29 existing reasoning, options, capabilities, history and hosted
search controls. Ordinary grouped/encrypted reasoning and hosted replay
controls preserve existing behavior without a continuation chain.

Each complete changed function has 86–100% mapped line coverage; the complete
input converter has 147/150 covered lines, and every mapped function/closure
entry executed. Added mapped lines, unmapped comments/formatting and uncovered
compatibility guards remain separately recorded. Whole Responses-file coverage
is lower and disclosed in the report. No branch, entire-workspace, live-provider,
assembled-consumer or release coverage is claimed. Exact objects, fresh owned
profiles and exports were retained using the existing qualified targets and
coverage wrapper; no lockfile, dependency or version changed.
