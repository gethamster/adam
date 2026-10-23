# OpenAI lookaround and stateless-search review

The full frozen deltas
[#21037](https://github.com/vercel/ai/commit/411b3f295e525c8722ccc2724455a47f7d77da1d),
[#22346](https://github.com/vercel/ai/commit/6aedb07c54c2af2ce6b7b50825f3d1be0e98c12c)
and [#22454](https://github.com/vercel/ai/commit/ce4202b9aacb860dc47619bc87304537451059b5)
are adapted by existing qualified native behavior. The
[receipt](receipts/openai-regex-replay-review-20261022.json) and
[source report](openai-regex-replay-review-20261022.json) record all changed
paths, additions/deletions, exact patch hashes and six qualified native blobs.
The frozen merge diffs match the original ledger path/count sets; the original
PR heads remain intact. No equality between an original multi-commit PR head's
last commit diff and the full merged PR diff is assumed.

The six-file lookaround delta adds the recursive pattern-removal behavior,
Chat/Responses tool assertions, normalizer assertions and an example. The full
immutable normalizer was also read. Native `openai_schema` follows its escape
and character-class state, recognizes all four lookaround prefixes, traverses
schema-bearing children and changes only the provider copy. Actual native body
assertions inspect both APIs' function-tool and structured-output schemas:
unsupported patterns and `propertyNames` disappear, authored schemas and
literal default data remain exact, and ordinary/noncapturing/escaped/class
patterns remain exact. Separate actual stream assertions check compatibility
warnings through Responses and Codex; another assertion keeps unrelated
gateway constraints unchanged. The existing native nesting bound is retained.

Both four-file search deltas were read separately. Their new converter
validates a JSON result against the existing search output schema before
reconstructing a completed `web_search_call` for `store:false`. The full
immutable output schemas were read, including optional query/queries, nullable
page/find fields, URL/API sources and stripping unknown fields. Native replay
performs the same shape checks and action conversion; non-JSON or invalid
results cannot become successful reconstructed calls.

Actual native assertions cover both hosted variants with custom names, explicit
provider item identity, search query/queries and cleaned sources, page/find
wire actions, stored item references and ordered text surrounding the result.
The invalid-result fixture asserts empty input and a warning. Actual HTTP
fixtures generate search output, serialize and restore it as protocol messages,
then send a second request and inspect the reconstructed provider call and
absence of warnings. Both streaming-origin output and JSON-origin output are
covered; the latter loops over both hosted variants. The existing native
privacy default remains `store:false`; both explicit source storage modes are
covered. Later Azure namespace work in #22475 remains pending separately.

The report binds these assertions to successful qualified Adam 18 executions
and source `95fde1aedb94ae28360b797cb08ec44f8d270bb5`. The relevant parser and
visitor/test blobs are qualified at that immutable source; later Mistral-only
Chat dispatch changes do not establish new qualification for other behavior.
No new tests, builds or provider calls were run for these dispositions.

These three receipts cover their complete source deltas. They do not close
#22330's missing batch-result path, #22475's Azure namespace plumbing, the
recursive-reference edge cases in #21678/#21913, or the full media/provider,
consumer and release contracts. Release fields remain null. No frozen
collection, existing queue, or review/shipping watermark changes.
