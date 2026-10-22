# Hosted search choice and recursive-schema completion

The full frozen patches [#23452](https://github.com/vercel/ai/commit/2be133ec9d2857a8aa147ec6d6d597b5d35ac105),
[#21678](https://github.com/vercel/ai/commit/4e94782655bfd581ae1e27103cc9d42fa4de0d0d)
and [#21913](https://github.com/vercel/ai/commit/d131a3bb06cf44c33c6826e57c59e71a9a33d12a)
are adapted by this native batch. All 14 changed source file occurrences, complete main
and v5 normalizers, both v5 request consumers and the hosted-tool preparation
helper were read. The [source and qualification report](openai-choice-schema-completion-20261022.json)
binds those immutable sources, native bytes, actual failures and passing
executions. The [complete receipts](receipts/openai-choice-schema-completion-20261022.json)
retain null release fields. Earlier partial reports remain historical evidence.

Both `openai.web_search` and `openai.web_search_preview` now send the hosted
provider type when forced by their declared native tool name, including custom
names. Actual JSON and SSE requests retain search-context and full approximate
location settings without warnings. Prefer `openai.web_search`; the preview
ID remains supported for compatibility, including its existing options. Native
string-ID tool authoring has no JavaScript factory deprecation annotation.

The native adaptation maps only a declared hosted tool with its exact provider
ID. It preserves an ordinary function named `web_search`, as a real HTTP body
assertion verifies, along with unknown names and automatic/none/required
choices. The upstream helper reserves literal provider names more broadly;
this batch preserves existing native function identity and does not claim
identical behavior for undeclared reserved names. Existing hosted replay-name
resolution is untouched.

Recursive schemas still unwrap nested singleton reference `allOf` wrappers and
expand supported local object definitions at the root. Root references now
preserve empty encoded names or names containing ECMAScript line terminators, matching the full
source reference syntax. Escaped slash/tilde, quoted, backslash and Unicode
names remain supported. Tests preserve dangling/external/boolean root
references, intersections and sibling constraints, root overlay precedence,
all schema-bearing traversal positions and literal default data.

Actual HTTP fixtures send function-tool and structured-output schemas through
both Chat and Responses using JSON and SSE transports. Assertions inspect
root object expansion, nested direct references, required fields, minimum
length and additional-property constraints, default data and legacy strict
flags. Authored schemas retain their constraints; normalization changes only
the provider copy. These assertions do not add or certify output-validator
enforcement. Neither source delta changes an Azure-specific consumer, and both
changed provider APIs already exist natively.

Two tests first failed against unchanged production: forced hosted search was
sent as a function choice, and an empty root definition key was expanded. The
final new target and relevant existing schema/search/JSON controls pass;
strict package Clippy passes. The report records exact ordinary and
instrumented executions separately. No live provider call was used.

All mapped added executable lines and the complete changed schema-rewrite
function are covered. The full enclosing request-preparation function includes
its legacy closures and exceeds 80% line coverage; its remaining uncovered
legacy closure is disclosed. The report separately retains lower unrelated
whole-Responses-file coverage and unmapped added comments/formatting. It makes
no branch or whole-workspace claim.

The raw assigned base's ledger check fails on an inherited null implementation
binding for Eve #3596. With Root's authorized canonical receipt as a temporary
overlay, the full explicit-path native ledger check passes. Only that receipt's
implementation commit differs; its exact base bytes were restored afterward.
The report retains both results and attributes the metadata correction to Root.

Qualification reused existing normal and LLVM targets with the owning coverage
wrapper, fresh owned profiles and retained exact test objects. Root's final
lockfile was a test-only overlay and was restored without a lane lockfile
commit. This qualified batch is now included in the corrected 19 candidate; its worker
source identities remain recorded in the report and canonical integration is
bound by the source map and receipts. Root retains consumer and release qualification; no frozen collection
field, review/shipping watermark, version or release claim changes.
