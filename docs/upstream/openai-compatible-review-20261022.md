# Compatible-provider content, files, images and ordering review

The full immutable patches for #21857, #22466, #23403, #23405, #23566 and
#23568 have been read, including every changed test, snapshot, example and
shared utility. This historical review predates the completed #21857 multipart
port; see the [current qualified contract](../reference/upstream-model-ports.md#multipart-tool-results-deepseek-and-compatible-chat)
and its [completion receipt](receipts/multipart-tool-content-completion.json).
The other five remain pending. The
[source report](openai-compatible-review-20261022.json) binds every source
path/patch hash to the frozen merge identities and records four concrete native
implementation scopes. The [partial receipts](receipts/openai-compatible-review-20261022.json)
retain null implementation/release fields. No missing provider is classified
inapplicable.

#21857 requires both the explicit compatible-Chat multipart capability and its
lossless default. Upstream defaults to JSON-stringifying the complete content
value. Native `tool_result_text` instead joins text with attachment placeholders;
`OpenAiChatModel` also rejects tagged tool-result files before conversion.
This is earlier omission evidence, not just a missing opt-in flag. Implement
chat-only capability plumbing and the full text/image/video/audio/PDF conversion
and unsupported-kind rules without globally relaxing other provider guards.
The source explicitly keeps the setting out of legacy completion models.

#22466 depends on that multipart scope. Native `TaggedFileData::Reference`
already exists and can retain a provider-keyed value. The missing compatible
projection currently returns no file source for that variant and requires
materialization instead of emitting `file.file_id`. Reuse the typed reference;
resolve the configured provider name, including hyphens, independently from
camelCase options; preserve part metadata and missing-provider errors. Source
assertions cover user image/PDF and multipart tool references in JSON and SSE.
The upload API in the examples remains a separate applicable native foundation.

#23403 requires native generation/edit image request and result APIs, ordered
URL/base64/mixed results, base64 precedence, cancellation and download failures.
The actual source tests also cover private URL/redirect rejection, same-origin
configured self-hosted downloads and foreign-origin credential isolation.
A language-model client with redirects disabled does not supply that API.

#23405 is a broader v6 backport, not a duplicate. Its nine files add shared
`getFromApi` URL-validation options, redirect behavior, full test deltas and a
new header sanitizer as well as image behavior. Preserve the omitted/false
validation compatibility path, separate trusted and credentialed origins,
sanitized first-hop headers, independent header snapshots and cross-origin
removal of every caller header except User-Agent. Do not reattach credentials
when a later redirect returns home. Only 301/302/303/307/308 are redirects;
300/304 remain final. Begin redirect-body cancellation without blocking on a
cloned response branch. Keep redirect limits, custom fetch/abort seams and
per-hop target checks. All these source requirements remain applicable work.

#23566 and #23568 change JSON result order in compatible/Groq/Alibaba clients
and derived Cerebras/Zai assertions. Native common parsing already emits
reasoning before text then tools, but reviewed Groq fixtures assert presence,
not the complete result-array order across all those providers. Keep both rows
pending for exact native ordering controls and applicable missing provider
projections. Main Groq retains its JSON-response-tool text-suppression condition;
the v6 Groq patch has no such branch. The snapshots were read separately and
are not treated as equality or completion evidence.

The report records existing native source and fixture evidence at qualified
Adam 18 source. No absent API or missing content/reference/image/order witness
is claimed executed or failing. No new test, build, cache or provider call was
used. Every implementation scope names existing native files and explicit
prerequisites; shared parser/model/HTTP ownership requires Root coordination.
Frozen identities, the existing queue and all collection/review/shipping
watermarks remain unchanged.
