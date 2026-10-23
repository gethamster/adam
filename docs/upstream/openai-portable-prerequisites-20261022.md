# Remaining reviewed OpenAI implementation prerequisites

Thirteen additional complete immutable source patches have been read. Every
one remains pending for the concrete portable gap or qualification requirement
in the [source report](openai-portable-prerequisites-20261022.json) and
[partial receipts](receipts/openai-portable-prerequisites-20261022.json).
No provider/module absence is treated as inapplicability. Full source review
alone does not close a row whose implementation or evidence is incomplete.

The report records all changed paths and exact patch hashes, verifies the
frozen ledger path/addition/deletion sets, binds existing native behavior to
qualified source and assigns every reviewed pending identity to a concrete
implementation scope. The following scopes are unassigned; Root can assign
them without rediscovering the reviewed source requirements. Shared model
vocabulary and Responses edits require explicit ownership coordination.

| Implementation scope | Frozen rows | Concrete remaining work |
| --- | --- | --- |
| Speech request/result and OpenAI transport | #21081 | Native speech API lifecycle, speed/instructions forwarding, absent-speed omission, provider speed precedence and top-level fallback. |
| Custom tool request/stream/replay vocabulary | #21353 | Preserve truncated custom input and terminal length as well as ordinary function calls; coordinate later raw-delta/UI encoding source review. |
| Explicit strictness and output-schema/result projection | #15889, #22209 | Preserve default false and explicit true; custom outputs, output-schema scalar shaping and cache-breakpoint result segments. Reuse existing harness output-schema metadata. |
| Azure OpenAI Chat/Responses and namespace projection | #21178, #22475 | Native Azure API foundation, Chat reasoning-summary omission/warning and Azure item identity under stored/stateless replay. Generic compatible Chat does not supply the missing Responses contract. |
| Exact ultrafast request qualification | #21883 | Native validator accepts the tier; qualified fixtures still need the source's exact tier/model/body assertions across both APIs and response modes. |
| Decisions request/result and OpenAI endpoint | #22287 | Native answers/probabilities/usage and image-input transport; forward each supported image-detail value and omit absent detail. |
| Hosted-search named tool choice | #23452 | Resolve the named provider tool and emit the hosted wire type for both search variants; preserve function choices and existing context/location settings. |
| Transcription request/result and OpenAI transport | #23589 | Language extraction from codes/names/sole-entry fallback, unsafe-name controls and language retention with diarized segments. |
| Exact recursive root-reference normalization | #21678, #21913 | Preserve the frozen source's unresolved/empty-name root behavior; test both definition keywords, escaped names, nested references and genuine intersections. |
| OpenAI batch lifecycle/result stream | #22330 | A successful batch envelope can contain a failed/incomplete hosted result. Preserve error status/tool identity without corrupting independent later results. |

The API foundations require their full introducing source groups before
implementation. These correction patches cannot substitute for that review.
The smaller recursive-reference, forced-choice and tier-qualification scopes
can proceed independently once their existing native-file owners and shared
target leases are assigned. The report names actual existing native paths;
it does not invent new public module names or build targets.

Several native portions are already qualified. OpenAI ordinary function
errors become JSON `error` objects, while successful text/JSON remain intact;
those actual assertions also pass in the separate fresh classifier target.
Google body assertions preserve error JSON, explicit denial and serialized
schema-reference content. Existing schema fixtures exercise normal recursive
root/nested expansion and preserve intersections. Existing search fixtures
exercise statuses, stored/stateless replay, custom names and actual second
HTTP requests after serialization. These portions are retained, not rebuilt.

Three examples explain why full rows remain pending. For recursive roots,
this valid JSON witness is left wrapped by the frozen source's `(.+)` local
reference matcher, but Adam's `split_once` accepts the empty definition name
and expands it:

```json
{"allOf":[{"$ref":"#/definitions/"}],"definitions":{"":{"type":"object"}}}
```

That difference is a static source finding; its missing native RED has not
been executed. For forced hosted search, the existing named-choice branch
always emits `{"type":"function","name":...}`. For the v5 replay backport,
the source explicitly tests `providerOptions.azure.itemId`; the native
Responses converter reads only the `openai` namespace. Ordinary direct OpenAI
success cannot establish either absent behavior.

Existing harness tools already retain `output_schema` on `ModelTool`. The
remaining #22209 work is threading the relevant contract into advertised
provider specs and result projection, not creating another authoring schema
store. Likewise, accepting `ultrafast` in the validator is source evidence,
but another tier's passing fixture is not execution evidence for its exact
new request case.

No new builds, tests, providers, credentials or caches were used for this
prerequisite report. Existing successful qualification hashes corroborate
only the native portions described. Every partial receipt retains pending
status with null implementation/release fields. Frozen identities and all
collection/review/shipping watermarks remain unchanged.
