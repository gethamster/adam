# Native external-harness prerequisites

Five early frozen AI PRs remain pending after complete immutable source review:
#20989, #20964, #21190, #21191 and #21230. Their 23 changed files reconcile
exactly with the frozen ledger's paths, additions and deletions. The
[source report](harness-foundation-review-20261022.json) binds complete patch
hashes and the inspected native blobs at Adam
`34559198a472869559ebb1aa1259498a9744a147`; the
[partial receipts](receipts/harness-foundation-review-20261022.json) preserve
each whole PR as pending. No native code or execution evidence is added.

Native `adam-harness` implements the Eve tool-loop. Native `adam-acp` serves ACP
sessions by translating them onto the public Adam client session API. Those
implementations do not establish client adapters for external OpenCode, Pi or
Claude SDK bridge sessions. The missing external-harness foundation remains
portable implementation work.

The next owners can take these concrete scopes in dependency order:

| Dependency | Native ownership | Complete source contract and required qualification |
|---|---|---|
| Jailed canonical paths, then Pi consumer (#20989) | `adam-sandbox-shell` coreutils/interpreter/jail and native external-harness/Pi path adapter | Managed shell has an empty protected PATH and no registered realpath/readlink. Add a native jailed canonical-path operation before the consumer. Preserve chained symlinks, missing write suffixes, trailing spaces and internal/trailing newlines; reject invalid UTF-8 before file access and escapes before reads/writes/edits/find/grep. Upstream seeds only missing realpath, preserves a caller-supplied command and sandbox lifecycle, and uses framed base64 rather than lossy log decoding. Its grep path assertion explicitly substitutes grep while running real canonicalization. Preserve the native cap-std jail rather than adding a host-binary fallback. |
| External bridge session/settings/reconnect, then OpenCode (#21190) | New native external-harness client/bridge boundary, supported sandbox process transport and owning session consumers | Forward maxElapsedMs/initialDelayMs/maxDelayMs on both spawn and reattach. Separate established-connection retry from startup timeout and preserve caller token/endpoint headers. Qualify controlled disconnect, backoff/window exhaustion and both construction paths; permanent process/endpoint loss must not masquerade as recovery. Source defaults are 30 seconds, 50 milliseconds and 2 seconds. Sandbox file persistence is a separate invariant. |
| Bridge permission ownership/modes (#21191), after external bridge | External OpenCode permission adapter and native authorization boundaries | Retain inactive-tool and authored-approval checks. Missing/allow-all mode accepts the provider permission request before external-path filtering; restrictive modes canonicalize existing ancestors while retaining missing suffixes. Real source fixtures accept canonical workspace and dot-prefixed children and reject an escaping link. Native network allow-all does not implement this provider contract, and sandbox jail limits remain authoritative. |
| Consumer display projection (#20964), after external bridge stream contract | External-harness stream adapter and shared complete/streaming projection helper | Strip a real workdir path only in the consumer projection. Preserve embedded `.github/workflows`, `origin/workcell`, repeated `origin/work/work/foo` and a prefix crossing chunk boundaries. Exact workdir becomes dot before whitespace, quote or shell delimiters. Keep preceding-character and incomplete-prefix state per call, flush at end and leave actual execution/history values intact. The source fixture combines split `.github/wor`+`kflows` with a genuine `/wo`+`rk/a.ts`; unchanged generic tool data does not prove this projection. |
| Claude host-tool/MCP registration and schema round-trip (#21230), after bridge foundation | Native Claude SDK client bridge, host-tool registration/validation and existing native schema helpers | Preserve root/nested open objects by default, reject extras for additionalProperties=false, and recursively validate typed catchalls without applying them to declared fields. Cover arrays, unions, nullable fields, required/type constraints and invalid-schema fallback. Source uses a real linked MCP pair: listTools advertises typed extras, valid inputs reach the handler exactly once unchanged, invalid inputs never reach it. Native tool-set assembly preserves JSON schema, but that fact does not qualify an absent external registration consumer. |

Each source delta includes its tests, metadata and examples or documentation
where changed. No live provider, external service, heavy build target or cache
was used. These five source reviews add evidence to the exhaustive unfinished
queue; they complete no implementation, release or historical catch-up gate.
