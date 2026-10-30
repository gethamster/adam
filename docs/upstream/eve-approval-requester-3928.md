# Approval requester identity: Eve #3928

This batch ports the portable behavior of [vercel/eve#3928](https://github.com/vercel/eve/pull/3928), merged at `5181b14f055d340d08da1e63b3b81371cdca0fa2`. The review includes all fourteen changed paths and all three commits: `144c3ec8777553aaa850d7158e15655c9f964593`, `c44ffca2c3dc9f12379e441919d9977915062147`, and `b966319417e2ec30637599a7569cd586fbffbb9c`.

The cohesive [approval cohort](eve-approval-group-a.md) passed local qualification: eighteen focused commands with 216 passing test executions, followed by twenty-four instrumented binary invocations with 1,037 passing executions across nineteen native objects. All thirteen complete source functions exceed 80% line and code-region coverage; `authorize_candidate` covers 109/109 executable lines and 128/130 regions. Strict all-target Clippy passed for eight affected packages, and workspace formatting passed. Protected PR230 merged the qualified source as `8f1527e0` after all nine required checks; [immutable Adam 0.1.27 and the published/installed System 0.1.11 consumer](releases/v0.1.27.json) now bind the [complete adapted receipt](receipts/eve-approval-group-a-completion.json). These release proofs add no live approval-policy canary or scheduled Horde qualification.

Before the requester implementation, six persistence assertions failed because the original caller was absent, while two absence/legacy controls and an actual legacy response-policy callback passed. Final qualification includes the requester regressions and the cohort's later authority and recovery behavior.

## Native behavior

`PendingInputBatch.requester` captures the narrow `SessionAuthContext` when a batch parks. The active authenticated context takes precedence; absent or null active auth falls back to the session's current auth. An explicitly anonymous caller remains unattributed. The projection contains the verified principal fields and attributes, without token providers, context containers, headers, or credential maps.

Batch rewrites retain that captured value. Deserializing an older batch defaults the missing field to `None`. Response authorization looks up the batch containing the exact request ID and supplies its requester as `ApprovalRequest.principal`; it continues to supply the separately verified respondent as `ApprovalResponseContext.responder`. Neither a later caller nor the session initiator replaces the requester.

The durable name remains `requester`; the public policy field is `principal`, matching the second upstream commit. Session, request, call, candidate, and durable-run identifiers are unchanged.

## Complete source disposition

| Upstream path | Native adaptation and behavioral evidence |
| --- | --- |
| `.changeset/hitl-requester-responses.md` | Native behavior and protected integration are qualified; the exact component and System consumer evidence is bound in `releases/v0.1.27.json`. |
| `docs/tools/human-in-the-loop.md` | Updated native guide and compiled backing example in `docs/snippets/src/tools/overview.rs`; the example checks authenticator, issuer, principal type, and ID. |
| `packages/eve/extension-contracts/compatibility/connection/v30.ts` | Existing native connection callbacks remain valid; `connection_tools_approval_tests.rs` additionally checks that remapping preserves principal and responder. |
| `packages/eve/extension-contracts/compatibility/dynamicTool/v58.ts` | Existing native dynamic callbacks remain valid; `dynamic_tool_lifecycle_parity_tests.rs` retains callbacks that ignore the new field. |
| `packages/eve/extension-contracts/compatibility/tool/v61.ts` | The actual old-field callback in `approval_requester_legacy_policy.rs` remains compatible across serialized recovery; existing authored-definition compiler tests cover static request/response policies. |
| `packages/eve/extension-contracts/reports/connection/v31.json` | Native compatibility adaptation below; no TypeScript-generated report hash is reused as Rust proof. |
| `packages/eve/extension-contracts/reports/dynamicTool/v59.json` | Native compatibility adaptation below; the cold replay test invokes the imported native factory's response callback with distinct principal/responder values. |
| `packages/eve/extension-contracts/reports/tool/v62.json` | Native compatibility adaptation below; the public `adam::approval` facade and compiled requester-policy example cover authored Rust access. |
| `packages/eve/src/approval/definition.test.ts` | Typed policy tests, compiled public example, and existing authored-definition compiler regressions cover the public context and unchanged input/default behavior. |
| `packages/eve/src/approval/definition.ts` | `adam-definitions/src/approval.rs` adds optional `principal`; `adam/src/approval.rs` exposes the response-policy authoring types. |
| `packages/eve/src/compiler/extension-compatibility.ts` | Native package/loader contract assessed below; unrelated upstream epochs are not skipped or declared implemented. |
| `packages/eve/src/harness/approval-delivery-coordinator.test.ts` | Persistence, actual callback, typed multi-batch/absence, and actual ToolLoop plus Engine/SQLite checkpoint/reopen tests in the harness and session test suites. |
| `packages/eve/src/harness/approval-delivery-coordinator.ts` | `authorize_candidate` supplies the request-specific captured principal while retaining the candidate's verified responder. |
| `packages/eve/src/harness/pending-input-batches.ts` | Creation captures requester; serde defaults preserve old batches; request-ID lookup and batch rewriting preserve original attribution. |

## Native compatibility contract

Adam's native authored modules are statically linked into the consuming binary (`adam-compiler/src/loader.rs`, `adam/src/link.rs`). `adam-build/src/codegen.rs` emits native `ExtensionPackage` constructors; the native distribution contract remains format 1 with extension/tool capability requirements 1 (`adam-definitions/src/extension.rs`). The callback context is neither a serialized package member nor a separately loaded Rust binary ABI. Consumers rebuild their callbacks with the SDK.

Adding an optional callback-context field therefore requires updating direct context-construction literals and exhaustive destructuring patterns (or using `..`), but does not change the native package metadata or durable-session format. Old callbacks that read existing fields without exhaustive destructuring continue to compile and execute. Adam's existing discovery compatibility epochs are preserved; copying upstream's 62/59/31 numbers would imply unrelated unported compatibility steps. This does not claim stable binary compatibility for an already compiled Rust callback library.

The static authored-policy, dynamic cold-rebind, connection-remapping, legacy callback, old durable-batch, and compiled public example regressions passed on the final source. ToolLoop plus Engine/SQLite checkpoint/reopen tests verify original requester recovery and the separate verified responder. Owning authorizer unit tests cover expired or missing candidates; public policy tests cover bounded timeout and the durable authorization-challenge lifecycle. The SQLite journeys use local mock models and the existing durable-session checkpoint/hydration API; live-provider, ingress, scheduled maintenance, and Horde qualification remain outside this local result.

Post-release verification of the final aggregate caller boundary is recorded in the [source map](integration/v0.1.27-source-map.json): attributed-null refusal and subsequent Alice Approve were executed through the owning SessionRuntime and SQLite reopen against released `8f1527e0`. The newly authored test is separate from the released tree and later BatchB production qualification.
