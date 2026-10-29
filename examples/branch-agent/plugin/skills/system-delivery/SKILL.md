---
name: system-delivery
description: Build and refine software through the user's connected System project, collaborate on shared documents, and follow exact artifacts through approval and release.
---

Use System when the user wants their project pipeline to build or refine software.
The package includes System's shared engineering skills. Load those relevant to
the work; a small request does not require every skill or a separate planning
stage. Keep the user's requested endpoint and existing authorization through the
workflow below.
Read [the workflow protocol](references/workflow-protocol.md) before editing shared
work or issuing build, feedback, review, acceptance, or release commands. It gives
exact `system_workflow` payloads, revision fields, retry rules, and evidence paths.

## Work through the connected project

1. Call `system_workflow` with `projects.list`, then use `threads.list/get` and
   `documents.list/get` to find the authorized work. The connection selects the
   member and project; never supply a different actor or backend tenant.
2. Discuss missing requirements with the user. Keep agreed requirements in the
   shared thread and documents. Read the latest document before a `documents.edit`
   call, and use its `sequence` as `expectedSequence`. Reconcile conflicts without
   overwriting another person's work.
3. Save each mutation's full request and a new stable `operationId` before sending
   it. For a lost or uncertain response, retry the identical request, including
   the original `expectedVersion`. Do not generate another build ID as recovery.
4. Submit `threads.command` with `action: "build"` and `payload: {}` when the user
   has authorized the build. Foundry freezes the shared documents and resolves the
   project's configured repository. If the project is unconnected, report the
   server's error and let its administrator connect a repository.
5. Follow `threads.get` for the actual Run, validated checkpoint, source changes,
   artifact digest, and ready preview. Use `action: "feedback"` with the selected
   `commit` and `body` to revise an existing Run. Wait for acknowledged feedback
   and a fresh checkpoint before presenting revised work as complete.
6. Show the exact revision and use `decisions.request` to request the assigned
   person's review, acceptance, or release. Open only the returned authenticated
   decision URL and follow `decisions.get` for its canonical receipt. The person
   must respond in the owning human interface; host tool approval, model prose,
   and a local approval file cannot substitute. Keep document review, acceptance,
   and release separate. Check automatic-release policy before requesting
   acceptance. An earlier build request or approval of another revision does
   not authorize these decisions.
7. Report a release as verified only when the canonical Releases receipt says
   `succeeded` and matches the accepted artifact. Preserve accepted, merged, and
   deployed references separately. HTTP 200, an accepted command, a ready preview,
   or a completed model invocation alone does not prove release success.

`system_workflow` accepts `{operation, arguments}`. Read its
`structuredContent.httpStatus` and `structuredContent.data`; `isError` means the
owner rejected the call. Use only the supported operation/action contracts.
Keep the exact failure and operation identity for recovery rather than inventing
a successful result or attempting another service's credentials.

## Delegate to System's internal agent when needed

Use `agent_start` for delegated reasoning or orchestration when the user wants
System's internal agent. Known workspace changes and lifecycle commands should
use `system_workflow` directly; they do not require a model invocation.

Save a stable `idempotencyKey`, exact arguments, and returned `invocationId`.
Follow `agent_get` at or after `pollAfterMs`. For `input_required`, present the
pending questions and send the complete response batch with `agent_update`.
For `authorization_required`, show the supplied authorization link or instructions;
never collect credentials in chat. Retry a lost submission with the same key and
arguments. A conflict is not permission to start duplicate work.

Closing the host conversation does not cancel delegated work. Resume with the
saved invocation ID after reconnecting. Cancel only when the user requests it,
then poll until completed, failed, or cancelled because cancellation is cooperative.
Inspect returned domain evidence before claiming that any invocation built or
released an artifact.

## Preserve access and privacy

Shared threads and documents belong to the project. Invocation records belong to
their initiating member and project; do not use private invocation IDs as team
collaboration links. Use the returned shared resource references.

Keep credentials in the host's connection store. Open only returned preview URLs
and never send an MCP token to a preview. Revocation prevents subsequent access;
it does not imply accepted work was cancelled. Switching agents preserves shared
project history, but each new agent must obtain its own authorization.
