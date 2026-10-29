# External-agent workflow protocol

Use `system_workflow` to operate directly on the connected member's Foundry project. The tool accepts `{operation, arguments}` and returns the owning API result under `structuredContent.data`, with its HTTP status under `structuredContent.httpStatus`. A non-2xx result sets `isError`; an accepted command does not prove that a build or release succeeded.

The examples below are JavaScript request objects. `thread` means the latest successful `threads.get` result, `document` means the latest successful `documents.get` result, and `reviewerId` means the UUID of the person being asked to review. Replace the illustrative operation IDs with newly generated, persisted IDs before first submission. No caller supplies an actor, organization, backend tenant, repository path, or service credential; the connection and owning service resolve those values.

## Read state and preserve operation identity

Read the project with `{operation: "projects.list", arguments: {}}`. Read a thread with `{operation: "threads.get", arguments: {threadId}}`, and a document with `{operation: "documents.get", arguments: {documentId}}`. Lists and projections already enforce project scope and the current member's permissions. A missing object or field does not authorize a broader search through another project.

Persist every mutation's full request before sending it. `operationId` accepts 1–128 ASCII letters, digits, colons, hyphens, underscores, or periods. Preserve the exact ID, action, payload, and `expectedVersion` when a response is lost or the server asks to reconcile. Reusing the ID with changed arguments causes a conflict. A completed command retry returns the current thread projection rather than creating a second command.

Read the thread again to follow the existing Run. On an uncertain submission, retry the original command with its original arguments; do not create another build or silently replace the ID. If the server says the previous operation is still being reconciled, wait and retry that operation. For a definitive stale-version rejection, read current state, resolve the conflict with the user, and submit the intentionally revised command with a new ID.

Use `expectedVersion: thread.version` on a new thread command. This is the thread's integer resource version, not a document version, validation ID, commit, or displayed revision number. For `documents.edit`, use `expectedSequence: document.sequence` with `find`, `replacement`, `documentId`, and `operationId`; the server performs the edit through the existing collaborative document owner. A text conflict requires rereading and reconciling, not a whole-document overwrite.

## Request and record document review

Request a review of a document attached to the thread:

```js
const request = {
  operation: "threads.command",
  arguments: {
    threadId: thread.id,
    operationId: "request-review-20261002-01",
    expectedVersion: thread.version,
    action: "request_review",
    payload: {
      artifactId: document.id,
      reviewerId,
      version: document.version
    }
  }
};
```

Foundry verifies the requester's document-edit permission and the reviewer's approval permission, then creates an immutable checkpoint. Read the returned thread's `records.artifacts` entry and its `reviews` again to identify the assigned document version and reviewer. Do not infer eligibility from a display name or submit a review on another person's behalf.

Request the assigned person's decision on the current document version. The
external credential proposes the action; it cannot submit the human response:

```js
const request = {
  operation: "decisions.request",
  arguments: {
    threadId: thread.id,
    operationId: "review-20261002-01",
    expectedVersion: thread.version,
    respondentId: reviewerId,
    expiresInSeconds: 900,
    action: "review",
    payload: {
      artifactId: document.id,
      version: document.version,
      decision: "approved",
      comment: ""
    }
  }
};
```

Use `decision: "changes_requested"` and a nonempty `comment` of at most 4,000
bytes to propose requested changes. The assigned person must approve or decline
that exact proposal through the returned authenticated `decisionUrl`; only that
human response can apply their review. Host tool approval, model prose, and local
files do not establish it. Poll `{operation: "decisions.get", arguments:
{decisionId: result.id}}` for the owning receipt. An edit makes an old review
insufficient for the new version. Required document reviews remain separate from
preview acceptance and release; requesting a decision cannot create missing
reviews or alter release policy.

`decisions.request/get` require a Foundry version implementing standalone external
challenges. A gateway advertisement alone does not establish server availability.
Report unsupported operations honestly. Expiry accepts 60–3,600 seconds, default
900. Persist and retry the identical proposal to recover the original challenge
across a lost response or replacement connection. Changed inputs conflict with
the original operation. Never call a browser human-response endpoint with an
agent credential. A Foundry browser link remains partial host qualification;
embedded authenticated human controls must be demonstrated separately.

## Start a build and inspect its artifact

After agreeing on the work and completing any pending artifact reviews, submit:

```js
const request = {
  operation: "threads.command",
  arguments: {
    threadId: thread.id,
    operationId: "build-20261002-01",
    expectedVersion: thread.version,
    action: "build",
    payload: {}
  }
};
```

The build freezes the thread's authorized document checkpoints and submits the resulting objective through the project's configured repository connection. The payload does not select a repository, model credential, or arbitrary objective. Edit the shared documents before building. Once the thread has a Run, use feedback to revise that Run; a different build ID does not create an authorized second Run on the thread.

A project with `executionConfigured: false` can hold shared work but cannot start an agent or Run. The owning API rejects execution with `Connect a repository to this project before starting an agent or Run.` Report that actionable failure and let the administrator configure the project's connection. Do not fabricate a successful build or supply private backend identifiers as a workaround. Missing pipeline/service configuration can separately return an unavailable result.

Refresh `threads.get` while work progresses. Inspect these authoritative fields when they are returned:

| Purpose | Thread result path |
| --- | --- |
| Existing Run identity | `runId` |
| Signed validated revision | `backend.checkpoint.payload.commit_sha` and `.validation_id` |
| Validation checks | `backend.checkpoint.payload.passed_checks` |
| Preview identity and content | `backend.preview.preview_id`, `.artifact_digest`, `.state`, `.url` |
| Frozen source documents | `executionArtifactVersions` or `backend.artifactVersions`, with `documentId`, `version`, `checkpointId`, and `sequence` |
| Source change evidence | `backend.changes.head_sha` and `.files` |
| Projected artifact revisions | `lifecycle.versions[]`, with `id`, `commit`, `previewId`, `artifactDigest`, and `artifactVersions` |

Inspect changes only when `backend.changes.head_sha` matches the selected commit. Open only the returned preview URL; never send the MCP bearer token to that URL. A reused preview port or a historical artifact card does not establish the currently running content. Before presenting an active preview, require its state to be `ready` and its `commit_sha` and `validation_id` to match the current checkpoint. Missing evidence means the artifact is not yet qualified for that claim.

## Request changes to an existing Run

After discussing the requested change against the current revision, submit:

```js
const request = {
  operation: "threads.command",
  arguments: {
    threadId: thread.id,
    operationId: "feedback-20261002-01",
    expectedVersion: thread.version,
    action: "feedback",
    payload: {
      commit: thread.backend.checkpoint.payload.commit_sha,
      body: "Add the agreed empty-state action and preserve keyboard navigation."
    }
  }
};
```

`body` must contain 1–32,000 bytes of meaningful feedback. Foundry verifies the selected commit, freezes the current document versions, and finds the actual implementation worker. It rejects stale revisions and ambiguous or unavailable workers. After a verified release, Foundry may recognize the selected released predecessor through canonical merge evidence; the caller must still use the returned selected commit rather than inventing a merge mapping.

Wait for the feedback acknowledgment and a fresh validated checkpoint. While `backend.inputsPending` is true, the previous artifact is not evidence of the newly requested work. Do not submit overlapping feedback or accept/release revised inputs before that validation finishes. A feedback receipt alone does not prove the source changed, the preview refreshed, or a release succeeded.

## Accept the exact preview and release it

Present the current commit, validation, preview, artifact digest, and source
versions. Request acceptance from the selected authorized person after current
document review requirements are met:

```js
const request = {
  operation: "decisions.request",
  arguments: {
    threadId: thread.id,
    operationId: "accept-20261002-01",
    expectedVersion: thread.version,
    respondentId: reviewerId,
    expiresInSeconds: 900,
    action: "accept",
    payload: {
      commit: thread.backend.checkpoint.payload.commit_sha,
      validationId: thread.backend.checkpoint.payload.validation_id,
      previewId: thread.backend.preview.preview_id,
      artifactDigest: thread.backend.preview.artifact_digest
    }
  }
};
```

Open the returned decision URL and poll its ID through `decisions.get`. Foundry
requires all four values to match the current ready preview and rechecks source
versions, human authority, and project policy at admission. It signs acceptance
itself; the caller never creates or signs checkpoint or acceptance evidence. A
changed revision requires a fresh human decision. Automatic release policy may
initiate promotion after acceptance when the human has release permission; check
the canonical receipt and current thread before requesting a separate release.

For an explicit release, reread the accepted thread and current policy, then
request the assigned person's release decision using the returned acceptance:

```js
const request = {
  operation: "decisions.request",
  arguments: {
    threadId: thread.id,
    operationId: "release-20261002-01",
    expectedVersion: thread.version,
    respondentId: reviewerId,
    expiresInSeconds: 900,
    action: "release",
    payload: {
      acceptanceOperationId: thread.backend.acceptance.operationId
    }
  }
};
```

The acceptance reference comes from `backend.acceptance.operationId` (also
projected as `acceptanceOperationId`); it is not a validation ID, signature, or
release operation ID. The assigned human responds through the authenticated
decision URL; the agent observes its canonical receipt. Foundry rechecks exact
acceptance, current source versions and reviews, authorization revision, and
expected main head. Changed main or policy requires reconciliation and fresh
acceptance, not weakened checks. `approved` or `admitted` means the action is still
being completed; a challenge's `completed` receipt does not by itself establish a
successful release.

Follow `threads.get` for `backend.release`, which preserves the canonical Releases receipt. A verified release needs `backend.release.state === "succeeded"` and its `commit_sha`, `validation_id`, and `artifact_digest` bound to the accepted revision. The frontend derives `lifecycle.release.status === "verified"` from matching evidence. Preserve returned release/merge identities and deployment details; do not invent a universal deployment URL field. `backend.mergeCheckpoint` may describe a separately validated merge commit, and Foundry reconciles that lineage with the accepted artifact. Keep accepted, merged, and deployed references distinct when reporting them.

A ready preview, accepted decision, `phase: "review"`, HTTP 200, or successful invocation alone does not prove production delivery. If the receipt is pending, failed, missing, or inaccessible, report that state and retain the operation ID for recovery.


This protocol mirrors Foundry `docs/agent-workflow-protocol.md`. Update both copies when the owning command contract changes.
