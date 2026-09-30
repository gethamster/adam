# Discover in Foundry and Local

Discover's branch agent and Runs server share a network namespace. The branch
agent calls its Runs sidecar at `http://127.0.0.1:8080`; publish ports 3000 and
8080 only on host loopback. Build the `branch-agent` and `adam-runs` Dockerfile
targets together with a persistent BuildKit builder. They share locked Cargo
registry, Git, and architecture-specific compiler caches.

Local identity is an explicit trusted-development configuration. Set:

- `ADAM_LOCAL_MODE=loopback-compose`
- `ADAM_LOCAL_SUBJECT` to the installation's fixed human identity.
- `ADAM_LOCAL_TOKEN` to a random installation access token of at least 32 bytes.
- `ADAM_RUNS_AGENT_TOKEN` to a different random service token of at least 32 bytes.
- `ADAM_RUNS_GRANTS_JSON` to the existing tenant/project/role grant list.
- `ADAM_BROWSER_PUBLIC_ORIGIN` to the canonical isolated HTTP origin:
  `http://foundry.localhost:17300` for Foundry or
  `http://local.localhost:17400` for Local.
- `ADAM_RUNS_DATABASE`, `ADAM_RUNS_ACCEPTANCE_HMAC_KEY`, and the approved project
  repositories as in the ordinary Runs installation.

Do not supply OIDC settings in this mode. The operator enters the installation
access token at `/auth/login`. It is exchanged for an expiring, server-held,
revocable browser session with a host-only HttpOnly, SameSite=Strict cookie.
Distinct hostnames keep these credentials away from each other and from preview
applications on `127.0.0.1`; ports alone do not isolate browser cookies. Plain
`localhost` and `127.0.0.1` browser origins are rejected. Mutating
browser requests require the matching origin and CSRF token. Bearer calls use
that same installation access token and fixed subject; a request cannot choose
its own human identity. Existing tenant, project, role, and repository grants
remain authoritative. The agent's conversation owns the authenticated identity;
model tool arguments do not supply it.

The explicit local mode also permits the private Compose service origins
`http://deliver-bridge:8090` and `http://release:8082`. Other remote cleartext
origins remain rejected. Local preview URLs may use HTTP on loopback. These
options do not change the default Google OIDC/HTTPS deployment. Compose must
not publish local identity services on public interfaces or give Foundry's token
to Local.

The branch agent currently selects Anthropic's `claude-sonnet-5` and reads
`ANTHROPIC_API_KEY`. Provider configuration is independent of local login;
never include the provider key in an artifact manifest or tool output.

Run submissions bind Horde's returned task ID to the idempotency key before
looking for a branch head. Horde may allocate the integrated workspace after
accepting the task. During that interval, the same submission returns HTTP 202
with `state: "initializing"`, the task ID, and its branch ref. Retry the same
key and unchanged body until the branch head exists; the response then becomes
HTTP 200 with `state: "submitted"`. A lost bridge response uses Horde's durable
request receipt on retry, so callers must not invent a new key.

`get_run` exposes the Run branch, head and validated commit, exact preview commit
and image digest, feedback staleness, and release association. A successful
Release response records `built_commit_sha`, `validated_tree_sha`,
`expected_main_head`, `merge_commit_sha`, and `artifact_digest` together with the
Run closure event. The built commit remains the original checkpoint even when
promotion creates a distinct merge commit. Legacy releases without tree/merge
metadata remain readable and show those fields as null.

Feedback delivery selects one idle Horde implementation worker from the project-scoped
Run inspection. The worker must own a succeeded `implement` agent step (or its
follow-up) with a prior attempt. Adam stores that worker binding before sending
the actionable message so a lost response retries the same target and message ID.
Ambiguous or unavailable targets leave feedback pending; it never broadcasts
feedback to planner and reviewer workers.

The browser delivery panel lists only projects covered by the signed-in subject's
current grants. It creates a durable conversation binding with server-owned
Thread and Brief IDs, then the model's `submit_run` selects that conversation's
approved repository. Tool arguments contain the objective and stable submission
key; they cannot select a repository, executor, project, or controller identity.
The initial Eve create request carries `operationId`; subsequent messages carry
`deliveryId`. The host binds each key to its subject, project, path, and complete
payload before dispatch. Reload and uncertain responses reuse the original key.

Fixed same-origin routes under `/browser/v1` provide project discovery,
conversation snapshots, Run events, feedback, acceptance, and promotion. They
forward a server-held module token and the browser cookie to Runs. Runs validates
the cookie, expiry, origin, CSRF token, owner, and current project role on every
operation. Feedback and acceptance bind the displayed commit, validation, preview,
and artifact. Accept preview and Release remain distinct user actions; neither
is a model tool. Mutation receipts persist before effects and uncertain outcomes
are read back by their original business keys, including after a Run head changes.
The existing bearer APIs retain their authorization requirements. Read-only
`GET /adam/v1/conversations/{session_id}?tenant_id=...&project_id=...` on the Runs
sidecar provides the same owner's safe evidence to native acceptance tooling.

Set `ADAM_BROWSER_PREVIEW_ORIGINS_JSON` on the Runs sidecar to the exact loopback
preview origins for that installation, for example
`["http://127.0.0.1:17430","http://127.0.0.1:17431","http://127.0.0.1:17432"]`.
Only current validated previews at these origins receive browser links. Discover
cookies remain isolated on `local.localhost` or `foundry.localhost`; preview links
use `noopener` and `noreferrer`. Unsupported targets are held. The snapshot also
reports sanitized automatic preview phases and holds; publisher settings,
controller diagnostics, signed checkpoint material, and service credentials are
kept private.

`ADAM_LOCAL_SESSION_TTL_SECONDS` is an optional trusted startup setting between
30 and 3600 seconds, defaulting to 3600. Disposable conformance fixtures can use
30 seconds to prove expiry through the public session flow without editing any
product database. HTTP input cannot override the session lifetime.

Discovery publishes successful Run releases to Signals through a durable outbox
backed by its transactional `run.released` event journal. Configure
`ADAM_RUNS_OBSERVATIONS_URL` and `ADAM_RUNS_OBSERVATIONS_TENANT_TOKENS_JSON`
together, with private tenant-scoped credentials kept in installation state.
The fixed `/v1/observations` request uses a stable idempotency key and preserves
its exact body across outages, lost responses, and process restarts. Signals
availability does not block the release decision or deployment.

The observation kind is `discovery.run.released`. Its message is JSON with
`schema_version: 1`, `module: "Discovery"`, the Run's tenant/project/Thread/Brief
identity, reviewed `commit_sha`, `validated_tree_sha`, `artifact_digest`,
`merge_commit_sha`, `expected_main_head`, `release_id`, `idempotency_key`,
`validation_id`, `preview_id`, and `actor_id`. Its `source_ref` is
`discovery:run-release:` followed by SHA-256 of the UTF-8 tenant, project, and
release ID joined by NUL bytes. It is generated from a verified Release result;
acceptance observers do not create this evidence. Historical release events
without verified source identity are held in the outbox as invalid.

Browser review snapshots show the latest 16 mutation receipts and bounded feedback
excerpts, plus the outstanding original mutation. They omit redundant copies of
the full Run inside successful feedback receipts. Only one uncertain mutation
can be active for a browser session, and feedback requests are limited to 8192
bytes. Original request bytes remain durable in Runs for key conflict checks and
reconciliation; the authenticated operator conversation route retains complete
receipts for acceptance evidence. Existing owned conversations can be restored
with read permission; creating work still requires submission permission.

A conclusive stale-checkpoint rejection is persisted as `rejected`. Reload can
acknowledge that terminal result and review a new checkpoint without losing an
uncertain original request. Promotion persists a per-Run intent immediately
before its remote effect; new feedback is serialized against that intent. An
uncertain promotion retains the hold, while an identity-matched conclusive
Release failure or completion clears it.
