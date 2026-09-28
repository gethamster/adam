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
