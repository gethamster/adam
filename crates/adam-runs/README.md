# Adam Runs API

`adam-runs-server` keeps the branch, feedback, preview, and release view of a Run.
It is independently runnable. A background loop reads Horde's current signed
checkpoint through the private bridge, asks Releases to build its preview, and
records only a matching response. Horde owns branch integration. The separate
`branch-agent` conversational host calls its authenticated lookup API and does
not read the Runs database.

For a native tenant awaiting enrollment, set `SYSTEM_SETUP_ONLY=1` in Runs and
Discovery (`branch-agent`). Runs uses `ADAM_RUNS_BIND` (default
`127.0.0.1:8080`); Discovery accepts `serve --bind 127.0.0.1:17400` (default
`127.0.0.1:3000`). Setup listeners require numeric loopback addresses. Discovery's
setup command accepts only `--bind` and help; worker/invoke commands are denied.

This mode initializes no database, provider, identity, or background workers.
`GET`/`HEAD` `/`, `/healthz`, and `/setup/status` return HTTP 200 with JSON
`status: "setup_required"`, `configured: false`, and `execution_enabled: false`.
All other requests return HTTP 503, even with an authorization header. Status is
not a configured-service readiness claim. Both processes stop gracefully on
SIGTERM or Ctrl-C. Remove the flag (or set it to `0`) and restart with the normal
required configuration to enroll; any other flag value is rejected.

Build the container with the Adam repository as context:

```sh
docker build -f crates/adam-runs/Dockerfile -t adam-runs .
```

The container listens on port 8080, answers `GET /healthz` with 204, and stores
SQLite at `/runs/runs.db`. Mount `/runs` on persistent storage. All data routes
require an OIDC bearer token with a matching explicit grant. Required environment:

| Variable | Purpose |
| --- | --- |
| `ADAM_RUNS_DATABASE` | SQLite path (`/runs/runs.db` in the image) |
| `ADAM_RUNS_OIDC_ISSUER` | Exact token issuer |
| `ADAM_RUNS_OIDC_AUDIENCE` | Exact token audience |
| `ADAM_RUNS_OIDC_JWKS_URL` | HTTPS JWKS endpoint |
| `ADAM_RUNS_GRANTS_JSON` | JSON array of explicit subject/project grants |
| `ADAM_RUNS_BIND` | Optional listen address, default `0.0.0.0:8080` |
| `ADAM_RUNS_HORDE_BRIDGE_URL` | Private Horde adapter URL, HTTPS or Kubernetes service DNS HTTP |
| `ADAM_RUNS_HORDE_PROJECT_TOKENS_JSON` | Map of project IDs to per-project bridge bearer tokens, supplied from a secret |
| `ADAM_RUNS_ACCEPTANCE_HMAC_KEY` | Required STANDARD-base64 32-byte key shared only with Releases |
| `ADAM_RUNS_RELEASES_API_URL` | Private Releases API base URL |
| `ADAM_RUNS_RELEASES_API_TOKEN` | Private Releases bearer token |
| `ADAM_RUNS_AGENT_TOKEN` | Dedicated 32+ byte sidecar lookup token shared with branch-agent |
| `ADAM_RUNS_SIGNALS_PROJECT_TOKENS_JSON` | Optional project-bound Signals token array, paired with action policies |
| `ADAM_RUNS_ACTION_POLICIES_JSON` | Optional exact tenant/project/policy/kind/repo allowlist |

Example grants: `[{"subject":"user-123","tenant_id":"team","project_id":"adam","roles":["contributor","approver"]}]`. Roles are `reader`, `contributor`, `operator`, `approver`, `routine-policy`, and `release`. Reader may inspect a Run, contributor may add feedback, operator may register a Run, approver or routine-policy may accept a ready checkpoint, and release may request promotion. A valid token without a grant has no access. The service verifies the JWT signature, issuer, audience, expiration, and not-before time against JWKS. Internal sidecar lookups use a separate secret and recheck the caller subject against these grants.

The API uses canonical branch refs, such as `refs/heads/horde/run-123`:

| Method and path | Purpose |
| --- | --- |
| `PUT /adam/v1/runs/{run_id}` | Register a Run with `tenant_id`, `project_id`, `thread_id`, `brief_id`, `branch_ref`, `head_commit_sha`, and `idempotency_key` |
| `GET /adam/v1/runs/{run_id}?tenant_id=…&project_id=…` | Read its current head, preview, and feedback |
| `POST /adam/v1/runs/{run_id}/feedback` | Add immutable feedback with `feedback_id`, `target_commit_sha`, `body`, optional `path`/`line`, and `idempotency_key` |
| `POST /adam/v1/runs/{run_id}/accept` | Sign acceptance of the current validated preview after an `approver` or `routine-policy` grant authorizes the actor |
| `POST /adam/v1/runs/{run_id}/promote` | Check current Horde checkpoint and live main, call Releases with signed proof, close only on verified success |
| `GET /adam/v1/runs/{run_id}/events` | Cursor-replay durable Run events (`after`, `limit`) |
| `GET /adam/v1/sync?tenant_id=…&project_id=…` | Inspect imported GitHub contributions and release publication status (reader grant) |
| `POST /adam/v1/sync/{release_id}/retry?tenant_id=…&project_id=…` | Retry publication with a release grant; never rebuild or deploy |
| `PUT /adam/v1/action-intents/{intent_id}` | Signals policy-gated, idempotent Horde Run request |

All write bodies include `tenant_id` and `project_id`; reads use query parameters.
The verified token's `sub` is the feedback actor. Feedback must target a checkpoint
previously recorded as a head, and the response computes `stale` against the
current head. Preview updates preserve the first successful URL for the Run.
When the Horde bridge is configured, feedback is stored first and then sent as an
idempotent `steer` message, with the branch and target commit in `refs`. The
response marks it `delivered`. If the bridge fails, the record remains `pending`
and the API returns 502; repeating the same feedback request retries delivery
without duplicating the comment or Horde message. Without a configured bridge,
feedback remains `pending` for offline use. Horde must verify Git ancestry and
fast-forward policy before publishing a head update. A head update is never itself
proof that a push was safe.

Acceptance input binds `commit_sha`, `validation_id`, `preview_id`, and
`artifact_digest` to the Run. Adam refuses to sign if any value differs from
the current head, its validation, or its ready preview, or if feedback delivery
is still pending. The response `{payload_b64,signature_hex,algorithm}` signs
the exact decoded JSON bytes with HMAC-SHA256 over
`adam-run-acceptance-v1\0` followed by those bytes. The payload includes
tenant, project, Thread, Brief, Run, branch, commit, validation, preview,
digest, `decision: "accept"`, verified actor ID, and server `accepted_at`.
Releases verifies the signature and live source/digest bindings before promotion.
The digest is a complete immutable OCI image reference such as
`registry.example/app@sha256:<64 hexadecimal characters>`. Preview URLs are
private Cloud Run URLs; the Run response labels their `access_state` as `private`.
An authenticated per-Run hostname gateway is still required for browser access
to arbitrary preview software.

Signals intent tokens are configured as
`[{"tenant_id":"team","project_id":"adam","token":"<32+ byte secret>"}]`, with
policies such as
`[{"tenant_id":"team","project_id":"adam","policy_id":"repair","kind":"run","repo":"/registered/repo"}]`.
The PUT body contains `tenant_id`, `project_id`, `thread_id`, `brief_id`,
`kind` (`brief` or `run`), `source_finding_id`, `policy_id`, `objective`, and
`repo`. The intent ID becomes Horde's stable request ID. Both kinds currently
require an existing Brief ID; this endpoint does not create a Brief narrative.
The repo must be an absolute local path registered to the project and mounted in
the Horde controller; external Git URLs are not valid `repo` values here.

## Google browser sign-in

The deployable `examples/branch-agent` host supports Google sign-in for explicitly
invited subjects. Enable it with `ADAM_BROWSER_PUBLIC_ORIGIN` on both the
conversation host and Runs. Set `ADAM_BROWSER_GOOGLE_CLIENT_ID` and
`ADAM_BROWSER_GOOGLE_CLIENT_SECRET` only on Runs. The origin must be an exact
HTTPS origin without a trailing slash, such as `https://adam.example.com`.
Register exactly `<origin>/auth/callback` as the Google web client's redirect URI.
All three Runs settings must be present together; otherwise leave all three unset.

Use `https://accounts.google.com` as the OIDC issuer,
`https://www.googleapis.com/oauth2/v3/certs` as JWKS, and the Google client ID as
the OIDC audience in both processes. Grants use Google's stable `sub`, never an
email suffix. A valid Google identity with no explicit project grant is denied.
Configuration changes, including invitation revocation, take effect after restart.

`GET /auth/login` starts a browser-bound, ten-minute authorization-code flow with
PKCE and a nonce. Runs exchanges the code and verifies the returned identity.
It stores an opaque application session for at most one hour or the ID token's
remaining lifetime, whichever is shorter. State and session credentials are
stored as hashes; the code verifier is held only until the callback. Google
tokens are not persisted or sent to the model. Login admission is bounded to
60 attempts per minute per Runs process.

Cookies are host-only, Secure, HttpOnly, and SameSite=Lax. `GET /auth/session`
returns the invited subject and a session-bound CSRF token with `Cache-Control:
no-store`. A browser client must send that token in `X-Adam-CSRF` and the exact
origin on every Eve write and `POST /auth/logout`. Logout deletes the server
session and clears its cookie. Eve reads authenticate the cookie, and reject a
supplied foreign origin. Eve streams use HTTP/NDJSON; this is not a WebSocket
login policy. A stream already opened is not terminated when a session expires.

The conversation host calls only fixed `/internal/browser/*` endpoints over its
local Runs connection with `ADAM_RUNS_AGENT_TOKEN`. These routes must remain
private. Existing OIDC bearer access remains available and does not acquire
cookie authority. Cookie and bearer callers resolve to the same issuer/subject
identity. Branch-agent enables immutable conversation ownership checks, so a
session ID alone does not permit another invited user to read or control it.
Older conversations without owner metadata are denied when this policy is enabled.
The general Eve framework leaves this opt-in policy disabled by default; other
applications must explicitly call `.enforce_session_ownership(true)`.

Browser sign-in currently protects the conversation API. Runs' public product
API still uses bearer grants, and arbitrary previews still need their own
authenticated gateway. Test with a mock provider before deployment, then prove
invited access, uninvited denial, cross-project denial, logout, and expiry against
the configured public hostname. Passing unit tests is not a live login canary.

## User-authorized Run submission

Discovery's branch agent offers `submit_run` when an invited person asks to start
work. The tool takes tenant, project, Thread, Brief, objective, and idempotency
key. It resolves the actor from the authenticated conversation, checks the
contributor/operator project grant, and calls the local Runs sidecar. The sidecar
checks the grant again. Signals credentials grant no authority on this route.

Configure `ADAM_RUNS_PROJECT_REPOSITORIES_JSON` in Runs, for example:

```json
[{"tenant_id":"team","project_id":"app","repo":"/approved/project/checkout"}]
```

Paths identify approved repositories in Delivery's filesystem. Configuration
rejects relative paths, parent traversal, and duplicate tenant/project entries.
Clients cannot supply a repository, executor, policy, or branch. Omitted
configuration disables user submission while existing lookup still works.
The Delivery bridge must independently enforce the configured project binding.

Bearer API callers use `POST /adam/v1/run-submissions/{idempotency_key}`:

```json
{"tenant_id":"team","project_id":"app","thread_id":"thread-1","brief_id":"brief-1","objective":"Implement the accepted Brief"}
```

The private `POST /internal/v1/run-submit` additionally requires `subject` and
`idempotency_key`, and the existing local `ADAM_RUNS_AGENT_TOKEN`. Keep this
endpoint private; only the trusted conversation host may assert a subject.
Browser cookies do not grant direct product API access. Browser interaction
reaches this operation through the authenticated conversation tool.

Requests are durably recorded before submission; identical replays return the
same Run. Changed payload, actor, or configured repository under the same key
returns 409. User request IDs have a separate namespace from Signals intents.
A lost response is reconciled by repeating exactly the original request and key,
using Delivery's durable request ID; never replace the key to escape an error.
Submission and summary each have a 15-second HTTP deadline. The conversation
tool permits 35 seconds for both requests and database bookkeeping. An uncertain
submission returns 504 with `error.code=outcome_unknown`, `retryable=false`;
reconciliation with the same key remains safe. Releases errors also mark
`retryable=false`: policy holds and uncertain promotion responses require
inspection and reconciliation with the existing release key. Error responses include
`schema_version:1` and `error:{code,message,retryable}`.

This slice provides submission and the agent tool, with mock bridge tests. It
has not yet been deployed or tested through a signed-in conversation against a
live worker. Thread and Brief identifiers are carried into Delivery; this API
does not create or validate independent Thread/Brief records.

GitHub synchronization uses the existing optional Releases connection. Browser review offers a GitHub status panel and publication retries through session-bound, CSRF-protected adapters; scope comes from the authenticated session association. Deployment state remains independent from publication state.
