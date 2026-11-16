# oss-adam

Read and apply the [shared contributor guide](.agents/oss-delivery/AGENTS.md)
from [oss-delivery](https://github.com/gethamster/oss-delivery), pinned at
`d1028c95456a1dffc593bd9470d68931349b14af` in [.agents/oss-delivery/lock.json](.agents/oss-delivery/lock.json).
The complete pack is available locally in `.agents/skills/`; `.claude/skills/`
contains regular-file entrypoints to the same instructions.

Always apply [verified-delivery](.agents/skills/verified-delivery/SKILL.md) and
[workspace-cleanup](.agents/skills/workspace-cleanup/SKILL.md). Solve the requested
problem, use proportionate proof, run relevant existing staging smoke/evals,
and ship once the outcome and actual repository gates pass. Reuse valid evidence.
Temporary repro tests may be removed when they add no continuing value. Do not
add coverage quotas, mandatory test-first work, independent review, full-suite
reruns, or another approval round by default. Carry existing user authorization
through delivery; ask only for a genuinely missing decision or permission.

These notes and nested contributor files add repository facts and affected
commands, not extra process gates. Product authorization and data boundaries
remain part of correct behavior. Runtime-agent instructions describe agents
running inside the product and do not override this contributor workflow.
Update shared guidance in oss-delivery, then sync the pinned copy; do not fork
its managed files locally.

## Repository scope

Adam is the Rust agent harness and its CLI, workflow, sandbox, protocol, and
extension components. Keep public wire behavior compatible with the supported
`/eve/v1` clients and the owning protocol definitions. The current design and
parity boundaries live in [docs/PLAN.md](docs/PLAN.md) and
[docs/PARITY.md](docs/PARITY.md); read the part relevant to the change.

Keep runtime state, credentials, and worker transcripts out of Git. Preserve
session identity and durable workflow behavior across retries. A model/provider
selected for contributor work does not authorize changing the product's model.
Do not change vendored upstream sources as incidental cleanup.

## Relevant checks and delivery

For Foundry-enrolled releases, commit to canonical `main` through the existing
accepted-main operation and let Foundry build the changed inputs once. Deploy
its retained artifacts to the requested tenant or configured contributor test
tenant, then watch correlated traces while running the affected smoke. Report
commit-to-working-tenant time with the revision, tenant, and stage timings.
Use broader release promotion when that destination is requested.

[Managed Adam builds](.dagger/README.md) documents the Dagger recipe and shared
build cache. Use `cargo run -p xtask -- ci <lint|test|e2e>` for the relevant local
check group or a focused crate or fixture check. Run provider evals when the
changed behavior needs them. Reuse Foundry's build and check evidence for the
accepted revision. `release.json` owns the managed source paths, and System
assembly consumes the retained Adam archive. Guidance-only changes publish
with the accepted source update.
