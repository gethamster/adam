# oss-adam

Read and apply the [shared contributor guide](.agents/oss-delivery/AGENTS.md)
from [oss-delivery](https://github.com/gethamster/oss-delivery), pinned at
`4dd3e7aa912771f14ddb36352b579aaf58b95c93` in [.agents/oss-delivery/lock.json](.agents/oss-delivery/lock.json).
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

[CI](.github/workflows/ci.yml) defines the required checks. `cargo run -p xtask --
ci <lint|test|e2e>` exposes its groups; use focused crate or fixture checks while
fixing a bounded issue. Do not rerun the complete matrix locally merely because
CI runs it. Nightly/provider evals apply when the changed behavior needs them;
they are not automatic additional gates for documentation or small unrelated fixes.

Use [the existing release workflow](.github/workflows/release.yml) when a binary
release is part of the requested outcome. Guidance-only changes publish by merge
and do not require a new application version.

Contributor-only changes use the lightweight CI path. The required check names
remain available; application or mixed changes run the existing build/test jobs.
