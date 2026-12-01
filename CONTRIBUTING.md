# Contributing to Adam

Thanks for your interest in Adam. Bug reports, fixes, documentation and ideas
are all welcome. This guide covers the development setup, the checks to run and
how to send a change.

Before you start on something large, open a [discussion or issue](README.md#community-and-support)
so we can agree on the approach first. For a small fix, send the change directly.

## Development setup

You need a stable [Rust toolchain](https://rustup.rs) with `rustfmt` and `clippy`
(`rust-toolchain.toml` selects it) and Git. Docker is needed only for the Docker
sandbox backend and its tests. No cloud account is needed: the tests use a
deterministic mock model.

```sh
git clone https://github.com/gethamster/adam.git
cd adam
cargo check -p adam-cli
cargo run -p adam-cli -- --help
```

To try your changes in an agent project, point the project at your checkout:

```sh
ADAM_LOCAL_PATH=$PWD cargo run -p adam-cli -- init /tmp/my-agent
```

`adam init` then writes path dependencies on your checkout instead of the
release-tagged Git dependencies.

The workspace is large (more than 140 members, including about 40 test fixture
crates). During development, prefer the scoped forms:
`cargo check -p <crate>`, `cargo test -p <crate>`,
`cargo clippy -p <crate> --all-targets -- -D warnings`.

## Checks

Run the checks relevant to the behaviour you changed:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo deny check
cargo run -p xtask -- check-deps          # import-direction guard
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo test -p docs-snippets               # compile-checks every Rust sample in docs/
cargo run -p xtask -- prepare-extensions  # rebuild extension fixtures' dist/ after editing their source
cargo run -p xtask -- e2e                 # builds every e2e/fixtures/* agent and runs its evals
cargo run -p xtask -- e2e --fixture agent-tools   # one fixture (repeatable)
cargo run -p xtask -- soak --minutes 5
cargo run -p xtask -- ci                  # all of the above, in CI order
```

`e2e`, `conformance` and `ci` run `prepare-extensions` themselves. To run one
fixture's evals by hand, use a fresh store:
`cd e2e/fixtures/<fixture> && ADAM_DB=/tmp/<fixture>.db cargo run -q -p <fixture>-evals`.
Run fixtures one at a time; concurrent runs starve each other into timeouts.

Tests ported from eve sit next to each feature, so a failing test should point at
a concrete eve behaviour that broke.

### Keeping builds small

`target/` grows fast with this many crates. The root `Cargo.toml` already uses
`debug = "line-tables-only"` for dev and test builds. In addition:

- Set `CARGO_INCREMENTAL=0` for one-off or automated builds.
- `rm -rf target/debug/incremental` is always safe.
- Between fixture sweeps, `cargo clean -p <fixture>-agent` rather than a
  workspace-wide `cargo clean`.

## Making a change

1. Fork the repository and create a branch from `main`.
2. Make the change. Keep it focused: one problem per pull request. Update the
   docs under `docs/` when behaviour that agent authors see changes.
3. Run the relevant checks above.
4. Open a pull request and fill in the template: what changes, why, and how you
   checked it.

Commit messages follow [Conventional Commits](https://www.conventionalcommits.org):
`fix: …`, `feat: …`, `docs: …`, `refactor: …`, `test: …`, `chore: …`.

You are welcome to use a coding agent. `AGENTS.md` holds the instructions our own
agents follow; some of it describes the maintainers' workflow and does not apply
to outside contributors. You are responsible for every line you submit, and you
must be able to explain it.

## Contributor License Agreement

Before we can merge your first pull request, you sign our
[Contributor License Agreement](CLA.md) (CLA). The agreement is based on the Apache
Individual Contributor License Agreement. You keep the copyright in your work,
and you grant Hamster a licence to use it, including the right to relicense
it. To sign on behalf of a company, contact max@tryhamster.com.

To sign, open your pull request. The CLA check adds a comment to it. Reply on the
pull request with this exact sentence:

```text
I have read the CLA Document and I hereby sign the CLA
```

The check records your signature and passes. Your signature covers all your
contributions to Hamster's repositories, but each repository keeps its own record,
so the check asks once in each repository you contribute to. The check looks at
the GitHub account of every commit author, so commit with an email address that is
linked to your GitHub account. If the check does not update, comment `recheck`.

## Releases (maintainers)

A release is a `vX.Y.Z` tag. Generated projects depend on that tag
(`tag = "v<CLI version>"`), so every workspace crate version must equal it:

1. Set `[workspace.package] version = "X.Y.Z"` in the root `Cargo.toml` and merge
   it to `main`.
2. Check the versions against the tag:
   `cargo run -p xtask -- check-release-version --tag vX.Y.Z`.
3. Tag and push. The release pipeline (`release.json`, built with Dagger) builds
   the `adam` CLI for the four supported targets and publishes the archives with
   their SHA-256 sums.

A tag with a pre-release suffix (`v0.2.0-rc.1`) publishes a pre-release.

## Reporting bugs and security problems

Open bugs and feature requests as [GitHub issues](README.md#community-and-support),
using the templates. Report security problems privately, as
[SECURITY.md](SECURITY.md) explains; never in a public issue.

## Code of Conduct

Everyone taking part follows our [Code of Conduct](CODE_OF_CONDUCT.md).
