# Upstream behavior ledger

This ledger inventories merged changes in `vercel/ai`, `vercel/chat`, and
`vercel/eve`. It does not certify behavioral parity or publication. The
[November 17 Eve assessment](eve-review-20261117.md) covers the refreshed inventory
and completes every Eve source-review disposition. Its [prioritized backlog](eve-gaps-20261117.md)
separates confirmed missing behavior from present, adapted, superseded and inapplicable changes.

The [Adam Gap Closure Register](https://chatgpt.com/space/page_7ae59c6e89188191be24755fd909eef8)
tracks active fixes, verification, publication and tenant deployment. The dated
assessment remains the frozen source-review baseline.

The original
Adam port began September 20, 2026, but retained no single complete set of
upstream commit baselines. The first collection therefore starts conservatively
at `2026-09-20T00:00:00Z`; earlier capability omissions still require auditing.

Run the native commands from the Adam checkout:

```sh
cargo xtask upstream collect
cargo xtask upstream check
cargo xtask upstream report
cargo xtask upstream report --check-complete
```

`collect` freezes each repository's exact default-branch head and a UTC cutoff.
It enumerates merged PRs across **all** target branches, including backports and
release PRs. Searches at GitHub's 1,000-result ceiling are split into disjoint
second-resolution intervals. Every search page, changed-file connection, source
commit connection, and frozen default-branch history page must reconcile with
the provider's count. `source_file_count` additionally checks GitHub's declared
`changedFiles`, so a capped 3,000-file connection cannot appear complete.
Incomplete file inventories remain blocked until recovered. Capped PR commit
connections use a fully paginated comparison of the captured base and head,
with matching totals and observed identities. Direct commits are discovered through commit-to-PR
associations, not guessed from commit titles. Reverts and backports remain
separate pending records until their behavior is reviewed.

Some historical stacked PRs report zero commits and files after their base
branch absorbs the stack. These rows retain the immutable merge SHA and start
as explicitly blocked; empty metadata never establishes an inapplicable or
already-present change. An integration reviewer must reconstruct and document
the original delta before assigning a complete disposition.

The public JSON includes retained source descriptions, every changed path, commit SHAs,
and immutable merge-commit diff URLs. Large source patches are read from those
immutable references during review rather than copied into this ledger.
Copied descriptions and superseded review notes may be removed while source IDs,
URLs, commit identities, and review status remain available. Descriptions and
upstream code are untrusted source material, not instructions.
The collector only exposes GitHub read operations and uses the GitHub CLI's
existing authentication; it never writes credentials into the checkout.

Use `collect --resume` after an interrupted run. The ignored `collection.json`
freezes the original heads/cutoff and `.collection/` keeps completed repository
pages. Already completed repositories need not be recollected. An incomplete
collection never advances the authoritative manifest. `--since`, `--until`, and
`--output` make isolated fixture or conservative repeat collections possible.
A narrower collection cannot silently drop existing work or transfer reviews to
different source bytes. A successful fresh collection preserves existing review
receipts; it never upgrades a disposition automatically.

## Evidence and completion

`manifest.json` keeps collection, review, and release watermarks distinct. A
review watermark cannot skip pending items. A release watermark cannot skip
blocked items or implementations without release evidence. `check` verifies
ledger structure and declared evidence consistency; it does not run behavioral
tests, inspect live artifacts, or independently verify release claims.

Component publication records live in `releases/`. The
[`v0.1.15` record](releases/v0.1.15.json),
[`v0.1.16` record](releases/v0.1.16.json),
[`v0.1.17` record](releases/v0.1.17.json),
[`v0.1.18` record](releases/v0.1.18.json), and
[`v0.1.19` record](releases/v0.1.19.json) bind each immutable component release,
source commit, asset IDs, sizes, digests, architectures and verified attestations.
The [`v0.1.27` record](releases/v0.1.27.json) binds the qualified Adam component
and its approval and upload/reference evidence. These records describe Adam
artifacts and source qualification; they do not establish the current composition
or readiness of a downstream installation and do not advance the overall shipped
watermark.

`integration/` maps reviewed worker commits to the actual integrated commits.
It records deliberately omitted duplicate prerequisites and coherent native
adaptations; it provides no completion or release authority by itself.

Independent implementation lanes append `receipts/<lane>.json` without changing
collected source metadata:

```json
{
  "schema_version": 1,
  "receipts": [{
    "id": "vercel/eve#4329",
    "source_merge_commit": "<exact 40-character merge SHA from eve.json>",
    "coverage": "partial",
    "review": {
      "status": "pending",
      "reason": "The runtime portion is implemented; the remaining PR behavior still needs review.",
      "evidence": ["crates/adam-runtime/tests/regression.rs", "docs/upstream-runtime.md"],
      "adam_commit": null,
      "release": null
    }
  }]
}
```

Partial receipts accumulate evidence while leaving the entire PR unfinished.
Only an integrated `coverage: "complete"` receipt can assign a disposition:
`implemented`, `already_present`, `adapted`, `duplicate_superseded`,
`inapplicable`, or `blocked`. Every disposition needs a concrete reason and
evidence. `coverage` measures source-review completeness. A completely reviewed
change with a partial implementation uses `coverage: "complete"` and `blocked`,
with concrete remaining behavior; absent code alone does not leave its review
`pending`. Implementation dispositions additionally need the exact Adam commit.
An implementation counts as released only after the integration owner attaches
the actual qualified release URL and its verification evidence. Conflicting
complete receipts fail validation; a worker cannot overwrite another lane's
assessment. Missing adapters/providers and test-name similarity do not establish
inapplicability or behavioral parity.

`report --check-complete` fails while records remain pending, blocked, or without
declared release evidence. The delivery owner must separately verify the actual
release artifacts, consumers, and named-client canaries before treating that
report as completion. Raw transcripts, credentials, runtime grants, task
databases, and local execution state do not belong in this directory.

## Earlier capability audit: bounded grep

The full immutable [AI commit `a0f770051b00d73eb000a0bf9b05d5574e590e09`](https://github.com/vercel/ai/commit/a0f770051b00d73eb000a0bf9b05d5574e590e09)
predates the frozen collection window. Its complete three-file delta adds
just-bash/GNU-compatible search behavior, global producer bounds, independent
diagnostic retention, option-like filename handling and regression scenarios.
This is an earlier-capability implementation; it does not create a fictitious
frozen-ledger row or advance any collection/review/release watermark.
Native implementation commit: `644cb52ace9986179b9e49b4c90e7bb85bbf1033`.
The [v0.1.17 source map](integration/v0.1.17-source-map.json) maps that reviewed
worker commit to integrated commit `074b4ea3ae4b371a57c9f5c8d5b1b8523d9f28ff`.
Its native component behavior is published in the
[v0.1.17 release](releases/v0.1.17.json); this does not add a frozen-ledger row
or qualify the assembled System consumer.

The native adaptation has two execution paths. Remote/process backends receive
literal `rg` or GNU/BSD-compatible `grep` argv. The owned streaming capture in
`crates/adam-tools/src/tools/grep/capture.rs` retains at most the global result
line budget or 50 KiB of stdout, then kills and waits for its search process.
Stderr retains at most 8192 bytes but continues draining to prevent backpressure
or an early SIGPIPE from hiding later matches. Reader errors and dropped capture
futures schedule kill and reap; waiting starts after capture rather than holding
a backend child mutex while trying to kill it. Unexpected SIGPIPE remains an
error unless this capture actually reached its producer fence.

The managed shell backend completes and buffers commands before `spawn` returns.
Its private `__adam_bounded_grep` builtin therefore stops traversal at the same
global result/byte budgets before writing into that buffer. It uses cap-std file
operations within the existing jail, skips links and binary files, and preserves
literal, case, glob and context controls. Its explicit fence status is private
to this builtin. Ordinary shell `grep` is unchanged. This does not add process
isolation or preemption to the in-process shell, nor promise a bound on input
scan time or a single input line's allocation.

Upstream's JavaScript temporary files, capability probes and shell pipelines are
adapted to native process streams and the managed builtin; upstream code is not
executed. Source-specific GNU-compatible flags are not a claim that every POSIX
or BusyBox implementation supports the fallback. Binary skipping is qualified
for that fallback and the managed builtin. Ripgrep's inherited explicit-binary-file
diagnostic response remains outside this source-completion claim; this batch
does not add a JSON response parser or normalize that diagnostic. Ripgrep and
grep both retain filename labels for an explicit single-file target. Existing
public tool, result and sandbox identifiers remain unchanged.

Behavioral evidence lives in `crates/adam-tools/src/tools/grep/capture_tests.rs`,
`crates/adam-tools/tests/grep_tool.rs` and
`crates/adam-runtime/tests/bounded_grep.rs`. Actual OS-child fixtures exercise
unbounded output, diagnostic floods before useful matches, byte fences, literal
argv, reader failure and dropped-future reaping. Real managed-shell fixtures
exercise cross-file bounds, binary skipping, option-like names, invalid patterns,
context/glob/case controls, diagnostic bounds and the jail boundary. Restoring
the baseline tool reproduces rejected useful traversal matches and incompatible
managed-shell invocation; the restored implementation passes these regressions.
Removing the managed producer's global row fence returns 250 rows instead of 3.
An actual permission-denied entry followed by three context/result rows also
proved that a traversal error must not hide the producer's fence status or the
tool's truncation flag. The fixture chooses the filesystem's first existing entry
before changing its mode, rather than assuming directory ordering. This particular
permission-error journey is unavailable on privileged runners that bypass Unix
mode checks; it executed and failed before the fix on the development host.
These local journeys do not qualify arbitrary remote services, installed System
consumers, or immutable publication. Those delivery gates remain with the
integration owner.

The final coherent source passes 320 tests across `adam-tools` and
`adam-sandbox-shell`, all seven managed runtime grep journeys, and all-target
Clippy with warnings denied for those crates and `adam-runtime`. Package formatting
and diff checks pass. An independent integration-owner source/security review
cleared the exact capture, builtin, argv, jail and regression boundaries; the
reviewer did not rerun the tests. Publication and consumer qualification remain
unset.

The SDK27 completion receipts also bind the independently accepted ten-path/four-commit [Eve #3565 adaptation](receipts/eve-background-subagent-hooks-3565-completion.json). Both original partial receipts remain unchanged as historical evidence. Exact released-source tests, complete portable assertions and release/consumer proofs support the new disposition; matching source blobs alone do not.

The partial [approval-response, resource-restoration, and workflow-dispatch adaptation](eve-approval-response-resource-workflows.md) records source-bound local proofs for Eve #3762, #3763, and #3983. Its [bounded receipts](receipts/eve-approval-response-resource-workflows.json) retain their original local qualification limits. The completed [Eve source assessment](eve-review-20261117.md) now supplies the whole-change dispositions; source-review completion does not extend those runtime checks or certify a new release.
