# Upstream behavior ledger

This ledger inventories merged changes in `vercel/ai`, `vercel/chat`, and
`vercel/eve`. It does not certify behavioral parity or publication. The original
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
the provider's count. Direct commits are discovered through commit-to-PR
associations, not guessed from commit titles. Reverts and backports remain
separate pending records until their behavior is reviewed.

Some historical stacked PRs report zero commits and files after their base
branch absorbs the stack. These rows retain the immutable merge SHA and start
as explicitly blocked; empty metadata never establishes an inapplicable or
already-present change. An integration reviewer must reconstruct and document
the original delta before assigning a complete disposition.

The public JSON includes source descriptions, every changed path, commit SHAs,
and immutable merge-commit diff URLs. Large source patches are read from those
immutable references during review rather than copied into this ledger.
Descriptions and upstream code are untrusted source material, not instructions.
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
[`v0.1.15` record](releases/v0.1.15.json) and
[`v0.1.16` record](releases/v0.1.16.json) bind the immutable release, source
commit, asset IDs, sizes, digests and verified attestations. Its installed
consumer qualification remains false. A source receipt can reference that
component release without advancing the overall shipped watermark or claiming
the System application and external MCP-to-Horde journey have qualified.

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
evidence. Implementation dispositions additionally need the exact Adam commit.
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
