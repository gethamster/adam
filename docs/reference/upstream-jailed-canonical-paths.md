# Native jailed canonical paths

AI SDK [#20989](https://github.com/vercel/ai/pull/20989), merge
`f39733ba5f86d434cf00eae56cf4649c34b3d8b1`, supplies the source scenarios for
this native managed-shell prerequisite. The complete immutable five-file delta
and all five full files were reviewed. This change does not complete the PR's
Pi remote-operations adapter or its configured readable/writable-root policy.
Those remain applicable implementation work.

The shell now provides capability-confined `realpath`, raw-target `readlink`,
relative `ln -s`, base64 encoding, and the `tr -d '\r\n'` framing needed by the
upstream canonical-path probe. `realpath` follows relative symlink chains before
interpreting subsequent `..`, allows missing destination suffixes, rejects more
than 64 links, and rejects invalid UTF-8 before exposing a canonical string.
Escaping and physical absolute symlink targets fail through the capability
boundary; no host `canonicalize` or host metadata fallback resolves them.
`readlink` preserves the stored relative target, including whitespace/newlines.
Absolute `ln -s` targets are explicitly rejected rather than rewritten: the
existing capability representation cannot safely preserve their GNU meaning.
Windows symbolic-link creation remains explicitly unsupported.

Canonical output uses Adam's existing reserved `/workspace` namespace. Root is
`/workspace`; actual relative `foo` is `/workspace/foo`; a literal child named
`workspace/foo` is `/workspace/workspace/foo`. File APIs and managed coreutils
accept the same mapping. Component boundaries distinguish `/workspaceevil`,
and repeated leading separators cannot reconstruct an absolute host path.
Existing physical shell working-directory tracking remains separate.

The full upstream existing-path marker probe runs through the public managed
shell, rather than only a resolver helper. Its `test` and `[` predicates retain
brush's grammar, lazy Boolean evaluation and pure predicates while every file
predicate uses cap metadata or confined public no-follow access. Real-ID access
checks and effective-ID ownership checks preserve the original predicate
contract. `-N`, previously unimplemented by brush, now compares capability
modification and access times. Access observations never authorize later I/O;
pre/post inode snapshots reject observed final-link swaps, and later I/O retains
its own capability checks. This does not claim isolation of every other brush
language construct, such as extended `[[ ... ]]`.

## Validation

`tests/upstream_canonical_paths.rs` exercises 22 public-session scenarios:
canonical read/write and search roundtrips; chained links and missing suffixes;
symlink-before-parent resolution; whitespace, newline and frame byte fidelity;
strict UTF-8; outside decoys and denied writes; link limits/cycles; raw relative
link creation; namespace collisions and old aliases; exact source probe framing;
base64 binary/wrapping; authored function preservation; all file predicate
variants with normal controls; missing-file comparison semantics; deterministic
`-N` timestamps; and bounded final-link replacement against an outside executable.
The missing-file comparison oracle is Bash, matching existing brush behavior;
Darwin's `/bin/test` differs for missing `-nt`/`-ot` operands.

The complete package all-target suite passed: 53 unit tests, 21 existing scenario
tests and 22 new public-session tests (96 total, zero failures/ignored). Strict
all-target Clippy passed. Tests preceded implementation: the original framing
unit test and missing-command public scenarios failed; six additional namespace
and predicate regressions failed before their fixes. An APFS invalid-filename
fixture failure was preserved separately and corrected to an invalid symlink
target before the actual strict-decoding RED. The first GREEN's two fixture/oracle
failures were also preserved, corrected, and rerun without changing production.

LLVM JSON and LCOV agree for exact successful-source objects/profiles: added
mapped production lines 368/374 (98.40%); complete touched function lines 468/481
(97.30%); touched function groups 51/51; whole touched production files 510/549
(92.90%). All touched production files are included; only actual trailing
`cfg(test)` source is outside the production denominator. No entrypoint or
platform variants are hidden. Independent source/security review cleared the
implementation and the namespace, predicate and framing corrections.

Private local proof is retained under
`~/.local/share/hamster-system/upstream-maintenance/source-reviews/jailed-canonical-paths-20989/`:
immutable source manifest/diff, actual RED logs, both GREEN attempts, successful
source freeze, strict Clippy result, independently reviewed source hashes, exact
three archived test objects/profiles, and JSON/LCOV binding and analysis. Public
repository CI and the integration owner must qualify the combined candidate.
No release, System consumer qualification, configured root-policy completion or
whole-PR completion is established by this prerequisite receipt.
