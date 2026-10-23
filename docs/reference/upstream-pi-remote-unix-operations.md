# Pi operations over an explicit Unix sandbox transport

This route ports the portable remote-consumer contract used by AI SDK PR20989
(`f39733ba5f86d434cf00eae56cf4649c34b3d8b1`). This route is qualified below;
full PR parity remains incomplete. This document does not assert a released package.

`RemoteUnixPiOps` consumes an already-authorized `SandboxSession`, immutable
workspace/read-only roots, an owning cancellation token, and output budgets.
Callers select it explicitly. Managed native shell consumers continue using
`PiRemoteOps` and its retained, narrower directory capabilities.

The remote consumer resolves paths with the source's marker-framed base64
`realpath` probe. It preserves spaces, embedded and trailing newlines, strictly
decodes UTF-8 paths, and checks canonical root containment before subsequent
file commands. Missing write suffixes resolve from the nearest existing parent.
Directory and traversal records use NUL delimiters to preserve names that the
source's line-oriented listing could split. File contents remain raw bytes;
text editing follows the source's replacement-text decoding and first occurrence.

Remote probes and subsequent commands are separate operations. A remote root or
link can change between them. This route does not provide the native adapter's
retained-root race protection and must not be advertised as providing it. The
sandbox's existing authenticated execution boundary remains authoritative.
Arbitrary `exec` commands use that existing authority; readable roots do not
confine shell commands.

An owned supervisor retains an admitted spawn future and its eventual process
handle after caller cancellation or future drop. It drains stdout/stderr while
feeding stdin and waiting, applies bounded output admission, and attempts bounded
kill, close, and wait independently. A successful wait proves the tracked leader
exited. It does not prove descendants exited. A missing spawn/wait response or
unsupported cleanup is reported as unverified, with possibly partial effects.
Cancelled or naturally failed writes may already have truncated a file; they do
not emit completion callbacks and are never automatically retried.

Exec output is buffered stdout followed by stderr, matching the source. Its
combined raw-byte budget is independent of grep's diagnostic budget. Grep retains
at most 8192 rendered UTF-8 diagnostic bytes while draining excess stderr; matches,
context and separators share a physical output-line limit, including newlines in
file labels. Native and remote consumers use the same bounded file-glob adapter.

## Explicit host mirror

`PiPathMapper` accepts a caller-authorized directory capability and an absolute
lexical host label. The caller binds that label to the supplied capability;
production mapping never opens or canonicalizes an ambient host path. Host
relative/absolute inputs require lexical and canonical containment in that
retained mirror. Already-sandbox absolute inputs have the source's precedence,
and read-only sandbox roots cannot authorize writes.

Absolute symlink labels validated within the bound host mirror refer to that
retained capability namespace, including after root rename. Stored symlink
contents are unchanged. Outside targets fail closed. The mapped result preserves
the original normalized host-relative spelling, after containment validation;
the actual sandbox consumer independently resolves and checks its own roots
before file I/O. Host mirror data is not a fallback source of file contents.

Both public Pi consumers provide `new_with_paths` and expose the mapper through
`paths()`. Existing policy-only construction remains compatible and retains its
existing path interpretation. Exact frozen-source evidence and final executable,
profile and regression bindings belong in the corresponding upstream receipt.

## Source and behavioral qualification

The source is AI SDK merge `f39733ba5f86d434cf00eae56cf4649c34b3d8b1`.
Its `packages/harness-pi/src/pi-paths.ts` blob is
`f4f2edcb603887abf27c075d9407f1fcfd0578a9`; source SHA-256 is
`67e0215539e1794703b2fe2bfa71a89738a7c50050762c08f8b2e49f154ff9ec`.
The original path mapper uses host `realpathSync`; Adam adapts its observable
mapping contract to caller-supplied directory authority. Only missing entries
permit a missing suffix: permission failures, invalid UTF-8 and other lookup
failures are errors. Host resolution admits at most 40 symlinks, 8,192 component
steps and 64 KiB path inputs. These limits and retained capability identity are
explicit native hardening, not claims about an atomic host filesystem snapshot.

The direct mapper's eight regressions failed against the explicit unsupported
scaffold before implementation. Real public native and Unix-process consumers
also failed on host-mirror paths before mapping was connected. Their six-operation
journeys now read and mutate sandbox bytes while host-mirror decoy bytes remain
unchanged. Separate controls verify read-only roots, aliases, lexical escape,
missing suffixes, symlink-before-parent order, absolute inside/outside link
targets, invalid target bytes, link loops and limits, and root replacement.

The process route exercises a provider with no typed filesystem capability and
rejects its direct file primitives. Real subprocess and held-response controls
cover cancellation during read and partial write, caller-future drop, queued
admission, a delayed possibly-admitted spawn response, lost kill/wait responses,
output budgets and an execution deadline that includes cwd resolution. No new
spawn is attempted after untouched cancellation, and a possibly-admitted spawn
is retained for cleanup without retry. Mutation callbacks require completed
writes; consumer drop leaves the caller-owned sandbox usable.

Source-derived search regressions exposed and repaired physical newline-label
caps in both routes and remote grep error handling. Grep exit 2 preserves useful
matches only with diagnostics; diagnostics without matches remain errors for
otherwise accepted exit statuses. Exact stderr-only RED preceded its repair.

Code commit `9d59df9bf508c46354c61a325d6dac06da426a79` plus architecture follow-up
`1e515e2f4113117a77c104f1fa30e54781a48d72` passed all 411 tests in
`adam-sandbox`, `adam-sandbox-process`, `adam-sandbox-shell` and `adam-context`
(one ignored doctest),
including eight direct mapper, 29 remote and 32 native public Pi tests. Strict
all-target Clippy for those four packages, the existing 150-crate dependency
architecture check, full formatting and diff checks passed. The architecture gate
first rejected a reverse test dependency from the core sandbox to a concrete
backend. Its six real subprocess fixture files moved byte-for-byte to
`adam-sandbox-process/tests`; the allowlist and production source stayed intact. Independent source/security review covered the capability mapper,
consumer routing, process ownership and error handling. A separate instrumented run passed all 332 sandbox/process/shell tests. Eleven
exact successful objects and eleven fresh profiles were archived; independent
LLVM JSON and LCOV physical-line extraction agreed. All touched production
modules and entrypoints remain included; only actual trailing test modules are
outside production denominators. Added mapped production lines reached
1,092/1,164 (93.81%); complete touched-function lines reached 1,200/1,275 (94.12%).
Touched function/closure groups reached 141/159 (88.68%). The report retains all
uncovered lines and groups; these are line/function metrics, not branch coverage.
The source-bound report SHA-256 is `b8cb83615ce1e7a45f055b6524996db81bc783b0a87e86e67ec36ede6381a306`;
its exact object/profile/export binding SHA-256 is `a35f9abe25f9ef6daf5f3f6c8759b5c83417741293cac2deccedcf534bc7c283`.
Independent final execution review verified the source, byte-identical test move,
objects, profiles and all metric denominators; its annex SHA-256 is
`15eaf9bed6ad6c6a2418bc6ad55fdbdd615fe0cd90d5bf191a56709c3198db69`.

This extends the earlier native qualification. AI SDK #20989 remains pending
because the portable pattern forms explicitly rejected by the bounded glob
adapter and managed-shell mid-execution termination still require implementation
and evidenced disposition. The explicit remote process route does not repair the
managed interpreter’s inherited blocking-thread termination limitation. This evidence does not establish an
immutable release, System adoption or an installed external-client journey.


## Bounded find-glob follow-up

The next #20989 slice extends the existing shared `FileGlob` adapter for the
frozen Pi consumer's `path.matchesGlob` call at
[`f39733ba`](https://github.com/vercel/ai/blob/f39733ba5f86d434cf00eae56cf4649c34b3d8b1/packages/harness-pi/src/pi-remote-ops.ts#L332).
Native filesystem and explicit Unix-process consumers use the same adapter.
Dependencies, generic grep includes, capability roots, path bytes, output limits
and caller-owned lifecycle are unchanged.

The supported cases include literal singleton and nested braces, bounded numeric
and ASCII alphabetic ranges (including descending, signed, padded and stepped
ranges), braces inside classes, pattern backslash separators and literal leading
`./`. Positive exact-one `@(...)` unions are distributed through their containing
sequence before using the existing matcher. This handles `@(a|@(b)).ts`,
`@({@,x}(a)).ts` and `+(x@(a|b)y).ts` without treating nested syntax as literal
text. The brace-generated example retains both `a.ts` and `x(a).ts` alternatives.

Group-local or concatenated wildcard fragments remain ordinary component stars:
`@(**)/x.ts` and `@(*)@(*)/x.ts` match `a/x.ts`, excluding `x.ts` and
`a/b/x.ts`. Original standalone globstars stay recursive, including after a
literal parenthesis component. A compiler-only marker preserves that provenance;
caller NUL patterns are rejected and the marker is removed before matcher
compilation. No normalized operand is used for filesystem access. Shared class
boundaries keep initial literal `]` and POSIX-class inner brackets from exposing
class members as group syntax.

Admission retains 1,024 pattern bytes, 4,096 candidate bytes, the original raw
32-branch estimate, eight brace/group levels, at most 32 expanded alternatives
and 32,800 expanded bytes. Checked matching work stays at most 1 MiB, with
negative accounting applied after expansion exposes synthesized syntax. Zero
range steps, integers outside JavaScript's exact integer range, exhausted work
and ambiguous unsupported forms return errors. The limits intentionally reject
some otherwise valid Node patterns.

These are named, bounded source-derived cases, not complete Node-language or
platform case-folding equivalence. Negative or non-union nested extglobs,
cross-component groups, literal-parenthesis groups containing alternation and
malformed outer braces with nested expansion remain explicit errors. Existing
Unicode unit behavior remains; non-ASCII literal/class wildcard mixtures and
Unicode POSIX-class candidates remain unsupported. Their full prerequisite needs
exact Node/minimatch property definitions, per-component Unicode-mode behavior
and qualified Unicode tables; Rust convenience predicates are not substitutes.
The managed interpreter's mid-execution termination gap is separate.

The differential and adversarial corpus is in
`crates/adam-sandbox/tests/upstream_pi_glob_compatibility.rs`; actual native and
process filesystem journeys are in their existing Pi contract tests. Primary
results were captured from a pinned Node 24.13.1 Darwin executable, retaining the
earlier Node 24.22.1 corpus separately. Failed regressions preceded the repairs,
including grouped-star depth, class-member boundaries and preserved globstar
provenance. This follow-up does not close the whole PR or claim publication,
System adoption, a live provider or a nightly occurrence.

Removing a positive union must not create a new extglob opener across its former
boundary. Forms such as `@(!|x)(a).ts` and `@(@)(a).ts` remain explicit unsupported
errors; the pinned Node results treat their operator characters as literal text.


Final qualification passed all 358 affected sandbox, native-shell and explicit
Unix-process tests, strict all-target Clippy, formatting and diff checks. A fresh
instrumented run passed the same 358 tests plus its supervised hostile-input
child; twelve exact successful objects and thirteen fresh profiles were archived.
The inherited compiler-error translation closure was exercised with a malformed
generic include, rather than inferred from its shared physical source line.

LLVM JSON and LCOV independently agree on every physical line's hit status.
Production physical lines reached 569/589 (96.60%). Added mapped production lines
reach 519/539 (96.29%) with `SequenceMatcher(autojunk=False)` alignment; Git's
default diff alignment gives 516/536 (96.27%). The three alignment-only lines
are all hit. All 51 mapped production function/closure groups executed,
and every complete mapped source envelope reached at least 87.5%. The separate
sum of nested function/closure envelopes is 624/644 (96.89%); overlapping nested
lines make that a different denominator from the production physical-line union.
Only the trailing test module is outside production denominators. Uncovered lines
remain in the report; these are line and execution metrics, not branch coverage.
The final coverage report SHA-256 is
`93dc7e9083e9132d172bdf30425782cfec3930d5d1f762a214099c040a1145ba`;
its source/object/profile/export binding SHA-256 is
`83ea129b7705fe72dc30e2ff06456cb27abb789189dc4e0e59c5a36d0b76c199`.


The workspace's 700-production-line gate required a mechanical split of the
matcher after the first combined CI attempt. Numeric brace-range functions now
live in `crates/adam-sandbox/src/pi_search_glob/ranges.rs`; their bodies are
unchanged, with only the parent-facing function given `pub(super)` visibility.
The actual existing structural check passed alongside the same 358 normal
and 358 instrumented tests, strict affected all-target Clippy and formatting.
The complete two-file coverage scope preserves all 51 original function/closure
source envelopes and every physical line's JSON/LCOV hit status. Production
coverage remains 569/589 (96.60%), added mapped coverage is 519/539 (96.29%), and
each complete mapped function/closure envelope remains at least 87.5%. The new
range module is included in full; only the parent's trailing test module is
outside production denominators. Twelve exact successful instrumented objects
and thirteen fresh profiles bind the two-file qualification. Its coverage report
SHA-256 is `6be46c2ee902cd85c0b1dedaef99e429e0646c866d5e8cffe5b03f19add8736f`;
its source/object/profile/export binding SHA-256 is
`7bc5f243f54b60e10e0f810590a63a0227f80066d73e3bdacaf74411988c06e7`.
This extraction changes neither supported patterns nor the remaining #20989 gaps.
