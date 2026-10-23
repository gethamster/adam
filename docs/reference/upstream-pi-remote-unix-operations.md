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
