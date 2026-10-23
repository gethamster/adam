# Native Pi filesystem operations (AI #20989)

This continuation implements the native managed-sandbox consumer of
[AI #20989](https://github.com/vercel/ai/pull/20989), merge
`f39733ba5f86d434cf00eae56cf4649c34b3d8b1`. It builds on
[the canonical-path prerequisite](upstream-jailed-canonical-paths.md). The complete
five-file upstream delta and complete helpers were reviewed before implementation;
the frozen delta SHA-256 is
`9db3e5ac6fd3d7d1ca3e8d8ecd4a31c8ebc7c09cf9752310cae523f61cc239fb`.
This document is not a whole-PR, release, or consumer-release qualification claim.

## Construction and ownership

`adam_sandbox::pi_remote_ops::PiRemoteOps::new` borrows an already-authorized
`SandboxSession` and an immutable `SandboxPathPolicy`. The policy permits writes
under its workspace and reads under the workspace plus named read-only roots.
The optional typed filesystem factory defaults to unsupported for existing
providers; existing wire identifiers and persisted session metadata do not change.
The shell backend supplies the implementation. Built, logging, runtime-context,
and turn-abort wrappers preserve the capability. Dropping this consumer never
stops or deletes the caller's sandbox; captured session state can be reopened.

```rust,ignore
let session = tool_context.get_sandbox().await?;
let ops = PiRemoteOps::new(session, SandboxPathPolicy {
    workspace: "/workspace/repo".into(),
    readable_roots: vec!["/workspace/skills".into()],
}).await?;
let bytes = ops.read_buffer("docs/guide.md").await?;
ops.write_file("notes/new.md", "reviewed content").await?;
```

The six operations are read, write, first-occurrence edit, list, find, and grep.
`access` checks an actual read; successful mutations optionally report canonical
workspace-relative paths, create/modify kind, and exact UTF-8 content. Execution
forwards environment, caller cancellation, positive timeout seconds converted to
milliseconds, and one buffered stdout-then-stderr callback. Execution uses the
caller's existing sandbox authority; filesystem read roots do not confine arbitrary
shell commands. The existing managed interpreter cannot terminate an OS blocking
thread after a script starts: timeout or mid-execution cancellation can stop its
waiter while that script continues to completion. The new runtime pre-admission
check prevents already-cancelled commands from starting; it does not claim to fix
that inherited termination limitation. The future explicit remote adapter must
qualify a real process's kill/wait behavior separately.

## Before-I/O enforcement

Policy roots must already be canonical logical directories. Their acquisition
opens every component without following symlinks and retains directory capabilities.
A later root rename or symlink substitution does not grant access to a replacement.
Each operation resolves symlinks before parent traversal, rejects invalid UTF-8 and
NUL paths, and checks canonical component containment before file access. All actual
I/O then uses the retained narrower capability, rather than reopening a checked
string through the broader sandbox. The filesystem view is not a transactional
snapshot; the retained directory identity remains the authority during concurrent
changes.

Regular-file opens use no-follow and nonblocking flags on Unix and verify the opened
handle's type. FIFOs, special-file substitutions, and final-link swaps fail closed.
Directory traversal uses owned capability frames without recursive Rust calls;
descendant symlinks are not traversed. Bound and caller cancellation are retained
and checked at admission, operation boundaries, traversal, and 64 KiB I/O chunks.
Blocking filesystem work runs off the async executor so that a cancellation request
can be polled; dropping its future also cancels the bounded worker's next step.
Cancellation does not roll back effects already admitted before cancellation.

Typed native paths and entry names never pass through line-oriented shell output.
Internal/trailing newlines, spaces, and marker-like names remain lossless. The
separate canonical-path suite qualifies the upstream marker/base64 probe through
actual managed-shell invocation. Absolute native symlink targets remain explicitly
unsupported under the existing cap-std representation; no host-path conversion or
ambient `std::fs::canonicalize` fallback is introduced.

## Search contract and bounded adaptations

List/find return deterministic lowercase Unicode-scalar ordering and explicit
limits. This is a native collation adaptation, not JavaScript locale collation.
Grep skips binary files and descendant links, handles literal and named BRE forms,
counts context/separator rows against a global output-line cap, and preserves
useful matches alongside a separately bounded 8,192-byte diagnostic stream.
Workspace-root labels are relative; approved read-only roots outside the workspace
retain logical absolute labels. File contents may be decoded with replacement for
text search/edit as upstream does; native path bytes never are.

Find's named Node controls cover hidden files, braces with alternatives, positive
and negative extglobs, separators, globstar, literal wildcard classes, and ASCII
wildcards counting UTF-16 units in Unicode candidates. `ferralk-glob = 1.1.0` is
pinned to registry checksum
`54de39b15f06b86ad258cb62f68d77c99aaffb7b1053635777ea81b6948b06ff`,
whose archived production source matches tag commit
`b1776a7450e10518a658369a738250162f173a88` (MIT OR Apache-2.0). Its only
new dependency edge reuses already-locked `memchr = 2.8.3`.

The native adapter rejects unsupported syntax explicitly: nested extglobs, combined
brace/parenthesis syntax, braces inside classes, singleton/numeric-range braces,
leading `./` or backslash find patterns, and non-ASCII pattern/class mixtures with
unit wildcards. Admission also bounds pattern bytes, candidate bytes, brace depth,
conservative alternatives, and estimated expanded matching work; negative extglobs
receive the stronger quadratic-width estimate. These are finite input/work admission
rules, not an assertion of an internal matcher instruction or cancellation hook.
Named adversarial controls require a separately supervised process run.

BRE uses the already-locked bounded `fancy-regex = 0.17.0`, with 100,000 backtracking
steps and 1 MiB delegate compile/DFA limits. Patterns are at most 4,096 bytes and
128 newline alternatives. Named controls include bracket literals, POSIX classes,
branch anchors, groups/backreferences, intervals, GNU-style escaped repetition and
alternation, and newline-separated alternatives. Unsupported collating/equivalence
or ambiguous double-hyphen classes fail explicitly. A backtracking exhaustion is an
execution error, never a successful no-match. These named controls do not establish
complete GNU regex or Node pattern-language compatibility.

## Evidence and remaining implementation scope

Public native integration/E2E controls live in
`crates/adam-sandbox-shell/tests/pi_ops/`; matcher controls live alongside their
implementations. Actual default-unsupported, incomplete operations, cancellation
starvation, FIFO handling, environment forwarding, log framing, BRE/glob semantics,
and admission-bypass REDs were recorded before their corresponding fixes. The
source-bound receipt records final validation and independent review separately
from publication.

A separate explicit remote-Unix consumer remains applicable work. It must preserve
the exact framed canonical probes and before-effect policy checks for providers
without typed retained-root capabilities, carry caller/turn cancellation through
I/O/exec, and state the upstream probe/I/O race limitation. It must not silently
replace this native capability route or weaken its retained-root contract.
Unsupported portable pattern forms and the host-mirror path mapping also remain
owned implementation scope. There is no missing-adapter exemption or whole-Pi
completion claim.

## Native batch qualification

The three affected packages passed 340 tests across all targets. After lint-only
corrections, the final-source shell package passed all 130 tests (57 unit,
21 existing scenarios, 22 canonical-path regressions, and 30 Pi consumer
regressions). Strict all-target Clippy passed for all three affected packages.
The adversarial glob/backreference corpus also passed in an independently owned
process under a five-second process-group watchdog.

Coverage uses four successful final-source executables and four fresh profiles.
Added mapped production lines are 1,065/1,132 (94.08%); complete touched-function
source envelopes are 1,079/1,149 (93.91%), with 117/125 function groups entered.
LLVM JSON segments and LCOV physical lines agree. No production entrypoint or
unsupported variant is excluded from these denominators. This measures changed
code; unchanged surrounding files retain separate coverage figures.

The initial inherited wrapper list omitted the newly named integration-test
entrypoint, so Rust async bodies instantiated there appeared uncovered despite
actual calls. That incomplete measurement was preserved separately. Adding only
the owned test entrypoint to the existing wrapper list rebuilt that test target;
unchanged production compiler flags and source bytes were retained. The corrected
four-object/profile run supplies the figures above. It does not manufacture a
source remap or count failed RED/Clippy attempts as successful coverage.

Independent source/security review cleared the retained-root design, exact native
source, final regressions, and scoped adaptations. The integration owner must
still bind the local source commit, required CI, immutable component release, and
System consumer qualification before claiming this behavior shipped.
