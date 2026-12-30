#!/usr/bin/env python3
"""Build the workspace test binaries once, then run them in parallel, each under a time cap.

`cargo test` runs one test binary after another, so a few binaries whose failing
tests wait out their own timeouts used the release build's whole test budget
(build 76dcbb01: 16 of about 411 binaries ran in 1,800 s, one took 1,000 s).
This runs JOBS binaries at a time. A binary that runs past its cap is stopped
and reported as timed out, so a hang is a visible failure, not lost coverage.

Binaries named in the caps file get their own longer cap and start first, so a known
long binary does not run past the deadline at the end of the queue. One marked `split`
there runs as one process for each test, side by side, each under that cap: its tests wait
for each other inside one process.

Binaries named in the serial file share state with each other (a fixed port,
or nested cargo builds on the shared target directory and cargo cache). They
run one at a time in their own lane, beside the parallel lanes.

The output keeps cargo's shape, which scripts/test-report.py parses: each
binary's output is printed as one block under its `Running` line, a failed
binary ends with cargo's `error: test failed, to rerun pass ...` line, and a
stopped one with `error: test timed out after N s, to rerun pass ...`.
`Planned N test binaries` and `Not run: ...` lines report what the deadline
(TEST_REPORT_DEADLINE, Unix seconds, set by test-report.py) left out.
Exits 0 when every binary passed, 101 otherwise.

--results writes what scripts/test-gate.py decides on: for every binary the failed tests
as libtest lists them at its end, and what of it did not finish. With --known, a failure
that is not on that list runs once more, alone, when everything else is done, so one failure
by chance does not stop a build. A binary that was stopped or broke off runs once more as a
whole first. What the deadline leaves no time for counts as failed.

Other builds may share this machine and slow the tests down. So a second run waits while the
machine is crowded, for at most --calm-wait seconds in all and never so long that the second
runs would lack time, and what was stopped at its time cap gets at least twice that cap. The results
say how busy the machine was, what ran again although it was still crowded and what needed
longer than its cap.

--privileged names binaries that need root capabilities. This run leaves them out and
writes them to --plan; a second run in a privileged container takes that --from-plan,
so nothing is compiled twice.
"""
import argparse
import functools
import json
import os
import re
import signal
import statistics
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path

# A binary's own output beyond this is cut; its result lines come last and are kept.
OUTPUT_LIMIT = 4 * 1024 * 1024
# Stop starting binaries this long before the deadline, so the report can still be written.
DEADLINE_MARGIN = 30
# The machine is crowded above this load average for each processor. The first runs keep it
# just below that by themselves, and pass there.
CALM_LOAD = 0.75
LOAD_SECONDS = 5  # between two looks at the load
# The wait keeps this much for what was stopped, up to its second cap, and its first cap when
# that is longer: caps are about three times what a program takes on a calm machine.
STOPPED_RESERVE = 600
# And between these for one test of a program that ran as a whole. On a crowded machine one
# such test took 56 s of its program's 732 s, another 114 s after 28 s for the whole program.
TEST_RESERVE = (120, 300)
# The list libtest prints last. Tests that run test programs themselves print such lists too,
# so only the last one counts, and only when it is as long as the result line says.
FAILURES = re.compile(r'^failures:\n((?:    \S.*\n)+)\ntest result: FAILED\. \d+ passed; (\d+) failed;', re.M)
LIBTEST_FAILED = 101  # its exit code after a complete run with failures
PASSED = re.compile(r'^test result: ok\. ', re.M)
SEEN_FAILING = re.compile(r'^test (\S+) \.\.\. FAILED$', re.M)
ONE_PASSED = re.compile(r'^test result: ok\. 1 passed; 0 failed;', re.M)


class Binary:
    def __init__(self, package, kind, name, executable, manifest, only=None):
        self.package, self.kind, self.name = package, kind, name
        self.executable, self.manifest = executable, manifest
        self.only = only  # the one test this process runs, when the binary is split

    @property
    def arguments(self):
        return ['--exact', self.only] if self.only else []

    @property
    def program(self):
        """Its name in the list of known failures."""
        return f'{self.package}.{self.name}.{self.kind}'

    @property
    def rerun(self):
        if self.kind == 'lib':
            return f'-p {self.package} --lib'
        return f'-p {self.package} --{self.kind} {self.name}'

    @property
    def label(self):
        label = f'{self.package}::{self.name}' if self.kind != 'lib' else f'{self.package} (lib)'
        return f'{label} {self.only}' if self.only else label


def packages():
    """Manifest path -> package name for the workspace members."""
    metadata = json.loads(subprocess.run(['cargo', 'metadata', '--no-deps', '--format-version', '1', '--locked'],
                                         check=True, capture_output=True, text=True).stdout)
    return {package['manifest_path']: package['name'] for package in metadata['packages']}


def build(command):
    """Run the cargo --no-run COMMAND; return (binaries, exit code). Compiler output passes through."""
    names = packages()
    process = subprocess.Popen([*command, '--message-format=json-render-diagnostics'],
                               stdout=subprocess.PIPE, text=True, errors='replace')
    binaries = []
    for line in process.stdout:
        try:
            message = json.loads(line)
        except ValueError:
            sys.stdout.write(line)
            continue
        if (message.get('reason') != 'compiler-artifact' or not message.get('executable')
                or not message.get('profile', {}).get('test')):
            continue
        target = message['target']
        kind = 'lib' if any(k in ('lib', 'rlib', 'proc-macro') for k in target['kind']) else target['kind'][0]
        package = names.get(message['manifest_path'], Path(message['manifest_path']).parent.name)
        binaries.append(Binary(package, kind, target['name'], message['executable'], message['manifest_path']))
    sys.stdout.flush()
    return binaries, process.wait()


def pieces(binary):
    """BINARY once for each of its tests."""
    listed = subprocess.run([binary.executable, '--list', '--format', 'terse'], cwd=Path(binary.manifest).parent,
                            env=environment(binary), capture_output=True, text=True, timeout=60, check=True).stdout
    names = [line[:-len(': test')] for line in listed.splitlines() if line.endswith(': test')]
    if not names:
        raise SystemExit(f'{binary.label} is to be split but lists no test')
    return [Binary(binary.package, binary.kind, binary.name, binary.executable, binary.manifest, name) for name in names]


def binary_caps(path):
    """(package, target) -> seconds from PATH's `package target seconds [split]` lines; text after
    # is a comment. With `split` the seconds are for each test."""
    caps = {}
    if path:
        for line in Path(path).read_text(encoding='utf-8').splitlines():
            words = line.split('#', 1)[0].split()
            if len(words) == 3 or words[3:] == ['split']:
                caps[(words[0], words[1])] = int(words[2])
    return caps


def split_names(path):
    """The (package, target) pairs that PATH's caps lines mark `split`."""
    lines = Path(path).read_text(encoding='utf-8').splitlines() if path else []
    return {tuple(words[:2]) for words in (line.split('#', 1)[0].split() for line in lines) if words[3:] == ['split']}


def serial_names(path):
    """`package target` pairs from PATH; text after # is a comment."""
    names = set()
    if path:
        for line in Path(path).read_text(encoding='utf-8').splitlines():
            words = line.split('#', 1)[0].split()
            if len(words) == 2:
                names.add(tuple(words))
    return names


@functools.cache
def toolchain_libraries():
    """The toolchain's library directories, which cargo puts on the search path: a proc-macro
    crate's test binary links the standard library dynamically."""
    return [subprocess.run(['rustc', '--print', 'target-libdir'], check=True, capture_output=True,
                           text=True).stdout.strip()]


def environment(binary):
    """What cargo itself sets when it runs a test binary."""
    env = dict(os.environ)
    env['CARGO_MANIFEST_DIR'] = str(Path(binary.manifest).parent)
    env['CARGO_PKG_NAME'] = binary.package
    search = os.pathsep.join([str(Path(binary.executable).parent), *toolchain_libraries()])
    for key in ('LD_LIBRARY_PATH', 'DYLD_FALLBACK_LIBRARY_PATH'):
        env[key] = search + (os.pathsep + env[key] if env.get(key) else '')
    return env


def stamp(binary):
    """Changes when another build writes the executable again."""
    info = os.stat(binary.executable)
    return [info.st_size, info.st_mtime_ns]


def save_plan(path, binaries):
    Path(path).write_text(json.dumps([{**vars(b), 'stamp': stamp(b)} for b in binaries], indent=1), encoding='utf-8')


def load_plan(path):
    binaries = []
    for entry in json.loads(Path(path).read_text(encoding='utf-8')):
        expected = entry.pop('stamp')
        binary = Binary(**entry)
        if stamp(binary) != expected:
            raise SystemExit(f'{binary.executable} was written again since it was planned; not testing another build')
        binaries.append(binary)
    return binaries


def has_harness(binary):
    """Whether BINARY prints libtest's result line; a target with `harness = false` need not."""
    try:
        manifest = Path(binary.manifest).read_text(encoding='utf-8')
    except OSError:
        return True
    # The build's Python has no TOML reader; cargo itself has checked the file's syntax.
    targets = re.findall(r'^\[\[test\]\]\n((?:(?!\[).*\n?)*)', manifest, re.M)
    return not any(re.search(rf'^name\s*=\s*"{re.escape(binary.name)}"', target, re.M)
                   and re.search(r'^harness\s*=\s*false\b', target, re.M) for target in targets)


def failed_tests(text, code, timed_out, harness=True):
    """The names of the failed tests, or None when the binary did not run to its end."""
    if timed_out:
        return None
    if code == 0:
        return [] if not harness or PASSED.search(text) else None
    lists = FAILURES.findall(text) if code == LIBTEST_FAILED else []
    names = [line.strip() for line in lists[-1][0].splitlines()] if lists else []
    return names if names and len(names) == int(lists[-1][1]) else None


def load():
    """The load average of the last minute, of the whole machine also inside a container, for each processor."""
    return os.getloadavg()[0] / (os.cpu_count() or 1)


def execute(binary, cap, *arguments):
    """Run BINARY for at most CAP seconds; return (output text, exit code, timed out)."""
    process = subprocess.Popen([binary.executable, *arguments], cwd=Path(binary.manifest).parent, env=environment(binary),
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                               start_new_session=True)
    expired = threading.Event()

    def stop():
        expired.set()
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except OSError:  # gone already; macOS can answer EPERM for an ended group
            pass

    timer = threading.Timer(cap, stop)
    timer.start()
    head, tail, size = bytearray(), deque(), 0
    try:
        for chunk in iter(lambda: process.stdout.read(65536), b''):
            size += len(chunk)
            if len(head) < OUTPUT_LIMIT // 2:
                head += chunk
            else:
                tail.append(chunk)
                while sum(map(len, tail)) > OUTPUT_LIMIT // 2 and len(tail) > 1:
                    tail.popleft()
        code = process.wait()
    finally:
        timer.cancel()
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except OSError:  # gone already; macOS can answer EPERM for an ended group
            pass
    text = head.decode('utf-8', 'replace')
    if tail:
        text += f'\n[output cut: {size} bytes in all]\n' + b''.join(tail).decode('utf-8', 'replace')
    return text, code, expired.is_set()


class Runner:
    def __init__(self, deadline, cap, serial_cap, caps=None, calm_wait=0):
        self.deadline, self.cap, self.serial_cap = deadline, cap, serial_cap
        self.caps = caps or {}
        self.lock = threading.Lock()
        self.failed = False
        self.results = {}
        self.not_run = []
        self.repeated = []
        self.seen_failing = {}  # program that did not finish -> tests it had called failed by then
        self.stopped = {}  # (program, its split test or None) stopped at the time cap -> that cap
        self.took = {}  # (program, its split test or None) -> seconds of the first run
        self.calm_wait, self.waited = calm_wait, 0
        self.loads = []

    def cap_of(self, binary, cap):
        return self.caps.get((binary.package, binary.name), cap)

    def lane(self, queue, cap):
        while True:
            with self.lock:
                if not queue:
                    return
                binary = queue.popleft()
                left = self.deadline - time.time() - DEADLINE_MARGIN
                if left < 1:
                    print(f'     Not run: {binary.label}', flush=True)
                    self.failed = True
                    self.not_run.append(binary.program)
                    continue
            started = time.monotonic()
            try:
                text, code, timed_out = execute(binary, min(self.cap_of(binary, cap), left), *binary.arguments)
            except Exception as error:  # noqa: BLE001 - a runner fault must not drop the binary
                text, code, timed_out = f'test runner could not run this binary: {error!r}\n', -1, False
            seconds = round(time.monotonic() - started)
            with self.lock:
                print(f'     Running {binary.name} ({binary.executable})')
                sys.stdout.write(text if text.endswith('\n') or not text else text + '\n')
                if timed_out:
                    print(f'error: test timed out after {seconds} s, to rerun pass `{binary.rerun}`')
                elif code != 0:
                    print(f'error: test failed, to rerun pass `{binary.rerun}`')
                print(f'     Finished {binary.label} in {seconds} s', flush=True)
                self.failed |= timed_out or code != 0
                self.took[(binary.program, binary.only)] = seconds
                if timed_out:
                    self.stopped[(binary.program, binary.only)] = self.cap_of(binary, cap)
                self.record(binary, failed_tests(text, code, timed_out, has_harness(binary)), seconds, text)

    def record(self, binary, failed, seconds, text=''):
        """Add what BINARY, or one test of it, gave. `open` holds what did not finish: tests of a
        split program, or None for a whole one. `failed` holds the failures of what did."""
        before = self.results.get(binary.program, {'failed': [], 'open': [], 'seconds': 0})
        self.results[binary.program] = {'failed': [*before['failed'], *(failed or [])],
                                        'open': [*before['open'], *([binary.only] if failed is None else [])],
                                        'seconds': before['seconds'] + seconds}
        if failed is None and not binary.only:
            self.seen_failing[binary.program] = SEEN_FAILING.findall(text)

    def repeat(self, binaries, known):
        """Run what did not finish, then each failure that is not KNOWN, once more: one after
        another with nothing beside them, the programs that took longest last, so that one
        long program cannot leave the others without time."""
        by_name = {binary.program: binary for binary in binaries}
        again = [program for program in sorted(self.results, key=lambda name: (self.results[name]['seconds'], name))
                 if self.results[program]['open'] or set(self.results[program]['failed']) - set(known.get(program, []))]
        for index, program in enumerate(again):
            needed = sum(self.reserve(by_name[name], known.get(name, [])) for name in again[index:])
            binary, done = by_name[program], set(known.get(program, []))
            for test in self.results[program]['open']:
                entry, failed = self.once_more(binary, test, needed)
                self.note(entry)
                if failed is None:
                    continue
                result = self.results[program]
                self.results[program] = {**result, 'failed': [*result['failed'], *failed],
                                         'open': [other for other in result['open'] if other != test]}
                if test:
                    done.add(test)  # this was its second run
                else:
                    for name in self.seen_failing.get(program, []):
                        if name not in failed and name not in done:
                            self.note({'program': program, 'test': name, 'passed': True, 'finished': True})
            for test in self.results[program]['failed']:
                if test not in done:
                    self.note(self.once_more(binary, test, needed)[0])

    def note(self, entry):
        self.repeated.append(entry)
        print(f'     Repeated alone: {json.dumps(entry)}', flush=True)

    def second_cap(self, binary, test):
        return max(self.cap_of(binary, self.serial_cap), 2 * self.stopped.get((binary.program, test), 0))

    def reserve(self, binary, known):
        """The seconds that the second runs of BINARY need. One test of a program that ran as a
        whole counts as long as the program, within TEST_RESERVE: libtest does not say how long each takes."""
        program, result = binary.program, self.results[binary.program]
        first = [self.stopped.get((program, test)) for test in result['open']]
        opened = sum(max(cap, min(STOPPED_RESERVE, self.second_cap(binary, test))) if cap else self.took.get((program, test), 0)
                     for cap, test in zip(first, result['open']))
        least, most = TEST_RESERVE
        one = max(least, min(self.took.get((program, None), 0), most))
        return opened + sum(self.took.get((program, test), one)
                            for test in set(result['failed']) - set(known))

    def calm(self, needed):
        """Wait while the machine is crowded, but keep the NEEDED seconds; return whether it is calm."""
        started = time.monotonic()
        while load() > CALM_LOAD:
            waited = time.monotonic() - started
            left = min(self.calm_wait - self.waited - waited, self.deadline - time.time() - DEADLINE_MARGIN - needed)
            if left <= 0:
                self.waited += waited
                return False
            time.sleep(min(LOAD_SECONDS, left))
        self.waited += time.monotonic() - started
        return True

    def watch(self, ended):
        """Note the load of the machine until ENDED is set."""
        while not ended.wait(LOAD_SECONDS):
            self.loads.append(load())

    def machine(self):
        """How busy the machine was, for the report. A load of 1 keeps every processor busy."""
        return {'processors': os.cpu_count(), 'crowded_above': CALM_LOAD, 'waited_seconds': round(self.waited),
                'load_median': round(statistics.median(self.loads), 2) if self.loads else None,
                'load_highest': round(max(self.loads), 2) if self.loads else None}

    def once_more(self, binary, test, needed):
        """Run TEST, or the whole BINARY without one; return (the entry for the report, its failed tests)."""
        entry = {'program': binary.program, 'test': test, 'passed': False, 'finished': False}
        crowded = not self.calm(needed)
        left = self.deadline - time.time() - DEADLINE_MARGIN
        if left < 1:
            return {**entry, 'reason': 'no time left'}, None
        first_cap = self.stopped.get((binary.program, test))
        cap = min(self.second_cap(binary, test), left)
        started = time.monotonic()
        text, code, timed_out = execute(binary, cap, *(['--exact', test] if test else []))
        seconds = round(time.monotonic() - started)
        failed = failed_tests(text, code, timed_out, has_harness(binary))
        entry = {**entry, 'finished': failed is not None, 'seconds': seconds, 'crowded': crowded,
                 **({'first_cap': first_cap} if first_cap else {})}
        if failed is not None and test is None:
            return {**entry, 'passed': True}, failed  # its failures are looked at one by one
        if failed == [] and ONE_PASSED.search(text):
            return {**entry, 'passed': True}, []
        sys.stdout.write(text[-20000:] + '\n')
        stopped = 'stopped at its time limit' if cap < left else 'no time left'
        return {**entry, 'reason': stopped if timed_out else 'failed again'}, (
            None if failed is None else [test])


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--jobs', type=int, default=6, help='binaries run at once, the serial lane included')
    parser.add_argument('--binary-timeout', type=int, default=120, help='seconds one binary may run')
    parser.add_argument('--serial-file', help='file of `package target` lines run one at a time')
    parser.add_argument('--serial-timeout', type=int, default=300, help='seconds one serial binary may run')
    parser.add_argument('--caps-file', help='file of `package target seconds` lines with their own cap')
    parser.add_argument('--known', help='JSON list of the known failures; anything else that fails is repeated alone')
    parser.add_argument('--calm-wait', type=int, default=0, help='seconds the second runs may wait in all for a calm machine')
    parser.add_argument('--results', help='file for the result of every binary, for scripts/test-gate.py')
    parser.add_argument('--privileged', help='file of `package target` lines this run leaves out; the target * means all')
    parser.add_argument('--plan', help='file for the binaries --privileged leaves out')
    parser.add_argument('--from-plan', help='run the binaries of this --plan file instead of building')
    parser.add_argument('command', nargs=argparse.REMAINDER, help='-- then the cargo test --no-run command')
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if bool(command) == bool(args.from_plan) or bool(args.privileged) != bool(args.plan):
        parser.error('give a cargo command or --from-plan, and --privileged together with --plan')
    if args.jobs < 1 or args.binary_timeout < 1 or args.serial_timeout < 1:
        parser.error('give positive limits')
    deadline = float(os.environ.get('TEST_REPORT_DEADLINE') or time.time() + 365 * 86400)
    binaries, built = (load_plan(args.from_plan), 0) if args.from_plan else build(command)
    if args.privileged:
        names = serial_names(args.privileged)
        apart = [b for b in binaries if {(b.package, b.name), (b.package, '*')} & names]
        binaries = [b for b in binaries if b not in apart]
        save_plan(args.plan, apart)
    serial = serial_names(args.serial_file)
    alone = deque(b for b in binaries if (b.package, b.name) in serial)
    caps, split = binary_caps(args.caps_file), split_names(args.caps_file)
    binaries = [piece for b in binaries for piece in (pieces(b) if (b.package, b.name) in split else [b])]
    # Known long binaries start first, longest first, so none is left for the deadline.
    rest = deque(sorted((b for b in binaries if (b.package, b.name) not in serial),
                        key=lambda b: -caps.get((b.package, b.name), 0)))
    print(f'     Planned {len(binaries)} test binaries ({len(alone)} one at a time)', flush=True)
    runner = Runner(deadline, args.binary_timeout, args.serial_timeout, caps, args.calm_wait)
    ended = threading.Event()
    threading.Thread(target=runner.watch, args=(ended,), daemon=True).start()
    lanes = [threading.Thread(target=runner.lane, args=(alone, args.serial_timeout))] if alone else []
    lanes += [threading.Thread(target=runner.lane, args=(rest, args.binary_timeout))
              for _ in range(max(args.jobs - len(lanes), 1))]
    for lane in lanes:
        lane.start()
    for lane in lanes:
        lane.join()
    if args.known:
        runner.repeat(binaries, json.loads(Path(args.known).read_text(encoding='utf-8')))
    ended.set()
    if args.results:
        Path(args.results).write_text(json.dumps({'built': built == 0, 'programs': runner.results,
                                                  'not_run': runner.not_run, 'repeated': runner.repeated,
                                                  'machine': runner.machine()}, indent=1),
                                      encoding='utf-8')
    sys.exit(0 if built == 0 and not runner.failed else 101)


if __name__ == '__main__':
    main()
