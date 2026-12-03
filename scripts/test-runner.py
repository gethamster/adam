#!/usr/bin/env python3
"""Build the workspace test binaries once, then run them in parallel, each under a time cap.

`cargo test` runs one test binary after another, so a few binaries whose failing
tests wait out their own timeouts used the release build's whole test budget
(build 76dcbb01: 16 of about 411 binaries ran in 1,800 s, one took 1,000 s).
This runs JOBS binaries at a time. A binary that runs past its cap is stopped
and reported as timed out, so a hang is a visible failure, not lost coverage.

Binaries named in the caps file get their own longer cap and start first, so a known
long binary does not run past the deadline at the end of the queue.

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
"""
import argparse
import functools
import json
import os
import signal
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


class Binary:
    def __init__(self, package, kind, name, executable, manifest):
        self.package, self.kind, self.name = package, kind, name
        self.executable, self.manifest = executable, manifest

    @property
    def rerun(self):
        if self.kind == 'lib':
            return f'-p {self.package} --lib'
        return f'-p {self.package} --{self.kind} {self.name}'

    @property
    def label(self):
        return f'{self.package}::{self.name}' if self.kind != 'lib' else f'{self.package} (lib)'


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


def binary_caps(path):
    """(package, target) -> seconds from PATH's `package target seconds` lines; text after # is
    a comment."""
    caps = {}
    if path:
        for line in Path(path).read_text(encoding='utf-8').splitlines():
            words = line.split('#', 1)[0].split()
            if len(words) == 3:
                caps[(words[0], words[1])] = int(words[2])
    return caps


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


def execute(binary, cap):
    """Run BINARY for at most CAP seconds; return (output text, exit code, timed out)."""
    process = subprocess.Popen([binary.executable], cwd=Path(binary.manifest).parent, env=environment(binary),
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
    def __init__(self, deadline, cap, serial_cap, caps=None):
        self.deadline, self.cap, self.serial_cap = deadline, cap, serial_cap
        self.caps = caps or {}
        self.lock = threading.Lock()
        self.failed = False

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
                    continue
            started = time.monotonic()
            try:
                own = self.caps.get((binary.package, binary.name), cap)
                text, code, timed_out = execute(binary, min(own, left))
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


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--jobs', type=int, default=6, help='binaries run at once, the serial lane included')
    parser.add_argument('--binary-timeout', type=int, default=120, help='seconds one binary may run')
    parser.add_argument('--serial-file', help='file of `package target` lines run one at a time')
    parser.add_argument('--serial-timeout', type=int, default=300, help='seconds one serial binary may run')
    parser.add_argument('--caps-file', help='file of `package target seconds` lines with their own cap')
    parser.add_argument('command', nargs=argparse.REMAINDER, help='-- then the cargo test --no-run command')
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if not command or args.jobs < 1 or args.binary_timeout < 1 or args.serial_timeout < 1:
        parser.error('give positive limits and a cargo test --no-run command after --')
    deadline = float(os.environ.get('TEST_REPORT_DEADLINE') or time.time() + 365 * 86400)
    binaries, built = build(command)
    serial = serial_names(args.serial_file)
    alone = deque(b for b in binaries if (b.package, b.name) in serial)
    caps = binary_caps(args.caps_file)
    # Known long binaries start first, longest first, so none is left for the deadline.
    rest = deque(sorted((b for b in binaries if (b.package, b.name) not in serial),
                        key=lambda b: -caps.get((b.package, b.name), 0)))
    print(f'     Planned {len(binaries)} test binaries ({len(alone)} one at a time)', flush=True)
    runner = Runner(deadline, args.binary_timeout, args.serial_timeout, caps)
    lanes = [threading.Thread(target=runner.lane, args=(alone, args.serial_timeout))] if alone else []
    lanes += [threading.Thread(target=runner.lane, args=(rest, args.binary_timeout))
              for _ in range(max(args.jobs - len(lanes), 1))]
    for lane in lanes:
        lane.start()
    for lane in lanes:
        lane.join()
    sys.exit(0 if built == 0 and not runner.failed else 101)


if __name__ == '__main__':
    main()
