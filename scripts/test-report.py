#!/usr/bin/env python3
"""Run a test command as a report, never as a gate.

Streams and saves the command's output, records each libtest result line
under its test binary, and writes the summary as JSON. Test failures, compile
errors and timeouts are recorded in the report and this script still exits 0,
so the caller's build continues. Only a failure to write the report is an error.
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

RESULT = re.compile(r'^test (?P<name>\S.*?) \.\.\. (?P<status>ok|FAILED|ignored)\b')
# `Running unittests src/lib.rs (/target/release/deps/adam_cli-0f1e2d3c)` or `Doc-tests adam_cli`.
RUNNING = re.compile(r'^\s+Running .*\((?P<path>[^)]+)\)\s*$')
DOCTESTS = re.compile(r'^\s+Doc-tests (?P<crate>\S+)')
# Cargo names every test target that failed, including one that crashed or
# failed to build before printing any per-test result.
TARGET = re.compile(r'^error: (?:test failed, to rerun pass `(?P<rerun>[^`]+)`|could not compile `(?P<crate>[^`]+)` \((?P<kind>[^)]+)\))')
STATUS = {'ok': 'passed', 'FAILED': 'failed', 'ignored': 'ignored'}
MIN_SECONDS = 60


def run(command, log_path, timeout):
    """Stream combined output to stdout and the log; return lines, exit code and whether it timed out."""
    lines = []
    expired = threading.Event()
    with log_path.open('w', encoding='utf-8') as log:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   text=True, errors='replace', start_new_session=True)

        def stop():
            expired.set()
            os.killpg(process.pid, signal.SIGKILL)

        timer = threading.Timer(timeout, stop)
        timer.start()
        try:
            for line in process.stdout:
                sys.stdout.write(line)
                log.write(line)
                lines.append(line.rstrip('\n'))
            code = process.wait()
        finally:
            timer.cancel()
    return lines, code, expired.is_set()


def parse(lines):
    """Group libtest result lines by status, each named <binary>::<test>."""
    results = {**{status: [] for status in STATUS.values()}, 'failed_targets': [], 'binaries': []}
    binary = ''
    for line in lines:
        found = TARGET.match(line)
        if found:
            target = found.group('rerun') or f"{found.group('crate')} ({found.group('kind')}) did not compile"
            results['failed_targets'].append(target)
            continue
        found = RUNNING.match(line)
        if found:
            binary = re.sub(r'-[0-9a-f]{8,}$', '', Path(found.group('path')).name)
            results['binaries'].append(binary)
            continue
        found = DOCTESTS.match(line)
        if found:
            binary = found.group('crate') + '(doc)'
            continue
        found = RESULT.match(line)
        if found:
            name = found.group('name')
            results[STATUS[found.group('status')]].append(f'{binary}::{name}' if binary else name)
    return results


def free_gb(path):
    return shutil.disk_usage(path).free / 1024**3


def used_gb(path):
    """What the persistent test target already holds: a warm run reuses it."""
    result = subprocess.run(['du', '-sk', str(path)], capture_output=True, text=True, check=False)
    return int(result.stdout.split()[0]) / 1024**2 if result.returncode == 0 and result.stdout else 0.0


def skip_reason(args):
    """Why the run should not start, or None."""
    if args.timeout < MIN_SECONDS:
        return f'{args.timeout} s left is under {MIN_SECONDS} s'
    if args.target_dir and args.min_free_gb:
        args.target_dir.mkdir(parents=True, exist_ok=True)
        room = free_gb(args.target_dir) + used_gb(args.target_dir)
        if room < args.min_free_gb:
            return f'{room:.1f} GiB free or already cached is under the {args.min_free_gb} GiB the run needs'
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='directory for the report files')
    parser.add_argument('--name', default='adam-test-report', help='report file stem')
    parser.add_argument('--timeout', type=int, default=1800, help='seconds before the run is stopped')
    parser.add_argument('--target-dir', type=Path, help='persistent cargo target directory the run writes')
    parser.add_argument('--min-free-gb', type=float, default=0, help='skip unless the target disk has this much free, counting what the target holds')
    parser.add_argument('command', nargs=argparse.REMAINDER, help='-- then the test command')
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if not command or args.timeout < 0:
        parser.error('give a --timeout of 0 or more seconds and a test command after --')
    args.output.mkdir(parents=True, exist_ok=True)
    log_path = args.output / (args.name + '.log')
    started = time.monotonic()
    reason = skip_reason(args)
    skipped = reason is not None
    if skipped:
        lines, code, timed_out = [f'skipped: {reason}'], None, False
        log_path.write_text(lines[0] + '\n', encoding='utf-8')
    else:
        try:
            lines, code, timed_out = run(command, log_path, args.timeout)
        except OSError as error:
            lines, code, timed_out = [f'could not start the test command: {error}'], None, False
            log_path.write_text(lines[0] + '\n', encoding='utf-8')
    results = parse(lines)
    counts = {status: len(names) for status, names in results.items() if status != 'binaries'}
    report = {'command': command, 'skipped': reason, 'timeout_seconds': args.timeout,
              'exit_code': code, 'timed_out': timed_out,
              'duration_seconds': round(time.monotonic() - started, 1), 'counts': counts, **results}
    (args.output / (args.name + '.json')).write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(f"test report (not a gate): {counts['passed']} passed, {counts['failed']} failed, "
          f"{counts['ignored']} ignored, exit {code}{', timed out' if timed_out else ''}{', skipped' if skipped else ''}")
    print(f"{counts['failed_targets']} failed test targets")
    for name in results['failed_targets']:
        print(f'FAILED TARGET {name}')
    for name in results['failed']:
        print(f'FAILED {name}')


if __name__ == '__main__':
    main()
