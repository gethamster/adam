#!/usr/bin/env python3
"""Run a test command and record its results as a report.

Saves the command's output to <name>.log only (at most LOG_LIMIT bytes),
records each libtest result line under its test binary, writes the summary as
JSON and prints a summary of at most a few KB. The build's own log is capped
by the Releases worker (4 MiB for the whole call), so the test output must
never reach stdout. Test failures, compile errors and timeouts are recorded in
the report and this script still exits 0, so the caller goes on to its next run;
scripts/test-gate.py then decides whether the build may publish.
Only a failure to write the report is an error here.
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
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
# scripts/test-runner.py stops a binary at its time cap, says what it planned and
# what the deadline left out.
TIMED_OUT = re.compile(r'^error: test timed out after \d+ s, to rerun pass `(?P<rerun>[^`]+)`')
PLANNED = re.compile(r'^\s+Planned (?P<count>\d+) test binaries')
NOT_RUN = re.compile(r'^\s+Not run: (?P<name>.+?)\s*$')
STATUS = {'ok': 'passed', 'FAILED': 'failed', 'ignored': 'ignored'}
MIN_SECONDS = 60
# Only these lines matter to parse(); everything else stays in the log file.
RELEVANT = re.compile(r'^(?:test |error: |\s+Running |\s+Doc-tests |\s+Planned |\s+Not run: )')
LOG_LIMIT = 64 * 1024 * 1024
# The printed summary names at most this many failures of each kind, each cut
# to SUMMARY_LINE characters: about 10 KB in all.
SUMMARY_NAMES = 25
SUMMARY_LINE = 200


def run(command, log_path, timeout):
    """Save combined output to the log; return the lines parse() needs, exit code and whether it timed out."""
    lines = []
    expired = threading.Event()
    written = 0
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
                if written < LOG_LIMIT:
                    log.write(line)
                    written += len(line)
                    if written >= LOG_LIMIT:
                        log.write(f'[log truncated at {LOG_LIMIT} bytes; results are still counted]\n')
                if RELEVANT.match(line):
                    lines.append(line.rstrip('\n'))
            code = process.wait()
        finally:
            timer.cancel()
    return lines, code, expired.is_set()


def parse(lines):
    """Group libtest result lines by status, each named <binary>::<test>."""
    results = {**{status: [] for status in STATUS.values()}, 'failed_targets': [], 'timed_out_targets': [],
               'not_run': [], 'binaries': [], 'planned_binaries': None}
    binary = ''
    for line in lines:
        found = TIMED_OUT.match(line)
        if found:
            results['timed_out_targets'].append(found.group('rerun'))
            continue
        found = PLANNED.match(line)
        if found:
            results['planned_binaries'] = int(found.group('count'))
            continue
        found = NOT_RUN.match(line)
        if found:
            results['not_run'].append(found.group('name'))
            continue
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
    if args.target_dir and args.min_free_gb:
        args.target_dir.mkdir(parents=True, exist_ok=True)
        room = free_gb(args.target_dir) + used_gb(args.target_dir)
        if room < args.min_free_gb:
            return f'{room:.1f} GiB free or already cached is under the {args.min_free_gb} GiB the run needs'
    left = int(args.until - time.time())  # last: measuring the target takes time
    if left < MIN_SECONDS:
        return f'{left} s left is under {MIN_SECONDS} s'
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='directory for the report files')
    parser.add_argument('--name', default='adam-test-report', help='report file stem')
    parser.add_argument('--until', type=float, required=True, help='Unix time at which the run is stopped')
    parser.add_argument('--target-dir', type=Path, help='persistent cargo target directory the run writes')
    parser.add_argument('--min-free-gb', type=float, default=0, help='skip unless the target disk has this much free, counting what the target holds')
    parser.add_argument('command', nargs=argparse.REMAINDER, help='-- then the test command')
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ['--'] else args.command
    if not command:
        parser.error('give a test command after --')
    args.output.mkdir(parents=True, exist_ok=True)
    log_path = args.output / (args.name + '.log')
    started = time.monotonic()
    reason = skip_reason(args)
    skipped = reason is not None
    timeout = max(int(args.until - time.time()), 1)
    if skipped:
        lines, code, timed_out = [f'skipped: {reason}'], None, False
        log_path.write_text(lines[0] + '\n', encoding='utf-8')
    else:
        try:
            os.environ['TEST_REPORT_DEADLINE'] = str(int(args.until))
            lines, code, timed_out = run(command, log_path, timeout)
        except OSError as error:
            lines, code, timed_out = [f'could not start the test command: {error}'], None, False
            log_path.write_text(lines[0] + '\n', encoding='utf-8')
    results = parse(lines)
    counts = {status: len(names) for status, names in results.items() if isinstance(names, list) and status != 'binaries'}
    counts['binaries_run'] = len(results['binaries'])
    report = {'command': command, 'skipped': reason, 'timeout_seconds': timeout,
              'exit_code': code, 'timed_out': timed_out,
              'duration_seconds': round(time.monotonic() - started, 1), 'counts': counts, **results}
    (args.output / (args.name + '.json')).write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(f"test report: {counts['passed']} passed, {counts['failed']} failed, "
          f"{counts['ignored']} ignored, exit {code}{', timed out' if timed_out else ''}{', skipped' if skipped else ''}")
    print(f"{counts['binaries_run']} of {results['planned_binaries'] or '?'} test binaries ran, "
          f"{counts['failed_targets']} failed, {counts['timed_out_targets']} timed out, {counts['not_run']} not run; "
          f"full output in {log_path.name}")
    summarise('TIMED OUT', results['timed_out_targets'])
    summarise('FAILED TARGET', results['failed_targets'])
    summarise('FAILED', results['failed'])


def summarise(label, names):
    """Print the first SUMMARY_NAMES names, each shortened; the JSON report has all of them."""
    for name in names[:SUMMARY_NAMES]:
        print(f'{label} {name[:SUMMARY_LINE]}')
    if len(names) > SUMMARY_NAMES:
        print(f'{label}: {len(names) - SUMMARY_NAMES} more in the JSON report')


if __name__ == '__main__':
    main()
