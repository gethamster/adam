#!/usr/bin/env python3
"""Fold a second test report over a first one.

The second report is authoritative for every test binary it ran: the first
report's results and failed targets for those binaries are replaced by the
second's. Used to re-run the few targets that need extra container
privileges in a separate step while the rest of the workspace runs without
them. Writes <name>.json and a <name>.log that holds both runs' logs.

The merged report is the build's test gate: after writing it, the script exits
1 and names the failing targets unless every test passed and no target failed,
timed out or was left unrun.
"""
import argparse
import json
import sys
from pathlib import Path

LISTS = ('passed', 'failed', 'ignored')


def binary(test):
    return test.split('::', 1)[0]


def target_binary(target):
    """The binary a cargo rerun hint names: `-p a-b --lib` -> a_b, `-p x --test t` -> t."""
    words = target.split()
    for flag in ('--test', '--bin'):
        if flag in words and words.index(flag) + 1 < len(words):
            return words[words.index(flag) + 1]
    if '-p' in words and words.index('-p') + 1 < len(words):
        return words[words.index('-p') + 1].replace('-', '_')
    return None


def merge(base, override):
    # Every binary the re-run started, including ones whose harness prints no test lines.
    replaced = set(override.get('binaries', []))
    replaced |= {binary(test) for key in LISTS for test in override.get(key, [])}
    replaced |= {target_binary(target) for target in override.get('failed_targets', [])} - {None}
    merged = {key: [test for test in base.get(key, []) if binary(test) not in replaced]
              + list(override.get(key, [])) for key in LISTS}
    for key in ('failed_targets', 'timed_out_targets'):
        merged[key] = [target for target in base.get(key, [])
                       if target_binary(target) not in replaced] + list(override.get(key, []))
    # `package::target` or `package (lib)` labels of binaries the deadline left out.
    merged['not_run'] = [label for label in base.get('not_run', [])
                         if label.split('::')[-1].replace('-', '_').split(' ')[0] not in replaced]
    report = {key: base.get(key) for key in ('command', 'skipped', 'timeout_seconds', 'exit_code', 'timed_out')}
    report['duration_seconds'] = round(base.get('duration_seconds', 0) + override.get('duration_seconds', 0), 1)
    report['runs'] = [{key: run.get(key) for key in ('command', 'skipped', 'exit_code', 'timed_out', 'duration_seconds')}
                      for run in (base, override)]
    report['counts'] = {key: len(merged[key]) for key in (*LISTS, 'failed_targets', 'timed_out_targets', 'not_run')}
    report.update(merged)
    report['binaries'] = sorted(set(base.get('binaries', [])) | replaced)
    report['planned_binaries'] = base.get('planned_binaries')
    report['counts']['binaries_run'] = len(report['binaries'])
    report['exit_code'] = 0 if not problems(report) else 1
    return report


NAMED = 40  # names per kind in the failure message; the report holds them all
DETAIL_LINES = 12  # lines of each failed test's own output in the failure message
DETAIL_WIDTH = 300  # characters per line of that output
DETAIL_TESTS = 20  # failed tests whose output the message shows


def failure_details(failed, logs):
    """Each failed test's own output (its panic) from the run logs, a few short lines each.

    A failed build keeps no report files, so the message is the only place that text survives.
    """
    lines = [line for log in logs for line in log.splitlines()]
    details = []
    for test in failed[:DETAIL_TESTS]:
        name = test.split('::', 1)[-1]
        header = f'---- {name} stdout ----'
        if header not in lines:
            continue
        start = lines.index(header) + 1
        body = []
        for line in lines[start:]:
            if line.startswith('---- ') or line.strip() in ('failures:', 'successes:'):
                break
            if line.strip():
                body.append(line.rstrip()[:DETAIL_WIDTH])
            if len(body) == DETAIL_LINES:
                body.append('...')
                break
        details.append(f'{test}:\n  ' + '\n  '.join(body))
    return details


def problems(report):
    """One line per kind of failure that keeps the merged report from being green."""
    lines = []
    for key, label in (('failed_targets', 'failed targets'), ('timed_out_targets', 'timed-out targets'),
                       ('not_run', 'targets not run'), ('failed', 'failed tests')):
        names = report.get(key) or []
        if names:
            more = f' (and {len(names) - NAMED} more)' if len(names) > NAMED else ''
            lines.append(f'{len(names)} {label}: ' + '; '.join(names[:NAMED]) + more)
    if any(run.get('skipped') for run in report.get('runs', [])):
        lines.append('a test run was skipped: ' + '; '.join(
            str(run['skipped']) for run in report['runs'] if run.get('skipped')))
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True, help='directory for the merged report')
    parser.add_argument('--name', default='adam-test-report', help='merged report file stem')
    parser.add_argument('base', type=Path, help='report JSON of the main run')
    parser.add_argument('override', type=Path, help='report JSON of the re-run that replaces its binaries')
    args = parser.parse_args()
    base = json.loads(args.base.read_text(encoding='utf-8'))
    override = json.loads(args.override.read_text(encoding='utf-8'))
    report = merge(base, override)
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / (args.name + '.json')).write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    logs = [path.with_suffix('.log') for path in (args.base, args.override)]
    (args.output / (args.name + '.log')).write_text(
        ''.join(log.read_text(encoding='utf-8', errors='replace') for log in logs if log.exists()), encoding='utf-8')
    counts = report['counts']
    print(f"merged test report: {counts['passed']} passed, {counts['failed']} failed, "
          f"{counts['ignored']} ignored, {counts['failed_targets']} failed and {counts['timed_out_targets']} timed out "
          f"test targets, {counts['not_run']} not run")
    failures = problems(report)
    if failures:
        texts = [log.read_text(encoding='utf-8', errors='replace') for log in logs if log.exists()]
        details = failure_details(report.get('failed') or [], texts)
        message = 'the workspace tests are not green, so the build fails:\n' + '\n'.join(failures)
        if details:
            message += '\nfailed test output:\n' + '\n'.join(details)
        print(message)
        print(message, file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
