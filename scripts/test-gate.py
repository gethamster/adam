#!/usr/bin/env python3
"""Decide whether a build's test runs allow it to publish, and say why not.

Reads what scripts/test-report.py and scripts/test-runner.py wrote for each run
(<name>.json, <name>.log and <name>-results.json) and joins them in one report.
The build stops, naming the reason, unless

- every run ran to its end: a run that was skipped, stopped or did not compile, and a
  binary that never ran or never finished, is not a pass;
- every failed test is on the list of known failures, or passed when the runner repeated
  it alone. The report names each test that needed the second run.

The list comes with the build as a setting, not from this source; without a readable list
the build stops. A listed test that passes stops nothing. The report names it, so that
its line can be taken off the list.

It also names each test that finished only after its time cap, so that one that has become
slower is noticed, each that had no time for a second run, and how busy the machine was.
"""
import argparse
import json
import sys
from pathlib import Path

LISTS = ('passed', 'failed', 'ignored')
NAMED = 40  # names per kind in the failure message; the report holds them all
DETAIL_LINES = 12  # lines of each failed test's own output in the failure message
DETAIL_WIDTH = 300  # characters per line of that output
DETAIL_TESTS = 20  # failed tests whose output the message shows


def pairs(names):
    """{program: [test]} as a set of (program, test)."""
    return {(program, test) for program, tests in names.items() for test in tests}


def load(path):
    """A run's report, with the results of its binaries, or None for those when the run did not get there."""
    report = json.loads(path.read_text(encoding='utf-8'))
    results = path.with_name(path.stem + '-results.json')
    log = path.with_suffix('.log')
    last = [line.strip() for line in log.read_text(encoding='utf-8', errors='replace').splitlines() if line.strip()] if log.exists() else []
    return {**report, 'name': path.stem, 'last_words': ' / '.join(last[-3:])[-DETAIL_WIDTH:],
            'results': json.loads(results.read_text(encoding='utf-8')) if results.exists() else None}


def incomplete(run):
    """Why this run is no complete test run, or None."""
    if run.get('skipped'):
        return f"{run['name']} was skipped: {run['skipped']}"
    if run.get('timed_out'):
        return f"{run['name']} was stopped after {run['timeout_seconds']} s"
    if not run['results']:
        return f"{run['name']} ended without results (exit code {run.get('exit_code')}): {run.get('last_words')}"
    if not run['results']['built']:
        return f"{run['name']}: not every test compiled: " + '; '.join(run.get('failed_targets', [])[:NAMED])
    if not run['results']['programs']:
        return f"{run['name']} ran no test"
    return None


def read_known(text):
    """The list of known failures, {program: [test]}; anything else stops the build."""
    known = json.loads(text)
    if not (isinstance(known, dict) and all(isinstance(tests, list) and tests and all(isinstance(test, str) for test in tests)
                                            for tests in known.values())):
        raise ValueError('it is not {"program": ["test", ...]}')
    return known


def judge(runs, known):
    """(what keeps the build from publishing, the findings for the report)."""
    known = pairs(known)
    problems = [reason for reason in map(incomplete, runs) if reason]
    done = [run['results'] for run in runs if run['results']]
    programs = {program: result for results in done for program, result in results['programs'].items()}
    repeated = [entry for results in done for entry in results['repeated']]
    passed_alone = {(entry['program'], entry['test']) for entry in repeated if entry['passed']}
    failed = pairs({program: result['failed'] for program, result in programs.items()})
    not_run = sorted(name for results in done for name in results['not_run'])
    unfinished = sorted(program for program, result in programs.items() if result['open'])
    unknown = sorted(' '.join(name) for name in failed - known - passed_alone)
    for label, names in (('test programs did not run', not_run), ('test programs did not finish', unfinished),
                         ('failed tests are not on the list of known failures', unknown)):
        if names:
            more = f' (and {len(names) - NAMED} more)' if len(names) > NAMED else ''
            problems.append(f'{len(names)} {label}: ' + '; '.join(names[:NAMED]) + more)
    open_programs = {*not_run, *unfinished}
    findings = {'known_failures': sorted(' '.join(name) for name in failed & known),
                'known_but_passed': sorted(' '.join(name) for name in known - failed if name[0] not in open_programs),
                'needed_a_second_run': sorted(f"{entry['program']} {entry['test'] or '(whole program)'}"
                                              for entry in repeated if entry['passed']),
                'needed_more_than_its_cap': sorted(f"{entry['program']} {entry['test'] or '(whole program)'}: "
                                                   f"{entry['seconds']} s, cap {entry['first_cap']} s" for entry in repeated
                                                   if entry.get('finished') and entry.get('first_cap') and entry['seconds'] > entry['first_cap']),
                'no_time_for_a_second_run': sorted(f"{entry['program']} {entry['test'] or '(whole program)'}"
                                                   for entry in repeated if entry.get('reason') == 'no time left'),
                'unknown_failures': unknown, 'unfinished': unfinished, 'not_run': not_run, 'repeated': repeated}
    return problems, findings


def busy(run):
    """One line on how busy the machine was in RUN, or None when it did not get that far."""
    results = run['results'] or {}
    machine, again = results.get('machine'), [entry for entry in results.get('repeated', []) if 'crowded' in entry]
    if not machine:
        return None
    return (f"MACHINE {run['name']}: {machine['processors']} processors; load for each {machine['load_median']} in the middle, "
            f"{machine['load_highest']} at most, crowded above {machine['crowded_above']}; waited {machine['waited_seconds']} s "
            f"for a calm moment; {sum(entry['crowded'] for entry in again)} of {len(again)} second runs were still crowded")


def failure_details(unknown, logs):
    """The own output (the panic) of each failed test that is not on the list, a few short lines each.

    A failed build keeps no report files, so the message is the only place that text survives.
    """
    lines = [line for log in logs for line in log.splitlines()]
    details = []
    for test in unknown[:DETAIL_TESTS]:
        header = f"---- {test.split(' ', 1)[-1]} stdout ----"
        if header not in lines:
            continue
        body = []
        for line in lines[lines.index(header) + 1:]:
            if line.startswith('---- ') or line.strip() in ('failures:', 'successes:'):
                break
            if line.strip():
                body.append(line.rstrip()[:DETAIL_WIDTH])
        # What matters starts at the panic; a long test prints a lot before it.
        panic = next((index for index, line in enumerate(body) if ' panicked at ' in line), 0)
        body = body[panic:panic + DETAIL_LINES] + (['...'] if len(body) > panic + DETAIL_LINES else [])
        details.append(f'{test}:\n  ' + '\n  '.join(body))
    return details


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--output', type=Path, required=True, help='directory for the joined report')
    parser.add_argument('--name', default='adam-test-report', help='joined report file stem')
    parser.add_argument('--known', type=Path, required=True, help='the list of known failures')
    parser.add_argument('runs', type=Path, nargs='+', help='report JSON of each run')
    args = parser.parse_args()
    try:
        known = read_known(args.known.read_text(encoding='utf-8'))
    except (OSError, ValueError) as error:
        sys.exit(f'the list of known failures cannot be read, so the build stops: {error}')
    runs = [load(path) for path in args.runs]
    problems, findings = judge(runs, known)
    tests = {key: [test for run in runs for test in run.get(key, [])] for key in LISTS}
    counts = {**{key: len(value) for key, value in tests.items()},
              **{key: len(value) for key, value in findings.items()}}
    args.output.mkdir(parents=True, exist_ok=True)
    report = {'problems': problems, 'counts': counts, **findings, **tests,
              'machine': {run['name']: (run['results'] or {}).get('machine') for run in runs},
              'runs': [{key: run.get(key) for key in ('name', 'command', 'skipped', 'exit_code', 'timed_out',
                                                      'duration_seconds')} for run in runs]}
    (args.output / (args.name + '.json')).write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    logs = [log.read_text(encoding='utf-8', errors='replace')
            for log in (path.with_suffix('.log') for path in args.runs) if log.exists()]
    (args.output / (args.name + '.log')).write_text(''.join(logs), encoding='utf-8')
    print(f"test gate: {counts['passed']} passed; {counts['known_failures']} known failures; {counts['needed_a_second_run']} "
          f"needed a second run; {counts['known_but_passed']} on the list but passed; {counts['ignored']} ignored")
    for name in findings['needed_a_second_run']:
        print(f'NEEDED A SECOND RUN {name}')
    for name in findings['needed_more_than_its_cap']:
        print(f'NEEDED MORE THAN ITS CAP {name}')
    for name in findings['no_time_for_a_second_run']:
        print(f'NO TIME FOR A SECOND RUN {name}')
    for line in filter(None, map(busy, runs)):
        print(line)
    for name in findings['known_but_passed']:
        print(f'ON THE LIST BUT PASSED {name}')
    if problems:
        message = 'the workspace tests do not allow this build to publish:\n' + '\n'.join(problems)
        details = failure_details(findings['unknown_failures'], logs)
        if details:
            message += '\nfailed test output:\n' + '\n'.join(details)
        print(message)
        print(message, file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
