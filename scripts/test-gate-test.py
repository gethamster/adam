#!/usr/bin/env python3
"""Tests of scripts/test-gate.py and scripts/test-runner.py with small made-up test programs."""
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent


def script(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), HERE / (name + '.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


gate, runner = script('test-gate'), script('test-runner')


def run(programs, **more):
    """A complete run in which PROGRAMS is {program: failed tests, or None when it did not finish}."""
    results = {'built': True, 'not_run': [], 'repeated': [], **more.pop('results', {}),
               'programs': {name: {'failed': failed or [], 'open': [None] if failed is None else []}
                            for name, failed in programs.items()}}
    return {'name': 'main', 'skipped': None, 'timed_out': False, 'timeout_seconds': 9, 'results': results, **more}


KNOWN = {'a.x.test': ['old']}


class Gate(unittest.TestCase):
    def judge(self, *runs):
        return gate.judge(list(runs), KNOWN)

    def test_exactly_the_known_failures_pass(self):
        problems, findings = self.judge(run({'a.x.test': ['old'], 'a.y.test': []}))
        self.assertEqual((problems, findings['known_failures']), ([], ['a.x.test old']))

    def test_a_failure_that_is_not_on_the_list_stops_the_build(self):
        problems, _ = self.judge(run({'a.x.test': ['old', 'new']}))
        self.assertEqual(len(problems), 1)
        self.assertIn('a.x.test new', problems[0])

    def test_the_same_test_name_in_another_program_is_not_known(self):
        self.assertIn('a.y.test old', self.judge(run({'a.x.test': ['old'], 'a.y.test': ['old']}))[0][0])

    def test_a_failure_that_passed_alone_does_not_stop_the_build_and_is_named(self):
        entry = {'program': 'a.y.test', 'test': 'shaky', 'passed': True}
        problems, findings = self.judge(run({'a.x.test': ['old'], 'a.y.test': ['shaky']}, results={'repeated': [entry]}))
        self.assertEqual((problems, findings['needed_a_second_run']), ([], ['a.y.test shaky']))
        entry = {**entry, 'passed': False}
        self.assertTrue(self.judge(run({'a.x.test': ['old'], 'a.y.test': ['shaky']}, results={'repeated': [entry]}))[0])

    def test_a_run_that_did_not_happen_is_no_pass(self):
        good = run({'a.x.test': ['old']})
        for bad in ({**good, 'skipped': '3 GiB free'}, {**good, 'timed_out': True}, {**good, 'results': None},
                    run({}), run({'a.x.test': ['old']}, results={'built': False}),
                    run({'a.x.test': ['old']}, results={'not_run': ['a.z.test']}), run({'a.x.test': None})):
            self.assertTrue(self.judge(good, bad)[0], bad)
        self.assertIn('3 GiB free', self.judge({**good, 'skipped': '3 GiB free'}, good)[0][0])

    def test_a_listed_test_that_passes_or_is_gone_stops_nothing_and_is_named(self):
        for programs in ({'a.x.test': []}, {'a.y.test': []}):
            problems, findings = self.judge(run(programs))
            self.assertEqual((problems, findings['known_but_passed']), ([], ['a.x.test old']))

    def test_a_listed_test_of_an_unfinished_program_is_not_called_passed(self):
        self.assertEqual(self.judge(run({'a.x.test': None}))[1]['known_but_passed'], [])

    def test_only_a_readable_list_counts(self):
        self.assertEqual(gate.read_known(json.dumps(KNOWN)), KNOWN)
        for bad in ('', 'null', '[]', '{"a": "old"}', '{"a": []}', '{"a": [1]}'):
            with self.subTest(bad), self.assertRaises(ValueError):
                gate.read_known(bad)

    def test_the_command_writes_the_report_and_stops_without_a_list(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            made = run({'a.x.test': [], 'a.y.test': ['new']}, results={
                'repeated': [{'program': 'a.y.test', 'test': 'new', 'passed': False, 'finished': True, 'seconds': 1, 'crowded': True}],
                'machine': {'processors': 16, 'crowded_above': 0.75, 'waited_seconds': 720, 'load_median': 2.1, 'load_highest': 3}})
            (path / 'main-results.json').write_text(json.dumps(made.pop('results')))
            (path / 'main.json').write_text(json.dumps({**made, 'passed': ['x::old'], 'failed': ['y::new'], 'ignored': []}))
            (path / 'main.log').write_text('---- new stdout ----\n' + 'chatter\n' * 50 + "thread 'new' panicked at x.rs:1:\nit broke\nfailures:\n")
            (path / 'known.json').write_text(json.dumps(KNOWN))
            command = [sys.executable, HERE / 'test-gate.py', '--output', path, '--known', path / 'known.json', path / 'main.json']
            done = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(done.returncode, 1, done.stderr)
            self.assertIn('it broke', done.stderr)
            self.assertNotIn('chatter', done.stderr)
            self.assertIn('ON THE LIST BUT PASSED a.x.test old', done.stdout)
            self.assertIn('waited 720 s for a calm moment; 1 of 1 second runs were still crowded', done.stdout)
            self.assertEqual(json.loads((path / 'adam-test-report.json').read_text())['unknown_failures'], ['a.y.test new'])
            (path / 'main-results.json').unlink()
            self.assertIn('it broke / failures:', subprocess.run(command, capture_output=True, text=True).stderr)
            (path / 'known.json').write_text('')
            done = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(done.returncode, 1)
            self.assertIn('cannot be read', done.stderr)


LIBTEST = '''#!/usr/bin/env python3
import os, sys, time
ALL = {tests!r}
here = os.path.dirname(os.path.abspath(__file__))
if '--list' in sys.argv:
    print(''.join(n + ': test\\n' for n in ALL)); sys.exit()
names = [n for n in ALL if n in sys.argv] if '--exact' in sys.argv else list(ALL)
failed = []
for name in names:
    counter = os.path.join(here, os.path.basename(__file__) + '.' + name)
    turn = os.path.getsize(counter) if os.path.exists(counter) else 0
    open(counter, 'a').write('x')
    plan = ALL[name]
    how = plan[min(turn, len(plan) - 1)]
    if how == 'h': time.sleep(60)
    if how == 's': time.sleep(5)
    if how == 'c': sys.stdout.flush(); os.abort()
    if how == 'e': sys.exit(0)
    if how == 'n': print('failures:\\n    inner\\n\\ntest result: FAILED. 0 passed; 1 failed;', flush=True); os.abort()
    print('test', name, '...', 'FAILED' if how == 'f' else 'ok')
    if how == 'f': failed.append(name)
if failed:
    print('\\nfailures:\\n\\n---- x stdout ----\\nfailures:\\n    inner\\n\\ntest result: FAILED. 0 passed; 1 failed; 0 ignored;')
    print('\\n\\nfailures:' + ''.join('\\n    ' + n for n in failed) + '\\n')
print('test result: %s. %d passed; %d failed; 0 ignored;' % ('FAILED' if failed else 'ok', len(names) - len(failed), len(failed)))
sys.exit(101 if failed else 0)
'''


class Runner(unittest.TestCase):
    """Each test's plan says what it does each time it runs: o passes, f fails, h hangs, s passes slowly, c crashes,
    e ends the program with exit code 0, n crashes after printing another program's failures."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.loads(0.1)
        old = runner.toolchain_libraries
        runner.toolchain_libraries = lambda: []
        self.addCleanup(setattr, runner, 'toolchain_libraries', old)

    def binary(self, name, tests):
        file = self.path / name
        file.write_text(LIBTEST.format(tests=tests))
        file.chmod(0o755)
        return runner.Binary('a', 'test', name, str(file), str(self.path / 'Cargo.toml'))

    def results(self, known=None, cap=20, split=False, calm_wait=0, **programs):
        binaries = [self.binary(name, tests) for name, tests in programs.items()]
        if split:
            binaries = [piece for binary in binaries for piece in runner.pieces(binary)]
        subject = runner.Runner(runner.time.time() + 600, cap, cap, calm_wait=calm_wait)
        subject.lane(runner.deque(binaries), cap)
        subject.repeat(binaries, known or {})
        return subject

    def loads(self, *values):
        """The machine shows these loads one after another, then stays at the last."""
        values = list(values)
        for name, value in (('load', lambda: values.pop(0) if len(values) > 1 else values[0]), ('LOAD_SECONDS', 0.05)):
            self.addCleanup(setattr, runner, name, getattr(runner, name))
            setattr(runner, name, value)

    def judge(self, subject, known=None):
        results = {'built': True, 'programs': subject.results, 'not_run': subject.not_run, 'repeated': subject.repeated}
        return gate.judge([{**run({}), 'results': results}], known or {})

    def test_one_failure_by_chance_is_repeated_alone_and_accepted(self):
        subject = self.results(x={'shaky': 'fo', 'good': 'o'})
        self.assertEqual(subject.results['a.x.test']['failed'], ['shaky'])
        problems, findings = self.judge(subject)
        self.assertEqual((problems, findings['needed_a_second_run']), ([], ['a.x.test shaky']))

    def test_a_test_that_fails_twice_counts_as_failed(self):
        self.assertIn('a.x.test bad', self.judge(self.results(x={'bad': 'ff'}))[0][0])

    def test_a_known_failure_is_not_repeated(self):
        subject = self.results(known={'a.x.test': ['old']}, x={'old': 'f'})
        self.assertEqual(subject.repeated, [])
        self.assertEqual(self.judge(subject, {'a.x.test': ['old']})[0], [])

    def test_a_program_that_was_stopped_or_broke_off_must_finish_once(self):
        self.assertEqual(self.judge(self.results(cap=2, h={'slow': 'ho'}, c={'broken': 'co'}))[0], [])
        self.assertIn('did not finish', self.judge(self.results(cap=2, z={'slow': 'h'}))[0][0])

    def test_a_program_that_finishes_the_second_time_still_shows_its_failures(self):
        self.assertIn('a.x.test other', self.judge(self.results(cap=2, x={'slow': 'ho', 'other': 'f'}))[0][0])

    def test_a_failure_the_deadline_leaves_no_time_for_counts_as_failed(self):
        binaries = [self.binary('x', {'bad': 'fo'})]
        subject = runner.Runner(runner.time.time() + 600, 20, 20)
        subject.lane(runner.deque(binaries), 20)
        subject.deadline = 0
        subject.repeat(binaries, {})
        problems, findings = self.judge(subject)
        self.assertTrue(problems)
        self.assertEqual(findings['no_time_for_a_second_run'], ['a.x.test bad'])

    def test_a_second_run_waits_until_the_machine_is_calm(self):
        self.loads(3, 3, 3, 0.2)
        subject = self.results(calm_wait=60, x={'shaky': 'fo'})
        self.assertFalse(subject.repeated[0]['crowded'])
        self.assertTrue(0.1 < subject.waited < 20, subject.waited)

    def test_the_wait_ends_and_the_second_runs_still_happen(self):
        self.loads(3)
        subject = self.results(calm_wait=0.3, x={'shaky': 'fo', 'other': 'fo'})
        self.assertEqual([entry['crowded'] for entry in subject.repeated], [True, True])
        self.assertTrue(0.3 <= subject.waited < 20, subject.waited)  # in all, not for each
        self.assertEqual(self.judge(subject)[0], [])

    def test_the_wait_leaves_the_second_runs_their_time(self):
        self.loads(3)
        binaries = [self.binary('x', {'shaky': 'fo'})]
        subject = runner.Runner(runner.time.time() + 600, 20, 20, calm_wait=600)
        subject.lane(runner.deque(binaries), 20)
        subject.took[('a.x.test', None)] = 20
        subject.deadline = runner.time.time() + runner.DEADLINE_MARGIN + 120.5
        subject.repeat(binaries, {})
        self.assertTrue(subject.repeated[0]['passed'])
        self.assertTrue(subject.waited < 10, subject.waited)

    def test_the_wait_keeps_twice_the_cap_for_what_was_stopped_and_only_its_own_time_for_a_split_test(self):
        whole, split = self.binary('w', {'t': 'o'}), self.binary('s', {'t': 'o'})
        subject = runner.Runner(0, 120, 120, {('a', 's'): 1500})
        subject.results = {'a.w.test': {'failed': ['x', 'y', 'old'], 'open': [None], 'seconds': 120},
                           'a.s.test': {'failed': ['short'], 'open': [], 'seconds': 1600}}
        subject.stopped = {('a.w.test', None): 120}
        subject.took = {('a.w.test', None): 120, ('a.s.test', 'short'): 5, ('a.s.test', 'long'): 1595}
        self.assertEqual(subject.reserve(whole, ['old']), 240 + 2 * 120)
        self.assertEqual(subject.reserve(split, []), 5)
        subject.took[('a.w.test', None)] = 1400
        self.assertEqual(subject.reserve(whole, ['old']), 240 + 2 * 300)
        subject.took[('a.w.test', None)] = 28
        self.assertEqual(subject.reserve(whole, ['old']), 240 + 2 * 120)
        subject.stopped[('a.s.test', 'long')] = 1500
        subject.results['a.s.test']['open'] = ['long']
        self.assertEqual(subject.reserve(split, []), 1505)

    def test_a_second_run_that_the_deadline_cuts_short_had_no_time(self):
        binaries = [self.binary('x', {'slow': 'h'})]
        subject = runner.Runner(runner.time.time() + 600, 2, 2)
        subject.lane(runner.deque(binaries), 2)
        subject.deadline = runner.time.time() + runner.DEADLINE_MARGIN + 3
        subject.repeat(binaries, {})
        self.assertEqual(self.judge(subject)[1]['no_time_for_a_second_run'], ['a.x.test (whole program)'])

    def test_only_what_was_stopped_gets_twice_its_cap(self):
        given = []
        real = runner.execute
        self.addCleanup(setattr, runner, 'execute', real)
        runner.execute = lambda binary, cap, *arguments: given.append(round(cap)) or real(binary, cap, *arguments)
        self.results(cap=5, h={'slow': 'ho'}, x={'shaky': 'fo'})
        self.assertEqual(sorted(given), [5, 5, 5, 10])

    def test_what_needed_longer_than_its_cap_is_named(self):
        problems, findings = self.judge(self.results(cap=4, h={'slow': 'hs'}, x={'shaky': 'fo'}))
        self.assertEqual(problems, [])
        self.assertRegex(' / '.join(findings['needed_more_than_its_cap']), r'^a\.h\.test \(whole program\): [5-8] s, cap 4 s$')
        self.assertEqual(self.judge(self.results(cap=4, y={'slow': 'ho'}))[1]['needed_more_than_its_cap'], [])

    def test_what_took_longest_is_repeated_last(self):
        binaries = [self.binary(name, {'shaky': 'fo'}) for name in ('a', 'b')]
        subject = runner.Runner(runner.time.time() + 600, 20, 20)
        subject.lane(runner.deque(binaries), 20)
        subject.results = {name: {**result, 'seconds': 9 if name == 'a.a.test' else 1} for name, result in subject.results.items()}
        subject.repeat(binaries, {})
        self.assertEqual([entry['program'] for entry in subject.repeated], ['a.b.test', 'a.a.test'])

    def test_a_split_program_counts_as_one_with_all_its_tests(self):
        subject = self.results(known={'a.x.test': ['old']}, split=True, x={'old': 'f', 'good': 'o', 'shaky': 'fo'})
        self.assertEqual(sorted(subject.results['a.x.test']['failed']), ['old', 'shaky'])
        problems, findings = self.judge(subject, {'a.x.test': ['old']})
        self.assertEqual((problems, findings['needed_a_second_run']), ([], ['a.x.test shaky']))

    def test_only_the_stopped_test_of_a_split_program_runs_again(self):
        subject = self.results(cap=2, split=True, x={'slow': 'ho', 'good': 'o'})
        self.assertEqual([entry['test'] for entry in subject.repeated], ['slow'])
        self.assertEqual(self.judge(subject)[0], [])
        self.assertIn('did not finish', self.judge(self.results(cap=2, split=True, y={'slow': 'h', 'good': 'o'}))[0][0])

    def test_a_failure_beside_a_stopped_test_of_a_split_program_is_not_lost(self):
        subject = self.results(cap=2, split=True, x={'slow': 'ho', 'bad': 'f', 'shaky': 'fo'})
        problems, findings = self.judge(subject)
        self.assertEqual(findings['unknown_failures'], ['a.x.test bad'])
        self.assertEqual(len(problems), 1)
        self.assertEqual(findings['needed_a_second_run'], ['a.x.test shaky', 'a.x.test slow'])

    def test_a_first_failure_in_the_second_run_of_a_whole_program_is_repeated_alone(self):
        problems, findings = self.judge(self.results(cap=2, x={'slow': 'ho', 'shaky': 'fo'}))
        self.assertEqual((problems, findings['needed_a_second_run']), ([], ['a.x.test (whole program)', 'a.x.test shaky']))

    def test_a_failure_before_the_program_broke_off_is_named_when_it_then_passes(self):
        problems, findings = self.judge(self.results(x={'shaky': 'fo', 'broken': 'co'}))
        self.assertEqual((problems, findings['needed_a_second_run']), ([], ['a.x.test (whole program)', 'a.x.test shaky']))

    def test_a_program_that_ends_early_did_not_finish(self):
        for how in 'en':
            with self.subTest(how):
                self.assertIn('did not finish', self.judge(self.results(x={'early': how, 'later': 'f'}))[0][0])

    def test_a_program_without_the_standard_harness_needs_no_result_line(self):
        binary = self.binary('x', {'early': 'e'})
        self.assertEqual(runner.failed_tests('', 0, False, runner.has_harness(binary)), None)
        (self.path / 'Cargo.toml').write_text('[[test]]\nname = "x"\nharness = false\n')
        self.assertEqual(runner.failed_tests('', 0, False, runner.has_harness(binary)), [])

    def test_the_caps_file_can_mark_a_program_split(self):
        path = self.path / 'caps.txt'
        path.write_text('a x 40 split  # each\na y 50\n')
        self.assertEqual((runner.binary_caps(path), runner.split_names(path)), ({('a', 'x'): 40, ('a', 'y'): 50}, {('a', 'x')}))

    def test_a_plan_refuses_a_program_that_was_built_again(self):
        binary = self.binary('x', {'t': 'o'})
        runner.save_plan(self.path / 'plan.json', [binary])
        self.assertEqual([b.program for b in runner.load_plan(self.path / 'plan.json')], ['a.x.test'])
        os.utime(binary.executable, (1, 1))
        with self.assertRaises(SystemExit):
            runner.load_plan(self.path / 'plan.json')


if __name__ == '__main__':
    unittest.main()
