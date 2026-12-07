"""Tests for :class:`promotion.Preflight`.

The end-to-end crash acceptance test drives real dispatcher/retry/publish
processes exactly as the release preflight contract describes: a blocking
check is started by a dispatcher that is killed inside its ``started``
callback, sibling processes observe ``running``/``busy``, the check is
released once, results survive reopening, and the same passed result is
admitted to two deployment refs with compare-and-swap semantics.
"""
import contextlib
import json
import os
import shlex
import signal
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from promotion import MAX_PREFLIGHT_IDENTITIES, Preflight, Promoter, Rejected

PROJECT_DIR = Path(__file__).resolve().parent


def git(root, *args, check=True):
    proc = subprocess.run(
        ['git', '-C', str(root), *args], capture_output=True, text=True, timeout=30,
    )
    if check and proc.returncode != 0:
        raise AssertionError(f'git {" ".join(args)} failed: {proc.stderr}')
    return proc.stdout.strip()


def init_repo(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    git(root, 'init', '-q', '--initial-branch=main')
    git(root, 'config', 'user.name', 'Preflight Tests')
    git(root, 'config', 'user.email', 'preflight@example.test')
    git(root, 'config', 'commit.gpgsign', 'false')
    git(root, 'commit', '--allow-empty', '-qm', 'baseline')
    return git(root, 'rev-parse', 'HEAD')


def new_commit(root: Path, message='candidate'):
    git(root, 'commit', '--allow-empty', '-qm', message)
    return git(root, 'rev-parse', 'HEAD')


def wait_for(path: Path, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if path.exists():
            return True
        time.sleep(0.02)
    return False


def wait_status(pf: Preflight, target: str, check: str, expected: str, timeout=30.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = pf.status(target, check)
        if last == expected:
            return last
        time.sleep(0.05)
    raise AssertionError(f'status for {target[:10]}/{check} stayed {last!r}, wanted {expected!r}')


def write_executable(path: Path, body: str):
    path.write_text(body)
    path.chmod(0o755)
    return path


def write_blocking_check(path: Path, control: Path, commit_a: str, commit_b: str):
    """One check whose behaviour is selected by RELEASE_COMMIT."""
    return write_executable(path, f"""#!/bin/bash
set -u
CONTROL={shlex.quote(str(control))}
A={shlex.quote(commit_a)}
B={shlex.quote(commit_b)}
echo "$RELEASE_COMMIT" >> "$CONTROL/invocations.log"
case "$RELEASE_COMMIT" in
  "$A")
    touch "$CONTROL/a-check-started"
    for _ in $(seq 1 6000); do
      [ -f "$CONTROL/a-release" ] && break
      sleep 0.02
    done
    exit 0
    ;;
  "$B")
    touch "$CONTROL/b-check-started"
    sleep 0.2
    exit 1
    ;;
esac
exit 2
""")


def write_gate_check(path: Path, control: Path):
    """A check that logs start/end intervals and blocks on one release file."""
    return write_executable(path, f"""#!/bin/bash
set -u
CONTROL={shlex.quote(str(control))}
echo "START $$ $RELEASE_COMMIT $(date +%s.%N)" >> "$CONTROL/events.log"
for _ in $(seq 1 6000); do
  [ -f "$CONTROL/release-all" ] && break
  sleep 0.02
done
echo "END $$ $RELEASE_COMMIT $(date +%s.%N)" >> "$CONTROL/events.log"
exit 0
""")


DISPATCH_DRIVER = r'''
import json, os, sys, time
from pathlib import Path
sys.path.insert(0, os.environ["PF_PROJECT"])
from promotion import Preflight

repo = sys.argv[1]
checks = json.loads(Path(sys.argv[2]).read_text())
slots = int(sys.argv[3])
target = sys.argv[4]
name = os.environ["PF_CHECK_NAME"]
ready = Path(os.environ["PF_CALLBACK_READY"])
pf = Preflight(repo, checks, slots)

def started(t, c):
    ready.write_text(json.dumps({"target": t, "check": c, "pid": os.getpid()}))
    # Remain inside the callback; the acceptance kills this dispatcher here.
    for _ in range(6000):
        time.sleep(0.02)

result = pf.start(target, name, started=started)
print(json.dumps({"result": result}))
'''

RETRY_DRIVER = r'''
import json, os, sys
from pathlib import Path
sys.path.insert(0, os.environ["PF_PROJECT"])
from promotion import Preflight
repo = sys.argv[1]
checks = json.loads(Path(sys.argv[2]).read_text())
slots = int(sys.argv[3])
target = sys.argv[4]
action = sys.argv[5]
name = os.environ["PF_CHECK_NAME"]
pf = Preflight(repo, checks, slots)
if action == "start":
    out = pf.start(target, name)
elif action == "status":
    out = pf.status(target, name)
else:
    raise SystemExit("bad action")
print(json.dumps({"result": out}))
'''

PUBLISH_DRIVER = r'''
import json, os, sys
from pathlib import Path
sys.path.insert(0, os.environ["PF_PROJECT"])
from promotion import Preflight, Rejected
repo = sys.argv[1]
checks = json.loads(Path(sys.argv[2]).read_text())
slots = int(sys.argv[3])
ref = sys.argv[4]
expected = sys.argv[5]
target = sys.argv[6]
name = os.environ["PF_CHECK_NAME"]
pf = Preflight(repo, checks, slots)
try:
    result = pf.publish(ref, expected, target, name)
except Rejected as exc:
    print(json.dumps({"result": "Rejected", "error": str(exc)}))
else:
    print(json.dumps({"result": result}))
'''


def write_driver(directory: Path, name: str, source: str) -> Path:
    path = directory / name
    path.write_text(source)
    path.chmod(0o755)
    return path


class PreflightValidationTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.base = init_repo(self.repo)

    def tearDown(self):
        self._temp.cleanup()

    def test_constructor_accepts_valid_config(self):
        pf = Preflight(self.repo, {'chk-a': '/usr/bin/true', 'b-2': '/bin/true'}, 4)
        self.assertEqual(pf.repository, self.repo)
        self.assertEqual(pf.slots, 4)
        self.assertEqual(set(pf.checks), {'chk-a', 'b-2'})

    def test_invalid_slots_raise_value_error(self):
        for slots in (0, 5, -1, 1.0, 2.5, True, False, '1', None):
            with self.subTest(slots=slots):
                with self.assertRaises(ValueError):
                    Preflight(self.repo, {'chk': '/bin/true'}, slots)

    def test_invalid_checks_mapping_raises_value_error(self):
        with self.assertRaises(ValueError):
            Preflight(self.repo, [], 1)
        with self.assertRaises(ValueError):
            Preflight(self.repo, {}, 1)
        with self.assertRaises(ValueError):
            Preflight(self.repo, {f'c{i}': '/bin/true' for i in range(9)}, 1)

    def test_invalid_check_names_raise_value_error(self):
        bad_names = ['', 'a' * 65, 'underscore_name', 'with space', 'dot.name',
                    'slash/name', 'ünïcode', 'a.b', 'name!']
        for name in bad_names:
            with self.subTest(name=name):
                with self.assertRaises(ValueError):
                    Preflight(self.repo, {name: '/bin/true'}, 1)
        # Boundary and allowed grammar.
        Preflight(self.repo, {'a': '/bin/true'}, 1)
        Preflight(self.repo, {'a' * 64: '/bin/true'}, 1)
        Preflight(self.repo, {'-hyphen': '/bin/true'}, 1)
        Preflight(self.repo, {'A0-': '/bin/true'}, 1)

    def test_executable_must_be_absolute_nonempty_path(self):
        with self.assertRaises(ValueError):
            Preflight(self.repo, {'chk': 'relative/check.sh'}, 1)
        with self.assertRaises(ValueError):
            Preflight(self.repo, {'chk': ''}, 1)
        with self.assertRaises(ValueError):
            Preflight(self.repo, {'chk': 123}, 1)
        with self.assertRaises(ValueError):
            Preflight(self.repo, {'chk': '/bin/true\x00'}, 1)

    def test_start_validates_target_check_callback_and_commit(self):
        pf = Preflight(self.repo, {'chk': '/bin/true'}, 1)
        with self.assertRaises(ValueError):
            pf.start('not-a-sha', 'chk')
        with self.assertRaises(ValueError):
            pf.start('a' * 39, 'chk')
        with self.assertRaises(ValueError):
            pf.start('A' * 40, 'chk')  # uppercase hex is not the canonical full id
        with self.assertRaises(ValueError):
            pf.start('a' * 40, 'bad name')
        with self.assertRaises(ValueError):
            pf.start('a' * 40, 'unknown')
        with self.assertRaises(ValueError):
            pf.start('a' * 40, 'chk', started=123)
        # Well-formed but not an existing commit.
        with self.assertRaises(ValueError):
            pf.start('a' * 40, 'chk')

    def test_status_validates_grammar_and_reports_missing(self):
        pf = Preflight(self.repo, {'chk': '/bin/true'}, 1)
        self.assertEqual(pf.status(self.base, 'chk'), 'missing')
        with self.assertRaises(ValueError):
            pf.status('nope', 'chk')
        with self.assertRaises(ValueError):
            pf.status(self.base, '../x')

    def test_non_repository_path_is_a_value_error_on_use(self):
        pf = Preflight(self.root / 'not-a-repo', {'chk': '/bin/true'}, 1)
        with self.assertRaises(ValueError):
            pf.status(self.base, 'chk')


class CheckExecutionTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.control = self.root / 'control'
        self.control.mkdir()
        self.base = init_repo(self.repo)
        self.commit_a = new_commit(self.repo, 'candidate-a')
        self.commit_b = new_commit(self.repo, 'candidate-b')

    def tearDown(self):
        self._temp.cleanup()

    def make_pf(self, checks, slots=1):
        return Preflight(self.repo, checks, slots)

    def test_environment_and_working_directory_contract(self):
        out = self.control / 'env.out'
        script = write_executable(self.control / 'env_check.sh', f"""#!/bin/bash
{{
  echo "PWD=$(pwd)"
  echo "RELEASE_REPO=$RELEASE_REPO"
  echo "RELEASE_COMMIT=$RELEASE_COMMIT"
  echo "ARGC=$#"
}} > {shlex.quote(str(out))}
exit 0
""")
        pf = self.make_pf({'envchk': str(script)})
        self.assertEqual(pf.start(self.commit_a, 'envchk'), 'running')
        wait_status(pf, self.commit_a, 'envchk', 'passed')
        content = out.read_text()
        self.assertIn(f'PWD={script.parent}', content)
        self.assertIn(f'RELEASE_REPO={self.repo}', content)
        self.assertIn(f'RELEASE_COMMIT={self.commit_a}', content)
        self.assertIn('ARGC=0', content)

    def test_nonzero_exit_is_failed_and_publish_keeps_ref(self):
        ref = 'refs/heads/deploy/fail'
        git(self.repo, 'update-ref', ref, self.base)
        script = write_executable(self.control / 'fail.sh', '#!/bin/bash\nexit 7\n')
        pf = self.make_pf({'fail': str(script)})
        self.assertEqual(pf.start(self.commit_b, 'fail'), 'running')
        wait_status(pf, self.commit_b, 'fail', 'failed')
        self.assertEqual(pf.publish(ref, self.base, self.commit_b, 'fail'), 'failed')
        self.assertEqual(Promoter(self.repo).read(ref), self.base)

    def test_unstartable_executable_is_a_failed_identity(self):
        missing = self.control / 'does-not-exist'
        pf = self.make_pf({'ghost': str(missing)})
        # The first acceptance still returns running; the reaper records the
        # inability to start as a failed result.
        self.assertEqual(pf.start(self.commit_a, 'ghost'), 'running')
        wait_status(pf, self.commit_a, 'ghost', 'failed')

    def test_identity_runs_once_and_replay_returns_terminal_state(self):
        counter = self.control / 'count.log'
        script = write_executable(
            self.control / 'once.sh',
            f'#!/bin/bash\necho "$RELEASE_COMMIT" >> {shlex.quote(str(counter))}\nexit 0\n',
        )
        pf = self.make_pf({'once': str(script)})
        calls = []

        def started(target, check):
            calls.append((target, check))

        self.assertEqual(pf.start(self.commit_a, 'once', started=started), 'running')
        self.assertEqual(calls, [(self.commit_a, 'once')])
        wait_status(pf, self.commit_a, 'once', 'passed')

        # Replay in the same instance and in a reopened instance: no relaunch,
        # and the callback belongs only to the first starter.
        second_calls = []
        self.assertEqual(
            pf.start(self.commit_a, 'once',
                     started=lambda t, c: second_calls.append((t, c))),
            'passed',
        )
        reopened = self.make_pf({'once': str(script)})
        self.assertEqual(reopened.start(self.commit_a, 'once'), 'passed')
        self.assertEqual(reopened.status(self.commit_a, 'once'), 'passed')
        self.assertEqual(second_calls, [])
        self.assertEqual(counter.read_text().splitlines(), [self.commit_a])

    def test_callback_exception_propagates_but_check_completes(self):
        counter = self.control / 'count2.log'
        script = write_executable(
            self.control / 'once2.sh',
            f'#!/bin/bash\necho "$RELEASE_COMMIT" >> {shlex.quote(str(counter))}\nexit 0\n',
        )
        pf = self.make_pf({'once2': str(script)})
        boom = RuntimeError('callback boom')

        def started(target, check):
            raise boom

        with self.assertRaises(RuntimeError) as ctx:
            pf.start(self.commit_b, 'once2', started=started)
        self.assertIs(ctx.exception, boom)
        wait_status(pf, self.commit_b, 'once2', 'passed')
        self.assertEqual(counter.read_text().splitlines(), [self.commit_b])

    def test_slot_is_held_while_running_and_reclaimed_after_exit(self):
        script = write_blocking_check(self.control / 'block.sh', self.control,
                                      self.commit_a, self.commit_b)
        pf = self.make_pf({'chk': str(script)}, slots=1)
        self.assertEqual(pf.start(self.commit_a, 'chk'), 'running')
        self.assertTrue(wait_for(self.control / 'a-check-started'))
        # Second identity cannot be registered while the single slot is busy.
        self.assertEqual(pf.start(self.commit_b, 'chk'), 'busy')
        self.assertEqual(pf.status(self.commit_b, 'chk'), 'missing')
        ref = 'refs/heads/deploy/hold'
        git(self.repo, 'update-ref', ref, self.base)
        self.assertEqual(pf.publish(ref, self.base, self.commit_a, 'chk'), 'running')
        self.assertEqual(Promoter(self.repo).read(ref), self.base)
        # Release the first check; its slot must be reclaimed promptly.
        (self.control / 'a-release').write_text('go')
        wait_status(pf, self.commit_a, 'chk', 'passed')
        self.assertEqual(pf.start(self.commit_b, 'chk'), 'running')
        self.assertTrue(wait_for(self.control / 'b-check-started'))
        wait_status(pf, self.commit_b, 'chk', 'failed')
        lines = (self.control / 'invocations.log').read_text().splitlines()
        self.assertEqual(lines, [self.commit_a, self.commit_b])

    def test_two_slots_allow_two_concurrent_and_third_is_busy(self):
        commits = [new_commit(self.repo, f'conc-{i}') for i in range(3)]
        script = write_gate_check(self.control / 'gate.sh', self.control)
        pf = self.make_pf({'gate': str(script)}, slots=2)
        for commit in commits[:2]:
            self.assertEqual(pf.start(commit, 'gate'), 'running')
        # Both checks have actually started before the third admission.
        deadline = time.time() + 10
        starts = 0
        while time.time() < deadline:
            try:
                starts = sum(
                    1 for line in self.control.joinpath('events.log').read_text().splitlines()
                    if line.startswith('START ')
                )
            except FileNotFoundError:
                starts = 0
            if starts >= 2:
                break
            time.sleep(0.02)
        self.assertGreaterEqual(starts, 2)
        self.assertEqual(pf.start(commits[2], 'gate'), 'busy')
        self.assertEqual(pf.status(commits[2], 'gate'), 'missing')
        (self.control / 'release-all').write_text('go')
        for commit in commits[:2]:
            wait_status(pf, commit, 'gate', 'passed')
        # After reclamation the previously busy identity can run.
        self.assertEqual(pf.start(commits[2], 'gate'), 'running')
        wait_status(pf, commits[2], 'gate', 'passed')
        events = self._parse_events(self.control / 'events.log')
        self.assertEqual(sorted({c for _kind, _pid, c, _t in events}), sorted(commits))
        self.assertLessEqual(self._max_overlap(events), 2)

    @staticmethod
    def _parse_events(path: Path):
        events = []
        for line in path.read_text().splitlines():
            kind, pid, commit, stamp = line.split()
            events.append((kind, int(pid), commit, float(stamp)))
        return events

    @staticmethod
    def _max_overlap(events):
        intervals = {}
        for kind, pid, commit, stamp in events:
            intervals.setdefault((pid, commit), {})[kind] = stamp
        points = []
        for (_pid, _commit), span in intervals.items():
            points.append((span['START'], 1))
            points.append((span['END'], -1))
        current = peak = 0
        for _stamp, delta in sorted(points):
            current += delta
            peak = max(peak, current)
        return peak


class PublishAdmissionTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.control = self.root / 'control'
        self.control.mkdir()
        self.base = init_repo(self.repo)
        self.a = new_commit(self.repo, 'candidate-a')
        self.b = new_commit(self.repo, 'candidate-b')
        self.c = new_commit(self.repo, 'advanced')
        self.passer = write_executable(
            self.control / 'pass.sh', '#!/bin/bash\nexit 0\n')
        self.failure = write_executable(
            self.control / 'fail.sh', '#!/bin/bash\nexit 3\n')
        self.pf = Preflight(self.repo, {'pass': str(self.passer),
                                         'fail': str(self.failure)}, 2)
        self.promoter = Promoter(self.repo)
        for name in ('alpha', 'beta', 'gamma'):
            git(self.repo, 'update-ref', f'refs/heads/deploy/{name}', self.base)

    def tearDown(self):
        self._temp.cleanup()

    def test_publish_missing_identity_does_not_touch_ref(self):
        self.assertEqual(
            self.pf.publish('refs/heads/deploy/alpha', self.base, self.a, 'pass'),
            'missing',
        )
        self.assertEqual(self.promoter.read('refs/heads/deploy/alpha'), self.base)

    def test_publish_running_and_failed_never_move_ref(self):
        gate = write_blocking_check(self.control / 'block.sh', self.control,
                                    self.a, self.b)
        pf = Preflight(self.repo, {'chk': str(gate)}, 1)
        pf.start(self.a, 'chk')
        self.assertTrue(wait_for(self.control / 'a-check-started'))
        self.assertEqual(
            pf.publish('refs/heads/deploy/alpha', self.base, self.a, 'chk'),
            'running',
        )
        self.assertEqual(self.promoter.read('refs/heads/deploy/alpha'), self.base)
        (self.control / 'a-release').write_text('go')
        wait_status(pf, self.a, 'chk', 'passed')

        self.pf.start(self.b, 'fail')
        wait_status(self.pf, self.b, 'fail', 'failed')
        self.assertEqual(
            self.pf.publish('refs/heads/deploy/gamma', self.base, self.b, 'fail'),
            'failed',
        )
        self.assertEqual(self.promoter.read('refs/heads/deploy/gamma'), self.base)

    def test_passed_result_publishes_to_two_branches_with_cas(self):
        self.pf.start(self.a, 'pass')
        wait_status(self.pf, self.a, 'pass', 'passed')

        # Branch alpha is advanced by another publisher after the preflight
        # application; presenting the old active value must be rejected.
        self.promoter.promote('refs/heads/deploy/alpha', self.base, self.c)
        with self.assertRaises(Rejected):
            self.pf.publish('refs/heads/deploy/alpha', self.base, self.a, 'pass')
        self.assertEqual(self.promoter.read('refs/heads/deploy/alpha'), self.c)

        # The same passed result admits the untouched branch beta.
        self.assertEqual(
            self.pf.publish('refs/heads/deploy/beta', self.base, self.a, 'pass'),
            'applied',
        )
        self.assertEqual(self.promoter.read('refs/heads/deploy/beta'), self.a)

        # Replaying the same publish with the stale old value is CAS-rejected.
        with self.assertRaises(Rejected):
            self.pf.publish('refs/heads/deploy/beta', self.base, self.a, 'pass')
        self.assertEqual(self.promoter.read('refs/heads/deploy/beta'), self.a)

    def test_publish_keeps_original_input_rules(self):
        self.pf.start(self.a, 'pass')
        wait_status(self.pf, self.a, 'pass', 'passed')
        with self.assertRaises(ValueError):
            self.pf.publish('refs/heads/bad-name', self.base, self.a, 'pass')
        with self.assertRaises(ValueError):
            self.pf.publish('refs/heads/deploy/beta', 'not-a-sha', self.a, 'pass')
        with self.assertRaises(ValueError):
            self.pf.publish('refs/heads/deploy/beta', self.base, 'zzz', 'pass')


class IdentityCapTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.base = init_repo(self.repo)

    def tearDown(self):
        self._temp.cleanup()

    def test_at_most_64_distinct_identities_are_admitted(self):
        pf = Preflight(self.repo, {'ok': '/bin/true'}, 4)
        commits = [new_commit(self.repo, f'cap-{i}') for i in range(MAX_PREFLIGHT_IDENTITIES + 1)]
        for index in range(MAX_PREFLIGHT_IDENTITIES):
            target = commits[index]
            for _ in range(100):
                result = pf.start(target, 'ok')
                if result == 'busy':
                    time.sleep(0.05)
                    continue
                self.assertIn(result, ('running', 'passed'))
                break
            else:
                self.fail(f'identity {index} never admitted')
            wait_status(pf, target, 'ok', 'passed', timeout=60)
        # The 65th distinct identity is illegal and raises ValueError.
        with self.assertRaises(ValueError):
            pf.start(commits[MAX_PREFLIGHT_IDENTITIES], 'ok')
        # Existing identities still replay without counting a new admission.
        self.assertEqual(pf.start(commits[0], 'ok'), 'passed')


class MultiProcessSlotTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.control = self.root / 'control'
        self.drivers = self.root / 'drivers'
        self.control.mkdir()
        self.drivers.mkdir()
        self.base = init_repo(self.repo)
        self.commits = [new_commit(self.repo, f'mp-{i}') for i in range(4)]
        self.check = write_gate_check(self.root / 'gate.sh', self.control)
        self.checks_json = self.root / 'checks.json'
        self.checks_json.write_text(json.dumps({'gate': str(self.check)}))
        self.retry_driver = write_driver(self.drivers, 'retry_driver.py', RETRY_DRIVER)
        self.env = {**os.environ, 'PF_PROJECT': str(PROJECT_DIR), 'PF_CHECK_NAME': 'gate'}

    def tearDown(self):
        (self.control / 'release-all').write_text('go')
        self._temp.cleanup()

    def test_four_processes_share_two_slots(self):
        procs = []
        for target in self.commits:
            procs.append(subprocess.Popen(
                [sys.executable, '-B', str(self.retry_driver), str(self.repo),
                 str(self.checks_json), '2', target, 'start'],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=self.env,
            ))
        outcomes = []
        for proc in procs:
            out, err = proc.communicate(timeout=90)
            self.assertEqual(proc.returncode, 0, err)
            outcomes.append(json.loads(out.strip())['result'])
        self.assertEqual(sorted(outcomes), ['busy', 'busy', 'running', 'running'])

        # Only the two admitted checks ever launched and they are still blocked.
        deadline = time.time() + 20
        while time.time() < deadline:
            log = self.control / 'events.log'
            if log.exists() and sum(
                1 for line in log.read_text().splitlines() if line.startswith('START ')
            ) >= 2:
                break
            time.sleep(0.05)
        events = CheckExecutionTests._parse_events(self.control / 'events.log')
        launched_commits = {commit for _kind, _pid, commit, _t in events}
        running_commits = {
            self.commits[i] for i, outcome in enumerate(outcomes) if outcome == 'running'
        }
        self.assertEqual(launched_commits, running_commits)
        self.assertEqual(len(events), 2)

        pf = Preflight(self.repo, {'gate': str(self.check)}, 2)
        for commit in self.commits:
            expected = 'missing' if commit not in running_commits else 'running'
            self.assertEqual(pf.status(commit, 'gate'), expected)

        (self.control / 'release-all').write_text('go')
        for commit in running_commits:
            wait_status(pf, commit, 'gate', 'passed')
        # Busy identities were never registered and can start after release.
        for commit in self.commits:
            if commit in running_commits:
                continue
            self.assertEqual(pf.start(commit, 'gate'), 'running')
            wait_status(pf, commit, 'gate', 'passed')
        lines = (self.control / 'events.log').read_text().splitlines()
        self.assertEqual(sum(line.startswith('START ') for line in lines), 4)


class CrashAcceptanceTests(unittest.TestCase):
    """The exact acceptance narrative from the task statement."""

    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.control = self.root / 'control'
        self.drivers = self.root / 'drivers'
        self.control.mkdir()
        self.drivers.mkdir()
        self.base = init_repo(self.repo)
        self.a = new_commit(self.repo, 'candidate-A')
        self.b = new_commit(self.repo, 'candidate-B')
        self.c = new_commit(self.repo, 'advanced-after-application')
        git(self.repo, 'update-ref', 'refs/heads/deploy/one', self.base)
        git(self.repo, 'update-ref', 'refs/heads/deploy/two', self.base)
        git(self.repo, 'update-ref', 'refs/heads/deploy/three', self.base)

        self.check = write_blocking_check(self.root / 'blocking_check.sh',
                                          self.control, self.a, self.b)
        self.checks_json = self.root / 'checks.json'
        self.checks_json.write_text(json.dumps({'chk': str(self.check)}))
        self.dispatch_driver = write_driver(self.drivers, 'dispatch_driver.py', DISPATCH_DRIVER)
        self.retry_driver = write_driver(self.drivers, 'retry_driver.py', RETRY_DRIVER)
        self.publish_driver = write_driver(self.drivers, 'publish_driver.py', PUBLISH_DRIVER)
        self.env = {**os.environ, 'PF_PROJECT': str(PROJECT_DIR), 'PF_CHECK_NAME': 'chk'}
        self._dispatcher = None

    def tearDown(self):
        # Release any gate still held and reap the killed dispatcher handle.
        with contextlib.suppress(OSError):
            (self.control / 'a-release').write_text('go')
        if self._dispatcher is not None and self._dispatcher.poll() is None:
            with contextlib.suppress(OSError):
                os.killpg(os.getpgid(self._dispatcher.pid), signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired):
                self._dispatcher.communicate(timeout=10)
        self._temp.cleanup()

    def run_retry(self, target, action, env_extra=None):
        env = dict(self.env)
        if env_extra:
            env.update(env_extra)
        proc = subprocess.run(
            [sys.executable, '-B', str(self.retry_driver), str(self.repo),
             str(self.checks_json), '1', target, action],
            capture_output=True, text=True, timeout=90, env=env,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout.strip())['result']

    def run_publish(self, ref, expected, target):
        proc = subprocess.run(
            [sys.executable, '-B', str(self.publish_driver), str(self.repo),
             str(self.checks_json), '1', ref, expected, target],
            capture_output=True, text=True, timeout=90, env=self.env,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout.strip())

    def test_killed_dispatcher_crash_retry_publish_two_branches_and_failed_reopen(self):
        pf = Preflight(self.repo, {'chk': str(self.check)}, 1)
        promoter = Promoter(self.repo)
        ready = self.control / 'callback-ready'
        invocations = self.control / 'invocations.log'

        # 1. Dispatcher enters the started callback; the check records one launch.
        self._dispatcher = subprocess.Popen(
            [sys.executable, '-B', str(self.dispatch_driver), str(self.repo),
             str(self.checks_json), '1', self.a],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env={**self.env, 'PF_CALLBACK_READY': str(ready)},
            start_new_session=True,
        )
        self.assertTrue(wait_for(ready, 30), 'started callback never fired')
        self.assertTrue(wait_for(self.control / 'a-check-started', 30),
                        'blocking check never started')
        deadline = time.time() + 10
        while time.time() < deadline and not invocations.exists():
            time.sleep(0.02)
        self.assertEqual(invocations.read_text().splitlines(), [self.a])
        # Give the dispatcher a moment to be parked inside the callback.
        time.sleep(0.2)

        # 2. Kill the whole dispatcher process group, as an arbitrary kill would.
        os.killpg(os.getpgid(self._dispatcher.pid), signal.SIGKILL)
        _out, err = self._dispatcher.communicate(timeout=20)
        self.assertEqual(self._dispatcher.returncode, -signal.SIGKILL)
        self._dispatcher = None
        time.sleep(0.3)

        # 3. Two other processes retry the same identity: both see running.
        retry_procs = [
            subprocess.Popen(
                [sys.executable, '-B', str(self.retry_driver), str(self.repo),
                 str(self.checks_json), '1', self.a, 'start'],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=self.env,
            )
            for _ in range(2)
        ]
        retry_results = []
        for proc in retry_procs:
            out, proc_err = proc.communicate(timeout=90)
            self.assertEqual(proc.returncode, 0, proc_err)
            retry_results.append(json.loads(out.strip())['result'])
        self.assertEqual(retry_results, ['running', 'running'])
        self.assertEqual(self.run_retry(self.a, 'status'), 'running')

        # A different candidate finds the single slot occupied and is not registered.
        self.assertEqual(self.run_retry(self.b, 'start'), 'busy')
        self.assertEqual(self.run_retry(self.b, 'status'), 'missing')

        # 4. Publishing the running candidate moves no real reference.
        published = self.run_publish('refs/heads/deploy/two', self.base, self.a)
        self.assertEqual(published['result'], 'running')
        self.assertEqual(promoter.read('refs/heads/deploy/one'), self.base)
        self.assertEqual(promoter.read('refs/heads/deploy/two'), self.base)

        # 5. One target branch is advanced after the application; its old value is stale.
        promoter.promote('refs/heads/deploy/one', self.base, self.c)
        self.assertEqual(promoter.read('refs/heads/deploy/one'), self.c)

        # 6. Release the original check and wait for the real successful result.
        (self.control / 'a-release').write_text('go')
        wait_status(pf, self.a, 'chk', 'passed', timeout=40)
        self.assertEqual(invocations.read_text().splitlines(), [self.a])
        # A fresh process replaying the finished identity gets passed and the
        # check is still the one and only launch.
        self.assertEqual(self.run_retry(self.a, 'start'), 'passed')
        self.assertEqual(invocations.read_text().splitlines(), [self.a])
        self.assertEqual(Preflight(self.repo, {'chk': str(self.check)}, 1)
                         .status(self.a, 'chk'), 'passed')

        # 7. Same passed result, two branches: stale CAS rejected, other applied.
        stale = self.run_publish('refs/heads/deploy/one', self.base, self.a)
        self.assertEqual(stale['result'], 'Rejected')
        self.assertIn('differs from expected', stale['error'])
        applied = self.run_publish('refs/heads/deploy/two', self.base, self.a)
        self.assertEqual(applied['result'], 'applied')
        self.assertEqual(promoter.read('refs/heads/deploy/one'), self.c)
        self.assertEqual(promoter.read('refs/heads/deploy/two'), self.a)

        # 8. The previously busy candidate now really runs and exits nonzero.
        self.assertEqual(self.run_retry(self.b, 'start'), 'running')
        self.assertTrue(wait_for(self.control / 'b-check-started', 30))
        wait_status(pf, self.b, 'chk', 'failed', timeout=40)

        # 9. Reopen from a fresh process: publish returns failed; ref retained.
        failed_publish = self.run_publish('refs/heads/deploy/three', self.base, self.b)
        self.assertEqual(failed_publish['result'], 'failed')
        self.assertEqual(promoter.read('refs/heads/deploy/three'), self.base)
        self.assertEqual(invocations.read_text().splitlines(), [self.a, self.b])


if __name__ == '__main__':
    unittest.main(verbosity=2)
