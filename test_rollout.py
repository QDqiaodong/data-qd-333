"""Tests for the recoverable compatible release-wave Rollout API."""
import contextlib
import json
import os
import signal
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from promotion import Rollout, Promoter, Rejected

PROJECT_DIR = Path(__file__).resolve().parent
ACCEPTANCE_RULES = {
    ('api', 'worker'): {(0, 0), (1, 0), (0, 1), (0, 2), (1, 2), (2, 3)},
}
ACCEPTANCE_PLAN = (('worker',), ('api', 'worker'), ('api', 'worker'))

PUBLISHER_DRIVER = '''
import json, os, sys
from pathlib import Path
sys.path.insert(0, os.environ["ROLLOUT_PROJECT"])
from promotion import Rollout
repo = sys.argv[1]
topo = json.loads(Path(sys.argv[2]).read_text())
wave = tuple(sys.argv[3].split(",")) if len(sys.argv) > 3 and sys.argv[3] else ()
ladders = {k: tuple(v) for k, v in topo["ladders"].items()}
rules = {(p[0], p[1]): {tuple(x) for x in pairs} for p, pairs in topo.get("rules", [])}
result = Rollout(repo).advance(ladders, rules, topo.get("width", 2), wave)
print(json.dumps({"result": result}))
'''

READER_DRIVER = '''
import json, os, sys
sys.path.insert(0, os.environ["ROLLOUT_PROJECT"])
from promotion import Rollout
repo = sys.argv[1]
print(json.dumps(Rollout(repo).snapshot(sys.argv[2:])))
'''

APPROVE_DRIVER = '''
import json, os, sys, time
from pathlib import Path
sys.path.insert(0, os.environ["ROLLOUT_PROJECT"])
from promotion import Rollout
repo = sys.argv[1]
topo = json.loads(Path(sys.argv[2]).read_text())
wave = tuple(sys.argv[3].split(",")) if len(sys.argv) > 3 and sys.argv[3] else ()
ladders = {k: tuple(v) for k, v in topo["ladders"].items()}
rules = {(p[0], p[1]): {tuple(x) for x in pairs} for p, pairs in topo.get("rules", [])}
ready = Path(os.environ["APPROVE_READY"])
release = Path(os.environ["APPROVE_RELEASE"])
def approve(w):
    ready.write_text("ready\\n")
    for _ in range(2000):
        if release.exists():
            return True
        time.sleep(0.02)
    return True
result = Rollout(repo).advance(ladders, rules, topo.get("width", 2), wave, approve=approve)
print(json.dumps({"result": result}))
'''


def git(root, *args):
    return subprocess.run(
        ['git', '-C', str(root), *args], capture_output=True, text=True,
        timeout=30, check=True,
    ).stdout.strip()


def init_repo(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    git(root, 'init', '-q', '--initial-branch=main')
    git(root, 'config', 'user.name', 'Rollout Tests')
    git(root, 'config', 'user.email', 'rollout@example.test')
    git(root, 'config', 'commit.gpgsign', 'false')
    git(root, 'commit', '--allow-empty', '-qm', 'baseline')


def build_acceptance_repo(root: Path):
    """api has 3 ladder versions, worker 4; initial refs sit at index 0."""
    init_repo(root)
    ladders = {}
    for name, count in (('api', 3), ('worker', 4)):
        commits = []
        for index in range(count):
            git(root, 'commit', '--allow-empty', '-qm', f'{name}-{index}')
            commits.append(git(root, 'rev-parse', 'HEAD'))
        ladders[name] = tuple(commits)
    git(root, 'update-ref', 'refs/heads/deploy/api', ladders['api'][0])
    git(root, 'update-ref', 'refs/heads/deploy/worker', ladders['worker'][0])
    return ladders


def write_topology(path: Path, ladders, rules=ACCEPTANCE_RULES, width=2):
    payload = {
        'ladders': {name: list(commits) for name, commits in ladders.items()},
        'rules': [[[a, b], sorted(pairs)] for (a, b), pairs in rules.items()],
        'width': width,
    }
    path.write_text(json.dumps(payload))


def write_driver(directory: Path, name: str, source: str) -> Path:
    path = directory / name
    path.write_text(source)
    path.chmod(0o755)
    return path


def install_committed_pause_hook(repo: Path, control: Path):
    hook_dir = repo / '.git' / 'hooks'
    hook_dir.mkdir(parents=True, exist_ok=True)
    hook = hook_dir / 'reference-transaction'
    hook.write_text(
        '#!/bin/bash\n'
        'cat >/dev/null\n'
        'if [ "$1" = "committed" ] && [ -n "$ROLLOUT_HOOK_PAUSE" ]; then\n'
        '  touch "$ROLLOUT_HOOK_READY"\n'
        '  for _ in $(seq 1 2000); do\n'
        '    [ -f "$ROLLOUT_HOOK_RELEASE" ] && break\n'
        '    sleep 0.02\n'
        '  done\n'
        'fi\n'
        'exit 0\n'
    )
    hook.chmod(0o755)


def run_reader(driver: Path, repo: Path, names, env):
    proc = subprocess.run(
        [sys.executable, '-B', str(driver), str(repo), *names],
        capture_output=True, text=True, timeout=60, env=env,
    )
    if proc.returncode != 0:
        raise AssertionError(f'reader failed: {proc.stderr}')
    return json.loads(proc.stdout.strip())


def wait_for(path: Path, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if path.exists():
            return True
        time.sleep(0.02)
    return False


class PlanTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.ladders = build_acceptance_repo(self.repo)
        self.rollout = Rollout(self.repo)

    def tearDown(self):
        self._temp.cleanup()

    def test_acceptance_plan_is_three_sorted_waves(self):
        plan = self.rollout.plan(self.ladders, ACCEPTANCE_RULES, 2)
        self.assertEqual(plan, ACCEPTANCE_PLAN)
        self.assertIsInstance(plan, tuple)
        for wave in plan:
            self.assertIsInstance(wave, tuple)
            self.assertEqual(wave, tuple(sorted(wave)))

    def test_already_at_safe_target_returns_empty_tuple(self):
        for wave in ACCEPTANCE_PLAN:
            result = self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2, wave)
            self.assertEqual(result, 'applied')
        self.assertEqual(self.rollout.plan(self.ladders, ACCEPTANCE_RULES, 2), ())

    def test_impossible_plan_returns_none(self):
        locked = {('api', 'worker'): {(0, 0)}}
        self.assertIsNone(self.rollout.plan(self.ladders, locked, 2))

    def test_current_combo_violating_rules_returns_none(self):
        # Move worker to index 3 (top) directly; no allowed pair with api 0
        # and worker 3 exists in the acceptance rule set.
        Promoter(self.repo).promote(
            'refs/heads/deploy/worker', self.ladders['worker'][0],
            self.ladders['worker'][3],
        )
        self.assertIsNone(self.rollout.plan(self.ladders, ACCEPTANCE_RULES, 2))

    def test_width_one_makes_joint_final_edge_unreachable(self):
        # The only legal predecessor of (2,3) is (1,2) via a TWO-name wave;
        # with width 1 the acceptance rule set has no solution.
        self.assertIsNone(self.rollout.plan(self.ladders, ACCEPTANCE_RULES, 1))

    def test_width_one_without_rules_moves_one_name_per_wave(self):
        plan = self.rollout.plan(self.ladders, {}, 1)
        self.assertIsNotNone(plan)
        self.assertEqual(len(plan), 5)  # 2 api steps + 3 worker steps
        self.assertTrue(all(len(wave) == 1 for wave in plan))
        for wave in plan:
            self.assertEqual(
                self.rollout.advance(self.ladders, {}, 1, wave), 'applied')
        promoter = Promoter(self.repo)
        self.assertEqual(promoter.read('refs/heads/deploy/api'), self.ladders['api'][2])
        self.assertEqual(promoter.read('refs/heads/deploy/worker'),
                         self.ladders['worker'][3])

    def test_unknown_pair_is_unrestricted(self):
        # Rules only constrain (api, worker); adding a third ladder with no
        # rule involving it never blocks the acceptance path.
        web = []
        for _ in range(2):
            git(self.repo, 'commit', '--allow-empty', '-qm', 'web')
            web.append(git(self.repo, 'rev-parse', 'HEAD'))
        self.ladders['web'] = tuple(web)
        git(self.repo, 'update-ref', 'refs/heads/deploy/web', web[0])
        plan = self.rollout.plan(self.ladders, ACCEPTANCE_RULES, 3)
        self.assertIsNotNone(plan)
        self.assertTrue(all(len(wave) <= 3 for wave in plan))
        # Every wave stays within width and reaches all tops when applied.
        for wave in plan:
            self.assertLessEqual(len(wave), 3)
            self.assertEqual(
                self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 3, wave),
                'applied',
            )
        promoter = Promoter(self.repo)
        self.assertEqual(promoter.read('refs/heads/deploy/web'), web[1])


class AdvanceStatusTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.ladders = build_acceptance_repo(self.repo)
        self.rollout = Rollout(self.repo)
        self.promoter = Promoter(self.repo)

    def tearDown(self):
        self._temp.cleanup()

    def test_single_api_wave_is_stranded_without_writes(self):
        result = self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2, ('api',))
        self.assertEqual(result, 'stranded')
        self.assertEqual(self.promoter.read('refs/heads/deploy/api'), self.ladders['api'][0])
        self.assertEqual(self.promoter.read('refs/heads/deploy/worker'),
                         self.ladders['worker'][0])
        self.assertFalse((self.repo / '.git' / 'rollout' / 'journal.json').exists())

    def test_next_combo_breaking_rules_is_unsafe(self):
        # From (0,0), moving both names reaches (1,1), which is not allowed.
        result = self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2,
                                      ('api', 'worker'))
        self.assertEqual(result, 'unsafe')
        self.assertEqual(self.promoter.read('refs/heads/deploy/api'), self.ladders['api'][0])

    def test_current_combo_breaking_rules_is_unsafe(self):
        # Put the real refs at (0, 3), an unlisted combination.
        self.promoter.promote('refs/heads/deploy/worker', self.ladders['worker'][0],
                              self.ladders['worker'][3])
        result = self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2, ('api',))
        self.assertEqual(result, 'unsafe')

    def test_declined_does_not_write(self):
        result = self.rollout.advance(
            self.ladders, ACCEPTANCE_RULES, 2, ('worker',), approve=lambda wave: False)
        self.assertEqual(result, 'declined')
        self.assertEqual(self.promoter.read('refs/heads/deploy/worker'),
                         self.ladders['worker'][0])

    def test_approval_exception_propagates_unchanged(self):
        boom = RuntimeError('approval failed')

        def approve(wave):
            self.assertEqual(wave, ('worker',))
            raise boom

        with self.assertRaises(RuntimeError) as ctx:
            self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2,
                                 ('worker',), approve=approve)
        self.assertIs(ctx.exception, boom)
        self.assertEqual(self.promoter.read('refs/heads/deploy/worker'),
                         self.ladders['worker'][0])

    def test_stale_when_participating_ref_changes_during_approval(self):
        env = {**os.environ, 'PYTHONPATH': str(PROJECT_DIR)}
        worker_ref = 'refs/heads/deploy/worker'

        def approve(wave):
            self.assertEqual(wave, ('worker',))
            code = (
                "import sys; sys.path.insert(0, %r);"
                "from promotion import Promoter;"
                "print(Promoter(%r).promote(%r, %r, %r))"
                % (str(PROJECT_DIR), str(self.repo), worker_ref,
                   self.ladders['worker'][0], self.ladders['worker'][1])
            )
            proc = subprocess.run([sys.executable, '-B', '-c', code],
                                  capture_output=True, text=True, env=env, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(proc.stdout.strip(), self.ladders['worker'][1])
            return True

        result = self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2,
                                      ('worker',), approve=approve)
        self.assertEqual(result, 'stale')
        # Our wave wrote nothing; the external Promoter move is the visible state.
        self.assertEqual(self.promoter.read('refs/heads/deploy/api'), self.ladders['api'][0])
        self.assertEqual(self.promoter.read(worker_ref), self.ladders['worker'][1])
        self.assertFalse((self.repo / '.git' / 'rollout' / 'journal.json').exists())

    def test_full_plan_applies_via_real_transactions(self):
        for wave in ACCEPTANCE_PLAN:
            self.assertEqual(
                self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2, wave),
                'applied',
            )
        self.assertEqual(self.promoter.read('refs/heads/deploy/api'), self.ladders['api'][2])
        self.assertEqual(self.promoter.read('refs/heads/deploy/worker'),
                         self.ladders['worker'][3])
        self.assertEqual(self.rollout.snapshot(['api', 'worker']),
                         {'api': self.ladders['api'][2], 'worker': self.ladders['worker'][3]})


class SnapshotAndRecoveryTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.ladders = build_acceptance_repo(self.repo)
        self.rollout = Rollout(self.repo)

    def tearDown(self):
        self._temp.cleanup()

    def test_snapshot_returns_real_commits(self):
        self.assertEqual(
            self.rollout.snapshot(('worker', 'api')),
            {'worker': self.ladders['worker'][0], 'api': self.ladders['api'][0]},
        )

    def test_snapshot_missing_ref_is_rejected(self):
        with self.assertRaises(Rejected):
            self.rollout.snapshot(['ghost'])

    def test_journal_torn_view_resolves_to_complete_new_wave(self):
        journal = {
            'combo_before': {'api': self.ladders['api'][0],
                             'worker': self.ladders['worker'][1]},
            'combo_after': {'api': self.ladders['api'][1],
                            'worker': self.ladders['worker'][2]},
        }
        observed = {'api': self.ladders['api'][1], 'worker': self.ladders['worker'][1]}
        resolved = Rollout._journal_consistent_view(
            ['api', 'worker'], observed, journal)
        self.assertEqual(resolved, {'api': self.ladders['api'][1],
                                    'worker': self.ladders['worker'][2]})
        # A coherent new-wave observation is returned untouched.
        coherent = {'api': self.ladders['api'][1], 'worker': self.ladders['worker'][2]}
        self.assertEqual(
            Rollout._journal_consistent_view(['api', 'worker'], coherent, journal),
            coherent,
        )

    def test_partial_crash_is_converged_by_next_advance(self):
        from promotion import _atomic_write_json
        # Reach (0,1) externally, then simulate a killed transaction that moved
        # only api for the ('api','worker') wave toward (1,2).
        Promoter(self.repo).promote('refs/heads/deploy/worker',
                                    self.ladders['worker'][0], self.ladders['worker'][1])
        git(self.repo, 'update-ref', 'refs/heads/deploy/api', self.ladders['api'][1])
        state_dir = self.repo / '.git' / 'rollout'
        state_dir.mkdir(parents=True, exist_ok=True)
        _atomic_write_json(state_dir / 'journal.json', {
            'version': 1,
            'wave': ['api', 'worker'],
            'old': {'api': self.ladders['api'][0], 'worker': self.ladders['worker'][1]},
            'new': {'api': self.ladders['api'][1], 'worker': self.ladders['worker'][2]},
            'combo_before': {'api': self.ladders['api'][0],
                             'worker': self.ladders['worker'][1]},
            'combo_after': {'api': self.ladders['api'][1],
                            'worker': self.ladders['worker'][2]},
        })
        # Snapshot must not expose the torn mix.
        self.assertEqual(
            self.rollout.snapshot(['api', 'worker']),
            {'api': self.ladders['api'][1], 'worker': self.ladders['worker'][2]},
        )
        # The next advance converges the unfinished wave and applies the final one.
        result = self.rollout.advance(self.ladders, ACCEPTANCE_RULES, 2,
                                     ('api', 'worker'))
        self.assertEqual(result, 'applied')
        promoter = Promoter(self.repo)
        self.assertEqual(promoter.read('refs/heads/deploy/api'), self.ladders['api'][2])
        self.assertEqual(promoter.read('refs/heads/deploy/worker'),
                         self.ladders['worker'][3])
        self.assertFalse((state_dir / 'journal.json').exists())


class ArgumentValidationTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.ladders = build_acceptance_repo(self.repo)
        self.rollout = Rollout(self.repo)

    def tearDown(self):
        self._temp.cleanup()

    def assertValueError(self, fn, label):
        try:
            fn()
        except ValueError:
            return
        self.fail(f'expected ValueError for {label}')

    def test_invalid_arguments(self):
        r = self.rollout
        L = self.ladders
        self.assertValueError(lambda: r.plan(L, ACCEPTANCE_RULES, 0), 'width 0')
        self.assertValueError(lambda: r.plan(L, ACCEPTANCE_RULES, 4), 'width 4')
        self.assertValueError(lambda: r.plan(L, ACCEPTANCE_RULES, 1.0), 'width float')
        self.assertValueError(lambda: r.plan(L, ACCEPTANCE_RULES, True), 'width bool')
        self.assertValueError(lambda: r.plan({}, ACCEPTANCE_RULES, 2), 'empty ladders')
        nine = {**L, **{f'n{i}': (f'{i:040x}', f'{i + 1:040x}') for i in range(7)}}
        self.assertValueError(lambda: r.plan(nine, ACCEPTANCE_RULES, 2), 'nine names')
        self.assertValueError(lambda: r.plan({'api': ('a' * 40,)}, {}, 2), 'one version')
        self.assertValueError(
            lambda: r.plan({'api': tuple(f'{i:040x}' for i in range(5))}, {}, 2),
            'five versions')
        self.assertValueError(
            lambda: r.plan({'api': (L['api'][0], L['api'][0])}, {}, 2), 'duplicate')
        self.assertValueError(
            lambda: r.plan({'api': ('not-a-sha', L['api'][1])}, {}, 2), 'bad oid')
        self.assertValueError(
            lambda: r.plan(L, {('api', 'ghost'): {(0, 0)}}, 2), 'rule unknown name')
        self.assertValueError(
            lambda: r.plan(L, {('api', 'worker'): {(9, 0)}}, 2), 'rule index range')
        self.assertValueError(lambda: r.plan(L, {'api': {(0, 0)}}, 2), 'rule key')
        self.assertValueError(
            lambda: r.advance(L, ACCEPTANCE_RULES, 2, ('api', 'api')), 'dup wave')
        self.assertValueError(
            lambda: r.advance(L, ACCEPTANCE_RULES, 1, ('api', 'worker')), 'wave too wide')
        self.assertValueError(
            lambda: r.advance(L, ACCEPTANCE_RULES, 2, ('ghost',)), 'wave unknown')
        self.assertValueError(lambda: r.advance(L, ACCEPTANCE_RULES, 2, ()), 'empty wave')
        self.assertValueError(
            lambda: r.advance(L, ACCEPTANCE_RULES, 2, ('api',), approve=123),
            'noncallable approve')
        self.assertValueError(lambda: r.snapshot(['../x']), 'bad snapshot name')
        self.assertValueError(lambda: r.snapshot([]), 'empty snapshot')

    def test_ref_outside_ladder_raises_rejected(self):
        root_oid = git(self.repo, 'rev-parse', 'HEAD~7')
        git(self.repo, 'update-ref', 'refs/heads/deploy/api', root_oid)
        with self.assertRaises(Rejected):
            self.rollout.plan(self.ladders, ACCEPTANCE_RULES, 2)


class EndToEndHookRecoveryTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.control = self.root / 'control'
        self.control.mkdir()
        self.ladders = build_acceptance_repo(self.repo)
        self.topology = self.root / 'topology.json'
        write_topology(self.topology, self.ladders)
        self.publisher = write_driver(self.root, 'publisher_driver.py', PUBLISHER_DRIVER)
        self.reader = write_driver(self.root, 'reader_driver.py', READER_DRIVER)
        self.env = {**os.environ, 'ROLLOUT_PROJECT': str(PROJECT_DIR)}

    def tearDown(self):
        # Best-effort cleanup of any surviving process group.
        for attr in ('_proc',):
            proc = getattr(self, attr, None)
            if proc is not None and proc.poll() is None:
                with contextlib.suppress(OSError):
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        self._temp.cleanup()

    def _reader_indices(self, names):
        snap = run_reader(self.reader, self.repo, names, self.env)
        return tuple(self.ladders[name].index(snap[name]) for name in sorted(snap))

    def test_hook_barrier_reader_kill_reopen_and_final_wave(self):
        # Reach (0,1) exactly as the stale sequence leaves the main repo.
        Promoter(self.repo).promote('refs/heads/deploy/worker',
                                    self.ladders['worker'][0], self.ladders['worker'][1])
        self.assertEqual(self._reader_indices(['api', 'worker']), (0, 1))

        install_committed_pause_hook(self.repo, self.control)
        ready = self.control / 'hook-ready'
        release = self.control / 'hook-release'
        hook_env = {
            **self.env, 'ROLLOUT_HOOK_PAUSE': '1',
            'ROLLOUT_HOOK_READY': str(ready),
            'ROLLOUT_HOOK_RELEASE': str(release),
        }
        proc = subprocess.Popen(
            [sys.executable, '-B', str(self.publisher), str(self.repo),
             str(self.topology), 'api,worker'],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=hook_env, start_new_session=True,
        )
        self._proc = proc
        try:
            self.assertTrue(wait_for(ready), 'committed hook never started')
            time.sleep(0.2)
            # Independent process reads the complete new wave at the barrier.
            self.assertEqual(self._reader_indices(['api', 'worker']), (1, 2))

            # Kill the publisher process group arbitrarily while the hook is
            # paused; the committed transaction has already landed all refs.
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            out, err = proc.communicate(timeout=20)
            self.assertEqual(proc.returncode, -signal.SIGKILL)

            # Reopen from a fresh independent process: still (1,2).
            self.assertEqual(self._reader_indices(['api', 'worker']), (1, 2))
            reopened = Rollout(self.repo)
            self.assertEqual(
                reopened.snapshot(['api', 'worker']),
                {'api': self.ladders['api'][1], 'worker': self.ladders['worker'][2]},
            )
            self.assertTrue((self.repo / '.git' / 'rollout' / 'journal.json').exists())

            # Continue one wave to the targets; recovery converges first.
            result = reopened.advance(self.ladders, ACCEPTANCE_RULES, 2,
                                      ('api', 'worker'))
            self.assertEqual(result, 'applied')
            promoter = Promoter(self.repo)
            self.assertEqual(promoter.read('refs/heads/deploy/api'),
                             self.ladders['api'][2])
            self.assertEqual(promoter.read('refs/heads/deploy/worker'),
                             self.ladders['worker'][3])
            self.assertEqual(reopened.plan(self.ladders, ACCEPTANCE_RULES, 2), ())
        finally:
            release.write_text('go\n')


class ConcurrentAdvanceTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        init_repo(self.repo)
        self.commits = []
        for i in range(4):
            git(self.repo, 'commit', '--allow-empty', '-qm', f'svc-{i}')
            self.commits.append(git(self.repo, 'rev-parse', 'HEAD'))
        git(self.repo, 'update-ref', 'refs/heads/deploy/svc', self.commits[0])
        self.topology = self.root / 'topo.json'
        write_topology(self.topology, {'svc': tuple(self.commits)}, rules={}, width=1)
        self.driver = write_driver(self.root, 'publisher_driver.py', PUBLISHER_DRIVER)
        self.env = {**os.environ, 'ROLLOUT_PROJECT': str(PROJECT_DIR)}

    def tearDown(self):
        self._temp.cleanup()

    def test_three_concurrent_advances_serialize_to_top(self):
        procs = [
            subprocess.Popen(
                [sys.executable, '-B', str(self.driver), str(self.repo),
                 str(self.topology), 'svc'],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=self.env,
            )
            for _ in range(3)
        ]
        results = []
        for proc in procs:
            out, err = proc.communicate(timeout=60)
            self.assertEqual(proc.returncode, 0, err)
            results.append(json.loads(out.strip())['result'])
        self.assertEqual(results, ['applied', 'applied', 'applied'])
        self.assertEqual(Promoter(self.repo).read('refs/heads/deploy/svc'),
                         self.commits[3])


if __name__ == '__main__':
    unittest.main(verbosity=2)
