"""Tests for :class:`promotion.CanaryGuard` pinpoint canary stop-loss.

The multi-process acceptance tests reproduce the prescribed narrative with a
real trusted non-bare repository: a stop-loss process is killed inside a real
``reference-transaction`` ``committed`` hook (the Git command is then released
and finishes on its own) and inside the ``before_apply`` callback, a reopened
guard converges on the durable outcome, the normal publisher keeps moving the
deployment ref through the unchanged :meth:`Promoter.promote` entry, and a
candidate written only by the publisher is reported as ``stale`` even when its
commit id is identical.
"""
import contextlib
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from promotion import CanaryGuard, Promoter, Rejected

PROJECT_DIR = Path(__file__).resolve().parent
REF = 'refs/heads/deploy/svc'
SERVICE = 'config/service.conf'
LOGGING = 'config/logging.conf'


def git(root, *args, check=True, input_bytes=None):
    proc = subprocess.run(
        ['git', '-C', str(root), *args], capture_output=True, text=False,
        timeout=30, input=input_bytes,
    )
    if check and proc.returncode != 0:
        raise AssertionError(
            f'git {" ".join(args)} failed: {proc.stderr.decode("utf-8", "replace")}'
        )
    return proc.stdout.decode('utf-8', 'replace').strip()


def init_repo(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    git(root, 'init', '-q', '--initial-branch=main')
    git(root, 'config', 'user.name', 'Canary Tests')
    git(root, 'config', 'user.email', 'canary@example.test')
    git(root, 'config', 'commit.gpgsign', 'false')


def write_path(root: Path, rel, content, mode=0o644):
    target = root / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content)
    target.chmod(mode)


def worktree_commit(root: Path, message):
    git(root, 'add', '.')
    git(root, 'commit', '-qm', message)
    return git(root, 'rev-parse', 'HEAD')


def plumbing_commit(root: Path, parent: str, changes):
    """Create a commit with ``parent`` as sole parent without touching worktree.

    ``changes`` maps a repository path to ``(content, mode)``; every other path
    is inherited from ``parent``.  Returns the new full commit id.
    """
    fd, tmp_index = tempfile.mkstemp(prefix='.test-index-', suffix='.tmp')
    os.close(fd)
    os.unlink(tmp_index)
    env = dict(os.environ, GIT_INDEX_FILE=tmp_index)
    try:
        subprocess.run(['git', '-C', str(root), 'read-tree', parent],
                       check=True, capture_output=True, env=env)
        for rel, (content, mode) in changes.items():
            blob_proc = subprocess.run(
                ['git', '-C', str(root), 'hash-object', '-w', '--stdin'],
                input=content.encode('utf-8'), capture_output=True, check=True,
            )
            blob = blob_proc.stdout.decode('ascii').strip()
            mode_text = '100755' if mode == 0o755 else '100644'
            payload = f'{mode_text} {blob}\t{rel}\0'.encode('utf-8')
            subprocess.run(['git', '-C', str(root), 'update-index', '-z',
                            '--index-info'], input=payload, capture_output=True,
                           check=True, env=env)
        tree = subprocess.run(
            ['git', '-C', str(root), 'write-tree'], capture_output=True,
            check=True, env=env,
        ).stdout.decode('ascii').strip()
        commit = subprocess.run(
            ['git', '-C', str(root), 'commit-tree', tree, '-p', parent,
             '-m', 'test child commit'],
            capture_output=True, check=True,
        ).stdout.decode('ascii').strip()
        return commit
    finally:
        with contextlib.suppress(OSError):
            os.unlink(tmp_index)


def build_standard_repo(root: Path, *, descendant_changes_target=False):
    """base -> trial -> descendant; deploy ref points at the descendant.

    The descendant normally changes only ``logging.conf``; when
    ``descendant_changes_target`` is set it changes the guarded ``service.conf``
    instead (the conflict narrative).
    """
    init_repo(root)
    write_path(root, SERVICE, 'base-service\n')
    write_path(root, LOGGING, 'base-log\n')
    base = worktree_commit(root, 'base')
    write_path(root, SERVICE, 'trial-service\n')
    trial = worktree_commit(root, 'trial')
    if descendant_changes_target:
        write_path(root, SERVICE, 'live-drift-service\n')
    else:
        write_path(root, LOGGING, 'descendant-log\n')
    descendant = worktree_commit(root, 'descendant')
    git(root, 'update-ref', REF, descendant)
    return base, trial, descendant


def wait_for(path: Path, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if path.exists():
            return True
        time.sleep(0.02)
    return False


def wait_until(predicate, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return False


def install_committed_pause_hook(repo: Path):
    hook_dir = repo / '.git' / 'hooks'
    hook_dir.mkdir(parents=True, exist_ok=True)
    hook = hook_dir / 'reference-transaction'
    hook.write_text(
        '#!/bin/bash\n'
        'cat >/dev/null\n'
        'if [ "$1" = "committed" ] && [ -n "$CG_HOOK_PAUSE" ]; then\n'
        '  touch "$CG_HOOK_READY"\n'
        '  for _ in $(seq 1 3000); do\n'
        '    [ -f "$CG_HOOK_RELEASE" ] && break\n'
        '    sleep 0.02\n'
        '  done\n'
        'fi\n'
        'exit 0\n'
    )
    hook.chmod(0o755)


REACT_DRIVER = r'''
import json, os, sys, time
from pathlib import Path
sys.path.insert(0, os.environ["CG_PROJECT"])
from promotion import CanaryGuard

spec = json.loads(Path(sys.argv[1]).read_text())
guard = CanaryGuard(spec["repo"], spec["ref"], spec["path"])
before = None
if os.environ.get("CG_CALLBACK_READY"):
    ready = Path(os.environ["CG_CALLBACK_READY"])
    release = Path(os.environ["CG_CALLBACK_RELEASE"])

    def before(candidate):
        ready.write_text(json.dumps({"candidate": candidate}))
        for _ in range(6000):
            if release.exists():
                return
            time.sleep(0.02)

status, commit = guard.react(
    spec["action"], spec["base"], spec["trial"],
    [tuple(p) for p in spec["pairs"]],
    [tuple(r) for r in spec["reports"]],
    before_apply=before,
)
print(json.dumps({"status": status, "commit": commit}))
'''

PROMOTE_DRIVER = r'''
import json, os, sys
sys.path.insert(0, os.environ["CG_PROJECT"])
from promotion import Promoter
repo, ref, expected, target = sys.argv[1:5]
Promoter(repo).promote(ref, expected, target)
print(json.dumps({"result": "applied"}))
'''


def write_driver(directory: Path, name: str, source: str) -> Path:
    path = directory / name
    path.write_text(source)
    path.chmod(0o755)
    return path


class JudgeTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        init_repo(self.repo)
        write_path(self.repo, SERVICE, 'base\n')
        self.base = worktree_commit(self.repo, 'base')
        write_path(self.repo, SERVICE, 'trial\n')
        self.trial = worktree_commit(self.repo, 'trial')
        self.pairs = [(1, 2), (3, 4)]

    def tearDown(self):
        self._temp.cleanup()

    def guard(self):
        return CanaryGuard(self.repo, REF, SERVICE)

    def test_requires_distinct_ancestor_commits(self):
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.base, self.pairs, [])
        # A real sibling of trial branching straight from base.
        sibling = plumbing_commit(
            self.repo, self.base, {SERVICE: ('sibling\n', 0o644)})
        # Reverse order and two diverging siblings are never ancestor pairs.
        with self.assertRaises(ValueError):
            self.guard().judge(self.trial, self.base, self.pairs, [])
        with self.assertRaises(ValueError):
            self.guard().judge(self.trial, sibling, self.pairs, [])
        with self.assertRaises(ValueError):
            self.guard().judge(sibling, self.trial, self.pairs, [])
        # A descendant of base other than trial is still a valid trial.
        self.assertIn(
            self.guard().judge(self.base, sibling, self.pairs, []),
            ('incomplete', 'healthy'))

    def test_invalid_pairs_raise_value_error(self):
        good_report = [(1, self.base, True), (2, self.trial, False)]
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, [], good_report)
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, [(1, 2, 3)], good_report)
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, [(0, 2)], good_report)
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, [(1, 1)], good_report)
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, [(1, 2), (3, 2)], good_report)
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, [(True, 2)], good_report)
        with self.assertRaises(ValueError):
            self.guard().judge(
                self.base, self.trial, [(i, i + 1) for i in range(1, 258, 2)], [])

    def test_invalid_reports_raise_value_error(self):
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, self.pairs,
                               [(9, self.base, True)])
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, self.pairs,
                               [(1, 'not-a-full-oid', True)])
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, self.pairs,
                               [(1, self.base, 'yes')])
        with self.assertRaises(ValueError):
            self.guard().judge(self.base, self.trial, self.pairs,
                               [(1.0, self.base, True)])

    def test_duplicate_identical_report_counts_once_conflict_raises(self):
        reports = [
            (1, self.base, True), (1, self.base, True),
            (2, self.trial, False),
            (3, self.base, True), (4, self.trial, False),
        ]
        self.assertEqual(
            self.guard().judge(self.base, self.trial, self.pairs, reports),
            'regressed',
        )
        with self.assertRaises(ValueError):
            self.guard().judge(
                self.base, self.trial, self.pairs,
                reports + [(2, self.trial, True)],
            )
        with self.assertRaises(ValueError):
            self.guard().judge(
                self.base, self.trial, self.pairs,
                reports + [(2, self.base, False)],
            )

    def test_missing_report_is_incomplete(self):
        reports = [(1, self.base, True), (2, self.trial, False),
                   (3, self.base, True)]
        self.assertEqual(
            self.guard().judge(self.base, self.trial, self.pairs, reports),
            'incomplete',
        )

    def test_pair_served_by_wrong_generation_is_excluded_healthy(self):
        # Both pairs nominally old-ok/new-fail, but request 4 never reached trial.
        reports = [(1, self.base, True), (2, self.trial, False),
                   (3, self.base, True), (4, self.base, False)]
        self.assertEqual(
            self.guard().judge(self.base, self.trial, self.pairs, reports),
            'healthy',
        )

    def test_regression_threshold_and_majority_rules(self):
        # Two counted regressions, none recovered.
        reports = [(1, self.base, True), (2, self.trial, False),
                   (3, self.base, True), (4, self.trial, False)]
        self.assertEqual(
            self.guard().judge(self.base, self.trial, self.pairs, reports),
            'regressed',
        )
        # One regression only: below the two-pair floor.
        one_reg = [(1, self.base, True), (2, self.trial, False),
                   (3, self.base, False), (4, self.trial, False)]
        self.assertEqual(
            self.guard().judge(self.base, self.trial, self.pairs, one_reg),
            'healthy',
        )
        # Two regressions but two recoveries: not strictly more.
        tied = [(1, self.base, True), (2, self.trial, False),
                (3, self.base, False), (4, self.trial, True),
                (5, self.base, True), (6, self.trial, False),
                (7, self.base, False), (8, self.trial, True)]
        self.assertEqual(
            self.guard().judge(
                self.base, self.trial, [(1, 2), (3, 4), (5, 6), (7, 8)], tied),
            'healthy',
        )
        # Two regressions, one recovery: still a regression.
        majority = [(1, self.base, True), (2, self.trial, False),
                    (3, self.base, False), (4, self.trial, True),
                    (5, self.base, True), (6, self.trial, False)]
        self.assertEqual(
            self.guard().judge(
                self.base, self.trial, [(1, 2), (3, 4), (5, 6)], majority),
            'regressed',
        )


class ReactUnitTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.base, self.trial, self.descendant = build_standard_repo(self.repo)
        self.pairs = [(1, 2), (3, 4)]
        self.failure_reports = [
            (1, self.base, True), (2, self.trial, False),
            (3, self.base, True), (4, self.trial, False),
        ]

    def tearDown(self):
        self._temp.cleanup()

    def guard(self, path=SERVICE):
        return CanaryGuard(self.repo, REF, path)

    def test_incomplete_and_healthy_do_not_move_the_ref(self):
        promoter = Promoter(self.repo)
        before = promoter.read(REF)
        status, commit = self.guard().react(
            'a', self.base, self.trial, self.pairs,
            self.failure_reports[:3])
        self.assertEqual((status, commit), ('incomplete', None))
        healthy_reports = [
            (1, self.base, True), (2, self.trial, False),
            (3, self.base, True), (4, self.base, False),
        ]
        status, commit = self.guard().react(
            'b', self.base, self.trial, self.pairs, healthy_reports)
        self.assertEqual((status, commit), ('healthy', None))
        self.assertEqual(promoter.read(REF), before)

    def test_action_name_grammar(self):
        for bad in ('', 'a' * 65, 'under_score', 'with space', 'dot.x', 'ünï'):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.guard().react(
                        bad, self.base, self.trial,
                        self.pairs, self.failure_reports)
        with self.assertRaises(ValueError):
            self.guard().react(
                1234, self.base, self.trial, self.pairs, self.failure_reports)
        with self.assertRaises(ValueError):
            self.guard().react(
                'ok', self.base, self.trial, self.pairs,
                self.failure_reports, before_apply=123)

    def test_stale_when_live_is_not_trial_or_descendant(self):
        git(self.repo, 'update-ref', REF, self.base)
        status, commit = self.guard().react(
            'stale-1', self.base, self.trial, self.pairs, self.failure_reports)
        self.assertEqual((status, commit), ('stale', None))
        self.assertEqual(Promoter(self.repo).read(REF), self.base)
        # Sticky for same-name retries.
        reopened = self.guard()
        self.assertEqual(
            reopened.react('stale-1', self.base, self.trial,
                           self.pairs, self.failure_reports),
            ('stale', None))

    def test_conflict_when_guarded_path_identical_between_base_and_trial(self):
        guard = CanaryGuard(self.repo, REF, LOGGING)
        status, commit = guard.react(
            'conflict-path', self.base, self.trial,
            self.pairs, self.failure_reports)
        self.assertEqual((status, commit), ('conflict', None))
        self.assertEqual(Promoter(self.repo).read(REF), self.descendant)
        self.assertEqual(
            guard.react('conflict-path', self.base, self.trial,
                        self.pairs, self.failure_reports),
            ('conflict', None))

    def test_conflict_when_live_path_drifts_from_trial(self):
        drifted = plumbing_commit(
            self.repo, self.descendant, {SERVICE: ('live-drift\n', 0o644)})
        git(self.repo, 'update-ref', REF, drifted)
        status, commit = self.guard().react(
            'conflict-drift', self.base, self.trial,
            self.pairs, self.failure_reports)
        self.assertEqual((status, commit), ('conflict', None))
        self.assertEqual(Promoter(self.repo).read(REF), drifted)

    def test_conflict_when_live_path_is_missing(self):
        # A descendant deleting the guarded path.
        fd, tmp_index = tempfile.mkstemp()
        os.close(fd)
        os.unlink(tmp_index)
        env = dict(os.environ, GIT_INDEX_FILE=tmp_index)
        try:
            subprocess.run(['git', '-C', str(self.repo), 'read-tree',
                            self.descendant], check=True, capture_output=True, env=env)
            subprocess.run(['git', '-C', str(self.repo), 'rm', '--cached', '--quiet',
                            SERVICE], check=True, capture_output=True, env=env)
            tree = subprocess.run(['git', '-C', str(self.repo), 'write-tree'],
                                  capture_output=True, check=True, env=env
                                  ).stdout.decode().strip()
            deleted = subprocess.run(
                ['git', '-C', str(self.repo), 'commit-tree', tree,
                 '-p', self.descendant, '-m', 'delete target'],
                capture_output=True, check=True).stdout.decode().strip()
        finally:
            with contextlib.suppress(OSError):
                os.unlink(tmp_index)
        git(self.repo, 'update-ref', REF, deleted)
        status, commit = self.guard().react(
            'conflict-missing', self.base, self.trial,
            self.pairs, self.failure_reports)
        self.assertEqual((status, commit), ('conflict', None))
        self.assertEqual(Promoter(self.repo).read(REF), deleted)

    def test_applied_restores_only_target_and_preserves_worktree_and_index(self):
        promoter = Promoter(self.repo)
        head = promoter.read(REF)
        index_tree_before = git(self.repo, 'write-tree')
        work_service = (self.repo / SERVICE).read_bytes()
        work_logging = (self.repo / LOGGING).read_bytes()

        status, candidate = self.guard().react(
            'apply-1', self.base, self.trial, self.pairs, self.failure_reports)
        self.assertEqual(status, 'applied')
        self.assertTrue(candidate)

        # The working tree and the real index are exactly as before.
        self.assertEqual((self.repo / SERVICE).read_bytes(), work_service)
        self.assertEqual((self.repo / LOGGING).read_bytes(), work_logging)
        self.assertEqual(git(self.repo, 'write-tree'), index_tree_before)

        # Compensation: sole parent is the read live commit, target restored to
        # base, every other path (including logging.conf) preserved.
        parents = git(self.repo, 'rev-list', '--parents', '-n1', candidate).split()
        self.assertEqual(parents, [candidate, head])
        self.assertEqual(git(self.repo, 'rev-parse', f'{candidate}:{SERVICE}'),
                         git(self.repo, 'rev-parse', f'{self.base}:{SERVICE}'))
        self.assertEqual(git(self.repo, 'rev-parse', f'{candidate}:{LOGGING}'),
                         git(self.repo, 'rev-parse', f'{self.descendant}:{LOGGING}'))
        self.assertEqual(promoter.read(REF), candidate)
        # Reflog keeps the guard's own identifiable entry; history is intact.
        reflog = git(self.repo, 'reflog', 'show', '--no-abbrev', REF)
        self.assertIn('canary-guard: apply-1', reflog)
        self.assertTrue(git(self.repo, 'log', '--oneline', candidate))

    def test_executable_bit_difference_is_an_eligible_regression(self):
        # A fresh lineage where trial keeps the bytes but drops the exec bit.
        mode_repo = self.root / 'mode-repo'
        init_repo(mode_repo)
        write_path(mode_repo, SERVICE, 'svc\n', mode=0o755)
        base_exec = worktree_commit(mode_repo, 'base-exec')
        write_path(mode_repo, SERVICE, 'svc\n', mode=0o644)
        trial_noexec = worktree_commit(mode_repo, 'trial-noexec')
        write_path(mode_repo, LOGGING, 'descendant-log\n')
        live = worktree_commit(mode_repo, 'descendant')
        git(mode_repo, 'update-ref', REF, live)
        guard = CanaryGuard(mode_repo, REF, SERVICE)
        reports = [(1, base_exec, True), (2, trial_noexec, False),
                   (3, base_exec, True), (4, trial_noexec, False)]
        status, candidate = guard.react(
            'mode-1', base_exec, trial_noexec, self.pairs, reports)
        self.assertEqual(status, 'applied')
        mode = git(mode_repo, 'ls-tree', candidate, SERVICE).split()[0]
        self.assertEqual(mode, '100755')
        self.assertEqual(
            git(mode_repo, 'rev-parse', f'{candidate}:{SERVICE}'),
            git(mode_repo, 'rev-parse', f'{base_exec}:{SERVICE}'))

    def test_replay_requires_original_inputs(self):
        guard = self.guard()
        status, candidate = guard.react(
            'apply-x', self.base, self.trial, self.pairs, self.failure_reports)
        self.assertEqual(status, 'applied')
        different_reports = [
            (1, self.base, True), (2, self.trial, True),
            (3, self.base, True), (4, self.trial, True),
        ]
        with self.assertRaises(ValueError):
            guard.react('apply-x', self.base, self.trial,
                        self.pairs, different_reports)
        with self.assertRaises(ValueError):
            guard.react('apply-x', self.base, self.trial,
                        [(1, 2)], self.failure_reports[:2])

    def test_applied_replay_returns_original_even_after_fast_forward(self):
        guard = self.guard()
        status, candidate = guard.react(
            'apply-ff', self.base, self.trial, self.pairs, self.failure_reports)
        self.assertEqual(status, 'applied')
        child = plumbing_commit(
            self.repo, candidate, {LOGGING: ('child-log\n', 0o644)})
        Promoter(self.repo).promote(REF, candidate, child)

        reopened = self.guard()
        self.assertEqual(
            reopened.react('apply-ff', self.base, self.trial,
                           self.pairs, self.failure_reports),
            ('applied', candidate))
        # No second write: the ref stays on the publisher's child.
        self.assertEqual(Promoter(self.repo).read(REF), child)

    def test_callback_exception_propagates_and_retry_resumes(self):
        calls = {'count': 0}

        def failing_callback(candidate):
            calls['count'] += 1
            raise RuntimeError('boom')

        guard = self.guard()
        with self.assertRaises(RuntimeError):
            guard.react('boom-1', self.base, self.trial,
                        self.pairs, self.failure_reports,
                        before_apply=failing_callback)
        self.assertEqual(calls['count'], 1)
        self.assertEqual(Promoter(self.repo).read(REF), self.descendant)
        # The pending action resumes on retry and applies exactly once more.
        def count_callback(_candidate):
            calls['count'] += 1

        status, candidate = guard.react(
            'boom-1', self.base, self.trial, self.pairs,
            self.failure_reports, before_apply=count_callback)
        self.assertEqual(status, 'applied')
        self.assertEqual(calls['count'], 2)

    def test_ref_move_during_callback_yields_sticky_stale(self):
        promoter = Promoter(self.repo)

        def move_then_return(candidate):
            child = plumbing_commit(
                self.repo, self.descendant, {LOGGING: ('racer-log\n', 0o644)})
            promoter.promote(REF, self.descendant, child)

        guard = self.guard()
        status, commit = guard.react(
            'race-1', self.base, self.trial, self.pairs,
            self.failure_reports, before_apply=move_then_return)
        self.assertEqual((status, commit), ('stale', None))
        self.assertEqual(
            guard.react('race-1', self.base, self.trial,
                        self.pairs, self.failure_reports),
            ('stale', None))

    def test_constructor_rejects_bare_repo_and_bad_ref_or_path(self):
        bare = self.root / 'bare.git'
        subprocess.run(['git', 'init', '-q', '--bare', str(bare)], check=True)
        with self.assertRaises(ValueError):
            CanaryGuard(bare, REF, SERVICE)
        with self.assertRaises(ValueError):
            CanaryGuard(self.repo, 'refs/heads/other', SERVICE)
        for bad_path in ('', '/etc/passwd', '../escape', 'a//b', 'a/./b', 'a/../b'):
            with self.assertRaises(ValueError):
                CanaryGuard(self.repo, REF, bad_path)


class MultiProcessAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.repo = self.root / 'repo'
        self.control = self.root / 'control'
        self.drivers = self.root / 'drivers'
        self.control.mkdir()
        self.drivers.mkdir()
        self.base, self.trial, self.descendant = build_standard_repo(self.repo)
        self.pairs = [(1, 2), (3, 4)]
        self.react_driver = write_driver(
            self.drivers, 'react_driver.py', REACT_DRIVER)
        self.promote_driver = write_driver(
            self.drivers, 'promote_driver.py', PROMOTE_DRIVER)
        self.env = {**os.environ, 'CG_PROJECT': str(PROJECT_DIR)}
        self._proc = None
        self.spec_path = self.root / 'spec.json'

    def tearDown(self):
        if self._proc is not None and self._proc.poll() is None:
            with contextlib.suppress(OSError):
                os.killpg(os.getpgid(self._proc.pid), signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired):
                self._proc.communicate(timeout=10)
        self._temp.cleanup()

    def write_spec(self, action, reports):
        self.spec_path.write_text(json.dumps({
            'repo': str(self.repo), 'ref': REF, 'path': SERVICE,
            'action': action, 'base': self.base, 'trial': self.trial,
            'pairs': self.pairs, 'reports': reports,
        }))

    def start_react(self, env_extra):
        self._proc = subprocess.Popen(
            [sys.executable, '-B', str(self.react_driver), str(self.spec_path)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env={**self.env, **env_extra}, start_new_session=True,
        )
        return self._proc

    def read_state_record(self, action):
        state_path = self.repo / '.git' / 'canary-guard' / 'state.json'
        data = json.loads(state_path.read_text())
        return data['actions'][action]

    def test_incomplete_healthy_then_killed_hook_reopen_and_publisher_fast_forward(self):
        promoter = Promoter(self.repo)
        guard = CanaryGuard(self.repo, REF, SERVICE)

        # One canary-side request (4) is still served by the old generation.
        reports_with_gap = [(1, self.base, True), (2, self.trial, False),
                            (3, self.base, True)]
        self.write_spec('stop-loss', reports_with_gap)
        # Missing report: incomplete.
        proc = subprocess.run(
            [sys.executable, '-B', str(self.react_driver), str(self.spec_path)],
            capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(json.loads(proc.stdout)['status'], 'incomplete')

        healthy_reports = reports_with_gap + [(4, self.base, False)]
        self.write_spec('stop-loss', healthy_reports)
        head_before = promoter.read(REF)
        proc = subprocess.run(
            [sys.executable, '-B', str(self.react_driver), str(self.spec_path)],
            capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(json.loads(proc.stdout)['status'], 'healthy')
        self.assertEqual(promoter.read(REF), head_before)

        # Now the lagging side really runs trial and still fails: regression.
        regression_reports = reports_with_gap + [(4, self.trial, False)]
        self.write_spec('stop-loss', regression_reports)

        install_committed_pause_hook(self.repo)
        ready = self.control / 'hook-ready'
        release = self.control / 'hook-release'
        proc = self.start_react({
            'CG_HOOK_PAUSE': '1',
            'CG_HOOK_READY': str(ready),
            'CG_HOOK_RELEASE': str(release),
        })
        self.assertTrue(wait_for(ready), 'committed hook never paused')
        time.sleep(0.2)

        # Kill only the stop-loss process; the spawned Git command and its hook
        # survive and are released afterwards, finishing the ref update.
        os.kill(proc.pid, signal.SIGKILL)
        out, err = proc.communicate(timeout=20)
        self.assertEqual(proc.returncode, -signal.SIGKILL)
        self._proc = None

        candidate = self.read_state_record('stop-loss')['candidate']
        release.write_text('go\n')
        self.assertTrue(
            wait_until(lambda: promoter.read(REF) == candidate),
            'released Git command did not land the compensation ref')

        # Reopen in a fresh process: the already-landed action is recognised.
        reopened = CanaryGuard(self.repo, REF, SERVICE)
        self.assertEqual(
            reopened.react('stop-loss', self.base, self.trial,
                           self.pairs, regression_reports),
            ('applied', candidate))

        # The compensation restores only the target config; the descendant's
        # logging change is preserved.
        self.assertEqual(git(self.repo, 'rev-parse', f'{candidate}:{SERVICE}'),
                         git(self.repo, 'rev-parse', f'{self.base}:{SERVICE}'))
        self.assertEqual(git(self.repo, 'rev-parse', f'{candidate}:{LOGGING}'),
                         git(self.repo, 'rev-parse',
                             f'{self.descendant}:{LOGGING}'))

        # The normal publisher uses the original entry to fast-forward to a
        # child of the compensation commit (changing only the logging config).
        child = plumbing_commit(
            self.repo, candidate, {LOGGING: ('child-log\n', 0o644)})
        pub = subprocess.run(
            [sys.executable, '-B', str(self.promote_driver), str(self.repo),
             REF, candidate, child],
            capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(pub.returncode, 0, pub.stderr)
        self.assertEqual(promoter.read(REF), child)

        # Another reopen still reports the original applied result and never
        # writes again; the live ref remains the publisher's child.
        second_reopen = CanaryGuard(self.repo, REF, SERVICE)
        self.assertEqual(
            second_reopen.react('stop-loss', self.base, self.trial,
                                self.pairs, regression_reports),
            ('applied', candidate))
        self.assertEqual(promoter.read(REF), child)
        reflog = git(self.repo, 'reflog', 'show', '--no-abbrev', REF)
        self.assertIn('canary-guard: stop-loss', reflog)
        self.assertIn('deployment promotion', reflog)

    def test_publisher_writes_identical_candidate_during_callback_then_stale(self):
        promoter = Promoter(self.repo)
        regression_reports = [
            (1, self.base, True), (2, self.trial, False),
            (3, self.base, True), (4, self.trial, False),
        ]
        self.write_spec('stop-loss-cb', regression_reports)
        ready = self.control / 'callback-ready'
        release = self.control / 'callback-release'
        proc = self.start_react({
            'CG_CALLBACK_READY': str(ready),
            'CG_CALLBACK_RELEASE': str(release),
        })
        self.assertTrue(wait_for(ready), 'before_apply never fired')
        record = self.read_state_record('stop-loss-cb')
        self.assertEqual(record['status'], 'pending')
        candidate = record['candidate']
        head = record['head']
        self.assertEqual(head, self.descendant)
        time.sleep(0.2)

        # The normal publisher writes the exact same candidate commit id through
        # the original Promoter entry, then fast-forwards to its child.
        pub = subprocess.run(
            [sys.executable, '-B', str(self.promote_driver), str(self.repo),
             REF, head, candidate],
            capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(pub.returncode, 0, pub.stderr)
        child = plumbing_commit(
            self.repo, candidate, {LOGGING: ('publisher-child\n', 0o644)})
        pub = subprocess.run(
            [sys.executable, '-B', str(self.promote_driver), str(self.repo),
             REF, candidate, child],
            capture_output=True, text=True, env=self.env, timeout=60)
        self.assertEqual(pub.returncode, 0, pub.stderr)
        self.assertEqual(promoter.read(REF), child)

        # Kill the stop-loss process while it is still inside the callback.
        os.kill(proc.pid, signal.SIGKILL)
        out, err = proc.communicate(timeout=20)
        self.assertEqual(proc.returncode, -signal.SIGKILL)
        self._proc = None
        release.write_text('go\n')

        # Reopen: the guard never wrote this ref, so the action is stale and
        # stays sticky even though the candidate id is identical.
        reopened = CanaryGuard(self.repo, REF, SERVICE)
        self.assertEqual(
            reopened.react('stop-loss-cb', self.base, self.trial,
                           self.pairs, regression_reports),
            ('stale', None))
        self.assertEqual(promoter.read(REF), child)
        self.assertEqual(
            reopened.react('stop-loss-cb', self.base, self.trial,
                           self.pairs, regression_reports),
            ('stale', None))
        reflog = git(self.repo, 'reflog', 'show', '--no-abbrev', REF)
        self.assertNotIn('canary-guard: stop-loss-cb', reflog)

    def test_descendant_change_on_target_path_yields_conflict_without_ref_move(self):
        # Rebuild the initial state so the descendant changes the target file.
        conflict_root = self.root / 'conflict-repo'
        base, trial, descendant = build_standard_repo(
            conflict_root, descendant_changes_target=True)
        promoter = Promoter(conflict_root)
        self.assertEqual(promoter.read(REF), descendant)
        reports = [(1, base, True), (2, trial, False),
                   (3, base, True), (4, trial, False)]
        guard = CanaryGuard(conflict_root, REF, SERVICE)
        self.assertEqual(
            guard.react('conflict-final', base, trial,
                        [(1, 2), (3, 4)], reports),
            ('conflict', None))
        self.assertEqual(promoter.read(REF), descendant)
        # Sticky across a reopen.
        reopened = CanaryGuard(conflict_root, REF, SERVICE)
        self.assertEqual(
            reopened.react('conflict-final', base, trial,
                           [(1, 2), (3, 4)], reports),
            ('conflict', None))
        self.assertEqual(promoter.read(REF), descendant)


if __name__ == '__main__':
    unittest.main(verbosity=2)
