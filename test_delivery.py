"""Tests for Promoter.offer and the disk-bounded Deployment node store."""
import hashlib
import os
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from promotion import (
    BadDelivery, Deployment, NoSpace, Promoter, Rejected,
)

REF = 'refs/heads/deploy/test'


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def git(root, *args):
    return subprocess.check_output(
        ['git', '-C', str(root), *args], text=True, stderr=subprocess.STDOUT, timeout=30
    ).strip()


def make_repo(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    git(root, 'init', '-q', '--initial-branch=main')
    git(root, 'config', 'user.name', 'Test')
    git(root, 'config', 'user.email', 'test@example.test')
    git(root, 'config', 'commit.gpgsign', 'false')
    git(root, 'commit', '--allow-empty', '-qm', 'baseline')
    base = git(root, 'rev-parse', 'HEAD')
    git(root, 'update-ref', REF, base)
    (root / 'app.txt').write_bytes(b'hello deployment\n' * 10)
    (root / 'nested').mkdir()
    (root / 'nested' / 'data.bin').write_bytes(b'\x00\x01\x02binary')
    os.symlink('app.txt', root / 'link.txt')
    git(root, 'add', '.')
    git(root, 'commit', '-qm', 'files')
    commit = git(root, 'rev-parse', 'HEAD')
    git(root, 'update-ref', REF, commit, base)
    return commit


class FakeOffer:
    def __init__(self, commit, files, payloads=None, replies=None):
        self.commit = commit
        self.files = files
        self.payloads = payloads or {}
        self.replies = replies
        self.calls = []

    def fetch(self, digests):
        requested = list(digests)
        self.calls.append(requested)
        if self.replies is not None:
            yield from self.replies
            return
        for digest in requested:
            yield digest, self.payloads[digest]


def catalog(path, data):
    digest = sha256(data)
    return {path: (len(data), (digest,))}, digest


class OfferTests(unittest.TestCase):
    def test_offer_selects_regular_files_and_stays_fixed_after_ref_moves(self):
        with TemporaryDirectory() as temp:
            repo = Path(temp) / 'repo'
            commit = make_repo(repo)
            promoter = Promoter(repo)

            offer = promoter.offer(REF, ['app.txt', 'nested/data.bin'])
            self.assertEqual(offer.commit, commit)
            app_data = (repo / 'app.txt').read_bytes()
            size, digests = offer.files['app.txt']
            self.assertEqual((size, digests), (len(app_data), (sha256(app_data),)))
            nested = (repo / 'nested' / 'data.bin').read_bytes()
            self.assertEqual(offer.files['nested/data.bin'][1], (sha256(nested),))

            blocks = dict(offer.fetch([digests[0], offer.files['nested/data.bin'][1][0]]))
            self.assertEqual(blocks[digests[0]], app_data)
            self.assertEqual(blocks[offer.files['nested/data.bin'][1][0]], nested)

            git(repo, 'commit', '--allow-empty', '-qm', 'next')
            later = git(repo, 'rev-parse', 'HEAD')
            promoter.promote(REF, commit, later)
            self.assertEqual(offer.commit, commit)
            again = dict(offer.fetch([digests[0]]))
            self.assertEqual(again[digests[0]], app_data)

    def test_offer_rejects_bad_paths_and_non_regular_files(self):
        with TemporaryDirectory() as temp:
            repo = Path(temp) / 'repo'
            make_repo(repo)
            promoter = Promoter(repo)
            for paths in ([], ['a.txt'] * 2, ['/app.txt'], ['../app.txt'],
                          ['missing.txt'], ['nested'], ['link.txt'],
                          [f'f{i}' for i in range(9)]):
                with self.subTest(paths=paths):
                    with self.assertRaises(ValueError):
                        promoter.offer(REF, paths)
            with self.assertRaises(ValueError):
                promoter.offer('refs/heads/other', ['app.txt'])


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.node_root = self.root / 'node'

    def tearDown(self):
        self._temp.cleanup()

    def test_initial_install_read_and_restart(self):
        node = Deployment(self.node_root, 4)
        self.assertIsNone(node.active())
        data = b'version-one-payload' * 4
        files, digest = catalog('f.txt', data)
        offer = FakeOffer('c1', files, {digest: data})
        self.assertEqual(node.install(offer, None), 'c1')
        self.assertEqual(node.active(), 'c1')
        self.assertEqual(offer.calls, [[digest]])
        self.assertEqual(node.read(None, 'f.txt', 5, 10), data[5:15])
        self.assertEqual(node.read(None, 'f.txt', len(data), 10), b'')
        self.assertEqual(node.read(None, 'f.txt', 0, 0), b'')
        self.assertEqual(node.lease('worker'), 'c1')
        self.assertEqual(node.lease('worker'), 'c1')

        reopened = Deployment(self.node_root, 4)
        self.assertEqual(reopened.active(), 'c1')
        self.assertEqual(reopened.read('worker', 'f.txt', 0, 1000), data)
        self.assertEqual(reopened.lease('worker'), 'c1')

    def test_expected_mismatch_rejected_and_no_fetch(self):
        node = Deployment(self.node_root, 4)
        data = b'x'
        files, digest = catalog('f', data)
        offer = FakeOffer('c1', files, {digest: data})
        with self.assertRaises(Rejected):
            node.install(offer, 'wrong')
        self.assertEqual(offer.calls, [])
        self.assertIsNone(node.active())

    def test_no_space_does_not_fetch(self):
        node = Deployment(self.node_root, 1)
        pa, pb = b'a', b'bb'
        da, db = sha256(pa), sha256(pb)
        files = {'a': (len(pa), (da,)), 'b': (len(pb), (db,))}
        offer = FakeOffer('c1', files, {da: pa, db: pb})
        with self.assertRaises(NoSpace):
            node.install(offer, None)
        self.assertEqual(offer.calls, [])

    def test_bad_delivery_variants_preserve_old_version(self):
        old = b'old-version'
        old_files, old_d = catalog('f.txt', old)
        new = b'new-version-payload'
        new_files, new_d = catalog('f.txt', new)
        variants = [
            ('missing', []),
            ('extra', [(sha256(b'other'), b'z' * 5)]),
            ('duplicate', [(new_d, new), (new_d, new)]),
            ('length', [(new_d, new[:3])]),
            ('hash', [(new_d, b'q' * len(new))]),
        ]
        for label, replies in variants:
            with self.subTest(variant=label):
                node = Deployment(self.root / f'bad-{label}', 4)
                node.install(FakeOffer('v1', old_files, {old_d: old}), None)
                node.lease('keep')
                offer = FakeOffer('v2', new_files, {new_d: new}, replies=replies)
                with self.assertRaises(BadDelivery):
                    node.install(offer, 'v1')
                self.assertEqual(node.active(), 'v1')
                self.assertEqual(node.read(None, 'f.txt', 0, 100), old)
                self.assertEqual(node.read('keep', 'f.txt', 0, 100), old)

    def test_same_catalog_reinstall_is_free(self):
        node = Deployment(self.node_root, 4)
        data = b'idempotent'
        files, digest = catalog('f.txt', data)
        node.install(FakeOffer('c1', files, {digest: data}), None)
        again = FakeOffer('c1', files, {digest: data})
        self.assertEqual(node.install(again, 'c1'), 'c1')
        self.assertEqual(again.calls, [])

    def test_before_activate_called_once_and_exception_propagates(self):
        node = Deployment(self.node_root, 4)
        old = b'old'
        old_files, old_d = catalog('f.txt', old)
        node.install(FakeOffer('c1', old_files, {old_d: old}), None)

        new = b'new'
        new_files, new_d = catalog('f.txt', new)
        boom = RuntimeError('pause failed')
        calls = []

        def callback(commit):
            calls.append(commit)
            raise boom

        offer = FakeOffer('c2', new_files, {new_d: new})
        with self.assertRaises(RuntimeError) as ctx:
            node.install(offer, 'c1', before_activate=callback)
        self.assertIs(ctx.exception, boom)
        self.assertEqual(calls, ['c2'])
        self.assertEqual(node.active(), 'c1')
        # Retry without the callback reuses the persisted block.
        retry = FakeOffer('c2', new_files, {new_d: new})
        self.assertEqual(node.install(retry, 'c1'), 'c2')
        self.assertEqual(retry.calls, [])
        self.assertEqual(node.read(None, 'f.txt', 0, 100), new)

    def test_lease_limits_names_and_key_errors(self):
        node = Deployment(self.node_root, 4)
        with self.assertRaises(KeyError):
            node.lease('nope')
        data = b'v'
        files, digest = catalog('f', data)
        node.install(FakeOffer('c1', files, {digest: data}), None)

        valid_names = ['a', 'A1-2', 'x' * 64, '-']
        for name in valid_names:
            self.assertEqual(node.lease(name), 'c1')
        for bad in ['', 'a' * 65, 'has space', 'a/b', 'a_b', 'a.b']:
            with self.subTest(name=bad):
                with self.assertRaises(ValueError):
                    node.lease(bad)
        # Four valid leases above; add four more to reach the cap of eight.
        for i in range(4):
            node.lease(f'l{i}')
        with self.assertRaises(ValueError):
            node.lease('too-many')
        node.release('a')
        node.release('a')  # idempotent
        with self.assertRaises(KeyError):
            node.read('a', 'f', 0, 10)
        with self.assertRaises(KeyError):
            node.read('ghost', 'f', 0, 10)
        with self.assertRaises(KeyError):
            node.read(None, 'missing', 0, 10)
        with self.assertRaises(ValueError):
            node.read(None, 'f', -1, 10)
        with self.assertRaises(ValueError):
            node.read(None, 'f', 0, 4 * 1024 * 1024 + 1)
        with self.assertRaises(ValueError):
            Deployment(self.root / 'bad', 0)
        with self.assertRaises(ValueError):
            Deployment(self.root / 'bad', 641)

    def test_quota_gc_allows_rollover_after_lease_release(self):
        node = Deployment(self.node_root, 3)
        digests, payloads, catalogs = [], {}, {}
        for i in range(4):
            data = f'payload-{i}'.encode() * (i + 1)
            digest = sha256(data)
            digests.append(digest)
            payloads[digest] = data
            catalogs[f'v{i}'] = {'f': (len(data), (digest,))}

        def install(version, expected):
            offer = FakeOffer(f'v{version}', catalogs[f'v{version}'], payloads)
            node.install(offer, expected)
            return offer

        install(0, None)
        node.lease('pin0')  # pins d0
        self.assertEqual(install(1, 'v0').calls, [[digests[1]]])
        node.lease('pin1')  # pins d1 (v1 is active now)
        self.assertEqual(install(2, 'v1').calls, [[digests[2]]])
        # Live distinct blocks: active v2 (d2) + leases pin0 (d0), pin1 (d1)
        # = {d0,d1,d2}; candidate v3 adds d3 -> 4 > quota 3.
        with self.assertRaises(NoSpace):
            install(3, 'v2')
        self.assertEqual(node.read('pin0', 'f', 0, 1000), payloads[digests[0]])
        self.assertEqual(node.read('pin1', 'f', 0, 1000), payloads[digests[1]])
        # Releasing pin0 reclaims d0 from the admission set; retry succeeds
        # and fetches only d3 (GC removes the now-unneeded d0).
        node.release('pin0')
        self.assertEqual(install(3, 'v2').calls, [[digests[3]]])
        self.assertEqual(node.active(), 'v3')
        self.assertEqual(node.read(None, 'f', 0, 1000), payloads[digests[3]])
        self.assertEqual(node.read('pin1', 'f', 0, 1000), payloads[digests[1]])
        node.release('pin1')


if __name__ == '__main__':
    unittest.main(verbosity=2)
