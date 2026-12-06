"""Move a local deployment ref only from an expected ancestor commit."""
import re
import subprocess
from pathlib import Path


REF = re.compile(r'refs/heads/deploy/[a-z0-9][a-z0-9-]{0,63}')
SHA = re.compile(r'[0-9a-f]{40}|[0-9a-f]{64}')


class Rejected(ValueError):
    pass


class Promoter:
    def __init__(self, repository):
        self.repository = Path(repository)

    def _git(self, *args):
        return subprocess.run(['git', '-C', str(self.repository), *args], capture_output=True, text=True, timeout=5)

    def read(self, ref):
        if not isinstance(ref, str) or not REF.fullmatch(ref):
            raise ValueError('expected a deployment ref under refs/heads/deploy/')
        result = self._git('show-ref', '--verify', '--hash', ref)
        result.check_returncode()
        return result.stdout.strip()

    def promote(self, ref, expected, target):
        if any(not isinstance(oid, str) or not SHA.fullmatch(oid) for oid in (expected, target)):
            raise ValueError('expected full Git object IDs')
        for oid in (expected, target):
            result = self._git('cat-file', '-t', oid)
            if result.returncode or result.stdout.strip() != 'commit':
                raise Rejected('deployment points must be existing commits')
        if self.read(ref) != expected:
            raise Rejected('deployment ref differs from expected commit')
        lineage = self._git('merge-base', '--is-ancestor', expected, target)
        if lineage.returncode == 1:
            raise Rejected('target does not descend from the deployed commit')
        lineage.check_returncode()
        result = self._git('update-ref', '--no-deref', '-m', 'deployment promotion', ref, target, expected)
        if result.returncode:
            raise Rejected('deployment ref update failed')
        return target
