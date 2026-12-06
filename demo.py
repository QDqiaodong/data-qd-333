import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

from promotion import Promoter, Rejected


REF = 'refs/heads/deploy/staging'


def fixture(root):
    def git(*args):
        return subprocess.check_output(['git', '-C', str(root), *args], text=True,
                                       stderr=subprocess.PIPE, timeout=5).strip()

    git('init', '-q', '--initial-branch=fixture')
    git('config', 'user.name', 'Synthetic Demo')
    git('config', 'user.email', 'fixture@example.test')
    git('config', 'commit.gpgsign', 'false')
    git('commit', '--allow-empty', '-qm', 'baseline')
    base = git('rev-parse', 'HEAD')
    git('update-ref', REF, base)
    git('commit', '--allow-empty', '-qm', 'candidate')
    candidate = git('rev-parse', 'HEAD')
    git('switch', '-q', '--detach', base)
    git('commit', '--allow-empty', '-qm', 'alternate')
    return base, candidate, git('rev-parse', 'HEAD')


def exercise(root):
    base, candidate, alternate = fixture(root)
    deploy = Promoter(root)
    assert deploy.promote(REF, base, candidate) == candidate
    failures = []
    for expected, target in ((candidate, alternate), (base, alternate)):
        try:
            deploy.promote(REF, expected, target)
        except Rejected as error:
            failures.append(str(error))
        else:
            raise AssertionError('unsafe update accepted')
    return deploy.read(REF) == candidate, failures


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        applied, failures = exercise(Path(temp))
        assert applied and len(failures) == 2
        print('fast_forward=accepted divergent_commit=rejected stale_baseline=rejected ref=retained')
