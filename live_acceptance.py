"""Standalone end-to-end acceptance for :class:`promotion.LiveSwitch`.

Runs the migration narrative from the task statement twice in disposable
Git repositories with real loopback TCP clients and two ``serve_worker``
process generations over private Unix sockets:

1. alpha/beta each accumulate one frame on the old worker;
2. alpha's second frame pauses in the old worker and both links hold a
   half frame;
3. the real deployment ref is promoted with ``Promoter.promote`` and
   ``LiveSwitch.switch`` runs while the in-flight frame is released;
4. the new worker resumes alpha at its two-frame state and rejects beta;
5. the half frames are completed and followed by a full frame; echoes keep
   sequence continuity on the correct generation;
6. a new gamma session is served by the new worker from sequence one;
7. every request appears exactly once in the worker logs;
8. a second run flips beta's resume decision to accepted and verifies beta
   moves to the new worker too.

Run with:

    python3 -B live_acceptance.py
"""
import tempfile
from pathlib import Path

from test_live_switch import run_acceptance


def main():
    for accept_beta, label in ((False, 'beta_rejected'), (True, 'beta_accepted')):
        with tempfile.TemporaryDirectory(prefix='lsw-accept-cli-') as temp:
            obs = run_acceptance(Path(temp), accept_beta)
            mapping = obs['mapping']
            alpha = [line.decode('ascii') for line in obs['alpha_lines']]
            beta = [line.decode('ascii') for line in obs['beta_lines']]
            gamma = obs['gamma_first'].decode('ascii')
            request_count = len(obs['old_requests']) + len(obs['new_requests'])
            resume_new = {
                (r['name'], r['state']): r['accepted']
                for r in obs['new_resumes']
            }
        print(
            f'{label}: mapping={mapping} alpha={alpha} beta={beta} '
            f'gamma={gamma} requests_executed_once={request_count} '
            f'new_resume={resume_new}',
            flush=True,
        )
    print('LIVE_SWITCH_ACCEPTANCE_OK')


if __name__ == '__main__':
    main()
