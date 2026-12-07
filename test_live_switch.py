"""Tests for :class:`promotion.LiveSwitch` and :func:`promotion.serve_worker`.

The end-to-end acceptance drives two real worker *processes* through
``serve_worker`` (the old generation at the constructor endpoint and the
promoted generation at the ``switch`` endpoint), a real Git ref promoted with
the original :class:`Promoter`, and loopback TCP clients that reproduce the
task's migration narrative:

* alpha and beta each send one frame and accumulate per-session state;
* alpha's second frame is paused inside the old worker while both connections
  hold one unfinished half frame;
* the real ref is promoted and ``switch`` runs while the in-flight frame is
  released; the new worker resumes alpha only at its two-frame state and
  rejects beta;
* after ``switch`` returns the half frames are completed and each is followed
  by a full frame; echoes keep sequence continuity on the correct generation;
* a new gamma connection is served by the new worker from sequence one;
* every request is executed exactly once across the worker logs;
* a second variant flips beta's resume decision to accepted and verifies beta
  also moves to the new worker with continuous sequencing.
"""
import contextlib
import json
import os
import socket
import subprocess
import sys
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from promotion import (
    LIVE_MAX_CONNECTIONS, LIVE_MAX_FRAME, LiveSwitch, Promoter, Rejected,
    serve_worker,
)

PROJECT_DIR = Path(__file__).resolve().parent
REF = 'refs/heads/deploy/live'


def git(root, *args, check=True):
    proc = subprocess.run(
        ['git', '-C', str(root), *args], capture_output=True, text=True, timeout=30,
    )
    if check and proc.returncode != 0:
        raise AssertionError(f'git {" ".join(args)} failed: {proc.stderr}')
    return proc.stdout.strip()


def setup_repo(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    repo = root / 'repo'
    repo.mkdir()
    git(repo, 'init', '-q', '--initial-branch=main')
    git(repo, 'config', 'user.name', 'Live Switch Tests')
    git(repo, 'config', 'user.email', 'live@example.test')
    git(repo, 'config', 'commit.gpgsign', 'false')
    git(repo, 'commit', '--allow-empty', '-qm', 'baseline')
    base = git(repo, 'rev-parse', 'HEAD')
    git(repo, 'update-ref', REF, base)
    git(repo, 'commit', '--allow-empty', '-qm', 'new-generation')
    new = git(repo, 'rev-parse', 'HEAD')
    return repo, base, new


def wait_file(path: Path, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if path.exists():
            return True
        time.sleep(0.02)
    raise AssertionError(f'waiting for file {path} timed out')


def wait_unix_socket(path, timeout=30.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                probe.connect(str(path))
                return True
            except OSError:
                time.sleep(0.02)
            finally:
                with contextlib.suppress(OSError):
                    probe.close()
        else:
            time.sleep(0.02)
    raise AssertionError(f'Unix socket endpoint {path} never became ready')


def make_tcp_listener():
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(('127.0.0.1', 0))
    listener.listen(128)
    return listener


class LineClient:
    """Tiny newline-framed loopback client with a read buffer."""

    def __init__(self, port, timeout=20.0):
        self.sock = socket.create_connection(('127.0.0.1', port), timeout=timeout)
        self.sock.settimeout(timeout)
        self._buf = b''

    def send_line(self, data):
        if isinstance(data, str):
            data = data.encode('ascii')
        self.sock.sendall(data + b'\n')

    def send_raw(self, data):
        if isinstance(data, str):
            data = data.encode('ascii')
        self.sock.sendall(data)

    def read_line(self):
        while b'\n' not in self._buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError(f'connection closed; buffered={self._buf!r}')
            self._buf += chunk
        line, self._buf = self._buf.split(b'\n', 1)
        return line

    def close(self):
        with contextlib.suppress(OSError):
            self.sock.close()


LIVE_WORKER_DRIVER = r'''
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, os.environ["LS_PROJECT"])
from promotion import serve_worker

endpoint = sys.argv[1]
control = Path(sys.argv[2])
role = sys.argv[3]
accept_beta = os.environ.get("LS_ACCEPT_BETA") == "1"

request_log = open(control / (role + "-requests.log"), "ab", buffering=0)
resume_log = open(control / (role + "-resume.log"), "ab", buffering=0)
alpha_started = control / "alpha-started"
alpha_release = control / "alpha-release"


def append_record(handle, payload):
    handle.write((json.dumps(payload, sort_keys=True) + "\n").encode("utf-8"))


def handle(name, state, frame):
    count = int(state.decode("ascii") or "0") + 1
    if role == "old" and name == "alpha" and count == 2:
        alpha_started.write_text("started")
        # The acceptance releases this gate only after switch has started.
        for _ in range(60000):
            if alpha_release.exists():
                break
            time.sleep(0.02)
    append_record(request_log, {
        "role": role, "name": name, "n": count,
        "frame": frame.decode("utf-8", "replace"),
    })
    new_state = str(count).encode("ascii")
    response = f"{name}#{count}:".encode("ascii") + frame
    return new_state, response


def resume(name, state):
    carried = state.decode("ascii", "replace")
    if role == "new":
        accepted = (
            (name == "alpha" and carried == "2")
            or (name == "beta" and carried == "1" and accept_beta)
        )
    else:
        accepted = False
    append_record(resume_log, {
        "role": role, "name": name, "state": carried, "accepted": bool(accepted),
    })
    return accepted


serve_worker(endpoint, handle, resume)
'''


def read_jsonl(path: Path):
    if not path.exists():
        return []
    records = []
    for line in path.read_text(encoding='utf-8').splitlines():
        if line.strip():
            records.append(json.loads(line))
    return records


def run_acceptance(root: Path, accept_beta: bool):
    """Execute the full task narrative in ``root``; return observations."""
    repo, base, new_commit = setup_repo(root)
    control = root / 'control'
    drivers = root / 'drivers'
    control.mkdir(parents=True, exist_ok=True)
    drivers.mkdir(parents=True, exist_ok=True)
    driver_path = drivers / 'live_worker_driver.py'
    driver_path.write_text(LIVE_WORKER_DRIVER, encoding='utf-8')

    old_sock = root / 'old.sock'
    new_sock = root / 'new.sock'
    old_out = open(control / 'old-worker.out', 'wb')
    new_out = open(control / 'new-worker.out', 'wb')
    env = {**os.environ, 'LS_PROJECT': str(PROJECT_DIR),
           'LS_ACCEPT_BETA': '1' if accept_beta else '0'}

    old_proc = subprocess.Popen(
        [sys.executable, '-B', str(driver_path), str(old_sock), str(control), 'old'],
        stdin=subprocess.DEVNULL, stdout=old_out, stderr=subprocess.STDOUT, env=env,
    )
    new_proc = None
    listener = None
    live = None
    serve_thread = None
    clients = []
    observations = {}
    switch_box = {}

    def stop_processes():
        for proc in (new_proc, old_proc):
            if proc is None or proc.poll() is not None:
                continue
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        for handle in (old_out, new_out):
            with contextlib.suppress(OSError):
                handle.close()

    try:
        wait_unix_socket(old_sock)

        listener = make_tcp_listener()
        port = listener.getsockname()[1]
        live = LiveSwitch(repo, REF, listener, str(old_sock))
        serve_thread = threading.Thread(target=live.serve, name='live-serve', daemon=True)
        serve_thread.start()
        time.sleep(0.2)

        alpha = LineClient(port)
        beta = LineClient(port)
        clients.extend([alpha, beta])

        # First frame per session: the old generation accumulates state.
        alpha.send_line('alpha')
        beta.send_line('beta')
        alpha.send_line(b'alpha-one')
        beta.send_line(b'beta-one')
        observations['alpha_first'] = alpha.read_line()
        observations['beta_first'] = beta.read_line()
        assert observations['alpha_first'] == b'alpha#1:alpha-one'
        assert observations['beta_first'] == b'beta#1:beta-one'

        # Alpha's second complete frame pauses inside the old worker.
        alpha.send_line(b'alpha-two')
        wait_file(control / 'alpha-started', timeout=30)

        # Each connection leaves exactly one unfinished half frame.  The
        # splits are arbitrary byte prefixes of the frames completed later.
        alpha.send_raw(b'alpha-th')          # of b'alpha-three'
        beta.send_raw(b'beta-tw')             # of b'beta-two'
        time.sleep(0.2)

        # The original publish entry moves the real ref; then switch starts.
        promoter = Promoter(repo)
        promoter.promote(REF, base, new_commit)

        new_proc = subprocess.Popen(
            [sys.executable, '-B', str(driver_path), str(new_sock), str(control), 'new'],
            stdin=subprocess.DEVNULL, stdout=new_out, stderr=subprocess.STDOUT, env=env,
        )
        wait_unix_socket(new_sock)

        def do_switch():
            try:
                switch_box['mapping'] = live.switch(new_commit, str(new_sock))
            except BaseException as exc:  # surfaced by the test
                switch_box['error'] = exc

        switch_thread = threading.Thread(target=do_switch, name='live-switch', daemon=True)
        switch_thread.start()
        # Let switch reach alpha's in-flight quiesce wait, then release it.
        time.sleep(0.5)
        (control / 'alpha-release').write_text('release')
        switch_thread.join(40)
        if switch_thread.is_alive():
            raise AssertionError('LiveSwitch.switch did not return after gate release')
        if 'error' in switch_box:
            raise switch_box['error']
        observations['mapping'] = switch_box['mapping']

        # Only now complete the two half frames, each immediately followed by
        # one complete frame on the same TCP connection.
        alpha.send_raw(b'ree\n')
        alpha.send_line(b'alpha-four')
        beta.send_raw(b'o\n')
        beta.send_line(b'beta-three')

        observations['alpha_lines'] = [alpha.read_line() for _ in range(3)]
        observations['beta_lines'] = [beta.read_line() for _ in range(2)]

        # A brand-new session after the switch is served by the target worker.
        gamma = LineClient(port)
        clients.append(gamma)
        gamma.send_line('gamma')
        gamma.send_line(b'gamma-one')
        observations['gamma_first'] = gamma.read_line()

        time.sleep(0.3)  # let worker log writes settle
        observations['worker_polls'] = [old_proc.poll(),
                                        new_proc.poll() if new_proc else None]
        observations['old_requests'] = read_jsonl(control / 'old-requests.log')
        observations['new_requests'] = read_jsonl(control / 'new-requests.log')
        observations['old_resumes'] = read_jsonl(control / 'old-resume.log')
        observations['new_resumes'] = read_jsonl(control / 'new-resume.log')
        observations['control'] = control
        return observations
    finally:
        for client in clients:
            client.close()
        if live is not None:
            live.close()
        if serve_thread is not None:
            serve_thread.join(timeout=5)
        if listener is not None:
            with contextlib.suppress(OSError):
                listener.close()
        # Release a held gate so terminated workers do not linger in the poll.
        with contextlib.suppress(OSError):
            (control / 'alpha-release').write_text('release')
        stop_processes()


class LiveSwitchAcceptanceTests(unittest.TestCase):
    def test_narrative_rejects_beta_and_moves_alpha(self):
        with TemporaryDirectory(prefix='lsw-accept-') as temp:
            obs = run_acceptance(Path(temp), accept_beta=False)

        self.assertEqual(obs['mapping'], {'alpha': 'moved', 'beta': 'retained'})
        self.assertEqual(obs['alpha_lines'], [
            b'alpha#2:alpha-two',       # completed on the old worker in switch
            b'alpha#3:alpha-three',     # half + remainder reassembled, new worker
            b'alpha#4:alpha-four',      # following full frame, new worker
        ])
        self.assertEqual(obs['beta_lines'], [
            b'beta#2:beta-two',         # half completed on the retained old worker
            b'beta#3:beta-three',
        ])
        self.assertEqual(obs['gamma_first'], b'gamma#1:gamma-one')
        # Both generations stayed alive until the scenario finished.
        self.assertEqual(obs['worker_polls'], [None, None])

        old_req = {(r['name'], r['n']): r for r in obs['old_requests']}
        new_req = {(r['name'], r['n']): r for r in obs['new_requests']}
        # Every request executed exactly once overall, with the right frames.
        all_requests = obs['old_requests'] + obs['new_requests']
        self.assertEqual(len(all_requests), 8)
        self.assertEqual(len({(r['name'], r['n']) for r in all_requests}), 8)
        self.assertEqual(
            sorted((r['name'], r['n'], r['frame']) for r in all_requests),
            sorted([
                ('alpha', 1, 'alpha-one'), ('alpha', 2, 'alpha-two'),
                ('alpha', 3, 'alpha-three'), ('alpha', 4, 'alpha-four'),
                ('beta', 1, 'beta-one'), ('beta', 2, 'beta-two'),
                ('beta', 3, 'beta-three'), ('gamma', 1, 'gamma-one'),
            ]),
        )
        # Generation attribution of the migrated/continuing requests.
        self.assertIn(('alpha', 2), old_req)
        self.assertEqual(old_req[('alpha', 2)]['frame'], 'alpha-two')
        self.assertIn(('alpha', 3), new_req)
        self.assertIn(('alpha', 4), new_req)
        self.assertIn(('beta', 2), old_req)
        self.assertIn(('beta', 3), old_req)
        self.assertIn(('gamma', 1), new_req)

        # The new worker probed resume with the post-last-processed states.
        new_resume = {(r['name'], r['state']): r['accepted']
                      for r in obs['new_resumes']}
        self.assertEqual(new_resume, {('alpha', '2'): True, ('beta', '1'): False})
        # The old generation is never asked to resume (it owns its sessions).
        self.assertEqual(obs['old_resumes'], [])

    def test_second_variant_accepts_beta_too(self):
        with TemporaryDirectory(prefix='lsw-accept-beta-') as temp:
            obs = run_acceptance(Path(temp), accept_beta=True)

        self.assertEqual(obs['mapping'], {'alpha': 'moved', 'beta': 'moved'})
        # Same wire-visible continuity; beta's later frames now run on new.
        self.assertEqual(obs['alpha_lines'], [
            b'alpha#2:alpha-two',
            b'alpha#3:alpha-three',
            b'alpha#4:alpha-four',
        ])
        self.assertEqual(obs['beta_lines'], [
            b'beta#2:beta-two',
            b'beta#3:beta-three',
        ])
        self.assertEqual(obs['gamma_first'], b'gamma#1:gamma-one')
        self.assertEqual(obs['worker_polls'], [None, None])

        all_requests = obs['old_requests'] + obs['new_requests']
        self.assertEqual(len(all_requests), 8)
        self.assertEqual(len({(r['name'], r['n']) for r in all_requests}), 8)
        old_keys = {(r['name'], r['n']) for r in obs['old_requests']}
        new_keys = {(r['name'], r['n']) for r in obs['new_requests']}
        self.assertEqual(old_keys, {
            ('alpha', 1), ('alpha', 2), ('beta', 1),
        })
        self.assertEqual(new_keys, {
            ('alpha', 3), ('alpha', 4), ('beta', 2), ('beta', 3),
            ('gamma', 1),
        })
        new_resume = {(r['name'], r['state']): r['accepted']
                      for r in obs['new_resumes']}
        self.assertEqual(new_resume, {('alpha', '2'): True, ('beta', '1'): True})


class InProcessLiveTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory(prefix='lsw-unit-')
        self.root = Path(self._temp.name)
        self.repo, self.base, self.new_commit = setup_repo(self.root)
        self._worker_threads = []
        self._worker_sockets = []
        self._listeners = []
        self._lives = []
        self._clients = []

    def tearDown(self):
        for client in self._clients:
            client.close()
        for live in self._lives:
            with contextlib.suppress(Exception):
                live.close()
        for listener in self._listeners:
            with contextlib.suppress(OSError):
                listener.close()
        # Worker threads are daemons; sockets are closed by serve_worker's
        # process-independent loop only when the test process exits, so
        # unlink the paths with the temp directory.
        self._temp.cleanup()

    def start_worker(self, handle, resume=None, name='worker.sock'):
        if resume is None:
            resume = lambda n, s: False  # noqa: E731
        path = str(self.root / name)
        thread = threading.Thread(
            target=serve_worker, args=(path, handle, resume), daemon=True,
        )
        thread.start()
        self._worker_threads.append(thread)
        wait_unix_socket(path)
        return path

    def start_switch(self, endpoint):
        listener = make_tcp_listener()
        self._listeners.append(listener)
        live = LiveSwitch(self.repo, REF, listener, endpoint)
        self._lives.append(live)
        thread = threading.Thread(target=live.serve, daemon=True)
        thread.start()
        time.sleep(0.15)
        return live, listener.getsockname()[1]

    def client(self, port):
        client = LineClient(port, timeout=10)
        self._clients.append(client)
        return client

    def echo_handle(self, prefix=b''):
        def handle(name, state, frame):
            count = int(state or b'0') + 1
            return str(count).encode(), prefix + f'{name}#{count}:'.encode() + frame
        return handle

    def test_pipelined_frames_keep_order_and_per_session_state(self):
        endpoint = self.start_worker(self.echo_handle())
        _live, port = self.start_switch(endpoint)
        a = self.client(port)
        b = self.client(port)
        a.send_line('alpha')
        b.send_line('beta')
        a.send_line(b'f1')
        a.send_line(b'f2')
        a.send_line(b'f3')
        b.send_line(b'g1')
        self.assertEqual([a.read_line() for _ in range(3)], [
            b'alpha#1:f1', b'alpha#2:f2', b'alpha#3:f3'])
        self.assertEqual(b.read_line(), b'beta#1:g1')
        # A second batch continues the accumulated state.
        a.send_line(b'f4')
        self.assertEqual(a.read_line(), b'alpha#4:f4')

    def test_switch_commit_mismatch_raises_rejected_and_changes_nothing(self):
        old_endpoint = self.start_worker(self.echo_handle(b'old-'))
        new_endpoint = self.start_worker(
            self.echo_handle(b'new-'), resume=lambda n, s: True, name='new.sock')
        live, port = self.start_switch(old_endpoint)
        client = self.client(port)
        client.send_line('sess')
        client.send_line(b'one')
        self.assertEqual(client.read_line(), b'old-sess#1:one')

        Promoter(self.repo).promote(REF, self.base, self.new_commit)
        wrong = 'a' * 40
        with self.assertRaises(Rejected):
            live.switch(wrong, new_endpoint)
        # Routing was not moved: another request still hits the old worker.
        client.send_line(b'two')
        self.assertEqual(client.read_line(), b'old-sess#2:two')

        mapping = live.switch(self.new_commit, new_endpoint)
        self.assertEqual(mapping, {'sess': 'moved'})
        client.send_line(b'three')
        self.assertEqual(client.read_line(), b'new-sess#3:three')

    def test_switch_single_flight(self):
        entered = threading.Event()
        release = threading.Event()

        def blocking_resume(name, state):
            entered.set()
            release.wait(10)
            return True

        old_endpoint = self.start_worker(self.echo_handle())
        # The target worker's resume blocks inside the first switch.
        target = self.start_worker(self.echo_handle(), resume=blocking_resume,
                                   name='target.sock')
        live, port = self.start_switch(old_endpoint)
        client = self.client(port)
        client.send_line('s')
        client.send_line(b'x')
        self.assertEqual(client.read_line(), b's#1:x')

        Promoter(self.repo).promote(REF, self.base, self.new_commit)
        box = {}

        def first():
            try:
                box['first'] = live.switch(self.new_commit, target)
            except BaseException as exc:
                box['first_error'] = exc

        t1 = threading.Thread(target=first, daemon=True)
        t1.start()
        self.assertTrue(entered.wait(10))
        with self.assertRaises(RuntimeError):
            live.switch(self.new_commit, target)
        release.set()
        t1.join(10)
        self.assertFalse(t1.is_alive())
        self.assertNotIn('first_error', box)
        self.assertEqual(box['first'], {'s': 'moved'})

    def test_other_session_keeps_traffic_while_one_session_switches(self):
        alpha_entered = threading.Event()
        alpha_gate = threading.Event()

        def old_handle(name, state, frame):
            count = int(state or b'0') + 1
            if name == 'alpha' and count == 2:
                alpha_entered.set()
                alpha_gate.wait(10)
            return str(count).encode(), f'{name}#{count}:'.encode() + frame

        def target_resume(name, state):
            return name == 'alpha' and state == b'2'

        old_endpoint = self.start_worker(old_handle)
        target_endpoint = self.start_worker(
            self.echo_handle(), resume=target_resume, name='target.sock')
        live, port = self.start_switch(old_endpoint)
        alpha = self.client(port)
        beta = self.client(port)
        alpha.send_line('alpha')
        beta.send_line('beta')
        alpha.send_line(b'a1')
        beta.send_line(b'b1')
        self.assertEqual(alpha.read_line(), b'alpha#1:a1')
        self.assertEqual(beta.read_line(), b'beta#1:b1')

        # Alpha's second request is paused in the old worker.
        alpha.send_line(b'a2')
        self.assertTrue(alpha_entered.wait(10))

        Promoter(self.repo).promote(REF, self.base, self.new_commit)
        box = {}
        sw = threading.Thread(
            target=lambda: box.update(mapping=live.switch(self.new_commit, target_endpoint)),
            daemon=True,
        )
        sw.start()
        # Sorted snapshot migrates alpha first; switch blocks on alpha's
        # in-flight turn until the gate is released.
        time.sleep(0.5)

        # Beta (not yet migrated) keeps exchanging on the old worker while
        # alpha's switch is still outstanding.
        beta.send_line(b'b2')
        self.assertEqual(beta.read_line(), b'beta#2:b2')

        alpha_gate.set()
        sw.join(15)
        self.assertFalse(sw.is_alive())
        self.assertEqual(box['mapping'], {'alpha': 'moved', 'beta': 'retained'})

        # After the decision beta still works on the retained old tunnel and
        # alpha continues on the target with the post-two-frame state.  The
        # raw prefix and the line sent afterwards reassemble into one frame.
        beta.send_line(b'b3')
        self.assertEqual(beta.read_line(), b'beta#3:b3')
        alpha.send_raw(b'a3-part')
        alpha.send_line(b'-done')
        # The #2 response (in-flight frame released during switch) is queued
        # first, then the reassembled third frame's response from the target.
        self.assertEqual(alpha.read_line(), b'alpha#2:a2')
        self.assertEqual(alpha.read_line(), b'alpha#3:a3-part-done')

    def test_name_grammar_duplicates_and_frame_limit(self):
        endpoint = self.start_worker(self.echo_handle())
        _live, port = self.start_switch(endpoint)

        def raw_client():
            sock = socket.create_connection(('127.0.0.1', port), timeout=5)
            sock.settimeout(5)
            return sock

        # Invalid first lines close the connection.
        for bad in (b'has space\n', b'under_score\n', b'no.dot\n', b'\n',
                    b'x' * 65 + b'\n'):
            sock = raw_client()
            try:
                sock.sendall(bad)
                self.assertEqual(sock.recv(16), b'', f'expected close for {bad[:10]!r}')
            finally:
                sock.close()

        # A valid 64-char name is accepted.
        long_name = 'n' * 64
        good = self.client(port)
        good.send_line(long_name)
        good.send_line(b'ok')
        self.assertEqual(good.read_line(), f'{long_name}#1:ok'.encode())

        # Duplicate current name: the second connection is closed.
        first = self.client(port)
        second = socket.create_connection(('127.0.0.1', port), timeout=5)
        second.settimeout(5)
        first.send_line('dup')
        first.send_line(b'a')
        self.assertEqual(first.read_line(), b'dup#1:a')
        second.sendall(b'dup\n')
        self.assertEqual(second.recv(16), b'')
        second.close()

        # A frame longer than 4096 bytes is rejected and closes the session.
        big = self.client(port)
        big.send_line('big')
        big.send_line(b'z' * (LIVE_MAX_FRAME + 1))
        with self.assertRaises((EOFError, socket.timeout, ConnectionError)):
            big.read_line()

    def test_max_frame_and_response_boundaries(self):
        # Raw echo so a 4096-byte request yields a conforming 4096 response.
        endpoint = self.start_worker(lambda name, state, frame: (b'1', frame))
        _live, port = self.start_switch(endpoint)
        exact = self.client(port)
        exact.send_line('exact')
        payload = b'q' * LIVE_MAX_FRAME
        exact.send_line(payload)
        self.assertEqual(exact.read_line(), payload)

        over = self.client(port)
        over.send_line('over')
        over.send_line(b'z' * (LIVE_MAX_FRAME + 1))
        with self.assertRaises((EOFError, socket.timeout, ConnectionError)):
            over.read_line()

    def test_connection_cap_is_32(self):
        endpoint = self.start_worker(self.echo_handle())
        _live, port = self.start_switch(endpoint)
        held = []
        try:
            for i in range(LIVE_MAX_CONNECTIONS):
                client = LineClient(port, timeout=10)
                self._clients.append(client)
                held.append(client)
                client.send_line(f'session-{i}')
                client.send_line(b'ping')
            for i, client in enumerate(held):
                self.assertEqual(client.read_line(), f'session-{i}#1:ping'.encode())

            overflow = socket.create_connection(('127.0.0.1', port), timeout=5)
            overflow.settimeout(5)
            try:
                self.assertEqual(overflow.recv(1), b'')
            finally:
                overflow.close()
        finally:
            for client in held:
                client.close()

    def test_close_closes_managed_connection_and_serve_returns(self):
        endpoint = self.start_worker(self.echo_handle())
        listener = make_tcp_listener()
        self._listeners.append(listener)
        live = LiveSwitch(self.repo, REF, listener, endpoint)
        self._lives.append(live)
        serve_thread = threading.Thread(target=live.serve, daemon=True)
        serve_thread.start()
        time.sleep(0.15)
        client = self.client(listener.getsockname()[1])
        client.send_line('bye')
        client.send_line(b'x')
        self.assertEqual(client.read_line(), b'bye#1:x')
        live.close()
        serve_thread.join(timeout=5)
        self.assertFalse(serve_thread.is_alive())
        self.assertEqual(client.sock.recv(1), b'')

    def test_constructor_and_switch_input_validation(self):
        bad_ref_listener = make_tcp_listener()
        self._listeners.append(bad_ref_listener)
        with self.assertRaises(ValueError):
            LiveSwitch(self.repo, 'refs/heads/other', bad_ref_listener, '/tmp/x.sock')
        bad_type_listener = make_tcp_listener()
        self._listeners.append(bad_type_listener)
        with self.assertRaises(ValueError):
            LiveSwitch(self.repo, REF, object(), '/tmp/x.sock')
        listener = make_tcp_listener()
        self._listeners.append(listener)
        live = LiveSwitch(self.repo, REF, listener, '/nonexistent/dir/worker.sock')
        self._lives.append(live)
        with self.assertRaises(ValueError):
            live.switch('not-a-sha', '/tmp/x.sock')
        with self.assertRaises(ValueError):
            live.switch(self.new_commit, '')


if __name__ == '__main__':
    unittest.main(verbosity=2)
