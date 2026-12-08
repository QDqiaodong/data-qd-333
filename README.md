# Git deployment ref promotion

`Promoter.promote` checks that the currently deployed commit matches the expected full object ID and that the candidate is its descendant. It then uses Git compare-and-swap to move the actual deployment ref. Divergent commits, stale expectations and non-commit objects are rejected. Local repository hooks and Git errors remain subject to the local Git installation.

Use a trusted complete repository whose `refs/heads/deploy/` refs are direct refs reserved for automation and are never checked out. The service only moves a Git ref. Deployment reconciliation is the caller’s responsibility. Initial deployment refs are created by the caller. Requires Git 2.28 or later.

## Run locally

Python 3.9+ with the standard library. The demo constructs a disposable repository and synthetic commits without contacting a remote.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
fast_forward=accepted divergent_commit=rejected stale_baseline=rejected ref=retained
```

## Recoverable compatible release waves (`Rollout`)

`Rollout(repository)` plans and applies coordinated upgrades of up to eight
deployment short names whose real refs are `refs/heads/deploy/<name>`.

A *ladder* maps a short name to 2–4 distinct full commit ids in oldest-first
fast-forward lineage.  `rules` maps ordered name pairs (for example
`('api', 'worker')`) to the set of allowed `(index_in_first_ladder,
index_in_second_ladder)` version pairs; an unlisted name pair is
unrestricted.  `width` is 1–3: each wave moves at most `width` names, each by
exactly one ladder step, and every rule must hold for the current combination
and after every wave.

```python
from promotion import Rollout

rollout = Rollout(repo)
plan = rollout.plan(
    {'api': (api0, api1, api2), 'worker': (w0, w1, w2, w3)},
    {('api', 'worker'): {(0, 0), (1, 0), (0, 1), (0, 2), (1, 2), (2, 3)}},
    2,
)
# (('worker',), ('api', 'worker'), ('api', 'worker'))
```

`plan` reads the real refs, returns the minimum-wave schedule as nested
tuples with wave names sorted, returns `()` when the safe target combination
is already deployed, and `None` when no legal schedule exists.  Malformed
arguments raise `ValueError`; a real ref whose commit is not one of its
ladder entries raises `Rejected`.

`advance(ladders, rules, width, wave, approve=None)` submits one wave and
returns one of:

- `'applied'` — the wave was written through one `git update-ref --stdin`
  reference transaction (all participating refs carry CAS old values);
- `'unsafe'` — the current or next combination violates a rule (no approval);
- `'stranded'` — the next combination is compatible but cannot reach every
  ladder top under the width/rules (no approval);
- `'declined'` — `approve(wave)` returned false;
- `'stale'` — a participating ref changed while approval was running; no ref
  is written.

An approval exception propagates unchanged.  `advance` calls for one repository
are serialised by an advisory lock inside `<git-dir>/rollout/`; other
processes may still write during idle time or the approval window through the
original `Promoter.promote` (they must keep the combination compatible).

`snapshot(names)` returns `{short_name: commit}` straight from the real refs
without taking the advance lock, so independent processes can read while a
wave transaction or its `reference-transaction` (`committed` phase) hook is
running or paused.  A reader crossing a switch only ever sees a complete old
or new wave; when the `committed` hook starts, every ref already carries the
complete new wave.  A durable `journal.json` records each wave's old/new
combination before its transaction: a publisher killed at any point leaves
`snapshot` readable, and the next `advance` first converges the unfinished
wave forward to the recorded combination (never rolling a visible new wave
back) before judging the new wave.

Run the Rollout tests with the rest of the regression suite:

```sh
python3 -B -m unittest -v
```

## Release preflight checks and Git admission (`Preflight`)

`Preflight(repository, checks, slots)` shares one trusted local repository
across processes and gates real deployment refs on local checks.  `checks`
maps 1–8 short names (1–64 ASCII letters, digits or hyphens) to absolute
paths of caller-authorised executable files outside the repository; `slots`
is an integer in 1–4 and bounds the number of checks running at once across
every process.  The configuration is fixed for a reopened state directory.

```python
from promotion import Preflight

pf = Preflight(repo, {'build-check': '/opt/release/check.sh'}, slots=1)
result = pf.start(candidate_commit, 'build-check', started=on_started)
# 'running' on first admission or replay of a live identity;
# 'passed' / 'failed' on replay of a finished identity;
# 'busy' when every slot is occupied (the new identity is not registered).
```

Each check is launched directly with no shell and no caller-supplied
arguments, with its working directory set to the executable's directory and
the environment variables `RELEASE_REPO` (the repository's absolute path) and
`RELEASE_COMMIT` (the candidate's full commit id).  Exit code 0 passes; any
other exit or a failure to start is a failure.  The candidate must be an
existing full commit in the repository; malformed input, an unknown check
name or admitting more than 64 distinct `(commit, check)` identities raises
`ValueError`.

State lives durably in `<git-dir>/preflight/` (`state.json` plus an `flock`
serialised lock and per-identity launch/log files).  A detached reaper process
is the check's parent, collects its real exit status and atomically records
`passed`/`failed`; slots are counted from unfinished records and are reclaimed
as soon as a check exits, so a slot is never reassigned while its check is
still running.  The optional `started(target, check)` callback is invoked once
by the first starter after the check is confirmed launched and before
`start` returns; an exception from the callback propagates unchanged.  If the
calling process is killed (even inside the callback or its process group), the
check and reaper keep running and leave their real result; other processes
can immediately query `status` and request slots, and reopening the same
repository never starts an identity twice.

`status(target, check)` returns `'running'`, `'passed'`, `'failed'` or
`'missing'` (results survive process restarts).  `publish(ref, expected,
target, check)` returns `'missing'`, `'running'` or `'failed'` without
moving the ref unless the identity has passed; on a pass it delegates to the
unchanged `Promoter.promote` lineage and compare-and-swap rules and returns
`'applied'`, propagating `Rejected` (and the original input `ValueError`
cases) exactly as `Promoter.promote` does.  One passed result can therefore be
published independently to several `refs/heads/deploy/...` branches, each
judged against its own current active commit.  The original `Promoter`,
`Rollout` and delivery entries are unchanged and remain the sanctioned writers
for their existing flows.

Run the Preflight regression tests (including the killed-dispatcher
multi-process acceptance scenario) with:

```sh
python3 -B -m unittest test_preflight -v
```

## Offline file delivery and disk-bounded nodes

`Promoter.offer(ref, paths)` captures a delivery from the commit the deployment
ref points at **at call time**. `paths` is 1–8 distinct clean repository-relative
paths naming regular files in that commit (symlinks, directories and missing
paths are rejected). Files are split from byte zero into 4 MiB blocks (the last
block may be short); each block is named by its lowercase SHA-256 hex digest and
one version carries at most 64 blocks in total. The returned `Offer` exposes:

- `commit` — the captured Git commit id;
- `files` — `{path: (byte_count, (digest, ...))}` in chunk order;
- `fetch(digests)` — a generator yielding `(digest, bytes)` for every requested
  digest exactly once, streamed straight from the Git object database without a
  working tree. The offer keeps serving the captured bytes after the ref moves
  or the source repository is later unavailable.

`Deployment(root, blocks)` is the private, restartable state of one node.
`root` is the node's own directory (all data, metadata and temporary files live
under it); `blocks` is the distinct-block quota, an integer in 1–640, and the
same value is used when reopening the same `root`.

- `active()` returns the active commit or `None`.
- `lease(name)` binds the active commit to a lease (name: 1–64 ASCII letters,
  digits or hyphens; at most 8 leases; no active version means `KeyError`);
  replaying a name returns its original binding. `release(name)` is idempotent.
- `read(name, path, offset, length)` returns one file range as `bytes`;
  `name=None` reads the active version, otherwise the version bound to the
  lease. `offset >= 0`, `0 <= length <= 4 MiB`; a range past EOF returns only
  the existing bytes. Missing active version, lease or file raises `KeyError`.
  Each call is assembled from one published version's immutable blocks.
- `node.install(offer, expected, *, before_activate=None)` installs an offer and
  returns the new active commit. `expected` must equal the current active
  commit (`None` only for the first install), otherwise `Rejected`. If the union
  of distinct digests of the active version, all valid leases and the candidate
  exceeds `blocks`, `NoSpace` is raised without requesting any block body. Only
  digests not already stored are fetched; every reply is checked for presence,
  uniqueness, length and SHA-256, and any violation raises `BadDelivery`. The
  exact active commit with identical `files` is a no-transfer return. When all
  candidate blocks are durable but before the active pointer switches,
  `before_activate(candidate_commit)` is invoked once; an exception from it is
  propagated unchanged and the previous active version stays readable.

Activation is a single atomic metadata rename, block files are
content-addressed and immutable, and stale temporary/orphan blocks are
reclaimed before each transfer. A process killed at any point leaves the active
pointer on a complete old or new version; reopening the same `root` preserves
the active version and valid leases and retry resumes delivery. On Linux the
node's allocated footprint (distinct inodes' `st_blocks * 512`, including
still-open deleted files) stays within `blocks * 4 MiB + 1 MiB`. Blob bytes
are decoded with bounded streaming reads (pure-Python zlib for loose objects,
the Git CLI for packed objects), so a 64-block (256 MiB) version can be received
inside a 128 MiB address space.

Run the regression suite with `python3 -B -m unittest -v`.

## Long-lived connection migration (`LiveSwitch`)

`LiveSwitch(repository, ref, listener, endpoint)` is the loopback front door
for a published long-lived service.  `listener` is an already-bound and
listening TCP socket (bind `127.0.0.1`); `endpoint` is the private Unix socket
path of the already-ready old-generation `serve_worker`.  The commit the real
`ref` points at when the `LiveSwitch` is constructed is the old generation's
commit (`LiveSwitch.old_commit`).  Scope is trusted local processes, loopback
TCP and private Unix sockets only; the standard library is the only dependency.

The wire protocol is newline-delimited: the first line of a connection is the
session name (1–64 ASCII letters, digits or hyphens; unique among current
connections), after which every request and response is one line with at most
4096 content bytes (newline excluded).  Session state starts as empty
`bytes`; the worker callback `handle(name, state, frame) -> (new_state,
response)` returns two `bytes` values of at most 4096 each.  At most 32 TCP
connections are served at once; per connection requests are processed strictly
in stream order, each complete frame is handed to exactly one worker once, and
state updates and responses stay ordered.

```python
from promotion import LiveSwitch, serve_worker

# Worker process/thread: blocks accepting Unix-socket tunnels.
serve_worker(endpoint, handle, resume)

# Front door (usually served on its own thread).
switch = LiveSwitch(repo, 'refs/heads/deploy/svc', tcp_listener, old_unix_path)
threading.Thread(target=switch.serve, daemon=True).start()
...
mapping = switch.switch(new_commit, new_unix_path)
# {'alpha': 'moved', 'beta': 'retained'}
switch.close()
```

`serve_worker(endpoint, handle, resume)` blocks and runs one tunnel thread per
session; the caller starts and ends the process.  `resume(name, state)` is a
migration probe (it is not a request and is not counted by `handle`
accounting): returning true makes the target adopt the carried state and own
the session thereafter; false closes the probe and the session keeps its old
tunnel, old worker state and all buffered/partial bytes.

`switch(commit, endpoint)` may run on another thread and at most one switch
runs at a time.  It reads the real ref again and raises `Rejected` unless
`commit` equals it (the ref itself stays managed by the original
`Promoter.promote` entry).  For every session identified at call time and still
connected, the switch first waits for any request already in flight on the old
worker to finish (the target resume then receives the state *after* that
request), opens a resume tunnel to the target, and atomically swaps the
session's upstream tunnel on acceptance.  Sessions rejected by the target stay
on the old service.  A session holding only an unfinished half frame does not
delay the switch: the partial bytes and everything following are reassembled
by the same per-connection buffer and are carried to whichever generation
decided the session, so frames are never lost, duplicated or crossed.  Other
sessions keep sending and receiving while one session's migration is in
progress; new connections completing their first line after the switch starts
are routed to the target.  The return value maps every still-connected
existing session name to `'moved'` or `'retained'`.  `close()` stops accepting
and shuts down every managed TCP connection and upstream tunnel.

The end-to-end acceptance reproduces the prescribed temporary-repo/loopback
narrative (alpha moved after its two-frame state is resumed, beta retained
until its resume policy is flipped, gamma starts at sequence one on the new
worker, and every logged request executes exactly once) in
`test_live_switch.py` (including real worker subprocesses) and as a runnable
script:

```sh
python3 -B -m unittest test_live_switch -v
python3 -B live_acceptance.py
```

## Pinpoint canary stop-loss (`CanaryGuard`)

`CanaryGuard(repository, ref, path)` works on one trusted **non-bare**
repository, a real deployment ref under `refs/heads/deploy/`, and a single
repository-relative regular file `path`.  It judges a regression from the
commits that actually served each probe and, after a confirmed regression,
restores only that one file on top of the live commit without touching the
working tree, the real index, Git history or any reflog.

`judge(base, trial, pairs, reports)` takes two distinct commits where `base`
is an ancestor of `trial`, 1–128 `(old_request, canary_request)` probe pairs
whose request ids are distinct positive integers, and arbitrarily ordered
`(request, served_full_commit, success)` reports.  Identical duplicate reports
count once; conflicting reports, unknown request ids and malformed arguments
raise `ValueError`.  A request without a report gives `'incomplete'`.  Once all
reports are in, only pairs really served by `base` on the old side and `trial`
on the canary side count: `'regressed'` needs at least two
old-success/new-failure pairs and strictly more of those than
old-failure/new-success pairs, otherwise `'healthy'`.

`react(action, base, trial, pairs, reports, *, before_apply=None)` returns
`(status, compensation_commit_or_None)`.  `action` is 1–64 ASCII letters,
digits or hyphens and a name may only be retried with its original inputs.
`'incomplete'` and `'healthy'` return immediately and write nothing.  After a
regression the live commit must be `trial` or a descendant (`'stale'`
otherwise); `path` must be a regular file differing in content or executable
bit between `base` and `trial`, and on the live commit it must be present and
identical in content and mode to `trial` (`'conflict'` otherwise).  When all
gates pass, one compensation commit is built through a throwaway temporary
index (never the real one) with the read live commit as its sole parent,
restoring only `path` to its `base` version.  `before_apply(candidate)` runs
after the candidate object is readable and before any ref is written; if the
publisher moves the ref during the callback the result is `'stale'` and the
action writes nothing.  A returned `'stale'` or `'conflict'` is sticky for the
action name.

Durable per-action state lives in `<git-dir>/canary-guard/state.json`,
serialised across processes by an `flock`.  The guard's own ref update carries
a `canary-guard: <action>` reflog subject, which is the durable witness that
distinguishes a write performed by this action from the identical commit being
published through the original `Promoter.promote` (the latter still yields
`'stale'`).  A stop-loss process may be killed while a Git command or the
callback is in flight: a reopened guard recognises an action whose ref update
already landed and replays its original `('applied', candidate)` even after the
publisher has fast-forwarded, while an action killed before writing converges
to `'stale'`.  The normal publisher keeps using the unchanged
`Promoter.promote` entry independently.

```sh
python3 -B -m unittest test_canary_guard -v
```
