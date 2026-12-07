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
