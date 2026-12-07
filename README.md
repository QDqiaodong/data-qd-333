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
