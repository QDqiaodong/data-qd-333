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
