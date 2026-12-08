"""Deployment refs, immutable file offers and a disk-bounded node store.

The original :class:`Promoter` moves a local deployment ref only from an
expected ancestor commit.  :meth:`Promoter.offer` additionally selects a fixed
set of regular files from the commit the ref points at when the call is made
and turns their bytes into content-addressed 4 MiB blocks.  A :class:`Offer`
stays valid after the ref moves because every block is addressed by its
SHA-256 digest and is streamed straight from the Git object database.

:class:`Deployment` is the private on-disk state of one independent node.  It
keeps published versions, up to eight named leases and a content-addressed
block store inside ``root`` only.  Writes are serialised by the caller (and
guarded by an advisory lock); readers in other processes see atomic metadata
switches and immutable block files, so one ``read`` is always served from one
published version.

:class:`Rollout` plans minimum-wave compatible upgrades of up to eight
``refs/heads/deploy/<name>`` ladders under pairwise version rules and applies
each wave as one Git reference transaction.  Its lock-free ``snapshot`` reads
never expose a torn wave, and a durable wave journal converges an interrupted
publisher after a restart without rolling a visible new wave backwards.

:class:`Preflight` runs 1–8 caller-authorised local check executables for
candidate commits with 1–4 cross-process slots.  Each ``(commit, check)``
identity is admitted at most once into durable ``<git-dir>/preflight`` state;
a detached reaper launches the configured program directly (no shell, no
caller arguments, ``RELEASE_REPO``/``RELEASE_COMMIT`` in the environment),
records the real exit result and releases the slot when the check exits.
``Preflight.publish`` then drives the original :meth:`Promoter.promote`
lineage and compare-and-swap rules only for a passed identity.

:class:`LiveSwitch` is the loopback front door for a published long-lived
service: it accepts at most 32 newline-framed TCP sessions (the first line is
the session name) and normally forwards every complete request, in per-session
order, to the generation-owning :func:`serve_worker` over a private Unix
socket.  After the deployment ref moves, :meth:`LiveSwitch.switch` verifies the
target commit against the real ref, lets each session's in-flight request
finish on the old worker, asks the new worker to ``resume`` the resulting
state, and moves accepted sessions atomically while rejected sessions keep
their old tunnel, state and buffered partial frames.  Clients never
reconnect.
"""

import contextlib
import fcntl
import hashlib
import json
import os
import re
import selectors
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import zlib
from collections import deque
from collections.abc import Mapping, Sequence
from itertools import combinations
from pathlib import Path


REF = re.compile(r'refs/heads/deploy/[a-z0-9][a-z0-9-]{0,63}')
SHA = re.compile(r'[0-9a-f]{40}|[0-9a-f]{64}')

#: Files are split into fixed 4 MiB blocks from the beginning of each file.
CHUNK_SIZE = 4 * 1024 * 1024
#: An offer may carry at most eight distinct repository-relative paths.
MAX_PATHS = 8
#: One offered version contains at most 64 blocks in total.
MAX_VERSION_BLOCKS = 64
#: A node keeps at most eight leases.
MAX_LEASES = 8
#: ``read`` serves at most one 4 MiB range per call.
MAX_READ_LENGTH = CHUNK_SIZE
#: Deployment quota range.
MIN_BLOCK_QUOTA = 1
MAX_BLOCK_QUOTA = 640
#: Lease names are 1..64 ASCII letters, digits or hyphens.
LEASE_NAME_RE = re.compile(r'[A-Za-z0-9-]{1,64}\Z')
#: Lowercase hexadecimal SHA-256 digests.
DIGEST_RE = re.compile(r'[0-9a-f]{64}\Z')


class Rejected(ValueError):
    """A deployment update or install expectation was not accepted."""


class NoSpace(Exception):
    """The distinct blocks needed by the live versions and candidate exceed quota."""


class BadDelivery(Exception):
    """An offer stream omitted, duplicated or corrupted a requested block."""


def _validate_ref(ref):
    if not isinstance(ref, str) or not REF.fullmatch(ref):
        raise ValueError('expected a deployment ref under refs/heads/deploy/')
    return ref


def _validate_repo_path(path):
    """Validate a clean, repository-relative POSIX path (no checkout needed)."""
    if not isinstance(path, str) or not path:
        raise ValueError('paths must be non-empty repository-relative strings')
    if '\x00' in path:
        raise ValueError('path must not contain NUL bytes')
    if path.startswith('/'):
        raise ValueError(f'absolute paths are not allowed: {path!r}')
    parts = path.split('/')
    if any(part == '' for part in parts):
        raise ValueError(f'path must not contain empty components: {path!r}')
    if any(part in ('.', '..') for part in parts):
        raise ValueError(f'path must stay inside the repository: {path!r}')
    return path


def _chunk_length(size, index):
    return min(CHUNK_SIZE, size - index * CHUNK_SIZE)


def _fsync_directory(directory):
    """Fsync a directory so renames/unlinks are durable where the platform allows."""
    flags = os.O_RDONLY
    if hasattr(os, 'O_DIRECTORY'):
        flags |= os.O_DIRECTORY
    fd = os.open(str(directory), flags)
    try:
        os.fsync(fd)
    except OSError:
        # Some special filesystems do not support directory fsync; the atomic
        # rename itself still provides crash-safe namespace updates locally.
        pass
    finally:
        os.close(fd)


def _atomic_write_json(path, payload):
    """Write JSON via a temp file in the same directory and an atomic rename."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix='.meta-', suffix='.tmp', dir=str(path.parent))
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(payload, handle, separators=(',', ':'), ensure_ascii=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
        _fsync_directory(path.parent)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise


def _read_json(path, default):
    try:
        with open(path, 'rb') as handle:
            raw = handle.read()
    except FileNotFoundError:
        return default
    return json.loads(raw.decode('utf-8'))


class _ChunkPuller:
    """Pull exact byte counts from an iterator of arbitrary byte chunks."""

    def __init__(self, chunks):
        self._iterator = iter(chunks)
        self._buffer = b''

    def read_exact(self, size):
        pieces = []
        remaining = size
        while remaining > 0:
            if not self._buffer:
                try:
                    self._buffer = next(self._iterator)
                except StopIteration:
                    break
            if len(self._buffer) >= remaining:
                pieces.append(self._buffer[:remaining])
                self._buffer = self._buffer[remaining:]
                remaining = 0
            else:
                pieces.append(self._buffer)
                remaining -= len(self._buffer)
                self._buffer = b''
        return b''.join(pieces)

    def close(self):
        close = getattr(self._iterator, 'close', None)
        if callable(close):
            close()


_DECOMPRESS_LIMIT = 1 << 20


def _bounded_loose_pieces(path):
    """Yield bounded-size decompressed pieces of one loose Git object."""
    decompressor = zlib.decompressobj()
    with open(path, 'rb') as handle:
        while True:
            compressed = handle.read(1 << 20)
            if not compressed:
                while True:
                    piece = decompressor.decompress(b'', _DECOMPRESS_LIMIT)
                    if piece:
                        yield piece
                    if decompressor.eof or not piece:
                        return
                return
            data = compressed
            while True:
                piece = decompressor.decompress(data, _DECOMPRESS_LIMIT)
                if piece:
                    yield piece
                tail = decompressor.unconsumed_tail
                if tail:
                    data = tail
                    continue
                if len(piece) == _DECOMPRESS_LIMIT and not decompressor.eof:
                    # Output buffer filled while compressed input was exhausted;
                    # keep pumping the decompression stream.
                    data = b''
                    continue
                break


def _iter_loose_blob(path):
    """Yield the decompressed content of a loose Git blob (header stripped).

    The object is zlib-compressed and both compressed reads and decompressed
    pieces are bounded, so a highly compressible blob far larger than the
    process address-space limit can still be consumed without a large mapping
    or a giant in-memory decompression.
    """
    header_buffer = b''
    header_done = False
    for piece in _bounded_loose_pieces(path):
        if not header_done:
            header_buffer += piece
            nul = header_buffer.find(b'\0')
            if nul < 0:
                continue
            yield header_buffer[nul + 1:]
            header_done = True
        else:
            yield piece


def _iter_git_blob(repository, blob_sha):
    """Stream a blob through ``git cat-file`` (used for packed objects)."""
    proc = subprocess.Popen(
        ['git', '-C', str(repository), 'cat-file', 'blob', blob_sha],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        while True:
            chunk = proc.stdout.read(1 << 20)
            if not chunk:
                break
            yield chunk
        proc.stdout.close()
        stderr = proc.stderr.read()
        returncode = proc.wait()
        if returncode != 0:
            raise RuntimeError(
                f'git cat-file blob {blob_sha} failed: {stderr.decode("utf-8", "replace")}'
            )
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def _git_objects_dir(repository):
    repository = Path(repository)
    if (repository / 'objects').is_dir():
        return repository / 'objects'
    return repository / '.git' / 'objects'


def _open_blob_puller(repository, blob_sha):
    """Return a ``_ChunkPuller`` over one blob's content.

    Loose objects are decoded in pure Python (Git's own mmap of a multi-hundred
    MiB object would violate a 128 MiB address-space limit).  Packed objects
    are served by the Git CLI.
    """
    objects_dir = _git_objects_dir(repository)
    loose_path = objects_dir / blob_sha[:2] / blob_sha[2:]
    if loose_path.is_file():
        return _ChunkPuller(_iter_loose_blob(loose_path))
    return _ChunkPuller(_iter_git_blob(repository, blob_sha))


class Offer:
    """An immutable file delivery selected from one deployment commit.

    Attributes:
        commit: the deployment commit the files were selected from.
        files: mapping of repository-relative path to ``(size, digest_tuple)``;
            the digest tuple lists the SHA-256 of every 4 MiB chunk in order.
    """

    def __init__(self, repository, commit, files, stream_plan):
        self._repository = Path(repository)
        self.commit = commit
        self.files = files
        # stream_plan: [(blob_sha, [(digest, chunk_length), ...]), ...] in
        # path/chunk order, exactly mirroring ``files``.
        self._stream_plan = stream_plan
        self._locations = {}
        for blob_sha, chunks in stream_plan:
            for digest, length in chunks:
                self._locations.setdefault(digest, []).append((blob_sha, length))

    def fetch(self, digests):
        """Yield ``(digest, bytes)`` for each requested digest exactly once.

        Blocks are streamed from the Git object database.  Each underlying
        blob is read at most once per ``fetch`` call and only chunks that are
        actually requested are materialised; at most one 4 MiB block is held in
        memory at a time.
        """
        if isinstance(digests, (str, bytes)):
            raise ValueError('digests must be an iterable of lowercase SHA-256 hex strings')
        try:
            digest_input = list(digests)
        except TypeError as exc:
            raise ValueError('digests must be an iterable of lowercase SHA-256 hex strings') from exc
        requested = []
        requested_set = set()
        for digest in digest_input:
            if not isinstance(digest, str) or not DIGEST_RE.fullmatch(digest):
                raise ValueError(f'invalid block digest: {digest!r}')
            if digest not in self._locations:
                raise KeyError(digest)
            if digest not in requested_set:
                requested_set.add(digest)
                requested.append(digest)

        yielded = set()
        for blob_sha, chunks in self._stream_plan:
            wanted_here = [
                (index, digest, length)
                for index, (digest, length) in enumerate(chunks)
                if digest in requested_set and digest not in yielded
            ]
            if not wanted_here:
                continue
            wanted_indices = {item[0] for item in wanted_here}
            puller = _open_blob_puller(self._repository, blob_sha)
            try:
                for index, (_digest, expected_length) in enumerate(chunks):
                    chunk = puller.read_exact(expected_length)
                    if index in wanted_indices:
                        digest = chunks[index][0]
                        if digest in yielded:
                            # Identical content-addressed block seen earlier;
                            # the request is fulfilled by the first occurrence.
                            continue
                        if len(chunk) != expected_length:
                            raise BadDelivery(
                                f'block {digest} length {len(chunk)} != expected {expected_length}'
                            )
                        yielded.add(digest)
                        yield digest, chunk
            finally:
                puller.close()

        missing = [digest for digest in requested if digest not in yielded]
        if missing:
            raise KeyError(f'offer could not stream requested blocks: {missing}')


class Promoter:
    def __init__(self, repository):
        self.repository = Path(repository)

    def _git(self, *args):
        return subprocess.run(['git', '-C', str(self.repository), *args], capture_output=True, text=True, timeout=5)

    def read(self, ref):
        _validate_ref(ref)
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

    def offer(self, ref, paths):
        """Capture an immutable file delivery from the ref's current commit.

        The commit is read once here.  Later movement of ``ref`` cannot change
        the returned :class:`Offer`; file bytes are addressed by blob and block
        digest and are read from Git objects without a working tree.
        """
        commit = self.read(ref)

        if isinstance(paths, (str, bytes)):
            raise ValueError('paths must be a sequence of 1–8 distinct repository-relative paths')
        try:
            path_list = list(paths)
        except TypeError as exc:
            raise ValueError(
                'paths must be a sequence of 1–8 distinct repository-relative paths'
            ) from exc
        if not 1 <= len(path_list) <= MAX_PATHS:
            raise ValueError('paths must contain between 1 and 8 entries')

        validated_paths = []
        seen_paths = set()
        for path in path_list:
            _validate_repo_path(path)
            if path in seen_paths:
                raise ValueError(f'duplicate path in offer: {path!r}')
            seen_paths.add(path)
            validated_paths.append(path)

        files = {}
        stream_plan = []
        total_blocks = 0
        for path in validated_paths:
            mode, object_type, blob_sha = self._ls_tree_regular_file(commit, path)
            if mode is None:
                raise ValueError(f'{path!r} does not exist in commit {commit}')
            if not mode.startswith('100') or object_type != 'blob':
                raise ValueError(
                    f'{path!r} is not a regular file in commit {commit} '
                    f'(mode={mode}, type={object_type})'
                )
            size, digests = self._hash_blob_chunks(blob_sha)
            total_blocks += len(digests)
            if total_blocks > MAX_VERSION_BLOCKS:
                raise ValueError(f'an offer version may contain at most {MAX_VERSION_BLOCKS} blocks')
            files[path] = (size, tuple(digests))
            stream_plan.append((
                blob_sha,
                [(digest, _chunk_length(size, index)) for index, digest in enumerate(digests)],
            ))

        return Offer(self.repository, commit, files, stream_plan)

    def _ls_tree_regular_file(self, commit, path):
        """Return ``(mode, type, blob_sha)`` for one exact path, or Nones."""
        result = subprocess.run(
            ['git', '-C', str(self.repository), 'ls-tree', '-z', commit,
             '--', ':(literal)' + path],
            capture_output=True,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f'git ls-tree failed for {path!r}: {result.stderr.decode("utf-8", "replace")}'
            )
        wanted_bytes = os.fsencode(path)
        for record in result.stdout.split(b'\x00'):
            if not record:
                continue
            metadata, separator, raw_path = record.partition(b'\t')
            if not separator or raw_path != wanted_bytes:
                continue
            parts = metadata.split(b' ')
            if len(parts) != 3:
                continue
            mode, object_type, object_sha = parts
            return mode.decode('ascii', 'replace'), object_type.decode('ascii', 'replace'), object_sha.decode('ascii')
        return None, None, None

    def _hash_blob_chunks(self, blob_sha):
        """Stream a blob and hash its fixed-size chunks; return ``(size, digests)``."""
        puller = _open_blob_puller(self.repository, blob_sha)
        digests = []
        total_size = 0
        try:
            while True:
                chunk = puller.read_exact(CHUNK_SIZE)
                if not chunk:
                    break
                total_size += len(chunk)
                digests.append(hashlib.sha256(chunk).hexdigest())
        finally:
            puller.close()
        return total_size, digests


def _validate_lease_name(name):
    if not isinstance(name, str) or not LEASE_NAME_RE.fullmatch(name):
        raise ValueError('lease name must be 1–64 ASCII letters, digits or hyphens')


def _coerce_offer(offer):
    """Validate the duck-typed offer protocol and normalise its file catalog."""
    if offer is None:
        raise ValueError('install requires an offer')
    commit = getattr(offer, 'commit', None)
    if not isinstance(commit, str) or not commit:
        raise ValueError('offer.commit must be a non-empty commit string')
    files = getattr(offer, 'files', None)
    if not isinstance(files, Mapping) or len(files) == 0:
        raise ValueError('offer.files must be a non-empty mapping of path to (size, digests)')
    if not callable(getattr(offer, 'fetch', None)):
        raise ValueError('offer.fetch must be callable')

    normalised = {}
    lengths = {}
    ordered_digests = []
    seen_digests = set()
    total_chunks = 0

    for path, entry in files.items():
        if not isinstance(path, str) or not path:
            raise ValueError('offer.files keys must be non-empty path strings')
        if isinstance(entry, (str, bytes)) or not isinstance(entry, Sequence) or len(entry) != 2:
            raise ValueError(f'offer.files[{path!r}] must be (byte_count, digest_tuple)')
        size, digests = entry
        if isinstance(size, bool) or not isinstance(size, int) or size < 0:
            raise ValueError(f'offer.files[{path!r}] byte count must be a non-negative integer')
        if isinstance(digests, (str, bytes)) or not isinstance(digests, Sequence):
            raise ValueError(f'offer.files[{path!r}] digests must be a sequence of hex strings')
        digest_tuple = tuple(digests)
        expected_chunks = 0 if size == 0 else (size + CHUNK_SIZE - 1) // CHUNK_SIZE
        if len(digest_tuple) != expected_chunks:
            raise ValueError(
                f'offer.files[{path!r}] has {len(digest_tuple)} chunks but size {size} '
                f'requires {expected_chunks}'
            )
        for index, digest in enumerate(digest_tuple):
            if not isinstance(digest, str) or not DIGEST_RE.fullmatch(digest):
                raise ValueError(f'offer.files[{path!r}] contains an invalid block digest: {digest!r}')
            total_chunks += 1
            length = _chunk_length(size, index)
            previous = lengths.get(digest)
            if previous is not None and previous != length:
                raise ValueError(f'digest {digest} is declared with conflicting chunk lengths')
            lengths[digest] = length
            if digest not in seen_digests:
                seen_digests.add(digest)
                ordered_digests.append(digest)
        normalised[path] = (size, digest_tuple)

    if total_chunks > MAX_VERSION_BLOCKS:
        raise ValueError(f'an offer version may contain at most {MAX_VERSION_BLOCKS} blocks')

    return {
        'commit': commit,
        'files': normalised,
        'lengths': lengths,
        'ordered_digests': ordered_digests,
    }


class Deployment:
    """Private, restartable node state backed by a content-addressed block store."""

    def __init__(self, root, blocks):
        if isinstance(blocks, bool) or not isinstance(blocks, int):
            raise ValueError('blocks must be an integer in 1..640')
        if not MIN_BLOCK_QUOTA <= blocks <= MAX_BLOCK_QUOTA:
            raise ValueError('blocks must be in 1..640')
        self.root = Path(root)
        self.blocks = blocks

        self._blocks_dir = self.root / 'blocks'
        self._meta_dir = self.root / 'meta'
        self._versions_dir = self._meta_dir / 'versions'
        self._locks_dir = self.root / 'locks'
        self._tmp_dir = self.root / 'tmp'
        for directory in (self._blocks_dir, self._versions_dir, self._locks_dir, self._tmp_dir):
            directory.mkdir(parents=True, exist_ok=True)
        with contextlib.suppress(OSError):
            os.chmod(self.root, 0o700)

        self._active_path = self._meta_dir / 'active.json'
        self._leases_path = self._meta_dir / 'leases.json'
        self._lock_path = self._locks_dir / 'write.lock'
        self._store_sequence = 0

    # ------------------------------------------------------------------ state

    @contextlib.contextmanager
    def _write_lock(self):
        self._locks_dir.mkdir(parents=True, exist_ok=True)
        handle = open(self._lock_path, 'a+b')
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    def active(self):
        """Return the active commit id, or ``None`` when nothing is installed."""
        data = _read_json(self._active_path, None)
        if isinstance(data, dict) and isinstance(data.get('commit'), str):
            return data['commit']
        return None

    def _read_leases_raw(self):
        data = _read_json(self._leases_path, {})
        return data if isinstance(data, dict) else {}

    def lease(self, name):
        """Bind the active commit to ``name`` and return that commit.

        Replaying an existing lease name returns its original binding.
        """
        _validate_lease_name(name)
        with self._write_lock():
            leases = self._read_leases_raw()
            binding = leases.get(name)
            if isinstance(binding, dict) and isinstance(binding.get('commit'), str):
                return binding['commit']
            commit = self.active()
            if commit is None:
                raise KeyError('cannot create lease without an active deployment')
            if len(leases) >= MAX_LEASES:
                raise ValueError(f'at most {MAX_LEASES} leases may exist')
            leases[name] = {'commit': commit}
            _atomic_write_json(self._leases_path, leases)
            return commit

    def release(self, name):
        """Release a lease; releasing an unknown name is a no-op."""
        _validate_lease_name(name)
        with self._write_lock():
            leases = self._read_leases_raw()
            if name in leases:
                del leases[name]
                _atomic_write_json(self._leases_path, leases)

    def _version_path(self, commit):
        # Commit ids are opaque strings on this API; encode them so no caller
        # supplied id can ever escape the node directory.
        encoded = hashlib.sha256(commit.encode('utf-8')).hexdigest()
        return self._versions_dir / f'{encoded}.json'

    def _write_version_manifest(self, commit, files):
        payload = {
            'commit': commit,
            'files': {
                path: [size, list(digests)]
                for path, (size, digests) in files.items()
            },
        }
        _atomic_write_json(self._version_path(commit), payload)

    def _load_version_files(self, commit):
        data = _read_json(self._version_path(commit), None)
        if not isinstance(data, dict) or not isinstance(data.get('files'), Mapping):
            raise KeyError(commit)
        result = {}
        for path, entry in data['files'].items():
            if not isinstance(entry, Sequence) or isinstance(entry, (str, bytes)) or len(entry) != 2:
                raise KeyError(commit)
            size, digests = entry
            if not isinstance(size, int) or isinstance(size, bool):
                raise KeyError(commit)
            result[path] = (size, tuple(digests))
        return result

    # ------------------------------------------------------------------ read

    def read(self, name, path, offset, length):
        """Read up to ``length`` bytes of ``path`` from one published version."""
        if not isinstance(path, str) or not path:
            raise ValueError('path must be a non-empty string')
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError('offset must be a non-negative integer')
        if isinstance(length, bool) or not isinstance(length, int) or length < 0 or length > MAX_READ_LENGTH:
            raise ValueError('length must be an integer in 0..4 MiB')
        if name is not None:
            _validate_lease_name(name)

        if length == 0:
            return b''

        if name is None:
            commit = self.active()
            if commit is None:
                raise KeyError('no active deployment')
        else:
            binding = self._read_leases_raw().get(name)
            if not isinstance(binding, dict) or not isinstance(binding.get('commit'), str):
                raise KeyError(name)
            commit = binding['commit']

        files = self._load_version_files(commit)
        entry = files.get(path)
        if entry is None:
            raise KeyError(path)
        size, digests = entry

        if offset >= size:
            return b''
        end = min(size, offset + length)

        output = bytearray()
        first_chunk = offset // CHUNK_SIZE
        last_chunk = (end - 1) // CHUNK_SIZE
        for index in range(first_chunk, last_chunk + 1):
            digest = digests[index]
            chunk_start = index * CHUNK_SIZE
            chunk_length = _chunk_length(size, index)
            local_start = max(offset, chunk_start) - chunk_start
            local_end = min(end, chunk_start + chunk_length) - chunk_start
            if local_end <= local_start:
                continue
            block_path = self._blocks_dir / digest
            try:
                with open(block_path, 'rb') as handle:
                    handle.seek(local_start)
                    piece = handle.read(local_end - local_start)
            except FileNotFoundError:
                raise KeyError(digest) from None
            if len(piece) != local_end - local_start:
                raise KeyError(digest)
            output.extend(piece)
        return bytes(output)

    # ---------------------------------------------------------------- install

    def install(self, offer, expected, *, before_activate=None):
        """Install ``offer`` if ``expected`` is the current active commit.

        Returns the new active commit.  The delivery is verified block by
        block, only missing digests are fetched, and activation is a single
        atomic metadata switch so a crash leaves the old or the complete new
        version active.
        """
        if before_activate is not None and not callable(before_activate):
            raise ValueError('before_activate must be callable or None')
        if expected is not None and not isinstance(expected, str):
            raise ValueError('expected must be the current active commit string or None')

        candidate = _coerce_offer(offer)
        commit = candidate['commit']
        files = candidate['files']
        lengths = candidate['lengths']
        ordered_digests = candidate['ordered_digests']

        with self._write_lock():
            active = self.active()
            if expected != active:
                raise Rejected(f'active commit is {active!r}, expected {expected!r}')

            leases = self._read_leases_raw()

            live_digests = set()
            referenced_commits = set()
            if active is not None:
                # Missing version metadata here means the node state is broken;
                # let KeyError surface rather than serving an inconsistent read.
                active_files = self._load_version_files(active)
                referenced_commits.add(active)
                for _size, digests in active_files.values():
                    live_digests.update(digests)

            for binding in leases.values():
                lease_commit = binding.get('commit') if isinstance(binding, dict) else None
                if not isinstance(lease_commit, str) or lease_commit in referenced_commits:
                    continue
                referenced_commits.add(lease_commit)
                lease_files = self._load_version_files(lease_commit)
                for _size, digests in lease_files.values():
                    live_digests.update(digests)

            candidate_digests = set(ordered_digests)
            required = live_digests | candidate_digests
            if len(required) > self.blocks:
                # Never touch offer.fetch on a quota rejection.
                raise NoSpace(
                    f'version needs {len(required)} distinct blocks but quota is {self.blocks}'
                )

            # Reinstalling the exact active commit with the exact same catalog
            # needs no transfer and no state change.
            if active == commit:
                try:
                    current_files = self._load_version_files(active)
                except KeyError:
                    current_files = None
                if current_files is not None and _files_equal(current_files, files):
                    return commit

            # A previous writer may have died mid-download; remove its temp
            # files and reclaim blocks/manifests that no active/lease/candidate
            # needs.  The quota check above guarantees the retained block set
            # fits the configured allocation budget.
            self._cleanup_temp_files()
            self._gc_blocks(required)
            self._gc_version_manifests(referenced_commits)

            missing = [
                digest for digest in ordered_digests
                if not self._block_is_complete(digest, lengths[digest])
            ]

            if missing:
                stream = offer.fetch(list(missing))
                received = set()
                try:
                    for reply in stream:
                        digest, data = _parse_delivery_reply(reply)
                        if digest not in lengths or digest not in missing:
                            raise BadDelivery(f'unexpected block in delivery: {digest}')
                        if digest in received:
                            raise BadDelivery(f'duplicate block in delivery: {digest}')
                        expected_length = lengths[digest]
                        if len(data) != expected_length:
                            raise BadDelivery(
                                f'block {digest} has length {len(data)} != expected {expected_length}'
                            )
                        if hashlib.sha256(data).hexdigest() != digest:
                            raise BadDelivery(f'sHA-256 mismatch for block {digest}')
                        self._store_block(digest, data)
                        received.add(digest)
                except BaseException:
                    close = getattr(stream, 'close', None)
                    if callable(close):
                        with contextlib.suppress(Exception):
                            close()
                    raise
                if received != set(missing):
                    absent = sorted(set(missing) - received)
                    raise BadDelivery(f'delivery omitted requested blocks: {absent}')

            # Every candidate block is now durable in the content store.
            self._write_version_manifest(commit, files)

            if before_activate is not None:
                # Called exactly once per install attempt, with the candidate
                # commit; any exception is propagated unchanged.
                before_activate(commit)

            _atomic_write_json(self._active_path, {'commit': commit})
            return commit

    # ------------------------------------------------------------- store ops

    def _block_path(self, digest):
        return self._blocks_dir / digest

    def _block_is_complete(self, digest, expected_length):
        try:
            stat_result = self._block_path(digest).stat()
        except FileNotFoundError:
            return False
        return stat_result.st_size == expected_length

    def _store_block(self, digest, data):
        self._store_sequence += 1
        temporary = self._blocks_dir / f'.{digest}.{os.getpid()}.{self._store_sequence}.tmp'
        try:
            with open(temporary, 'wb') as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, self._block_path(digest))
            _fsync_directory(self._blocks_dir)
        except BaseException:
            with contextlib.suppress(OSError):
                temporary.unlink()
            raise

    def _cleanup_temp_files(self):
        for directory in (self._blocks_dir, self._tmp_dir):
            try:
                entries = list(directory.iterdir())
            except FileNotFoundError:
                continue
            for entry in entries:
                try:
                    if entry.is_file() and entry.name.endswith('.tmp'):
                        entry.unlink()
                except FileNotFoundError:
                    pass

    def _gc_blocks(self, keep_digests):
        keep = set(keep_digests)
        try:
            entries = list(self._blocks_dir.iterdir())
        except FileNotFoundError:
            return
        for entry in entries:
            try:
                if not entry.is_file():
                    continue
                name = entry.name
                if name.endswith('.tmp') or name in keep:
                    continue
                entry.unlink()
            except FileNotFoundError:
                pass

    def _gc_version_manifests(self, keep_commits):
        keep_names = {self._version_path(commit).name for commit in keep_commits
                      if isinstance(commit, str)}
        try:
            entries = list(self._versions_dir.iterdir())
        except FileNotFoundError:
            return
        for entry in entries:
            try:
                if entry.is_file() and entry.name.endswith('.json') and entry.name not in keep_names:
                    entry.unlink()
            except FileNotFoundError:
                pass


def _files_equal(left, right):
    if set(left) != set(right):
        return False
    for path, entry in left.items():
        size, digests = entry
        other = right[path]
        if isinstance(other, tuple):
            other_size, other_digests = other
        else:
            other_size, other_digests = other
        if size != other_size or tuple(digests) != tuple(other_digests):
            return False
    return True


def _parse_delivery_reply(reply):
    try:
        digest, data = reply
    except (TypeError, ValueError) as exc:
        raise BadDelivery('each fetch reply must be a (digest, bytes) pair') from exc
    if not isinstance(digest, str) or not DIGEST_RE.fullmatch(digest):
        raise BadDelivery(f'invalid digest in fetch reply: {digest!r}')
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise BadDelivery('block payload must be bytes-like')
    return digest, data


# ---------------------------------------------------------------------------
# Recoverable compatible release waves
# ---------------------------------------------------------------------------

#: A rollout names at most eight deployment short names.
MAX_ROLLOUT_NAMES = 8
#: Each ladder contains 2–4 commits in fast-forward lineage.
MIN_LADDER_VERSIONS = 2
MAX_LADDER_VERSIONS = 4
#: A wave moves at most ``width`` names, where width is 1–3.
MIN_WAVE_WIDTH = 1
MAX_WAVE_WIDTH = 3

#: Private Rollout state lives inside the Git directory (never the work tree).
ROLLOUT_STATE_DIR = 'rollout'
JOURNAL_NAME = 'journal.json'
ADVANCE_LOCK_NAME = 'advance.lock'

#: Return values of :meth:`Rollout.advance`.
APPLIED = 'applied'
UNSAFE = 'unsafe'
STRANDED = 'stranded'
DECLINED = 'declined'
STALE = 'stale'


def _validate_deploy_short_name(name):
    """Validate a short name and its ``refs/heads/deploy/`` ref."""
    if not isinstance(name, str) or not name:
        raise ValueError('deployment short names must be non-empty strings')
    # Reuse the strict deployment-ref grammar so a name can never escape the
    # refs/heads/deploy/ namespace.
    _validate_ref('refs/heads/deploy/' + name)
    return name


class Rollout:
    """Plan and apply compatible multi-name deployment waves for one repo.

    A *ladder* maps a deployment short name (the real ref
    ``refs/heads/deploy/<name>``) to 2–4 distinct full commit ids arranged in
    fast-forward lineage, oldest first.  *rules* map ordered short-name pairs
    to the set of allowed ``(index_in_first_ladder, index_in_second_ladder)``
    pairs; a name pair absent from ``rules`` is unrestricted.

    All rules must hold for the current combination and after every wave.
    Each wave moves at most ``width`` names, each by exactly one ladder step;
    the goal is every ladder's last commit.

    :meth:`plan` returns the minimum-wave schedule as nested tuples (the outer
    tuple and every wave are tuples, names inside a wave sorted), ``()`` when
    the real refs already form the safe target combination, or ``None`` when
    no legal schedule exists.

    :meth:`advance` applies one operator-submitted wave and returns one of
    :data:`APPLIED`, :data:`UNSAFE`, :data:`STRANDED`, :data:`DECLINED` or
    :data:`STALE`.  Each successful wave is written through one Git reference
    transaction; a durable journal inside the Git directory lets a reopened
    :class:`Rollout` converge an interrupted wave before judging the next one,
    never moving a visible new wave backwards.

    :meth:`snapshot` reads the real refs without taking the advance lock and
    therefore stays readable while a wave transaction or its hooks are in
    flight; a reader crossing a switch can only observe a complete old or new
    wave.

    The original :class:`Promoter` interface is unchanged and remains the
    sanctioned writer for other processes during idle periods or approval.
    """

    def __init__(self, repository):
        self.repository = Path(repository)
        self._git_dir = None

    # ------------------------------------------------------------- git plumbing

    def _run_git(self, *args, input_text=None):
        return subprocess.run(
            ['git', '-C', str(self.repository), *args],
            input=input_text,
            capture_output=True,
            text=True,
            encoding='utf-8',
            errors='replace',
        )

    def _git_directory(self):
        if self._git_dir is None:
            proc = self._run_git('rev-parse', '--absolute-git-dir')
            if proc.returncode != 0:
                raise Rejected(
                    f'{self.repository} is not a Git repository: '
                    f'{proc.stderr.strip() or proc.stdout.strip()}'
                )
            self._git_dir = Path(proc.stdout.strip())
        return self._git_dir

    def _state_directory(self):
        directory = self._git_directory() / ROLLOUT_STATE_DIR
        directory.mkdir(parents=True, exist_ok=True)
        return directory

    def _journal_path(self):
        return self._state_directory() / JOURNAL_NAME

    @contextlib.contextmanager
    def _serial_advance_lock(self):
        """Serialise ``advance`` calls for this repository across processes."""
        handle = open(self._state_directory() / ADVANCE_LOCK_NAME, 'a+b')
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    def _read_deploy_refs(self):
        """Return ``{short_name: full_oid}`` for every real deploy ref."""
        proc = self._run_git(
            'for-each-ref', '--format=%(refname) %(objectname)',
            'refs/heads/deploy',
        )
        if proc.returncode != 0:
            raise Rejected(
                f'cannot read deployment refs: '
                f'{proc.stderr.strip() or proc.stdout.strip()}'
            )
        refs = {}
        prefix = 'refs/heads/deploy/'
        for line in proc.stdout.splitlines():
            parts = line.split(' ', 1)
            if len(parts) != 2:
                continue
            ref, oid = parts[0].strip(), parts[1].strip()
            if ref.startswith(prefix) and SHA.fullmatch(oid):
                refs[ref[len(prefix):]] = oid
        return refs

    def _transaction_update(self, new_by_name, old_by_name):
        """Write several ref moves as ONE Git reference transaction.

        The explicit ``start``/``prepare``/``commit`` stdin protocol makes
        Git run the ``reference-transaction`` hook at the ``prepared`` and
        ``committed`` phases; at ``committed`` every ref already has its new
        value.  Every update carries its expected old value as a compare-and-
        swap guard.
        """
        lines = ['start']
        for name in sorted(new_by_name):
            lines.append(
                f'update refs/heads/deploy/{name} '
                f'{new_by_name[name]} {old_by_name[name]}'
            )
        lines.append('prepare')
        lines.append('commit')
        proc = self._run_git('update-ref', '--stdin', input_text='\n'.join(lines) + '\n')
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or '').strip()
            raise Rejected(f'Git reference transaction failed: {detail}')
        return proc

    # ------------------------------------------------------------ validation

    @classmethod
    def _normalize_ladders(cls, ladders):
        if not isinstance(ladders, Mapping):
            raise ValueError('ladders must be a mapping of short name to commit sequence')
        if not 1 <= len(ladders) <= MAX_ROLLOUT_NAMES:
            raise ValueError(f'ladders must map 1–{MAX_ROLLOUT_NAMES} short names')
        normalized = {}
        for name, ladder in ladders.items():
            _validate_deploy_short_name(name)
            if isinstance(ladder, (str, bytes)) or not isinstance(ladder, Sequence):
                raise ValueError(
                    f'ladder for {name!r} must be a sequence of 2–4 full commit ids'
                )
            commits = tuple(ladder)
            if not MIN_LADDER_VERSIONS <= len(commits) <= MAX_LADDER_VERSIONS:
                raise ValueError(
                    f'ladder for {name!r} must contain '
                    f'{MIN_LADDER_VERSIONS}–{MAX_LADDER_VERSIONS} distinct commits'
                )
            seen = set()
            for oid in commits:
                if not isinstance(oid, str) or not SHA.fullmatch(oid):
                    raise ValueError(
                        f'ladder for {name!r} contains an invalid full commit id: {oid!r}'
                    )
                if oid in seen:
                    raise ValueError(f'ladder for {name!r} must contain distinct commits')
                seen.add(oid)
            normalized[name] = commits
        return normalized

    @staticmethod
    def _normalize_width(width):
        if isinstance(width, bool) or not isinstance(width, int):
            raise ValueError('width must be an integer in 1–3')
        if not MIN_WAVE_WIDTH <= width <= MAX_WAVE_WIDTH:
            raise ValueError(f'width must be in {MIN_WAVE_WIDTH}–{MAX_WAVE_WIDTH}')
        return width

    @classmethod
    def _normalize_rules(cls, rules, ladders):
        if not isinstance(rules, Mapping):
            raise ValueError('rules must be a mapping of name pairs to allowed index pairs')
        normalized = []
        for pair, allowed in rules.items():
            if (
                isinstance(pair, (str, bytes))
                or not isinstance(pair, Sequence)
                or len(pair) != 2
            ):
                raise ValueError('each rules key must be a (short_name, short_name) pair')
            first, second = pair
            _validate_deploy_short_name(first)
            _validate_deploy_short_name(second)
            if first not in ladders or second not in ladders:
                raise ValueError(f'rule pair {pair!r} references a name absent from ladders')
            if isinstance(allowed, (str, bytes)):
                raise ValueError('a rule value must be a collection of (index, index) pairs')
            try:
                raw_pairs = tuple(allowed)
            except TypeError as exc:
                raise ValueError('a rule value must be a collection of index pairs') from exc
            allowed_set = set()
            for index_pair in raw_pairs:
                if (
                    isinstance(index_pair, (str, bytes))
                    or not isinstance(index_pair, Sequence)
                    or len(index_pair) != 2
                ):
                    raise ValueError(f'invalid allowed version pair: {index_pair!r}')
                first_index, second_index = index_pair
                if (
                    isinstance(first_index, bool) or isinstance(second_index, bool)
                    or not isinstance(first_index, int) or not isinstance(second_index, int)
                ):
                    raise ValueError(f'rule indices must be integers: {index_pair!r}')
                if not 0 <= first_index < len(ladders[first]):
                    raise ValueError(
                        f'rule index {first_index} out of range for ladder {first!r}'
                    )
                if not 0 <= second_index < len(ladders[second]):
                    raise ValueError(
                        f'rule index {second_index} out of range for ladder {second!r}'
                    )
                allowed_set.add((first_index, second_index))
            normalized.append((first, second, frozenset(allowed_set)))
        return tuple(normalized)

    def _verify_ladder_commits_exist(self, ladders):
        oids = [oid for ladder in ladders.values() for oid in ladder]
        proc = self._run_git('cat-file', '--batch-check', input_text='\n'.join(oids) + '\n')
        if proc.returncode != 0:
            raise Rejected(f'cannot inspect ladder commits: {proc.stderr.strip()}')
        types = {}
        for line in proc.stdout.splitlines():
            parts = line.split()
            if len(parts) >= 2:
                types[parts[0]] = parts[1]
        for oid in oids:
            if types.get(oid) != 'commit':
                raise ValueError(f'ladder entry {oid} is not an existing Git commit')

        # Every adjacent pair must be an ancestor pair, i.e. the ladder is a
        # genuine fast-forward lineage in oldest-first order.
        for name, ladder in ladders.items():
            for older, newer in zip(ladder, ladder[1:]):
                ancestry = self._run_git('merge-base', '--is-ancestor', older, newer)
                if ancestry.returncode == 1:
                    raise ValueError(
                        f'ladder {name!r} is not in fast-forward lineage: '
                        f'{older[:12]} is not an ancestor of {newer[:12]}'
                    )
                if ancestry.returncode != 0:
                    raise Rejected(
                        f'cannot verify ladder lineage for {name!r}: '
                        f'{ancestry.stderr.strip() or ancestry.stdout.strip()}'
                    )

    def _prepare_topology(self, ladders, rules, width):
        ladders = self._normalize_ladders(ladders)
        width = self._normalize_width(width)
        rules_norm = self._normalize_rules(rules, ladders)
        self._verify_ladder_commits_exist(ladders)
        order = tuple(sorted(ladders))
        position = {name: index for index, name in enumerate(order)}
        return ladders, rules_norm, width, order, position

    @staticmethod
    def _normalize_wave(wave, ladders, width):
        if isinstance(wave, (str, bytes)) or not isinstance(wave, Sequence):
            raise ValueError('wave must be a sequence of deployment short names')
        names = tuple(wave)
        if not 1 <= len(names) <= width:
            raise ValueError(f'a wave must contain 1–{width} distinct names')
        seen = set()
        for name in names:
            _validate_deploy_short_name(name)
            if name not in ladders:
                raise ValueError(f'wave name {name!r} is not part of ladders')
            if name in seen:
                raise ValueError(f'duplicate name in wave: {name!r}')
            seen.add(name)
        # Waves are always presented and applied in sorted name order.
        return tuple(sorted(names))

    # ------------------------------------------------------------- planning

    @staticmethod
    def _rules_hold(state, position, rules):
        for first, second, allowed in rules:
            if (state[position[first]], state[position[second]]) not in allowed:
                return False
        return True

    @staticmethod
    def _successors(state, order, ladders, width):
        """Yield ``(next_state, sorted_wave)`` for every legal single wave."""
        eligible = [
            index
            for index, name in enumerate(order)
            if state[index] < len(ladders[name]) - 1
        ]
        for size in range(1, min(width, len(eligible)) + 1):
            for chosen in combinations(eligible, size):
                next_state = list(state)
                for index in chosen:
                    next_state[index] += 1
                # ``chosen`` is ascending positions, so the wave is sorted.
                wave = tuple(order[index] for index in chosen)
                yield tuple(next_state), wave

    def _search_plan(self, start, goal, order, position, rules, width, ladders):
        """BFS for the minimum-wave schedule; ``None`` when the goal is unreachable."""
        if start == goal:
            return ()
        if not self._rules_hold(start, position, rules):
            return None
        parent = {start: None}
        edge_wave = {}
        queue = deque([start])
        while queue:
            state = queue.popleft()
            for next_state, wave in self._successors(state, order, ladders, width):
                if next_state in parent:
                    continue
                if not self._rules_hold(next_state, position, rules):
                    continue
                parent[next_state] = state
                edge_wave[next_state] = wave
                if next_state == goal:
                    waves = []
                    cursor = next_state
                    while cursor != start:
                        waves.append(edge_wave[cursor])
                        cursor = parent[cursor]
                    waves.reverse()
                    return tuple(waves)
                queue.append(next_state)
        return None

    def _current_indices(self, ladders, order, refs):
        """Map the real refs to ladder indices; Rejected when a ref is off-ladder."""
        indices = []
        for name in order:
            oid = refs.get(name)
            ladder = ladders[name]
            if oid is None or oid not in ladder:
                raise Rejected(
                    f'real ref refs/heads/deploy/{name}={oid!r} is not one of '
                    f'the commits in its ladder'
                )
            indices.append(ladder.index(oid))
        return tuple(indices)

    def plan(self, ladders, rules, width):
        """Return the minimum-wave plan, ``()`` at the safe target, else ``None``.

        The current combination is read from the real ``refs/heads/deploy/*``
        references.  The result is a tuple of waves; each wave is a tuple of
        names sorted lexicographically.  Among equally short plans any is
        accepted by the contract; this implementation is deterministic.
        """
        ladders, rules_norm, width, order, position = self._prepare_topology(
            ladders, rules, width
        )
        refs = self._read_deploy_refs()
        current = self._current_indices(ladders, order, refs)
        goal = tuple(len(ladders[name]) - 1 for name in order)

        # Rules must already hold at the current combination; otherwise no
        # legal plan can start from the real state.
        if not self._rules_hold(current, position, rules_norm):
            return None
        if current == goal:
            return ()
        return self._search_plan(
            current, goal, order, position, rules_norm, width, ladders
        )

    # -------------------------------------------------------------- snapshot

    def snapshot(self, names):
        """Return ``{short_name: commit_oid}`` for the listed deployment names.

        Pure lock-free reads of the real refs.  If a wave journal is present
        because a writer is mid-switch or died mid-wave, a torn observed mix
        is resolved to the complete new wave recorded by the journal; the
        next :meth:`advance` converges the real refs to exactly those commits.
        This never blocks on the publisher or on a Git hook.
        """
        if isinstance(names, (str, bytes)):
            raise ValueError('names must be a sequence of deployment short names')
        try:
            requested = list(names)
        except TypeError as exc:
            raise ValueError('names must be a sequence of deployment short names') from exc
        if not 1 <= len(requested) <= MAX_ROLLOUT_NAMES:
            raise ValueError(f'snapshot expects 1–{MAX_ROLLOUT_NAMES} names')

        ordered = []
        seen = set()
        for name in requested:
            _validate_deploy_short_name(name)
            if name not in seen:
                seen.add(name)
                ordered.append(name)

        refs = self._read_deploy_refs()
        result = {}
        for name in ordered:
            oid = refs.get(name)
            if oid is None:
                raise Rejected(f'deployment ref refs/heads/deploy/{name} does not exist')
            result[name] = oid

        try:
            journal = _read_json(self._journal_path(), None)
        except (ValueError, OSError):
            journal = None
        if isinstance(journal, Mapping):
            result = self._journal_consistent_view(ordered, result, journal)
        return result

    @staticmethod
    def _journal_consistent_view(names, observed, journal):
        before = journal.get('combo_before')
        after = journal.get('combo_after')
        if not isinstance(before, Mapping) or not isinstance(after, Mapping):
            return observed
        governed = [name for name in names if isinstance(after.get(name), str)]
        if not governed:
            return observed
        matches_before = all(observed[name] == before.get(name) for name in governed)
        matches_after = all(observed[name] == after[name] for name in governed)
        if matches_before or matches_after:
            # The real refs already present a complete old or new wave.
            return observed
        # Torn read across the per-ref renames, or a crashed partial wave:
        # expose the complete new logical wave (recovery converges forward).
        resolved = dict(observed)
        for name in governed:
            resolved[name] = after[name]
        return resolved

    # --------------------------------------------------------------- advance

    def _converge_journal(self):
        """Finish an interrupted wave so real refs match its logical combination.

        Called while holding the advance lock at the start of every
        :meth:`advance`.  A journaled participating ref is either still at its
        pre-wave value or already at the wave target; the remaining moves are
        written in one transaction.  A ref at any other value is an
        inconsistent state and raises :class:`Rejected` rather than being
        overwritten.
        """
        journal = _read_json(self._journal_path(), None)
        if not isinstance(journal, Mapping):
            return
        wave = journal.get('wave')
        old_values = journal.get('old')
        new_values = journal.get('new')
        if not isinstance(wave, Sequence) or isinstance(wave, (str, bytes)) \
                or not isinstance(old_values, Mapping) or not isinstance(new_values, Mapping):
            # An unrecognisable journal cannot drive convergence; leave it for
            # inspection rather than guessing.
            raise Rejected('rollout journal is unreadable or malformed')

        refs = self._read_deploy_refs()
        updates_new = {}
        updates_old = {}
        for name in wave:
            target = new_values.get(name)
            previous = old_values.get(name)
            if not isinstance(name, str) or not isinstance(target, str):
                raise Rejected('rollout journal contains an invalid wave entry')
            current = refs.get(name)
            if current == target:
                continue
            if current != previous:
                raise Rejected(
                    f'interrupted wave cannot converge {name!r}: ref is at {current!r}, '
                    f'expected either {previous!r} or the wave target {target!r}'
                )
            updates_new[name] = target
            updates_old[name] = current

        if updates_new:
            self._transaction_update(updates_new, updates_old)
        with contextlib.suppress(OSError):
            os.unlink(self._journal_path())

    def advance(self, ladders, rules, width, wave, approve=None):
        """Submit and (after optional approval) apply one operator wave.

        Returns one of ``"applied"``, ``"unsafe"``, ``"stranded"``,
        ``"declined"`` or ``"stale"``.  ``approve``, when given, is called
        once with the sorted wave tuple after all pre-checks pass and before
        any ref is written; a false return gives ``"declined"`` and an
        exception propagates unchanged.  Refs of wave participants are
        compared across the approval call; any change yields ``"stale"`` and
        writes nothing.
        """
        ladders, rules_norm, width, order, position = self._prepare_topology(
            ladders, rules, width
        )
        if approve is not None and not callable(approve):
            raise ValueError('approve must be callable or None')
        wave_names = self._normalize_wave(wave, ladders, width)
        goal = tuple(len(ladders[name]) - 1 for name in order)

        with self._serial_advance_lock():
            # Recover any wave left unfinished by a killed publisher first.
            self._converge_journal()

            refs = self._read_deploy_refs()
            current = self._current_indices(ladders, order, refs)

            if not self._rules_hold(current, position, rules_norm):
                return UNSAFE

            next_state = list(current)
            for name in wave_names:
                index = position[name]
                if next_state[index] >= len(ladders[name]) - 1:
                    raise ValueError(
                        f'wave {wave_names!r} advances {name!r} past its ladder top'
                    )
                next_state[index] += 1
            next_state = tuple(next_state)

            if not self._rules_hold(next_state, position, rules_norm):
                return UNSAFE

            # The next combination must still be able to reach every top.
            if self._search_plan(
                next_state, goal, order, position, rules_norm, width, ladders
            ) is None:
                return STRANDED

            if approve is not None:
                before = {name: refs[name] for name in wave_names}
                # Approval runs with the advance lock held; other processes may
                # still write through the original Promoter during this window.
                decision = approve(wave_names)
                if not decision:
                    return DECLINED

                after_refs = self._read_deploy_refs()
                for name in wave_names:
                    if after_refs.get(name) != before[name]:
                        # A participating ref moved during approval; never write.
                        return STALE
                refs = after_refs
                current = self._current_indices(ladders, order, refs)

                # Non-participating refs may have moved during approval too;
                # re-run the compatibility and viability gates on the fresh state.
                if not self._rules_hold(current, position, rules_norm):
                    return UNSAFE
                next_state = list(current)
                for name in wave_names:
                    next_state[position[name]] += 1
                next_state = tuple(next_state)
                if not self._rules_hold(next_state, position, rules_norm):
                    return UNSAFE
                if self._search_plan(
                    next_state, goal, order, position, rules_norm, width, ladders
                ) is None:
                    return STRANDED

            combo_before = {name: refs[name] for name in order}
            combo_after = dict(combo_before)
            new_by_name = {}
            old_by_name = {}
            for name in wave_names:
                index = position[name]
                old_oid = refs[name]
                new_oid = ladders[name][current[index] + 1]
                new_by_name[name] = new_oid
                old_by_name[name] = old_oid
                combo_after[name] = new_oid

            # Durable intent before the ref transaction: a kill at any point
            # leaves enough information for _converge_journal() to finish.
            journal = {
                'version': 1,
                'wave': list(wave_names),
                'old': dict(old_by_name),
                'new': dict(new_by_name),
                'combo_before': combo_before,
                'combo_after': combo_after,
            }
            _atomic_write_json(self._journal_path(), journal)

            self._transaction_update(new_by_name, old_by_name)

            final_refs = self._read_deploy_refs()
            for name, new_oid in new_by_name.items():
                if final_refs.get(name) != new_oid:
                    # The journal remains and the next advance converges.
                    raise Rejected(
                        f'wave transaction left {name!r} at '
                        f'{final_refs.get(name)!r}, expected {new_oid!r}'
                    )

            with contextlib.suppress(OSError):
                os.unlink(self._journal_path())
            return APPLIED


# ---------------------------------------------------------------------------
# Shared local release preflight checks and Git admission
# ---------------------------------------------------------------------------

#: A check short name is 1–64 ASCII letters, digits or hyphens.
PREFLIGHT_CHECK_NAME_RE = re.compile(r'[A-Za-z0-9-]{1,64}\Z')
#: One Preflight serves at most eight named checks.
MAX_PREFLIGHT_CHECKS = 8
#: At most 64 distinct ``(candidate, check)`` identities are ever admitted.
MAX_PREFLIGHT_IDENTITIES = 64
#: Concurrency slot range.
MIN_PREFLIGHT_SLOTS = 1
MAX_PREFLIGHT_SLOTS = 4

#: Durable state lives inside the trusted repository's Git directory.
PREFLIGHT_STATE_DIR = 'preflight'
PREFLIGHT_STATE_NAME = 'state.json'
PREFLIGHT_LOCK_NAME = 'state.lock'
PREFLIGHT_LAUNCH_DIR = 'launch'
PREFLIGHT_LOG_DIR = 'logs'
PREFLIGHT_WORKER_FLAG = '--preflight-worker'
#: How long the first starter waits for its detached reaper to confirm launch.
PREFLIGHT_LAUNCH_TIMEOUT = 30.0

#: Public ``start``/``status``/``publish`` outcomes.
PREFLIGHT_RUNNING = 'running'
PREFLIGHT_PASSED = 'passed'
PREFLIGHT_FAILED = 'failed'
PREFLIGHT_MISSING = 'missing'
PREFLIGHT_BUSY = 'busy'
PREFLIGHT_APPLIED = 'applied'


def _pid_is_alive(pid):
    """Return whether a process id currently exists (false for bad ids)."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # The process exists but is owned by another user.
        return True
    except OSError:
        return False
    return True


@contextlib.contextmanager
def _preflight_file_lock(lock_path):
    """Cross-process exclusive flock serialising preflight state updates."""
    lock_path = Path(lock_path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(lock_path, 'a+b')
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield handle
    finally:
        with contextlib.suppress(OSError):
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()


def _preflight_load_state(state_path):
    try:
        data = _read_json(state_path, None)
    except (ValueError, OSError):
        data = None
    if not isinstance(data, dict) or not isinstance(data.get('identities'), dict):
        return {'version': 1, 'identities': {}}
    return data


def _preflight_identity_key(target, check):
    # Unit separator cannot occur in a full hex id or a grammar-valid name.
    return target + '\x1f' + check


def _preflight_token(key):
    return hashlib.sha256(key.encode('utf-8')).hexdigest()


def _preflight_worker_update(state_dir, key, **changes):
    """Apply one atomic record update from a detached reaper worker."""
    state_dir = Path(state_dir)
    state_path = state_dir / PREFLIGHT_STATE_NAME
    with _preflight_file_lock(state_dir / PREFLIGHT_LOCK_NAME):
        state = _preflight_load_state(state_path)
        record = state['identities'].get(key)
        if not isinstance(record, dict):
            # The admitting starter always creates the record first; this
            # fallback keeps the worker's real result even if that vanished.
            record = {'target': None, 'check': None}
            state['identities'][key] = record
        record.update(changes)
        record['updated_at'] = time.time()
        _atomic_write_json(state_path, state)


def _preflight_worker_run(state_dir, check_name, executable, repo_abs, target):
    """Detached reaper: launch exactly the configured check and record its result.

    The check is started directly (no shell, no caller arguments) with its
    working directory set to the executable's directory and only the two
    required release variables added to the inherited environment.  This
    process is the check's parent and therefore can collect the real exit
    status; it is spawned in its own session so killing the dispatcher that
    called ``start`` cannot take the check or this reaper down.
    """
    key = _preflight_identity_key(target, check_name)
    state_dir = Path(state_dir)
    launch_dir = state_dir / PREFLIGHT_LAUNCH_DIR
    log_dir = state_dir / PREFLIGHT_LOG_DIR
    launch_dir.mkdir(parents=True, exist_ok=True)
    log_dir.mkdir(parents=True, exist_ok=True)
    token = _preflight_token(key)
    marker_path = launch_dir / f'{token}.json'
    check_log_path = log_dir / f'{token}.check.log'

    def write_marker(payload):
        _atomic_write_json(marker_path, payload)

    try:
        log_handle = open(check_log_path, 'ab')
    except OSError:
        log_handle = open(os.devnull, 'ab')

    environment = dict(os.environ)
    environment['RELEASE_REPO'] = repo_abs
    environment['RELEASE_COMMIT'] = target

    try:
        proc = subprocess.Popen(
            [executable],
            cwd=str(Path(executable).parent),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
        )
    except BaseException as exc:  # failure to start is a real failed result
        with contextlib.suppress(OSError):
            log_handle.close()
        error = f'{type(exc).__name__}: {exc}'
        _preflight_worker_update(
            state_dir, key,
            target=target, check=check_name,
            state=PREFLIGHT_FAILED, launched=False,
            check_pid=None, worker_pid=os.getpid(), exit_code=None, error=error,
        )
        with contextlib.suppress(OSError):
            write_marker({'error': error})
        return

    try:
        _preflight_worker_update(
            state_dir, key,
            target=target, check=check_name,
            state=PREFLIGHT_RUNNING, launched=True,
            check_pid=proc.pid, worker_pid=os.getpid(), error=None,
        )
        # The marker is the starter's confirmation that the check exists.
        write_marker({'pid': proc.pid, 'worker_pid': os.getpid(), 'check': check_name})
        return_code = proc.wait()
    finally:
        with contextlib.suppress(OSError):
            log_handle.close()

    result_state = PREFLIGHT_PASSED if return_code == 0 else PREFLIGHT_FAILED
    _preflight_worker_update(
        state_dir, key,
        target=target, check=check_name,
        state=result_state,
        exit_code=return_code,
        error=None if return_code == 0 else f'check exited with code {return_code}',
        finished_at=time.time(),
    )


def _preflight_worker_main(argv):
    # argv: <state_dir> <check_name> <executable> <repo_abs> <target>
    if len(argv) != 5:
        raise SystemExit(f'usage: promotion.py {PREFLIGHT_WORKER_FLAG} '
                         '<state_dir> <check> <exe> <repo> <target>')
    state_dir, check_name, executable, repo_abs, target = argv
    _preflight_worker_run(state_dir, check_name, executable, repo_abs, target)


class Preflight:
    """Shared, restartable local release checks for one trusted Git repository.

    A *check* is one named, caller-authorised local executable mapped in
    ``checks`` (1–8 short names of ``[A-Za-z0-9-]{1,64}`` to absolute paths
    outside the repository).  ``slots`` (1–4) bounds the number of checks
    actually running at once across every process sharing this repository.

    Every admitted ``(target_commit, check_name)`` identity is recorded in
    ``<git-dir>/preflight/state.json`` and executed at most once: a detached
    reaper launches the configured program directly with ``RELEASE_REPO`` and
    ``RELEASE_COMMIT``, records the real exit status and returns the slot when
    the check exits.  Results survive the death of the calling process and a
    reopened :class:`Preflight` never starts the same identity again.
    """

    def __init__(self, repository, checks, slots):
        try:
            repository_text = os.fspath(repository)
        except TypeError as exc:
            raise ValueError('repository must be a path to a Git repository') from exc
        if not isinstance(repository_text, str) or not repository_text:
            raise ValueError('repository must be a non-empty path string')
        self.repository = Path(os.path.abspath(repository_text))

        if isinstance(slots, bool) or not isinstance(slots, int):
            raise ValueError('slots must be an integer in 1..4')
        if not MIN_PREFLIGHT_SLOTS <= slots <= MAX_PREFLIGHT_SLOTS:
            raise ValueError('slots must be an integer in 1..4')
        self.slots = slots

        if not isinstance(checks, Mapping):
            raise ValueError('checks must be a mapping of short name to executable path')
        if not 1 <= len(checks) <= MAX_PREFLIGHT_CHECKS:
            raise ValueError(f'checks must map 1–{MAX_PREFLIGHT_CHECKS} short names')

        normalised = {}
        for name, executable in checks.items():
            if not isinstance(name, str) or PREFLIGHT_CHECK_NAME_RE.fullmatch(name) is None:
                raise ValueError(
                    f'invalid check short name {name!r}: '
                    'must be 1–64 ASCII letters, digits or hyphens'
                )
            try:
                executable_text = os.fspath(executable)
            except TypeError as exc:
                raise ValueError(
                    f'check {name!r} executable must be an absolute path string'
                ) from exc
            if not isinstance(executable_text, str) or not executable_text:
                raise ValueError(f'check {name!r} executable must be a non-empty path string')
            if '\x00' in executable_text or not os.path.isabs(executable_text):
                raise ValueError(
                    f'check {name!r} executable must be an absolute path to a local program'
                )
            normalised[name] = executable_text
        self.checks = normalised

        self._state_dir = None
        self._promoter = Promoter(self.repository)

    # ------------------------------------------------------------- state dir

    def _state_directory(self):
        if self._state_dir is None:
            proc = subprocess.run(
                ['git', '-C', str(self.repository), 'rev-parse', '--absolute-git-dir'],
                capture_output=True, text=True, timeout=10,
            )
            if proc.returncode != 0:
                detail = (proc.stderr or proc.stdout or '').strip()
                raise ValueError(
                    f'{self.repository} is not a usable Git repository: {detail}'
                )
            directory = Path(proc.stdout.strip()) / PREFLIGHT_STATE_DIR
            (directory / PREFLIGHT_LAUNCH_DIR).mkdir(parents=True, exist_ok=True)
            (directory / PREFLIGHT_LOG_DIR).mkdir(parents=True, exist_ok=True)
            self._state_dir = directory
        return self._state_dir

    @staticmethod
    def _key(target, check):
        return _preflight_identity_key(target, check)

    @staticmethod
    def _validate_identity(target, check):
        if not isinstance(target, str) or SHA.fullmatch(target) is None:
            raise ValueError('target must be a full 40- or 64-hex Git commit id')
        if not isinstance(check, str) or PREFLIGHT_CHECK_NAME_RE.fullmatch(check) is None:
            raise ValueError(
                'check short name must be 1–64 ASCII letters, digits or hyphens'
            )
        return target, check

    def _require_existing_commit(self, target):
        proc = subprocess.run(
            ['git', '-C', str(self.repository), 'cat-file', '-t', target],
            capture_output=True, text=True, timeout=5,
        )
        if proc.returncode != 0 or proc.stdout.strip() != 'commit':
            raise ValueError(
                f'preflight candidate {target} is not an existing commit in {self.repository}'
            )

    @staticmethod
    def _reconcile_locked(state):
        """Close records whose reaper and check both vanished without a result.

        A still-alive reaper owns the result transition; a still-alive check
        keeps its slot.  Only the unrecoverable double-death case is resolved
        here, and it is recorded as failure so admission never publishes on an
        unobserved outcome and no slot leaks.
        """
        changed = False
        for record in state['identities'].values():
            if not isinstance(record, dict) or record.get('state') != PREFLIGHT_RUNNING:
                continue
            if not record.get('launched'):
                # The admitting process is still inside its launch handoff.
                continue
            check_alive = _pid_is_alive(record.get('check_pid'))
            worker_alive = _pid_is_alive(record.get('worker_pid'))
            if not check_alive and not worker_alive:
                record['state'] = PREFLIGHT_FAILED
                record['error'] = 'check process ended before its result was recorded'
                record['updated_at'] = time.time()
                changed = True
        return changed

    @staticmethod
    def _running_count(state):
        return sum(
            1 for record in state['identities'].values()
            if isinstance(record, dict) and record.get('state') == PREFLIGHT_RUNNING
        )

    # ----------------------------------------------------------------- start

    def start(self, target, check, *, started=None):
        """Admit ``(target, check)`` and run its check once.

        Returns ``'running'`` for a first acceptance or an existing running
        identity, ``'passed'``/``'failed'`` on replay of a finished identity,
        or ``'busy'`` when all slots are occupied (the new identity is not
        registered and may be retried).  ``started`` is invoked exactly once
        by the first starter after the check process is confirmed launched and
        before this call returns; any exception it raises propagates unchanged.
        """
        self._validate_identity(target, check)
        if check not in self.checks:
            raise ValueError(f'unknown check short name: {check!r}')
        if started is not None and not callable(started):
            raise ValueError('started must be callable or None')
        self._require_existing_commit(target)

        key = self._key(target, check)
        state_dir = self._state_directory()
        state_path = state_dir / PREFLIGHT_STATE_NAME

        launch_worker = False
        invoke_callback = False

        with _preflight_file_lock(state_dir / PREFLIGHT_LOCK_NAME):
            state = _preflight_load_state(state_path)
            changed = self._reconcile_locked(state)
            existing = state['identities'].get(key)

            if isinstance(existing, dict):
                current = existing.get('state')
                if current == PREFLIGHT_PASSED or current == PREFLIGHT_FAILED:
                    if changed:
                        _atomic_write_json(state_path, state)
                    return current
                # Any already-registered running identity is executed exactly
                # once; its detached reaper (or reconciliation) owns completion.
                if changed:
                    _atomic_write_json(state_path, state)
                return PREFLIGHT_RUNNING

            if len(state['identities']) >= MAX_PREFLIGHT_IDENTITIES:
                if changed:
                    _atomic_write_json(state_path, state)
                raise ValueError(
                    f'at most {MAX_PREFLIGHT_IDENTITIES} distinct preflight '
                    'identities may be admitted for one repository state'
                )

            if self._running_count(state) >= self.slots:
                # Busy: do not register the identity and do not count it.
                if changed:
                    _atomic_write_json(state_path, state)
                return PREFLIGHT_BUSY

            now = time.time()
            state['identities'][key] = {
                'target': target,
                'check': check,
                'state': PREFLIGHT_RUNNING,
                'launched': False,
                'starter_pid': os.getpid(),
                'check_pid': None,
                'worker_pid': None,
                'exit_code': None,
                'error': None,
                'created_at': now,
                'updated_at': now,
            }
            _atomic_write_json(state_path, state)
            launch_worker = True
            invoke_callback = started is not None

        if not launch_worker:
            return PREFLIGHT_RUNNING

        marker = self._spawn_and_confirm(state_dir, key, check, target)
        if marker.get('pid') is not None:
            # The check is genuinely running.  The callback runs in the first
            # starter only; if it raises, the exception reaches the caller
            # while the detached check and reaper continue to completion.
            if invoke_callback:
                started(target, check)
            return PREFLIGHT_RUNNING

        if marker.get('error') is not None:
            # The reaper recorded an authoritative failed result; the first
            # acceptance itself still reports running, observable via status.
            return PREFLIGHT_RUNNING

        raise RuntimeError('preflight check launch was not confirmed within the timeout')

    def _spawn_and_confirm(self, state_dir, key, check, target):
        """Spawn the detached reaper and wait for its launch marker."""
        token = _preflight_token(key)
        marker_path = state_dir / PREFLIGHT_LAUNCH_DIR / f'{token}.json'
        worker_log_path = state_dir / PREFLIGHT_LOG_DIR / f'worker-{token}.log'

        try:
            worker_log = open(worker_log_path, 'ab')
        except OSError:
            worker_log = open(os.devnull, 'ab')
        command = [
            sys.executable, '-B', str(Path(__file__).resolve()),
            PREFLIGHT_WORKER_FLAG,
            str(state_dir), check,
            self.checks[check], str(self.repository), target,
        ]
        try:
            worker_proc = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=worker_log,
                start_new_session=True,
                close_fds=True,
            )
        finally:
            with contextlib.suppress(OSError):
                worker_log.close()
        # The detached reaper owns the check's real exit status.  This daemon
        # thread only reaps the reaper process itself in long-lived callers so
        # it does not become a zombie or trigger a ResourceWarning; it never
        # waits on or signals the check.
        threading.Thread(
            target=worker_proc.wait, name='preflight-worker-reap', daemon=True,
        ).start()

        deadline = time.monotonic() + PREFLIGHT_LAUNCH_TIMEOUT
        while True:
            try:
                marker = json.loads(marker_path.read_text(encoding='utf-8'))
                if isinstance(marker, dict):
                    return marker
            except FileNotFoundError:
                pass
            except (ValueError, OSError):
                pass
            if time.monotonic() >= deadline:
                return {}
            time.sleep(0.01)

    # --------------------------------------------------------------- status

    def status(self, target, check):
        """Return ``running``, ``passed``, ``failed`` or ``missing``."""
        self._validate_identity(target, check)
        key = self._key(target, check)
        state_dir = self._state_directory()
        state_path = state_dir / PREFLIGHT_STATE_NAME
        with _preflight_file_lock(state_dir / PREFLIGHT_LOCK_NAME):
            state = _preflight_load_state(state_path)
            if self._reconcile_locked(state):
                _atomic_write_json(state_path, state)
            record = state['identities'].get(key)
            if not isinstance(record, dict):
                return PREFLIGHT_MISSING
            result = record.get('state')
            if result in (PREFLIGHT_RUNNING, PREFLIGHT_PASSED, PREFLIGHT_FAILED):
                return result
            return PREFLIGHT_MISSING

    # -------------------------------------------------------------- publish

    def publish(self, ref, expected, target, check):
        """Promote ``ref`` through :meth:`Promoter.promote` only after a pass.

        Returns ``'missing'`` when the identity was never admitted,
        ``'running'`` while its check is unfinished and ``'failed'`` when the
        check did not pass; none of those move the ref.  On a passed identity
        the original lineage and compare-and-swap rules apply unchanged and
        ``'applied'`` is returned; :class:`Rejected` (and the original input
        ``ValueError`` cases) propagate to the caller.
        """
        result = self.status(target, check)
        if result == PREFLIGHT_MISSING:
            return PREFLIGHT_MISSING
        if result == PREFLIGHT_RUNNING:
            return PREFLIGHT_RUNNING
        if result == PREFLIGHT_FAILED:
            return PREFLIGHT_FAILED
        self._promoter.promote(ref, expected, target)
        return PREFLIGHT_APPLIED


# ---------------------------------------------------------------------------
# Long-lived connection migration between published generations
# ---------------------------------------------------------------------------

#: At most 32 simultaneous TCP sessions through one LiveSwitch.
LIVE_MAX_CONNECTIONS = 32
#: Session names are 1–64 ASCII letters, digits or hyphens.
LIVE_NAME_RE = re.compile(r'[A-Za-z0-9-]{1,64}\Z')
#: A request/response frame content is at most 4096 bytes (newline excluded).
LIVE_MAX_FRAME = 4096
#: A handle state is at most 4096 bytes.
LIVE_MAX_STATE = 4096
#: A handle response is at most 4096 bytes.
LIVE_MAX_RESPONSE = 4096
#: Unix worker listen backlog.
LIVE_WORKER_BACKLOG = 64
#: Private frontend<->worker control messages never exceed this.
_LIVE_INTERNAL_LIMIT = 1 << 20

_LIVE_MSG_HELLO = 0x01
_LIVE_MSG_REQUEST = 0x02
_LIVE_MSG_RESUME = 0x03
_LIVE_MSG_RESPONSE = 0x80
_LIVE_MSG_RESUME_RESULT = 0x81
_LIVE_MSG_ERROR = 0x82

#: switch() result values.
LIVE_MOVED = 'moved'
LIVE_RETAINED = 'retained'


class _LiveProtocolError(Exception):
    """A peer violated the private frontend/worker framing."""


def _live_send(sock, tag, payload=b''):
    sock.sendall(struct.pack('>I', len(payload) + 1) + bytes((tag,)) + payload)


def _live_recv_exact(sock, size):
    pieces = []
    remaining = size
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError('live worker connection closed mid-message')
        pieces.append(chunk)
        remaining -= len(chunk)
    return b''.join(pieces)


def _live_recv_message(sock):
    header = _live_recv_exact(sock, 4)
    (length,) = struct.unpack('>I', header)
    if length < 1 or length > _LIVE_INTERNAL_LIMIT:
        raise _LiveProtocolError(f'invalid internal message length {length}')
    body = _live_recv_exact(sock, length)
    return body[0], body[1:]


def _live_encode_two(left, right):
    """Encode two byte strings with uint32 length prefixes."""
    return (
        struct.pack('>I', len(left)) + bytes(left)
        + struct.pack('>I', len(right)) + bytes(right)
    )


def _live_decode_two(payload):
    pos = 0
    if len(payload) < 4:
        raise _LiveProtocolError('truncated two-field payload')
    (left_len,) = struct.unpack_from('>I', payload, pos)
    pos += 4
    if len(payload) < pos + left_len + 4:
        raise _LiveProtocolError('truncated first field')
    left = payload[pos:pos + left_len]
    pos += left_len
    (right_len,) = struct.unpack_from('>I', payload, pos)
    pos += 4
    if len(payload) < pos + right_len:
        raise _LiveProtocolError('truncated second field')
    right = payload[pos:pos + right_len]
    if len(right) != right_len:
        raise _LiveProtocolError('inconsistent field length')
    return left, right


def _live_encode_resume(name, state):
    name_bytes = name.encode('ascii')
    if len(name_bytes) > 255:
        raise ValueError('session name is too long for the resume handshake')
    return (
        bytes((len(name_bytes),)) + name_bytes
        + struct.pack('>I', len(state)) + bytes(state)
    )


def _live_decode_resume(payload):
    if not payload:
        raise _LiveProtocolError('empty resume payload')
    name_len = payload[0]
    pos = 1
    if len(payload) < pos + name_len + 4:
        raise _LiveProtocolError('truncated resume name')
    name = payload[pos:pos + name_len].decode('ascii')
    pos += name_len
    (state_len,) = struct.unpack_from('>I', payload, pos)
    pos += 4
    state = payload[pos:pos + state_len]
    if len(state) != state_len:
        raise _LiveProtocolError('truncated resume state')
    return name, state


class _WorkerTunnel:
    """One ordered, dedicated Unix-socket tunnel for one TCP session."""

    def __init__(self, sock):
        self.sock = sock

    @classmethod
    def connect(cls, endpoint):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.connect(os.fspath(endpoint))
        except BaseException:
            with contextlib.suppress(OSError):
                sock.close()
            raise
        return cls(sock)

    def hello(self, name_bytes):
        _live_send(self.sock, _LIVE_MSG_HELLO, name_bytes)

    def request(self, frame):
        _live_send(self.sock, _LIVE_MSG_REQUEST, frame)
        tag, payload = _live_recv_message(self.sock)
        if tag == _LIVE_MSG_ERROR:
            detail = payload.decode('utf-8', 'replace')
            raise RuntimeError(f'live worker handle failed: {detail}')
        if tag != _LIVE_MSG_RESPONSE:
            raise _LiveProtocolError(f'unexpected worker message tag {tag:#x}')
        return _live_decode_two(payload)

    def resume(self, name, state):
        _live_send(self.sock, _LIVE_MSG_RESUME, _live_encode_resume(name, state))
        tag, payload = _live_recv_message(self.sock)
        if tag == _LIVE_MSG_ERROR:
            detail = payload.decode('utf-8', 'replace')
            raise RuntimeError(f'live worker resume failed: {detail}')
        if tag != _LIVE_MSG_RESUME_RESULT or len(payload) != 1:
            raise _LiveProtocolError('invalid resume result message')
        return payload[0] == 1

    def close(self):
        # shutdown first so a thread blocked in recv() on this tunnel wakes.
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            self.sock.close()


def _serve_worker_tunnel(conn, handle, resume):
    """Worker side of one session tunnel; each tunnel has its own thread."""
    name = None
    state = b''
    try:
        while True:
            tag, payload = _live_recv_message(conn)
            if tag == _LIVE_MSG_HELLO:
                try:
                    name = payload.decode('ascii')
                except UnicodeDecodeError as exc:
                    raise _LiveProtocolError('session name is not ASCII') from exc
                if LIVE_NAME_RE.fullmatch(name) is None:
                    raise _LiveProtocolError(f'invalid session name {name!r}')
                state = b''
            elif tag == _LIVE_MSG_RESUME:
                name, state_in = _live_decode_resume(payload)
                if LIVE_NAME_RE.fullmatch(name) is None:
                    raise _LiveProtocolError(f'invalid session name {name!r}')
                # resume is a migration probe, never a request and never logged
                # as one by the caller's handle accounting.
                decision = bool(resume(name, state_in))
                _live_send(
                    conn, _LIVE_MSG_RESUME_RESULT,
                    b'\x01' if decision else b'\x00',
                )
                if not decision:
                    return
                # Accepted: this tunnel now continues the session with the
                # exact state the frontend carried after the old generation's
                # last completed request.
                state = bytes(state_in)
            elif tag == _LIVE_MSG_REQUEST:
                if name is None:
                    raise _LiveProtocolError('request before session hello')
                if len(payload) > LIVE_MAX_FRAME:
                    raise _LiveProtocolError('request frame exceeds 4096 bytes')
                new_state, response = handle(name, state, payload)
                new_state = bytes(new_state)
                response = bytes(response)
                if len(new_state) > LIVE_MAX_STATE:
                    raise ValueError('handle state exceeds 4096 bytes')
                if len(response) > LIVE_MAX_RESPONSE:
                    raise ValueError('handle response exceeds 4096 bytes')
                state = new_state
                _live_send(conn, _LIVE_MSG_RESPONSE, _live_encode_two(state, response))
            else:
                raise _LiveProtocolError(f'unknown frontend message tag {tag:#x}')
    except (OSError, ConnectionError):
        # The frontend closed the tunnel (migration, close or client gone).
        pass
    except Exception:
        traceback.print_exc()
        with contextlib.suppress(OSError):
            detail = traceback.format_exc().encode('utf-8', 'replace')
            _live_send(conn, _LIVE_MSG_ERROR, detail[:_LIVE_INTERNAL_LIMIT - 1])
    finally:
        with contextlib.suppress(OSError):
            conn.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            conn.close()


def _unix_endpoint_unusable(path):
    """True when no worker is listening at ``path`` (stale socket file)."""
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.connect(path)
    except OSError:
        return True
    else:
        # Something answered; it is a live endpoint, never steal its path.
        probe.close()
        return False


def serve_worker(endpoint, handle, resume):
    """Block as one generation's Unix-socket service.

    ``endpoint`` is the private Unix socket path to bind and listen on.
    Every accepted frontend tunnel runs in its own daemon thread and speaks
    the private framed protocol: a session starts with its name and empty
    state, each request invokes ``handle(name, state, frame)`` which returns
    ``(new_state, response)`` (both bytes of at most 4096), and a migration
    tunnel sends the carried old state through ``resume(name, state)``; a
    true result adopts that state on the tunnel, false closes the probe so
    the session stays with its previous generation.

    The caller starts this entry in a process (or thread) and ends it when
    the generation is retired.
    """
    endpoint_text = os.fspath(endpoint)
    if not isinstance(endpoint_text, str) or not endpoint_text:
        raise ValueError('endpoint must be a non-empty Unix socket path')
    if '\x00' in endpoint_text:
        raise ValueError('endpoint path must not contain NUL bytes')
    if not callable(handle) or not callable(resume):
        raise ValueError('handle and resume must be callable')

    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        try:
            server.bind(endpoint_text)
        except OSError:
            if os.path.exists(endpoint_text) and _unix_endpoint_unusable(endpoint_text):
                with contextlib.suppress(OSError):
                    os.unlink(endpoint_text)
                server.bind(endpoint_text)
            else:
                raise
        server.listen(LIVE_WORKER_BACKLOG)
        with contextlib.suppress(OSError):
            # Trusted local same-user processes only; keep the socket private.
            os.chmod(endpoint_text, 0o600)
    except BaseException:
        server.close()
        raise

    try:
        while True:
            try:
                conn, _peer = server.accept()
            except OSError:
                # The listening socket was closed out from under the loop.
                return
            thread = threading.Thread(
                target=_serve_worker_tunnel,
                args=(conn, handle, resume),
                name='live-worker-tunnel',
                daemon=True,
            )
            thread.start()
    finally:
        with contextlib.suppress(OSError):
            server.close()


class _LiveSession:
    """One accepted TCP connection and its reassembly/ordering state."""

    __slots__ = (
        'sid', 'sock', 'thread', 'name', 'buf', 'state', 'turn',
        'tunnel', 'owner_endpoint', 'alive',
    )

    def __init__(self, sid, sock, owner_endpoint):
        self.sid = sid
        self.sock = sock
        self.thread = None
        self.name = None
        self.buf = bytearray()
        # State after the last request fully processed on this connection.
        self.state = b''
        # Held for the whole request dispatch (upstream round trip plus the
        # TCP response write); switch() takes it to reach a quiescent point.
        self.turn = threading.Lock()
        self.tunnel = None
        self.owner_endpoint = owner_endpoint
        self.alive = True

    def close_endpoints(self):
        self.alive = False
        with contextlib.suppress(OSError):
            self.sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            self.sock.close()
        tunnel = self.tunnel
        if tunnel is not None:
            tunnel.close()


def _extract_line(buf, limit):
    """Remove and return the next ``\\n``-delimited record.

    Returns ``None`` when no complete record is buffered yet.  Raises
    :class:`_LiveProtocolError` when the accumulating line exceeds ``limit``
    before its newline, keeping buffering bounded.
    """
    newline = buf.find(b'\n')
    if newline < 0:
        if len(buf) > limit:
            raise _LiveProtocolError('line exceeds the configured maximum length')
        return None
    record = bytes(buf[:newline])
    del buf[:newline + 1]
    if len(record) > limit:
        raise _LiveProtocolError('line exceeds the configured maximum length')
    return record


class LiveSwitch:
    """Front door that migrates live TCP sessions between worker generations.

    Parameters:
        repository: trusted local Git repository managing ``ref``.
        ref: the deployment ref whose real commit the old worker was built
            from; it is read once at construction and again by
            :meth:`switch`.
        listener: an already bound and listening TCP ``socket.socket``
            (loopback); ``serve`` drives its accept loop.
        endpoint: the private Unix socket path of the already-ready old
            generation :func:`serve_worker`.

    The class is thread-safe: :meth:`serve` runs the accept/session machinery
    (typically on its own thread) while :meth:`switch` may run on another
    thread, and ``close`` may be called from anywhere.
    """

    def __init__(self, repository, ref, listener, endpoint):
        self.repository = Path(os.fspath(repository))
        self.ref = _validate_ref(ref)
        if not isinstance(listener, socket.socket):
            raise ValueError('listener must be a listening socket.socket')
        if listener.type != socket.SOCK_STREAM:
            raise ValueError('listener must be a TCP (SOCK_STREAM) socket')
        endpoint_text = os.fspath(endpoint)
        if not isinstance(endpoint_text, str) or not endpoint_text or '\x00' in endpoint_text:
            raise ValueError('endpoint must be a non-empty Unix socket path')
        self._old_endpoint = endpoint_text

        self._promoter = Promoter(self.repository)
        # The old worker corresponds to the commit the real ref points at
        # when LiveSwitch is constructed.
        self.old_commit = self._promoter.read(self.ref)

        self._listener = listener
        self._closing = threading.Event()
        self._registry_lock = threading.RLock()
        self._all_sessions = set()
        self._by_name = {}
        self._routing_endpoint = endpoint_text
        self._sid_counter = 0
        self._sid_lock = threading.Lock()
        self._switch_guard = threading.Lock()
        self._selector = None

    # ------------------------------------------------------------- serving

    def serve(self):
        """Run the accept loop until :meth:`close`; blocks the caller."""
        listener = self._listener
        with contextlib.suppress(OSError):
            listener.setblocking(False)
        selector = selectors.DefaultSelector()
        self._selector = selector
        selector.register(listener, selectors.EVENT_READ)
        try:
            while not self._closing.is_set():
                try:
                    events = selector.select(timeout=0.2)
                except OSError:
                    if self._closing.is_set():
                        break
                    raise
                for key, _mask in events:
                    if key.fileobj is not listener:
                        continue
                    while True:
                        try:
                            conn, _peer = listener.accept()
                        except BlockingIOError:
                            break
                        except OSError:
                            break
                        self._admit(conn)
        finally:
            with contextlib.suppress(OSError):
                selector.close()
            self._selector = None

    def _next_sid(self):
        with self._sid_lock:
            self._sid_counter += 1
            return self._sid_counter

    def _admit(self, conn):
        with self._registry_lock:
            if self._closing.is_set() or len(self._all_sessions) >= LIVE_MAX_CONNECTIONS:
                # Cap reached (or shutting down): refuse the new TCP connection
                # immediately.  The kernel may already have completed the
                # handshake, but no session is registered or served.
                with contextlib.suppress(OSError):
                    conn.close()
                return
            session = _LiveSession(self._next_sid(), conn, self._routing_endpoint)
            self._all_sessions.add(session)
        thread = threading.Thread(
            target=self._session_main, args=(session,),
            name=f'live-tcp-{session.sid}', daemon=True,
        )
        session.thread = thread
        thread.start()

    def _bind_name(self, session, name):
        with self._registry_lock:
            if self._closing.is_set():
                return False
            if name in self._by_name:
                return False
            self._by_name[name] = session
            session.name = name
            # Connections that complete their first line after a switch has
            # started belong to the target generation.
            session.owner_endpoint = self._routing_endpoint
            return True

    def _drop_session(self, session):
        with self._registry_lock:
            self._all_sessions.discard(session)
            if session.name is not None and self._by_name.get(session.name) is session:
                del self._by_name[session.name]
        session.alive = False

    def _session_main(self, session):
        try:
            while not self._closing.is_set():
                try:
                    chunk = session.sock.recv(65536)
                except OSError:
                    break
                if not chunk:
                    break
                session.buf.extend(chunk)
                self._drain_buffer(session)
        except _LiveProtocolError:
            # Invalid framing or an over-long line: the contract only covers
            # valid input, so closing the offending connection is sufficient.
            pass
        except Exception:
            traceback.print_exc()
        finally:
            self._drop_session(session)
            session.close_endpoints()

    def _drain_buffer(self, session):
        while True:
            if session.name is None:
                name_bytes = _extract_line(session.buf, 64)
                if name_bytes is None:
                    return
                try:
                    name = name_bytes.decode('ascii')
                except UnicodeDecodeError as exc:
                    raise _LiveProtocolError('session name is not ASCII') from exc
                if LIVE_NAME_RE.fullmatch(name) is None:
                    raise _LiveProtocolError(f'invalid session name {name!r}')
                if not self._bind_name(session, name):
                    # Duplicate name among current connections (or closing).
                    raise _LiveProtocolError(f'duplicate session name {name!r}')
            frame = _extract_line(session.buf, LIVE_MAX_FRAME)
            if frame is None:
                return
            self._dispatch(session, frame)

    def _dispatch(self, session, frame):
        # Serialise the whole request cycle per connection so state updates
        # and responses stay in TCP stream order and switch() observes a
        # quiescent boundary after the last completed request.
        with session.turn:
            if self._closing.is_set() or not session.alive:
                return
            tunnel = session.tunnel
            if tunnel is None:
                tunnel = _WorkerTunnel.connect(session.owner_endpoint)
                tunnel.hello(session.name.encode('ascii'))
                session.tunnel = tunnel
            new_state, response = tunnel.request(frame)
            session.state = new_state
            session.sock.sendall(response + b'\n')

    # ------------------------------------------------------------- switch

    def switch(self, commit, endpoint):
        """Migrate every currently named, still-connected session.

        ``commit`` must equal the real commit the deployment ``ref`` points
        at right now (the ref is read afresh); otherwise :class:`Rejected`
        is raised and no routing changes.  ``endpoint`` is the ready Unix
        socket of the worker for that commit.

        Returns ``{session_name: 'moved' | 'retained'}`` for every identified
        session still connected when the decision is made.  At most one
        switch may be in progress at a time.
        """
        if isinstance(commit, bool) or not isinstance(commit, str) \
                or SHA.fullmatch(commit) is None:
            raise ValueError('commit must be a full 40- or 64-hex Git commit id')
        target = os.fspath(endpoint)
        if not isinstance(target, str) or not target or '\x00' in target:
            raise ValueError('endpoint must be a non-empty Unix socket path')

        if not self._switch_guard.acquire(blocking=False):
            raise RuntimeError('another LiveSwitch.switch call is in progress')
        try:
            real_commit = self._promoter.read(self.ref)
            if commit != real_commit:
                raise Rejected(
                    f'switch target {commit[:12]} does not match the real ref '
                    f'{self.ref}={real_commit[:12]}'
                )

            with self._registry_lock:
                # New first-line handshakes from this instant route to the
                # target; the snapshot below is the pre-switch population.
                # Sorting makes the migration order deterministic while each
                # session's data plane stays independent (per-session threads
                # and locks), so traffic on already-decided or not-yet-visited
                # sessions never waits on another session's migration.
                self._routing_endpoint = target
                snapshot = sorted(
                    (session for session in self._all_sessions
                     if session.name is not None and session.alive),
                    key=lambda session: session.name,
                )

            result = {}
            for session in snapshot:
                decision = self._migrate_session(session, target)
                if decision is not None:
                    result[session.name] = decision
            return result
        finally:
            self._switch_guard.release()

    def _migrate_session(self, session, target_endpoint):
        # Acquiring the per-session turn waits for any request already handed
        # to the old worker to finish (its response has been written and the
        # carried state updated).  Half frames never occupy the turn: they
        # remain in session.buf / the kernel socket buffer and travel with the
        # same session object regardless of the decision.
        with session.turn:
            if not session.alive or self._closing.is_set():
                return None
            carried_state = session.state

            probe = _WorkerTunnel.connect(target_endpoint)
            try:
                accepted = probe.resume(session.name, carried_state)
            except BaseException:
                probe.close()
                raise

            if accepted:
                old_tunnel = session.tunnel
                session.tunnel = probe
                session.owner_endpoint = target_endpoint
                # The target worker adopted exactly the carried state.
                session.state = carried_state
                if old_tunnel is not None:
                    old_tunnel.close()
                return LIVE_MOVED

            probe.close()
            # Rejected: keep the original tunnel (and its worker-side state),
            # the frontend state cache and every buffered/partial byte.
            return LIVE_RETAINED

    # -------------------------------------------------------------- close

    def close(self):
        """Stop accepting and close every TCP connection this switch owns."""
        self._closing.set()
        with contextlib.suppress(OSError):
            self._listener.close()
        with self._registry_lock:
            sessions = list(self._all_sessions)
        for session in sessions:
            session.close_endpoints()
        # Pump threads unblock via shutdown(); wait briefly for orderly exit.
        deadline = time.monotonic() + 2.0
        for session in sessions:
            thread = session.thread
            if thread is not None and thread.is_alive():
                thread.join(max(0.0, deadline - time.monotonic()))


# ---------------------------------------------------------------------------
# Pinpoint canary stop-loss for one regressing configuration file
# ---------------------------------------------------------------------------

#: An incident action name is 1–64 ASCII letters, digits or hyphens.
CANARY_ACTION_RE = re.compile(r'[A-Za-z0-9-]{1,64}\Z')
#: At most 128 matched probe pairs per judged round.
MAX_CANARY_PAIRS = 128
#: Durable CanaryGuard state lives inside the trusted repository's Git dir.
CANARY_STATE_DIR = 'canary-guard'
CANARY_STATE_NAME = 'state.json'
CANARY_LOCK_NAME = 'state.lock'
#: Reflog subject stamped by this guard so its own writes stay identifiable.
CANARY_REFLOG_PREFIX = 'canary-guard: '

#: Public judgement outcomes.
CANARY_INCOMPLETE = 'incomplete'
CANARY_REGRESSED = 'regressed'
CANARY_HEALTHY = 'healthy'
#: Public react outcomes (on top of the judgement outcomes above).
CANARY_APPLIED = 'applied'
CANARY_STALE = 'stale'
CANARY_CONFLICT = 'conflict'


def _is_full_oid(value):
    return isinstance(value, str) and SHA.fullmatch(value) is not None


class CanaryGuard:
    """Pinpoint stop-loss for a configuration file that regressed in canary.

    Parameters:
        repository: a trusted **non-bare** Git repository (a working tree is
            required so the deployment ref keeps a reflog and so a temporary
            index can be staged outside the real one).
        ref: the real deployment ref under ``refs/heads/deploy/`` that the
            normal publisher moves through the original
            :meth:`Promoter.promote`.
        path: the single repository-relative regular file a confirmed
            regression is allowed to restore; everything else is preserved.

    The guard never checks out, switches branches, touches the working tree or
    the real index, rewrites history, expires reflogs or deletes refs.  Its
    durable per-action state lives in ``<git-dir>/canary-guard/`` and is
    serialised across processes by an advisory lock, so a stop-loss process may
    be killed (even inside a Git hook or the ``before_apply`` callback) and a
    reopened guard converges on the same outcome for the same action name.
    """

    def __init__(self, repository, ref, path):
        try:
            repository_text = os.fspath(repository)
        except TypeError as exc:
            raise ValueError('repository must be a path to a Git repository') from exc
        if not isinstance(repository_text, str) or not repository_text:
            raise ValueError('repository must be a non-empty path string')
        self.repository = Path(os.path.abspath(repository_text))
        self.ref = _validate_ref(ref)
        self.path = _validate_repo_path(path)

        proc = subprocess.run(
            ['git', '-C', str(self.repository), 'rev-parse', '--is-bare-repository',
             '--absolute-git-dir'],
            capture_output=True, text=True, timeout=10,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or '').strip()
            raise ValueError(
                f'{self.repository} is not a usable Git repository: {detail}'
            )
        lines = proc.stdout.splitlines()
        if len(lines) >= 2 and lines[0].strip() == 'true':
            raise ValueError('CanaryGuard requires a trusted non-bare repository')
        self._git_dir = Path(lines[-1].strip())
        self._promoter = Promoter(self.repository)

    # ------------------------------------------------------------- git helpers

    def _run_git(self, *args, input_bytes=None, env=None):
        # No timeout: a launched Git command (for example one paused inside a
        # reference-transaction hook) must be allowed to finish on its own;
        # the stop-loss process may be killed and reopened while it runs.
        return subprocess.run(
            ['git', '-C', str(self.repository), *args],
            input=input_bytes,
            capture_output=True,
            env=env,
        )

    def _require_commit(self, oid):
        if not _is_full_oid(oid):
            raise ValueError('expected a full Git commit id')
        proc = self._run_git('cat-file', '-t', oid)
        object_type = proc.stdout.decode('ascii', 'replace').strip()
        if proc.returncode != 0 or object_type != 'commit':
            raise ValueError(f'{oid} is not an existing commit')
        return oid

    def _is_ancestor(self, older, newer):
        """True when ``older`` is an ancestor of ``newer`` (distinct commits)."""
        proc = self._run_git('merge-base', '--is-ancestor', older, newer)
        if proc.returncode == 1:
            return False
        if proc.returncode != 0:
            detail = proc.stderr.decode('utf-8', 'replace').strip()
            raise Rejected(f'cannot verify commit lineage: {detail}')
        return True

    def _read_head(self):
        """Read the real deployment ref; Rejected propagates when it is absent."""
        return self._promoter.read(self.ref)

    def _ls_tree_entry(self, commit, path):
        """Return ``(mode, type, oid)`` for an exact path, or three Nones."""
        return self._promoter._ls_tree_regular_file(commit, path)

    def _regular_file_entry(self, commit, path):
        mode, object_type, object_sha = self._ls_tree_entry(commit, path)
        if mode is None or not mode.startswith('100') or object_type != 'blob':
            return None
        return mode, object_sha

    # ------------------------------------------------------------- state dir

    def _state_directory(self):
        directory = self._git_dir / CANARY_STATE_DIR
        directory.mkdir(parents=True, exist_ok=True)
        return directory

    def _state_path(self):
        return self._state_directory() / CANARY_STATE_NAME

    def _load_state(self):
        data = _read_json(self._state_path(), None)
        if not isinstance(data, dict) or not isinstance(data.get('actions'), dict):
            return {'version': 1, 'actions': {}}
        return data

    def _save_state(self, state):
        _atomic_write_json(self._state_path(), state)

    @contextlib.contextmanager
    def _state_lock(self):
        handle = open(self._state_directory() / CANARY_LOCK_NAME, 'a+b')
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()

    # ------------------------------------------------------------------ judge

    def _validate_round(self, base, trial, pairs, reports):
        """Validate every argument and return normalised pairs/reports."""
        self._require_commit(base)
        self._require_commit(trial)
        if base == trial:
            raise ValueError('base and trial must be distinct commits')
        if not self._is_ancestor(base, trial):
            raise ValueError('base must be an ancestor of trial')

        if isinstance(pairs, (str, bytes)) or not isinstance(pairs, Sequence):
            raise ValueError('pairs must be a sequence of (old, canary) request pairs')
        pair_list = list(pairs)
        if not 1 <= len(pair_list) <= MAX_CANARY_PAIRS:
            raise ValueError(f'pairs must contain 1–{MAX_CANARY_PAIRS} entries')
        normalised_pairs = []
        known_requests = set()
        for pair in pair_list:
            if isinstance(pair, (str, bytes)) or not isinstance(pair, Sequence) \
                    or len(pair) != 2:
                raise ValueError('each pair must be a (old_request, canary_request) pair')
            old_id, canary_id = pair
            if isinstance(old_id, bool) or isinstance(canary_id, bool) \
                    or not isinstance(old_id, int) or not isinstance(canary_id, int) \
                    or old_id <= 0 or canary_id <= 0:
                raise ValueError('request ids must be distinct positive integers')
            if old_id in known_requests or canary_id in known_requests:
                raise ValueError('request ids must be distinct within one round')
            known_requests.add(old_id)
            known_requests.add(canary_id)
            normalised_pairs.append((old_id, canary_id))

        if isinstance(reports, (str, bytes)) or not isinstance(reports, Sequence):
            raise ValueError('reports must be a sequence of (request, commit, success)')
        observed = {}
        for report in reports:
            if isinstance(report, (str, bytes)) or not isinstance(report, Sequence) \
                    or len(report) != 3:
                raise ValueError('each report must be a (request, commit, success) triple')
            request_id, served_commit, success = report
            if isinstance(request_id, bool) or not isinstance(request_id, int) \
                    or request_id <= 0:
                raise ValueError('report request ids must be positive integers')
            if request_id not in known_requests:
                raise ValueError(f'unknown request id in reports: {request_id}')
            if not _is_full_oid(served_commit):
                raise ValueError('the served commit must be a full Git object id')
            if not isinstance(success, bool):
                raise ValueError('the success flag must be a boolean')
            entry = (served_commit, success)
            previous = observed.get(request_id)
            if previous is not None and previous != entry:
                raise ValueError(f'conflicting reports for request {request_id}')
            observed[request_id] = entry

        normalised_reports = tuple(
            sorted((rid, commit, ok) for rid, (commit, ok) in observed.items())
        )
        return tuple(normalised_pairs), normalised_reports, observed

    @staticmethod
    def _verdict(base, trial, normalised_pairs, observed):
        if len(observed) != len({rid for pair in normalised_pairs for rid in pair}):
            return CANARY_INCOMPLETE

        regressed_pairs = 0
        recovered_pairs = 0
        for old_id, canary_id in normalised_pairs:
            old_commit, old_success = observed[old_id]
            canary_commit, canary_success = observed[canary_id]
            # Only pairs really served by the two compared generations count.
            if old_commit != base or canary_commit != trial:
                continue
            if old_success and not canary_success:
                regressed_pairs += 1
            elif not old_success and canary_success:
                recovered_pairs += 1

        if regressed_pairs >= 2 and regressed_pairs > recovered_pairs:
            return CANARY_REGRESSED
        return CANARY_HEALTHY

    def judge(self, base, trial, pairs, reports):
        """Judge one canary observation round from the real serving commits.

        ``pairs`` lists 1–128 ``(old_request, canary_request)`` probe pairs;
        request ids are distinct positive integers within the round.  Reports
        arrive in any order as ``(request, served_full_commit, success_bool)``.
        Identical duplicate reports count once; conflicting reports, unknown
        request ids and malformed arguments raise :class:`ValueError`.

        Returns ``'incomplete'`` while any request lacks a report.  Once every
        request is reported, only pairs whose old side was really served by
        ``base`` and whose canary side was really served by ``trial`` count:
        ``'regressed'`` needs at least two old-success/new-failure pairs and
        strictly more of those than old-failure/new-success pairs, otherwise
        ``'healthy'``.
        """
        normalised_pairs, _reports, observed = self._validate_round(
            base, trial, pairs, reports)
        return self._verdict(base, trial, normalised_pairs, observed)

    # ------------------------------------------------------------------ react

    def react(self, action, base, trial, pairs, reports, *, before_apply=None):
        """Judge a round and, on a confirmed regression, restore one file.

        Returns ``(status, compensation_commit_or_None)``.  ``'incomplete'`` and
        ``'healthy'`` rounds return immediately without writing anything.  After
        a regression the live deployment must be ``trial`` or a descendant
        (otherwise ``'stale'``); the guarded ``path`` must be a regular file
        differing in content or executable bit between ``base`` and ``trial``
        and must be identical (content and mode) between the live commit and
        ``trial`` (otherwise ``'conflict'``).  When all gates pass, one
        compensation commit is created with the read live commit as its sole
        parent and only ``path`` restored to its ``base`` version; the working
        tree and the real index are never modified.

        ``before_apply(candidate)`` runs after the candidate is readable by Git
        and before any ref is written.  The normal publisher may advance the ref
        during that window; such a change yields ``'stale'`` and writes nothing.
        A retried action name always compares against the live commit captured
        before its first callback, and an action whose ref write already landed
        replays its original ``('applied', candidate)`` even after a fast-forward
        or a process restart.
        """
        if not isinstance(action, str) or CANARY_ACTION_RE.fullmatch(action) is None:
            raise ValueError(
                'action must be 1–64 ASCII letters, digits or hyphens'
            )
        if before_apply is not None and not callable(before_apply):
            raise ValueError('before_apply must be callable or None')

        # Validate and normalise every argument before touching durable state,
        # so a malformed call can never masquerade as (or corrupt) an action.
        normalised_pairs, normalised_reports, observed = self._validate_round(
            base, trial, pairs, reports)

        with self._state_lock():
            state = self._load_state()
            record = state['actions'].get(action)
            if record is not None:
                # An action name may only be retried with its original inputs;
                # this is checked before any verdict short-circuit.
                return self._replay_record(
                    record, action, base, trial, normalised_pairs,
                    normalised_reports, before_apply,
                )

            verdict = self._verdict(base, trial, normalised_pairs, observed)
            if verdict in (CANARY_INCOMPLETE, CANARY_HEALTHY):
                return verdict, None

            head = self._read_head()
            if not self._is_ancestor(trial, head):
                return self._finish_terminal(
                    state, action, CANARY_STALE, None, head, base, trial,
                    normalised_pairs, normalised_reports,
                )

            if not self._path_eligible(base, trial):
                return self._finish_terminal(
                    state, action, CANARY_CONFLICT, None, head, base, trial,
                    normalised_pairs, normalised_reports,
                )

            trial_entry = self._regular_file_entry(trial, self.path)
            head_entry = self._regular_file_entry(head, self.path)
            if head_entry is None or head_entry != trial_entry:
                # Missing on the live commit, or its content/mode drifted from
                # the canary version: restoring it blindly is not safe.
                return self._finish_terminal(
                    state, action, CANARY_CONFLICT, None, head, base, trial,
                    normalised_pairs, normalised_reports,
                )

            candidate = self._build_compensation(head, base)
            # Durable intent before the callback/ref write: a kill here leaves
            # the comparison head and candidate for an exact replay.
            state['actions'][action] = {
                'status': 'pending',
                'base': base,
                'trial': trial,
                'path': self.path,
                'head': head,
                'candidate': candidate,
                'pairs': [list(pair) for pair in normalised_pairs],
                'reports': [list(report) for report in normalised_reports],
            }
            self._save_state(state)

            return self._apply_pending(
                state, action, state['actions'][action], before_apply,
            )

    # ------------------------------------------------------------- internals

    def _path_eligible(self, base, trial):
        """Regular file in both commits with a content or mode difference."""
        base_entry = self._regular_file_entry(base, self.path)
        trial_entry = self._regular_file_entry(trial, self.path)
        if base_entry is None or trial_entry is None:
            return False
        return base_entry != trial_entry

    def _build_compensation(self, head, base):
        """Create a child of ``head`` restoring only ``path`` to ``base``.

        A throwaway index outside ``.git/index`` is populated from ``head`` and
        has the single guarded path replaced with the base blob/mode, so the
        working tree and the real index are never read or written.
        """
        base_mode, base_blob = self._regular_file_entry(base, self.path)
        fd, tmp_index = tempfile.mkstemp(
            prefix='.canary-index-', suffix='.tmp', dir=str(self._state_directory())
        )
        os.close(fd)
        os.unlink(tmp_index)
        index_env = dict(os.environ, GIT_INDEX_FILE=tmp_index)
        try:
            read = subprocess.run(
                ['git', '-C', str(self.repository), 'read-tree', head],
                capture_output=True, env=index_env,
            )
            if read.returncode != 0:
                raise Rejected(
                    'cannot stage the live commit for compensation: '
                    + read.stderr.decode('utf-8', 'replace').strip()
                )
            cacheinfo = f'{base_mode} {base_blob}\t{self.path}\0'.encode('utf-8')
            updated = subprocess.run(
                ['git', '-C', str(self.repository),
                 'update-index', '-z', '--index-info'],
                input=cacheinfo, capture_output=True, env=index_env,
            )
            if updated.returncode != 0:
                raise Rejected(
                    'cannot restore the guarded path in the temporary index: '
                    + updated.stderr.decode('utf-8', 'replace').strip()
                )
            tree_proc = subprocess.run(
                ['git', '-C', str(self.repository), 'write-tree'],
                capture_output=True, env=index_env,
            )
            if tree_proc.returncode != 0:
                raise Rejected(
                    'cannot write the compensation tree: '
                    + tree_proc.stderr.decode('utf-8', 'replace').strip()
                )
            tree = tree_proc.stdout.decode('ascii').strip()
            message = (
                f'canary-guard: restore {self.path}\n\n'
                f'Incident action restores this single path to {base[:12]} '
                f'on top of {head[:12]}; all other paths are unchanged.\n'
            ).encode('utf-8')
            commit_proc = self._run_git(
                'commit-tree', tree, '-p', head,
                input_bytes=message,
            )
            if commit_proc.returncode != 0:
                raise Rejected(
                    'cannot create the compensation commit: '
                    + commit_proc.stderr.decode('utf-8', 'replace').strip()
                )
            candidate = commit_proc.stdout.decode('ascii').strip()
            self._require_commit(candidate)
            return candidate
        finally:
            with contextlib.suppress(OSError):
                os.unlink(tmp_index)

    def _reflog_records_our_write(self, action, candidate):
        """True when this guard's own CAS moved the ref to ``candidate``.

        The reflog subject is the only durable witness that distinguishes a
        ref update performed by this action from an identical commit published
        by the normal publisher through ``Promoter.promote``.  The trusted
        repository never expires or deletes its reflog.
        """
        subject = CANARY_REFLOG_PREFIX + action
        proc = self._run_git(
            'reflog', 'show', '--no-abbrev', '--format=%H%x1f%gs', self.ref,
        )
        if proc.returncode != 0:
            return False
        for line in proc.stdout.decode('utf-8', 'replace').splitlines():
            new_oid, separator, reflog_subject = line.partition('\x1f')
            if separator and new_oid == candidate and reflog_subject == subject:
                return True
        return False

    def _apply_pending(self, state, action, record, before_apply):
        """Drive a pending record to ``applied`` or a sticky terminal status."""
        candidate = record['candidate']
        expected_head = record['head']

        # A previous process may already have landed the ref update before it
        # died (including inside a paused reference-transaction hook).
        if self._reflog_records_our_write(action, candidate):
            record['status'] = CANARY_APPLIED
            self._save_state(state)
            return CANARY_APPLIED, candidate

        current = self._read_head()
        if current != expected_head:
            # The publisher moved first, or the identical candidate was written
            # by the publisher rather than by this action: never write.
            record['status'] = CANARY_STALE
            self._save_state(state)
            return CANARY_STALE, None

        if before_apply is not None:
            # The candidate is already a readable Git object here.  Any
            # exception propagates unchanged and the pending record is retained.
            before_apply(candidate)
            current = self._read_head()
            if current != expected_head:
                record['status'] = CANARY_STALE
                self._save_state(state)
                return CANARY_STALE, None

        update = self._run_git(
            'update-ref', '--no-deref', '--create-reflog',
            '-m', CANARY_REFLOG_PREFIX + action,
            self.ref, candidate, expected_head,
        )
        if update.returncode != 0:
            detail = update.stderr.decode('utf-8', 'replace').strip()
            raise Rejected(f'compensation ref update failed: {detail}')

        record['status'] = CANARY_APPLIED
        self._save_state(state)
        return CANARY_APPLIED, candidate

    def _replay_record(self, record, action, base, trial, pairs, reports,
                       before_apply):
        """Replay a durable action; only the original inputs are accepted."""
        if (
            record.get('base') != base or record.get('trial') != trial
            or record.get('path') != self.path
            or tuple(tuple(p) for p in record.get('pairs', ())) != pairs
            or tuple(tuple(r) for r in record.get('reports', ())) != reports
        ):
            raise ValueError(
                f'action {action!r} may only be retried with its original inputs'
            )

        status = record.get('status')
        candidate = record.get('candidate')
        if status == CANARY_APPLIED:
            # Even if the ref has since fast-forwarded, the action that already
            # landed returns its original result without another callback/write.
            return CANARY_APPLIED, candidate
        if status in (CANARY_STALE, CANARY_CONFLICT):
            return status, None
        if status == 'pending':
            state = self._load_state()
            return self._apply_pending(
                state, action, state['actions'][action], before_apply,
            )
        raise Rejected(f'unrecognised canary-guard record state: {status!r}')

    def _finish_terminal(self, state, action, status, candidate, head,
                         base, trial, pairs, reports):
        state['actions'][action] = {
            'status': status,
            'base': base,
            'trial': trial,
            'path': self.path,
            'head': head,
            'candidate': candidate,
            'pairs': [list(pair) for pair in pairs],
            'reports': [list(report) for report in reports],
        }
        self._save_state(state)
        return status, None


if __name__ == '__main__':  # pragma: no cover - internal detached worker entry
    if len(sys.argv) > 1 and sys.argv[1] == PREFLIGHT_WORKER_FLAG:
        _preflight_worker_main(sys.argv[2:])
