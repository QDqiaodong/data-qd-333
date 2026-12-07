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
"""

import contextlib
import fcntl
import hashlib
import json
import os
import re
import subprocess
import tempfile
import zlib
from collections.abc import Mapping, Sequence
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
