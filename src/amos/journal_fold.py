"""Run large v2 checkpoint folds with pinned bytes and no database handle."""

from __future__ import annotations

import io
import json
import subprocess
import sys
import zlib
from hashlib import sha256
from pathlib import Path

from . import journal_chunks as chunks
from .errors import RequestDeadlineExceeded
from .request_context import check_deadline, remaining_seconds
from .schemas import canonical_json

MIN_BYTES = 4 * 1024**2
MAX_BYTES = 256 * 1024**2
MAX_PIPE = 80 * 1024**2
PIPE_OVERFLOW = 75


def prepare(conn, previous, events):
    """Copy a bounded frozen input, then release the WAL reader before the solve."""
    if (previous["codec"] != chunks.CODEC
            or not MIN_BYTES <= previous["uncompressed_bytes"] <= MAX_BYTES
            or previous["compressed_bytes"] > MAX_PIPE):
        return None
    delta = canonical_json(events).encode()
    if len(delta) > 16 * 1024**2:
        return None
    manifest = previous["state_blob"]
    if len(manifest) > chunks.MANIFEST_LIMIT or sha256(manifest).hexdigest() != previous["state_digest"]:
        raise ValueError("journal manifest digest mismatch")
    index = json.loads(manifest)
    if index["events"]:
        raise ValueError("expected a journal state")
    parts = []
    raw_size = encoded_size = 0
    for _, _, group in index["groups"]:
        for key, length in group:
            check_deadline("journal_input")
            payload = chunks._payload(conn, key, length)
            raw_size += length
            encoded_size += len(payload)
            if raw_size > MAX_BYTES or encoded_size > MAX_PIPE:
                return None
            parts.append(len(payload).to_bytes(4, "big"))
            parts.append(payload)
    return manifest, previous["state_digest"], parts, delta


def _read_exact(stream, n):
    value = stream.read(n)
    if len(value) != n:
        raise ValueError("incomplete journal fold")
    return value


def _folded(stream):
    """Verify every input, replay the changes and produce ordinary v2 groups."""
    from .journal_replay import replay_events, serializable_replay_state
    from .store import migrated_edge_derivation

    size, digest, events_size = json.loads(stream.readline(256))
    if not 0 < size <= chunks.MANIFEST_LIMIT or not 0 < events_size <= 16 * 1024**2:
        raise ValueError("invalid journal fold input lengths")
    manifest = _read_exact(stream, size)
    events = json.loads(_read_exact(stream, events_size))

    def raw(key, length):
        n = int.from_bytes(_read_exact(stream, 4), "big")
        if not 0 < n <= chunks.COMPRESSED_LIMIT or not 0 < length <= chunks.PART_BYTES:
            raise ValueError("invalid journal fold input")
        return chunks._decode(_read_exact(stream, n), key, length)

    state = chunks.read(None, manifest, digest, chunk_reader=raw)
    if stream.read(1):
        raise ValueError("extra journal chunks")
    next_state = replay_events(
        events, initial_state=state, migrated_edge_derivation=migrated_edge_derivation,
    )
    yield from chunks._groups(serializable_replay_state(next_state))


def compute(stream, output):
    """Child side. Bound pipe memory even for incompressible deltas."""
    total = 0
    for kind, name, data in _folded(stream):
        if len(data) > chunks.GROUP_LIMIT:
            raise ValueError("journal fold output too large")
        encoded = zlib.compress(data, 1)
        total += len(encoded)
        if total > MAX_PIPE:
            raise SystemExit(PIPE_OVERFLOW)
        header = (kind, name, len(data), len(encoded), sha256(data).hexdigest())
        output.write(json.dumps(header).encode() + b"\n")
        output.write(encoded)
    output.write(b"end\n")


def groups(prepared):
    manifest, digest, parts, delta = prepared
    header = json.dumps((len(manifest), digest, len(delta))).encode() + b"\n"
    data = b"".join([header, manifest, delta, *parts])
    check_deadline("journal_fold")
    remaining = remaining_seconds()
    try:
        process = subprocess.run(
            [sys.executable, "-I", "-B", "-S", str(Path(__file__).with_name("_fold_worker.py"))],
            input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            check=True, timeout=300 if remaining is None else min(300, remaining),
        )
    except subprocess.TimeoutExpired as exc:
        raise RequestDeadlineExceeded("journal_fold") from exc
    except subprocess.CalledProcessError as exc:
        # This is the only soft limit. The caller hasn't staged any groups
        # yet. Discard partial stdout, reverify and fold the pinned bytes here.
        if exc.returncode == PIPE_OVERFLOW:
            check_deadline("journal_fold")
            yield from _folded(io.BytesIO(data))
            return
        raise ValueError("isolated journal fold failed") from exc
    stream = io.BytesIO(process.stdout)
    while True:
        line = stream.readline(512)
        if line == b"end\n":
            if stream.read(1):
                raise ValueError("unexpected bytes after journal fold")
            return
        if not line:
            raise ValueError("missing journal fold terminator")
        kind, name, length, n, key = json.loads(line)
        if not 0 < length <= chunks.GROUP_LIMIT or not 0 < n <= MAX_PIPE:
            raise ValueError("invalid folded group length")
        yield kind, name, chunks._decode(_read_exact(stream, n), key, length)
