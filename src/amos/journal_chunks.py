"""Content-addressed recovery chunks. Only the manifest makes staged bytes live."""

from __future__ import annotations

import json
import time
import zlib
from collections import defaultdict
from dataclasses import dataclass
from hashlib import sha256

from .request_context import check_deadline
from .schemas import canonical_json

CODEC = "amos-chunks-v2"
PART_BYTES = 2 * 1024 * 1024
COMPRESSED_LIMIT = PART_BYTES + 65536
GROUP_LIMIT = 256 * 1024 * 1024
MANIFEST_LIMIT = 16 * 1024 * 1024
TOTAL_LIMIT = 32 * 1024**3


@dataclass
class Archive:
    manifest: bytes
    checksum: str
    uncompressed: int
    compressed: int
    keys: set[str]


def _read(conn, key, length):
    if not 0 < length <= PART_BYTES:
        raise ValueError("invalid journal chunk length")
    row = conn.execute(
        "SELECT payload FROM amos_journal_chunks WHERE digest=? AND length(payload)<=?",
        (key, COMPRESSED_LIMIT),
    ).fetchone()
    if row is None:
        raise ValueError("missing or oversized journal chunk")
    decoder = zlib.decompressobj()
    try:
        raw = decoder.decompress(row[0], length + 1)
    except zlib.error as exc:
        raise ValueError("invalid compressed journal chunk") from exc
    if (
        len(raw) != length
        or not decoder.eof
        or decoder.unused_data
        or sha256(raw).hexdigest() != key
    ):
        raise ValueError("journal chunk digest mismatch")
    return raw, len(row[0])


def _groups(value):
    if isinstance(value, list):
        for event in value:
            yield "event", event["event_id"], canonical_json(event).encode()
        return
    for section, mapping in sorted(value.items()):
        if not isinstance(mapping, dict) or not mapping:
            yield "field", section, canonical_json(mapping).encode()
            continue
        # A new key only shifts its own bucket. Never build the full state JSON.
        buckets = defaultdict(list)
        for key in sorted(mapping):
            buckets[sha256(key.encode()).digest()[0]].append(key)
        for keys in buckets.values():
            buf = bytearray(b"{")
            for key in keys:
                pair = (
                    canonical_json(key) + ":" + canonical_json(mapping[key])
                ).encode()
                if len(buf) > 1 and len(buf) + len(pair) + 2 > PART_BYTES:
                    yield "map", section, bytes(buf) + b"}"
                    buf = bytearray(b"{")
                if len(buf) > 1:
                    buf.extend(b",")
                buf.extend(pair)
            yield "map", section, bytes(buf) + b"}"


def stage(store, value, *, repair=False) -> Archive:
    groups = []
    keys = set()
    uncompressed = compressed = 0
    for kind, name, raw in _groups(value):
        check_deadline("journal_stage")
        uncompressed += len(raw)
        if len(raw) > GROUP_LIMIT or uncompressed > TOTAL_LIMIT:
            raise ValueError("journal exceeds recovery decode budget")
        parts = []
        for start in range(0, len(raw), PART_BYTES):
            part = raw[start : start + PART_BYTES]
            key = sha256(part).hexdigest()
            try:
                _, size = _read(store.conn, key, len(part))
            except ValueError:
                # A normal publication must surface corruption. Only an explicit
                # offline restore may replace a broken value of the same digest.
                if (
                    not repair
                    and store.conn.execute(
                        "SELECT 1 FROM amos_journal_chunks WHERE digest=?", (key,)
                    ).fetchone()
                ):
                    raise
                encoded = zlib.compress(part, level=3)
                if len(encoded) > COMPRESSED_LIMIT:
                    raise ValueError("compressed journal chunk too large")
                with store.transaction(lane="maintenance") as conn:
                    statement = "INSERT INTO amos_journal_chunks VALUES(?,?) ON CONFLICT(digest) "
                    statement += (
                        "DO UPDATE SET payload=excluded.payload"
                        if repair
                        else "DO NOTHING"
                    )
                    conn.execute(statement, (key, encoded))
                store.cooperative_maintenance_yield()
                _, size = _read(store.conn, key, len(part))
            compressed += size
            parts.append([key, len(part)])
            keys.add(key)
        groups.append([kind, name, parts])
    manifest = canonical_json(
        {"events": isinstance(value, list), "groups": groups}
    ).encode()
    if len(manifest) > MANIFEST_LIMIT:
        raise ValueError("journal manifest too large")
    return Archive(
        manifest,
        sha256(manifest).hexdigest(),
        uncompressed,
        compressed + len(manifest),
        keys,
    )


def read(conn, manifest, checksum, *, event_id=None):
    if len(manifest) > MANIFEST_LIMIT or sha256(manifest).hexdigest() != checksum:
        raise ValueError("journal manifest digest mismatch")
    index = json.loads(manifest)
    result = [] if index["events"] else {}
    total = 0
    for kind, name, parts in index["groups"]:
        if event_id is not None and name != event_id:
            continue
        length = sum(size for _, size in parts)
        total += length
        if length > GROUP_LIMIT or total > TOTAL_LIMIT:
            raise ValueError("journal decode budget exceeded")
        value = json.loads(b"".join(_read(conn, key, size)[0] for key, size in parts))
        if kind == "map":
            result.setdefault(name, {}).update(value)
        elif kind == "field":
            result[name] = value
        elif kind == "event" and value["event_id"] == name:
            result.append(value)
        else:
            raise ValueError("journal record mismatch")
    return result


def pin(conn, owner, archive):
    # FK enforcement also protects concurrent staging against orphan collection.
    conn.executemany(
        "INSERT INTO amos_journal_pins VALUES(?,?)",
        ((owner, key) for key in archive.keys),
    )


def collect(store, limit=32):
    stop = time.monotonic() + 0.1
    while time.monotonic() < stop:
        with store.transaction(lane="maintenance") as conn:
            count = conn.execute(
                """
                DELETE FROM amos_journal_chunks WHERE digest IN (
                    SELECT digest FROM amos_journal_chunks AS chunk
                    WHERE NOT EXISTS (SELECT 1 FROM amos_journal_pins WHERE digest=chunk.digest)
                    LIMIT ?
                )""",
                (limit,),
            ).rowcount
        if count < limit:
            break
        store.cooperative_maintenance_yield()
