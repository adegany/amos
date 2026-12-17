"""Content-addressed recovery chunks. Only the manifest makes staged bytes live."""

from __future__ import annotations

import json
import time
import zlib
from collections import defaultdict
from dataclasses import dataclass, field
from hashlib import sha256

from .request_context import check_deadline
from .schemas import canonical_json

CODEC = "amos-chunks-v2"
PART_BYTES = 2 * 1024 * 1024
COMPRESSED_LIMIT = PART_BYTES + 65536
GROUP_LIMIT = 256 * 1024 * 1024
MANIFEST_LIMIT = 16 * 1024 * 1024
TOTAL_LIMIT = 32 * 1024**3
# Partition boundaries are part of the recovery layout. Keep them stable.
PARTITION_TARGET = 1024**2
PARTITION_STEPS = 16
# Cap compressed payload per writer turn, except for one indivisible part.
WRITE_BATCH_BYTES = 1024**2
VERIFY_SLICE_BYTES = 8 * 1024**2
VERIFY_SLICE_SECONDS = 0.020


class VerificationDeferred(Exception):
    """A worker lost admission while validating the pinned prefix."""


@dataclass
class Archive:
    manifest: bytes
    checksum: str
    uncompressed: int
    compressed: int
    keys: set[str]
    sealed_keys: set[str] | None = None

    def columns(self):
        return CODEC, self.manifest, self.checksum, self.uncompressed, self.compressed


@dataclass
class Prefix:
    groups: list
    depth: int
    known_edges: list
    compressed: int
    uncompressed: int
    sealed: int | None = None
    closing: dict | None = None
    rewrites: dict[int, set[str]] = field(default_factory=dict)


def _boundary(index):
    """The sealed prefix stays in v2 reader order. Only the suffix may be merged."""
    groups = [g for g in index["groups"] if g[1] != "known_edge_ids"]
    # A pre-partitioned reader may have written ordinary v2 groups again.
    # Adopt the complete older state as immutable without an initial fold.
    if "sealed" not in index:
        return len(groups), 0, False
    sealed = index["sealed"]
    depth = index.get("depth")
    if (type(sealed) is not int or not 0 <= sealed <= len(groups)
            or type(depth) is not int or not 0 <= depth <= PARTITION_STEPS):
        raise ValueError("invalid journal partition boundary")
    size = 0
    for kind, name, parts in groups[sealed:]:
        if kind != "map" or name not in {"atoms", "edges", "heads", "head_history", "tombstones"}:
            raise ValueError("invalid journal partition section")
        size += sum(n for _, n in parts)
    # Never decode an oversized prior batch just to combine it with another.
    if size > PART_BYTES:
        return len(groups), 0, False
    return sealed, depth, depth >= PARTITION_STEPS or size >= PARTITION_TARGET


def _removals(events, partitioned):
    """Return keys to remove from every older map, or None for a full replay."""
    removed = defaultdict(set)
    for event in events:
        kind, payload = event["event_type"], event["payload"]
        # Distillation commits each projection separately. Its run record
        # carries only a summary, just like the enclosing policy receipt.
        if kind in {"maintenance_distillation_run", "memory_policy_run", "evidence_captured"}:
            continue
        if kind in {"memory_transaction_committed", "atom_committed", "memories_distilled"}:
            if any(a.get("deleted") for a in payload.get("projected_atoms", ())):
                return None
            continue
        if kind == "storage_cleanup_run" and not any(
            payload.get(k) for k in ("projected_atoms", "projected_edges", "tombstones")
        ):
            continue
        if kind == "edge_committed":
            # Full replay upserts only projected edges for this event.
            for edge in payload.get("projected_edges", ()):
                if edge.get("deleted"):
                    if not partitioned:
                        return None
                    removed["edges"].add(str(edge["edge_id"]))
            continue
        if not partitioned or kind not in {
            "steward_run", "decay_policy_applied", "storage_cleanup_run",
            "memory_reference_contract_repaired", "retrieval_outcome_recorded",
        }:
            return None
        # Legacy feedback patches its prior edge instead of projecting a replacement.
        if (kind == "retrieval_outcome_recorded" and not payload.get("projected_edges")
                and (payload.get("feedback") or {}).get("updated_edges")):
            return None
        for section, key in (("atoms", "id"), ("edges", "edge_id")):
            for item in payload.get("projected_" + section, ()):
                if item.get("deleted"):
                    removed[section].add(str(item[key]))
    return removed


def _map_keys(conn, raw):
    # Only top-level IDs survive verification. JSON1 skips decoding the
    # potentially large Python object graph. Embedded NULs need Python's parser.
    if b"\\u0000" in raw:
        return frozenset(json.loads(raw))
    return frozenset(row[0] for row in conn.execute(
        "SELECT key FROM json_each(?)", (raw.decode(),)
    ))


def extendable(conn, previous, events, *, verified=None, partitioned=False, checkpoint=None):
    """Reuse verified v2 groups in reader order and prune superseded projections."""
    if previous is None or previous["codec"] != CODEC:
        return None
    removed = _removals(events, partitioned)
    if removed is None:
        return None
    manifest = previous["state_blob"]
    if len(manifest) > MANIFEST_LIMIT or sha256(manifest).hexdigest() != previous["state_digest"]:
        raise ValueError("journal manifest digest mismatch")
    index = json.loads(manifest)
    depth = index.get("depth", 0)
    if index["events"] or (not partitioned and depth >= 128) or len(manifest) > MANIFEST_LIMIT // 2:
        return None
    sealed = closing = None
    if partitioned:
        sealed, depth, merge = _boundary(index)
        if merge:
            closing = {}
    # Cache proofs for at most the preceding manifest. A proof binds
    # compressed bytes to an already decoded and verified raw digest.
    # Every pass still reads and hashes every inherited chunk.
    validated = {}
    rewrites = {}
    groups = []
    known = None
    uncompressed = compressed = total = 0
    slice_bytes = 0
    stop = time.monotonic() + VERIFY_SLICE_SECONDS

    def checked(parts):
        nonlocal slice_bytes, stop
        for key, length in parts:
            if checkpoint and (slice_bytes + length > VERIFY_SLICE_BYTES or time.monotonic() >= stop):
                # Cooperate between chunks, without releasing the SQLite read
                # snapshot or promoting a partial verification to a proof.
                check_deadline("journal_prefix")
                checkpoint()
                stop = time.monotonic() + VERIFY_SLICE_SECONDS
                slice_bytes = 0
            slice_bytes += length
            yield key, length

    for kind, name, parts in index["groups"]:
        check_deadline("journal_prefix")
        size = sum(length for _, length in parts)
        total += size
        if size > GROUP_LIMIT or total > TOTAL_LIMIT:
            raise ValueError("journal decode budget exceeded")
        if name == "known_edge_ids":
            if kind != "field" or known is not None:
                raise ValueError("invalid journal known edge ids")
            known = json.loads(b"".join(_read(conn, k, n)[0] for k, n in checked(parts)))
            continue
        if closing is not None and len(groups) >= sealed:
            # Re-read every changing leaf from the pinned generation. Preserve
            # last-write-wins order, including supersession and head history.
            values = json.loads(b"".join(_read(conn, k, n)[0] for k, n in checked(parts)))
            if not isinstance(values, dict):
                raise ValueError("invalid journal partition payload")
            closing.setdefault(name, {}).update(values)
            continue
        # A single-part map can cache its ID set alongside the verified
        # digest. A split map must be checked as a whole on a removal.
        discard = removed.get(name)
        index_keys = (partitioned and len(parts) == 1 and name in {"atoms", "edges"}
                      and (verified is not None or discard is not None))
        members = None
        group_bytes = 0
        for key, length in checked(parts):
            payload = _payload(conn, key, length)
            group_bytes += len(payload)
            proof = (length, sha256(payload).digest()) if verified is not None else None
            cached = verified.get(key) if verified is not None else None
            if cached and cached[:2] == proof and (not index_keys or cached[2] is not None):
                members = cached[2]
            else:
                raw = _decode(payload, key, length)
                members = _map_keys(conn, raw) if index_keys else None
            if proof:
                validated[key] = (*proof, members)
        if discard and len(parts) != 1:
            members = _map_keys(conn, b"".join(_read(conn, k, n)[0] for k, n in checked(parts)))
        if discard and (matches := discard.intersection(members)):
            rewrites[len(groups)] = matches
        else:
            compressed += group_bytes
            uncompressed += size
        groups.append([kind, name, parts])
    if not isinstance(known, list):
        raise ValueError("missing journal known edge ids")
    if verified is not None:
        verified.clear()
        verified.update(validated)
    if closing is not None:
        for name in removed.keys() & closing.keys():
            for key in removed[name]:
                closing[name].pop(key, None)
            if not closing[name]:
                del closing[name]
    return Prefix(groups, depth + 1, known, compressed, uncompressed, sealed, closing, rewrites)


def _read(conn, key, length):
    payload = _payload(conn, key, length)
    return _decode(payload, key, length), len(payload)


def _payload(conn, key, length, *, missing_ok=False):
    if not 0 < length <= PART_BYTES:
        raise ValueError("invalid journal chunk length")
    row = conn.execute(
        "SELECT CASE WHEN length(payload)<=? THEN payload END "
        "FROM amos_journal_chunks WHERE digest=?",
        (COMPRESSED_LIMIT, key),
    ).fetchone()
    if row is None and missing_ok:
        return None
    if row is None or row[0] is None:
        raise ValueError("missing or oversized journal chunk")
    return row[0]


def _decode(payload, key, length):
    decoder = zlib.decompressobj()
    try:
        raw = decoder.decompress(payload, length + 1)
    except zlib.error as exc:
        raise ValueError("invalid compressed journal chunk") from exc
    if (
        len(raw) != length
        or not decoder.eof
        or decoder.unused_data
        or sha256(raw).hexdigest() != key
    ):
        raise ValueError("journal chunk digest mismatch")
    return raw


def _groups(value, *, extending=False):
    if isinstance(value, list):
        for event in value:
            yield "event", event["event_id"], canonical_json(event).encode()
        return
    for section, mapping in sorted(value.items()):
        if extending and section != "known_edge_ids":
            if section != "schema" and mapping:
                yield "map", section, canonical_json(mapping).encode()
            continue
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


def _parts(raw, *, edge_ids):
    """Keep the sorted ID list byte-identical while localizing insertions."""
    anchor = b'00",'
    start = 0
    while start < len(raw):
        end = start + PART_BYTES
        if edge_ids:
            # A stable ID ends in two hex zeros about once per 256 IDs.
            # Bound both part count and size even for arbitrary external IDs.
            end = min(end, start + 128 * 1024)
            split = raw.find(anchor, start + 32 * 1024, end)
            if split >= 0:
                end = split + len(anchor)
        yield raw[start:end]
        start = end


def _after_batch(store, size):
    # Large batches can trip SQLite's automatic checkpoint on the next
    # foreground commit. Offer PASSIVE work after releasing the writer.
    if (store.partition_journal and size >= WRITE_BATCH_BYTES // 2
            and not store.in_write_transaction):
        store.checkpoint_wal()
    store.cooperative_maintenance_yield()


def stage(
    store, value, *, repair=False, prefix=None, encoded_groups=None, fixed_edge_parts=False,
) -> Archive:
    groups = []
    keys = set()
    split_ids = prefix is not None and prefix.sealed is not None and not fixed_edge_parts
    uncompressed = prefix.uncompressed if prefix else 0
    compressed = prefix.compressed if prefix else 0
    pending = {}
    buffered = 0

    def flush():
        # Compression and verification stay outside writer admission.
        # An oversized part is staged on its own.
        if not pending:
            return
        statement = "INSERT INTO amos_journal_chunks VALUES(?,?) ON CONFLICT(digest) "
        statement += "DO UPDATE SET payload=excluded.payload" if repair else "DO NOTHING"
        with store.transaction(lane="maintenance") as conn:
            conn.executemany(statement, ((k, v[0]) for k, v in pending.items()))
        _after_batch(store, buffered)
        for key, (_, length) in pending.items():
            _read(store.conn, key, length)
        pending.clear()

    def append(kind, name, raw):
        nonlocal uncompressed, compressed, buffered
        check_deadline("journal_stage")
        uncompressed += len(raw)
        if len(raw) > GROUP_LIMIT or uncompressed > TOTAL_LIMIT:
            raise ValueError("journal exceeds recovery decode budget")
        parts = []
        edge_ids = split_ids and kind == "field" and name == "known_edge_ids"
        for part in _parts(raw, edge_ids=edge_ids):
            key = sha256(part).hexdigest()
            if key in pending:
                size = len(pending[key][0])
            elif not repair and (stored := _payload(store.conn, key, len(part), missing_ok=True)) is not None:
                # Never silently repair corruption during normal publication.
                _decode(stored, key, len(part))
                size = len(stored)
            else:
                encoded = zlib.compress(part, level=3)
                if len(encoded) > COMPRESSED_LIMIT:
                    raise ValueError("compressed journal chunk too large")
                size = len(encoded)
                if buffered + size > WRITE_BATCH_BYTES or len(pending) >= 32:
                    flush()
                    buffered = 0
                pending[key] = encoded, len(part)
                buffered += size
            compressed += size
            parts.append([key, len(part)])
            keys.add(key)
        groups.append([kind, name, parts])

    if prefix:
        for i, (kind, name, parts) in enumerate(prefix.groups):
            discard = prefix.rewrites.get(i)
            if not discard:
                groups.append([kind, name, parts])
                keys.update(key for key, _ in parts)
                continue
            # A deleted ID may appear in several generations. Keep the other
            # entries in their original position so a newer value still wins.
            values = json.loads(b"".join(_read(store.conn, k, n)[0] for k, n in parts))
            for key in discard:
                values.pop(key, None)
            append(kind, name, canonical_json(values).encode())
    if prefix and prefix.closing is not None:
        # Finish a bounded partition before appending the next delta. Do not
        # combine it with an arbitrarily large foreground event.
        from itertools import chain

        encoded_groups = chain(_groups(prefix.closing, extending=True),
                               _groups(value, extending=True))
    if encoded_groups is None:
        encoded_groups = _groups(value, extending=prefix is not None)
    for kind, name, raw in encoded_groups:
        append(kind, name, raw)
    flush()
    index = {"events": isinstance(value, list), "groups": groups}
    sealed_keys = None
    if prefix:
        index["depth"] = prefix.depth
        if prefix.sealed is not None:
            index["sealed"] = prefix.sealed
            if prefix.closing is not None:
                index["sealed"] += len(prefix.closing)
                index["depth"] = 1
            # Replacing a sealed leaf starts a fresh pin series. The old
            # generation retains its original pins until normal retirement.
            if not repair and not prefix.rewrites:
                sealed_keys = {key for _, _, parts in groups[:index["sealed"]] for key, _ in parts}
    manifest = canonical_json(index).encode()
    if len(manifest) > MANIFEST_LIMIT:
        raise ValueError("journal manifest too large")
    return Archive(
        manifest,
        sha256(manifest).hexdigest(),
        uncompressed,
        compressed + len(manifest),
        keys,
        sealed_keys,
    )


def read(conn, manifest, checksum, *, event_id=None, chunk_reader=None):
    if chunk_reader is None:
        def chunk_reader(key, length):
            return _read(conn, key, length)[0]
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
        value = json.loads(b"".join(chunk_reader(key, size) for key, size in parts))
        if kind == "map":
            result.setdefault(name, {}).update(value)
        elif kind == "field":
            result[name] = value
        elif kind == "event" and value["event_id"] == name:
            result.append(value)
        else:
            raise ValueError("journal record mismatch")
    return result


def _share_sealed_pins(conn, owner, previous, keys):
    """Keep one growing set of pins per uninterrupted series of sealed maps.

    The v2 collector recognizes the underlying pins without knowing about the
    owners. A full rebuild or an older writer pins its own complete snapshot.
    Retiring the last snapshot in a series releases the shared pins, including
    when the delete originates in an older AMOS process.
    """
    # DDL joins the first publication. Never run executescript inside a writer.
    conn.execute("""CREATE TABLE IF NOT EXISTS amos_journal_seals (
        snapshot_id TEXT PRIMARY KEY, owner TEXT NOT NULL
    ) WITHOUT ROWID""")
    conn.execute("""CREATE TRIGGER IF NOT EXISTS amos_release_journal_seals
        AFTER DELETE ON amos_journal_snapshots BEGIN
            DELETE FROM amos_journal_pins WHERE owner = (
                SELECT s.owner FROM amos_journal_seals AS s
                WHERE s.snapshot_id=OLD.snapshot_id AND NOT EXISTS (
                    SELECT 1 FROM amos_journal_seals AS other
                    WHERE other.owner=s.owner AND other.snapshot_id<>s.snapshot_id
                )
            );
            DELETE FROM amos_journal_seals WHERE snapshot_id=OLD.snapshot_id;
        END""")
    row = conn.execute(
        "SELECT owner FROM amos_journal_seals WHERE snapshot_id=?", (previous,)
    ).fetchone()
    shared = row[0] if row else "sealed:" + owner
    existing = {r[0] for r in conn.execute(
        "SELECT digest FROM amos_journal_pins WHERE owner=?", (shared,)
    )}
    # A valid suffix never replaces a sealed group. Do not keep unrelated
    # pins indefinitely if the series or ownership metadata is inconsistent.
    if not existing.issubset(keys):
        raise ValueError("journal sealed prefix changed")
    conn.executemany("INSERT INTO amos_journal_pins VALUES(?,?)",
                     ((shared, key) for key in keys - existing))
    conn.execute("INSERT INTO amos_journal_seals VALUES(?,?)", (owner, shared))


def pin(conn, owner, archive, *, previous=None):
    # FK enforcement also protects concurrent staging against orphan collection.
    keys = archive.keys
    if previous and archive.sealed_keys:
        _share_sealed_pins(conn, owner, previous, archive.sealed_keys)
        keys = keys - archive.sealed_keys
    conn.executemany(
        "INSERT INTO amos_journal_pins VALUES(?,?)",
        ((owner, key) for key in keys),
    )


def upgrade(store):
    """Convert retained v1 payloads offline. IDs and pruned history stay intact."""
    converted = {"segments": 0, "snapshots": 0}
    # stage() joins this transaction, including its intermediate chunk writes.
    # No pins or manifests survive a failed conversion.
    with store.transaction(lane="maintenance") as conn:
        for kind, field, where in (
            ("segment", "events", " AND payload_retained=1"),
            ("snapshot", "state", ""),
        ):
            table = f"amos_journal_{kind}s"
            owners = conn.execute(
                f"SELECT {kind}_id FROM {table} WHERE codec<>?{where}", (CODEC,)
            ).fetchall()
            for (owner,) in owners:
                blob, codec, checksum = conn.execute(
                    f"SELECT {field}_blob, codec, {field}_digest FROM {table} WHERE {kind}_id=?",
                    (owner,),
                ).fetchone()
                value = store._decode_journal_blob(blob, codec=codec, expected_digest=checksum)
                del blob
                if not isinstance(value, list if kind == "segment" else dict):
                    raise ValueError(f"invalid journal {kind}")
                archive = stage(store, value)
                if read(conn, archive.manifest, archive.checksum) != value:
                    raise ValueError(f"journal conversion mismatch for {owner}")
                del value
                pin(conn, owner, archive)
                conn.execute(
                    f"UPDATE {table} SET codec=?, {field}_blob=?, {field}_digest=?, "
                    f"uncompressed_bytes=?, compressed_bytes=? WHERE {kind}_id=?",
                    (*archive.columns(), owner),
                )
                converted[kind + "s"] += 1
        return {"codec": CODEC, "graph_version": store.graph_version(), **converted}


def _delete_batches(rows, limit):
    batch = []
    size = 0
    for key, length in rows:
        if batch and (size + length > WRITE_BATCH_BYTES or len(batch) >= limit):
            yield batch, size
            batch, size = [], 0
        batch.append((key,))
        size += length
    if batch:
        yield batch, size


def collect(store, limit=32):
    stop = time.monotonic() + 0.1
    while time.monotonic() < stop:
        # Read recently retired chunks together. Release the read snapshot
        # before admission, then recheck ownership in each delete.
        with store.read_snapshot() as conn:
            rows = conn.execute("""
                SELECT digest, length(payload) FROM amos_journal_chunks AS chunk
                WHERE NOT EXISTS (SELECT 1 FROM amos_journal_pins WHERE digest=chunk.digest)
                ORDER BY rowid DESC LIMIT ?
            """, (limit * 8,)).fetchall()
        for batch, size in _delete_batches(rows, limit):
            with store.transaction(lane="maintenance") as conn:
                conn.executemany("""
                    DELETE FROM amos_journal_chunks WHERE digest=? AND NOT EXISTS (
                        SELECT 1 FROM amos_journal_pins WHERE digest=amos_journal_chunks.digest
                    )
                """, batch)
            _after_batch(store, size)
            if time.monotonic() >= stop:
                return
        if len(rows) < limit * 8:
            break
