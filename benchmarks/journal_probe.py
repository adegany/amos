"""Measure equal capture batches on private copies of offline generated checkpoints."""

from __future__ import annotations

import argparse
import json
import shutil
import statistics
import tempfile
import time
from collections import Counter
from contextlib import ExitStack, closing, contextmanager, nullcontext
from pathlib import Path
from unittest.mock import patch

from amos import Amos, journal_chunks

BATCH = 128


def prefetch_collect(store, limit=32):
    """Experiment only. Read candidate digests outside the writer and recheck every pin."""
    stop = time.monotonic() + 0.1
    while time.monotonic() < stop:
        with store.read_snapshot() as conn:
            candidates = [row[0] for row in conn.execute("""
                SELECT digest FROM amos_journal_chunks AS chunk
                WHERE NOT EXISTS (SELECT 1 FROM amos_journal_pins WHERE digest=chunk.digest)
                ORDER BY digest LIMIT ?
            """, (limit * 8,))]
        for start in range(0, len(candidates), limit):
            batch = json.dumps(candidates[start:start + limit])
            with store.transaction(lane="maintenance") as conn:
                conn.execute("""
                    DELETE FROM amos_journal_chunks
                    WHERE digest IN (SELECT value FROM json_each(?))
                    AND NOT EXISTS (
                        SELECT 1 FROM amos_journal_pins WHERE digest=amos_journal_chunks.digest
                    )
                """, (batch,))
            if time.monotonic() >= stop:
                return
            store.cooperative_maintenance_yield()
        if len(candidates) < limit * 8:
            return


def measure(store):
    """Observe one extension on a single-threaded copy. Nested stages overlap."""
    counters = Counter()

    def wrap(owner, name, label):
        original = getattr(owner, name)

        def timed(*args, **kwargs):
            started = time.perf_counter_ns()
            before = store.conn.total_changes
            value = original(*args, **kwargs)
            if name == "pin":
                counters["pin_rows"] += store.conn.total_changes - before
            counters[label] += time.perf_counter_ns() - started
            return value

        return patch.object(owner, name, timed)

    transaction = store.transaction

    @contextmanager
    def writer(*args, **kwargs):
        with transaction(*args, **kwargs) as conn:
            started = time.perf_counter_ns()
            before = counters["pin"]
            yield conn
        elapsed = time.perf_counter_ns() - started
        counters["writer"] += elapsed
        counters["longest_writer"] = max(elapsed, counters["longest_writer"])
        if counters["pin"] != before:
            counters["publication"] += elapsed

    with ExitStack() as stack:
        for name in ("extendable", "pin", "stage", "collect"):
            stack.enter_context(wrap(journal_chunks, name, name))
        stack.enter_context(wrap(store, "_insert_journal_event_receipts", "receipts"))
        stack.enter_context(patch.object(store, "transaction", writer))
        started = time.perf_counter_ns()
        result = store.compact_journal_segment(
            max_events=BATCH, min_events=BATCH, retain_tail_events=0, incremental=True
        )
        counters["elapsed"] = time.perf_counter_ns() - started
    expected = {"partition_extend", "partition_seal"} if store.partition_journal else {"extend"}
    if result.get("snapshot_build") not in expected or result["compacted_event_count"] != BATCH:
        raise ValueError("expected one complete incremental segment")
    pin_rows = counters.pop("pin_rows")
    return {
        "pin_rows": pin_rows,
        "ms": {k: round(ns / 1e6, 4) for k, ns in counters.items()},
        "segment_bytes": result["segment_uncompressed_bytes"],
        "snapshot_compressed_bytes": result["snapshot_compressed_bytes"],
        "inherited_proofs": len(store.journal_proofs),
        "build": result["snapshot_build"],
    }


def unpinned(store):
    return store.conn.execute("""
        SELECT count(*) FROM amos_journal_chunks AS chunk
        WHERE NOT EXISTS (SELECT 1 FROM amos_journal_pins WHERE digest=chunk.digest)
    """).fetchone()[0]


def probe(checkpoint, *, drain=False, prefetch=False, partition=False):
    """Align the snapshot boundary and retire old segments before timing extensions."""
    replacement = patch.object(journal_chunks, "collect", prefetch_collect) if prefetch else nullcontext()
    with replacement:
        return dict(_trial(checkpoint, drain, partition), prefetch=prefetch, partition=partition)


def _trial(checkpoint, drain, partition):
    with tempfile.TemporaryDirectory(prefix="amos-segments-") as tmp:
        path = Path(tmp) / "generated.db"
        shutil.copyfile(checkpoint, path)
        with closing(Amos(path)) as service:
            store = service.store
            store.partition_journal = partition
            version = store.graph_version()
            store.journal_proofs = {}
            initial = unpinned(store)
            while store.conn.execute("SELECT 1 FROM amos_event_journal LIMIT 1").fetchone():
                result = store.compact_journal_segment(
                    max_events=2048, min_events=1, retain_tail_events=0, incremental=False
                )
                if result.get("status") != "completed":
                    raise ValueError("unable to align generated history")
            rows = []
            for batch in range(12):
                if batch == 3:
                    before = unpinned(store)
                    if drain:
                        until = time.monotonic() + 60
                        while unpinned(store):
                            if time.monotonic() >= until:
                                raise RuntimeError("collection did not finish within 60 seconds")
                            journal_chunks.collect(store)
                for i in range(BATCH):
                    key = f"matched-{batch:02}-{i:03}"
                    service.capture_event(
                        actor="probe", source_type="test", source_ref=key,
                        scope={"namespace": "load-test"}, idempotency_key=key,
                        payload={"value": "x" * 2048}, compact_receipt=True,
                    )
                row = measure(store)
                if batch >= 3:
                    rows.append(row)
            after = unpinned(store)
        with closing(Amos(path)) as reopened:
            journal = reopened.verify_journal_chain()["status"]
            replay = reopened.verify_replay()["status"]
            if journal != "ok" or replay != "ok" or reopened.store.graph_version() != version + 12 * BATCH:
                raise ValueError("reopen verification failed")
        return {
            "start_revision": version, "events_per_segment": BATCH, "warmup": 3,
            "drain": drain, "initial_unpinned": initial, "after_warmup_unpinned": before,
            "final_unpinned": after,
            "journal": journal, "replay": replay, "measurements": rows,
            "median_ms": {k: statistics.median(r["ms"][k] for r in rows) for k in rows[0]["ms"]},
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--drain", action="store_true", help="clear old orphans before timing")
    parser.add_argument("--partition-journal", action="store_true")
    parser.add_argument("--prefetch", action="store_true", help="select orphan IDs outside the writer")
    parser.add_argument("checkpoints", type=Path, nargs="+", help="offline fixture from history_probe")
    args = parser.parse_args()
    print(json.dumps([probe(path, drain=args.drain, prefetch=args.prefetch, partition=args.partition_journal)
                      for path in args.checkpoints], sort_keys=True))
