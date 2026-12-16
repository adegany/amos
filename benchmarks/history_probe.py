"""Measure maintenance on independent copies of generated project_load checkpoints."""

from __future__ import annotations

import shutil
import sqlite3
import tempfile
import time
from collections import Counter, defaultdict
from contextlib import closing, contextmanager
from pathlib import Path

from amos import Amos


def backup(store, destination):
    # The source is always the client's private benchmark store.
    with store.read_snapshot(), closing(sqlite3.connect(destination)) as copy:
        store.conn.backup(copy)


class PhaseRecorder:
    """Count actual rows loaded and time inside writer admission, without payloads."""

    def __init__(self, service):
        self.phase = "overhead"
        self.times = defaultdict(Counter)
        self.actions = {}
        self.started = time.monotonic()
        self.decay = {}
        self.events = []
        policy = service.policy
        for name in (
            "_run_reference_contract_repairs", "run_smp_analysis", "run_steward",
            "_run_policy_distillation", "run_maintenance_distiller", "_run_decay_policy",
            "_run_storage_cleanup", "_rebuild_derived_indexes",
        ):
            setattr(policy, name, self.measure(name, getattr(policy, name)))
        store = service.store
        for method in ("list_atoms_filtered", "list_edges", "list_memory_heads", "get_atom"):
            setattr(store, method, self.rows(method, getattr(store, method)))
        transaction = store.transaction

        @contextmanager
        def timed_writer(*args, **kwargs):
            nested = store.in_write_transaction
            with transaction(*args, **kwargs) as conn:
                start = time.perf_counter()
                yield conn
            if not nested:
                duration = (time.perf_counter() - start) * 1000
                stats = self.times[self.phase]
                stats["writes"] += 1
                stats["held_ms"] += duration
                stats["longest_ms"] = max(stats["longest_ms"], duration)

        store.transaction = timed_writer

    def rows(self, name, original):
        def call(*args, **kwargs):
            rows = original(*args, **kwargs)
            self.times[self.phase][name] += len(rows) if isinstance(rows, list) else int(bool(rows))
            return rows

        return call

    def measure(self, name, original):
        def timed(*args, **kwargs):
            before, self.phase = self.phase, name
            start = time.monotonic()
            cpu = time.thread_time()
            try:
                result = original(*args, **kwargs)
                if isinstance(result, dict):
                    if name == "_run_decay_policy":
                        self.decay = {
                            "pressure": result.get("pressure"),
                            "stale": result.get("skipped_stale_plans", 0),
                            "reasons": dict(Counter(a["reason"] for a in result["actions"])),
                        }
                    self.actions[name] = (result.get("status"), len(result.get("actions", [])))
                return result
            finally:
                end = time.monotonic()
                self.times[name]["cpu_ms"] += 1000 * (time.thread_time() - cpu)
                self.times[name]["elapsed_ms"] += 1000 * (end - start)
                self.events.append((name, round(start-self.started, 4), round(end-self.started, 4)))
                self.phase = before

        return timed

    def report(self):
        return {
            "phases": {name: {k: round(v, 3) for k, v in counters.items()}
                       for name, counters in self.times.items()},
            "actions": self.actions, "decay": self.decay, "timeline": self.events,
        }


def probe(checkpoint, *, lanes=("policy", "journal", "model"), pinned=False,
          bounded=False, segments=False, processors=()):
    """Each lane receives its own disposable, byte-identical checkpoint."""
    report = {}
    for lane in lanes:
        with tempfile.TemporaryDirectory(prefix="amos-replay-") as tmp:
            target = Path(tmp) / "copy.db"
            shutil.copyfile(checkpoint, target)
            with (
                closing(Amos(target, maintenance_processor_paths=processors)) as service,
                closing(sqlite3.connect(target)) as reader,
            ):
                db = service.store
                service.policy.online_publication = True
                if bounded:
                    db.enable_bounded_maintenance()
                timer = PhaseRecorder(service)
                count = db.conn.execute("SELECT count(*) FROM amos_memory_heads").fetchone()[0]
                revision = db.graph_version()
                if pinned:
                    reader.execute("BEGIN")
                    reader.execute("SELECT count(*) FROM amos_atoms").fetchone()
                started = time.monotonic()
                timer.started = started
                if lane == "policy":
                    result = service.run_memory_policy(trigger="history_probe")
                elif lane == "journal":
                    result = db.compact_journal_segment(
                        min_events=1, max_events=128, retain_tail_events=0, incremental=True
                    )
                elif lane == "model":
                    result = service.indexes._rebuild_derived_indexes(
                        online=True, rebuild_text_index=False
                    )
                else:
                    raise ValueError(lane)
                elapsed = time.monotonic() - started
                reader.rollback()
                report[lane] = {
                    "revision": revision, "heads": count, "pinned": pinned,
                    "status": result["status"], "events": result.get("compacted_event_count"),
                    "snapshot_build": result.get("snapshot_build"),
                    "snapshot_bytes": result.get("snapshot_compressed_bytes"),
                    "wal_bytes": Path(str(target) + "-wal").stat().st_size
                    if Path(str(target) + "-wal").exists() else 0,
                    "ms": round(elapsed * 1000, 3), **timer.report(),
                    "seeds": dict(db.conn.execute(
                        "SELECT lifecycle_state,count(*) FROM amos_atoms WHERE id LIKE 'item-%' "
                        "GROUP BY lifecycle_state"
                    )),
                    "journal": service.verify_journal_chain()["status"],
                    "replay": service.verify_replay()["status"],
                }
    if segments:
        if __package__:
            from .journal_probe import probe as segment_probe
        else:
            from journal_probe import probe as segment_probe
        report["equal_captures"] = segment_probe(checkpoint, drain=True)
    return report
