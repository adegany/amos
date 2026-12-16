"""Shared workload mix and write timings for disposable project trials."""

from __future__ import annotations

import gc
import math
import threading
import time
from collections import Counter, defaultdict

MIX = ("exact", "frame", "packet", "capture", "scoped", "exact", "transition", "page")


def project_driver():
    """Load the optional host benchmark package only for end-to-end trials."""
    try:
        import amos_project_client
    except ModuleNotFoundError as exc:
        if exc.name != "amos_project_client":
            raise
        raise SystemExit(
            "Add the host's amos_project_client module to PYTHONPATH. "
            "See benchmarks/README.md for the project workload contract."
        ) from exc
    return amos_project_client


class WriteTrace:
    """Join content-free stage timings by logical attempt, including retries."""

    spans = {
        "client_wait": ("request", "pool_ready"),
        "body_parse": ("parse_start", "parsed"),
        "admission": ("parsed", "admitted"),
        "feedback": ("feedback_start", "feedback_done"),
        "prepare": ("prepare", "prepared"),
        "writer_wait": ("writer_queue", "writer_acquired"),
        "sqlite_begin": ("writer_acquired", "begun"),
        "writer_work": ("begun", "commit_start"),
        "commit": ("commit_start", "committed"),
        "encode": ("encode", "encoded"),
        "body_delivery": ("headers", "last_byte"),
        "decode": ("last_byte", "decoded"),
        "exact_read": ("exact_read", "decoded"),
    }

    def __init__(self, server, client, db_path):
        self.events = defaultdict(list)
        self.rows = defaultdict(list)
        self.server = server
        self.client = client
        self.wal = db_path.with_name(db_path.name + "-wal")
        self.gc_runs = 0
        self.gc_ns = 0
        self.gc_start = 0
        self.lock = threading.Lock()
        server.write_trace = client.write_trace = self.mark
        gc.callbacks.append(self.collect)

    def close(self):
        gc.callbacks.remove(self.collect)
        self.server.write_trace = self.client.write_trace = None

    def collect(self, phase, info):
        if phase == "start":
            self.gc_start = time.monotonic_ns()
        elif self.gc_start:
            self.gc_runs += 1
            self.gc_ns += time.monotonic_ns() - self.gc_start
            self.gc_start = 0

    def mark(self, key, stage):
        if key.startswith("trial-"):
            with self.lock:
                self.events[key].append((stage, time.monotonic_ns()))

    def counters(self):
        # The WAL checkpoint sequence changes on WAL restart. Observational
        # only, never issue a checkpoint on behalf of the benchmark.
        try:
            with self.wal.open("rb") as stream:
                sequence = stream.read(16)[12:16]
        except FileNotFoundError:
            sequence = None
        return (self.gc_runs, self.server.memory_policy_worker.status()["run_count"], sequence,
                self.gc_ns)

    def finish(self, key, kind, scheduled, started, ended, cpu, before):
        after = self.counters()
        with self.lock:
            events = self.events.pop(key, [])
        times = Counter()
        pending = {}
        for stage, timestamp in events:
            for name, (first, last) in self.spans.items():
                if stage == first:
                    pending[name] = timestamp
                if stage == last and name in pending:
                    times[name] += timestamp - pending.pop(name)
        row = {k: round(v / 1e6, 4) for k, v in times.items()}
        row.update(
            total=round(1000 * (ended - scheduled), 4),
            scheduled_wait=round(1000 * (started - scheduled), 4),
            process_cpu=round(1000 * cpu, 4),
            requests=sum(stage == "request" for stage, _ in events),
            commits=sum(stage == "committed" for stage, _ in events),
            gc=after[0] - before[0], policy_ticks=after[1] - before[1],
            gc_elapsed=round((after[3] - before[3]) / 1e6, 4),
            wal_restart=int(before[2] != after[2]),
        )
        self.rows[kind].append(row)

    def summary(self):
        result = {}
        for kind, rows in self.rows.items():
            keys = set().union(*rows)
            result[kind] = {
                "n": len(rows),
                "request_counts": dict(Counter(r["requests"] for r in rows)),
                "commit_counts": dict(Counter(r["commits"] for r in rows)),
                "p95": {k: sorted(r.get(k, 0) for r in rows)[math.ceil(len(rows) * 0.95) - 1]
                        for k in sorted(keys)},
                "slowest": sorted(rows, key=lambda r: r["total"], reverse=True)[:5],
            }
        return result
