"""Measure ordinary saves and appends with inline or revision-pinned Jev history."""

from __future__ import annotations

import argparse
import json
import shutil
import threading
import time
from contextlib import closing
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import amos
from amos import smp
from amos.http_api import AmosHTTPServer
from cogito.amos import AmosClient
from cogito.executive.contracts import digest, encoded
from cogito.executive.memory import AmosMemory

if __package__:
    from .project_load import seed
    from .write_probe import stats
    from .write_workload import ProjectWrites, WriteTrace
else:
    from project_load import seed
    from write_probe import stats
    from write_workload import ProjectWrites, WriteTrace


def hash_probe(service, text, expected):
    """Compare equal vector outputs with two isolated, bounded hash caches."""
    results = {}
    for size in (32768, 131072):
        cached = lru_cache(maxsize=size)(smp._ngram_hash.__wrapped__)
        with patch.object(smp, "_ngram_hash", cached):
            assert service.smp.encode(text) == expected
            before = cached.cache_info()
            elapsed = []
            for _ in range(8):
                start = time.perf_counter_ns()
                vector = service.smp.encode(text)
                elapsed.append(time.perf_counter_ns() - start)
                assert vector == expected
            after = cached.cache_info()
            results[size] = {
                "ms": stats(elapsed), "same_vector": True,
                "hits_per_call": (after.hits - before.hits) // len(elapsed),
                "misses_per_call": (after.misses - before.misses) // len(elapsed),
                "entries": after.currsize,
            }
    return results


def index_probe(service, scope):
    """Time two in-memory search projections of one immutable, reopened record."""
    head = service.store.get_memory_head(scope=scope, series_kind="project_work", series_id="save-0")
    atom = service.store.get_atom(head["head_ref"])
    payload = atom["payload"]
    details = payload["work_details"]
    state = details["project_state"]
    reduced = {**atom, "payload": {**payload, "work_details": {
        **details, "project_state": {**state, "operations": {}},
    }}}
    timings = {"complete": [], "without_operations": [], "encode_complete_text": []}
    projections = {}
    revision = service.store.graph_version()
    for n in range(-2, 16):
        for name in (("complete", "without_operations") if n % 2
                     else ("without_operations", "complete")):
            candidate = atom if name == "complete" else reduced
            start = time.perf_counter_ns()
            result = service.indexes._search_index_for_atom(candidate)
            elapsed = time.perf_counter_ns() - start
            projections[name] = result
            if n >= 0:
                timings[name].append(elapsed)
        text = projections["complete"]["text"]
        start = time.perf_counter_ns()
        vector = service.smp.encode(text)
        elapsed = time.perf_counter_ns() - start
        assert vector == projections["complete"]["vector"]
        if n >= 0:
            timings["encode_complete_text"].append(elapsed)
    assert service.store.graph_version() == revision
    return {
        "ms": {key: stats(values) for key, values in timings.items()},
        "hash_cache": hash_probe(service, text, projections["complete"]["vector"]),
        "text_bytes": {key: len(value["text"].encode()) for key, value in projections.items()},
        "same": {key: projections["complete"][key] == projections["without_operations"][key]
                 for key in ("tokens", "text", "vector")},
    }


def trial(operations, samples, *, inspect_index=False, compact=False, append=False):
    if not __debug__:
        raise ValueError("verification requires assertions")
    with TemporaryDirectory(prefix="amos-project-size-") as tmp:
        path = Path(tmp) / "generated.db"
        seed(path, 80, 64, ("save",), False)
        checks = []
        wire = [0, 0]
        with AmosHTTPServer(("127.0.0.1", 0), str(path),
                            transaction_captures=True, checkpoint_changes=256) as server:
            class Measured(server.RequestHandlerClass):
                def send_header(self, keyword, value):
                    if keyword == "Content-Length":
                        wire[0] += int(self.headers.get("Content-Length", 0))
                        wire[1] += int(value)
                    super().send_header(keyword, value)

            server.RequestHandlerClass = Measured
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            client = AmosClient(
                f"http://127.0.0.1:{server.server_port}",
                amos_checkout=Path(amos.__file__).resolve().parents[2],
                reuse_loaded_project=True, bundle_project_receipt=True,
                compact_project_operations=False,
            )
            try:
                memory = AmosMemory(client, namespace="load-test", agent_id="load-test")
                args = SimpleNamespace(words=64, value_bytes=16, noisy_project=False,
                                       project_lifetime=12, clients=1, bundle_project_receipt=True)
                with closing(ProjectWrites(path, memory, ("save",), args)) as writes:
                    records = writes.records
                    state, head = records.load("save-0")
                    state["operations"] = {}
                    for n in range(operations):
                        records.remember(state, str(n), "review", {"step": n},
                                         {"record_ref": writes.definition})
                    history = digest(state["operations"])
                    # Start from the same actual inline project revision, so
                    # conversion and its first full read are timed separately.
                    records.commit(state, head, actor="load-test", reason="legacy")
                    client.compact_project_operations = compact
                    setup_start = time.monotonic()
                    state, head = records.load("save-0")
                    records.commit(state, head, actor="load-test", reason="setup")
                    setup_ms = (time.monotonic() - setup_start) * 1000
                    assert not (compact and operations) or "operation_history" in state
                    loads, saves, totals = [], [], []
                    with closing(WriteTrace(server, client, path)) as trace:
                        for n in range(-4, samples):
                            if shutil.disk_usage(tmp).free < 2**30 or path.stat().st_size > 2**30:
                                raise RuntimeError("private fixture disk limit")
                            if n == 0:
                                wire[:] = [0, 0]
                                revision = server.amos.store.graph_version()
                            key = f"trial-project-size-{n}"
                            before = trace.counters()
                            cpu = time.process_time()
                            start = time.monotonic()
                            with client.write_operation(trace_id=key):
                                state, head = records.load("save-0")
                                loaded = time.monotonic()
                                if append:
                                    key_id = f"append-{n}"
                                    assert records.operation(state, key_id, "review", {"step": n}) is None
                                    records.remember(state, key_id, "review", {"step": n},
                                                     {"record_ref": writes.definition})
                                result = records.commit(state, head, actor="load-test", reason="review")
                            end = time.monotonic()
                            trace.finish(key, "warm" if n < 0 else "save", start, start,
                                         end, time.process_time() - cpu, before)
                            assert result["version"] == head["head_version"] + 1
                            if n >= 0:
                                checks.append(("save", "save-0", result["version"], result["last_receipt_ref"]))
                                loads.append((loaded - start) * 1e9)
                                saves.append((end - loaded) * 1e9)
                                totals.append((end - start) * 1e9)
                        timing = trace.summary()["save"]
                        if not append:
                            assert timing["request_counts"] == {2: samples}
                            assert timing["commit_counts"] == {2: samples}
                    measured_wire = tuple(wire)
                    content = records.all_operations(result)
                    if append:
                        for n in range(-4, samples):
                            assert content.pop(digest(["review", f"append-{n}"])) == {
                                "input_digest": digest({"step": n}), "result": {"record_ref": writes.definition},
                            }
                    assert digest(content) == history
                    state_bytes = len(encoded(result).encode())
            finally:
                client.close()
                server.shutdown()
                thread.join()
        with closing(amos.Amos(path)) as service:
            store = service.store
            events, payload_bytes = store.conn.execute(
                "SELECT count(*), sum(length(CAST(payload AS BLOB))) FROM amos_event_journal "
                "WHERE graph_version>?", (revision,)
            ).fetchone()
            assert events == 3 * samples
            pages = store.conn.execute(
                "SELECT count(*) FROM amos_evidence e JOIN amos_event_journal j ON j.event_id=e.event_id "
                "WHERE j.graph_version>? AND e.source_type='cogito.jev.project_operations'", (revision,)
            ).fetchone()[0]
            if compact and append:
                assert pages >= samples
            else:
                assert pages == 0
            assert all(writes.verify(store, check) for check in checks)
            assert service.verify_journal_chain()["status"] == service.verify_replay()["status"] == "ok"
            return {
                "operations": operations, "samples": samples, "canonical_state_bytes": state_bytes,
                "setup_ms": round(setup_ms, 3), "compact": compact, "append": append,
                "pages_written": pages,
                "request_bytes_per_save": round(measured_wire[0] / samples),
                "response_bytes_per_save": round(measured_wire[1] / samples),
                "event_payload_bytes_per_save": round(payload_bytes / samples),
                "ms": {"load": stats(loads), "commit_path": stats(saves), "total": stats(totals)},
                "trace": timing, "verified": len(checks), "journal": "ok", "replay": "ok",
                "precheckpoints": server.checkpoints.status(),
                **({"index_probe": index_probe(service, memory.scope)} if inspect_index else {}),
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", type=int, default=60)
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--index-probe", action="store_true")
    parser.add_argument("--compact", action="store_true")
    parser.add_argument("--append", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.samples <= 256:
        parser.error("select 1 to 256 samples")
    sizes = [0, 32, 256, 1024]
    print(json.dumps([trial(n, args.samples, inspect_index=args.index_probe,
                            compact=args.compact, append=args.append)
                      for n in (sizes[::-1] if args.reverse else sizes)]))
