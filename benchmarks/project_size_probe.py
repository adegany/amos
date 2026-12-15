"""Measure ordinary saves and appends with inline or revision-pinned Jev history."""

from __future__ import annotations

import argparse
import json
import shutil
import threading
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import amos
from amos.http_api import AmosHTTPServer
from cogito.amos import AmosClient
from cogito.executive.contracts import digest, encoded
from cogito.executive.memory import AmosMemory

if __package__:
    from .project_load import seed
    from .write_probe import stats
    from .write_workload import ProjectWrites, WriteTrace, restore_directory, seed_completed
else:
    from project_load import seed
    from write_probe import stats
    from write_workload import ProjectWrites, WriteTrace, restore_directory, seed_completed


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
        "text_bytes": {key: len(value["text"].encode()) for key, value in projections.items()},
        "same": {key: projections["complete"][key] == projections["without_operations"][key]
                 for key in ("tokens", "text", "vector")},
    }


def trial(operations, samples, *, inspect_index=False, compact=False, append=False, completed=None,
          compact_work=False, renew_lease=False):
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
                    if completed is not None:
                        leases = seed_completed(records, state, completed, active=renew_lease)
                    state["operations"] = {}
                    for n in range(operations):
                        records.remember(state, str(n), "review", {"step": n},
                                         {"record_ref": writes.definition})
                    history = digest(state["operations"])
                    # Start from the same actual inline project revision, so
                    # conversion and its first full read are timed separately.
                    records.commit(state, head, actor="load-test", reason="legacy")
                    progress = state.get("execution_progress_ref")
                    client.compact_project_operations = compact
                    if compact_work:
                        from cogito.executive import project_directory
                        client.compact_project_work = True
                    setup_start = time.monotonic()
                    state, head = records.load("save-0")
                    records.commit(state, head, actor="load-test", reason="setup")
                    setup_ms = (time.monotonic() - setup_start) * 1000
                    assert not (compact and operations) or "operation_history" in state
                    packed = compact_work and len(state["work"]) + len(state["runs"]) >= project_directory.MIN_ENTRIES
                    cold = AmosMemory(client, namespace="load-test", agent_id="load-test")
                    start = time.monotonic()
                    reopened = cold.work("project", "save-0")
                    cold_ms = (time.monotonic() - start) * 1000
                    assert reopened["work_details"]["project_state"] == state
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
                                if renew_lease:
                                    assert state["runs"]["live"] == leases[(n - 1) % 2]
                                    state["runs"]["live"] = leases[n % 2]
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
                    if completed is not None:
                        assert progress == result["execution_progress_ref"]
                        assert result["operational_index"]["open_run_ids"] == (["live"] if renew_lease else [])
                        snapshot = records.get(progress)
                        total = completed + int(renew_lease)
                        assert len(snapshot["tasks"]) == len(result["runs"]) == len(result["work"]) == total
                        assert all(t["satisfied"] and t["work_ref"] == result["work"][k]
                                   and t["run_ref"] == result["runs"][t["run_id"]]
                                   for k, t in snapshot["tasks"].items() if k != "active")
                        if renew_lease:
                            assert not snapshot["tasks"]["active"]["satisfied"]
                            assert result["runs"]["live"] == leases[(samples - 1) % 2]
            finally:
                client.close()
                server.shutdown()
                thread.join()
        with closing(amos.Amos(path)) as service:
            store = service.store
            head = store.get_memory_head(scope=memory.scope, series_kind="project_work", series_id="save-0")
            payload = store.get_atom(head["head_ref"])["payload"]
            state_bytes = len(encoded(payload["work_details"]["project_state"]).encode())
            if packed:
                assert restore_directory(store, memory, "save-0", payload)
            assert payload["work_details"]["project_state"] == result
            events, payload_bytes = store.conn.execute(
                "SELECT count(*), sum(length(CAST(payload AS BLOB))) FROM amos_event_journal "
                "WHERE graph_version>?", (revision,)
            ).fetchone()
            assert events == 3 * samples
            directories = store.conn.execute(
                "SELECT count(*) FROM amos_evidence WHERE source_type='cogito.jev.project_directory'"
            ).fetchone()[0]
            assert directories == int(packed)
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
                "compact_work": compact_work, "directory_pages_total": directories,
                "renew_lease": renew_lease,
                "cold_load_ms": round(cold_ms, 3),
                **({"completed_work": completed} if completed is not None else {}),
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
    parser.add_argument("--compact-project-work", action="store_true")
    parser.add_argument("--renew-lease", action="store_true",
                        help="alternate two saved run leases, leaving progress unchanged")
    parser.add_argument("--vary-completed-work", action="store_true",
                        help="hold 1024 operations constant and vary completed task/run pairs")
    args = parser.parse_args()
    if (args.compact_project_work or args.renew_lease) and not args.vary_completed_work:
        parser.error("work and lease probes require --vary-completed-work")
    if not 1 <= args.samples <= 256:
        parser.error("select 1 to 256 samples")
    sizes = [0, 32, 256, 1024]
    print(json.dumps([trial(1024 if args.vary_completed_work else n, args.samples,
                            inspect_index=args.index_probe, compact=args.compact,
                            append=args.append, compact_work=args.compact_project_work, renew_lease=args.renew_lease,
                            completed=n if args.vary_completed_work else None)
                      for n in (sizes[::-1] if args.reverse else sizes)]))
