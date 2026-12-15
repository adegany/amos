"""Compare warm AMOS writes. Uses only fresh databases and private loopback ports."""

from __future__ import annotations

import argparse
import http.client
import json
import math
import shutil
import tempfile
import threading
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path

import amos
from amos.http_api import AmosHTTPServer
from cogito.amos import AmosClient
from cogito.executive.memory import AmosMemory

if __package__:
    from .project_load import SCOPE, seed
else:
    from project_load import SCOPE, seed


def stats(values):
    data = sorted(values)
    return {
        "n": len(data),
        **{f"p{p}": round(data[math.ceil(len(data) * p / 100) - 1] / 1e6, 4)
           for p in (50, 95, 99)},
        "over_35_ms": sum(ns > 35_000_000 for ns in data),
    }


def run(args):
    if not __debug__:
        raise ValueError("Validation requires an interpreter without -O")
    results = defaultdict(list)
    sizes = {}
    with tempfile.TemporaryDirectory(prefix="amos-write-") as directory:
        path = Path(directory) / "fixture.db"

        def check_space():
            if shutil.disk_usage(directory).free < 2**30:
                raise RuntimeError("Temporary disk stop limit")

        check_space()
        seed(path, 80, 64, ("capture", "transition"), False)
        options = {"checkpoint_every": args.checkpoint_every} if args.checkpoint_every else {}
        if args.checkpoint_changes:
            options["checkpoint_changes"] = args.checkpoint_changes
        with AmosHTTPServer(("127.0.0.1", 0), str(path), **options) as server:
            if args.transport != "default":
                handler = server.RequestHandlerClass
                handler.disable_nagle_algorithm = args.transport == "nodelay"
                handler.wbufsize = 8192 if args.transport == "buffered" else 0
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            client = AmosClient(
                f"http://127.0.0.1:{server.server_port}",
                amos_checkout=Path(amos.__file__).resolve().parents[2], timeout=5,
            )
            memory = AmosMemory(client, namespace="load-test", agent_id="load-test")
            store = server.amos.store
            persistent = http.client.HTTPConnection(*server.server_address, timeout=5)
            try:
                def head(project):
                    return store.get_memory_head(
                        scope=SCOPE, series_kind="project_work", series_id=project
                    )

                prior = {}
                details = {"summary": "review " * 64}
                if args.case == "transport":
                    memory.transition("project", "one", "Review evidence", "active", [],
                                      "seed", {}, work_details=details)
                    ref = head("one")["head_ref"]
                    body = json.dumps(dict(
                        profile="amos.canonical-record-batch.v1", payload_only=True,
                        scope=SCOPE, atom_ids=[ref], heads=[], requester="load-test",
                        target_processor="cogito.jev", include_archived=True,
                        include_low_health=True, include_conflicts=False,
                        include_superseded=True,
                    )).encode()

                modes = {
                    "transitions": ["first", "advance"],
                    "transport": ["close", "keep-alive"],
                    "captures": ["direct_full", "direct_compact", "http_full", "http_compact"],
                }[args.case]
                payload = {"value": "x" * args.value_bytes}
                for n in range(-3, args.samples):
                    if n % 10 == 0:
                        check_space()
                    index = n % len(modes)
                    for kind in modes[index:] + modes[:index]:
                        key = f"{kind}-step-{n}"
                        if args.case == "transitions":
                            project = "one" if kind == "advance" else f"new-{n}"
                            old = prior if kind == "advance" else {}
                            start = time.perf_counter_ns()
                            receipt = memory.transition(
                                "project", project, "Review evidence", "active", [],
                                key, old, work_details=details,
                            )
                            elapsed = time.perf_counter_ns() - start
                            actual = head(project)
                            assert receipt and actual["head_version"] == old.get("head_version", 0) + 1
                            if kind == "advance":
                                prior = actual
                        elif args.case == "transport":
                            conn = persistent if kind == "keep-alive" else http.client.HTTPConnection(
                                *server.server_address, timeout=5
                            )
                            start = time.perf_counter_ns()
                            conn.request("POST", "/v1/canonical-records:batch-get", body,
                                         {"Connection": kind, "Content-Type": "application/json"})
                            response = conn.getresponse()
                            headers = time.perf_counter_ns()
                            raw = response.read()
                            end = time.perf_counter_ns()
                            assert response.status == 200 and ref in json.loads(raw)["items_by_id"]
                            assert response.will_close == (kind == "close")
                            if kind == "close":
                                conn.close()
                            if n >= 0:
                                results[kind + "_body"].append(end - headers)
                                results[kind + "_headers"].append(headers - start)
                            elapsed = end - start
                        else:
                            capture = server.amos.capture_event if kind.startswith("direct") else client.capture_event
                            opts = dict(source_type="test", actor="load-test", source_ref=key,
                                        scope=SCOPE, idempotency_key=key, payload=payload,
                                        compact_receipt=kind.endswith("compact"))
                            start = time.perf_counter_ns()
                            result = capture(**opts)
                            elapsed = time.perf_counter_ns() - start
                            assert result["evidence"]["evidence_id"]
                            if n == 0:
                                sizes[kind] = len(json.dumps(result, separators=(",", ":")))
                        if n >= 0:
                            results[kind].append(elapsed)
                ticks = server.memory_policy_worker.status()["run_count"]
            finally:
                persistent.close()
                client.close()
                server.shutdown()
                thread.join()
        with closing(amos.Amos(path)) as reopened:
            assert reopened.verify_replay()["status"] == "ok"
            assert reopened.verify_journal_chain()["status"] == "ok"
            return {
                "parameters": vars(args),
                "milliseconds": {key: stats(data) for key, data in results.items()},
                "response_bytes": sizes, "maintenance_ticks": ticks,
                "precheckpoints": server.checkpoints.status() if getattr(server, "checkpoints", None) else {},
                "revision": reopened.store.graph_version(),
                "replay": "ok", "journal": "ok",
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=["transitions", "transport", "captures"],
                        default="transitions")
    parser.add_argument("--transport", choices=["default", "split", "nodelay", "buffered"],
                        default="default")
    parser.add_argument("--samples", type=int, default=1000)
    parser.add_argument("--value-bytes", type=int, default=16)
    parser.add_argument("--checkpoint-every", type=int, default=0)
    parser.add_argument("--checkpoint-changes", type=int, default=0)
    args = parser.parse_args()
    if (args.samples < 1 or min(args.checkpoint_every, args.checkpoint_changes) < 0
            or (args.checkpoint_every and args.checkpoint_changes)
            or not 0 <= args.value_bytes <= 8 * 1024**2):
        parser.error("invalid trial size")
    print(json.dumps(run(args), sort_keys=True))
