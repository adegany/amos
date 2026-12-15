"""Compare v2 rollover and partitioning on identical, generated private snapshots."""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
import time
from contextlib import closing
from pathlib import Path

from amos import Amos
from amos.schemas import digest


def advance(service, n):
    return service.commit_memory_transaction(
        actor="bench", idempotency_key=f"write-{n}", receipt_source_type="probe",
        atoms=[{"id": f"goal-{n}", "type": "goal", "payload": {
            "objective": "Measure bounded rollover", "project_ref": "sample", "revision": n,
        }}],
        head_updates=[{"series_kind": "project_work", "series_id": "sample",
                       "new_head_ref": f"goal-{n}", "expected_head_version": n - 1,
                       "expected_head_ref": f"goal-{n-1}" if n > 1 else None}],
    )


def compact(store, events):
    result = store.compact_journal_segment(
        max_events=events, min_events=1, retain_tail_events=0,
        incremental=True, retain_full_segments=1,
    )
    if result["status"] != "completed":
        raise ValueError(result.get("reason"))
    return result


def setup(db, mib):
    with closing(Amos(db)) as service:
        store = service.store
        store.journal_proofs = {}
        # Archived payloads deliberately stress the decoded size boundary.
        # This compressible input does not emulate a real project's entropy.
        for start in range(0, mib, 16):
            for n in range(start, min(start + 16, mib)):
                service.commit_atom({
                    "id": f"cold-{n}", "type": "belief", "lifecycle_state": "archived",
                    "payload": {"claim": f"cold data {n} " + "x" * 1024**2},
                })
            compact(store, 16)
        n = 0
        while True:
            row = store.conn.execute("""
                SELECT json_extract(CAST(state_blob AS TEXT), '$.depth') AS depth
                FROM amos_journal_snapshots ORDER BY through_graph_version DESC LIMIT 1
            """).fetchone()
            if row and row[0] == 127:
                break
            n += 1
            if n > 128:
                raise ValueError("failed to create a v2 starting snapshot")
            advance(service, n)
            compact(store, 2)
        for i in range(1, 22):
            final = advance(service, n + i)
        return n + 21, final


def run(mib):
    with tempfile.TemporaryDirectory(prefix="amos-boundary-") as tmp:
        if shutil.disk_usage(tmp).free < (8 * 1024 + 6 * mib) * 1024**2:
            raise RuntimeError("insufficient disposable space")
        base = Path(tmp) / "source.db"
        version, final = setup(base, mib)
        results = {}
        for name in ("plain", "partition"):
            db = Path(tmp) / f"{name}.db"
            shutil.copyfile(base, db)
            rows = []
            with closing(Amos(db)) as service:
                store = service.store
                store.journal_proofs = {}
                store.partition_journal = name == "partition"
                for _ in range(21):
                    start = time.perf_counter_ns()
                    result = compact(store, 2)
                    rows.append({"ms": round((time.perf_counter_ns() - start) / 1e6, 3),
                                 "build": result["snapshot_build"],
                                 "raw": result["snapshot_uncompressed_bytes"],
                                 "encoded": result["snapshot_compressed_bytes"]})
            with closing(Amos(db)) as reopened:
                journal = reopened.verify_journal_chain()["status"]
                replay = reopened.verify_replay()["status"]
                if journal != "ok" or replay != "ok" or advance(reopened, version) != final:
                    raise ValueError("failed recovery or keyed retry")
                state = digest(reopened.store.latest_journal_snapshot()["state"])
                if state != digest(reopened.store.recover_previous_snapshot()["state"]):
                    raise ValueError("previous generation did not recover")
                results[name] = dict(measurements=rows, journal=journal, replay=replay,
                                     digest=state, retry=True, recovered=True)
        if results["plain"]["digest"] != results["partition"]["digest"]:
            raise ValueError("partitions changed replay state")
        return {"archived_mib": mib, "equal": True, **results}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archived-mib", type=int, default=8, choices=range(1, 385),
                        metavar="1..384")
    print(json.dumps(run(parser.parse_args().archived_mib), sort_keys=True))
