"""Prove rollback on generated data, without overwriting newer writes with an old backup."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path


def capture(service, name):
    return service.capture_event(source_type="test", source_ref=name, payload={"key": name},
                                 actor="review", idempotency_key=name, compact_receipt=True)


def verify(service, expected, packet):
    revision = service.store.graph_version()
    for key, receipt in expected.items():
        assert capture(service, key) == receipt
        assert service.store.get_evidence(receipt["evidence"]["evidence_id"])["payload"] == {"key": key}
    assert service.store.graph_version() == revision
    assert service.store.get_packet_feedback_receipt(packet)
    assert service.verify_journal_chain()["status"] == service.verify_replay()["status"] == "ok"
    assert service.store.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"


def run(previous, *, partitions=False):
    from amos import Amos

    with tempfile.TemporaryDirectory(prefix="amos-rollback-") as directory:
        db = Path(directory) / "candidate.db"
        backup = Path(directory) / "backup.db"
        restore = Path(directory) / "restore.db"
        with closing(Amos(db)) as service:
            service.store.enable_bounded_maintenance()
            service.store.partition_journal = partitions
            service.commit_atom({"id": "review", "type": "belief", "payload": {"claim": "review"}})
            packet = service.retrieve_atom("review", run_policy=False)["packet_id"]
            expected = {"before": capture(service, "before")}
            sealed = 0
            for n in range(38 if partitions else 4):
                capture(service, f"segment-{n}")
                if partitions:
                    service.commit_atom({"id": f"v{n}", "type": "belief",
                                         "payload": {"claim": f"review {n}"}})
                segment = service.store.compact_journal_segment(
                    min_events=1, retain_tail_events=0, incremental=True, retain_full_segments=1,
                )
                sealed += int(segment["snapshot_build"] == "partition_seal")
            if partitions:
                assert sealed >= 2
            with closing(sqlite3.connect(backup)) as target:
                service.store.conn.backup(target)
            expected["after"] = capture(service, "after")

        with closing(sqlite3.connect(backup)) as source, closing(sqlite3.connect(restore)) as target:
            source.backup(target)
        with closing(Amos(restore)) as restored:
            verify(restored, {"before": expected["before"]}, packet)
            assert restored.store.get_idempotency(restored.store.conn, "review", "after") is None

        old = subprocess.run(
            [sys.executable, "-B", "-I", str(Path(__file__).resolve()), "--prior",
             str(previous / "src"), str(db)],
            input=json.dumps([expected, packet]), text=True, stdout=subprocess.PIPE,
            check=True, timeout=90,
        )
        expected["rollback"] = json.loads(old.stdout)
        with closing(Amos(db)) as current:
            verify(current, expected, packet)
            if partitions:
                assert not current.store.conn.execute("SELECT 1 FROM amos_journal_seals").fetchone()
                assert not current.store.conn.execute(
                    "SELECT 1 FROM amos_journal_pins WHERE owner LIKE 'sealed:%'"
                ).fetchone()
            return {"restored": True, "old_reader_and_writer": True, "partition_seals": sealed,
                    "prior_compaction": partitions,
                    "idempotent_retries": len(expected),
                    "feedback": True, "journal": "ok", "replay": "ok", "integrity": "ok"}


if __name__ == "__main__":
    if not __debug__:
        raise ValueError("validation requires an interpreter without -O")
    if sys.argv[1] == "--prior":
        sys.path.insert(0, sys.argv[2])
        from amos import Amos
        with closing(Amos(sys.argv[3])) as prior:
            expected, packet = json.load(sys.stdin)
            verify(prior, expected, packet)
            receipt = capture(prior, "rollback")
            prior.store.compact_journal_segment(
                min_events=1, retain_tail_events=0, retain_snapshots=1, incremental=True,
            )
            verify(prior, expected, packet)
            print(json.dumps(receipt))
    else:
        print(json.dumps(run(Path(sys.argv[1]).resolve(), partitions="--partition-journal" in sys.argv)))
