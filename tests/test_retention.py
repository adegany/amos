"""Physical deletion must tolerate references arriving after the planning snapshot."""

import os
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from amos import Amos
from amos.store import _RETENTION_CHANGE_LIMIT


def add(service, key, state="active", **fields):
    service.commit_atom({
        "id": key, "type": "semantic", "lifecycle_state": state,
        "payload": {"summary": key}, "updated_at": "2000-01-01T00:00:00Z", **fields,
    })


def configure(service):
    service.configure_memory_policy(
        maintenance={"enabled": False}, distillation={"enabled": False},
        maintenance_distiller={"enabled": False}, decay={"enabled": False},
        storage_cleanup={
            "delete_archived_after_seconds": 0, "write_batch_size": 1,
            "journal_compaction": {"enabled": False},
            "sqlite_compaction": {"checkpoint_wal": False, "incremental_vacuum": False},
        },
    )


def cleanup(service):
    configure(service)
    return service.run_memory_policy(force=True)["results"]["storage_cleanup"]


def test_payload_scan_allows_concurrent_writes_and_preserves_late_dependencies(
    amos, monkeypatch
):
    store = amos.store
    store.enable_bounded_maintenance()
    add(amos, "existing")
    for key in ("a", "b", "c", "d"):
        add(amos, key, "archived")
    scan = store._retention_payload_refs
    passes = []
    with closing(Amos(store.path)) as other:
        def intervene(conn, candidates, *, changed_only):
            assert store.in_read_snapshot and not store.in_write_transaction
            passes.append(changed_only)
            if not changed_only:
                # Both commits land after the snapshot was pinned.
                add(other, "new", "proposed", payload={"summary": "new", "link": [["b"]]})
                other.update_atom("existing", payload_patch={"link": "c"}, expected_version=1)
                assert store.get_atom("new") is None
            return scan(conn, candidates, changed_only=changed_only)

        monkeypatch.setattr(store, "_retention_payload_refs", intervene)
        result = cleanup(amos)

    assert passes == [False, True, True, True, True]
    assert result["reference_protection"]["by_reason"]["hot_payload"] == 2
    assert result["deleted_atom_refs"] == ["a", "d"]
    assert not store.conn.execute("SELECT 1 FROM amos_retention_changes").fetchone()
    assert amos.verify_replay()["status"] == "ok"


def test_change_after_delta_read_defers_deletion_and_retry_is_safe(amos, monkeypatch):
    add(amos, "target", "archived")
    add(amos, "unrelated", "archived")
    store = amos.store
    scan = store._retention_payload_refs
    with closing(Amos(store.path)) as other, monkeypatch.context() as patch:
        def change_during_read(conn, candidates, *, changed_only):
            result = scan(conn, candidates, changed_only=changed_only)
            if changed_only:
                other.update_atom("owner", payload_patch={"value": "target"}, expected_version=1)
            else:
                add(other, "owner")
            return result

        patch.setattr(store, "_retention_payload_refs", change_during_read)
        result = cleanup(amos)

    assert result["catchup_pending"]
    assert result["atom_scan"]["deferred_by_reference_changes"]
    assert result["deleted_atom_refs"] == []
    assert store.get_tombstone("target") is None
    assert cleanup(amos)["deleted_atom_refs"] == ["unrelated"]
    assert store.get_atom("target") and store.get_tombstone("unrelated")
    assert amos.verify_replay()["status"] == "ok"


def test_batch_rechecks_head_promotion_leases_evidence_and_both_edge_directions(amos):
    store = amos.store
    add(amos, "cold", "archived", payload={"summary": "cold", "ref": "nested"})
    add(amos, "owner")
    candidates = ["cold", "nested", "leased", "evidence", "in", "out", "previous"]
    with store.track_retention_changes() as token:
        with store.transaction() as conn:
            store.put_memory_head(conn, {
                "series_kind": "project_work", "series_id": "one", "head_ref": "cold",
                "head_version": 1, "journal_event_id": "event", "updated_at": "now",
            })
            # No version or journal advance. The guard must see this write anyway.
            conn.execute("""UPDATE amos_atoms SET evidence_refs='["evidence"]' WHERE id='owner'""")
            for source, target, relation in (
                ("in", "owner", "rel:uses"),
                ("cold", "out", "rel:uses"),
                ("owner", "previous", "rel:supersedes"),
            ):
                store.insert_edge(conn, amos.graph._edge(source, target, relation, {}))
            store.sync_reference_leases(
                owner_ref="external", target_refs=["leased"], scope={}, replace=True
            )
        with store.retention_batch(token, candidates, protect_hot_references=True) as (_, result):
            assert result["by_reason"] == {
                "current_head": {"cold"}, "reference_lease": {"leased"},
                "hot_payload": {"nested", "evidence"}, "hot_edge": {"in", "out"},
            }
            assert result["refs"] == set(candidates) - {"previous"}
        with store.retention_batch(token, candidates, protect_hot_references=False) as (_, result):
            assert result["refs"] == {"cold", "leased"}


def test_overflow_rollback_and_replaced_scan_fail_closed(amos):
    store = amos.store
    add(amos, "owner")
    change = "UPDATE amos_atoms SET payload=payload WHERE id='owner'"

    def valid(token):
        with store.retention_batch(token, ["target"], protect_hot_references=True) as (_, result):
            return result is not None

    with store.track_retention_changes() as old:
        with pytest.raises(RuntimeError, match="abort"), store.transaction() as conn:
            conn.execute(change)
            raise RuntimeError("abort")
        assert store.conn.execute("SELECT count(*) FROM amos_retention_changes").fetchone()[0] == 1
        assert valid(old)
        with store.track_retention_changes() as current:
            assert not valid(old) and valid(current)
            with store.transaction() as conn:
                conn.executemany(change, [()] * (_RETENTION_CHANGE_LIMIT + 50))
            assert not valid(current)
            rows = store.conn.execute("SELECT count(*) FROM amos_retention_changes").fetchone()[0]
            assert rows == _RETENTION_CHANGE_LIMIT + 1
        assert not valid(old)
    assert not store.conn.execute("SELECT 1 FROM amos_retention_changes").fetchone()


def test_crash_between_batches_keeps_receipts_and_rescans_on_restart(tmp_path):
    db = tmp_path / "recovery.db"
    with closing(Amos(db)) as service:
        for key in ("a", "b", "c"):
            add(service, key, "archived")
        configure(service)

    # Kill the second deletion after physically removing its row, before commit.
    child = """
import os, sys
from amos import Amos
service = Amos(sys.argv[1])
purge = service.store.purge_atom_projection
def interrupt(conn, ref):
    result = purge(conn, ref)
    if ref == "b":
        os._exit(17)
    return result
service.store.purge_atom_projection = interrupt
service.run_memory_policy(force=True)
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", child, str(db)], cwd=tmp_path, timeout=15,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
    )
    assert result.returncode == 17
    with closing(Amos(db)) as service:
        store = service.store
        assert store.get_atom("a") is None and store.get_tombstone("a")
        assert store.get_atom("b") and store.get_tombstone("b") is None
        assert service.verify_replay()["status"] == "ok"
        add(service, "owner", payload={"summary": "after restart", "ref": "b"})
        assert cleanup(service)["deleted_atom_refs"] == ["c"]
        assert not store.conn.execute("SELECT 1 FROM amos_retention_changes").fetchone()
        assert service.verify_replay()["status"] == "ok"
        assert service.verify_journal_chain()["status"] == "ok"
