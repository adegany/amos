"""One guarded writer, three independently replayable events."""
import json
import os
from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

from amos import Amos, ValidationError
from amos.errors import CASConflict, IdempotencyConflict
from amos.schemas import digest, normalize_evidence


def update(name, previous=None):
    return {
        "actor": "worker", "idempotency_key": name, "receipt_source_type": "test.receipt",
        "atoms": [{"type": "goal", "id": name,
                   "payload": {"project_ref": "one", "objective": "review",
                               "revision": 2 if previous else 1}}],
        "head_updates": [{"series_kind": "project_work", "series_id": "one",
                          "new_head_ref": name, "expected_head_ref": previous,
                          "expected_head_version": 1 if previous else 0}],
    }


def setup(service):
    service.commit_memory_transaction(**update("first"))
    capture = {"source_ref": "step-2", "source_type": "test.step",
               "payload": {"version": 2, "text": "λ"}, "captured_at": "2026-03-14T08:10:00+00:00"}
    capture["evidence_id"] = normalize_evidence(capture)["evidence_id"]
    request = update("second", "first")
    request["prior_read"] = {"target_processor": "test",
                             "payload_digest": digest(service.store.get_atom("first")["payload"])}
    request["transaction_capture"] = capture
    request["atoms"][0]["payload"]["source_refs"] = [capture["evidence_id"]]
    return request


def check_rollback(amos, request, revision=2):
    store = amos.store
    assert store.graph_version() == revision and not store.get_atom("second")
    assert store.get_evidence(request["transaction_capture"]["evidence_id"]) is None
    for key in ("step-2", "second", "second:receipt"):
        assert store.get_idempotency(store.conn, "worker", key) is None


@pytest.mark.parametrize("published", [False, True])
def test_three_events_one_commit_and_ordinary_retry(amos, monkeypatch, published):
    request = setup(amos)
    if published:
        amos.indexes.rebuild()
    store = amos.store
    indexes = []
    original = store.append_event

    def check(conn, **kw):
        if kw["event_type"] == "memory_transaction_committed":
            successor = next(a for a in kw["payload"]["projected_atoms"] if a["id"] == "second")
            indexes.append(amos.indexes._search_index_for_atom(successor))
        return original(conn, **kw)

    monkeypatch.setattr(store, "append_event", check)
    changes = []
    store.checkpoint_notify = changes.append
    result = amos.commit_memory_transaction(**request)
    assert len(changes) == 1
    assert list(store.get_atom("second")["index_refs"].values()) == indexes
    capture = request["transaction_capture"]
    assert result["capture_id"] == capture["evidence_id"]
    evidence = store.get_evidence(result["capture_id"])
    assert evidence["captured_at"] == capture["captured_at"]
    assert evidence["payload"] == capture["payload"]
    assert store.get_evidence(result["receipt_id"])["payload"]["capture_id"] == result["capture_id"]
    assert store.graph_version() == 5
    assert [event["idempotency_key"] for event in store.list_live_events()][-3:] == [
        "step-2", "second", "second:receipt"]
    assert amos.commit_memory_transaction(**request) == result
    ordinary = amos.capture_event(
        source_type="test.step", payload=capture["payload"], source_ref="step-2",
        actor="worker", idempotency_key="step-2",
        access_policy={"visibility": ["all"], "mutable_by": ["owner"], "sensitivity": "normal"},
    )
    assert ordinary["evidence"]["evidence_id"] == result["capture_id"]
    assert store.graph_version() == 5
    request["atoms"][0]["payload"]["objective"] = "altered"
    with pytest.raises(IdempotencyConflict):
        amos.commit_memory_transaction(**request)
    assert amos.verify_replay()["status"] == "ok"


@pytest.mark.parametrize("failure", [
    "wrong_id", "wrong_scope", "missing_guard", "missing_receipt", "extra", "reserved_key",
    "timestamp", "missing_citation", "revoked", "race", "late_error", "altered_payload",
])
def test_failure_cannot_leave_staged_evidence(amos, monkeypatch, failure):
    request = setup(amos)
    capture = request["transaction_capture"]
    error = ValidationError
    if failure == "wrong_id":
        capture["evidence_id"] = "not-canonical"
    elif failure == "wrong_scope":
        request["scope"] = {"namespace": "other"}
    elif failure == "missing_guard":
        del request["prior_read"]
    elif failure == "missing_receipt":
        del request["receipt_source_type"]
    elif failure == "extra":
        capture["access_policy"] = {}
    elif failure == "reserved_key":
        capture["source_ref"] = "second:receipt"
    elif failure == "timestamp":
        capture["captured_at"] = "2026-03-01"
    elif failure == "missing_citation":
        request["atoms"][0]["payload"].pop("source_refs")
    elif failure == "altered_payload":
        capture["payload"]["version"] = 3
    elif failure == "revoked":
        amos.update_atom("first", set_fields={"access_policy": {"visibility": ["other"]}})
        error = CASConflict
    elif failure == "race":
        amos.commit_memory_transaction(**update("winner", "first"))
        error = CASConflict
    else:
        real = amos.continuity._capture_event

        def fail(**kw):
            result = real(**kw)
            if kw["source_ref"] == "second:receipt":
                raise RuntimeError("fail after final insert")
            return result

        monkeypatch.setattr(amos.continuity, "_capture_event", fail)
        error = RuntimeError
    revision = amos.store.graph_version()
    with pytest.raises(error):
        amos.commit_memory_transaction(**request)
    check_rollback(amos, request, revision)


@pytest.mark.parametrize("collision", ["id", "key", "pending"])
def test_conflicting_capture_cannot_be_rebound(amos, collision):
    request = setup(amos)
    capture = request["transaction_capture"]
    forged = dict(capture, payload={"different": True})
    if collision == "key":
        amos.capture_event(source_type="other", source_ref="step-2", idempotency_key="step-2",
                           actor="worker", payload={})
    elif collision == "id":
        amos.commit_memory_transaction(evidence=[forged])
    else:
        request["evidence"] = [forged]
    revision = amos.store.graph_version()
    with pytest.raises((ValidationError, IdempotencyConflict)):
        amos.commit_memory_transaction(**request)
    assert amos.store.graph_version() == revision and not amos.store.get_atom("second")


@pytest.mark.parametrize("case", ["mixed", "missing", "hidden", "ambiguous", "changed", "uncited"])
def test_provenance_is_typed_scoped_and_rechecked(amos, monkeypatch, case):
    request = setup(amos)
    r = amos.capture_event(source_type="example", source_ref="source", payload={},
                           access_policy={"visibility": ["private"]} if case == "hidden" else None)
    ref = r["evidence"]["evidence_id"]
    if case == "missing":
        ref = "unknown"
    elif case == "ambiguous":
        amos.commit_atom({"id": ref, "type": "belief", "payload": {"claim": "also an atom"}})
    elif case == "changed":
        original = amos.continuity._classify_refs

        def drift(*args, **kwargs):
            result = original(*args, **kwargs)
            if amos.store.in_write_transaction:
                result["atom_refs"].extend(result["evidence_refs"])
                result["evidence_refs"] = []
            return result

        monkeypatch.setattr(amos.continuity, "_classify_refs", drift)
    request["provenance_read"] = {"requester": "worker", "target_processor": "test"}
    request["atoms"].append({
        "id": "lesson", "type": "semantic", "evidence_refs": ["first", ref],
        "payload": {"statement": "lesson", "source_refs": [] if case == "uncited" else ["first", ref]},
    })
    revision = amos.store.graph_version()
    if case == "mixed":
        result = amos.commit_memory_transaction(**request)
        lesson = amos.store.get_atom("lesson")
        assert lesson["evidence_refs"] == [ref] and lesson["payload"]["source_refs"] == ["first", ref]
        assert amos.commit_memory_transaction(**request) == result
        assert amos.verify_replay()["status"] == "ok"
    else:
        with pytest.raises(CASConflict if case == "changed" else ValidationError):
            amos.commit_memory_transaction(**request)
        check_rollback(amos, request, revision)
        assert amos.store.get_atom("lesson") is None


def attach_page(request):
    page = {"source_type": "test.operations", "source_ref": "operation-page",
            "payload": {"version": 2, "entries": {"key": {"result": "kept"}}},
            "access_policy": {"visibility": ["worker"], "mutable_by": ["owner"], "sensitivity": "normal"},
            "captured_at": "2026-03-14T08:10:00+00:00"}
    page["evidence_id"] = normalize_evidence(page)["evidence_id"]
    request["atoms"][0]["payload"]["operation_page"] = page["evidence_id"]
    request["verify_new_evidence"] = True
    request["evidence"] = [page]
    return page


@pytest.mark.parametrize("case", [
    "key", "payload", "policy", "checksum", "scope", "existing", "atom", "duplicate", "late", "skip",
])
def test_verified_evidence_rejects_collisions_and_rolls_back(amos, monkeypatch, case):
    request = setup(amos)
    page = attach_page(request)
    ref = page["evidence_id"]
    error = ValidationError
    if case == "key":
        page["source_ref"] = "different"
    elif case == "payload":
        page["payload"]["version"] += 1
    elif case == "policy":
        page["access_policy"]["visibility"] = ["all"]
    elif case == "checksum":
        page["checksum"] = "untrusted"
    elif case == "scope":
        page["scope"] = {"namespace": "different"}
    elif case == "existing":
        amos.commit_memory_transaction(evidence=[dict(page, payload={"different": True})])
    elif case == "atom":
        amos.commit_atom({"type": "belief", "id": ref, "payload": {"claim": "another record"}})
    elif case == "duplicate":
        request["evidence"].append(page)
    elif case == "skip":
        with amos.store.transaction() as conn:
            conn.execute("""CREATE TRIGGER ignored_insert BEFORE INSERT ON amos_evidence
                WHEN new.source_type='test.operations' BEGIN SELECT RAISE(IGNORE); END""")
    else:
        real = amos.continuity._capture_event

        def fail(**kw):
            if kw["source_ref"] == "second:receipt":
                assert amos.store.get_evidence(ref)
                raise RuntimeError("fail after staged page")
            return real(**kw)

        monkeypatch.setattr(amos.continuity, "_capture_event", fail)
        error = RuntimeError
    revision = amos.store.graph_version()
    with pytest.raises(error):
        amos.commit_memory_transaction(**request)
    check_rollback(amos, request, revision)
    assert bool(amos.store.get_evidence(ref)) == (case == "existing")


def test_reference_collision_checks_later_batches_and_deleted_atoms(amos):
    request = setup(amos)
    ref = attach_page(request)["evidence_id"]
    missing = [f"missing-{i}" for i in range(257)]
    assert not amos.store.any_reference_exists([*missing, ref])
    amos.commit_memory_transaction(**request)
    assert amos.store.any_reference_exists([*missing, ref])
    amos.commit_atom({"type": "belief", "id": "retired", "payload": {"claim": "archived"}})
    amos.delete_atom("retired", reason="withdrawn")
    assert amos.store.any_reference_exists([*missing, "retired"])


@pytest.mark.parametrize("stage", ["commit_start", "committed"])
def test_abrupt_exit_and_recovery_after_partitioning(tmp_path, stage):
    path = tmp_path / "abrupt.db"
    with closing(Amos(path)) as service:
        request = setup(service)
        page = attach_page(request)
    child = """
import json, os, sys
from amos import Amos
from amos.request_context import request_context
service = Amos(sys.argv[1])
def stop(key, stage):
    if stage == sys.argv[2]:
        os._exit(17)
with request_context(deadline_epoch_seconds=None, request_id="fault", trace=stop):
    service.commit_memory_transaction(**json.loads(sys.argv[3]))
"""
    run = subprocess.run(
        [sys.executable, "-B", "-c", child, str(path), stage, json.dumps(request)],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
        cwd=tmp_path, timeout=15, check=False,
    )
    assert run.returncode == 17
    with closing(Amos(path)) as service:
        if stage == "commit_start":
            check_rollback(service, request)
            assert service.store.get_evidence(page["evidence_id"]) is None
        else:
            assert service.store.graph_version() == 5
        response = service.commit_memory_transaction(**request)
        assert response["evidence_refs"] == [page["evidence_id"]]
        service.store.partition_journal = True
        for limit in (2, 3):
            service.store.compact_journal_segment(
                min_events=1, max_events=limit, retain_tail_events=0, incremental=True,
                retain_snapshots=2, retain_full_segments=0,
            )
        with closing(sqlite3.connect(tmp_path / "backup.db")) as dest:
            service.store.conn.backup(dest)
    with closing(Amos(tmp_path / "backup.db")) as restored:
        assert restored.commit_memory_transaction(**request) == response
        record = restored.store.get_evidence(page["evidence_id"])
        assert record["payload"] == page["payload"] and record["event_id"] == response["event_id"]
        assert restored.store.graph_version() == 5
        assert restored.verify_journal_chain()["status"] == restored.verify_replay()["status"] == "ok"
        assert restored.store.conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
