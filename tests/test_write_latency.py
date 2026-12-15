"""Capture receipts, guarded advances and failure cases for the write path."""

import os
import sqlite3
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path

import pytest

from amos import Amos, ValidationError
from amos.errors import CASConflict, IdempotencyConflict
from amos.schemas import canonical_json, canonical_with_payload, digest, stable_id


def capture(service, compact=True, **changes):
    return service.capture_event(**{
        "payload": {"value": "λ"}, "source_type": "test", "source_ref": "a",
        "actor": "worker", "idempotency_key": "key", "compact_receipt": compact,
        **changes,
    })


@pytest.mark.parametrize("small_first", [True, False])
def test_switch_format_restart_and_prune(tmp_path, small_first):
    path = tmp_path / "retry.db"
    with closing(Amos(path)) as service:
        capture(service, small_first)
        receipt = capture(service)
        full = capture(service, False)
        event = full["event"]
        assert receipt["profile"] == "amos.capture-receipt.v1"
        assert receipt["evidence_refs"] == [full["evidence"]["evidence_id"]]
        assert receipt["revision"]["journal_head"] == event["checksum"]
        assert receipt["event_id"] == event["event_id"]
        assert full["evidence"]["payload"] == {"value": "λ"}
        assert service.store.graph_version() == 1
        assert service.store.conn.execute(
            "SELECT compacted FROM amos_idempotency"
        ).fetchone()[0] == small_first
        service.store.compact_idempotency_responses(older_than="9999", max_rows=10)
        service.store.compact_journal_segment(
            min_events=1, retain_tail_events=0, retain_snapshots=1, retain_full_segments=0
        )
    with closing(Amos(path)) as service:
        assert capture(service) == receipt
        legacy = capture(service, False)
        assert legacy["storage_compacted"] and legacy["evidence_refs"] == receipt["evidence_refs"]
        for kw in ({"payload": "other"}, {"scope": {"namespace": "elsewhere"}},
                   {"access_policy": {"visibility": ["worker"]}}):
            with pytest.raises(IdempotencyConflict):
                capture(service, **kw)
        assert service.store.graph_version() == 1
        assert service.verify_journal_chain()["status"] == "ok"


@pytest.mark.parametrize("value", [
    None, False, -0.0, 1.79e308, 5e-324, 2**100, "😀\nλ",
    {"payload": ["\u0000", {"nested": [True, "", None]}]}, "x" * (2 * 1024**2),
])
def test_capture_is_canonical_and_bounded(amos, value):
    receipt = capture(amos, payload=value)
    stored = amos.store.get_idempotency(amos.store.conn, "worker", "key")
    assert stored["response"] == receipt
    assert len(canonical_json(receipt)) < 640
    event = amos.store.get_event(receipt["event_id"])
    evidence = event["payload"]["evidence"]
    assert evidence["payload"] == value
    assert evidence["checksum"] == digest(value)
    assert evidence["evidence_id"] == stable_id("evd", {
        field: evidence[field] for field in ("source_type", "source_ref", "payload", "scope", "captured_at")
    })
    assert event["payload_digest"] == digest(event["payload"])
    assert event.pop("checksum") == digest(event)
    assert stored["payload_digest"] == digest({
        "operation": "capture_event", "source_type": "test", "source_ref": "a",
        "payload": value, "access_policy": {}, "scope": {},
    })
    for fields in ({}, {"a": 2}, {"z": "payload"}, {"a": "payload", "p": [], "π": 1}):
        assert canonical_with_payload(fields, canonical_json(value)) == canonical_json(
            {**fields, "payload": value}
        )


def test_capture_owns_input_and_rolls_back(tmp_path, monkeypatch):
    path = tmp_path / "rollback.db"
    data = {"items": [1]}
    with closing(Amos(path)) as service:
        with monkeypatch.context() as m:
            transaction = service.store.transaction

            @contextmanager
            def change_at_admission(*args, **kw):
                data["items"].append(2)
                with transaction(*args, **kw) as conn:
                    yield conn

            m.setattr(service.store, "transaction", change_at_admission)
            result = capture(service, payload=data)
        assert service.store.get_evidence(result["evidence_refs"][0])["payload"] == {"items": [1]}
        assert capture(service, payload={"items": [1]}) == result

        def fail(*args, **kw):
            raise sqlite3.OperationalError("simulated failure writing receipt")

        monkeypatch.setattr(service.store, "put_idempotency", fail)
        with pytest.raises(sqlite3.OperationalError):
            capture(service, idempotency_key="lost")
    with closing(Amos(path)) as service:
        assert service.store.graph_version() == 1
        assert len(service.store.list_evidence()) == 1
        assert service.store.get_idempotency(service.store.conn, "worker", "lost") is None


def advance(service, name, previous=None, *, guard=None, policy=None):
    version = 2 if previous else 1
    return service.commit_memory_transaction(
        atoms=[{"id": name, "type": "goal", "access_policy": policy,
                "payload": {"objective": "review evidence", "project_ref": "one",
                            "revision": version}}],
        head_updates=[{"new_head_ref": name, "series_id": "one", "series_kind": "project_work",
                       "expected_head_ref": previous, "expected_head_version": version - 1}],
        actor="worker", prior_read=guard, idempotency_key=name,
        receipt_source_type="transition",
    )


def read_guard(service):
    return {"target_processor": "cogito.jev",
            "payload_digest": digest(service.store.get_atom("first")["payload"])}


@pytest.mark.parametrize("publish", [False, True])
def test_index_reuse_and_guard_feedback(amos, monkeypatch, publish):
    advance(amos, "first")
    if publish:
        amos.indexes.rebuild()
    guard = read_guard(amos)
    options = dict(atom_ids=["first"], heads=[], scope={}, requester="worker",
                   target_processor="cogito.jev", include_archived=True,
                   include_low_health=True, include_superseded=True, payload_only=True)
    from amos.request_context import request_context
    with request_context(deadline_epoch_seconds=None, request_id=None, record_read_effects=False):
        packet = amos.get_canonical_records(**options)["packet_id"]
    assert not amos.store.get_packet_feedback_receipt(packet)
    with pytest.raises(CASConflict):
        advance(amos, "second", "first", guard=dict(guard, payload_digest="0" * 64))
    assert not amos.store.get_packet_feedback_receipt(packet)
    calls = []
    build = amos.indexes._search_index_for_atom

    def counted(atom):
        calls.append((atom["id"], amos.store.in_write_transaction))
        return build(atom)

    monkeypatch.setattr(amos.indexes, "_search_index_for_atom", counted)
    # Compare at the same revision. Without a published model the graph
    # version in the index metadata advances as soon as we append the event.
    append = amos.store.append_event
    expected = []

    def checked_append(*args, **kw):
        if kw["event_type"] == "memory_transaction_committed":
            projected = kw["payload"]["projected_atoms"]
            successor = next(a for a in projected if a["id"] == "second")
            expected.append(build(successor))
        return append(*args, **kw)

    monkeypatch.setattr(amos.store, "append_event", checked_append)
    result = advance(amos, "second", "first", guard=guard)
    assert calls == [("second", False)]
    atom = amos.store.get_atom("second")
    assert list(atom["index_refs"].values()) == expected
    assert atom["supersedes"] == ["first"] and not amos.store.get_atom("first")["index_refs"]
    assert amos.store.get_packet_feedback_receipt(packet)
    assert advance(amos, "second", "first") == result
    nested = amos.store.get_idempotency(amos.store.conn, "worker", "second:receipt")
    assert nested["response"]["profile"] == "amos.capture-receipt.v1"
    assert nested["response"]["evidence_refs"] == [result["receipt_id"]]
    assert amos.store.graph_version() == 4
    assert amos.verify_replay()["status"] == "ok"


def test_access_rechecked_on_advance(amos):
    advance(amos, "first", policy={"visibility": ["private-reader"]})
    with pytest.raises(CASConflict):
        advance(amos, "second", "first", guard=read_guard(amos))
    assert amos.store.graph_version() == 2
    assert not amos.store.get_atom("second")
    with pytest.raises(ValidationError):
        advance(amos, "invalid", guard=read_guard(amos))


@pytest.mark.parametrize("change", ["archive", "revoke", "edit"])
def test_guard_between_read_and_cas(amos, change):
    advance(amos, "first")
    guard = read_guard(amos)
    if change == "archive":
        # Jev includes archived work in its ordinary exact prior read.
        amos.archive_atom("first")
        advance(amos, "second", "first", guard=guard)
        assert amos.store.graph_version() == 5
    else:
        if change == "revoke":
            amos.update_atom("first", set_fields={"access_policy": {"visibility": ["other"]}})
        else:
            amos.update_atom("first", payload_patch={"objective": "edited in place"})
        with pytest.raises(CASConflict):
            advance(amos, "second", "first", guard=guard)
        assert amos.store.graph_version() == 3
        assert amos.store.get_atom("second") is None
    assert amos.verify_replay()["status"] == "ok"


def test_index_preparation_retries_if_model_changes(tmp_path, monkeypatch):
    path = tmp_path / "model.db"
    with closing(Amos(path)) as service, closing(Amos(path)) as other:
        advance(service, "first")
        guard = read_guard(service)
        calls = []
        build = service.indexes._search_index_for_atom
        transaction = service.store.transaction

        def counted(atom):
            calls.append(service.store.in_write_transaction)
            return build(atom)

        @contextmanager
        def race(*args, **kwargs):
            if not service.store.in_write_transaction:
                other.indexes.rebuild()
            with transaction(*args, **kwargs) as conn:
                yield conn

        monkeypatch.setattr(service.indexes, "_search_index_for_atom", counted)
        monkeypatch.setattr(service.store, "transaction", race)
        advance(service, "second", "first", guard=guard)
        assert calls == [False, True]
        atom = service.store.get_atom("second")
        assert list(atom["index_refs"].values()) == [build(atom)]
        assert service.verify_replay()["status"] == "ok"


def test_two_clients_same_key_and_same_head(tmp_path):
    path = tmp_path / "race.db"
    with closing(Amos(path)) as a, closing(Amos(path)) as b, ThreadPoolExecutor(2) as pool:
        gate = threading.Barrier(2, timeout=5)

        def submit(service, name):
            gate.wait()
            ref = capture(service)
            gate.wait()
            try:
                return ref, advance(service, name, "first", guard=guard)
            except CASConflict:
                return ref, None

        advance(a, "first")
        guard = read_guard(a)
        one, two = pool.map(lambda s: submit(*s), [(a, "two"), (b, "other")])
        assert one[0] == two[0]
        assert bool(one[1]) != bool(two[1])
        assert a.store.graph_version() == 5
        assert a.verify_journal_chain()["status"] == a.verify_replay()["status"] == "ok"


@pytest.mark.parametrize("failure", ["begun", "committed"])
def test_broken_trace_cannot_change_commit_outcome(amos, failure):
    from amos.request_context import request_context

    def failing_trace(key, stage):
        assert key == "trial"
        if stage == failure:
            raise RuntimeError("diagnostic failure")

    with request_context(deadline_epoch_seconds=None, request_id="trial", trace=failing_trace):
        receipt = capture(amos)
    assert not amos.store.conn.in_transaction
    assert capture(amos) == receipt and amos.store.graph_version() == 1


def test_real_backup_restore_preserves_receipts_history_and_next_commit(tmp_path):
    backup = tmp_path / "independent.db"
    with closing(Amos(tmp_path / "source.db")) as service:
        evidence = capture(service)
        advance(service, "first")
        receipt = advance(service, "second", "first", guard=read_guard(service))
        exact = service.get_canonical_records(
            atom_ids=["second"], heads=[], scope={}, requester="worker"
        )
        service.store.compact_journal_segment(
            min_events=1, retain_tail_events=0, retain_snapshots=1, retain_full_segments=0
        )
        with closing(sqlite3.connect(backup)) as dest:
            service.store.conn.backup(dest)
    with closing(Amos(backup)) as restored:
        assert capture(restored) == evidence
        assert advance(restored, "second", "first") == receipt
        assert restored.store.get_packet_feedback_receipt(exact["packet_id"])
        history = restored.store.list_memory_head_history(
            scope={}, series_kind="project_work", series_id="one", versions=[1, 2]
        )
        assert [h["head_ref"] for h in history] == ["first", "second"]
        assert restored.store.graph_version() == 5
        capture(restored, idempotency_key="continued")
        assert restored.store.graph_version() == 6
        assert restored.verify_journal_chain()["status"] == restored.verify_replay()["status"] == "ok"


@pytest.mark.parametrize("stage", ["commit_start", "committed"])
def test_abrupt_process_exit_and_lost_acknowledgement(tmp_path, stage):
    path = tmp_path / "exit.db"
    # Exit the disposable subprocess without Python cleanup on either side
    # of SQLite commit. The parent must be able to reconcile one effect.
    child = """
import os, sys
from amos import Amos
from amos.request_context import request_context
service = Amos(sys.argv[1])
def stop(key, stage):
    if stage == sys.argv[2]:
        os._exit(17)
with request_context(deadline_epoch_seconds=None, request_id="fault", trace=stop):
    service.capture_event(payload={"value":"λ"}, source_type="test", source_ref="a",
                          actor="worker", idempotency_key="key", compact_receipt=True)
"""
    run = subprocess.run(
        [sys.executable, "-B", "-c", child, str(path), stage],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
        cwd=tmp_path, timeout=15, check=False,
    )
    assert run.returncode == 17
    with closing(Amos(path)) as restored:
        assert restored.store.graph_version() == int(stage == "committed")
        receipt = capture(restored)
        assert capture(restored, False)["event"]["event_id"] == receipt["event_id"]
        assert restored.store.graph_version() == 1
        assert restored.verify_journal_chain()["status"] == "ok"


def test_checkpoint_hints_count_only_successful_outer_transactions(amos):
    store = amos.store
    hints = []
    store.checkpoint_notify = hints.append
    with pytest.raises(RuntimeError):
        with store.transaction():
            capture(amos)
            raise RuntimeError("rollback")
    assert not hints
    start = store.conn.total_changes
    with store.transaction():
        capture(amos)
        capture(amos, idempotency_key="other")
        assert not hints
    assert hints == [store.conn.total_changes - start]
    capture(amos)
    assert len(hints) == 1

    def unavailable(count):
        raise RuntimeError("checkpoint unavailable")

    store.checkpoint_notify = unavailable
    last = capture(amos, idempotency_key="last")
    assert store.checkpoint_notify is None and capture(amos, idempotency_key="last") == last
    assert store.graph_version() == 3


@pytest.mark.parametrize("options", [{"checkpoint_every": 2}, {"checkpoint_changes": 2}])
def test_checkpoint_worker_respects_pinned_reader_and_stops(tmp_path, options):
    from amos.http_api import AmosHTTPServer

    path = tmp_path / "checkpoint.db"
    with AmosHTTPServer(("127.0.0.1", 0), str(path), **options) as server:
        worker = server.checkpoints
        store = server.amos.store
        assert store.conn.execute("PRAGMA synchronous").fetchone()[0] == 1
        assert store.conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] > 0
        with closing(sqlite3.connect(path)) as reader:
            reader.execute("BEGIN")
            query = "SELECT COUNT(*) FROM amos_evidence"
            assert reader.execute(query).fetchone()[0] == 0
            for i in range(10):
                capture(server.amos, idempotency_key=f"first-{i}")
            end = time.monotonic() + 4
            while worker.status()["incomplete"] == 0 and time.monotonic() < end:
                time.sleep(0.02)
            assert worker.status()["incomplete"] > 0
            assert reader.execute(query).fetchone()[0] == 0
        capture(server.amos, idempotency_key="last")
    assert not worker.status()["running"] and not worker.status()["errors"]
    with closing(Amos(path)) as restored:
        assert restored.store.graph_version() == 11
        assert restored.verify_journal_chain()["status"] == "ok"


def test_capture_rejects_invalid_scope_and_policy(amos):
    for name in ("access_policy", "scope"):
        with pytest.raises(ValidationError, match=name):
            capture(amos, **{name: []})
    assert amos.store.graph_version() == 0
