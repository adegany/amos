"""Contracts for the performance branch. Every store is private to the test."""

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from amos import Amos
from amos.errors import RequestDeadlineExceeded
from amos.request_context import request_context


def belief(service, i):
    return service.commit_atom(
        {
            "id": f"m{i}",
            "type": "belief",
            "payload": {"claim": f"blue apple experiment {i}"},
        }
    )["atom"]


def test_same_model_after_restart_and_input_change(tmp_path):
    path = tmp_path / "restart.db"
    s = Amos(path)
    try:
        for i in range(5):
            belief(s, i)
        s.indexes.rebuild()
        belief(s, 5)

        def snapshot():
            meta = s.indexes._sync_smp_vector_model()
            return meta, s.smp.encode("blue apple")

        warm = snapshot()
        s.close()
        s = Amos(path)
        assert snapshot() == warm
    finally:
        s.close()


def test_feedback_survives_pressure_restart_and_eviction(tmp_path):
    path = tmp_path / "receipt.db"
    s = Amos(path)
    try:
        belief(s, 1)
        with request_context(
            deadline_epoch_seconds=time.time() + 0.2, request_id="feedback"
        ):
            packet = s.retrieve_atom("m1", run_policy=False)
        belief(s, 2)
        with s.store.transaction() as conn:
            s.store.clear_packet_cache(conn)
        s.close()
        s = Amos(path)
        record = s.record_retrieval_outcome(
            packet_id=packet["packet_id"],
            request={},
            outcome={"used_atom_refs": ["m1"]},
        )
        assert record["feedback"]["updated_atom_refs"] == ["m1"]
    finally:
        s.close()


@pytest.mark.parametrize("external", [False, True])
def test_expired_waiter_cannot_commit_or_block_successor(amos, external):
    entered = threading.Event()
    release = threading.Event()

    def hold():
        if external:
            conn = sqlite3.connect(amos.store.path)
            try:
                conn.execute("BEGIN IMMEDIATE")
                entered.set()
                release.wait(2)
            finally:
                conn.close()
        else:
            with amos.store._runtime.writer.acquire("maintenance"):
                entered.set()
                release.wait(2)

    with ThreadPoolExecutor() as pool:
        future = pool.submit(hold)
        try:
            assert entered.wait(1)
            with request_context(
                deadline_epoch_seconds=time.time() + 0.06, request_id="wait"
            ):
                with pytest.raises(RequestDeadlineExceeded):
                    amos.capture_event(
                        source_type="test", source_ref="expired", payload={}
                    )
        finally:
            release.set()
            future.result()
    assert amos.store.graph_version() == 0
    belief(amos, 1)
    assert amos.store.graph_version() == 1


def test_supersession_is_bidirectional_and_bounded(amos, monkeypatch):
    belief(amos, 1)
    amos.commit_atom(
        {
            "id": "m2",
            "type": "belief",
            "payload": {"claim": "new"},
            "supersedes": ["m1"],
        }
    )
    monkeypatch.setattr(
        amos.store, "active_atom_ids", lambda **kw: pytest.fail("global scan")
    )
    for ref in ("m1", "m2"):
        assert amos.graph._active_superseded_refs([ref]) == {"m1": ["m2"]}
    assert amos.graph._active_superseded_refs([]) == {}
    with amos.store.transaction() as conn:
        conn.execute("UPDATE amos_atoms SET deleted=1 WHERE id='m2'")
    assert amos.graph._active_superseded_refs(["m1"]) == {}


def test_stats_follow_rollback_and_prune(amos):
    for i in range(3):
        belief(amos, i)

    def check():
        db = amos.store.conn
        assert (
            amos.store.atom_text_document_count()
            == db.execute(
                "SELECT count(DISTINCT atom_id) FROM amos_atom_text_index"
            ).fetchone()[0]
        )
        assert amos.store.token_document_frequencies() == dict(
            db.execute("SELECT token,count(*) FROM amos_atom_text_index GROUP BY token")
        )

    check()
    with pytest.raises(RuntimeError):
        with amos.store.transaction() as conn:
            amos.store.delete_atom_text_index(conn, "m1")
            check()
            raise RuntimeError
    check()
    with amos.store.transaction() as conn:
        amos.store.delete_atom_text_index(conn, "m0")
    check()
