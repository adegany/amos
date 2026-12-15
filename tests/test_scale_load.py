"""Boundary and migration cases for the performance branch."""

import http.client
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from amos import Amos, ValidationError
from amos.http_api import AmosHTTPServer
from amos.request_context import request_context
from benchmarks.benchmark_amos import _benchmark


def test_refuses_existing_fixture_even_without_keep_db(tmp_path):
    from argparse import Namespace

    path = tmp_path / "source"
    path.write_bytes(b"original")
    with pytest.raises(FileExistsError):
        _benchmark(Namespace(db=str(path), keep_db=False))
    assert path.read_bytes() == b"original"


def test_actual_writer_block_does_not_discard_receipt(tmp_path):
    path = tmp_path / "writer.db"
    with closing(Amos(path)) as main, closing(Amos(path)) as reader:
        main.commit_atom({"type": "belief", "id": "x", "payload": {"claim": "link"}})

        def read():
            with request_context(
                deadline_epoch_seconds=time.time() + 2, request_id="busy"
            ):
                return reader.retrieve_atom("x", run_policy=False)

        with ThreadPoolExecutor() as pool:
            with main.store.transaction(lane="maintenance"):
                pending = pool.submit(read)
                end = time.monotonic() + 1
                while (
                    main.store.writer_status()["waiting"] == 0
                    and time.monotonic() < end
                ):
                    time.sleep(0.01)
                assert main.store.writer_status()["waiting"] == 1
            packet = pending.result()
        assert reader.store.get_cached_packet_by_id(packet["packet_id"]) is None
        result = main.record_retrieval_outcome(
            packet_id=packet["packet_id"], request={}, outcome={"used_atom_refs": ["x"]}
        )
        assert result["feedback"]["updated_atom_refs"] == ["x"]


def test_existing_receipt_after_upgrade(amos):
    key = "first"
    options = dict(
        atoms=[{"id": "atom", "type": "belief", "payload": {"claim": "one"}}],
        scope={"namespace": "test"},
        idempotency_key=key,
        actor="worker",
    )
    legacy = amos.commit_memory_transaction(**options)
    receipt = amos.capture_event(
        source_type="transition",
        source_ref=key + ":receipt",
        idempotency_key=key + ":receipt",
        scope=options["scope"],
        actor="worker",
        payload=legacy,
    )
    amos.store.compact_idempotency_responses(older_than="9999", max_rows=100)
    amos.store.compact_journal_segment(
        min_events=1, retain_tail_events=0, retain_snapshots=1, retain_full_segments=0
    )
    restored = amos.commit_memory_transaction(
        receipt_source_type="transition", **options
    )
    assert restored["receipt_id"] == receipt["evidence"]["evidence_id"]
    assert restored["event_id"] == legacy["event"]["event_id"]
    assert amos.store.graph_version() == 2


def test_pressure_queues_are_independent(amos):
    for i in range(5):
        amos.capture_event(
            source_type="test", source_ref=str(i), idempotency_key=str(i), payload={}
        )
    policy = {
        "enabled": True,
        "max_idempotency_compactions_per_tick": 2,
        "compact_idempotency_after_seconds": 0,
        "pressure_catchup_interval_seconds": 0,
        "min_interval_seconds": 10000,
        "idle_after_seconds": 10000,
        "journal_compaction": {
            "max_events_per_segment": 2,
            "min_events_per_segment": 1,
            "retain_tail_events": 1,
        },
    }
    queues = amos.policy._queue_pressure(policy, False)
    assert queues["journal"]["rows"] == 4
    assert queues["idempotency"]["rows"] == 5
    assert all(q["catchup"] for q in queues.values())
    state = {"last_storage_cleanup_at": "2026-01-10T00:00:00Z"}
    assert amos.policy._storage_cleanup_due(policy, state)["reason"] == "queue_backlog"
    amos.store.compact_idempotency_responses(older_than="9999", max_rows=10)
    queues = amos.policy._queue_pressure(policy, False)
    assert not queues["idempotency"]["catchup"] and queues["journal"]["catchup"]
    amos.store.compact_journal_segment(min_events=1, retain_tail_events=1)
    assert not amos.policy._queue_pressure(policy, False)["journal"]["catchup"]


def test_changed_idf_rejected_after_restart(tmp_path):
    path = tmp_path / "model.db"
    with closing(Amos(path)) as s:
        for n in range(3):
            s.commit_atom(
                {
                    "type": "belief",
                    "id": str(n),
                    "payload": {"claim": f"blue apple {n}"},
                }
            )
        s.indexes.rebuild()
        with s.store.transaction() as conn:
            conn.execute("UPDATE amos_search_model SET documents=documents+1")
    with closing(Amos(path)) as fresh:
        with pytest.raises(ValidationError, match="model input digest"):
            fresh.retrieve_packet(cues=["blue"], run_policy=False)


def test_scoped_old_answer_survives_overflow_and_ties(amos):
    # The older correction has to compete with more than the unscoped window.
    for i in range(2):
        amos.commit_atom(
            {
                "id": f"answer{i}",
                "type": "belief",
                "payload": {"claim": "orchard correction", "project_ref": "wanted"},
                "supersedes": ["answer0"] if i else [],
            }
        )
    amos.indexes.rebuild()
    for i in range(510):
        amos.commit_atom(
            {
                "id": f"noise{i}",
                "type": "belief",
                "updated_at": "2099-01-01T00:00:00Z",
                "payload": {"claim": "orchard noise", "project_ref": "other"},
            }
        )
    result = amos.compile_memory_frame(
        need="orchard correction",
        purpose="inspect",
        run_policy=False,
        task_context={"project_id": "wanted", "require_scoped_seeds": True},
        token_or_byte_budget={"tokens": 4000},
    )
    assert "answer1" in result["active_conclusion_refs"]
    assert set(result["source_atom_refs"]) <= {"answer0", "answer1"}
    assert [
        a["id"] for a in amos.store.list_atoms_filtered(prioritize_hot=True, limit=2)
    ] == ["noise0", "noise1"]


def test_http_size_and_idle_body_limits(tmp_path):
    with AmosHTTPServer(("127.0.0.1", 0), str(tmp_path / "http.db")) as server:
        server.MAX_REQUEST_BYTES = 32
        server.IO_TIMEOUT = 0.25
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:

            def call(length):
                with closing(
                    http.client.HTTPConnection(*server.server_address, timeout=2)
                ) as c:
                    c.request(
                        "POST",
                        "/v1/events:capture",
                        body=b"{",
                        headers={"Content-Length": length},
                    )
                    reply = c.getresponse()
                    return reply.status, json.loads(reply.read())

            assert call("1000")[0] == 400
            assert call("-1")[0] == 400
            status, payload = call("28")
            assert status == 503 and payload["stage"] == "request_body"
            assert server.amos.store.graph_version() == 0
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("service_pool", [False, True])
def test_admission_timeout_removes_waiter_and_preserves_capacity(service_pool):
    from amos.http_api import _FairAdmission, _FairServicePool

    service = object()
    gate = _FairServicePool([service]) if service_pool else _FairAdmission(1)
    first = gate.acquire(timeout=0)
    assert first is (service if service_pool else True)
    for request_class in ("interactive", "standard"):
        assert gate.acquire(timeout=0, request_class=request_class) is (None if service_pool else False)
        assert gate.status()["waiting"] == 0
        assert gate.status()["active"] == 1
    if service_pool:
        gate.release(first)
    else:
        gate.release()
    assert gate.acquire(timeout=0, request_class="interactive") is first
    assert gate.status()["consecutive_interactive"] == 1


def test_isolated_solver_identical_even_for_near_ties():
    from amos.index_service import IndexService, _isolated_lsa
    from amos.store import TokenDocuments

    # Nearly equal document frequencies, repeated tokens and a tied cutoff.
    docs = [["äpple", "fruit", "fruit"], ["green", "fruit"], ["äpple", "green"]] * 200
    docs.append(["green", "yellow"])
    rows = [(str(i), token) for i, doc in enumerate(docs) for token in doc]
    grouped = TokenDocuments([json.dumps(doc) for doc in docs], len(rows))
    options = dict(graph_version=1, dimensions=3, max_terms=3)
    expected = IndexService._compute_lsa_vectors(rows=rows, **options)
    assert set(expected["vectors"]) == {"äpple", "fruit", "green"}
    assert _isolated_lsa(rows=grouped, **options) == _isolated_lsa(rows=rows, **options) == expected


def test_background_model_progress_under_append_but_never_deletion(
    tmp_path, monkeypatch
):
    path = tmp_path / "publication.db"
    with closing(Amos(path)) as db, closing(Amos(path)) as other:

        def add(n):
            other.commit_atom(
                {
                    "id": str(n),
                    "type": "belief",
                    "payload": {"claim": f"apple report {n}"},
                }
            )

        for i in range(4):
            add(i)
        db.indexes.rebuild()
        add(5)
        pinned = db.store.graph_version()
        epoch = db.store.text_epoch()
        build = db.indexes._build_lsa_token_vectors

        def append(**kw):
            add(6)
            return build(**kw)

        monkeypatch.setattr(db.indexes, "_build_lsa_token_vectors", append)
        summary = db.indexes._rebuild_derived_indexes(
            rebuild_text_index=False, publish_revision_offset=1
        )
        assert summary["status"] == "stale" and summary["published_partial_progress"]
        published = db.store.published_model()
        assert published["epoch"] == epoch
        assert published["graph_version"] == pinned
        assert db.store.model_readiness()["pending_term_changes"] > 0

        def remove(**kw):
            with other.store.transaction() as conn:
                other.store.delete_atom_text_index(conn, "0")
            return build(**kw)

        monkeypatch.setattr(db.indexes, "_build_lsa_token_vectors", remove)
        assert (
            db.indexes._rebuild_derived_indexes(rebuild_text_index=False)["status"]
            == "stale"
        )
        assert db.store.published_model() == published


def test_warm_vector_reuse_and_eviction(amos, monkeypatch):
    for n in range(6):
        amos.commit_atom(
            {"id": str(n), "type": "belief", "payload": {"claim": f"apple report {n}"}}
        )
    amos.indexes.rebuild()
    original = amos.smp.encode
    calls = []

    def tracked(text):
        calls.append(text)
        return original(text)

    monkeypatch.setattr(amos.smp, "encode", tracked)

    def vector():
        with amos.store.read_snapshot():
            atom = amos.store.get_atom("0")
            one = amos.indexes._atom_search_index(atom)
            assert amos.indexes._atom_search_index(atom) is one
            return one["vector"]

    cold = vector()
    assert vector() == cold and len(calls) == 1
    amos.indexes._vector_model_snapshots._vectors.clear()
    assert vector() == cold and len(calls) == 2


def test_large_packet_fallback_only_fills_otherwise_empty_result(amos):
    text = "project review " * 520
    amos.commit_atom({"id": "dense", "type": "belief", "payload": {"claim": text}})
    query = dict(
        cues=["review"], run_policy=False, token_or_byte_budget={"tokens": 6000}
    )
    assert amos.retrieve_packet(**query)["items"] == []
    packet = amos.retrieve_packet(**query, compact_if_empty=True)
    (item,) = packet["items"]
    assert item["payload"]["claim"] == item["rendered_content"]["text"] == text
    assert item["rendered_content"]["payload_location"] == "item.payload"
    assert not packet["omissions"] and packet["degradation"]["used_bytes"] <= 24000
    assert amos.retrieve_packet(**query)["items"] == []
    amos.commit_atom(
        {"id": "brief", "type": "belief", "payload": {"claim": "project review"}}
    )
    normal = amos.retrieve_packet(**query)
    assert normal["items"]
    assert (
        amos.retrieve_packet(**query, compact_if_empty=True)["items"] == normal["items"]
    )


@pytest.mark.parametrize("kind", ("packet", "exact"))
def test_cached_read_backfills_missing_legacy_receipt(amos, kind):
    amos.commit_atom(
        {"id": "apple", "type": "belief", "payload": {"claim": "green apple"}}
    )

    def read():
        if kind == "exact":
            return amos.retrieve_atom("apple", run_policy=False)
        return amos.retrieve_packet(cues=["apple"], run_policy=False)

    first = read()
    with amos.store.transaction() as conn:
        conn.execute("DELETE FROM amos_retrieval_packet_receipts")
    packet = read()
    assert first["packet_id"] == packet["packet_id"]
    assert amos.store.get_packet_feedback_receipt(packet["packet_id"])
