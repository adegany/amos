"""Failure injection for versioned snapshots, stable receipts and stale pages."""

import pytest

from amos import Amos, journal_chunks
from amos.errors import IdempotencyConflict, StaleFrameError
from amos.schemas import digest


def commit(s, n):
    return s.commit_atom(
        {
            "id": f"member{n}",
            "type": "belief",
            "payload": {"claim": "project review evidence " + str(n)},
        }
    )


def compact(s, **options):
    return s.store.compact_journal_segment(
        min_events=1, retain_tail_events=0, **options
    )


def test_read_legacy_write_chunks_recover_and_resume(tmp_path, monkeypatch):
    path = tmp_path / "recovery.db"
    s = Amos(path)
    try:
        commit(s, 1)
        compact(s, chunked=False)
        commit(s, 2)
        latest = compact(s, retain_full_segments=0)
        state = s.store.latest_journal_snapshot()["state"]
        assert s.store.recover_previous_snapshot()["state"] == state
        assert s.verify_journal_chain()["status"] == "ok"
        s.close()
        s = Amos(path)
        assert s.verify_replay()["status"] == "ok"
        commit(s, 3)
        version = s.store.graph_version()
        with monkeypatch.context() as m:

            def interrupt(*args):
                raise RuntimeError("simulate failed publication")

            m.setattr(journal_chunks, "pin", interrupt)
            with pytest.raises(RuntimeError, match="failed publication"):
                compact(s)
        assert s.store.latest_journal_snapshot()["state"] == state
        assert s.store.graph_version() == version
        assert s.verify_integrity()["replay"]["status"] == "ok"
        with s.store.transaction() as conn:
            conn.execute(
                "UPDATE amos_journal_chunks SET payload=X'00' WHERE digest IN "
                "(SELECT digest FROM amos_journal_pins WHERE owner=?)",
                (latest["snapshot_id"],),
            )
        with pytest.raises(ValueError, match="chunk"):
            s.store.latest_journal_snapshot()
        assert s.verify_journal_chain()["status"] == "failed"
        assert s.store.recover_previous_snapshot()["state"] == state
        assert s.store.restore_latest_snapshot()["status"] == "restored"
        assert s.store.graph_version() == version
        s.close()
        s = Amos(path)
        assert s.verify_journal_chain()["status"] == "ok"
        assert s.verify_replay()["status"] == "ok"
        assert s.store.get_atom("member3")
        commit(s, 4)
        compact(s)
        assert s.verify_replay()["status"] == "ok"
    finally:
        s.close()


def test_chunk_limits_and_single_event_lookup(amos, monkeypatch):
    monkeypatch.setattr(journal_chunks, "PART_BYTES", 512)
    ids = [commit(amos, n)["event"]["event_id"] for n in range(6)]
    first = compact(amos, max_segment_bytes=100)
    assert first["compacted_event_count"] == 1
    compact(amos)
    assert amos.verify_replay()["status"] == "ok"
    called = []
    original = journal_chunks._read

    def record(conn, key, size):
        called.append(size)
        return original(conn, key, size)

    monkeypatch.setattr(journal_chunks, "_read", record)
    assert amos.store.get_event(ids[2])["event_id"] == ids[2]
    single = sum(called)
    assert 1 < len(called) and max(called) <= 512
    called.clear()
    assert len(amos.store.list_events()) == 6
    assert sum(called) > single * 4


def test_receipt_atomicity_and_conflict_after_pruning(amos, monkeypatch):
    options = dict(
        atoms=[{"id": "new", "type": "belief", "payload": {"claim": "sample"}}],
        actor="worker",
        idempotency_key="step",
        receipt_source_type="transition",
    )
    with monkeypatch.context() as m:

        def lose(*args, **kwargs):
            raise RuntimeError("interrupted second write")

        m.setattr(amos.continuity, "_capture_event", lose)
        with pytest.raises(RuntimeError):
            amos.commit_memory_transaction(**options)
    assert amos.store.graph_version() == 0
    assert amos.store.get_atom("new") is None
    result = amos.commit_memory_transaction(**options)
    assert (
        amos.store.get_evidence(result["receipt_id"])["payload"]["event_id"]
        == result["event_id"]
    )
    amos.store.compact_idempotency_responses(older_than="9999", max_rows=20)
    compact(amos, retain_snapshots=1, retain_full_segments=0)
    assert amos.commit_memory_transaction(**options) == result
    with pytest.raises(IdempotencyConflict):
        amos.commit_memory_transaction(
            **{
                **options,
                "atoms": [{"type": "belief", "payload": {"claim": "changed input"}}],
            }
        )
    assert amos.store.graph_version() == 2
    assert amos.verify_replay()["status"] == "ok"


def test_page_revalidation_allows_only_proven_evidence_tail(amos):
    for n in range(9):
        commit(amos, n)
    frame = amos.compile_memory_frame(
        need="project review",
        purpose="test",
        task_context={"bind_page_sources": True},
        token_or_byte_budget={"tokens": 3000},
        run_policy=False,
    )
    request = dict(
        frame_id=frame["frame_id"],
        revision=frame["revision"],
        page=frame["page_index"][0],
        run_policy=False,
    )
    old = amos.load_memory_page(**request)
    amos.capture_event(source_type="test", source_ref="trace", payload={})
    with pytest.raises(StaleFrameError):
        amos.load_memory_page(**request)
    new = amos.load_memory_page(**request, allow_evidence_advance=True)
    assert new["revision"] == amos.store.memory_revision()
    assert digest(old["units"]) == digest(new["units"])
    commit(amos, 10)
    with pytest.raises(StaleFrameError):
        amos.load_memory_page(**request, allow_evidence_advance=True)


def test_reconcile_lost_first_legacy_reply_after_pruning(amos):
    args = dict(
        scope={"namespace": "test"},
        idempotency_key="lost",
        actor="worker",
        atoms=[
            {
                "type": "goal",
                "id": "one",
                "payload": {"objective": "one", "revision": 1, "project_ref": "one"},
            }
        ],
        head_updates=[
            {
                "series_kind": "project_work",
                "series_id": "one",
                "expected_head_ref": None,
                "expected_head_version": 0,
                "new_head_ref": "one",
            }
        ],
    )
    committed = amos.commit_memory_transaction(**args)
    amos.store.compact_idempotency_responses(older_than="9999", max_rows=100)
    compact(amos, retain_snapshots=1, retain_full_segments=0)
    result = amos.commit_memory_transaction(**args, receipt_source_type="transition")
    assert result["heads"] == committed["heads"]
    assert result["checksum"] == committed["event"]["checksum"]
    assert amos.store.get_evidence(result["receipt_id"])["payload"]["legacy"]
    amos.store.compact_idempotency_responses(older_than="9999", max_rows=100)
    assert result == amos.commit_memory_transaction(
        **args, receipt_source_type="transition"
    )
    assert amos.store.graph_version() == 2
    with pytest.raises(IdempotencyConflict):
        amos.commit_memory_transaction(**args, receipt_source_type="other")
    assert amos.store.graph_version() == 2


def test_model_publication_under_competing_writes(tmp_path, monkeypatch):
    path = tmp_path / "index.db"
    s, other = Amos(path), Amos(path)
    try:
        for i in range(4):
            commit(s, i)
        s.indexes.rebuild()
        model = s.store.published_model()
        vectors = s.store.list_token_latent_vectors()
        assert vectors
        original = s.indexes._build_lsa_token_vectors

        def build(**kwargs):
            commit(other, 5)
            return original(**kwargs)

        monkeypatch.setattr(s.indexes, "_build_lsa_token_vectors", build)
        assert s.indexes.rebuild()["status"] == "stale"
        assert s.store.published_model() == model
        assert s.store.list_token_latent_vectors() == vectors

        def build2(**kwargs):
            other.capture_event(source_type="log", source_ref="trace", payload={})
            return original(**kwargs)

        monkeypatch.setattr(s.indexes, "_build_lsa_token_vectors", build2)
        assert s.indexes.rebuild()["status"] == "rebuilt"
        assert s.store.published_model()["epoch"] == s.store.text_epoch()
        assert s.store.list_token_latent_vectors()
        assert (
            s.indexes._rebuild_derived_indexes(rebuild_text_index=False)["status"]
            == "unchanged"
        )
    finally:
        s.close()
        other.close()
