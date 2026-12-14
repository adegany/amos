"""Online derived work, retained feedback, and staged recovery under write load."""

import json
import time
from contextlib import closing

import pytest

from amos import Amos, journal_chunks
from amos.http_api import AmosHTTPServer
from amos.workers import ContinuousMaintenance


def add(service, n):
    return service.commit_atom({
        "id": f"seed{n}", "type": "belief",
        "payload": {"claim": f"evidence review planning project {n}"},
    })


def advance(service, version):
    return service.commit_memory_transaction(
        atoms=[{"id": f"head{version}", "type": "goal",
                "payload": {"objective": f"review {version}", "project_ref": "one",
                            "revision": version}}],
        head_updates=[{"new_head_ref": f"head{version}", "series_id": "one",
                       "series_kind": "project_work",
                       "expected_head_ref": f"head{version - 1}" if version > 1 else None,
                       "expected_head_version": version - 1}],
        actor="worker", idempotency_key=f"step{version}", receipt_source_type="transition",
    )


def compact(s, **options):
    return s.store.compact_journal_segment(
        min_events=1, retain_tail_events=0, incremental=True,
        retain_full_segments=1, **options,
    )


def refresh(s, **options):
    return s.indexes._rebuild_derived_indexes(
        rebuild_text_index=False, online=True, **options,
    )


def test_isolated_matrix_and_solver_reproduce_pinned_inputs(amos, monkeypatch):
    from amos import index_service

    inputs = dict(
        rows=[(f"document-{n}", f"étude-{i}") for n in range(6)
              for i in range(101) if (n + i) % 4],
        graph_version=73, enabled=True, dimensions=4, max_terms=96,
    )
    build = amos.indexes._build_lsa_token_vectors
    expected = build(**inputs)
    assert expected["term_count"] == 96 and expected["vectors"]

    def unexpected(**kwargs):
        pytest.fail("background matrix computation ran inside server")

    monkeypatch.setattr(amos.indexes, "_compute_lsa_vectors", unexpected)
    assert build(background=True, **inputs) == expected

    def timeout(*args, **kwargs):
        raise index_service.subprocess.TimeoutExpired(args[0], kwargs["timeout"])

    monkeypatch.setattr(index_service.subprocess, "run", timeout)
    with pytest.raises(index_service.RequestDeadlineExceeded):
        build(background=True, **inputs)


@pytest.mark.parametrize("race", [
    "head", "withdraw_term", "archive", "delete", "restrict", "edit",
    "policy", "competing_publish", "lease",
])
def test_publication_tracks_exact_input_boundary(tmp_path, monkeypatch, race):
    path = tmp_path / "input.db"
    with closing(Amos(path)) as s, closing(Amos(path)) as other:
        for n in range(4):
            add(s, n)
        s.indexes.rebuild()
        previous = s.store.published_model()
        advance(s, 1)
        frozen = s.store.token_document_frequencies()
        revision = s.store.graph_version()
        epoch = s.store.text_epoch()
        solve = s.indexes._build_lsa_token_vectors

        def concurrent(**kw):
            advance(other, 2)
            if race == "withdraw_term":
                with other.store.transaction() as conn:
                    other.store.delete_atom_text_index(conn, "seed1")
            elif race == "archive":
                other.archive_atom("seed1")
            elif race == "delete":
                other.delete_atom("head1", reason="test")
            elif race == "restrict":
                with other.store.transaction() as conn:
                    conn.execute("UPDATE amos_atoms SET access_policy=? WHERE id='head1'",
                                 (json.dumps({"visibility": ["private"]}),))
            elif race == "edit":
                other.update_atom("seed2", payload_patch={"claim": "planning changed"})
            elif race == "policy":
                other.configure_memory_policy(maintenance={"lsa_dimensions": 2})
            elif race == "competing_publish":
                refresh(other)
            return solve(**kw)

        with monkeypatch.context() as m:
            m.setattr(s.indexes, "_build_lsa_token_vectors", concurrent)
            result = refresh(s, can_publish=lambda: race != "lease")
        assert result["status"] == "stale"
        current = s.store.published_model()
        if race == "head":
            assert result["published_partial_progress"]
            assert current["epoch"] == epoch and current["graph_version"] == revision
            assert s.store.published_frequencies()[1] == frozen
            assert s.store.model_readiness()["pending_term_changes"] > 0
            assert s.store.list_token_latent_vectors()
            assert refresh(s)["status"] == "rebuilt"
            assert s.store.model_readiness()["pending_term_changes"] == 0
            assert refresh(s)["status"] == "unchanged"
            fingerprint = s.store.published_model()["fingerprint"]
            s.indexes.rebuild()
            assert s.store.published_model()["fingerprint"] == fingerprint
        elif race == "competing_publish":
            assert current["epoch"] == s.store.text_epoch()
            assert current["graph_version"] > revision
        else:
            assert current == previous


def test_incremental_replay_restore_and_delete(tmp_path):
    path = tmp_path / "restore.db"
    with closing(Amos(path)) as s:
        add(s, 1)
        first = advance(s, 1)
        compact(s)
        for version in range(2, 7):
            advance(s, version)
            last = compact(s)
            assert s.store.latest_journal_snapshot()["state"] == s.store.recover_previous_snapshot()["state"]
            assert s.verify_replay()["status"] == "ok"
        assert advance(s, 1) == first
        latest = s.store.latest_journal_snapshot()["state"]
        with s.store.transaction() as conn:
            manifest = conn.execute(
                "SELECT state_blob FROM amos_journal_snapshots WHERE snapshot_id=?",
                (last["snapshot_id"],),
            ).fetchone()[0]
            assert json.loads(manifest)["depth"] == 5
            conn.execute("UPDATE amos_journal_snapshots SET state_blob=X'00' WHERE snapshot_id=?",
                         (last["snapshot_id"],))
        assert s.verify_journal_chain()["status"] == "failed"
        assert s.store.restore_latest_snapshot()["status"] == "restored"
        assert s.store.latest_journal_snapshot()["state"] == latest
        s.delete_atom("seed1", reason="delete from snapshot")
        compact(s)
        assert "seed1" not in s.store.latest_journal_snapshot()["state"]["atoms"]
        assert "depth" not in json.loads(s.store.conn.execute(
            "SELECT state_blob FROM amos_journal_snapshots ORDER BY through_graph_version DESC LIMIT 1"
        ).fetchone()[0])
    with closing(Amos(path)) as reader:
        assert reader.verify_journal_chain()["status"] == reader.verify_replay()["status"] == "ok"
        advance(reader, 7)
        compact(reader)
        assert reader.verify_replay()["status"] == "ok"


def test_admission_loss_and_corrupt_inherited_chunk(amos):
    add(amos, 1)
    first = compact(amos)
    add(amos, 2)
    assert compact(amos, can_publish=lambda: False)["status"] == "deferred"
    assert amos.store.latest_journal_snapshot()["snapshot_id"] == first["snapshot_id"]
    assert amos.verify_replay()["status"] == "ok"
    with amos.store.transaction() as conn:
        conn.execute("UPDATE amos_journal_chunks SET payload=X'00' WHERE digest IN "
                     "(SELECT digest FROM amos_journal_pins WHERE owner=?)", (first["snapshot_id"],))
    with pytest.raises(ValueError, match="chunk"):
        compact(amos)
    assert len(amos.store.list_live_events()) == 1


def test_incremental_rollover_replays_and_resumes(amos):
    # Reach the real rollover interval with distinct, recoverable head changes.
    for revision in range(1, 132):
        first = advance(amos, revision)
        result = compact(amos)
        if revision < 129:
            continue
        manifest = amos.store.conn.execute(
            "SELECT state_blob FROM amos_journal_snapshots WHERE snapshot_id=?",
            (result["snapshot_id"],),
        ).fetchone()[0]
        assert json.loads(manifest).get("depth", 0) == {129: 128, 130: 0, 131: 1}[revision]
        state = amos.store.latest_journal_snapshot()["state"]
        assert state == amos.store.recover_previous_snapshot()["state"]
        assert len(state["head_history"]) == revision
        assert advance(amos, revision) == first
        assert amos.verify_replay()["status"] == amos.verify_journal_chain()["status"] == "ok"


def test_concurrent_compaction_skips_instead_of_collecting_staging(tmp_path, monkeypatch):
    path = tmp_path / "active.db"
    with closing(Amos(path)) as service, closing(Amos(path)) as other:
        add(service, 1)
        stage = journal_chunks.stage

        def race(*args, **kwargs):
            result = stage(*args, **kwargs)
            assert compact(other)["reason"] == "journal_compactor_busy"
            return result

        monkeypatch.setattr(journal_chunks, "stage", race)
        assert compact(service)["status"] == "completed"
        assert service.verify_replay()["status"] == "ok"


def test_workers_obey_policy_and_recovery_lease(amos):
    worker = ContinuousMaintenance.__new__(ContinuousMaintenance)
    worker._allowed = lambda: True
    amos.configure_memory_policy(enabled=False)
    for lane in ("journal", "model", "idempotency"):
        assert worker._step(lane, amos) == ("disabled", 0)
    amos.configure_memory_policy(enabled=True, maintenance={"rebuild_indexes": False},
                                 storage_cleanup={"trigger": "idle"})
    for lane in ("journal", "model", "idempotency"):
        assert worker._step(lane, amos) == ("disabled", 0)
    worker._allowed = lambda: False
    assert worker._step("model", amos) == ("deferred", 0)


def test_background_drains_eligible_work_without_manual_tick(tmp_path):
    path = tmp_path / "online.db"
    with closing(Amos(path)) as db:
        db.configure_memory_policy(storage_cleanup={
            "compact_idempotency_after_seconds": 0, "max_idempotency_compactions_per_tick": 2,
            "journal_compaction": {"max_events_per_segment": 3, "min_events_per_segment": 2,
                                   "retain_tail_events": 2},
        })
        for n in range(4):
            add(db, n)
        db.indexes.rebuild()
    with AmosHTTPServer(("127.0.0.1", 0), str(path), continuous_maintenance=True) as server:
        gate = server.maintenance_leases
        lease = gate.acquire(owner_ref="test", reason="recover")
        for n in range(5):
            server.amos.capture_event(source_type="test", source_ref="item",
                                      payload={"n": n}, idempotency_key=str(n))
        advance(server.amos, 1)
        time.sleep(0.55)
        assert all(x["deferred"] for x in server.continuous.status().values())
        assert not server.amos.store.list_journal_segments()
        gate.release(lease_id=lease["lease_id"])
        end = time.monotonic() + 8
        while time.monotonic() < end:
            status = server.continuous.status()
            if status["journal"]["completed"] >= 9 and status["model"]["completed"] and (
                status["idempotency"]["completed"] == 5
            ):
                break
            time.sleep(0.05)
        assert status["journal"]["completed"] >= 9
        assert status["idempotency"]["completed"] == 5
        assert status["model"]["completed"] == 1
        assert not any(w["errors"] for w in status.values())
        assert server.amos.store.model_readiness()["pending_term_changes"] == 0
        assert server.amos.store.journal_storage_status()["live_event_count"] >= 2
    assert not any(t.is_alive() for t in server.continuous._threads.values())
    with closing(Amos(path)) as reopened:
        assert reopened.verify_journal_chain()["status"] == reopened.verify_replay()["status"] == "ok"
