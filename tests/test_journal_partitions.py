"""Partitioned v2 publication, replay, abort and recovery on private fixtures."""

import json
import os
import subprocess
import sys
from contextlib import closing, contextmanager
from functools import partial
from hashlib import sha256
from pathlib import Path

import pytest

from amos import Amos, journal_chunks
from amos.cli import _parser
from amos.http_api import AmosHTTPServer
from benchmarks.partition_probe import advance, compact


def test_staging_distinguishes_an_absent_chunk_from_an_oversized_chunk(amos, monkeypatch):
    store = amos.store
    state = {"atoms": {"item": {"id": "item", "payload": "x" * 1024}}}
    archive = journal_chunks.stage(store, state)
    assert journal_chunks.stage(store, state).manifest == archive.manifest
    monkeypatch.setattr(journal_chunks, "COMPRESSED_LIMIT", 1)
    with pytest.raises(ValueError, match="missing or oversized"):
        journal_chunks.stage(store, state)


def manifest(store):
    row = store.conn.execute(
        "SELECT state_blob FROM amos_journal_snapshots ORDER BY through_graph_version DESC LIMIT 1"
    ).fetchone()
    return json.loads(row[0])


def enable(store):
    store.journal_proofs = {}
    store.partition_journal = True


def test_known_edge_parts_resynchronize_after_an_insertion(amos):
    store = amos.store
    ids = [f"edge_{n:020x}" for n in range(20_000)]
    state = {"known_edge_ids": ids}
    original = journal_chunks.stage(store, state)
    enable(store)
    prefix = journal_chunks.extendable(
        store.conn,
        {"codec": journal_chunks.CODEC, "state_blob": original.manifest,
         "state_digest": original.checksum},
        [], partitioned=True,
    )
    assert prefix.known_edges == ids
    before = journal_chunks.stage(store, state, prefix=prefix)
    changed = {"known_edge_ids": sorted([*ids, 'custom"00",β'])}
    after = journal_chunks.stage(store, changed, prefix=prefix)
    assert len(before.keys) > 4
    assert len(after.keys - before.keys) == 1
    assert journal_chunks.read(store.conn, after.manifest, after.checksum) == changed

    # External IDs need no particular suffix. Retain the codec's hard limit
    # even if a single ID crosses several parts.
    raw = b"x" * (journal_chunks.PART_BYTES + 1)
    parts = list(journal_chunks._parts(raw, edge_ids=True))
    assert max(map(len, parts)) <= 128 * 1024
    assert b"".join(parts) == raw


@pytest.mark.parametrize("fixed", [True, False])
def test_corrupt_manifest_recovers_both_id_layouts_without_worker_flags(amos, monkeypatch, fixed):
    store = amos.store
    enable(store)
    retired = [{"edge_id": f"edge_{n:020x}", "deleted": True} for n in range(5000)]
    with store.transaction() as conn:
        store.append_event(conn, actor="test", event_type="steward_run",
                           payload={"projected_edges": retired})
    compact(store, 1)
    advance(amos, 1)
    with monkeypatch.context() as patch:
        if fixed:
            patch.setattr(journal_chunks, "stage", partial(journal_chunks.stage, fixed_edge_parts=True))
        result = compact(store, 2)
    assert result["snapshot_build"] == "partition_extend"
    parts = next(parts for _, key, parts in manifest(store)["groups"] if key == "known_edge_ids")
    assert (len(parts) == 1) == fixed
    with store.transaction() as conn:
        conn.execute("UPDATE amos_journal_snapshots SET state_blob=X'00' WHERE snapshot_id=?",
                     (result["snapshot_id"],))
    store.partition_journal = False
    assert store.restore_latest_snapshot()["status"] == "restored"
    state = store.latest_journal_snapshot()["state"]
    assert state["known_edge_ids"] == [edge["edge_id"] for edge in retired]
    assert state == store.recover_previous_snapshot()["state"]


def test_chunk_writes_bound_bytes_and_checkpoint_outside_admission(amos, monkeypatch):
    store = amos.store
    enable(store)
    monkeypatch.setattr(journal_chunks, "WRITE_BATCH_BYTES", 256)
    transaction = store.transaction
    batches, checkpoints = [], []

    def usage(conn):
        return conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(length(payload)), 0) FROM amos_journal_chunks"
        ).fetchone()

    @contextmanager
    def measure(**options):
        with transaction(**options) as conn:
            count, size = usage(conn)
            yield conn
            new_count, new_size = usage(conn)
            batches.append((new_count - count, new_size - size))

    def checkpoint():
        assert not store.in_write_transaction and not store.conn.in_transaction
        checkpoints.append(len(batches))

    monkeypatch.setattr(store, "transaction", measure)
    monkeypatch.setattr(store, "checkpoint_wal", checkpoint)
    events = [{"event_id": str(n), "text": sha256(str(n).encode()).hexdigest()}
              for n in range(8)]
    events.append({"event_id": "large", "text": "".join(e["text"] for e in events)})
    archive = journal_chunks.stage(store, events)
    assert journal_chunks.read(store.conn, archive.manifest, archive.checksum) == events
    assert sum(n for n, _ in batches) == len(events)
    assert any(n == 1 and size > 256 for n, size in batches)
    journal_chunks.collect(store, limit=2)
    assert sum(n for n, _ in batches) == 0
    assert all(1 <= abs(n) <= 2 and (abs(size) <= 256 or abs(n) == 1)
               for n, size in batches)
    assert checkpoints == [i for i, (_, size) in enumerate(batches, 1) if abs(size) >= 128]


def test_option_is_private_to_the_journal_worker(tmp_path):
    assert not _parser().parse_args(["serve"]).partition_journal
    server = AmosHTTPServer(("127.0.0.1", 0), str(tmp_path / "case.db"), partition_journal=True)
    try:
        workers = server.continuous._services
        default = server.amos.store.conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
        for service in (server.amos, server.policy_worker_amos, *workers.values()):
            store = service.store
            journal = service is workers["journal"]
            assert store.partition_journal is journal
            assert store.conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == (
                4096 if journal else default
            )
            assert store.conn.execute("PRAGMA synchronous").fetchone()[0] == 1
    finally:
        server.server_close()


def test_publication_releases_writer_before_checkpoint_with_pinned_reader(amos, monkeypatch):
    store = amos.store
    enable(store)
    advance(amos, 1)
    compact(store, 2)
    advance(amos, 2)
    checkpoint = store.checkpoint_wal
    observed = []

    def pinned():
        assert store.writer_status()["active_lane"] is None
        assert not store.conn.in_transaction
        observed.append((len(store.list_live_events()), checkpoint()["status"]))

    monkeypatch.setattr(store, "checkpoint_wal", pinned)
    with closing(Amos(store.path)) as reader, reader.store.read_snapshot():
        assert len(reader.store.list_live_events()) == 2
        compact(store, 2)
        assert observed == [(0, "deferred")]
        assert len(reader.store.list_live_events()) == 2
    assert checkpoint()["status"] == "completed"
    assert amos.verify_journal_chain()["status"] == amos.verify_replay()["status"] == "ok"


def test_publication_rechecks_versions_before_publishing_event_locations(amos, monkeypatch):
    store = amos.store
    enable(store)
    advance(amos, 1)
    advance(amos, 2)
    stage = journal_chunks.stage

    def change_version(store, value, **kwargs):
        archive = stage(store, value, **kwargs)
        if not isinstance(value, list):
            # Keep event IDs and checksums in the same order but invalidate the range.
            with store.transaction() as conn:
                conn.execute("UPDATE amos_event_journal SET graph_version=2 WHERE graph_version=3")
        return archive

    monkeypatch.setattr(journal_chunks, "stage", change_version)
    result = store.compact_journal_segment(min_events=1, retain_tail_events=0, incremental=True)
    assert result["reason"] == "journal_segment_changed_before_publish"
    assert len(store.list_live_events()) == 4
    assert store.latest_journal_snapshot() is None
    assert not store.conn.execute("SELECT 1 FROM amos_journal_segment_events").fetchone()
    assert not store.conn.execute("SELECT 1 FROM amos_journal_pins").fetchone()


def test_seals_preserve_all_revisions_across_restart(tmp_path):
    path = tmp_path / "replay.db"
    with closing(Amos(path)) as service:
        enable(service.store)
        modes = []
        for n in range(1, 137):
            advance(service, n)
            modes.append(compact(service.store, 2)["snapshot_build"])
        assert modes.count("full") == 1
        assert modes.count("partition_seal") == 8
        before = service.store.latest_journal_snapshot()["state"]
        assert len(before["head_history"]) == 136
        assert len(before["heads"]) == 1
        assert before == service.store.recover_previous_snapshot()["state"]
        assert len(before["known_edge_ids"]) == len(set(before["known_edge_ids"]))
    with closing(Amos(path)) as service:
        assert service.store.latest_journal_snapshot()["state"] == before
        advance(service, 137)
        assert compact(service.store, 2)["snapshot_build"] == "extend"
        enable(service.store)
        advance(service, 138)
        assert compact(service.store, 2)["snapshot_build"] == "partition_extend"
        assert service.verify_journal_chain()["status"] == service.verify_replay()["status"] == "ok"


def test_seal_rebuild_and_corrupt_inherited_leaf(amos):
    store = amos.store
    enable(store)
    for n in range(1, 19):
        advance(amos, n)
        result = compact(store, 2)
    assert result["snapshot_build"] == "partition_seal"
    saved = store.latest_journal_snapshot()["state"]
    with store.transaction() as conn:
        conn.execute("UPDATE amos_journal_snapshots SET state_blob=X'00' WHERE snapshot_id=?",
                     (result["snapshot_id"],))
    store.partition_journal = False
    assert store.restore_latest_snapshot()["status"] == "restored"
    assert store.latest_journal_snapshot()["state"] == saved
    enable(store)
    advance(amos, 19)
    compact(store, 2)
    key = next(k for kind, name, parts in manifest(store)["groups"]
               if kind == "map" and name == "atoms" for k, _ in parts)
    with store.transaction() as conn:
        conn.execute("UPDATE amos_journal_chunks SET payload=X'00' WHERE digest=?", (key,))
    advance(amos, 20)
    with pytest.raises(ValueError, match="chunk"):
        compact(store, 2)
    assert len(store.list_live_events()) == 2


def test_rejection_during_seal_never_retires_previous(amos, monkeypatch):
    store = amos.store
    enable(store)
    for n in range(1, 18):
        advance(amos, n)
        compact(store, 2)
    prior = store.latest_journal_snapshot()
    receipt = advance(amos, 18)
    assert store.compact_journal_segment(
        min_events=1, retain_tail_events=0, incremental=True, can_publish=lambda: False
    )["status"] == "deferred"
    with monkeypatch.context() as m:
        def fail(*args):
            raise RuntimeError("interrupted")
        m.setattr(store, "_insert_journal_event_receipts", fail)
        with pytest.raises(RuntimeError, match="interrupted"):
            compact(store, 2)
    assert store.latest_journal_snapshot() == prior
    assert compact(store, 2)["snapshot_build"] == "partition_seal"
    assert advance(amos, 18) == receipt
    assert amos.verify_replay()["status"] == "ok"


def test_byte_boundary_and_removals(amos, monkeypatch):
    store = amos.store
    enable(store)
    monkeypatch.setattr(journal_chunks, "PARTITION_TARGET", 1)
    for n in range(3):
        amos.commit_atom({"id": f"item-{n}", "type": "belief", "payload": {"claim": "example"}})
        result = compact(store, 1)
    assert result["snapshot_build"] == "partition_seal"
    amos.delete_atom("item-1", reason="withdrawn")
    assert compact(store, 1)["snapshot_build"] == "full"
    state = store.latest_journal_snapshot()["state"]
    assert "item-1" not in state["atoms"] and "item-1" in state["tombstones"]
    assert amos.verify_replay()["status"] == "ok"


def test_sealed_pins_are_shared_and_retired_in_the_same_commit(amos):
    store = amos.store
    enable(store)
    for version in range(1, 20):
        advance(amos, version)
        compact(store, 2)
    rows = store.conn.execute("SELECT owner, count(*) FROM amos_journal_seals GROUP BY owner").fetchall()
    assert len(rows) == 1 and rows[0][1] == 2
    shared = rows[0][0]
    sealed = {r[0] for r in store.conn.execute(
        "SELECT digest FROM amos_journal_pins WHERE owner=?", (shared,)
    )}
    index = manifest(store)
    assert sealed == {k for _, _, parts in index["groups"][:index["sealed"]] for k, _ in parts}
    assert store.conn.execute(
        "SELECT count(*) FROM amos_journal_pins WHERE owner IN (SELECT snapshot_id FROM amos_journal_seals) "
        "AND digest IN (SELECT digest FROM amos_journal_pins WHERE owner=?)", (shared,)
    ).fetchone()[0] == 0
    # New unpartitioned snapshots fully pin themselves. The series survives
    # the first retirement, then releases on retirement of its last member.
    store.partition_journal = False
    for version in (20, 21):
        advance(amos, version)
        compact(store, 2)
        pins = store.conn.execute(
            "SELECT count(*) FROM amos_journal_pins WHERE owner=?", (shared,)
        ).fetchone()[0]
        assert pins == (len(sealed) if version == 20 else 0)
        assert amos.verify_replay()["status"] == "ok"
    assert not store.conn.execute("PRAGMA foreign_key_check").fetchall()


@pytest.mark.parametrize("budget", ["bytes", "time"])
def test_interrupted_verification_keeps_proofs_and_live_events(amos, monkeypatch, budget):
    store = amos.store
    enable(store)
    for version in range(1, 5):
        advance(amos, version)
        compact(store, 2)
    prior = store.latest_journal_snapshot()
    proofs = store.journal_proofs.copy()
    receipt = advance(amos, 5)
    field = "VERIFY_SLICE_BYTES" if budget == "bytes" else "VERIFY_SLICE_SECONDS"
    monkeypatch.setattr(journal_chunks, field, 0)
    checks = []

    def allowed():
        checks.append(store.in_read_snapshot)
        return len(checks) < 3

    result = store.compact_journal_segment(min_events=1, incremental=True, retain_tail_events=0,
                                           can_publish=allowed)
    assert result["status"] == "deferred" and checks == [True, True, True]
    assert store.latest_journal_snapshot() == prior and store.journal_proofs == proofs
    assert len(store.list_live_events()) == 2
    assert compact(store, 2)["snapshot_build"] == "partition_extend"
    assert advance(amos, 5) == receipt
    assert amos.verify_replay()["status"] == "ok"


@pytest.mark.parametrize("stage", ["commit_start", "committed"])
def test_exit_on_either_side_of_seal_publication(tmp_path, stage):
    path = tmp_path / "interrupted.db"
    with closing(Amos(path)) as service:
        enable(service.store)
        for n in range(1, 18):
            advance(service, n)
            compact(service.store, 2)
        receipt = advance(service, 18)
    child = """
import os, sys
from amos import Amos
from amos.request_context import request_context
service = Amos(sys.argv[1])
store = service.store
store.partition_journal = True
def exit_at_seal(key, stage):
    if stage == sys.argv[2] and store.conn.execute(
        "SELECT max(through_graph_version) FROM amos_journal_snapshots"
    ).fetchone()[0] == 36:
        os._exit(17)
with request_context(deadline_epoch_seconds=None, request_id="seal", trace=exit_at_seal):
    store.compact_journal_segment(min_events=1, retain_tail_events=0, incremental=True,
                                  retain_full_segments=1)
"""
    result = subprocess.run(
        [sys.executable, "-B", "-c", child, str(path), stage],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
        cwd=tmp_path, timeout=15, check=False,
    )
    assert result.returncode == 17
    with closing(Amos(path)) as reopened:
        store = reopened.store
        enable(store)
        assert len(store.list_live_events()) == (2 if stage == "commit_start" else 0)
        assert advance(reopened, 18) == receipt
        if stage == "commit_start":
            assert compact(store, 2)["snapshot_build"] == "partition_seal"
        assert manifest(store)["depth"] == 1
        advance(reopened, 19)
        compact(store, 2)
        assert not store.conn.execute("PRAGMA foreign_key_check").fetchall()
        assert not store.conn.execute(
            "SELECT 1 FROM amos_journal_chunks c WHERE NOT EXISTS "
            "(SELECT 1 FROM amos_journal_pins p WHERE p.digest=c.digest)"
        ).fetchone()
        assert store.latest_journal_snapshot()["state"] == store.recover_previous_snapshot()["state"]
        assert reopened.verify_journal_chain()["status"] == reopened.verify_replay()["status"] == "ok"


def test_invalid_range_rejected_before_publish(amos):
    store = amos.store
    enable(store)
    for n in (1, 2):
        advance(amos, n)
        compact(store, 2)
    doc = manifest(store)
    doc["sealed"] = len(doc["groups"]) + 1
    blob = json.dumps(doc).encode()
    with store.transaction() as conn:
        conn.execute("UPDATE amos_journal_snapshots SET state_blob=?, state_digest=? "
                     "WHERE through_graph_version=4", (blob, sha256(blob).hexdigest()))
    advance(amos, 3)
    with pytest.raises(ValueError, match="partition boundary"):
        compact(store, 2)
    assert len(store.list_live_events()) == 2


@pytest.mark.parametrize("split", [False, True])
def test_cleanup_rewrites_all_prior_projections_and_recovers(amos, monkeypatch, split):
    store = amos.store
    enable(store)
    if split:
        monkeypatch.setattr(journal_chunks, "PART_BYTES", 512)
    old = "2020-01-01T00:00:00Z"
    amos.configure_memory_policy(
        maintenance={"enabled": False}, distillation={"enabled": False},
        maintenance_distiller={"enabled": False}, decay={"enabled": False},
        storage_cleanup={
            "enabled": True, "idle_after_seconds": 0, "min_interval_seconds": 0,
            "delete_stale_after_seconds": 0, "protect_hot_references": False,
            "sqlite_compaction": {"checkpoint_wal": False, "vacuum_enabled": False},
        },
    )
    for key in ("expired", "keep"):
        amos.commit_atom({
            "id": key, "type": "belief", "payload": {"claim": key},
            "created_at": old, "observed_at": old, "updated_at": old,
            "health_status": "stale" if key == "expired" else "healthy",
        })
    amos.commit_memory_transaction(
        actor="test", idempotency_key="link",
        edges=[{"source_ref": "keep", "target_ref": "expired", "relation": "rel:supports"}],
    )
    compact(store, 20)
    before = store.latest_journal_snapshot()["state"]
    # Repeat the same projections in an open partition above a sealed copy.
    with store.transaction() as conn:
        store.append_event(conn, actor="test", event_type="steward_run", payload={
            "projected_atoms": list(before["atoms"].values()),
            "projected_edges": list(before["edges"].values()),
        })
    assert compact(store, 1)["snapshot_build"] == "partition_extend"
    amos.run_memory_policy(force=True, trigger="test")
    result = compact(store, 20)
    assert result["snapshot_build"] == "partition_extend"
    saved = store.latest_journal_snapshot()["state"]
    assert set(saved["atoms"]) == {"keep"} and "expired" in saved["tombstones"]
    assert not saved["edges"] and saved["known_edge_ids"] == before["known_edge_ids"]
    assert saved == store.recover_previous_snapshot()["state"]
    assert amos.verify_journal_chain()["status"] == amos.verify_replay()["status"] == "ok"
    with store.transaction() as conn:
        conn.execute("UPDATE amos_journal_snapshots SET state_blob=X'00' WHERE snapshot_id=?",
                     (result["snapshot_id"],))
    assert store.restore_latest_snapshot()["status"] == "restored"
    assert store.latest_journal_snapshot()["state"] == saved
    assert not store.conn.execute("PRAGMA foreign_key_check").fetchall()


def test_maintenance_delta_handles_removal_during_seal_and_legacy_feedback(amos, monkeypatch):
    store = amos.store
    enable(store)
    monkeypatch.setattr(journal_chunks, "PARTITION_STEPS", 1)
    amos.commit_atom({"id": "keep", "type": "belief", "payload": {"claim": "unchanged"}})
    compact(store, 1)

    def project(kind, **payload):
        with store.transaction() as conn:
            store.append_event(conn, event_type=kind, payload=payload, actor="test")

    edge = {"edge_id": "β", "relation": "rel:supports", "derivation": {"source": "test"}}
    project("steward_run", projected_edges=[edge])
    assert compact(store, 1)["snapshot_build"] == "partition_extend"
    project("decay_policy_applied", projected_edges=[{"edge_id": "β", "deleted": 1}])
    project("memory_transaction_committed", projected_edges=[edge])
    assert compact(store, 2)["snapshot_build"] == "partition_seal"
    state = store.latest_journal_snapshot()["state"]
    assert not state["edges"] and state["known_edge_ids"] == ["β"]
    assert state == store.recover_previous_snapshot()["state"]
    project("memory_reference_contract_repaired", projected_edges=[edge])
    project("retrieval_outcome_recorded", projected_edges=[{**edge, "version": 2}])
    compact(store, 2)
    project("retrieval_outcome_recorded", feedback={"updated_edges": [{"edge_id": "β", "used_count": 3}]})
    assert compact(store, 1)["snapshot_build"] == "full"
    state = store.latest_journal_snapshot()["state"]
    assert state["edges"]["β"]["version"] == 3
    assert state == store.recover_previous_snapshot()["state"]


def test_distiller_edges_extend_seal_and_recover(amos, monkeypatch):
    store = amos.store
    enable(store)
    monkeypatch.setattr(journal_chunks, "PARTITION_STEPS", 1)
    amos.commit_atom({"id": "keep", "type": "belief", "payload": {"claim": "unchanged"}})
    compact(store, 1)

    def emit(kind, **payload):
        with store.transaction() as conn:
            store.append_event(conn, event_type=kind, actor="test", payload=payload)

    def publish(count, build="partition_seal"):
        assert compact(store, count)["snapshot_build"] == build
        state = store.latest_journal_snapshot()["state"]
        assert state == store.recover_previous_snapshot()["state"]
        assert set(state["atoms"]) == {"keep"}
        assert state["known_edge_ids"] == ["link"]
        return state["edges"]

    edge = {"edge_id": "link", "relation": "rel:supports", "derivation": {"source": "test"}}
    emit("edge_committed", edge=edge, projected_edges=[edge])
    emit("maintenance_distillation_run", operation="run_maintenance_distiller", committed_count=1)
    assert publish(2, "partition_extend") == {"link": edge}
    replacement = {**edge, "version": 2}
    emit("edge_committed", projected_edges=[replacement])
    assert publish(1) == {"link": replacement}

    # Remove both the sealed edge and the newer value in the closing suffix.
    # An insert cannot resurrect a known ID. A subsequent upsert can.
    emit("edge_committed", projected_edges=[{"edge_id": "link", "deleted": True}])
    emit("memory_transaction_committed", projected_edges=[edge])
    assert publish(2) == {}
    emit("edge_committed", projected_edges=[replacement])
    assert publish(1) == {"link": replacement}
    emit("maintenance_distillation_run", committed_count=0)
    assert publish(1) == {"link": replacement}
    with store.transaction() as conn:
        conn.execute("UPDATE amos_journal_snapshots SET state_blob=X'00' "
                     "WHERE through_graph_version=?", (store.graph_version(),))
    store.partition_journal = False
    assert store.restore_latest_snapshot()["status"] == "restored"
    assert store.latest_journal_snapshot()["state"]["edges"] == {"link": replacement}
    assert amos.verify_journal_chain()["status"] == "ok"
