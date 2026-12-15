"""Partitioned v2 publication, replay, abort and recovery on private fixtures."""

import json
from contextlib import closing
from hashlib import sha256

import pytest

from amos import Amos, journal_chunks
from amos.cli import _parser
from amos.http_api import AmosHTTPServer
from benchmarks.partition_probe import advance, compact


def manifest(store):
    row = store.conn.execute(
        "SELECT state_blob FROM amos_journal_snapshots ORDER BY through_graph_version DESC LIMIT 1"
    ).fetchone()
    return json.loads(row[0])


def enable(store):
    store.journal_proofs = {}
    store.partition_journal = True


def test_option_is_private_to_the_journal_worker(tmp_path):
    assert not _parser().parse_args(["serve"]).partition_journal
    server = AmosHTTPServer(("127.0.0.1", 0), str(tmp_path / "case.db"), partition_journal=True)
    try:
        assert server.continuous._services["journal"].store.partition_journal
        assert not server.amos.store.partition_journal
        assert not server.policy_worker_amos.store.partition_journal
    finally:
        server.server_close()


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
