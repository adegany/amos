"""Differential coverage for opt-in maintenance on private databases."""

import sqlite3
import subprocess
from collections import Counter
from contextlib import closing, contextmanager
from dataclasses import replace

import pytest

from amos import Amos, journal_fold
from amos._service_support import scope_visible
from amos.maintenance import MaintenanceWindowRequest
from amos.schemas import canonical_json
from amos.workers import ContinuousMaintenance


def test_native_solver_is_explicit_and_fails_closed_if_missing(tmp_path, monkeypatch):
    from amos.cli import _parser
    from amos.http_api import AmosHTTPServer

    args = _parser().parse_args(["serve"])
    assert not any((args.native_lsa, args.pace_model, args.warm_recent, args.bounded_maintenance))
    monkeypatch.setattr("importlib.util.find_spec", lambda name: None)
    with pytest.raises(ValueError, match="experimental CPython"):
        AmosHTTPServer(("127.0.0.1", 0), str(tmp_path / "db"), native_lsa=True)
    assert not (tmp_path / "db").exists()


def test_optional_worker_uses_native_only_in_background(amos, monkeypatch):
    from amos import index_service
    from amos.index_service import IndexService

    calls = []
    def isolated(*, native=False, **inputs):
        calls.append(native)
        return IndexService._compute_lsa_vectors(**inputs)

    monkeypatch.setattr(index_service, "_isolated_lsa", isolated)
    args = dict(rows=[(str(n), f"étude-{i}") for n in range(6) for i in range(20)],
                graph_version=50, enabled=True, dimensions=5, max_terms=96)
    index = amos.indexes
    reference = index._build_lsa_token_vectors(**args, background=True)
    index.native_lsa = True
    assert reference == index._build_lsa_token_vectors(**args, background=False)
    assert reference == index._build_lsa_token_vectors(**args, background=True)
    assert calls == [False, True]


def test_grouped_document_index_matches_rows_after_changes(amos):
    from amos.index_service import _isolated_lsa

    db = amos.store
    for n in range(20):
        add(amos, f"id-{n:02d}", payload={
            "claim": " ".join(f"alpha{i}" for i in range(122) if (n + i) % 3)
        })
    for phase in range(3):
        if phase == 1:
            amos.delete_atom("id-03", reason="withdrawn")
            amos.archive_atom("id-05")
        if phase == 2:
            add(amos, "other", payload={"claim": "étude alpha1 numeric 1 more"})
        with db.read_snapshot():
            rows = db.token_atom_index_rows(max_terms=96)
            grouped = db.token_documents(max_terms=96)
        assert len(grouped) == len(rows) > 96
        opts = dict(graph_version=db.graph_version(), dimensions=6, max_terms=96)
        assert _isolated_lsa(rows=rows, **opts) == _isolated_lsa(rows=grouped, **opts)
    assert not db.token_documents(max_terms=0)


@pytest.mark.parametrize("text", [
    "", "a ab 1", "banana bandana " * 1000, "é τεστ 65 _review_ αβ",
    "aaaaaaa aaa " * 50 + "aaaaaa aaaaa", "abc abc_xyz xyz_abc abc",
])
def test_character_counts_and_vectors_are_exact(text, amos, monkeypatch):
    from amos import smp

    def original(counts):
        # Reference expansion for comparison with the aggregated encoder.
        result = Counter()
        for token, count in counts.items():
            if len(token) < 3:
                continue
            padded = f"^{token}$"
            for size in (3, 4):
                for i in range(len(padded) - size + 1):
                    result.update([padded[i:i + size]] * count)
        return result

    counts = Counter(smp.tokens(text))
    assert list(smp._character_counts(counts).items()) == list(original(counts).items())
    actual = amos.smp.encode(text)
    assert amos.indexes._search_index_for_atom({"payload": {"claim": text}})["vector"] == actual
    monkeypatch.setattr(smp, "_character_counts", original)
    assert amos.smp.encode(text) == actual


def test_paced_model_bypasses_delay_on_visibility_and_policy_changes(amos):
    worker = ContinuousMaintenance(lambda: amos, lambda: {"allowed": True}, pace_model=True)
    for n in range(5):
        add(amos, f"seed{n}")
    assert worker._step("model", amos)[1] == 1
    add(amos, "extra")
    assert worker._step("model", amos) == ("coalesced", 0)
    amos.delete_atom("extra", reason="withdrawn")
    assert worker._step("model", amos)[1] == 1
    amos.configure_memory_policy(maintenance={"lsa_dimensions": 4})
    assert worker._step("model", amos)[1] == 1
    worker._admission = lambda: {"allowed": False}
    assert worker._step("model", amos) == ("deferred", 0)
    worker._admission = lambda: {"allowed": True}
    worker._max_build = 14
    worker._model_due = None
    add(amos, "new")
    assert worker._step("model", amos)[1] == 1
    assert worker._step("model", amos)[0] == "unchanged"


def test_recent_warmup_reloads_active_versions_and_aborts_on_pressure(amos, monkeypatch):
    for n in range(4):
        add(amos, str(n))
    index = amos.indexes
    index.rebuild()
    for key in ("0", "1", "2", "3"):
        index._atom_search_index(amos.store.get_atom(key))
    amos.archive_atom("3")
    amos.delete_atom("0", reason="test")
    add(amos, "new")
    index.rebuild()
    cache = index._vector_model_snapshots
    assert not cache.recent_ids("wrong-store", 64)
    assert not index.prime_recent(allowed=lambda: False)
    assert not index.prime_recent(allowed=lambda: True, budget=0)
    loaded = []
    resolve = index._atom_search_index
    def tracked(atom):
        loaded.append(atom["id"])
        return resolve(atom)
    monkeypatch.setattr(index, "_atom_search_index", tracked)
    assert index.prime_recent(allowed=lambda: not loaded) == 1
    loaded.clear()
    assert index.prime_recent(allowed=lambda: True) == 2
    assert set(loaded) == {"1", "2"}
    before = cache.hits
    resolve(amos.store.get_atom("2"))
    assert cache.hits > before


@pytest.mark.parametrize("value", ["x" * 510, "x" * 511, {"nested": ['"ע\\\n' * 10000]}])
def test_reused_payload_is_byte_exact_in_full_receipt(amos, value):
    kwargs = dict(source_type="sample", source_ref="large", payload=value, idempotency_key="large")
    full = amos.capture_event(**kwargs)
    encoded = amos.store.conn.execute(
        "SELECT response_json FROM amos_idempotency WHERE idempotency_key='large'"
    ).fetchone()[0]
    assert encoded == canonical_json(full)
    assert amos.capture_event(**kwargs) == full
    assert amos.capture_event(**kwargs, compact_receipt=True)["checksum"] == full["event"]["checksum"]
    assert amos.verify_journal_chain()["status"] == amos.verify_replay()["status"] == "ok"


def add(service, key, *, scope=None, payload=None, refs=()):
    return service.commit_atom({
        "id": key, "type": "belief", "scope": scope or {},
        "payload": payload or {"claim": "review " + key}, "evidence_refs": list(refs),
    })["atom"]


def capture(service, key):
    return service.capture_event(
        source_type="observation", source_ref=key, payload={"summary": "review " + key}
    )["evidence"]["evidence_id"]


def compact(service, *, incremental=True):
    return service.store.compact_journal_segment(
        min_events=1, retain_tail_events=0, incremental=incremental, retain_full_segments=1
    )


def test_capacity_excludes_protected_heads_before_pressure(amos):
    from benchmarks.project_load import project_capacity

    amos.commit_memory_transaction(
        atoms=[{"id": "current", "type": "goal",
                "payload": {"objective": "review", "project_ref": "demo", "revision": 1}}],
        head_updates=[{"series_kind": "project_work", "series_id": "demo",
                       "new_head_ref": "current", "expected_head_ref": None,
                       "expected_head_version": 0}],
    )
    mix = ["exact", "transition", "put"]
    amos.configure_memory_policy(decay={"max_atoms": 3})
    assert not project_capacity(amos, mix, 4)["pressure_expected"]
    assert project_capacity(amos, mix, 5)["pressure_expected"]
    amos.configure_memory_policy(decay={"max_atoms": 1})
    health = amos.health_memory(run_policy=False)["quality"]
    assert "active_heads_reach_lifecycle_capacity" in health["warnings"]
    cleanup = health["pressure_cleanup"]
    assert cleanup["protected_active_heads"] == 1
    assert cleanup["remaining_capacity_after_heads"] == cleanup["eligible_policyless_count"] == 0


def test_capacity_warns_below_trigger_when_catchup_can_archive_live_seeds(amos):
    from benchmarks.project_load import project_capacity

    amos.configure_memory_policy(decay={
        "max_atoms": 2048, "max_active_atoms": 4096, "pressure_low_water_ratio": 0.8,
    })
    # The 800-seed stress fixture needs at least 1,808 active records.
    forecast = project_capacity(amos, ["transition"], 1808)
    assert forecast["catchup_active_target"] == 1638
    assert forecast["catchup_retention_risk"] and not forecast["pressure_expected"]
    assert not project_capacity(amos, ["transition"], 1638)["catchup_retention_risk"]
    amos.configure_memory_policy(enabled=False)
    disabled = project_capacity(amos, ["transition"], 2049)
    assert not disabled["pressure_expected"] and not disabled["catchup_retention_risk"]


def test_segment_probe_uses_an_independent_copy(amos, tmp_path):
    from benchmarks.history_probe import backup, probe

    add(amos, "checkpoint-seed")
    version = amos.store.graph_version()
    path = tmp_path / "frozen.db"
    backup(amos.store, path)
    saved = path.read_bytes()
    result = probe(path, lanes=(), bounded=True, segments=True)["equal_captures"]
    assert result["journal"] == result["replay"] == "ok"
    assert result["start_revision"] == version and result["final_unpinned"] == 0
    assert len(result["measurements"]) == 9 and result["events_per_segment"] == 128
    assert result["median_ms"]["writer"] >= result["median_ms"]["publication"] > 0
    assert amos.store.graph_version() == version and saved == path.read_bytes()


@pytest.mark.parametrize("probe", [False, True])
def test_collector_rechecks_late_pins_and_competing_deletes(amos, monkeypatch, probe):
    from amos import journal_chunks
    from benchmarks.journal_probe import prefetch_collect

    store = amos.store
    with store.transaction() as conn:
        conn.executemany("INSERT INTO amos_journal_chunks VALUES(?,?)",
                         [(k, b"x") for k in ("new-pin", "orphan", "removed", "existing")])
        conn.execute("INSERT INTO amos_journal_pins VALUES('prior', 'existing')")
    transaction = store.transaction

    @contextmanager
    def race(*args, **kwargs):
        with transaction() as conn:
            conn.execute("INSERT OR IGNORE INTO amos_journal_pins VALUES('next', 'new-pin')")
            conn.execute("DELETE FROM amos_journal_chunks WHERE digest='removed'")
        with transaction(*args, **kwargs) as conn:
            yield conn

    monkeypatch.setattr(store, "transaction", race)
    (prefetch_collect if probe else journal_chunks.collect)(store)
    assert {r[0] for r in store.conn.execute("SELECT digest FROM amos_journal_chunks")} == {
        "new-pin", "existing"
    }


def test_bounded_workset_is_connection_local(tmp_path):
    path = tmp_path / "memory.db"
    with closing(Amos(path)) as service, closing(Amos(path)) as worker:
        worker.store.enable_bounded_maintenance()
        assert worker.store.workset is not None and worker.store.journal_proofs == {}
        assert service.store.workset is service.store.journal_proofs is None
        assert service.store.memory_revision() == worker.store.memory_revision()
    with closing(Amos(path)) as previous:
        assert previous.store.workset is previous.store.journal_proofs is None


def test_window_and_scope_order_match_full_scan(amos):
    store = amos.store
    refs = [capture(amos, str(n)) for n in range(6)]
    for n in range(12):
        scope = [{}, {"tenant": "new"}, {"tenant": "other"}][n % 3]
        add(amos, f"fact-{n}", scope=scope, refs=refs[n % 6:][:1])
    amos.archive_atom("fact-1")
    amos.delete_atom("fact-5", reason="removed")
    amos.commit_memory_transaction(
        actor="test", idempotency_key="test-edges", edges=[{
            "source_ref": "fact-3", "target_ref": "fact-0", "relation": "rel:supersedes"
        }],
    )
    # Force timestamp ties, including a referenced evidence record.
    with store.transaction() as conn:
        conn.execute("UPDATE amos_evidence SET captured_at='2026-01-01T00:00:00Z'")
        conn.execute("UPDATE amos_atoms SET updated_at='2026-02-01T00:00:00Z'")
    request = MaintenanceWindowRequest(atom_types=("belief",))
    def window(scope):
        return amos.stewardship._maintenance_evidence_window(
            scope=scope, domain="generic", max_atoms=3, max_events=5,
            max_retrieval_outcomes=1, request=request,
        )
    scopes = [{}, {"tenant": "new"}, {"tenant": "other"}]
    expected = [window(scope) for scope in scopes]
    select = amos.stewardship._select_maintenance_evidence
    selected = select(scope={}, referenced_evidence={refs[-1]}, limit=3)
    replacements = amos.graph._active_superseded_refs()
    evidence_order = amos.store.list_evidence()
    store.enable_bounded_maintenance()
    assert amos.store.list_evidence() == evidence_order
    assert store.workset.replacements() == replacements
    assert select(scope={}, referenced_evidence={refs[-1]}, limit=3) == selected
    assert select(scope={}, referenced_evidence=set(), limit=0) == ([], len(refs))
    for scope, previous in zip(scopes, expected):
        assert replace(window(scope), generated_at=previous.generated_at) == previous
        visible = [atom for atom in store.list_atoms_filtered()
                   if scope_visible(atom["scope"], scope)]
        visible.sort(key=lambda a: (a["observed_at"] or a["updated_at"], a["id"]), reverse=True)
        assert store.workset.smp(scope, 2) == (visible[:2], len(visible))


def test_reference_plan_retries_after_interleaved_write(amos, monkeypatch):
    ref = capture(amos, "captured")
    add(amos, "origin")
    add(amos, "mixed", refs=[ref, "origin", "unknown"])
    amos.store.enable_bounded_maintenance()
    work = amos.store.workset
    original = work.references
    def interleaved(*args):
        plan = original(*args)
        add(amos, "concurrent")
        return plan
    repair = amos.policy._run_reference_contract_repairs
    with monkeypatch.context() as patch:
        patch.setattr(work, "references", interleaved)
        assert repair(scope={}, actor="test", max_repairs=1)["status"] == "stale"
        assert amos.store.get_atom("mixed")["evidence_refs"] == [ref, "origin", "unknown"]
    assert repair(scope={}, actor="test", max_repairs=1)["action_count"] == 1
    repaired = amos.store.get_atom("mixed")
    assert repaired["evidence_refs"] == [ref]
    assert repaired["payload"]["source_refs"] == ["origin"]
    assert repaired["payload"]["unresolved_source_refs"] == ["unknown"]
    assert not repair(scope={}, actor="test", max_repairs=1)["actions"]
    assert amos.verify_replay()["status"] == "ok"


def test_steward_duplicate_across_cursor_preserves_outside_record(amos):
    add(amos, "a", payload={"claim": "same"})
    original = amos.store.get_atom("a")
    add(amos, "b", payload={"claim": "same"})
    add(amos, "c", payload={"subject": "start", "predicate": "time", "value": 1})
    add(amos, "d", payload={"subject": "start", "predicate": "time", "value": 2})
    amos.store.enable_bounded_maintenance()
    run = amos.stewardship.run_steward
    result = run(max_atoms=1, start_after="a")
    assert result["window"]["next_cursor"] == "b"
    assert amos.store.get_atom("b")["lifecycle_state"] == "archived"
    assert amos.store.get_atom("a") == original
    assert run(max_atoms=1, start_after="b")["actions"]
    run(max_atoms=1, start_after="b", approved_by="reviewer")
    for key in ("c", "d"):
        assert amos.store.get_atom(key)["health_status"] == "contradicted"
    assert amos.verify_replay()["status"] == "ok"


def test_warm_proof_cannot_hide_corrupt_inherited_chunk(amos):
    amos.store.enable_bounded_maintenance()
    for n in range(3):
        add(amos, f"atom-{n}")
        compact(amos)
    key = next(iter(amos.store.journal_proofs))
    with amos.store.transaction() as conn:
        conn.execute("UPDATE amos_journal_chunks SET payload=X'00' WHERE digest=?", (key,))
    add(amos, "after")
    with pytest.raises(ValueError, match="chunk"):
        compact(amos)
    assert len(amos.store.list_live_events()) == 1


@pytest.mark.parametrize("overflow", [False, True])
def test_isolated_fold_matches_v2_on_reopen(tmp_path, monkeypatch, overflow):
    monkeypatch.setattr(journal_fold, "MIN_BYTES", 0)
    if overflow:
        def limit(*args, **kwargs):
            raise subprocess.CalledProcessError(journal_fold.PIPE_OVERFLOW, args, b"partial")
        monkeypatch.setattr(subprocess, "run", limit)
    first, second = tmp_path / "plain.db", tmp_path / "worker.db"
    with closing(Amos(first)) as service:
        add(service, "étude")
        add(service, "removed")
        compact(service)
        service.delete_atom("removed", reason="test")
        add(service, "new")
        with closing(sqlite3.connect(second)) as copy:
            service.store.conn.backup(copy)
    digests = []
    for path, expected in ((first, "full"), (second, "isolated_fold")):
        with closing(Amos(path)) as service:
            if path == second:
                service.store.enable_bounded_maintenance()
            assert compact(service, incremental=False)["snapshot_build"] == expected
            digests.append(service.store.conn.execute(
                "SELECT state_digest FROM amos_journal_snapshots ORDER BY through_graph_version DESC"
            ).fetchone()[0])
        with closing(Amos(path)) as reader:
            assert reader.verify_replay()["status"] == reader.verify_journal_chain()["status"] == "ok"
            assert "removed" not in reader.store.latest_journal_snapshot()["state"]["atoms"]
    assert digests[0] == digests[1]


def test_fold_failure_does_not_retire_live_events(amos, monkeypatch):
    add(amos, "first")
    compact(amos)
    add(amos, "second")
    amos.store.enable_bounded_maintenance()
    monkeypatch.setattr(journal_fold, "MIN_BYTES", 0)
    def fail(*args, **kwargs):
        raise subprocess.CalledProcessError(1, args, b"partial")
    with monkeypatch.context() as scope:
        scope.setattr(subprocess, "run", fail)
        with pytest.raises(ValueError, match="isolated journal fold failed"):
            compact(amos, incremental=False)
    assert len(amos.store.list_live_events()) == 1
    assert amos.verify_replay()["status"] == "ok"
    assert compact(amos, incremental=False)["status"] == "completed"


@pytest.mark.parametrize("limit", [1, 2, 10])
def test_graph_neighbor_window_matches_scan_without_loading_unrelated_rows(amos, monkeypatch, limit):
    store = amos.store
    amos.commit_atom({"id": "root", "type": "semantic", "payload": {"summary": "anchor"}})
    for key in ("a", "b", "c", "d", "e", "f"):
        add(amos, key, refs=[capture(amos, key)])
    amos.commit_memory_transaction(
        actor="test", idempotency_key="links", edges=[
            {"source_ref": a, "target_ref": b, "relation": "rel:supports"}
            for a, b in [("root", "b"), ("a", "root"), ("root", "c"),
                         ("b", "d"), ("d", "e"), ("f", "root")]
        ],
    )
    amos.archive_atom("c")
    amos.delete_atom("f", reason="withdrawn")
    with store.transaction() as conn:
        conn.execute("UPDATE amos_atoms SET updated_at='2026-02-01T00:00:00Z'")

    def window():
        return amos.stewardship._maintenance_evidence_window(
            scope={}, domain="generic", max_atoms=limit, max_events=0, max_retrieval_outcomes=0,
            request=MaintenanceWindowRequest(atom_types=("semantic",), include_graph_neighbors=True),
        )

    expected = window()
    assert [a["id"] for a in expected.atoms] == ["root", "a", "b"][:limit]
    store.enable_bounded_maintenance()
    monkeypatch.setattr(store, "list_edges", lambda: pytest.fail("unbounded edge scan"))
    select = store.list_atoms_filtered

    def bounded(**kwargs):
        assert 0 < kwargs["limit"] <= limit
        return select(**kwargs)

    monkeypatch.setattr(store, "list_atoms_filtered", bounded)
    assert replace(window(), generated_at=expected.generated_at) == expected


def test_smp_resolves_tokens_and_vectors_once_per_atom_per_pass(amos, monkeypatch):
    for n in range(30):
        add(amos, f"item-{n}")
    # Retired records lack a stored index but remain part of the link window.
    amos.archive_atom("item-0")
    service = amos.stewardship
    original = service._link_tokens
    expected_terms = {
        atom["id"]: set(amos.indexes._atom_search_index(atom)["tokens"])
        for atom in amos.store.list_atoms_filtered()
    }
    monkeypatch.setattr(amos.indexes, "_search_index_for_atom",
                        lambda atom: pytest.fail("rebuilt a vector for lexical overlap"))
    encode = service.smp.encode
    terms = Counter()
    vectors = Counter()

    def index(atom):
        terms[atom["id"]] += 1
        resolved = original(atom)
        assert resolved == expected_terms[atom["id"]]
        return resolved

    def vector(atom):
        vectors[atom["id"]] += 1
        return encode(atom)

    monkeypatch.setattr(service, "_link_tokens", index)
    monkeypatch.setattr(service.smp, "encode", vector)
    yields = []
    monkeypatch.setattr("amos.stewardship_service.sleep", yields.append)
    expected = service.run_smp_analysis()
    assert not yields
    assert len(terms) == 30 and set(terms.values()) == {1}
    assert vectors == terms

    amos.store.enable_bounded_maintenance()
    assert service.run_smp_analysis() == expected
    assert yields and set(yields) == {0}
    assert len(terms) == 30 and set(terms.values()) == {2}
    assert vectors == terms


def test_link_decisions_match_direct_comparison_with_precomputed_vectors(amos):
    smp = amos.smp
    left = add(amos, "a", payload={"subject": "project", "predicate": "mode", "value": 1})
    candidates = [
        add(amos, "b", payload={"subject": "project", "predicate": "mode", "value": 1}),
        add(amos, "c", payload={"subject": "project", "predicate": "mode", "value": 2}),
        add(amos, "d"),
    ]
    vectors = {a["id"]: smp.encode(a) for a in [left, *candidates]}
    links = smp.propose_links(left, candidates, vectors=vectors)
    assert links == smp.propose_links(left, candidates)
    assert links[0]["reason_code"] == "near_duplicate"
    assert links[1]["reason_code"] == "contradiction_candidate"
    for link, candidate in zip(links, candidates):
        decision = smp.compare(left, candidate)
        assert link["recommended_action"]["relation"] == decision["recommended_action"]["relation_guess"]
        for key in ("confidence", "reason_code", "risk_level"):
            assert link[key] == decision[key]


def test_cooccurrence_matches_per_document_additions_across_blocks():
    import math
    from amos.index_service import _cooccurrence_matrix

    terms = ["common", "odd", "rare", "last"]
    docs = [["common", "excluded"] + (["odd"] if i % 2 else []) +
            (["rare"] if i % 7 == 0 else []) for i in range(4113)]
    docs[-1].append("last")
    counts = Counter(token for doc in docs for token in doc)
    weights = [math.log((1 + len(docs)) / (1 + counts[t])) + 1 for t in terms]
    expected = [[0.0] * len(terms) for _ in terms]
    for doc in docs:
        present = [i for i, token in enumerate(terms) if token in doc]
        for i in present:
            for j in present:
                expected[i][j] += weights[i] * weights[j]
    assert _cooccurrence_matrix(docs, terms, counts) == expected


@pytest.mark.parametrize("worker", ["policy", "journal", "foreground"])
def test_worker_checkpoints_only_after_releasing_changed_snapshot(amos, monkeypatch, worker):
    store = amos.store
    if worker == "policy":
        store.enable_bounded_maintenance()
    if worker == "journal":
        store.partition_journal = True
    limit = store.conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0]
    checkpoint = store.checkpoint_wal
    calls = []

    def observe():
        assert not store.in_read_snapshot and not store.conn.in_transaction
        calls.append(checkpoint()["mode"])

    monkeypatch.setattr(store, "checkpoint_wal", observe)
    with closing(Amos(store.path)) as writer:
        with store.read_snapshot():
            prior = store.graph_version()
        assert not calls
        with store.read_snapshot():
            with store.read_snapshot():
                add(writer, "later")
            assert not calls and store.graph_version() == prior
        assert calls == ([] if worker == "foreground" else ["PASSIVE"])
        assert store.get_atom("later") and store.graph_version() == prior + 1
        assert store.conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == limit > 0
        assert amos.verify_replay()["status"] == "ok"


def test_pruning_rechecks_each_batch_and_skips_empty_writes(amos, monkeypatch):
    store = amos.store
    for key in ("a", "b", "c", "d"):
        amos.commit_atom({
            "id": key, "type": "belief", "health_status": "stale",
            "payload": {"claim": "indexed"},
        })
    prune = amos.indexes._prune_hot_index
    transaction = store.transaction
    admissions = []
    with closing(Amos(store.path)) as foreground:
        @contextmanager
        def interleaved(**options):
            assert not store.in_read_snapshot
            admissions.append(len(admissions))
            if len(admissions) == 2:
                foreground.update_atom("b", set_fields={"health_status": "healthy"})
            with transaction(**options) as conn:
                yield conn

        monkeypatch.setattr(store, "transaction", interleaved)
        result = prune({}, write_batch_size=1, max_atoms=3)
        assert len(admissions) == 3
        assert result["rows"] == result["atom_count"] == result["write_batch_count"] == 2
        assert set(store.candidate_atom_ids_for_tokens(["indexed"])) == {"b", "d"}
        assert prune({}, write_batch_size=1)["atom_count"] == 1
        assert prune({}, write_batch_size=1)["atom_count"] == 0
        assert len(admissions) == 4
        assert set(store.candidate_atom_ids_for_tokens(["indexed"])) == {"b"}
    assert amos.verify_replay()["status"] == "ok"
