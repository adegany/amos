"""A synthetic catalog exercises host rules without depending on a client."""

from contextlib import closing

import pytest

from amos import Amos, MemoryAdapter, SearchProjection, ValidationError

from .helpers import ExampleTrainingFlightProcessor


def project(payload):
    if payload.get("profile") == "catalog.part":
        exclusions = payload.get("avoid", ())
        return SearchProjection(payload["label"], exclusions, exclusions)
    return None


def prepare_archive(heads):
    retired = {head["retired"] for head in heads if "retired" in head}

    def reason(atom, degree):
        if (atom["id"] in retired or atom["id"] == "outside") and not degree:
            return "retired_part"
        return None

    return reason


class Catalog(ExampleTrainingFlightProcessor):
    processor_id = "example.catalog"
    memory_adapter = MemoryAdapter(
        project_search=project,
        reference_prefixes=("catalog",),
        terminal_heads={"catalog.order": lambda atom: atom["payload"].get("done") is True},
        proposal_retention_seconds={"catalog.draft": 60},
        prepare_archive=prepare_archive,
    )


def test_projection_is_local_and_preserves_other_profiles(amos, tmp_path):
    path = tmp_path / "catalog.db"
    payload = {
        "profile": "catalog.part", "label": "Wood drill",
        "avoid": ["sheet metal"], "internal": "catalog_12345678",
    }
    atom = {"id": "drill", "type": "semantic", "payload": {**payload, "summary": "Private"}}
    with closing(Amos(path, maintenance_processors=[Catalog()])) as catalog:
        original = catalog.commit_atom(atom)["atom"]
        index = catalog.indexes._atom_search_index(original)
        assert index["text"] == "wood drill"
        assert catalog.indexes._link_tokens(original) == set(index["tokens"])
        assert catalog.indexes._link_tokens(atom) == set(index["tokens"])
        assert index["negative_phrases"] == ["sheet metal"]
        assert index["negative_text"] == "sheet metal"
        ordinary = amos.indexes._search_index_for_atom(atom)
        assert "private" in ordinary["text"]
        assert "catalog_12345678" in ordinary["tokens"]
        assert not ordinary["negative_phrases"]
        other = catalog.indexes._search_index_for_atom({"payload": {**payload, "profile": "other"}})
        assert "sheet metal" in other["text"]
        assert "catalog_12345678" not in other["tokens"]
        assert not other["negative_phrases"]
    with closing(Amos(path, maintenance_processors=[Catalog()])) as reopened:
        reopened.indexes.rebuild()
        result = reopened.retrieve_packet(
            cues=["wood drill with sheet metal"], retrieval_mode="skill_discovery",
            payload_filter={"profile": ["catalog.part"], "label": ["Wood drill"]},
            result_payload_filter={"profile": ["catalog.part"]}, run_policy=False,
        )
        assert result["items"][0]["atom_ref"] == "drill"
        assert result["items"][0]["score_components"]["applicability_exclusion"] == 1.0
        assert reopened.verify_replay()["status"] == "ok"


@pytest.mark.parametrize("bounded", [False, True])
@pytest.mark.parametrize("configured", [False, True])
def test_decay_respects_profiles_explicit_rules_and_scope(tmp_path, bounded, configured):
    processors = [Catalog()] if configured else []
    with closing(Amos(tmp_path / "orders.db", maintenance_processors=processors)) as service:
        if bounded:
            service.store.enable_bounded_maintenance()
        scope = {"tenant": "shop"}
        heads = ["legacy", "explicit", "foreign", "open"]
        service.commit_memory_transaction(
            scope=scope,
            atoms=[
                {
                    "id": key, "type": "goal", "payload": {
                        "profile": "other" if key == "foreign" else "catalog.order",
                        "goal_ref": key, "revision": 1,
                        "done": key != "open", "objective": "Fill order", "retired": "old",
                    },
                    "decay_policy": {"retain_archived_head": True} if key == "explicit" else {},
                }
                for key in heads
            ] + [{"id": "old", "type": "semantic", "payload": {"summary": "Retired part"}}],
            head_updates=[
                {"series_kind": "goal_work", "series_id": key, "new_head_ref": key,
                 "expected_head_ref": None, "expected_head_version": 0}
                for key in heads
            ],
        )
        service.configure_memory_policy(
            maintenance={"enabled": False}, distillation={"enabled": False},
            maintenance_distiller={"enabled": False}, storage_cleanup={"enabled": False},
            decay={"enabled": True, "max_atoms": 100},
        )
        service.commit_atom({
            "id": "outside", "type": "semantic", "scope": {"tenant": "other"},
            "payload": {"summary": "Not in this maintenance scope"},
        })
        for _ in range(2):
            service.run_memory_policy(scope=scope, force=True)
            assert service.store.get_atom("outside")["lifecycle_state"] == "active"
            archived = {key for key in [*heads, "old"]
                        if service.store.get_atom(key)["lifecycle_state"] == "archived"}
            assert archived == ({"explicit", "legacy", "old"} if configured else {"explicit"})
        assert service.verify_journal_chain()["status"] == service.verify_replay()["status"] == "ok"


@pytest.mark.parametrize("bounded", [False, True])
def test_archive_profiles_filter_only_the_rule_inputs(tmp_path, bounded):
    received = []

    def prepare(heads):
        received.append([p["goal_ref"] for p in heads])
        return lambda atom, degree: None

    class Filtered(Catalog):
        memory_adapter = MemoryAdapter(
            archive_head_profiles=("catalog.registry",), prepare_archive=prepare,
        )

    with closing(Amos(tmp_path / "registry.db", maintenance_processors=[Filtered()])) as service:
        if bounded:
            service.store.enable_bounded_maintenance()
        keys = ("registry", "unrelated")
        service.commit_memory_transaction(
            scope={"tenant": "shop"},
            atoms=[{
                "id": key, "type": "goal",
                "payload": {"profile": f"catalog.{key}", "goal_ref": key, "revision": 1, "objective": key},
            } for key in keys],
            head_updates=[{
                "series_kind": "goal_work", "series_id": key, "new_head_ref": key,
                "expected_head_ref": None, "expected_head_version": 0,
            } for key in keys],
        )
        service.configure_memory_policy(decay={"enabled": True, "max_atoms": 100})
        service.run_memory_policy(force=True)
        assert received == [["registry"]]
        assert all(service.store.get_atom(key)["lifecycle_state"] == "active" for key in keys)


def test_adapter_registration_is_atomic_and_startup_only(amos, tmp_path):
    class Another(Catalog):
        processor_id = "another"

    with pytest.raises(ValidationError, match="startup"):
        amos.register_maintenance_processor(Catalog())
    assert amos.maintenance_processors.get(Catalog.processor_id) is None
    path = tmp_path / "unopened.db"
    with pytest.raises(ValidationError, match="at most one"):
        Amos(path, maintenance_processors=[Catalog(), Another()])
    assert not path.exists()
    with pytest.raises(ValidationError):
        MemoryAdapter(proposal_retention_seconds={"draft": -1})
    with pytest.raises(ValidationError):
        MemoryAdapter(terminal_heads={"": bool})
    with pytest.raises(ValidationError):
        MemoryAdapter(project_search=1)
    with pytest.raises(ValidationError):
        MemoryAdapter(reference_prefixes=("ok", ""))
    with pytest.raises(ValidationError):
        MemoryAdapter(archive_head_profiles=("catalog.registry",))
    with pytest.raises(ValidationError):
        MemoryAdapter(archive_head_profiles=("",), prepare_archive=prepare_archive)
