"""IndexService implementation for the AMOS service facade."""

import hashlib
import json
import math
import re
import subprocess
import sys
import threading
import time
from collections import Counter, OrderedDict, defaultdict
from collections.abc import Callable
from itertools import chain, combinations
from pathlib import Path
from typing import Any, Mapping, Sequence

from ._service_support import (
    DEFAULT_MEMORY_POLICY,
    SEARCH_INDEX_REF,
    SEARCH_INDEX_SCHEMA,
    _top_symmetric_components,
)
from .errors import RequestDeadlineExceeded, ValidationError
from .request_context import check_deadline, remaining_seconds
from .schemas import canonical_json, digest, normalize_atom, stable_id, utc_now
from .store import TokenDocuments


def _isolated_lsa(*, native=False, **inputs):
    """Compute only from pinned inputs, with no open database or WAL reader."""
    check_deadline("lsa_cpu")
    if isinstance(inputs.get("rows"), TokenDocuments):
        rows = inputs.pop("rows")
        inputs.update(documents=rows.documents, count=rows.count)
    job = json.dumps(inputs, allow_nan=False, separators=(",", ":")).encode()
    check_deadline("lsa_cpu")
    remaining = remaining_seconds()
    try:
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-S",
                str(Path(__file__).with_name("_lsa_worker.py")),
                *(["--native"] if native else []),
            ],
            input=job,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=300 if remaining is None else min(300, remaining),
            check=True,
        )
    except subprocess.TimeoutExpired as exc:
        raise RequestDeadlineExceeded("lsa_cpu") from exc
    return json.loads(result.stdout)


_RETRIEVAL_STOPWORDS = {
    "a", "an", "and", "are", "as", "at", "be", "been", "by", "for",
    "from", "has", "have", "in", "into", "is", "it", "of", "on", "or",
    "that", "the", "their", "this", "to", "was", "were", "will", "with",
    "true", "false", "none", "null", "active", "proposed", "pending",
}
_REFERENCE_TOKEN = re.compile(
    r"^(?:atom|evt|evd|thread|cycle|repisode|curriculum|endogenous_work|"
    r"kproject|agent_project)_[a-z0-9_-]{8,}$"
)

_SKILL_BINDING_PROFILE = "cogito.skill-definition-binding.v2"
_SKILL_FAMILY_PROFILE = "cogito.skill-family-definition.v1"
_SKILL_SEMANTIC_PROFILE = "cogito.skill-semantic-node.v1"
_SKILL_SELECTION_POSITIVE_FIELDS = (
    "semantic_capabilities",
    "input_shapes",
    "work_products",
    "retrieval_examples",
)
_SKILL_SELECTION_NEGATIVE_FIELDS = ("exclusions",)


class VectorModelSnapshotCache:
    """Share immutable graph-versioned vector inputs across service lanes.

    Each AMOS request service retains its own deterministic SMP encoder, while
    document frequencies and latent vectors are loaded from SQLite once per
    published revision.  A bounded single-flight wait prevents overlapping
    request lanes from performing the same global scan.
    """

    def __init__(self, *, retained_revisions: int = 4) -> None:
        self.retained_revisions = max(1, int(retained_revisions))
        self._condition = threading.Condition()
        self._snapshots: dict[tuple, tuple[int, Mapping[str, Any]]] = {}
        self._loading: set[tuple] = set()
        self._vectors = OrderedDict()
        self.hits = self.misses = 0
        self._generation = 0

    def vector(self, key, compute):
        with self._condition:
            cached = self._vectors.get(key)
            if cached is not None:
                self._vectors.move_to_end(key)
                self.hits += 1
                return list(cached)
            self.misses += 1
        result = tuple(compute())
        with self._condition:
            self._vectors[key] = result
            if len(self._vectors) > 8192:
                self._vectors.popitem(last=False)
        return list(result)

    def recent_ids(self, store_key, limit):
        """Inspect a bounded LRU suffix. Do not retain text or request context."""
        result = {}
        with self._condition:
            for n, key in enumerate(reversed(self._vectors)):
                if n >= 256 or len(result) >= limit:
                    break
                if key[0] == store_key and key[5]:
                    result[key[5]] = None
        return list(result)

    def get_or_load(
        self,
        graph_version: int,
        loader: Callable[[], Mapping[str, Any]],
        *,
        refresh: bool = False,
        identity: tuple = (),
    ) -> tuple[int, Mapping[str, Any]]:
        graph_version = (int(graph_version), *identity)
        while True:
            with self._condition:
                cached = self._snapshots.get(graph_version)
                if cached is not None and not refresh:
                    return cached
                if graph_version not in self._loading:
                    self._loading.add(graph_version)
                    break
                remaining = remaining_seconds()
                if remaining is not None and remaining <= 0.01:
                    check_deadline(
                        "vector_model_snapshot_wait",
                        reserve_seconds=0.01,
                    )
                self._condition.wait(
                    timeout=(
                        min(0.1, max(0.01, remaining))
                        if remaining is not None
                        else 0.1
                    )
                )
                # A concurrent forced refresh satisfies this caller too.
                refresh = False
        try:
            loaded = dict(loader())
        except Exception:
            with self._condition:
                self._loading.discard(graph_version)
                self._condition.notify_all()
            raise
        with self._condition:
            self._generation += 1
            snapshot = (self._generation, loaded)
            self._snapshots[graph_version] = snapshot
            self._loading.discard(graph_version)
            if len(self._snapshots) > self.retained_revisions:
                oldest = sorted(
                    self._snapshots,
                    key=lambda revision: self._snapshots[revision][0],
                )[: len(self._snapshots) - self.retained_revisions]
                for revision in oldest:
                    self._snapshots.pop(revision, None)
            self._condition.notify_all()
            return snapshot


def _content_token(token: str) -> bool:
    """Keep lexical retrieval focused on semantic content, not wire metadata."""

    token = str(token or "").strip().lower()
    if len(token) <= 1 or token in _RETRIEVAL_STOPWORDS:
        return False
    if _REFERENCE_TOKEN.fullmatch(token):
        return False
    if len(token) >= 12 and all(character in "0123456789abcdef" for character in token):
        return False
    if re.fullmatch(r"v\d+", token):
        return False
    return True


class IndexService:
    native_lsa = False
    group_documents = False

    def __init__(
        self,
        store: Any,
        smp: Any,
        vector_model_snapshots: VectorModelSnapshotCache | None = None,
    ):
        self.store = store
        self.smp = smp
        self._smp_vector_model_graph_version: int | None = None
        self._smp_vector_model_generation: int | None = None
        self._vector_model_snapshots = (
            vector_model_snapshots or VectorModelSnapshotCache()
        )
        self._policy_provider: Any | None = None

    def set_policy_provider(self, provider: Any) -> None:
        self._policy_provider = provider

    def memory_policy(self) -> dict[str, Any]:
        if self._policy_provider is None:
            return DEFAULT_MEMORY_POLICY
        return self._policy_provider()

    def rebuild(self, *, graph_version: int | None = None) -> dict[str, Any]:
        return self._rebuild_derived_indexes(
            graph_version=(
                self.store.graph_version()
                if graph_version is None
                else int(graph_version)
            )
        )

    def _search_text_for_atom(self, atom: Mapping[str, Any]) -> str:
        payload = atom.get("payload", {})
        if not isinstance(payload, Mapping):
            return self._search_text_for_value(payload).lower()
        profile = str(payload.get("profile") or "")
        if profile == _SKILL_BINDING_PROFILE:
            selection = payload.get("selection_contract")
            selection = selection if isinstance(selection, Mapping) else {}
            return self._search_text_for_value(
                {
                    "skill_id": payload.get("skill_id"),
                    "skill_name": payload.get("skill_name"),
                    "description": payload.get("description"),
                    "family_refs": payload.get("family_refs"),
                    "selection_contract": {
                        field: selection.get(field)
                        for field in _SKILL_SELECTION_POSITIVE_FIELDS
                        if selection.get(field)
                    },
                }
            ).lower()
        if profile == _SKILL_FAMILY_PROFILE:
            return self._search_text_for_value(
                {
                    "family_id": payload.get("family_id"),
                    "name": payload.get("name"),
                    "description": payload.get("description"),
                }
            ).lower()
        if profile == _SKILL_SEMANTIC_PROFILE:
            return self._search_text_for_value(
                {
                    "semantic_context_key": payload.get("semantic_context_key"),
                    "name": payload.get("name"),
                    "description": payload.get("description"),
                    "retrieval_examples": payload.get("retrieval_examples"),
                }
            ).lower()
        return self._search_text_for_value(payload).lower()


    def _negative_search_text_for_atom(self, atom: Mapping[str, Any]) -> str:
        payload = atom.get("payload", {})
        if not isinstance(payload, Mapping):
            return ""
        if str(payload.get("profile") or "") != _SKILL_BINDING_PROFILE:
            return ""
        selection = payload.get("selection_contract")
        selection = selection if isinstance(selection, Mapping) else {}
        return self._search_text_for_value(
            {
                field: selection.get(field)
                for field in _SKILL_SELECTION_NEGATIVE_FIELDS
                if selection.get(field)
            }
        ).lower()


    def _search_text_for_value(self, value: Any) -> str:
        if value in (None, "", [], {}):
            return ""
        if isinstance(value, Mapping):
            return " ".join(
                part
                for item in value.values()
                if (part := self._search_text_for_value(item))
            )
        if isinstance(value, (list, tuple, set)):
            return " ".join(
                part
                for item in value
                if (part := self._search_text_for_value(item))
            )
        return str(value)


    def _search_index_for_atom(self, atom: Mapping[str, Any]) -> dict[str, Any]:
        self._sync_smp_vector_model()
        text = self._search_text_for_atom(atom)
        negative_text = self._negative_search_text_for_atom(atom)

        def semantic_tokens(value: str) -> list[str]:
            raw_tokens = {
                token for token in re.findall(r"[a-z0-9_]+", value) if token
            }
            expanded = set(raw_tokens)
            for token in raw_tokens:
                expanded.update(part for part in token.split("_") if part)
            return sorted(token for token in expanded if _content_token(token))

        tokens = semantic_tokens(text)
        negative_tokens = semantic_tokens(negative_text)
        payload = atom.get("payload", {})
        selection = (
            payload.get("selection_contract")
            if isinstance(payload, Mapping)
            else None
        )
        selection = selection if isinstance(selection, Mapping) else {}
        return {
            "text": text,
            "tokens": tokens,
            "negative_text": negative_text,
            "negative_tokens": negative_tokens,
            "negative_phrases": [
                str(item).strip().lower()
                for field in _SKILL_SELECTION_NEGATIVE_FIELDS
                for item in selection.get(field, []) or []
                if str(item).strip()
            ],
            "vector": self.smp.encode(text),
            "processor_id": self.smp.processor_id,
            "processor_version": self.smp.processor_version,
            "search_schema": SEARCH_INDEX_SCHEMA,
            "vector_model": self.smp.vector_model_info(),
        }


    def _attach_search_index(self, atom: Mapping[str, Any]) -> dict[str, Any]:
        indexed = dict(atom)
        if indexed.get("deleted") or indexed.get("lifecycle_state") in {
            "archived",
            "superseded",
            "deleted",
        }:
            # Derived search vectors are hot data, not canonical history.
            # Lifecycle retirement removes their payload immediately.
            indexed["index_refs"] = {}
            return indexed
        index_refs = dict(indexed.get("index_refs") or {})
        index_refs[SEARCH_INDEX_REF] = self._search_index_for_atom(indexed)
        indexed["index_refs"] = index_refs
        return indexed


    def _atom_search_index(
        self, atom: Mapping[str, Any], *, allow_stale: bool = False
    ) -> dict[str, Any]:
        memo = self.store.snapshot_indexes()
        if memo is None or allow_stale:
            return self._resolve_index(atom, allow_stale=allow_stale)
        key = (id(atom), self._smp_vector_model_generation)
        if key not in memo:
            # Hold the object so a different candidate cannot reuse its id.
            memo[key] = (atom, self._resolve_index(atom, allow_stale=False))
        return memo[key][1]

    def _resolve_index(self, atom, *, allow_stale):
        index_refs = atom.get("index_refs", {})
        if isinstance(index_refs, Mapping):
            stored = index_refs.get(SEARCH_INDEX_REF)
            if isinstance(stored, Mapping):
                text = stored.get("text")
                tokens = stored.get("tokens")
                vector = stored.get("vector")
                search_schema = stored.get("search_schema")
                if (
                    search_schema == SEARCH_INDEX_SCHEMA
                    and isinstance(text, str)
                    and isinstance(tokens, list)
                    and isinstance(vector, list)
                ):
                    index = {
                        "text": text,
                        "tokens": [str(token) for token in tokens],
                        "vector": [float(value) for value in vector],
                        "negative_text": str(stored.get("negative_text") or ""),
                        "negative_tokens": [
                            str(token)
                            for token in stored.get("negative_tokens", []) or []
                        ],
                        "negative_phrases": [
                            str(phrase)
                            for phrase in stored.get("negative_phrases", []) or []
                        ],
                        "vector_model": dict(stored.get("vector_model") or {}),
                    }
                    stale = not self.smp._stored_vector_matches(stored)
                    if stale and not allow_stale and self._smp_vector_model_generation is None:
                        return self._search_index_for_atom(atom)
                    if stale and not allow_stale:
                        # The text and lexical features already use this schema.
                        # Only the vector depends on the published generation.
                        model = self.smp.vector_model_info()
                        text = self._search_text_for_atom(atom)
                        index["text"] = text
                        key = (
                            self.store._runtime_key,
                            model["fingerprint"],
                            self.smp.processor_id,
                            self.smp.processor_version,
                            SEARCH_INDEX_SCHEMA,
                            atom.get("id"),
                            atom.get("version"),
                            hashlib.sha256(
                                text.encode("utf-8", "surrogatepass")
                            ).digest(),
                        )
                        index["vector"] = self._vector_model_snapshots.vector(
                            key, lambda: self.smp.encode(text)
                        )
                        index["vector_model"] = model
                    elif stale:
                        index["vector_stale"] = True
                    return index
        return self._search_index_for_atom(atom)


    def _prepare_committed_atom(self, atom: Mapping[str, Any]) -> dict[str, Any]:
        normalized = normalize_atom(atom)
        now = utc_now()
        normalized["id"] = normalized["id"] or stable_id(
            "atom",
            {
                "type": normalized["type"],
                "payload": normalized["payload"],
                "scope": normalized["scope"],
                "evidence_refs": normalized["evidence_refs"],
            },
        )
        normalized["created_at"] = normalized["created_at"] or now
        normalized["observed_at"] = normalized["observed_at"] or now
        normalized["updated_at"] = normalized["updated_at"] or now
        normalized["version"] = 1
        return normalize_atom(self._attach_search_index(normalized), require_id=True)


    def _sync_smp_vector_model(
        self, *, graph_version: int | None = None, force: bool = False
    ) -> dict[str, Any]:
        if (
            hasattr(self.store, "published_model")
            and not self.store.in_read_snapshot
            and not self.store.in_write_transaction
        ):
            with self.store.read_snapshot():
                return self._sync_smp_vector_model(
                    graph_version=graph_version, force=force
                )
        canonical_graph_version = (
            self.store.graph_version() if graph_version is None else int(graph_version)
        )
        published = (
            self.store.published_model()
            if hasattr(self.store, "published_model")
            else None
        )
        vector_graph_version = (
            published["graph_version"] if published else canonical_graph_version
        )
        identity = (
            getattr(self.store, "_runtime_key", None),
            published["fingerprint"] if published else None,
        )

        def load_snapshot() -> Mapping[str, Any]:
            check_deadline("vector_model_document_frequencies")
            if published:
                document_count, document_frequencies = (
                    self.store.published_frequencies()
                )
            else:
                document_count = self.store.atom_text_document_count()
                document_frequencies = self.store.token_document_frequencies()
            check_deadline("vector_model_latent_vectors")
            latent_vectors = self.store.list_token_latent_vectors(
                graph_version=vector_graph_version
            )
            if published and published["fingerprint"] != digest(
                [
                    published["config"],
                    document_count,
                    canonical_json(document_frequencies),
                    latent_vectors,
                ]
            ):
                raise ValidationError("published vector model input digest mismatch")
            return {
                "fingerprint": published["fingerprint"] if published else digest(
                    [document_count, document_frequencies, latent_vectors]),
                "document_count": document_count,
                "document_frequencies": document_frequencies,
                "latent_vectors": latent_vectors,
                "latent_dimensions": max(
                    (len(vector) for vector in latent_vectors.values()),
                    default=0,
                ),
            }

        generation, snapshot = self._vector_model_snapshots.get_or_load(
            vector_graph_version,
            load_snapshot,
            refresh=force,
            identity=identity,
        )
        if (
            not force
            and self._smp_vector_model_graph_version == vector_graph_version
            and self._smp_vector_model_generation == generation
        ):
            return self.smp.vector_model_info()
        self.smp.configure_vector_model(
            fingerprint=digest(
                [
                    snapshot["fingerprint"],
                    self.smp.processor_id,
                    self.smp.processor_version,
                    getattr(self.smp, "dimensions", None),
                    getattr(self.smp, "latent_weight", None),
                    getattr(self.smp, "char_ngram_weight", None),
                ]
            ),
            document_frequencies=snapshot["document_frequencies"],
            document_count=int(snapshot["document_count"]),
            graph_version=vector_graph_version,
            latent_vectors=snapshot["latent_vectors"],
            latent_dimensions=int(snapshot["latent_dimensions"]),
        )
        self._smp_vector_model_graph_version = vector_graph_version
        self._smp_vector_model_generation = generation
        return self.smp.vector_model_info()


    def _rebuild_derived_indexes(
        self,
        *,
        graph_version: int | None = None,
        publish_revision_offset: int = 0,
        rebuild_text_index: bool = True,
        online: bool = False,
        repair_only: bool = False,
        can_publish: Callable[[], bool] | None = None,
    ) -> dict[str, Any]:
        requested_graph_version = (
            graph_version if graph_version is not None else self.store.graph_version()
        )
        publish_revision_offset = max(0, int(publish_revision_offset))
        policy = self.memory_policy()
        maintenance = policy.get("maintenance", {})
        write_batch_size = max(
            1, int(maintenance.get("index_write_batch_size", 64) or 64)
        )

        cleanup = policy.get("storage_cleanup", {})
        prune_stale = cleanup.get("enabled", True) and cleanup.get(
            "remove_stale_from_hot_index", True
        )
        with self.store.read_snapshot():
            if online:
                # The regular policy owns repair and stale/archived pruning.
                # Foreground mutations maintain the text index transactionally.
                planned_atom_ids = []
            elif rebuild_text_index or not any(
                index["index_name"] == "semantic_lexical_vectors"
                for index in self.store.list_derived_index_metadata()
            ):
                planned_atom_ids = [
                    str(atom["id"])
                    for atom in self.store.list_atoms_filtered(include_deleted=True)
                ]
            elif not prune_stale:
                # A storage-only pass may have pruned rows before policy changed.
                planned_atom_ids = self.store.stale_atom_ids_missing_text_index()
            else:
                # Atom mutations already maintain the text index transactionally.
                planned_atom_ids = []
        rebuilt_atoms = 0
        write_batch_count = 0
        for offset in range(0, len(planned_atom_ids), write_batch_size):
            atom_ids = planned_atom_ids[offset : offset + write_batch_size]
            # Re-read each atom under the writer to avoid replacing a foreground
            # update with stale repair input.
            with self.store.transaction() as conn:
                for atom_id in atom_ids:
                    atom = self.store.get_atom(atom_id)
                    if atom is None:
                        self.store.delete_atom_text_index(conn, atom_id)
                        continue
                    self.store.replace_atom_text_index(conn, atom)
                    rebuilt_atoms += 1
            write_batch_count += 1
            self.store.cooperative_maintenance_yield()

        pruned_index = {"status": "skipped", "reason": "storage_cleanup_disabled"}
        if online:
            pruned_index = {"status": "skipped", "reason": "scheduled_separately"}
        elif cleanup.get("enabled", True):
            lifecycle_states: list[str] = []
            if cleanup.get("remove_archived_from_hot_index", True):
                lifecycle_states.append("archived")
            if cleanup.get("remove_superseded_from_hot_index", True):
                lifecycle_states.append("superseded")
            health_statuses = ["stale"] if prune_stale else []
            pruned_index = {
                "status": "completed",
                "rows": 0,
                "atom_count": 0,
                "write_batch_size": write_batch_size,
                "write_batch_count": 0,
                "lifecycle_states": lifecycle_states,
                "health_statuses": health_statuses,
            }
            remaining_prune_atoms = max(
                write_batch_size, self.store.atom_count(include_deleted=True)
            )
            while remaining_prune_atoms > 0:
                prune_batch_size = min(
                    write_batch_size, remaining_prune_atoms
                )
                with self.store.transaction() as conn:
                    pruned = self.store.prune_atom_text_index(
                        conn,
                        lifecycle_states=lifecycle_states,
                        health_statuses=health_statuses,
                        max_atoms=prune_batch_size,
                    )
                if pruned.get("status") == "skipped":
                    pruned_index = {
                        **pruned,
                        "write_batch_size": write_batch_size,
                        "write_batch_count": 0,
                    }
                    break
                pruned_atoms = int(pruned.get("atom_count", 0) or 0)
                pruned_index["rows"] += int(pruned.get("rows", 0) or 0)
                pruned_index["atom_count"] += pruned_atoms
                if pruned_atoms:
                    pruned_index["write_batch_count"] += 1
                remaining_prune_atoms -= pruned_atoms
                self.store.cooperative_maintenance_yield()
                if pruned_atoms < prune_batch_size:
                    break

        if repair_only:
            return {
                "status": "completed", "rebuilt_atom_count": rebuilt_atoms,
                "write_batch_count": write_batch_count, "hot_index_prune": pruned_index,
            }
        config = digest(
            [
                maintenance.get("rebuild_lsa", True),
                maintenance.get("lsa_dimensions", 32),
                maintenance.get("lsa_max_terms", 300),
                self.smp.processor_version,
                SEARCH_INDEX_SCHEMA,
            ]
        )
        with self.store.read_snapshot():
            input_at = utc_now()
            build_revision = self.store.memory_revision()
            epoch = self.store.text_epoch()
            head_removals, visibility = self.store.model_fences()
            previous = self.store.published_model()
            if (
                not rebuild_text_index
                and previous
                and previous["epoch"] == epoch
                and previous["config"] == config
            ):
                return {
                    "status": "unchanged",
                    "graph_version": previous["graph_version"],
                    "indexes": self.store.list_derived_index_metadata(),
                    "rebuilt_atom_count": rebuilt_atoms,
                    "write_batch_count": write_batch_count,
                    "write_batch_size": write_batch_size,
                }
            planned_graph_version = (
                int(build_revision["graph_version"]) + publish_revision_offset
            )
            dimensions = int(maintenance.get("lsa_dimensions", 32) or 0)
            max_terms = int(maintenance.get("lsa_max_terms", 300) or 300)
            enabled = bool(maintenance.get("rebuild_lsa", True))
            rows = []
            if enabled and dimensions > 0:
                if online and self.group_documents and max_terms >= 96:
                    rows = self.store.token_documents(max_terms=max_terms)
                else:
                    rows = self.store.token_atom_index_rows(max_terms=max_terms)
            atom_count = self.store.atom_count()
            token_count = self.store.atom_text_index_count()
            edge_count = self.store.edge_count()
            documents = self.store.atom_text_document_count()
            frequencies = canonical_json(self.store.token_document_frequencies())
        # All inputs were pinned together. Release the WAL reader before computing.
        lsa = self._build_lsa_token_vectors(
            graph_version=planned_graph_version,
            enabled=enabled,
            dimensions=dimensions,
            max_terms=max_terms,
            rows=rows,
            background=not rebuild_text_index,
        )
        fingerprint = digest([config, documents, frequencies, lsa.get("vectors")])
        encoded = self.store.encode_token_vectors(lsa.get("vectors") or {})

        with self.store.transaction() as conn:
            publish_revision = self.store.memory_revision()
            delta = self.store.text_epoch() - epoch
            same_model = previous == self.store.published_model()
            # Every term edit increments epoch. Subtract net growth to
            # count removals twice. Only the online path may additionally
            # tolerate terms removed by successful head CAS transactions.
            # All inputs remain frozen at the earlier revision. Never mix
            # frequencies at publication time with older latent vectors.
            removed, current_visibility = self.store.model_fences()
            safe_removals = removed - head_removals if online else 0
            growth = self.store.atom_text_index_count() - token_count
            advancing = (
                not rebuild_text_index
                and same_model
                and (previous["epoch"] < epoch if previous else online)
                and delta > 0
                and safe_removals >= 0
                and delta - growth == 2 * safe_removals
                and bool(lsa.get("vectors"))
            )
            published_lsa = dict(lsa)
            if (
                not same_model
                or visibility != current_visibility
                or (delta != 0 and not advancing)
                or (online and self.memory_policy() != policy)
                or (can_publish is not None and not can_publish())
            ):
                # Never wipe a good model or give mixed inputs a new revision.
                return {
                    "status": "stale",
                    "reason": "text_changed_during_rebuild",
                    "base_revision": build_revision,
                    "publish_revision": publish_revision,
                    "graph_version": int(publish_revision["graph_version"]),
                    "write_batch_count": write_batch_count,
                    "write_batch_size": write_batch_size,
                    "rebuilt_atom_count": rebuilt_atoms,
                    "indexes": [
                        {"index_name": name, "freshness": "stale"}
                        for name in (
                            "semantic_lexical_vectors",
                            "semantic_lsa_vectors",
                            "graph_adjacency",
                        )
                    ],
                }
            published_graph_version = (
                int(build_revision["graph_version"])
                if advancing
                else planned_graph_version
            )
            if advancing:
                published_lsa.update(
                    graph_version=published_graph_version, freshness="stale"
                )
            self.store.publish_model(
                conn,
                published_graph_version,
                epoch,
                fingerprint,
                config,
                documents,
                frequencies,
            )
            self.store._set_meta(conn, "model_input_at", input_at)
            self.store._set_meta(conn, "model_published_at", utc_now())
            published_lsa["input_fingerprint"] = fingerprint
            # Packet keys include the publication fingerprint. Leave eviction
            # to the bounded normal retirement path.
            latent_store = self.store.replace_token_latent_vectors(
                conn,
                graph_version=published_graph_version,
                dimensions=int(published_lsa.get("dimensions", 0) or 0),
                encoded=encoded,
            )
            lexical = self.store.upsert_derived_index_metadata(
                conn,
                index_name="semantic_lexical_vectors",
                graph_version=published_graph_version,
                freshness="stale" if advancing else "fresh",
                details={
                    "atom_count": atom_count,
                    "token_count": token_count,
                    "processor_id": self.smp.processor_id,
                    "processor_version": self.smp.processor_version,
                    "vector_model": self.smp.vector_model_info(),
                    "rebuildable_from_canonical": True,
                    "maintained_by": "memory_policy",
                    "hot_index_prune": pruned_index,
                    "write_batch_size": write_batch_size,
                    "write_batch_count": write_batch_count,
                },
            )
            lsa_index = self.store.upsert_derived_index_metadata(
                conn,
                index_name="semantic_lsa_vectors",
                graph_version=published_graph_version,
                freshness=published_lsa.get("freshness", "fresh"),
                details={
                    key: value
                    for key, value in published_lsa.items()
                    if key != "vectors"
                }
                | {
                    "stored_vectors": latent_store,
                    "rebuildable_from_canonical": True,
                    "maintained_by": "memory_policy",
                },
            )
            graph = self.store.upsert_derived_index_metadata(
                conn,
                index_name="graph_adjacency",
                graph_version=published_graph_version,
                freshness="fresh" if publish_revision == build_revision else "stale",
                details={
                    "edge_count": edge_count,
                    "rebuildable_from_canonical": True,
                    "maintained_by": "memory_policy",
                },
            )
        with self.store.read_snapshot():
            self._sync_smp_vector_model(
                graph_version=published_graph_version, force=True
            )
        # Shared HTTP lanes can reuse prepared vectors. Keep warming bounded
        # and independent of the publication transaction and stop on drift.
        if not rebuild_text_index and not online:
            self.prime_vectors()
        return {
            "status": "stale" if advancing else "rebuilt",
            "published_partial_progress": advancing,
            "graph_version": published_graph_version,
            "base_revision": build_revision,
            "publish_revision": publish_revision,
            "requested_graph_version": int(requested_graph_version),
            "publish_revision_offset": publish_revision_offset,
            "write_batch_size": write_batch_size,
            "write_batch_count": write_batch_count,
            "rebuilt_atom_count": rebuilt_atoms,
            "indexes": [lexical, lsa_index, graph],
        }

    def prime_recent(self, *, allowed, limit=64, budget=0.025):
        """Warm exact generation keys only, with no packet, visibility or feedback cache."""
        until = time.monotonic() + min(0.05, budget)
        ids = self._vector_model_snapshots.recent_ids(self.store._runtime_key, min(64, limit))
        if not ids or not allowed():
            return 0
        with self.store.read_snapshot():
            model = self.store.published_model()
            fences = self.store.model_fences()
        if not model:
            return 0
        count = 0
        for start in range(0, len(ids), 8):
            if time.monotonic() >= until or not allowed():
                break
            with self.store.read_snapshot():
                if model != self.store.published_model() or fences != self.store.model_fences():
                    break
                self._sync_smp_vector_model()
                for atom in self.store.list_atoms_filtered(
                    atom_ids=ids[start:start + 8], lifecycle_states=["active"]
                ):
                    if time.monotonic() >= until or not allowed():
                        return count
                    self._atom_search_index(atom)
                    count += 1
        return count

    def prime_vectors(self, limit: int = 512) -> int:
        with self.store.read_snapshot():
            model = self.store.published_model()
            if not model:
                return 0
            ids = [
                r[0]
                for r in self.store.conn.execute(
                    "SELECT id FROM amos_atoms WHERE lifecycle_state='active' AND deleted=0 "
                    "ORDER BY updated_at DESC,id LIMIT ?",
                    (min(8192, max(0, limit)),),
                )
            ]
        for start in range(0, len(ids), 16):
            with self.store.read_snapshot():
                if model != self.store.published_model():
                    return start
                self._sync_smp_vector_model()
                for atom in self.store.list_atoms_filtered(
                    atom_ids=ids[start : start + 16], lifecycle_states=["active"]
                ):
                    check_deadline("vector_prewarm")
                    self._atom_search_index(atom)
        return len(ids)

    def _build_lsa_token_vectors(
        self,
        *,
        graph_version: int,
        enabled: bool,
        dimensions: int,
        max_terms: int,
        rows: list[tuple[str, str]] | TokenDocuments | None = None,
        background: bool = False,
    ) -> dict[str, Any]:
        if not enabled or dimensions <= 0:
            return {
                "status": "skipped",
                "freshness": "skipped",
                "reason": "lsa_disabled",
                "dimensions": 0,
                "vectors": {},
            }
        if rows is None:
            rows = self.store.token_atom_index_rows(max_terms=max_terms)
        # Building the dense co-occurrence matrix can occupy the interpreter
        # for seconds on long documents. Move that work alongside the solver.
        inputs = dict(rows=rows, graph_version=graph_version,
                      dimensions=dimensions, max_terms=max_terms)
        if background and max_terms >= 96 and len(rows) >= 96:
            return _isolated_lsa(native=self.native_lsa, **inputs)
        return self._compute_lsa_vectors(**inputs)

    @staticmethod
    def _compute_lsa_vectors(
        *, rows: list[tuple[str, str]] | TokenDocuments, graph_version: int,
        dimensions: int, max_terms: int,
    ) -> dict[str, Any]:
        if not rows:
            return {
                "status": "skipped",
                "freshness": "empty",
                "reason": "no_token_index_rows",
                "dimensions": 0,
                "vectors": {},
            }
        # Each term contributes once per document. Keep document and term
        # order stable for floating-point accumulation without a reverse map
        # of every document ID for every term.
        if isinstance(rows, TokenDocuments):
            documents = [sorted(set(json.loads(doc))) for doc in rows.documents]
        else:
            grouped: dict[str, set[str]] = defaultdict(set)
            for atom_id, token in rows:
                grouped[atom_id].add(token)
            documents = [sorted(tokens) for tokens in grouped.values()]
            del grouped
        frequencies = Counter(chain.from_iterable(documents))
        terms = sorted(frequencies, key=lambda token: (-frequencies[token], token))
        terms = terms[: max(0, int(max_terms))]
        n_docs = len(documents)
        if len(terms) < 2 or n_docs < 2:
            return {
                "status": "skipped",
                "freshness": "insufficient_data",
                "reason": "insufficient_terms_or_documents",
                "term_count": len(terms),
                "document_count": n_docs,
                "dimensions": 0,
                "vectors": {},
            }
        term_index = {token: index for index, token in enumerate(terms)}
        n_terms = len(terms)
        idf = {
            token: math.log((1.0 + n_docs) / (1.0 + frequencies[token])) + 1.0
            for token in terms
        }
        matrix = [[0.0] * n_terms for _ in range(n_terms)]
        for tokens_in_doc in documents:
            indexed = [
                (term_index[token], idf[token])
                for token in tokens_in_doc
                if token in term_index
            ]
            for index, weight in indexed:
                matrix[index][index] += weight * weight
            for (left, left_weight), (right, right_weight) in combinations(indexed, 2):
                value = left_weight * right_weight
                matrix[left][right] += value
                matrix[right][left] += value
        components = _top_symmetric_components(
            matrix,
            count=min(max(0, int(dimensions)), n_terms),
            labels=terms,
        )
        if not components:
            return {
                "status": "skipped",
                "freshness": "insufficient_signal",
                "reason": "no_positive_components",
                "term_count": n_terms,
                "document_count": n_docs,
                "dimensions": 0,
                "vectors": {},
            }
        vectors: dict[str, list[float]] = {}
        for term_offset, token in enumerate(terms):
            coords = [
                component[1][term_offset] * math.sqrt(max(component[0], 0.0))
                for component in components
            ]
            norm = math.sqrt(sum(value * value for value in coords))
            if norm <= 0.0:
                continue
            vectors[token] = [round(value / norm, 8) for value in coords]
        return {
            "status": "rebuilt",
            "freshness": "fresh",
            "graph_version": graph_version,
            "term_count": n_terms,
            "document_count": n_docs,
            "dimensions": len(components),
            "max_terms": max_terms,
            "vectors": vectors,
            "component_eigenvalues": [
                round(component[0], 8) for component in components
            ],
        }


    def _indexed_retrieval_candidates(
        self,
        *,
        cue_tokens: set[str],
        attention_policy: Mapping[str, Any],
        eligible_atom_ids: set[str] | None = None,
        payload_filter: Mapping[str, Sequence[str]] | None = None,
        limit: int = 512,
        neighbor_edge_limit: int | None = None,
    ) -> list[str] | None:
        tokens = set(cue_tokens)
        tokens.update(str(token) for token in attention_policy.get("focus_terms", []) or [])
        normalized = sorted(
            token
            for token in {token.strip().lower() for token in tokens if token.strip()}
            if _content_token(token)
        )
        if not normalized or self.store.atom_text_index_count() == 0:
            return None
        direct = self.store.candidate_atom_ids_for_tokens(
            normalized,
            limit=limit,
            eligible_atom_ids=eligible_atom_ids,
            payload_filter=payload_filter,
        )
        if not direct:
            return []
        neighbors = self.store.neighbor_atom_ids(
            direct, edge_limit=neighbor_edge_limit
        )
        if eligible_atom_ids is not None:
            neighbors = [ref for ref in neighbors if ref in eligible_atom_ids]
        # A bounded second hop lets a directly relevant memory activate a
        # short associative chain without turning retrieval into a graph scan.
        second_hop = self.store.neighbor_atom_ids(
            neighbors, edge_limit=neighbor_edge_limit
        )
        if eligible_atom_ids is not None:
            second_hop = [ref for ref in second_hop if ref in eligible_atom_ids]
        # Preserve retrieval topology in the bounded pool: ranked direct hits
        # first, then their first-hop bindings, then the weaker second hop.
        return list(dict.fromkeys((*direct, *neighbors, *second_hop)))[
            : max(limit * 2, limit)
        ]


    def _invalidate_packet_cache(
        self, *, graph_version: int | None = None
    ) -> dict[str, Any]:
        with self.store.transaction() as conn:
            retired = self.store.retire_packet_cache(conn)
        return {
            "status": "invalidated",
            "retired": retired,
            "graph_version": (
                graph_version
                if graph_version is not None
                else self.store.graph_version()
            ),
        }
