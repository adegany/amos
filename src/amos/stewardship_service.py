"""StewardshipService implementation for the AMOS service facade."""

from heapq import nsmallest
from time import sleep
from typing import Any, Mapping, Sequence

from ._service_support import (
    HIGH_RISK_MAINTENANCE,
    maintenance_scope_visible,
    scope_visible,
)
from .maintenance import (
    GENERIC_GRAPH_PROCESSOR_ID,
    GENERIC_GRAPH_PROCESSOR_VERSION,
    SEMANTIC_RELATION_PROCESSOR_ID,
    SEMANTIC_RELATION_PROCESSOR_VERSION,
    EvidenceWindow,
    MaintenanceProcessor,
    MaintenanceWindowRequest,
    coerce_window_request,
    load_maintenance_processor,
    proposal_is_auto_committable,
    semantic_relation_proposals_from_facets,
)
from .schemas import digest, normalize_atom, normalize_relation, stable_id, utc_now


class StewardshipService:
    def __init__(
        self,
        store: Any,
        smp: Any,
        maintenance_processors: Any,
        mutations: Any,
        indexes: Any,
        graph: Any,
    ):
        self.store = store
        self.smp = smp
        self.maintenance_processors = maintenance_processors
        self.commit_atom = mutations.commit_atom
        self.delete_atom = mutations.delete_atom
        self._attach_search_index = indexes._attach_search_index
        self._atom_search_index = indexes._atom_search_index
        self._sync_smp_vector_model = indexes._sync_smp_vector_model
        self._archive_atom_projection = graph._archive_atom_projection
        self._structured_duplicate_key = graph._structured_duplicate_key
        self._structured_duplicate_quality = graph._structured_duplicate_quality
        self._intrinsic_edges_for_atom = graph._intrinsic_edges_for_atom
        self._contradiction_signature = graph._contradiction_signature
        self._atom_projection = graph._atom_projection
        self._edge = graph._edge

    def register_maintenance_processor(
        self, processor: MaintenanceProcessor
    ) -> dict[str, Any]:
        self.maintenance_processors.register(processor)
        return {
            "status": "registered",
            "processor": {
                "processor_id": processor.processor_id,
                "processor_version": processor.processor_version,
            },
            "processors": self.list_maintenance_processors()["processors"],
        }


    def load_maintenance_processor(self, import_path: str) -> dict[str, Any]:
        processor = load_maintenance_processor(import_path)
        return self.register_maintenance_processor(processor)


    def list_maintenance_processors(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "processors": self.maintenance_processors.list(),
        }


    def llm_reviewer_policy(self) -> dict[str, Any]:
        return {
            "enabled_by_default": False,
            "allowed_when_enabled": [
                "ambiguous_atomization",
                "scope_refinement_suggestions",
                "contradiction_analysis_suggestions",
                "natural_language_explanation_drafting",
            ],
            "forbidden": [
                "direct_canonical_mutation",
                "deletion_approval",
                "access_policy_change",
                "autonomous_preference_alteration",
            ],
            "output_envelope": [
                "processor_id",
                "processor_version",
                "input_refs",
                "output_type",
                "confidence",
                "reason_code",
                "evidence_refs",
                "recommended_action",
                "risk_level",
            ],
        }


    def request_maintenance(
        self,
        *,
        action: str,
        target_refs: Sequence[str] | None = None,
        risk: str = "low",
        approved_by: str | None = None,
        scope: Mapping[str, Any] | None = None,
        actor: str = "system",
    ) -> dict[str, Any]:
        if risk == "high" or action in HIGH_RISK_MAINTENANCE:
            if not approved_by:
                return {
                    "status": "review_required",
                    "action": action,
                    "target_refs": list(target_refs or []),
                    "risk": "high",
                    "reason": "high-risk maintenance requires explicit approval",
                    "mutated": False,
                }
        if action in {"cleanup", "steward", "deduplicate", "detect_contradictions"}:
            return self.run_steward(
                scope=scope or {}, actor=actor, approved_by=approved_by
            )
        if action == "delete":
            results = [
                self.delete_atom(ref, reason="approved maintenance", actor=actor)
                for ref in target_refs or []
            ]
            return {
                "status": "completed",
                "action": action,
                "approved_by": approved_by,
                "results": results,
            }
        return {
            "status": "preview",
            "action": action,
            "target_refs": list(target_refs or []),
            "risk": risk,
            "mutated": False,
        }


    def run_maintenance_distiller(
        self,
        *,
        scope: Mapping[str, Any] | None = None,
        actor: str = "svc:memory_policy",
        domain: str = "generic",
        processor_ids: Sequence[str] | None = None,
        max_atoms: int = 128,
        max_events: int = 64,
        max_retrieval_outcomes: int = 64,
        auto_commit_low_risk: bool = True,
        reviewer: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        scope = dict(scope or {})
        processor_ids = list(processor_ids or [])
        known_processor_ids = {
            item["processor_id"] for item in self.maintenance_processors.list()
        }
        missing_processors = sorted(set(processor_ids) - known_processor_ids)
        resolved_processors = self.maintenance_processors.resolve(
            processor_ids=processor_ids
        )
        processors = []
        proposals: list[dict[str, Any]] = []
        relation_proposals: list[dict[str, Any]] = []
        processor_windows: dict[str, dict[str, Any]] = {}
        built_windows: list[EvidenceWindow] = []
        for processor in resolved_processors:
            request = self._maintenance_processor_window_request(
                processor, scope=scope, domain=domain
            )
            processor_window = self._maintenance_evidence_window(
                scope=scope,
                domain=domain,
                max_atoms=max_atoms,
                max_events=max_events,
                max_retrieval_outcomes=max_retrieval_outcomes,
                request=request,
            )
            built_windows.append(processor_window)
            processor_windows[processor.processor_id] = {
                "request": request.to_dict(),
                **processor_window.to_dict(),
            }
            if not processor.supports(processor_window):
                continue
            processors.append(processor)
            proposals.extend(
                proposal.to_dict() for proposal in processor.propose(processor_window)
            )
            extract_facets = getattr(processor, "extract_facets", None)
            if callable(extract_facets):
                semantic_facets = extract_facets(processor_window)
                if semantic_facets:
                    generated = [
                        proposal.to_dict()
                        for proposal in semantic_relation_proposals_from_facets(
                            semantic_facets,
                            existing_edges=processor_window.edges,
                        )
                    ]
                    relation_proposals.extend(generated)
                    proposals.extend(generated)
        window = built_windows[0] if built_windows else self._maintenance_evidence_window(
            scope=scope,
            domain=domain,
            max_atoms=max_atoms,
            max_events=max_events,
            max_retrieval_outcomes=max_retrieval_outcomes,
            request=MaintenanceWindowRequest(),
        )
        proposals.sort(
            key=lambda proposal: (
                proposal["risk_level"] != "low",
                proposal["processor_id"],
                proposal["proposal_id"],
            )
        )
        processor_records = [
            {
                "processor_id": processor.processor_id,
                "processor_version": processor.processor_version,
            }
            for processor in processors
        ]
        if relation_proposals:
            processor_records.append(
                {
                    "processor_id": SEMANTIC_RELATION_PROCESSOR_ID,
                    "processor_version": SEMANTIC_RELATION_PROCESSOR_VERSION,
                }
            )
        if any(
            proposal.get("processor_id") == GENERIC_GRAPH_PROCESSOR_ID
            for proposal in proposals
        ):
            processor_records.append(
                {
                    "processor_id": GENERIC_GRAPH_PROCESSOR_ID,
                    "processor_version": GENERIC_GRAPH_PROCESSOR_VERSION,
                }
            )
        reviewer_status = self._maintenance_reviewer_status(reviewer)
        if not proposals and not missing_processors:
            return {
                "status": "skipped",
                "reason": "no_proposals",
                "scope": scope,
                "domain": domain,
                "window": window.to_dict(),
                "processor_windows": processor_windows,
                "processors": processor_records,
                "missing_processors": missing_processors,
                "proposals": [],
                "committed": [],
                "deferred": [],
                "reviewer": reviewer_status,
                "event": None,
                "graph_version": self.store.graph_version(),
            }

        committed: list[dict[str, Any]] = []
        deferred: list[dict[str, Any]] = []
        for proposal in proposals:
            if auto_commit_low_risk and proposal_is_auto_committable(proposal):
                committed.append(
                    self._commit_maintenance_proposal(proposal, actor=actor)
                )
            else:
                deferred.append(
                    {
                        "proposal_id": proposal["proposal_id"],
                        "action": proposal["action"],
                        "risk_level": proposal["risk_level"],
                        "reason": "auto_commit_disabled"
                        if not auto_commit_low_risk
                        else "requires_review_or_unsupported_action",
                        "source_refs": proposal["source_refs"],
                        "proposal_digest": self._maintenance_proposal_fingerprint(
                            proposal
                        ),
                    }
                )

        committed_count = len(
            [item for item in committed if item.get("status") == "committed"]
        )
        already_committed_count = len(
            [item for item in committed if item.get("status") == "already_committed"]
        )
        blocked_fingerprint = self._maintenance_distiller_blocked_fingerprint(
            scope=scope,
            domain=domain,
            processor_ids=processor_ids,
            missing_processors=missing_processors,
            committed=committed,
            deferred=deferred,
            reviewer_status=reviewer_status,
            auto_commit_low_risk=auto_commit_low_risk,
        )
        if proposals and committed_count == 0 and not deferred:
            return {
                "status": "skipped",
                "reason": "all_proposals_already_committed",
                "scope": scope,
                "domain": domain,
                "window": window.to_dict(),
                "processor_windows": processor_windows,
                "processors": processor_records,
                "missing_processors": missing_processors,
                "proposals": proposals,
                "committed": committed,
                "deferred": deferred,
                "reviewer": reviewer_status,
                "event": None,
                "graph_version": self.store.graph_version(),
            }
        if (
            proposals
            and committed_count == 0
            and deferred
            and self.store.get_meta(
                self._maintenance_distiller_blocked_state_key(
                    scope=scope, domain=domain, processor_ids=processor_ids
                )
            )
            == blocked_fingerprint
        ):
            return {
                "status": "skipped",
                "reason": "deferred_proposals_unchanged",
                "scope": scope,
                "domain": domain,
                "window": window.to_dict(),
                "processor_windows": processor_windows,
                "processors": processor_records,
                "missing_processors": missing_processors,
                "proposals": proposals,
                "committed": committed,
                "deferred": deferred,
                "reviewer": reviewer_status,
                "deferred_fingerprint": blocked_fingerprint,
                "event": None,
                "graph_version": self.store.graph_version(),
            }

        target_refs = [
            ref
            for proposal in proposals
            for ref in proposal.get("source_refs", []) + proposal.get("target_refs", [])
        ]
        target_refs.extend(
            committed_item["atom"]["id"]
            for committed_item in committed
            if committed_item.get("atom")
        )
        target_refs.extend(
            ref
            for committed_item in committed
            if committed_item.get("edge")
            for ref in (
                committed_item["edge"].get("source_ref"),
                committed_item["edge"].get("target_ref"),
            )
            if ref
        )
        proposal_processor = {
            str(proposal.get("proposal_id")): str(proposal.get("processor_id"))
            for proposal in proposals
        }
        processor_results: dict[str, dict[str, int]] = {}
        for proposal in proposals:
            processor_id = str(proposal.get("processor_id") or "unknown")
            counters = processor_results.setdefault(
                processor_id,
                {"proposed": 0, "committed": 0, "already_committed": 0, "deferred": 0, "skipped": 0},
            )
            counters["proposed"] += 1
        for item in committed:
            processor_id = proposal_processor.get(str(item.get("proposal_id")), "unknown")
            counters = processor_results.setdefault(
                processor_id,
                {"proposed": 0, "committed": 0, "already_committed": 0, "deferred": 0, "skipped": 0},
            )
            status = str(item.get("status") or "skipped")
            counters[status if status in counters else "skipped"] += 1
        for item in deferred:
            processor_id = proposal_processor.get(str(item.get("proposal_id")), "unknown")
            counters = processor_results.setdefault(
                processor_id,
                {"proposed": 0, "committed": 0, "already_committed": 0, "deferred": 0, "skipped": 0},
            )
            counters["deferred"] += 1
        event_payload = {
            "operation": "run_maintenance_distiller",
            "scope": scope,
            "domain": domain,
            "window": window.to_dict(),
            "processor_windows": processor_windows,
            "processors": processor_records,
            "missing_processors": missing_processors,
            "proposal_count": len(proposals),
            "committed_count": committed_count,
            "already_committed_count": already_committed_count,
            "deferred_count": len(deferred),
            "processor_results": processor_results,
            "auto_commit_low_risk": auto_commit_low_risk,
            "reviewer": reviewer_status,
            "deferred_fingerprint": blocked_fingerprint if deferred else None,
            "deferred_proposal_ids": [
                item["proposal_id"] for item in deferred if item.get("proposal_id")
            ],
        }
        with self.store.transaction() as conn:
            event = self.store.append_event(
                conn,
                event_type="maintenance_distillation_run",
                actor=actor,
                payload=event_payload,
                target_refs=sorted(set(target_refs)),
                authorization_context={
                    "auto_commit_low_risk": auto_commit_low_risk,
                    "reviewer_authority": event_payload["reviewer"]["authority"],
                },
            )
            if deferred:
                self.store._set_meta(
                    conn,
                    self._maintenance_distiller_blocked_state_key(
                        scope=scope, domain=domain, processor_ids=processor_ids
                    ),
                    blocked_fingerprint,
                )
        return {
            "status": "completed",
            "scope": scope,
            "domain": domain,
            "window": window.to_dict(),
            "processor_windows": processor_windows,
            "processors": event_payload["processors"],
            "missing_processors": missing_processors,
            "proposals": proposals,
            "committed": committed,
            "deferred": deferred,
            "reviewer": event_payload["reviewer"],
            "deferred_fingerprint": event_payload["deferred_fingerprint"],
            "event": event,
            "graph_version": self.store.graph_version(),
        }


    def run_smp_analysis(
        self,
        *,
        scope: Mapping[str, Any] | None = None,
        target_refs: Sequence[str] | None = None,
        max_atoms: int | None = None,
    ) -> dict[str, Any]:
        scope = dict(scope or {})
        self._sync_smp_vector_model()
        if self.store.workset and max_atoms is not None and not target_refs:
            atoms, total_atom_count = self.store.workset.smp(scope, max(1, int(max_atoms or 1)))
        else:
            atoms = [
                atom
                for atom in self.store.list_atoms_filtered()
                if not atom.get("deleted") and scope_visible(atom["scope"], scope)
            ]
            if target_refs:
                allowed = set(target_refs)
                atoms = [atom for atom in atoms if atom["id"] in allowed]
            total_atom_count = len(atoms)
            if max_atoms is not None:
                atoms.sort(
                    key=lambda atom: (
                        str(
                            atom.get("observed_at")
                            or atom.get("updated_at")
                            or atom.get("created_at")
                            or ""
                        ),
                        str(atom.get("id") or ""),
                    ),
                    reverse=True,
                )
                atoms = atoms[: max(1, int(max_atoms or 1))]
        shape_reports = [self.smp.validate_shape(atom) for atom in atoms]
        clusters = self.smp.cluster(atoms)
        conflicts = self.smp.detect_conflicts(atoms)
        health = [self.smp.propose_health(atom) for atom in atoms]

        def scoring_atoms():
            if not self.store.workset:
                yield from atoms
                return
            # Give foreground threads returning from SQLite a chance to run
            # during the worker's CPU-bound encoding and link comparisons.
            for n, atom in enumerate(atoms, 1):
                yield atom
                if n % 4 == 0:
                    sleep(0)

        tokens = {}
        vectors = {a["id"]: self.smp.encode(a) for a in scoring_atoms()} if len(atoms) > 1 else {}
        links = []
        for index, atom in enumerate(scoring_atoms()):
            links.extend(
                self.smp.propose_links(
                    atom,
                    self._smp_link_candidates(atom, atoms[index + 1 :], tokens),
                    vectors=vectors,
                )
            )
        outputs = shape_reports + clusters + conflicts + health + links
        return {
            "status": "completed",
            "processor_id": self.smp.processor_id,
            "processor_version": self.smp.processor_version,
            "graph_version": self.store.graph_version(),
            "scope": scope,
            "atom_count": total_atom_count,
            "analyzed_atom_count": len(atoms),
            "omitted_atom_count": max(0, total_atom_count - len(atoms)),
            "outputs": outputs,
            "review_required": [
                output
                for output in outputs
                if output["risk_level"] == "high"
                or output["recommended_action"].get("type") in HIGH_RISK_MAINTENANCE
            ],
        }


    def _smp_link_candidates(
        self,
        atom: Mapping[str, Any],
        candidates: Sequence[Mapping[str, Any]],
        tokens: dict[str, set[str]],
        *,
        limit: int = 24,
    ) -> list[Mapping[str, Any]]:
        if len(candidates) <= limit:
            return list(candidates)

        def terms(record):
            key = record["id"]
            if key not in tokens:
                # Lexical overlap only needs tokens from the current search
                # schema. The published model changes the vector alone.
                tokens[key] = set(self._atom_search_index(record, allow_stale=True)["tokens"])
            return tokens[key]

        atom_tokens = terms(atom)
        scored = []
        for candidate in candidates:
            overlap = len(atom_tokens.intersection(terms(candidate)))
            same_type = 1 if candidate.get("type") == atom.get("type") else 0
            if overlap <= 0 and not same_type:
                continue
            scored.append((same_type, overlap, str(candidate.get("updated_at") or ""), candidate))
        scored.sort(key=lambda item: (item[0], item[1], item[2]), reverse=True)
        return [item[3] for item in scored[:limit]]


    def run_steward(
        self,
        *,
        scope: Mapping[str, Any] | None = None,
        actor: str = "system",
        approved_by: str | None = None,
        max_atoms: int | None = None,
        max_edge_mutations: int | None = None,
        start_after: str | None = None,
    ) -> dict[str, Any]:
        scope = dict(scope or {})
        actions: list[dict[str, Any]] = []
        projected_atoms: list[dict[str, Any]] = []
        projected_edges: list[dict[str, Any]] = []
        atom_limit = None if max_atoms is None else max(1, int(max_atoms or 1))
        edge_limit = (
            None
            if max_edge_mutations is None
            else max(1, int(max_edge_mutations or 1))
        )
        cursor = str(start_after or "")

        # Plan every read-heavy phase on a pinned WAL snapshot. The previous
        # implementation moved only SMP clustering out of the write
        # transaction, while full edge scans, endpoint resolution, intrinsic
        # projection, and duplicate analysis still monopolized SQLite's one
        # writer. Exact reads then blocked while publishing packet receipts.
        with self.store.read_snapshot():
            planning_revision = self.store.memory_revision()
            workset = self.store.workset if atom_limit is not None and not approved_by else None
            if workset:
                atoms = workset.steward(scope, cursor, atom_limit)
            else:
                visible_atoms = self.store.list_atoms_filtered()
                atoms_by_ref = {
                    str(atom["id"]): atom
                    for atom in visible_atoms
                    if str(atom.get("id") or "")
                }
                atoms = [
                    atom
                    for atom in visible_atoms
                    if not atom.get("deleted")
                    and atom.get("lifecycle_state") == "active"
                    and maintenance_scope_visible(atom["scope"], scope)
                ]
                atoms.sort(key=lambda atom: str(atom.get("id") or ""))
            ordered_atoms = atoms
            wrapped = False
            if atom_limit is not None and atoms:
                split_at = 0
                if cursor:
                    split_at = next(
                        (
                            index
                            for index, atom in enumerate(atoms)
                            if str(atom.get("id") or "") > cursor
                        ),
                        len(atoms),
                    )
                    wrapped = split_at == len(atoms)
                ordered_atoms = atoms[split_at:] + atoms[:split_at]
            selected_atoms = (
                ordered_atoms
                if atom_limit is None
                else ordered_atoms[:atom_limit]
            )
            selected_atom_ids = {
                str(atom["id"]) for atom in selected_atoms
            }
            next_cursor = (
                str(selected_atoms[-1]["id"])
                if atom_limit is not None
                and len(atoms) > len(selected_atoms)
                and selected_atoms
                else None
            )

            smp_outputs = self.smp.cluster(
                selected_atoms
            ) + self.smp.detect_conflicts(selected_atoms)
            live_attachment_relations = {
                "rel:attributed_to",
                "rel:has_capability",
                "rel:has_limitation",
                "rel:made_commitment",
            }
            if workset:
                invalid_attachment_candidates, proposed_endpoint_candidates, edge_count = (
                    workset.steward_edges(live_attachment_relations)
                )
                edges = []
            else:
                edges = self.store.list_edges()
                edge_count = len(edges)
                invalid_attachment_candidates: list[str] = []
                proposed_endpoint_candidates: list[str] = []
                for edge in edges:
                    edge_id = str(edge.get("edge_id") or "")
                    endpoints = (
                        atoms_by_ref.get(str(edge.get("source_ref") or "")),
                        atoms_by_ref.get(str(edge.get("target_ref") or "")),
                    )
                    if edge.get("relation") in live_attachment_relations and any(
                        endpoint is None
                        or endpoint.get("deleted")
                        or endpoint.get("lifecycle_state") != "active"
                        for endpoint in endpoints
                    ):
                        invalid_attachment_candidates.append(edge_id)
                        continue
                    if edge.get("lifecycle_state") == "active" and any(
                        endpoint is not None
                        and not endpoint.get("deleted")
                        and endpoint.get("lifecycle_state") == "proposed"
                        for endpoint in endpoints
                    ):
                        proposed_endpoint_candidates.append(edge_id)

            invalid_attachment_candidates.sort()
            proposed_endpoint_candidates.sort()
            if edge_limit is None:
                invalid_attachment_edge_ids = invalid_attachment_candidates
                proposed_endpoint_edge_ids = proposed_endpoint_candidates
            else:
                invalid_attachment_edge_ids = invalid_attachment_candidates[
                    :edge_limit
                ]
                remaining_edge_budget = max(
                    0, edge_limit - len(invalid_attachment_edge_ids)
                )
                proposed_endpoint_edge_ids = proposed_endpoint_candidates[
                    :remaining_edge_budget
                ]
            planned_deleted_edge_ids = {
                *invalid_attachment_edge_ids,
                *proposed_endpoint_edge_ids,
            }

            existing_edges = {
                str(edge["edge_id"]): edge
                for edge in edges
                if str(edge.get("edge_id") or "")
                not in planned_deleted_edge_ids
            }
            intrinsic_edge_plans: list[tuple[str, dict[str, Any]]] = []
            for atom in selected_atoms:
                for edge in self._intrinsic_edges_for_atom(atom):
                    key = str(edge["edge_id"])
                    existing_edge = existing_edges.get(key)
                    if workset and existing_edge is None and key not in planned_deleted_edge_ids:
                        existing_edge = self.store.get_edge(key)
                        if existing_edge is not None and existing_edge.get("deleted"):
                            existing_edge = None
                    if existing_edge is not None:
                        evidence_refs = sorted(
                            {
                                *(
                                    str(ref)
                                    for ref in existing_edge.get(
                                        "evidence_refs", []
                                    )
                                    if str(ref)
                                ),
                                *(
                                    str(ref)
                                    for ref in edge.get("evidence_refs", [])
                                    if str(ref)
                                ),
                            }
                        )
                        existing_score = float(
                            (existing_edge.get("confidence") or {}).get(
                                "score", 0.0
                            )
                        )
                        projected_score = float(
                            (edge.get("confidence") or {}).get("score", 0.0)
                        )
                        score = max(existing_score, projected_score)
                        confidence = {
                            "level": (
                                "high"
                                if score >= 0.85
                                else "medium-high"
                                if score >= 0.65
                                else "medium"
                            ),
                            "score": score,
                        }
                        if (
                            not existing_edge.get("deleted")
                            and existing_edge.get("lifecycle_state") == "active"
                            and existing_edge.get("health_status") == "healthy"
                            and existing_edge.get("evidence_refs") == evidence_refs
                            and existing_edge.get("confidence") == confidence
                        ):
                            continue
                        edge = {
                            **edge,
                            "evidence_refs": evidence_refs,
                            "confidence": confidence,
                            "created_at": existing_edge["created_at"],
                            "updated_at": utc_now(),
                            "version": int(existing_edge.get("version", 1)) + 1,
                        }
                        intrinsic_edge_plans.append(("upsert", edge))
                    else:
                        intrinsic_edge_plans.append(("insert", edge))
                    existing_edges[str(edge["edge_id"])] = edge

            exact_seen: dict[str, dict[str, Any]] = {}
            exact_duplicates: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
            for atom in sorted(
                atoms,
                key=lambda row: (
                    str(row.get("created_at") or ""),
                    str(row.get("id") or ""),
                ),
            ):
                key = digest(
                    {
                        "type": atom["type"],
                        "payload": atom["payload"],
                        "scope": atom["scope"],
                    }
                )
                existing = exact_seen.get(key)
                if existing is None:
                    exact_seen[key] = atom
                else:
                    exact_duplicates[str(atom["id"])] = (atom, existing)
            exact_duplicate_plans = [
                exact_duplicates[atom_id]
                for atom_id in sorted(
                    selected_atom_ids.intersection(exact_duplicates)
                )
            ]

            structured_groups: dict[
                tuple[Any, ...], list[dict[str, Any]]
            ] = {}
            for atom in atoms:
                if str(atom["id"]) in exact_duplicates:
                    continue
                key = self._structured_duplicate_key(atom)
                if key is not None:
                    structured_groups.setdefault(key, []).append(atom)
            structured_duplicate_plans: list[
                tuple[tuple[Any, ...], dict[str, Any], dict[str, Any]]
            ] = []
            for key, group in structured_groups.items():
                if len(group) < 2:
                    continue
                kept = max(
                    group,
                    key=lambda atom: (
                        self._structured_duplicate_quality(atom),
                        str(atom.get("updated_at") or ""),
                        str(atom.get("id") or ""),
                    ),
                )
                for atom in group:
                    if (
                        atom["id"] != kept["id"]
                        and str(atom["id"]) in selected_atom_ids
                    ):
                        structured_duplicate_plans.append((key, atom, kept))

            duplicate_ids = set(exact_duplicates)
            duplicate_ids.update(
                str(atom["id"])
                for _key, atom, _kept in structured_duplicate_plans
            )
            contradiction_groups: dict[
                tuple[Any, ...], dict[str, dict[str, Any]]
            ] = {}
            for atom in atoms:
                if str(atom["id"]) in duplicate_ids:
                    continue
                signature = self._contradiction_signature(atom)
                if signature is None:
                    continue
                key, value = signature
                contradiction_groups.setdefault(key, {})[value] = atom
            contradiction_plans = [
                list(values.values())
                for values in contradiction_groups.values()
                if len(values) >= 2
                and any(
                    str(atom["id"]) in selected_atom_ids
                    for atom in values.values()
                )
            ]

            window = {
                "cursor": cursor or None,
                "next_cursor": next_cursor,
                "wrapped": wrapped,
                "total_atom_count": len(atoms),
                "selected_atom_count": len(selected_atoms),
                "max_atoms": atom_limit,
                "total_edge_count": edge_count,
                "candidate_edge_mutation_count": len(
                    {
                        *invalid_attachment_candidates,
                        *proposed_endpoint_candidates,
                    }
                ),
                "selected_edge_mutation_count": len(
                    planned_deleted_edge_ids
                ),
                "max_edge_mutations": edge_limit,
            }

        with self.store.transaction() as conn:
            current_revision = self.store.memory_revision()
            if current_revision != planning_revision:
                return {
                    "status": "stale",
                    "reason": "canonical_revision_advanced_during_steward_planning",
                    "actions": [],
                    "event": None,
                    "planned_revision": planning_revision,
                    "current_revision": current_revision,
                    "graph_version": int(current_revision["graph_version"]),
                    "window": window,
                }
            invalid_attachment_edges = self.store.mark_edges_deleted(
                conn, invalid_attachment_edge_ids
            )
            if invalid_attachment_edges:
                projected_edges.extend(invalid_attachment_edges)
                actions.append(
                    {
                        "action": "prune_inactive_attachment_edges",
                        "edge_count": len(invalid_attachment_edges),
                        "relations": sorted(
                            {
                                str(edge.get("relation") or "")
                                for edge in invalid_attachment_edges
                            }
                        ),
                    }
                )
            proposed_endpoint_edges = self.store.mark_edges_deleted(
                conn, proposed_endpoint_edge_ids
            )
            if proposed_endpoint_edges:
                projected_edges.extend(proposed_endpoint_edges)
                actions.append(
                    {
                        "action": "isolate_proposed_endpoint_edges",
                        "edge_count": len(proposed_endpoint_edges),
                        "policy": "proposed_atoms_do_not_participate_in_active_graph",
                    }
                )
            intrinsic_edge_count = 0
            refreshed_intrinsic_edge_count = 0
            for operation, edge in intrinsic_edge_plans:
                if operation == "upsert":
                    self.store.upsert_edge(conn, edge)
                    refreshed_intrinsic_edge_count += 1
                else:
                    self.store.insert_edge(conn, edge)
                    intrinsic_edge_count += 1
                projected_edges.append(edge)
            if intrinsic_edge_count:
                actions.append(
                    {
                        "action": "project_intrinsic_edges",
                        "edge_count": intrinsic_edge_count,
                        "policy": "deterministic_structured_atom_refs",
                    }
                )
            if refreshed_intrinsic_edge_count:
                actions.append(
                    {
                        "action": "refresh_intrinsic_edges",
                        "edge_count": refreshed_intrinsic_edge_count,
                        "policy": "merge_structured_edge_provenance",
                    }
                )
            for atom, existing in exact_duplicate_plans:
                duplicate, deleted_edges = self._archive_atom_projection(
                    conn,
                    atom,
                    reason="exact_duplicate",
                    superseded_by=existing["id"],
                    actor=actor,
                )
                projected_atoms.append(duplicate)
                projected_edges.extend(deleted_edges)
                actions.append(
                    {
                        "action": "deduplicate",
                        "kept": existing["id"],
                        "archived": duplicate["id"],
                        "smp_outputs": [
                            output
                            for output in smp_outputs
                            if output["reason_code"] == "near_duplicate"
                            and atom["id"] in output["input_refs"]
                        ],
                    }
                )
            for key, atom, kept in structured_duplicate_plans:
                duplicate, deleted_edges = self._archive_atom_projection(
                    conn,
                    atom,
                    reason=f"structured_duplicate:{key[0]}",
                    superseded_by=kept["id"],
                    actor=actor,
                )
                projected_atoms.append(duplicate)
                projected_edges.extend(deleted_edges)
                actions.append(
                    {
                        "action": "archive_structured_duplicate",
                        "kind": key[0],
                        "kept": kept["id"],
                        "archived": duplicate["id"],
                        "deleted_edge_count": len(deleted_edges),
                    }
                )

            for group_atoms in contradiction_plans:
                if approved_by:
                    for atom in group_atoms:
                        changed = dict(atom)
                        changed["health_status"] = "contradicted"
                        changed["version"] = int(changed["version"]) + 1
                        changed["updated_at"] = utc_now()
                        changed = normalize_atom(
                            self._attach_search_index(changed), require_id=True
                        )
                        self.store.replace_atom(conn, changed)
                        projected_atoms.append(changed)
                    for source in group_atoms:
                        for target in group_atoms:
                            if source["id"] >= target["id"]:
                                continue
                            edge = self._edge(
                                source["id"], target["id"], "rel:contradicts", scope
                            )
                            self.store.insert_edge(conn, edge)
                            projected_edges.append(edge)
                actions.append(
                    {
                        "action": "mark_contradiction"
                        if approved_by
                        else "propose_contradiction_review",
                        "atom_refs": [atom["id"] for atom in group_atoms],
                        "review_required": approved_by is None,
                        "approved_by": approved_by,
                        "smp_outputs": [
                            output
                            for output in smp_outputs
                            if output["reason_code"] == "contradiction_candidate"
                            and any(ref in output["input_refs"] for ref in [atom["id"] for atom in group_atoms])
                        ],
                    }
                )

            event = self.store.append_event(
                conn,
                event_type="steward_run",
                actor=actor,
                payload={
                    "operation": "run_steward",
                    "scope": scope,
                    "actions": actions,
                    "projected_atoms": projected_atoms,
                    "projected_edges": projected_edges,
                    "window": window,
                },
                target_refs=[
                    ref
                    for action in actions
                    for ref in action.get("atom_refs", [])
                    + [action.get("kept"), action.get("archived")]
                    if ref
                ],
                authorization_context={"approved_by": approved_by}
                if approved_by
                else {},
            )
            self.store.retire_packet_cache(conn)
        return {
            "status": "completed",
            "actions": actions,
            "event": event,
            "graph_version": self.store.graph_version(),
            "window": window,
        }


    def _maintenance_processor_window_request(
        self,
        processor: MaintenanceProcessor,
        *,
        scope: Mapping[str, Any],
        domain: str,
    ) -> MaintenanceWindowRequest:
        request_factory = getattr(processor, "window_request", None)
        if not callable(request_factory):
            return MaintenanceWindowRequest()
        try:
            raw_request = request_factory(scope=dict(scope), domain=str(domain))
        except TypeError:
            raw_request = request_factory()
        return coerce_window_request(raw_request)


    def _maintenance_evidence_window(
        self,
        *,
        scope: Mapping[str, Any],
        domain: str,
        max_atoms: int,
        max_events: int,
        max_retrieval_outcomes: int,
        request: MaintenanceWindowRequest | None = None,
    ) -> EvidenceWindow:
        # Maintenance scopes are hierarchical: a broad tenant/component pass
        # must see atoms in narrower run, asset, and agent scopes. Filter before
        # applying the window bound so unrelated hot atoms cannot crowd the
        # requested scope out of the evidence window.
        # Direct service callers retain the complete lifecycle view. Scheduled
        # processor execution always supplies an explicit bounded request.
        request = request or MaintenanceWindowRequest(lifecycle_states=())
        lifecycle_states = set(request.lifecycle_states)
        caller_limit = max(1, int(max_atoms or 1))
        effective_limit = (
            min(caller_limit, request.max_atoms)
            if request.max_atoms is not None
            else caller_limit
        )
        if self.store.workset and not scope and not request.graph_metadata_profiles:
            with self.store.read_snapshot():
                atoms, edges, visible_count, lifecycle_counts, type_counts = self.store.workset.window(
                    request, effective_limit
                )
            atom_refs = {atom["id"] for atom in atoms}
            candidate_count = sum(type_counts.values())
        else:
            visible_atoms = [
                atom
                for atom in self.store.list_atoms_filtered(prioritize_hot=True)
                if not atom.get("deleted")
                and maintenance_scope_visible(atom["scope"], scope)
                and (
                    not lifecycle_states
                    or str(atom.get("lifecycle_state") or "") in lifecycle_states
                )
            ]
            atom_types = set(request.atom_types)
            graph_profiles = set(request.graph_metadata_profiles)
            candidates = [
                atom
                for atom in visible_atoms
                if (not atom_types or str(atom.get("type") or "") in atom_types)
                and (
                    not graph_profiles
                    or self._maintenance_atom_profile(atom) in graph_profiles
                )
            ]
            atoms = candidates[:effective_limit]
            if request.include_graph_neighbors and len(atoms) < effective_limit:
                selected_refs = {str(atom["id"]) for atom in atoms}
                all_edges = self.store.list_edges()
                neighbor_refs = {
                    str(endpoint)
                    for edge in all_edges
                    for endpoint in (edge.get("source_ref"), edge.get("target_ref"))
                    if (
                        edge.get("source_ref") in selected_refs
                        or edge.get("target_ref") in selected_refs
                    )
                }
                for atom in visible_atoms:
                    atom_ref = str(atom.get("id") or "")
                    if atom_ref in neighbor_refs and atom_ref not in selected_refs:
                        atoms.append(atom)
                        selected_refs.add(atom_ref)
                        if len(atoms) >= effective_limit:
                            break
            atom_refs = {atom["id"] for atom in atoms}
            edges = [
                edge
                for edge in self.store.list_edges()
                if edge["source_ref"] in atom_refs or edge["target_ref"] in atom_refs
            ]
            visible_count = len(visible_atoms)
            candidate_count = len(candidates)
            lifecycle_counts: dict[str, int] = {}
            type_counts: dict[str, int] = {}
            for atom in candidates:
                lifecycle = str(atom.get("lifecycle_state") or "unknown")
                atom_type = str(atom.get("type") or "unknown")
                lifecycle_counts[lifecycle] = lifecycle_counts.get(lifecycle, 0) + 1
                type_counts[atom_type] = type_counts.get(atom_type, 0) + 1
        referenced_evidence = {
            str(ref)
            for item in [*atoms, *edges]
            for ref in item.get("evidence_refs", [])
            if str(ref)
        }
        evidence_limit = (
            request.max_evidence
            if request.max_evidence is not None
            else max(64, effective_limit * 4)
        )
        evidence, visible_evidence_count = self._select_maintenance_evidence(
            scope=scope, referenced_evidence=referenced_evidence,
            limit=evidence_limit if request.include_evidence else 0,
        )
        event_limit = max(0, int(max_events or 0))
        events = (
            self.store.list_events(limit=event_limit)
            if request.include_events and event_limit
            else []
        )
        list_outcomes = getattr(self.store, "list_retrieval_outcomes", None)
        retrieval_outcomes = (
            list_outcomes(limit=max(0, int(max_retrieval_outcomes or 0)))
            if request.include_retrieval_outcomes and list_outcomes
            else []
        )
        selected_evidence_refs = {
            str(record.get("evidence_id") or "") for record in evidence
        }
        internal_edges = sum(
            1
            for edge in edges
            if edge.get("source_ref") in atom_refs and edge.get("target_ref") in atom_refs
        )
        coverage = {
            "visible_atom_count": visible_count,
            "candidate_atom_count": candidate_count,
            "selected_atom_count": len(atoms),
            "truncated_atom_count": max(0, candidate_count - len(atoms)),
            "candidate_by_lifecycle": dict(sorted(lifecycle_counts.items())),
            "candidate_by_type": dict(sorted(type_counts.items())),
            "internal_edge_count": internal_edges,
            "boundary_edge_count": max(0, len(edges) - internal_edges),
            "visible_evidence_count": visible_evidence_count,
            "referenced_evidence_count": len(referenced_evidence),
            "selected_evidence_count": len(evidence),
            "missing_referenced_evidence": sorted(
                referenced_evidence - selected_evidence_refs
            )[:64],
        }
        return EvidenceWindow(
            atoms=tuple(atoms),
            edges=tuple(edges),
            evidence=tuple(evidence),
            retrieval_outcomes=tuple(retrieval_outcomes),
            events=tuple(events),
            scope=scope,
            domain=str(domain or "generic"),
            graph_version=self.store.graph_version(),
            coverage=coverage,
        )

    def _select_maintenance_evidence(
        self, *, scope: Mapping[str, Any], referenced_evidence: set[str], limit: int,
    ) -> tuple[list[dict[str, Any]], int]:
        visible_count = 0

        if self.store.workset and not scope:
            return self.store.workset.evidence(referenced_evidence, limit)

        def visible_metadata():
            nonlocal visible_count
            for record in self.store.iter_evidence_metadata():
                if maintenance_scope_visible(record["scope"], scope):
                    visible_count += 1
                    yield record

        with self.store.read_snapshot():
            if limit <= 0:
                return [], sum(1 for _ in visible_metadata())
            selected = nsmallest(limit, visible_metadata(), key=lambda record: (
                str(record["evidence_id"]) not in referenced_evidence,
                str(record["captured_at"]),
            ))
            evidence = []
            for record in selected:
                evidence_record = self.store.get_evidence(record["evidence_id"])
                if evidence_record is not None:
                    evidence.append(evidence_record)
            return evidence, visible_count


    def _maintenance_atom_profile(self, atom: Mapping[str, Any]) -> str:
        payload = atom.get("payload")
        payload = payload if isinstance(payload, Mapping) else {}
        hints = payload.get("maintenance_hints")
        hints = hints if isinstance(hints, Mapping) else {}
        return str(
            hints.get("profile")
            or payload.get("memory_review_profile")
            or payload.get("graph_metadata_profile")
            or ""
        )


    def _commit_maintenance_proposal(
        self, proposal: Mapping[str, Any], *, actor: str
    ) -> dict[str, Any]:
        if proposal.get("action") == "add_edge":
            return self._commit_maintenance_edge_proposal(proposal, actor=actor)
        atom_payload = proposal.get("payload", {}).get("atom")
        if not isinstance(atom_payload, Mapping):
            return {
                "status": "skipped",
                "reason": "proposal_has_no_atom_payload",
                "proposal_id": proposal["proposal_id"],
                "source_refs": list(proposal.get("source_refs", [])),
            }
        source_atoms = [
            self.store.get_atom(str(ref))
            for ref in proposal.get("source_refs", [])
            if self.store.get_atom(str(ref)) is not None
        ]
        if any(
            source.get("lifecycle_state") != "active"
            or source.get("health_status") == "contradicted"
            or any(
                str(
                    ((source.get("payload") or {}).get(field) or {}).get("status")
                    or ""
                )
                in {"candidate", "contested", "none", "rejected", "withheld"}
                for field in (
                    "epistemic_standing",
                    "normative_standing",
                    "operational_authority",
                )
            )
            or str(
                ((source.get("payload") or {}).get("constitutional_standing") or {}).get("status")
                or ""
            ) in {"candidate", "contested", "rejected"}
            for source in source_atoms
        ):
            return {
                "status": "skipped",
                "reason": "tainted_sources_cannot_produce_active_maintenance_output",
                "proposal_id": proposal["proposal_id"],
                "source_refs": list(proposal.get("source_refs", [])),
            }
        atom = dict(atom_payload)
        atom["id"] = atom.get("id") or stable_id(
            "atom", {"maintenance_proposal_id": proposal["proposal_id"]}
        )
        atom.setdefault("evidence_refs", list(proposal.get("evidence_refs", [])))
        atom_payload_body = dict(atom.get("payload", {}))
        atom_payload_body.setdefault(
            "maintenance_proposal_id", proposal["proposal_id"]
        )
        atom_payload_body.setdefault("maintenance_reason_code", proposal["reason_code"])
        atom_payload_body.setdefault("maintenance_source_refs", proposal["source_refs"])
        atom["payload"] = atom_payload_body
        existing = self.store.get_atom(str(atom["id"]))
        if existing is not None and not existing.get("deleted"):
            return {
                "status": "already_committed",
                "proposal_id": proposal["proposal_id"],
                "atom": existing,
                "source_refs": list(proposal.get("source_refs", [])),
            }
        committed = self.commit_atom(
            atom,
            actor=actor,
            idempotency_key=stable_id(
                "maint_commit", {"proposal_id": proposal["proposal_id"]}
            ),
            authorization_context={
                "maintenance_proposal_id": proposal["proposal_id"],
                "maintenance_processor_id": proposal["processor_id"],
                "risk_level": proposal["risk_level"],
                "auto_commit_gate": "low_risk_add_atom",
            },
        )
        return {
            "status": "committed",
            "proposal_id": proposal["proposal_id"],
            "atom": committed["atom"],
            "event": committed["event"],
            "source_refs": list(proposal.get("source_refs", [])),
        }


    def _commit_maintenance_edge_proposal(
        self, proposal: Mapping[str, Any], *, actor: str
    ) -> dict[str, Any]:
        edge_payload = proposal.get("payload", {}).get("edge")
        if not isinstance(edge_payload, Mapping):
            return {
                "status": "skipped",
                "reason": "proposal_has_no_edge_payload",
                "proposal_id": proposal["proposal_id"],
                "source_refs": list(proposal.get("source_refs", [])),
            }
        source_ref = str(edge_payload.get("source_ref", ""))
        target_ref = str(edge_payload.get("target_ref", ""))
        relation = normalize_relation(str(edge_payload.get("relation", "")))
        if not source_ref or not target_ref or source_ref == target_ref:
            return {
                "status": "skipped",
                "reason": "invalid_edge_endpoints",
                "proposal_id": proposal["proposal_id"],
                "source_refs": list(proposal.get("source_refs", [])),
            }
        source = self.store.get_atom(source_ref)
        target = self.store.get_atom(target_ref)
        if (
            source is None
            or target is None
            or source.get("deleted")
            or target.get("deleted")
            or source.get("lifecycle_state") != "active"
            or target.get("lifecycle_state") != "active"
        ):
            return {
                "status": "skipped",
                "reason": "edge_endpoint_not_active",
                "proposal_id": proposal["proposal_id"],
                "source_refs": list(proposal.get("source_refs", [])),
            }
        edge = self._edge(
            source_ref,
            target_ref,
            relation,
            dict(edge_payload.get("scope") or {}),
            derivation={
                **dict(edge_payload.get("derivation") or {}),
                "processor_id": proposal.get("processor_id"),
                "processor_version": proposal.get("processor_version"),
                "reason_code": proposal.get("reason_code"),
                "maintenance_proposal_id": proposal.get("proposal_id"),
            },
        )
        edge["evidence_refs"] = [
            str(ref) for ref in edge_payload.get("evidence_refs", [])
        ]
        edge["confidence"] = dict(
            edge_payload.get("confidence")
            or {"level": "medium-high", "score": proposal.get("confidence", 0.75)}
        )
        existing_edge = self.store.get_edge(str(edge["edge_id"]))
        if existing_edge and not existing_edge.get("deleted") and existing_edge.get(
            "lifecycle_state", "active"
        ) == "active":
            return {
                "status": "already_committed",
                "proposal_id": proposal["proposal_id"],
                "edge": existing_edge,
                "source_refs": list(proposal.get("source_refs", [])),
            }
        with self.store.transaction() as conn:
            if existing_edge:
                edge = {
                    **edge,
                    "created_at": existing_edge["created_at"],
                    "updated_at": utc_now(),
                    "version": int(existing_edge.get("version", 1)) + 1,
                    "deleted": False,
                    "lifecycle_state": "active",
                }
                self.store.upsert_edge(conn, edge)
            else:
                inserted = self.store.insert_edge(conn, edge)
                if not inserted:
                    return {
                        "status": "already_committed",
                        "proposal_id": proposal["proposal_id"],
                        "edge": edge,
                        "source_refs": list(proposal.get("source_refs", [])),
                    }
            event = self.store.append_event(
                conn,
                event_type="edge_committed",
                actor=actor,
                payload={
                    "operation": "commit_maintenance_edge",
                    "edge": edge,
                    "projected_edges": [edge],
                    "maintenance_proposal_id": proposal["proposal_id"],
                    "maintenance_reason_code": proposal["reason_code"],
                },
                target_refs=[source_ref, target_ref],
                authorization_context={
                    "maintenance_proposal_id": proposal["proposal_id"],
                    "maintenance_processor_id": proposal["processor_id"],
                    "risk_level": proposal["risk_level"],
                    "auto_commit_gate": "low_risk_add_edge",
                },
            )
            self.store.retire_packet_cache(conn)
        return {
            "status": "committed",
            "proposal_id": proposal["proposal_id"],
            "edge": edge,
            "event": event,
            "source_refs": list(proposal.get("source_refs", [])),
        }


    def _maintenance_reviewer_status(
        self, reviewer: Mapping[str, Any] | None
    ) -> dict[str, Any]:
        config = dict(reviewer or {})
        enabled = bool(config.get("enabled", False))
        return {
            "enabled": enabled,
            "authority": "draft_only",
            "status": "not_configured" if enabled else "disabled",
            "mutates_canonical_memory": False,
            "allowed_outputs": [
                "proposal_explanation",
                "ambiguous_atomization_note",
                "scope_refinement_suggestion",
                "contradiction_analysis_draft",
            ],
        }


    def _maintenance_distiller_blocked_state_key(
        self,
        *,
        scope: Mapping[str, Any],
        domain: str,
        processor_ids: Sequence[str],
    ) -> str:
        return "maintenance_distiller_blocked:" + stable_id(
            "mdblk",
            {
                "scope": dict(scope),
                "domain": domain,
                "processor_ids": sorted(str(item) for item in processor_ids),
            },
        )


    def _maintenance_proposal_fingerprint(self, proposal: Mapping[str, Any]) -> str:
        return digest(
            {
                "action": proposal.get("action"),
                "risk_level": proposal.get("risk_level"),
                "source_refs": sorted(str(ref) for ref in proposal.get("source_refs", [])),
                "target_refs": sorted(str(ref) for ref in proposal.get("target_refs", [])),
                "payload": proposal.get("payload", {}),
                "recommended_action": proposal.get("recommended_action"),
                "reason_code": proposal.get("reason_code"),
                "output_type": proposal.get("output_type"),
            }
        )


    def _maintenance_distiller_blocked_fingerprint(
        self,
        *,
        scope: Mapping[str, Any],
        domain: str,
        processor_ids: Sequence[str],
        missing_processors: Sequence[str],
        committed: Sequence[Mapping[str, Any]],
        deferred: Sequence[Mapping[str, Any]],
        reviewer_status: Mapping[str, Any],
        auto_commit_low_risk: bool,
    ) -> str:
        return digest(
            {
                "scope": dict(scope),
                "domain": domain,
                "processor_ids": sorted(str(item) for item in processor_ids),
                "missing_processors": sorted(str(item) for item in missing_processors),
                "commit_eligible": sorted(
                    str(item.get("proposal_id"))
                    for item in committed
                    if item.get("proposal_id")
                ),
                "deferred": sorted(
                    (
                        {
                            "proposal_id": str(item.get("proposal_id")),
                            "action": str(item.get("action")),
                            "risk_level": str(item.get("risk_level")),
                            "reason": str(item.get("reason")),
                            "proposal_digest": str(item.get("proposal_digest") or ""),
                            "source_refs": sorted(
                                str(ref) for ref in item.get("source_refs", [])
                            ),
                        }
                        for item in deferred
                    ),
                    key=lambda item: (
                        item["proposal_id"],
                        item["action"],
                        item["risk_level"],
                    ),
                ),
                "reviewer_status": {
                    "enabled": bool(reviewer_status.get("enabled", False)),
                    "authority": str(reviewer_status.get("authority", "")),
                    "status": str(reviewer_status.get("status", "")),
                },
                "auto_commit_low_risk": bool(auto_commit_low_risk),
            }
        )
