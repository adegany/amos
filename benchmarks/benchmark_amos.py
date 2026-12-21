"""Current local AMOS v1 benchmark.

This benchmark intentionally uses only the Python standard library and the
in-process AMOS service API. It measures the v1-local SQLite baseline rather
than HTTP or network overhead. The workload covers canonical writes, exact and
associative retrieval, repeated batch reads, reasoning frames, pages, governed
semantic/graph maintenance, deliberative candidate recall, root-provenance
analysis, journal verification and replay.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from amos import Amos  # noqa: E402


def _percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = (len(ordered) - 1) * percentile
    lower = int(index)
    upper = min(lower + 1, len(ordered) - 1)
    if lower == upper:
        return ordered[lower]
    weight = index - lower
    return ordered[lower] * (1.0 - weight) + ordered[upper] * weight


def _duration_ms(start: float) -> float:
    return (time.perf_counter() - start) * 1000.0


def _latency_summary(values: list[float]) -> dict[str, float]:
    if not values:
        return {"p50": 0.0, "p95": 0.0}
    return {
        "p50": round(statistics.median(values), 3),
        "p95": round(_percentile(values, 0.95), 3),
    }


def _mean(values: list[int]) -> float:
    return round(statistics.mean(values), 2) if values else 0.0


def _atom_id(index: int) -> str:
    prefix = ("semantic", "trace", "lesson", "directive")[index % 4]
    return f"bench_{prefix}_{index:06d}"


def _commit_atom(amos: Amos, index: int) -> None:
    kind = index % 4
    scope = {"tenant": "bench", "asset": "UPRO"}
    base_payload: dict[str, Any] = {
        "benchmark": True,
        "chunk": index,
        "asset": "UPRO",
        "summary": (
            f"Benchmark memory {index} about UPRO chunk {index % 50}, "
            f"control signature sig_{index % 12}, and outcome {index % 5}."
        ),
        "tags": ["benchmark", f"sig_{index % 12}", f"outcome_{index % 5}"],
        "semantic_facets": [
            {
                "subject": f"UPRO control signature sig_{index % 12}",
                "intent": "evaluate benchmark memory",
                "outcome": f"outcome_{index % 5}",
                "outcome_direction": "positive" if index % 3 else "neutral",
                "time_index": index,
                "semantic_context_key": f"benchmark:sig_{index % 12}",
            }
        ],
    }
    if kind == 0:
        atom = {
            "id": f"bench_semantic_{index:06d}",
            "type": "semantic",
            "payload": base_payload,
            "scope": scope,
            "salience": 0.5 + ((index % 10) / 20),
            "utility": 0.5 + ((index % 8) / 20),
            "supersedes": [f"bench_semantic_{index - 12:06d}"]
            if index >= 12
            else [],
        }
    elif kind == 1:
        atom = {
            "id": f"bench_trace_{index:06d}",
            "type": "agentic_trace",
            "payload": {
                **base_payload,
                "task": "benchmark retrieval",
                "action": f"evaluate control signature sig_{index % 12}",
                "outcome": "supported" if index % 3 else "mixed",
            },
            "scope": scope,
            "confidence": {"level": "medium", "score": 0.55},
        }
    elif kind == 2:
        source_ref = f"bench_trace_{index - 1:06d}" if index > 1 else ""
        atom = {
            "id": f"bench_lesson_{index:06d}",
            "type": "semantic",
            "payload": {
                **base_payload,
                "distillation_type": "benchmark_lesson",
                "source_refs": [source_ref] if source_ref else [],
                "control_signature": f"sig_{index % 12}",
                "metric_deltas": {"score": round((index % 9) / 100.0, 4)},
                "graph_relations": [
                    {
                        "source_ref": "$self",
                        "target_ref": source_ref,
                        "relation": "rel:derived_from",
                    },
                    {
                        "source_ref": "$self",
                        "target_ref": source_ref,
                        "relation": "rel:caused_by",
                    },
                ]
                if source_ref
                else [],
            },
            "scope": scope,
            "layer": "consolidated_long_term",
            "retention_class": "distilled",
            "confidence": {"level": "medium-high", "score": 0.76},
        }
    else:
        memory_ref = f"bench_lesson_{index - 1:06d}" if index > 2 else ""
        atom = {
            "id": f"bench_directive_{index:06d}",
            "type": "agentic_trace",
            "payload": {
                **base_payload,
                "task": "benchmark directive",
                "action": f"use memory for sig_{index % 12}",
                "outcome": "issued",
                "memory_references": [{"id": memory_ref}] if memory_ref else [],
            },
            "scope": scope,
            "salience": 0.72,
            "utility": 0.8,
        }
    amos.commit_atom(atom, actor="benchmark")


def _batch_reads(amos: Amos, atoms: int, repeats: int) -> dict[str, Any]:
    """Count writer admissions for one new receipt and identical ordinary reads."""
    ids = [_atom_id(index) for index in range(min(atoms, 16))]

    def admissions():
        lanes = amos.store.writer_status()["lane_timing"]
        return lanes.get("read_effect", {}).get("count", 0)

    def read():
        return amos.get_canonical_records(
            atom_ids=ids,
            scope={"tenant": "bench", "asset": "UPRO"},
            requester="benchmark",
            payload_only=True,
            include_superseded=True,
        )

    before = admissions()
    first = read()
    after_first = admissions()
    receipt = amos.store.get_packet_feedback_receipt(first["packet_id"])
    if set(first["items_by_id"]) != set(ids) or receipt is None:
        raise ValueError("Incomplete canonical batch or missing feedback receipt")
    latencies = []
    for _ in range(repeats):
        started = time.perf_counter()
        repeated = read()
        latencies.append(_duration_ms(started))
        if repeated != first:
            raise ValueError("Canonical batch changed without an intervening write")
    latency = _latency_summary(latencies)
    return {
        "batch_atom_count": len(ids),
        "batch_first_writer_admissions": after_first - before,
        "batch_repeat_writer_admissions": admissions() - after_first,
        "batch_repeat_latency_ms_p50": latency["p50"],
        "batch_repeat_latency_ms_p95": latency["p95"],
    }


def _benchmark(args: argparse.Namespace) -> dict[str, Any]:
    db_path = Path(args.db).expanduser() if args.db else None
    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    if db_path is None and args.keep_db:
        # TemporaryDirectory also deletes its contents on garbage collection.
        db_path = Path(tempfile.mkdtemp(prefix="amos-bench-")) / "amos.sqlite3"
    elif db_path is None:
        temp_dir = tempfile.TemporaryDirectory(prefix="amos-bench-")
        db_path = Path(temp_dir.name) / "amos.sqlite3"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation also rejects symlinks and concurrent benchmark owners.
    if any(Path(str(db_path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
        raise FileExistsError("Benchmark requires a new database without sidecars")
    db_path.touch(mode=0o600, exist_ok=False)

    amos = Amos(db_path)
    try:
        commit_latencies: list[float] = []
        started = time.perf_counter()
        for index in range(args.atoms):
            op_started = time.perf_counter()
            _commit_atom(amos, index)
            commit_latencies.append(_duration_ms(op_started))
        commit_total_ms = _duration_ms(started)

        governance_candidate_count = min(8, max(2, args.atoms // 12))
        candidate_atoms = amos.propose_memory_atoms(
            [
                {
                    "id": f"bench_candidate_{index:04d}",
                    "type": "belief",
                    "payload": {
                        "claim": (
                            "Benchmark constitutional candidate "
                            f"{index} for independent deliberation."
                        ),
                        "identity_ref": "bench:self",
                    },
                }
                for index in range(governance_candidate_count)
            ],
            actor="bench:self",
            scope={"tenant": "bench", "asset": "UPRO"},
        )

        retrieve_cold_latencies: list[float] = []
        retrieve_warm_latencies: list[float] = []
        item_counts: list[int] = []
        for index in range(args.retrievals):
            atom_index = index % args.atoms
            request = {
                "cues": [
                    (
                        f"Benchmark memory {atom_index} UPRO chunk "
                        f"{atom_index % 50} sig_{atom_index % 12} "
                        f"outcome_{atom_index % 5}"
                    )
                ],
                "scope": {"tenant": "bench", "asset": "UPRO"},
                "requester": "benchmark",
                "target_processor": "planner",
                "retrieval_mode": "planner",
                "max_items": args.max_items,
                "run_policy": False,
            }
            for attempt in range(2):
                op_started = time.perf_counter()
                packet = amos.retrieve_packet(**request)
                elapsed = _duration_ms(op_started)
                hit = packet["degradation"]["request_execution"]["cache_hit"]
                samples = retrieve_warm_latencies if hit else retrieve_cold_latencies
                samples.append(elapsed)
                if attempt == 0:
                    item_counts.append(len(packet["items"]))

        deliberation_latencies: list[float] = []
        deliberation_item_counts: list[int] = []
        for index in range(args.retrievals):
            op_started = time.perf_counter()
            packet = amos.retrieve_packet(
                cues=[f"constitutional candidate {index % governance_candidate_count}"],
                scope={"tenant": "bench", "asset": "UPRO"},
                requester="benchmark",
                target_processor="reasoner",
                memory_mode="deliberation",
                max_items=args.max_items,
                run_policy=False,
            )
            deliberation_latencies.append(_duration_ms(op_started))
            deliberation_item_counts.append(len(packet.get("items", [])))

        provenance_latencies: list[float] = []
        provenance_root_counts: list[int] = []
        provenance_targets = [
            f"bench_lesson_{index:06d}"
            for index in range(args.atoms)
            if index % 4 == 2
        ] or [_atom_id(0)]
        for index in range(args.retrievals):
            op_started = time.perf_counter()
            analysis = amos.analyze_provenance(
                atom_ref=provenance_targets[index % len(provenance_targets)]
            )
            provenance_latencies.append(_duration_ms(op_started))
            provenance_root_counts.append(len(analysis.get("root_evidence", [])))

        exact_latencies: list[float] = []
        exact_found = 0
        for index in range(args.exact_lookups):
            atom_index = (index * 7) % args.atoms
            op_started = time.perf_counter()
            exact = amos.retrieve_atom(
                _atom_id(atom_index),
                scope={"tenant": "bench", "asset": "UPRO"},
                requester="benchmark",
                target_processor="reasoner",
                include_superseded=True,
                run_policy=False,
            )
            exact_latencies.append(_duration_ms(op_started))
            exact_found += int(exact.get("found") is True)

        batch = _batch_reads(amos, args.atoms, args.exact_lookups)

        frame_latencies: list[float] = []
        resident_unit_counts: list[int] = []
        descriptor_counts: list[int] = []
        frame_used_bytes: list[int] = []
        page_latencies: list[float] = []
        page_source_counts: list[int] = []
        reasoning_cues = (
            "UPRO control signature sig_0 outcome",
            "UPRO control signature sig_4 outcome",
            "UPRO control signature sig_8 outcome",
        )
        for index in range(args.reasoning_frames):
            need = reasoning_cues[index % len(reasoning_cues)]
            op_started = time.perf_counter()
            frame = amos.compile_memory_frame(
                need=need,
                purpose="benchmark coherent historical reasoning",
                depth="working_frame",
                task_context={
                    "project_id": "amos-benchmark",
                    "phase": "performance",
                },
                scope={"tenant": "bench", "asset": "UPRO"},
                requester="benchmark",
                target_processor="reasoner",
                token_or_byte_budget={"tokens": args.frame_tokens},
                run_policy=False,
            )
            frame_latencies.append(_duration_ms(op_started))
            resident_unit_counts.append(len(frame.get("units", [])))
            descriptor_counts.append(len(frame.get("page_index", [])))
            frame_used_bytes.append(int(frame.get("budget", {}).get("used_bytes", 0)))
            descriptors = frame.get("page_index", [])
            if not descriptors:
                continue
            page_started = time.perf_counter()
            page = amos.load_memory_page(
                frame_id=frame["frame_id"],
                revision=frame["revision"],
                page=descriptors[0],
                need=need,
                purpose="benchmark demand-loaded supporting detail",
                depth="supporting",
                scope={"tenant": "bench", "asset": "UPRO"},
                requester="benchmark",
                target_processor="reasoner",
                token_or_byte_budget={"tokens": args.page_tokens},
                run_policy=False,
            )
            page_latencies.append(_duration_ms(page_started))
            page_source_counts.append(len(page.get("source_atom_refs", [])))

        committed_atoms = amos.store.list_atoms()
        semantic_facet_atoms = sum(
            bool((atom.get("payload") or {}).get("semantic_facets"))
            for atom in committed_atoms
        )
        graph_relation_atoms = sum(
            bool((atom.get("payload") or {}).get("graph_relations"))
            for atom in committed_atoms
        )
        edge_count_before_policy = len(amos.store.list_edges())

        policy: dict[str, Any] = {"status": "skipped"}
        policy_ms = 0.0
        if args.run_policy:
            policy_started = time.perf_counter()
            policy = amos.run_memory_policy(
                force=True,
                trigger="benchmark",
                scope={"tenant": "bench", "asset": "UPRO"},
            )
            policy_ms = _duration_ms(policy_started)

        with amos.store.read_snapshot():
            verify_started = time.perf_counter()
            journal = amos.verify_journal_chain()
            journal_ms = _duration_ms(verify_started)
            verify_started = time.perf_counter()
            verify = amos.verify_replay()
            verify_ms = _duration_ms(verify_started)

        db_size = db_path.stat().st_size if db_path.exists() else 0
        wal_path = Path(f"{db_path}-wal")
        shm_path = Path(f"{db_path}-shm")
        wal_size = wal_path.stat().st_size if wal_path.exists() else 0
        shm_size = shm_path.stat().st_size if shm_path.exists() else 0
        sqlite_footprint = db_size + wal_size + shm_size
        distiller = policy.get("results", {}).get("maintenance_distiller", {})
        exact_summary = _latency_summary(exact_latencies)
        retrieve_cold_summary = _latency_summary(retrieve_cold_latencies)
        retrieve_warm_summary = _latency_summary(retrieve_warm_latencies)
        frame_summary = _latency_summary(frame_latencies)
        page_summary = _latency_summary(page_latencies)
        deliberation_summary = _latency_summary(deliberation_latencies)
        provenance_summary = _latency_summary(provenance_latencies)
        result = {
            "schema_version": 3,
            "benchmark": "amos_v1_local_sqlite",
            "parameters": {
                "atoms": args.atoms,
                "retrievals": args.retrievals,
                "exact_lookups": args.exact_lookups,
                "reasoning_frames": args.reasoning_frames,
                "max_items": args.max_items,
                "frame_tokens": args.frame_tokens,
                "page_tokens": args.page_tokens,
                "run_policy": args.run_policy,
                "db": str(db_path),
                "db_retained": temp_dir is None,
            },
            "environment": {
                "python": platform.python_version(),
                "sqlite": sqlite3.sqlite_version,
                "platform": platform.platform(),
                "processor": platform.processor() or "unknown",
                "cpu_count": os.cpu_count(),
            },
            "results": {
                "commit_total_ms": round(commit_total_ms, 3),
                "commit_atoms_per_second": round(args.atoms / (commit_total_ms / 1000.0), 2),
                "commit_latency_ms_p50": round(statistics.median(commit_latencies), 3),
                "commit_latency_ms_p95": round(_percentile(commit_latencies, 0.95), 3),
                "exact_lookup_latency_ms_p50": exact_summary["p50"],
                "exact_lookup_latency_ms_p95": exact_summary["p95"],
                "exact_lookup_found": exact_found,
                **batch,
                "retrieve_cold_count": len(retrieve_cold_latencies),
                "retrieve_warm_count": len(retrieve_warm_latencies),
                "retrieve_cold_latency_ms_p50": retrieve_cold_summary["p50"],
                "retrieve_cold_latency_ms_p95": retrieve_cold_summary["p95"],
                "retrieve_warm_latency_ms_p50": retrieve_warm_summary["p50"],
                "retrieve_warm_latency_ms_p95": retrieve_warm_summary["p95"],
                "retrieve_avg_items": _mean(item_counts),
                "governance_candidate_atoms": len(
                    candidate_atoms.get("proposals", [])
                ),
                "deliberation_latency_ms_p50": deliberation_summary["p50"],
                "deliberation_latency_ms_p95": deliberation_summary["p95"],
                "deliberation_avg_items": _mean(deliberation_item_counts),
                "provenance_analysis_latency_ms_p50": provenance_summary["p50"],
                "provenance_analysis_latency_ms_p95": provenance_summary["p95"],
                "provenance_analysis_avg_roots": _mean(provenance_root_counts),
                "reasoning_frame_latency_ms_p50": frame_summary["p50"],
                "reasoning_frame_latency_ms_p95": frame_summary["p95"],
                "reasoning_frame_avg_resident_units": _mean(resident_unit_counts),
                "reasoning_frame_avg_page_descriptors": _mean(descriptor_counts),
                "reasoning_frame_avg_used_bytes": _mean(frame_used_bytes),
                "reasoning_page_loads": len(page_latencies),
                "reasoning_page_latency_ms_p50": page_summary["p50"],
                "reasoning_page_latency_ms_p95": page_summary["p95"],
                "reasoning_page_avg_source_atoms": _mean(page_source_counts),
                "verify_journal_ms": round(journal_ms, 3),
                "verify_journal_status": journal["status"],
                "verify_replay_ms": round(verify_ms, 3),
                "memory_policy_ms": round(policy_ms, 3),
                "db_size_bytes": db_size,
                "wal_size_bytes": wal_size,
                "shm_size_bytes": shm_size,
                "sqlite_footprint_bytes": sqlite_footprint,
                "verify_replay_status": verify.get("status"),
                "memory_policy_status": policy.get("status"),
                "semantic_facet_atoms": semantic_facet_atoms,
                "graph_relation_atoms": graph_relation_atoms,
                "edge_count_before_policy": edge_count_before_policy,
                "maintenance_proposals": len(distiller.get("proposals", [])),
                "maintenance_committed": len(distiller.get("committed", [])),
                "maintenance_deferred": len(distiller.get("deferred", [])),
                "graph_version": amos.store.graph_version(),
                "atom_count": len(amos.store.list_atoms()),
                "edge_count": len(amos.store.list_edges()),
            },
        }
    finally:
        amos.close()
        if temp_dir is not None:
            temp_dir.cleanup()
    return result


def _markdown(result: dict[str, Any]) -> str:
    params = result["parameters"]
    env = result["environment"]
    res = result["results"]
    replay_label = (
        "Replay verification after policy"
        if params["run_policy"]
        else "Replay verification"
    )
    return "\n".join(
        [
            "| Benchmark | Result |",
            "| --- | ---: |",
            f"| Atoms committed | {params['atoms']} |",
            f"| Atoms with semantic facets / graph relations | {res['semantic_facet_atoms']} / {res['graph_relation_atoms']} |",
            f"| Exact lookups | {params['exact_lookups']} ({res['exact_lookup_found']} found) |",
            f"| Exact lookup latency p50 / p95 | {res['exact_lookup_latency_ms_p50']} ms / {res['exact_lookup_latency_ms_p95']} ms |",
            f"| Batch size / repeat calls | {res['batch_atom_count']} / {params['exact_lookups']} |",
            f"| Writer admissions for first batch / all repeats | {res['batch_first_writer_admissions']} / {res['batch_repeat_writer_admissions']} |",
            f"| Repeat batch latency p50 / p95 | {res['batch_repeat_latency_ms_p50']} ms / {res['batch_repeat_latency_ms_p95']} ms |",
            f"| Packet retrievals | {res['retrieve_cold_count']} cold + {res['retrieve_warm_count']} warm |",
            f"| Commit throughput | {res['commit_atoms_per_second']} atoms/s |",
            f"| Commit latency p50 / p95 | {res['commit_latency_ms_p50']} ms / {res['commit_latency_ms_p95']} ms |",
            f"| Cold packet latency p50 / p95 | {res['retrieve_cold_latency_ms_p50']} ms / {res['retrieve_cold_latency_ms_p95']} ms |",
            f"| Warm packet latency p50 / p95 | {res['retrieve_warm_latency_ms_p50']} ms / {res['retrieve_warm_latency_ms_p95']} ms |",
            f"| Average packet items | {res['retrieve_avg_items']} |",
            f"| Deliberative candidate retrievals | {params['retrievals']} over {res['governance_candidate_atoms']} proposed atoms |",
            f"| Deliberation latency p50 / p95 | {res['deliberation_latency_ms_p50']} ms / {res['deliberation_latency_ms_p95']} ms |",
            f"| Root-provenance analyses | {params['retrievals']} |",
            f"| Provenance-analysis latency p50 / p95 | {res['provenance_analysis_latency_ms_p50']} ms / {res['provenance_analysis_latency_ms_p95']} ms |",
            f"| Reasoning frame compiles | {params['reasoning_frames']} at {params['frame_tokens']} tokens |",
            f"| Reasoning frame latency p50 / p95 | {res['reasoning_frame_latency_ms_p50']} ms / {res['reasoning_frame_latency_ms_p95']} ms |",
            f"| Average resident units / page descriptors | {res['reasoning_frame_avg_resident_units']} / {res['reasoning_frame_avg_page_descriptors']} |",
            f"| Demand-page loads | {res['reasoning_page_loads']} at {params['page_tokens']} tokens |",
            f"| Demand-page latency p50 / p95 | {res['reasoning_page_latency_ms_p50']} ms / {res['reasoning_page_latency_ms_p95']} ms |",
            f"| Forced memory policy run | {res['memory_policy_ms']} ms ({res['memory_policy_status']}) |",
            f"| Maintenance proposals / committed / deferred | {res['maintenance_proposals']} / {res['maintenance_committed']} / {res['maintenance_deferred']} |",
            f"| Journal verification | {res['verify_journal_ms']} ms ({res['verify_journal_status']}) |",
            f"| {replay_label} | {res['verify_replay_ms']} ms ({res['verify_replay_status']}) |",
            f"| Edges before policy / final | {res['edge_count_before_policy']} / {res['edge_count']} |",
            f"| Final atoms / edges | {res['atom_count']} / {res['edge_count']} |",
            f"| SQLite DB / WAL / SHM / total footprint | {res['db_size_bytes']} / {res['wal_size_bytes']} / {res['shm_size_bytes']} / {res['sqlite_footprint_bytes']} bytes |",
            f"| Environment | Python {env['python']}, SQLite {env['sqlite']}, {env['cpu_count']} CPUs, {env['platform']} |",
            f"| Database | {params['db'] if params['db_retained'] else 'Temporary, removed after run'} |",
        ]
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--atoms", type=int, default=100)
    parser.add_argument("--retrievals", type=int, default=20, help="number of packet request pairs")
    parser.add_argument("--exact-lookups", type=int, default=20, help="single lookups and repeats of one canonical batch")
    parser.add_argument("--reasoning-frames", type=int, default=5)
    parser.add_argument("--max-items", type=int, default=16)
    parser.add_argument("--frame-tokens", type=int, default=1600)
    parser.add_argument("--page-tokens", type=int, default=1800)
    parser.add_argument("--db", default="", help="create and retain a new SQLite file at this path")
    parser.add_argument("--keep-db", action="store_true", help="keep the automatically named benchmark database")
    parser.add_argument("--run-policy", action="store_true")
    parser.add_argument("--markdown", action="store_true")
    args = parser.parse_args(argv)
    for name in (
        "atoms",
        "retrievals",
        "exact_lookups",
        "reasoning_frames",
        "max_items",
        "frame_tokens",
        "page_tokens",
    ):
        if getattr(args, name) <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive")
    result = _benchmark(args)
    if args.markdown:
        print(_markdown(result))
    else:
        print(json.dumps(result, indent=2, sort_keys=True))
    results = result["results"]
    if (
        results["verify_journal_status"] != "ok"
        or results["verify_replay_status"] != "ok"
        or results["exact_lookup_found"] != args.exact_lookups
    ):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
