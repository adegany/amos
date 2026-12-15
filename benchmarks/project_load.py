"""Open-loop project workload against a private loopback AMOS + local Jev client.

Run the same file with baseline or candidate src directories on PYTHONPATH.
There is deliberately no path or URL option. Fixtures are always disposable.
"""

from __future__ import annotations

import argparse
import json
import math
import resource
import shutil
import sys
import tempfile
import threading
import time
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path

import amos
from amos import Amos
from amos.http_api import AmosHTTPServer

if __package__:
    from .write_workload import MIX, ProjectWrites, WriteTrace
else:
    from write_workload import MIX, ProjectWrites, WriteTrace

SCOPE = {"system": "cogito", "namespace": "load-test"}
READ = dict(scope=SCOPE, requester="load-test", target_processor="cogito.jev")


def project_capacity(service, kinds, calls):
    """Forecast the retention floor. Learning and other transient rows add pressure."""
    memory_policy = service.memory_policy()
    policy = memory_policy["decay"]
    cycles, extra = divmod(calls, len(kinds))
    starts = cycles * kinds.count("transition") + kinds[:extra].count("transition")
    counts = dict(service.store.conn.execute(
        "SELECT lifecycle_state,count(*) FROM amos_atoms WHERE deleted=0 AND "
        "lifecycle_state IN ('active','proposed') GROUP BY lifecycle_state"
    ))
    count, proposed = counts.get("active", 0), counts.get("proposed", 0)
    active = count + starts
    enabled = memory_policy["enabled"] and policy["enabled"]
    threshold = min(policy["max_atoms"], policy["max_active_atoms"])
    ratio = float(policy.get("pressure_low_water_ratio", 0.8) or 0.8)
    # A catch-up pass can keep archiving after a transient high-water event
    # even if the projected population never reaches that trigger by itself.
    populations = ((active, policy["max_active_atoms"]),
                   (active + proposed, policy["max_atoms"]),
                   (proposed, policy["max_proposed_atoms"]))
    return {
        "initial_active": count, "initial_proposed": proposed, "new_open_heads": starts,
        "active_retention_minimum": active, "pressure_at": threshold,
        "pressure_expected": bool(enabled and any(n >= cap for n, cap in populations)),
        "catchup_active_target": max(1, int(threshold * ratio)),
        "catchup_retention_risk": bool(enabled and any(
            n > max(1, int(cap * ratio)) for n, cap in populations
        )),
    }


def retention_audit(service):
    """Check the reopened fixture. Emit counts only and keep scopes anonymous."""
    store = service.store
    decay = service.memory_policy()["decay"]
    scopes = defaultdict(Counter)
    invalid = 0
    with store.read_snapshot():
        heads = {row[0] for row in store.conn.execute(
            "SELECT DISTINCT head_ref FROM amos_memory_heads WHERE series_kind='project_work'"
        )}
        for row in store.conn.execute("""
            SELECT id,scope,type,lifecycle_state,deleted,decay_policy,created_at,
                   CASE WHEN lifecycle_state='proposed' THEN payload ELSE '{}' END AS payload
            FROM amos_atoms ORDER BY scope
        """):
            counts = scopes[row["scope"]]
            state = "deleted" if row["deleted"] else row["lifecycle_state"]
            counts[state] += 1
            if row["id"] in heads:
                heads.remove(row["id"])
                closed = json.loads(row["decay_policy"]).get("retain_archived_head") is True
                if closed:
                    counts["terminal_heads"] += 1
                else:
                    counts["open_heads"] += 1
                if state != "active" and not (closed and state == "archived"):
                    invalid += 1
            elif state in ("active", "proposed"):
                if service.policy._pressure_archive_eligible(
                    store._row_dict(row), decay=decay, scope={}, lifecycle_state=state,
                ):
                    counts["pressure_eligible"] += 1
    return {"invalid_heads": invalid + len(heads), "scopes": list(scopes.values())}


def sample_maintenance(service, server, start, seed_ids):
    """Observe one consistent point in the live store, without requesting work."""
    store = service.store
    with store.read_snapshot():
        model = store.model_readiness() if hasattr(store, "model_readiness") else None
        revision = store.graph_version()
        latest = store.conn.execute(
            "SELECT max(through_graph_version) FROM amos_journal_snapshots"
        ).fetchone()[0] or 0
        cleanup = service.memory_policy()["storage_cleanup"]
        queues = (
            service.policy._queue_pressure(cleanup, False)
            if hasattr(service.policy, "_queue_pressure") else {}
        )
        pending = model["pending_term_changes"] if model else None
        spec = cleanup["journal_compaction"]
        ages = []
        if queues:
            if revision - latest >= spec["retain_tail_events"] + spec["min_events_per_segment"]:
                ages.append(queues["journal"]["oldest_age_seconds"] or 0)
            ages.append((queues["idempotency"]["oldest_age_seconds"] or 0)
                        - (cleanup.get("compact_idempotency_after_seconds") or 0))
        current = {
            "eligible_age_s": max([0, *ages]),
            "elapsed_s": round(time.monotonic() - start, 3),
            "revision": revision,
            "published": model["published_graph_version"] if model else None,
            "pending": pending,
            "input_age_s": service.temporal._seconds_since(model.get("input_at"))
            if model and pending else 0,
            "latent": model["latent_tokens"] if model else len(store.list_token_latent_vectors()),
            "compacted": latest,
            "live": revision - latest,
            "queues": queues,
            "active": store.conn.execute(
                "SELECT count(*) FROM json_each(?) AS ids CROSS JOIN amos_atoms AS a "
                "ON a.id=ids.value WHERE a.lifecycle_state='active' AND a.deleted=0",
                (seed_ids,),
            ).fetchone()[0],
        }
    current["workers"] = server.continuous.status() if getattr(server, "continuous", None) else {}
    return current


def caught_up(sample, cleanup):
    spec = cleanup["journal_compaction"]
    queues = sample["queues"]
    return (
        sample["pending"] == 0 and sample["latent"] > 0
        and bool(queues) and not queues["idempotency"]["rows"]
        and sample["live"] < spec["retain_tail_events"] + spec["min_events_per_segment"]
    )


def seed(
    path,
    atoms,
    words,
    kinds,
    stress,
    active_limit=None,
    segment_events=64,
    hot_limit=None,
):
    service = Amos(path)
    try:
        for n in range(atoms):
            if n % 100 == 0 and shutil.disk_usage(path.parent).free < 2**30:
                raise RuntimeError("Disk stop limit during seeding")
            service.commit_atom(
                {
                    "type": "belief",
                    "id": f"item-{n}",
                    "scope": SCOPE,
                    "payload": {
                        "project_ref": f"project-{n % 8}",
                        "claim": f"Project review evidence report {n} "
                        + " ".join(
                            f"observation{(n * 11 + i) % 1201}" for i in range(words)
                        ),
                    },
                }
            )
        evidence = []
        if "evidence" in kinds:
            for i in range(8):
                event = service.capture_event(
                    source_type="test",
                    source_ref=f"seed-{i}",
                    payload={"sample": "items " * words},
                    scope=SCOPE,
                )
                evidence.append(event["evidence"]["evidence_id"])
        if "workspace" in kinds:
            service.commit_memory_transaction(
                scope=SCOPE,
                atoms=[
                    {
                        "id": "prompt",
                        "type": "interaction_event",
                        "payload": {
                            "profile": "amos.interaction-event.v1",
                            "conversation_id": "main",
                            "sequence": 1,
                            "actor_ref": "human:participant",
                            "role": "human",
                            "content": "Review current project evidence",
                            "occurred_at": "2026-12-01T00:00:00Z",
                            "in_reply_to": None,
                            "visibility": "shared",
                            "source_ref": "seed",
                            "thread_refs": [],
                        },
                    }
                ],
                head_updates=[
                    {
                        "series_kind": "interaction_stream",
                        "series_id": "main",
                        "new_head_ref": "prompt",
                        "expected_head_ref": None,
                        "expected_head_version": 0,
                    }
                ],
            )
        if stress or hot_limit or active_limit:
            decay = {}
            if hot_limit:
                decay["max_atoms"] = hot_limit
                decay["max_proposed_atoms"] = service.memory_policy()["decay"][
                    "max_proposed_atoms"
                ]
            if active_limit:
                decay["max_active_atoms"] = active_limit
            service.configure_memory_policy(
                decay=decay or None,
                storage_cleanup={
                    "idle_after_seconds": 0,
                    "min_interval_seconds": 5,
                    "compact_idempotency_after_seconds": 5,
                    "max_idempotency_compactions_per_tick": 64,
                    "journal_compaction": {
                        "max_events_per_segment": segment_events,
                        "min_events_per_segment": 8,
                        "retain_tail_events": 8,
                    },
                } if stress else None,
            )
        service.indexes.rebuild()
        return evidence
    finally:
        service.close()


def run(args):
    from cogito.amos import AmosClient, AmosRevisionConflict
    from cogito.executive.memory import AmosMemory

    if not __debug__:
        raise ValueError("Benchmark validation requires an interpreter without -O")
    with tempfile.TemporaryDirectory(prefix="amos-load-") as tmp:
        path = Path(tmp) / "private.db"
        if shutil.disk_usage(tmp).free < 2**30:
            raise RuntimeError("Insufficient temporary space")
        kinds = args.mix.split(",") if args.mix else MIX
        if args.completed_work and "save" not in kinds:
            raise ValueError("completed tasks require the save workload")
        if set(kinds) - {*MIX, "batch", "workspace", "evidence", "advance", "save", "put", "lifecycle"}:
            raise ValueError("unknown workload class")
        evidence = seed(
            path,
            args.atoms,
            args.words,
            kinds,
            args.stress,
            args.active_limit,
            args.segment_events,
            args.hot_limit,
        )
        options = {"checkpoint_every": args.checkpoint_every} if args.checkpoint_every else {}
        if args.checkpoint_changes:
            options["checkpoint_changes"] = args.checkpoint_changes
        if args.bundle_project_receipt:
            options["transaction_captures"] = True
        if args.continuous_maintenance:
            options["continuous_maintenance"] = True
        if args.bounded_maintenance:
            options["bounded_maintenance"] = True
        if args.partition_journal:
            options["partition_journal"] = True
        if args.pace_model:
            options["pace_model"] = True
        if args.warm_recent:
            options["warm_recent"] = True
        if args.native_lsa:
            options["native_lsa"] = True
        server = AmosHTTPServer(("127.0.0.1", 0), str(path), **options)
        monitor = Amos(path) if args.sample_seconds or args.settle_seconds else None
        seed_ids = json.dumps([f"item-{n}" for n in range(args.atoms)])
        samples = []
        post_policy = {}
        profile = None
        checkpoints = {}
        history_sizes = deque((5000, 25000, 55000, 100000) if args.history_probe else ())
        if args.trace_policy or args.history_probe:
            if __package__:
                from .history_probe import PhaseRecorder, backup, probe
            else:
                from history_probe import PhaseRecorder, backup, probe
            if args.trace_policy:
                profile = PhaseRecorder(server.policy_worker_amos)
        windows = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
        settle = {}
        stopped = []
        wire = Counter()
        wire_lock = threading.Lock()

        class MeteredHandler(server.RequestHandlerClass):
            def send_header(self, keyword, value):
                if keyword == "Content-Length":
                    with wire_lock:
                        wire["responses"] += 1
                        wire["response_bytes"] += int(value)
                        wire["request_body_bytes"] += int(
                            self.headers.get("Content-Length", 0)
                        )
                return super().send_header(keyword, value)

        server.RequestHandlerClass = MeteredHandler
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        client = AmosClient(
            f"http://127.0.0.1:{server.server_port}",
            timeout=30,
            amos_checkout=Path(amos.__file__).resolve().parents[2],
        )
        memory = AmosMemory(client, namespace="load-test", agent_id="load-test")
        if args.unpooled_writes:
            client.pooled_writes = False
        if args.full_captures:
            client.compact_captures = False
        if args.reuse_loaded_project:
            if not hasattr(client, "reuse_loaded_project"):
                raise ValueError("requires the paired Jev client with guarded load reuse")
            client.reuse_loaded_project = True
        if args.bundle_project_receipt:
            if not hasattr(client, "bundle_project_receipt"):
                raise ValueError("requires the paired Jev client with transaction capture support")
            client.bundle_project_receipt = True
        if args.compact_project_operations:
            if not hasattr(client, "compact_project_operations"):
                raise ValueError("requires the paired Jev operation history reader")
            client.compact_project_operations = True
        if args.compact_project_work:
            if not hasattr(client, "compact_project_work"):
                raise ValueError("requires the paired Jev project directory reader")
            client.compact_project_work = True
        if args.repeat_work_read:
            client.reuse_project_snapshot = False
        try:
            if args.write_trace and not hasattr(client, "write_operation"):
                raise ValueError("stage timing requires an instrumented client")
            writes = ProjectWrites(path, memory, kinds, args)
            capacity = project_capacity(server.amos, kinds, args.calls)
            if capacity["pressure_expected"] or capacity["catchup_retention_risk"]:
                warning = ("project retention pressure" if capacity["pressure_expected"]
                           else "retention at risk during lifecycle catch-up")
                print(json.dumps({"warning": warning, **capacity}),
                      file=sys.stderr, flush=True)
        except BaseException:
            client.close()
            server.shutdown()
            thread.join()
            server.server_close()
            raise
        checks = []
        slot_ms = defaultdict(list)
        trace = WriteTrace(server, client, path) if args.write_trace else None
        timings = defaultdict(list)
        failures = Counter()
        counts = Counter()
        packets = set()
        commits = {}
        cpu = time.process_time()
        worker_cpu = resource.getrusage(resource.RUSAGE_CHILDREN)

        def capture(key):
            return client.capture_event(
                source_type="test",
                source_ref=key,
                payload={"value": key},
                actor="load-test",
                scope=SCOPE,
                idempotency_key=key,
            )

        def operation(kind, n, scheduled):
            delay = scheduled - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            started = time.monotonic()
            remaining = 30 - (started - scheduled)
            key = f"trial-{n}"
            before = trace.counters() if trace else None
            cpu_start = time.process_time()
            context = (
                client.write_operation(timeout=max(0, remaining), trace_id=key)
                if hasattr(client, "write_operation") else nullcontext()
            )
            with context:
                result = execute(kind, n, scheduled)
            if args.window_seconds:
                result[2]["arrival"] = (n / args.rate, started - scheduled)
            if trace:
                trace.finish(key, kind, scheduled, started, time.monotonic(),
                             time.process_time() - cpu_start, before)
            return result

        def execute(kind, n, scheduled):
            record = {"packets": []}
            try:
                if time.monotonic() - scheduled >= 30:
                    raise TimeoutError("load generator behind")
                if kind == "exact":
                    ref = f"item-{n % args.atoms}"
                    data = client.retrieve_atom(ref, **READ)
                    if not data["item"]:
                        record["error"] = data["omissions"][0]["reason"]
                    else:
                        assert data["item"]["atom_ref"] == ref
                elif kind == "batch":
                    refs = [f"item-{i}" for i in range(min(args.atoms, 128))]
                    data = client.get_canonical_records(atom_ids=refs, heads=[], **READ)
                    if set(data["items_by_id"]) != set(refs):
                        reasons = {
                            item["reason"]
                            for item in data["atoms"]
                            if item.get("reason")
                        }
                        record["error"] = ",".join(sorted(reasons)) or "incomplete"
                        record["missing_batch_records"] = len(
                            set(refs) - set(data["items_by_id"])
                        )
                elif kind == "evidence":
                    data = client.retrieve_evidence_batch(evidence, **READ)
                    assert len(data["items"]) == len(evidence)
                    assert all(item["status"] == "found" for item in data["items"])
                    record["packets"].extend(
                        item["packet_id"] for item in data["items"]
                    )
                elif kind == "workspace":
                    data = client.compile_cognitive_workspace(
                        current_event_ref="prompt",
                        conversation_id="main",
                        token_or_byte_budget={"bytes": 48000},
                        **READ,
                    )
                    assert data["temporal_context"][-1]["atom_ref"] == "prompt"
                elif kind in {"put", "advance", "save", "lifecycle"}:
                    record["write_check"] = writes.run(kind, n)
                    if kind != "put" and args.noisy_project:
                        record["slot_class"] = "busy" if (n // len(kinds)) % 5 else "quiet"
                    data = {}
                elif kind == "capture":
                    captured = capture(f"capture-{n}")
                    assert captured["evidence"]["evidence_id"]
                    record["commit"] = (
                        f"capture-{n}",
                        captured["evidence"]["evidence_id"],
                    )
                    data = {}
                elif kind == "transition":
                    receipt = memory.transition(
                        "project",
                        f"run-{n}",
                        "Review evidence",
                        "active",
                        [],
                        f"step-{n}",
                        {},
                        work_details={"summary": "review " * args.words},
                    )
                    assert receipt
                    record["commit"] = (f"step-{n}", receipt)
                    data = {}
                elif kind == "packet":
                    data = client.retrieve(cues=[f"review evidence {n}"], **READ)
                    if not data["items"]:
                        record["empty_packets"] = 1
                    assert data["items"]
                    record["compact_packets"] = int(
                        any(
                            i["rendered_content"].get("payload_location")
                            for i in data["items"]
                        )
                    )
                else:
                    context = {"project_id": "project-0", "bind_page_sources": True}
                    if kind == "scoped":
                        context["require_scoped_seeds"] = True

                    def frame():
                        return client.compile_memory_frame(
                            need="Review project evidence and the latest report",
                            purpose="review",
                            depth="working_frame",
                            task_context=context,
                            token_budget=4000,
                            **READ,
                        )

                    data = frame()
                    assert data["units"] and data["budget"]["used_bytes"] <= 16000
                    record["resident"] = len(data["source_atom_refs"])
                    record["truncated"] = int(bool(data["truncated"]))
                    if kind == "page":
                        page = data["page_index"][0]
                        trace = capture(f"trace-{n}")
                        record["commit"] = (
                            f"trace-{n}",
                            trace["evidence"]["evidence_id"],
                        )
                        for attempt in range(3):
                            try:
                                loaded = client.load_memory_page(
                                    **(
                                        {"allow_evidence_advance": True}
                                        if getattr(
                                            client,
                                            "supports_coherent_work_reads",
                                            False,
                                        )
                                        else {}
                                    ),
                                    frame_id=data["frame_id"],
                                    revision=data["revision"],
                                    page=page,
                                    need="Review evidence",
                                    purpose="review",
                                    depth="focused",
                                    token_budget=4000,
                                    **READ,
                                )
                                assert loaded["units"] and not loaded.get("omissions")
                                break
                            except AmosRevisionConflict:
                                if attempt == 2:
                                    raise
                                record["refresh"] = attempt + 1
                                record["packets"].append(data["frame_id"])
                                data = frame()
                                page = next(
                                    p
                                    for p in data["page_index"]
                                    if all(
                                        p.get(k) == page.get(k)
                                        for k in (
                                            "source_atom_refs",
                                            "relationship_refs",
                                            "source_revision_digest",
                                            "unit_ref",
                                        )
                                    )
                                )
                packet = data.get("packet_id") or data.get("frame_id")
                if packet:
                    record["packets"].append(packet)
            except Exception as exc:  # noqa: BLE001 - every failed attempt counts
                record["error"] = getattr(exc, "error_code", None) or type(exc).__name__
            elapsed = time.monotonic() - scheduled
            if elapsed > 30:
                record["error"] = "deadline"
            return kind, elapsed, record

        def collect(future):
            kind, seconds, row = future.result()
            timings[kind].append(seconds * 1000)
            if args.window_seconds:
                arrival, wait = row.pop("arrival")
                window = int(arrival // args.window_seconds) * args.window_seconds
                entry = windows[window][kind]
                entry["total"].append(seconds * 1000)
                entry["start_delay"].append(wait * 1000)
                entry["execution"].append((seconds - wait) * 1000)
            error = row.pop("error", "")
            slot = row.pop("slot_class", None)
            if slot:
                slot_ms[(kind, slot)].append(seconds * 1000)
            if error:
                failures[f"{kind}.{error}"] += 1
            receipts = row.pop("packets")
            counts["feedback_reads"] += len(receipts)
            packets.update(receipts)
            saved = row.pop("commit", None)
            check = row.pop("write_check", None)
            if check:
                checks.append(check)
            if saved:
                commits[saved[0]] = saved[1]
            counts.update(row)

        try:
            peak_wait = peak_wal = 0
            next_tick = time.monotonic() + 5
            next_sample = time.monotonic() + args.sample_seconds
            verified_packets = set()
            with ThreadPoolExecutor(max_workers=args.clients) as pool:
                start = time.monotonic()
                if profile:
                    profile.started = start
                futures = deque()
                max_pending = 0
                peak_events = []
                for n in range(args.calls):
                    scheduled = start + n / args.rate
                    if n % 100 == 0 and (
                        shutil.disk_usage(tmp).free < 8 * 2**30
                        or sum(p.stat().st_size for p in Path(tmp).glob("*.db*") if p.exists())
                        > 8 * 2**30
                    ):
                        stopped.append("private fixture disk limit")
                        break
                    time.sleep(max(0, scheduled - time.monotonic()))
                    while futures and futures[0].done():
                        collect(futures.popleft())
                    if args.sample_seconds and scheduled >= next_sample:
                        sampled_at = time.monotonic()
                        done = sum(f.done() for f in futures)
                        active = sum(f.running() for f in futures)
                        sample = sample_maintenance(monitor, server, start, seed_ids)
                        sample.update(
                            uncollected=len(futures), completed_waiting=done, executing=active,
                            queued=len(futures) - active - done,
                            sample_delay_ms=round(1000 * (sampled_at - next_sample), 3),
                        )
                        if history_sizes and sample["revision"] >= history_sizes[0]:
                            size = history_sizes.popleft()
                            checkpoint = path.parent / f"checkpoint-{size}.db"
                            backup(monitor.store, checkpoint)
                            checkpoints[size] = checkpoint
                        sample["failures"] = sum(failures.values())
                        sample["wal_bytes"] = peak_wal
                        unique = packets - verified_packets
                        sample["missing"] = sum(
                            monitor.store.get_packet_feedback_receipt(p) is None for p in unique
                        )
                        verified_packets.update(unique)
                        sample["sampling_ms"] = round(1000 * (time.monotonic() - sampled_at), 3)
                        samples.append(sample)
                        next_sample += args.sample_seconds
                        print(json.dumps(sample, sort_keys=True), file=sys.stderr, flush=True)
                        if args.stop_on_failure:
                            if sample["missing"] or failures:
                                stopped.append("lost feedback or failed request")
                            if sample["active"] != args.atoms or not sample["latent"]:
                                stopped.append("changed seed lifecycle or lost latent model")
                            if any(w["errors"] for w in sample["workers"].values()):
                                stopped.append("maintenance error")
                            if len(samples) >= 3 and all(
                                (s["input_age_s"] or 0) > 30 or s["eligible_age_s"] > 30
                                for s in samples[-3:]
                            ):
                                stopped.append("persistent maintenance backlog")
                            if len(samples) >= 3 and all(
                                s["uncollected"] > args.clients for s in samples[-3:]
                            ):
                                stopped.append("persistent client backlog")
                            if stopped:
                                break
                    peak_wait = max(
                        peak_wait, server.amos.store.writer_status()["waiting"]
                    )
                    wal = Path(str(path) + "-wal")
                    peak_wal = max(peak_wal, wal.stat().st_size if wal.exists() else 0)
                    if args.stress and scheduled >= next_tick:
                        server.memory_policy_worker.request_tick(trigger="benchmark")
                        next_tick = scheduled + 5
                    futures.append(
                        pool.submit(operation, kinds[n % len(kinds)], n, scheduled)
                    )
                    if len(futures) > max_pending:
                        max_pending = len(futures)
                        if len(peak_events) < 32:
                            peak_events.append({
                                "depth": max_pending, "scheduled_s": round(n / args.rate, 4),
                                "delay_ms": round(1000 * (time.monotonic() - scheduled), 3),
                                "done": sum(f.done() for f in futures),
                                "running": sum(f.running() for f in futures),
                                "latest_sample_s": samples[-1]["elapsed_s"] if samples else None,
                                "workers": server.continuous.status()
                                if getattr(server, "continuous", None) else {},
                            })
                    if max_pending > max(args.clients * 2, 30 * args.rate):
                        raise RuntimeError("Pending work exceeds the deadline window")
                for future in futures:
                    collect(future)
            elapsed = time.monotonic() - start
            used_cpu = time.process_time() - cpu
            writer = server.amos.store.writer_status()
            cache = server.vector_model_snapshots
            if monitor:
                final = sample_maintenance(monitor, server, start, seed_ids)
                samples.append(final)
                if args.settle_seconds:
                    cleanup = monitor.memory_policy()["storage_cleanup"]
                    until = time.monotonic() + args.settle_seconds
                    last = final
                    while time.monotonic() < until and not caught_up(last, cleanup):
                        time.sleep(0.2)
                        last = sample_maintenance(monitor, server, start, seed_ids)
                    settle = {
                        "after": last, "caught_up": caught_up(last, cleanup),
                        "seconds": round(last["elapsed_s"] - final["elapsed_s"], 3),
                    }
                    if args.post_policy_seconds and not stopped:
                        prior_runs = server.memory_policy_worker.status()["run_count"]
                        deadline = time.monotonic() + args.post_policy_seconds
                        while time.monotonic() < deadline:
                            status = server.memory_policy_worker.status()
                            if status["run_count"] > prior_runs and not status["running"]:
                                sample = sample_maintenance(monitor, server, start, seed_ids)
                                post_policy = {
                                    "after": sample, "caught_up": caught_up(sample, cleanup),
                                    "worker": status["last_result"]["status"],
                                }
                                if post_policy["caught_up"] and post_policy["worker"] == "completed":
                                    break
                            time.sleep(0.2)
        finally:
            if monitor:
                monitor.close()
            if trace:
                trace.close()
            writes.close()
            client.close()
            server.shutdown()
            thread.join()
            server.server_close()
        service = Amos(path)
        try:
            policy = server.memory_policy_worker.status()
            children = resource.getrusage(resource.RUSAGE_CHILDREN)
            model = (
                service.store.model_readiness()
                if hasattr(service.store, "model_readiness")
                else None
            )
            drain = {}
            lifecycle = dict(
                service.store.conn.execute(
                    "SELECT lifecycle_state,count(*) FROM amos_atoms "
                    "WHERE id LIKE 'item-%' GROUP BY lifecycle_state"
                )
            )
            if args.stress and model and not args.settle_seconds and not stopped:
                # Report pre-drain state and explicit catch-up separately.
                cleanup = service.memory_policy()["storage_cleanup"]
                drain["before"] = service.policy._queue_pressure(cleanup, False)
                started = time.monotonic()
                service.indexes._rebuild_derived_indexes(rebuild_text_index=False)
                drain["rebuild_s"] = time.monotonic() - started
                drain["refreshed_model"] = service.store.model_readiness()
                # Allow the last idempotency entries to age into eligibility.
                time.sleep(6)
                drain["policy_status"] = service.run_memory_policy(
                    trigger="benchmark_drain"
                )["status"]
                drain["after"] = service.policy._queue_pressure(cleanup, False)
            invalid = sum(not writes.verify(service.store, check) for check in checks)
            for key, ref in commits.items():
                record = service.store.get_evidence(ref)
                saved = service.store.get_idempotency(
                    service.store.conn, "load-test", key
                )
                if not record or not saved:
                    invalid += 1
                elif key.startswith("step-"):
                    payload = record["payload"]
                    event_id = payload.get("event_id") or payload.get("event", {}).get(
                        "event_id"
                    )
                    head = service.store.get_memory_head(
                        scope=SCOPE,
                        series_kind="project_work",
                        series_id="run-" + key[5:],
                    )
                    if (
                        not head
                        or head["head_version"] != 1
                        or head["journal_event_id"] != event_id
                        or saved["event_id"] != event_id
                    ):
                        invalid += 1
                elif record["source_ref"] != key or record["payload"] != {"value": key}:
                    invalid += 1

            def stats(times):
                ordered = sorted(times)
                return {
                    "n": len(times),
                    **{
                        f"p{q}": round(ordered[math.ceil(q * len(times) / 100) - 1], 3)
                        for q in (50, 95, 99)
                    },
                }

            return {
                "parameters": vars(args),
                "solver": "native_worker" if args.native_lsa else "python",
                "capacity_forecast": capacity,
                "retention": retention_audit(service) if args.trace_policy else None,
                "fixture_bytes": sum(p.stat().st_size for p in path.parent.glob("*.db*")),
                "slot_ms": {f"{kind}.{slot}": stats(times) for (kind, slot), times in slot_ms.items()},
                "project_writes_by_slot": writes.slot_counts,
                "terminal_heads": dict(service.store.conn.execute(
                    "SELECT a.lifecycle_state,count(*) FROM amos_memory_heads h "
                    "JOIN amos_atoms a ON h.head_ref=a.id WHERE h.series_id LIKE 'cycle-%' "
                    "AND json_extract(a.payload,'$.status')='closed' GROUP BY a.lifecycle_state"
                )) if "lifecycle" in kinds else {},
                "post_policy": post_policy,
                "policy_profile": profile.report() if profile else None,
                "history": {
                    size: probe(file, bounded=args.bounded_maintenance, pinned=args.pinned_reader,
                                segments=args.segment_probe)
                    for size, file in checkpoints.items()
                },
                "windows_ms": {
                    offset: {kind: {metric: stats(times) for metric, times in measurements.items()}
                             for kind, measurements in kinds_in_window.items()}
                    for offset, kinds_in_window in windows.items()
                },
                "samples": samples,
                "stopped": stopped,
                "automatic_settle": settle,
                "continuous": server.continuous.status() if getattr(server, "continuous", None) else {},
                "decay_limits": {
                    k: v
                    for k, v in service.memory_policy()["decay"].items()
                    if k in {"max_atoms", "max_active_atoms", "max_proposed_atoms"}
                },
                "seed_lifecycle": lifecycle,
                "elapsed_s": elapsed,
                "wire": wire,
                "commit_checks": len(commits) + len(checks),
                "write_trace": trace.summary() if trace else None,
                "precheckpoints": server.checkpoints.status() if getattr(server, "checkpoints", None) else {},
                "invalid_commits": invalid,
                "writer_lanes": writer.get("lane_timing"),
                "peak_writer_waiters": peak_wait,
                "peak_wal_bytes": peak_wal,
                "maintenance_errors": policy["error_count"],
                "maintenance_runs": policy["run_count"],
                "cache_hits": getattr(cache, "hits", None),
                "cache_misses": getattr(cache, "misses", None),
                "live_events": service.store.journal_storage_status()[
                    "live_event_count"
                ],
                "model": model,
                "manual_drain": drain,
                "max_uncollected": max_pending,
                "new_queue_peaks": peak_events,
                "worker_cpu_s": children.ru_utime
                + children.ru_stime
                - worker_cpu.ru_utime
                - worker_cpu.ru_stime,
                "worker_peak_rss_kib": children.ru_maxrss,
                "successful_per_s": (sum(map(len, timings.values())) - sum(failures.values()))
                / max(1e-9, elapsed, sum(map(len, timings.values())) / args.rate),
                "milliseconds_including_failures": {
                    k: stats(v) for k, v in timings.items()
                },
                "failures": failures,
                "counts": counts,
                "packet_ids": len(packets),
                "missing_receipts": sum(
                    service.store.get_packet_feedback_receipt(p) is None
                    for p in packets
                ),
                "cpu_s": used_cpu,
                "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                "revision": service.store.graph_version(),
                "latent_tokens": len(service.store.list_token_latent_vectors()),
                "replay": service.verify_replay()["status"],
                "journal": service.verify_journal_chain()["status"],
            }
        finally:
            service.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name, default in dict(
        atoms=64, words=32, calls=32, clients=4, rate=2.0
    ).items():
        parser.add_argument("--" + name, type=type(default), default=default)
    parser.add_argument("--mix", default="", help="comma-separated route names")
    parser.add_argument("--value-bytes", type=int, default=16, help="ASCII bytes per put")
    parser.add_argument("--write-trace", action="store_true")
    parser.add_argument("--noisy-project", action="store_true",
                        help="direct four out of five update cycles to one project slot")
    parser.add_argument("--project-lifetime", type=int, default=12,
                        help="revisions from start to explicit closure for the lifecycle workload")
    parser.add_argument("--continuous-maintenance", action="store_true")
    parser.add_argument("--bounded-maintenance", action="store_true")
    parser.add_argument("--partition-journal", action="store_true")
    parser.add_argument("--pace-model", action="store_true")
    parser.add_argument("--warm-recent", action="store_true")
    parser.add_argument("--native-lsa", action="store_true",
                        help="diagnostic only, requires a prepared CPython 3.12 package")
    parser.add_argument("--sample-seconds", type=int, default=0)
    parser.add_argument("--trace-policy", action="store_true")
    parser.add_argument("--history-probe", action="store_true",
                        help="diagnostic only, replay isolated copies near 5k, 25k, 55k, 100k")
    parser.add_argument("--segment-probe", action="store_true",
                        help="measure fixed capture batches on each offline history after collection")
    parser.add_argument("--pinned-reader", action="store_true")
    parser.add_argument("--window-seconds", type=int, default=0)
    parser.add_argument("--post-policy-seconds", type=int, default=0,
                        help="wait for another scheduled policy pass after catch-up")
    parser.add_argument("--settle-seconds", type=int, default=0,
                        help="allow automatic catch-up, never run a manual drain")
    parser.add_argument("--stop-on-failure", action="store_true")
    parser.add_argument("--checkpoint-every", type=int, default=0,
                        help="experiment with PASSIVE checkpoints every N writer admissions")
    parser.add_argument("--checkpoint-changes", type=int, default=0)
    parser.add_argument("--unpooled-writes", action="store_true")
    parser.add_argument("--full-captures", action="store_true")
    parser.add_argument("--repeat-work-read", action="store_true")
    parser.add_argument("--reuse-loaded-project", action="store_true")
    parser.add_argument("--bundle-project-receipt", action="store_true")
    parser.add_argument("--initial-operations", type=int, default=0)
    parser.add_argument("--append-operations", action="store_true")
    parser.add_argument("--compact-project-operations", action="store_true")
    parser.add_argument("--completed-work", type=int, default=0,
                        help="seed completed task/run pairs and renew one active lease per save")
    parser.add_argument("--compact-project-work", action="store_true")
    parser.add_argument(
        "--active-limit", type=int, help="private fixture active record capacity"
    )
    parser.add_argument(
        "--hot-limit",
        type=int,
        help="private fixture combined active and proposed capacity",
    )
    parser.add_argument(
        "--segment-events", type=int, default=64, help="stress fixture journal batch"
    )
    parser.add_argument(
        "--stress",
        action="store_true",
        help="accelerate maintenance on the private fixture",
    )
    args = parser.parse_args()
    if (args.bounded_maintenance or args.pace_model or args.warm_recent
            or args.native_lsa or args.partition_journal):
        args.continuous_maintenance = True
    if min(args.sample_seconds, args.settle_seconds) < 0 or (
        args.stop_on_failure and not args.sample_seconds
    ):
        parser.error("use nonnegative intervals and enable sampling for stop-on-failure")
    if args.segment_events < 8 or any(
        limit is not None and limit < 1 for limit in (args.hot_limit, args.active_limit)
    ):
        parser.error("invalid fixture capacity")
    if not args.stress and args.segment_events != 64:
        parser.error("segment override requires --stress")
    if args.segment_probe and not (args.history_probe and args.bounded_maintenance):
        parser.error("use --segment-probe with --history-probe and --bounded-maintenance")
    if args.post_policy_seconds < 0 or args.window_seconds < 0 or (
        args.post_policy_seconds and not args.settle_seconds
    ) or (args.history_probe and not args.sample_seconds) or (args.pinned_reader and not args.history_probe):
        parser.error("invalid time window, post-policy wait or history settings")
    if args.repeat_work_read and (args.reuse_loaded_project or args.bundle_project_receipt):
        parser.error("incompatible project read options")
    if not 0 <= args.initial_operations <= 4096:
        parser.error("select 0 to 4096 initial operations per project")
    if not 0 <= args.completed_work <= 1024:
        parser.error("select 0 to 1024 completed tasks per project")
    if args.compact_project_work and not (args.bundle_project_receipt and args.completed_work >= 64):
        parser.error("use bundled receipts and at least 64 completed tasks for compact work")
    if args.compact_project_operations and not (
        args.bundle_project_receipt and (args.initial_operations or args.append_operations)
    ):
        parser.error("use bundled receipts with initial or appended operations")
    if args.project_lifetime < 2:
        parser.error("a lifecycle requires at least two revisions")
    if (
        not math.isfinite(args.rate)
        or min(args.atoms, args.calls, args.rate, args.clients) <= 0
        or args.words < 0 or not 0 <= args.value_bytes <= 16 * 1024**2
        or args.checkpoint_every < 0
        or args.checkpoint_changes < 0 or (args.checkpoint_every and args.checkpoint_changes)
    ):
        parser.error("invalid workload size")
    print(json.dumps(run(args), sort_keys=True))
