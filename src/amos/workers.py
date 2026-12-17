"""Worker artifacts for AMOS v1 operations."""

from __future__ import annotations

import secrets
import sqlite3
import threading
import time
from collections.abc import Callable
from contextlib import closing
from typing import Any, Mapping, Sequence

from .errors import ValidationError
from .service import Amos


class ContinuousMaintenance:
    """Independently pace derived publications and bounded storage work.

    Each lane owns a service and connection. No canonical lifecycle changes,
    pressure retention overrides or forced policy runs originate here.
    """

    def __init__(self, factory, admission, *, bounded=False, pace_model=False, warm_idle=None,
                 native_lsa=False, partition_journal=False):
        self._admission = admission
        self._pace_model = pace_model
        self._warm_idle = warm_idle
        self._model_due = None
        self._max_build = 0.0
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._services = {}
        self._threads = {}
        self._stats = {}
        try:
            for name in ("model", "journal", "idempotency"):
                self._services[name] = factory()
                if bounded and name == "model":
                    self._services[name].indexes.group_documents = True
                if native_lsa and name == "model":
                    self._services[name].indexes.native_lsa = True
                if (bounded or partition_journal) and name == "journal":
                    store = self._services[name].store
                    store.journal_proofs = {}
                    store.partition_journal = partition_journal
                    if partition_journal:
                        # Leave room for a typical publication to finish before
                        # its passive checkpoint. Keep an automatic fallback.
                        store.conn.execute("PRAGMA wal_autocheckpoint=4096")
                self._stats[name] = dict(
                    runs=0, completed=0, errors=0, deferred=0,
                    stale=0, running=False, last_ms=0, max_ms=0,
                )
                self._threads[name] = threading.Thread(
                    name="amos-continuous-" + name, target=self._loop,
                    args=(name,), daemon=True,
                )
        except BaseException:
            for service in self._services.values():
                service.close()
            raise

    def start(self):
        for thread in self._threads.values():
            thread.start()

    def stop(self):
        self._stop.set()
        for thread in self._threads.values():
            thread.join()
        for service in self._services.values():
            service.close()

    def status(self):
        with self._lock:
            return {k: dict(v) for k, v in self._stats.items()}

    def _allowed(self):
        return not self._stop.is_set() and self._admission().get("allowed", False)

    def _loop(self, name):
        service = self._services[name]
        service.store.set_write_lane("maintenance")
        stats = self._stats[name]
        delay = 0.25
        while not self._stop.wait(delay):
            start = time.monotonic()
            with self._lock:
                stats["running"] = True
            delay = 0.5 if name == "model" else 0.25
            try:
                status, count = self._step(name, service)
                with self._lock:
                    if status in ("deferred", "stale"):
                        stats[status] += 1
                    if count or status == "stale":
                        elapsed = round(1000 * (time.monotonic() - start), 2)
                        stats["runs"] += 1
                        stats["completed"] += count
                        stats["last_ms"] = elapsed
                        stats["max_ms"] = max(stats["max_ms"], elapsed)
                if count and name != "model":
                    delay = 0.04
            except Exception as exc:
                with self._lock:
                    stats["errors"] += 1
                    stats["last_error"] = type(exc).__name__
                delay = 2.0
            finally:
                with self._lock:
                    stats["running"] = False

    def _step(self, name, service):
        if not self._allowed():
            return "deferred", 0
        policy = service.memory_policy()
        if not policy["enabled"]:
            return "disabled", 0

        def allowed():
            return self._allowed() and service.memory_policy() == policy

        store = service.store
        if name == "model":
            options = policy["maintenance"]
            if not (options["enabled"] and options["rebuild_indexes"]):
                return "disabled", 0
            start = time.monotonic()
            visibility = store.model_fences()[1]
            if self._pace_model and self._model_due:
                due, old_policy, fence, published = self._model_due
                if (start < due and visibility == fence and policy == old_policy
                        and published == store.published_model()):
                    return "coalesced", 0
            self._model_due = None
            result = service.indexes._rebuild_derived_indexes(
                rebuild_text_index=False, online=True, can_publish=allowed,
            )
            count = int(
                result["status"] == "rebuilt" or result.get("published_partial_progress", False)
            )
            if count and self._pace_model:
                # Measure from input capture, leaving two observed build times
                # plus three seconds for a retry, scheduling and admission.
                self._max_build = max(self._max_build, time.monotonic() - start)
                period = max(0, min(12, 27 - 2 * self._max_build))
                self._model_due = (start + period, policy, visibility, store.published_model())
            if count and self._warm_idle:
                warmed = service.indexes.prime_recent(
                    allowed=lambda: self._allowed() and self._warm_idle()
                    and not store.writer_status()["waiting"],
                )
                with self._lock:
                    stats = self._stats["model"]
                    stats["warmed"] = stats.get("warmed", 0) + warmed
            return result["status"], count
        cleanup = policy["storage_cleanup"]
        if not cleanup["enabled"] or cleanup["trigger"] == "idle":
            return "disabled", 0
        if name == "idempotency":
            age = cleanup["compact_idempotency_after_seconds"]
            limit = min(cleanup["max_idempotency_compactions_per_tick"], cleanup["write_batch_size"])
            if age is None or not limit:
                return "disabled", 0
            result = store.compact_idempotency_responses(
                older_than=service.policy._iso_before_seconds(age),
                max_rows=limit, can_publish=allowed,
            )
            return result["status"], result["rows"]

        spec = cleanup["journal_compaction"]
        if not spec["enabled"]:
            return "disabled", 0
        queue = service.policy._queue_pressure(cleanup, False)["journal"]
        if queue["rows"] < min(1024, spec["min_events_per_segment"]):
            return "idle", 0
        # Coalesce small bursts. Bound the oldest eligible event's wait
        # even on a busy store whose normal cleanup only runs when idle.
        if not (queue["catchup"] or queue["capped"] or queue["oldest_age_seconds"] >= 5):
            return "idle", 0
        result = store.compact_journal_segment(
            max_segment_bytes=spec["max_segment_bytes"],
            max_events=spec["max_events_per_segment"],
            min_events=spec["min_events_per_segment"],
            retain_tail_events=spec["retain_tail_events"],
            retain_snapshots=spec["retain_snapshots"],
            retain_full_segments=spec["retain_full_segments"],
            incremental=True,
            can_publish=allowed,
        )
        if result["status"] == "error":
            raise RuntimeError(result["reason"])
        build = result.get("snapshot_build")
        if build:
            with self._lock:
                record = self._stats[name]
                record[build] = record.get(build, 0) + 1
        return result["status"], result.get("compacted_event_count", 0)


class PassiveCheckpointWorker:
    """Optional early WAL work on a dedicated connection, never on a request.

    Keep SQLite's automatic checkpoint threshold as a safety net. PASSIVE
    leaves pinned pages for later. Coalesce work and never retry on a busy
    loop. A failure stops this optimization and leaves normal WAL handling.
    """

    def __init__(self, store, interval: int, *, changes: int = 0):
        self.store = store
        self.interval = interval
        self.changes = changes
        self._changed = 0
        self._wake = threading.Event()
        self._done = threading.Event()
        self._lock = threading.Lock()
        self._counts = {"attempts": 0, "incomplete": 0, "errors": 0}
        self._thread = threading.Thread(
            name="amos-passive-checkpoint", target=self._run, daemon=True,
        )

    def start(self):
        self._thread.start()

    def stop(self):
        self._done.set()
        self._wake.set()
        self._thread.join()

    def notify(self, changed: int):
        with self._lock:
            self._changed += changed
            if self._changed >= self.changes:
                self._wake.set()

    def status(self):
        with self._lock:
            return {**self._counts, "interval": self.interval, "changes": self.changes,
                    "running": self._thread.is_alive()}

    def _run(self):
        previous = 0
        delay = 0.01
        try:
            uri = self.store.path.resolve().as_uri() + "?mode=rw"
            with closing(sqlite3.connect(uri, uri=True, timeout=0, isolation_level=None)) as conn:
                conn.execute("PRAGMA synchronous=NORMAL")
                while not self._done.wait(delay):
                    if self.changes:
                        self._wake.wait()
                        if self._done.is_set():
                            return
                        with self._lock:
                            self._wake.clear()
                            self._changed = 0
                    else:
                        timing = self.store.writer_status()["lane_timing"]
                        count = sum(stats["count"] for stats in timing.values())
                        if count - previous < self.interval:
                            delay = min(delay * 2, 0.25)
                            continue
                        delay = 0.01
                        previous = count
                    started = time.monotonic()
                    busy, frames, copied = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                    with self._lock:
                        self._counts["attempts"] += 1
                        self._counts["incomplete"] += int(bool(busy) or frames != copied)
                        self._counts["max_frames"] = max(self._counts.get("max_frames", 0), frames)
                        self._counts["max_ms"] = max(self._counts.get("max_ms", 0),
                                                     (time.monotonic() - started) * 1000)
        except sqlite3.Error:
            with self._lock:
                self._counts["errors"] += 1


class ExpiringMaintenanceLeaseGate:
    """Bounded, crash-safe admission gate for background maintenance.

    Leases intentionally live in the AMOS process rather than canonical memory:
    they coordinate transient foreground recovery and disappear on restart. A
    monotonic expiry makes a dead holder self-releasing without trusting wall
    clock adjustments.
    """

    DEFAULT_TTL_SECONDS = 180.0
    MAX_TTL_SECONDS = 900.0

    def __init__(
        self,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        epoch_time: Callable[[], float] = time.time,
    ):
        self._monotonic = monotonic
        self._epoch_time = epoch_time
        self._lock = threading.Lock()
        self._leases: dict[str, dict[str, Any]] = {}

    def acquire(
        self,
        *,
        owner_ref: str,
        reason: str,
        ttl_seconds: float | int | None = None,
    ) -> dict[str, Any]:
        owner_ref = str(owner_ref or "").strip()
        reason = str(reason or "").strip()
        if not owner_ref:
            raise ValidationError("maintenance lease owner_ref is required")
        if not reason:
            raise ValidationError("maintenance lease reason is required")
        ttl = self._normalize_ttl(ttl_seconds)
        now = self._monotonic()
        lease_id = "maintenance-lease:" + secrets.token_hex(16)
        with self._lock:
            self._prune_locked(now)
            replaced = [
                existing_id
                for existing_id, lease in self._leases.items()
                if lease["owner_ref"] == owner_ref
                and lease["reason"] == reason
            ]
            for existing_id in replaced:
                self._leases.pop(existing_id, None)
            self._leases[lease_id] = {
                "lease_id": lease_id,
                "owner_ref": owner_ref,
                "reason": reason,
                "acquired_at_epoch_seconds": self._epoch_time(),
                "expires_at_monotonic": now + ttl,
                "ttl_seconds": ttl,
            }
            return {
                **self._public_lease_locked(
                    self._leases[lease_id], now=now
                ),
                "replaced_lease_count": len(replaced),
            }

    def renew(
        self,
        *,
        lease_id: str,
        ttl_seconds: float | int | None = None,
    ) -> dict[str, Any]:
        lease_id = str(lease_id or "").strip()
        ttl = self._normalize_ttl(ttl_seconds)
        now = self._monotonic()
        with self._lock:
            self._prune_locked(now)
            lease = self._leases.get(lease_id)
            if lease is None:
                return {
                    "status": "not_found",
                    "lease_id": lease_id,
                    "active": False,
                }
            lease["expires_at_monotonic"] = now + ttl
            lease["ttl_seconds"] = ttl
            return {
                **self._public_lease_locked(lease, now=now),
                "status": "renewed",
            }

    def release(self, *, lease_id: str) -> dict[str, Any]:
        lease_id = str(lease_id or "").strip()
        now = self._monotonic()
        with self._lock:
            self._prune_locked(now)
            lease = self._leases.pop(lease_id, None)
            return {
                "status": "released" if lease is not None else "not_found",
                "lease_id": lease_id,
                "active": False,
            }

    def admission(self) -> dict[str, Any]:
        now = self._monotonic()
        with self._lock:
            self._prune_locked(now)
            leases = [
                self._public_lease_locked(lease, now=now)
                for lease in self._leases.values()
            ]
        retry_after = min(
            (float(lease["remaining_seconds"]) for lease in leases),
            default=0.0,
        )
        return {
            "allowed": not leases,
            "reason": None if not leases else "foreground_recovery_lease_active",
            "active_count": len(leases),
            "retry_after_seconds": round(retry_after, 3),
            "leases": sorted(leases, key=lambda lease: str(lease["lease_id"])),
        }

    def status(self) -> dict[str, Any]:
        admission = self.admission()
        return {
            "status": "open" if admission["allowed"] else "held",
            **admission,
            "default_ttl_seconds": self.DEFAULT_TTL_SECONDS,
            "max_ttl_seconds": self.MAX_TTL_SECONDS,
        }

    def _normalize_ttl(self, ttl_seconds: float | int | None) -> float:
        try:
            ttl = (
                self.DEFAULT_TTL_SECONDS
                if ttl_seconds is None
                else float(ttl_seconds)
            )
        except (TypeError, ValueError) as exc:
            raise ValidationError(
                "maintenance lease ttl_seconds must be numeric"
            ) from exc
        if ttl <= 0:
            raise ValidationError(
                "maintenance lease ttl_seconds must be positive"
            )
        return min(ttl, self.MAX_TTL_SECONDS)

    def _prune_locked(self, now: float) -> None:
        expired = [
            lease_id
            for lease_id, lease in self._leases.items()
            if float(lease["expires_at_monotonic"]) <= now
        ]
        for lease_id in expired:
            self._leases.pop(lease_id, None)

    def _public_lease_locked(
        self, lease: Mapping[str, Any], *, now: float
    ) -> dict[str, Any]:
        remaining = max(0.0, float(lease["expires_at_monotonic"]) - now)
        return {
            "status": "acquired",
            "lease_id": str(lease["lease_id"]),
            "owner_ref": str(lease["owner_ref"]),
            "reason": str(lease["reason"]),
            "active": remaining > 0,
            "ttl_seconds": float(lease["ttl_seconds"]),
            "remaining_seconds": round(remaining, 3),
            "acquired_at_epoch_seconds": float(
                lease["acquired_at_epoch_seconds"]
            ),
            "expires_at_epoch_seconds": round(self._epoch_time() + remaining, 3),
        }


class JournalProjector:
    def __init__(self, amos: Amos):
        self.amos = amos

    def verify_projection(self) -> dict[str, Any]:
        return {
            "journal": self.amos.verify_journal_chain(),
            "replay": self.amos.verify_replay(),
        }


class IndexMaintainer:
    def __init__(self, amos: Amos):
        self.amos = amos

    def rebuild(self) -> dict[str, Any]:
        return self.amos.indexes.rebuild(
            graph_version=self.amos.store.graph_version()
        )


class PacketCacheInvalidator:
    def __init__(self, amos: Amos):
        self.amos = amos

    def invalidate(self) -> dict[str, Any]:
        with self.amos.store.transaction() as conn:
            self.amos.store.clear_packet_cache(conn)
        return {"status": "invalidated", "graph_version": self.amos.store.graph_version()}


class CapacityGovernor:
    def __init__(self, amos: Amos):
        self.amos = amos

    def configure(
        self,
        *,
        hard_capacity_bytes: int,
        warning_ratio: float = 0.70,
        critical_ratio: float = 0.90,
    ) -> dict[str, Any]:
        return self.amos.configure_capacity_budget(
            hard_capacity_bytes=hard_capacity_bytes,
            warning_ratio=warning_ratio,
            critical_ratio=critical_ratio,
        )

    def report(self) -> dict[str, Any]:
        return self.amos.health_capacity()


class MemorySteward:
    def __init__(self, amos: Amos):
        self.amos = amos

    def run(
        self,
        *,
        scope: Mapping[str, Any] | None = None,
        approved_by: str | None = None,
    ) -> dict[str, Any]:
        return self.amos.run_steward(scope=scope, approved_by=approved_by)


class MemoryPolicyWorker:
    def __init__(self, amos: Amos):
        self.amos = amos

    def tick(
        self,
        *,
        force: bool = False,
        trigger: str = "worker",
        scope: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return self.amos.run_memory_policy(
            force=force,
            trigger=trigger,
            scope=scope,
            actor="svc:memory_policy",
        )


class BackgroundMemoryPolicyWorker:
    """Daemon worker for service-owned automatic memory policy maintenance."""

    def __init__(
        self,
        amos: Amos,
        *,
        interval_seconds: float = 60.0,
        actor: str = "svc:memory_policy",
        execution_lock: threading.Lock | threading.RLock | None = None,
        maintenance_admission: Callable[[], Mapping[str, Any]] | None = None,
    ):
        self.amos = amos
        self.interval_seconds = max(0.1, float(interval_seconds))
        self.actor = actor
        self.execution_lock = execution_lock
        self.maintenance_admission = maintenance_admission
        self._condition = threading.Condition()
        self._pending: list[dict[str, Any]] = []
        self._running = False
        self._stop = False
        self._thread: threading.Thread | None = None
        self._last_result: dict[str, Any] | None = None
        self._last_error: str | None = None
        self._run_count = 0
        self._error_count = 0
        self._deferred_count = 0
        self._last_deferred: dict[str, Any] | None = None

    def start(self) -> dict[str, Any]:
        with self._condition:
            if self._thread is not None and self._thread.is_alive():
                return self.status()
            self._stop = False
            self._thread = threading.Thread(
                target=self._loop,
                name="amos-memory-policy-worker",
                daemon=True,
            )
            self._thread.start()
            return self.status()

    def stop(self, *, timeout: float = 5.0) -> dict[str, Any]:
        with self._condition:
            self._stop = True
            self._condition.notify_all()
            thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
        return self.status()

    def request_tick(
        self,
        *,
        trigger: str = "background_request",
        scope: Mapping[str, Any] | None = None,
        force: bool = False,
    ) -> dict[str, Any]:
        request = {
            "trigger": str(trigger or "background_request"),
            "scope": dict(scope or {}),
            "force": bool(force),
        }
        with self._condition:
            if self._stop:
                return {
                    "status": "skipped",
                    "reason": "worker_stopping",
                    "trigger": request["trigger"],
                }
            if any(
                pending["trigger"] == request["trigger"]
                and pending["scope"] == request["scope"]
                and pending["force"] == request["force"]
                for pending in self._pending
            ):
                return {
                    "status": "queued",
                    "reason": "already_queued",
                    "trigger": request["trigger"],
                    "pending_count": len(self._pending),
                }
            self._pending.append(request)
            self._condition.notify_all()
            return {
                "status": "queued",
                "trigger": request["trigger"],
                "pending_count": len(self._pending),
            }

    def status(self) -> dict[str, Any]:
        with self._condition:
            thread_alive = self._thread is not None and self._thread.is_alive()
            return {
                "status": "active" if thread_alive and not self._stop else "stopped",
                "interval_seconds": self.interval_seconds,
                "running": self._running,
                "pending_count": len(self._pending),
                "run_count": self._run_count,
                "error_count": self._error_count,
                "deferred_count": self._deferred_count,
                "last_deferred": self._last_deferred,
                "last_result": self._last_result,
                "last_error": self._last_error,
                "maintenance_admission": (
                    dict(self.maintenance_admission())
                    if self.maintenance_admission is not None
                    else {"allowed": True, "reason": None}
                ),
            }

    def _loop(self) -> None:
        while True:
            deferred = False
            with self._condition:
                if not self._pending and not self._stop:
                    self._condition.wait(timeout=self.interval_seconds)
                if self._stop:
                    return
                if self._pending:
                    request = self._pending.pop(0)
                else:
                    request = {
                        "trigger": "background_interval",
                        "scope": {},
                        "force": False,
                    }
                self._running = True
            try:
                if self.execution_lock is None:
                    result = self._run_admitted_request(request)
                else:
                    with self.execution_lock:
                        result = self._run_admitted_request(request)
                compact = self._compact_result(result)
                with self._condition:
                    self._last_result = compact
                    self._last_error = None
                    if compact.get("reason") == (
                        "foreground_recovery_lease_active"
                    ):
                        deferred = True
                        self._deferred_count += 1
                        self._last_deferred = compact
                        if (
                            request.get("trigger") != "background_interval"
                            and request not in self._pending
                        ):
                            self._pending.insert(0, request)
                    else:
                        self._run_count += 1
            except Exception as exc:  # pragma: no cover - defensive service guard
                with self._condition:
                    self._last_error = str(exc)
                    self._error_count += 1
            finally:
                with self._condition:
                    self._running = False
                    if deferred and not self._stop:
                        self._condition.wait(timeout=self.interval_seconds)

    def _run_admitted_request(
        self, request: Mapping[str, Any]
    ) -> dict[str, Any]:
        admission = (
            dict(self.maintenance_admission())
            if self.maintenance_admission is not None
            else {"allowed": True, "reason": None}
        )
        if not bool(admission.get("allowed", True)):
            return {
                "status": "deferred",
                "reason": str(
                    admission.get("reason")
                    or "maintenance_admission_deferred"
                ),
                "trigger": str(request["trigger"]),
                "maintenance_admission": admission,
                "graph_version": self.amos.store.graph_version(),
            }
        return self._run_request(request)

    def _run_request(self, request: Mapping[str, Any]) -> dict[str, Any]:
        return self.amos.run_memory_policy(
            force=bool(request["force"]),
            trigger=str(request["trigger"]),
            scope=dict(request["scope"]),
            actor=self.actor,
        )

    def _compact_result(self, result: Mapping[str, Any]) -> dict[str, Any]:
        compact = {
            "status": result.get("status"),
            "reason": result.get("reason"),
            "trigger": result.get("trigger"),
            "graph_version": result.get("graph_version"),
        }
        due = result.get("due")
        if isinstance(due, Mapping):
            compact["due"] = {
                "due": due.get("due"),
                "reasons": list(due.get("reasons", [])),
                "graph_delta": due.get("graph_delta"),
                "elapsed_seconds": due.get("elapsed_seconds"),
            }
        results = result.get("results")
        if isinstance(results, Mapping):
            compact["result_keys"] = sorted(str(key) for key in results)
            cleanup = results.get("storage_cleanup")
            if isinstance(cleanup, Mapping):
                # Operational counters survive the bounded worker projection;
                # deleted payloads, references and journal contents do not.
                compact["storage_cleanup"] = {
                    key: cleanup[key]
                    for key in (
                        "status", "deleted_atom_count", "physically_purged_atom_count",
                        "reference_protection", "atom_scan",
                    )
                    if key in cleanup
                }
        event = result.get("event")
        if isinstance(event, Mapping):
            compact["event_id"] = event.get("event_id")
        admission = result.get("maintenance_admission")
        if isinstance(admission, Mapping):
            compact["maintenance_admission"] = dict(admission)
        return compact


class DistillerMaintenanceWorker:
    def __init__(self, amos: Amos):
        self.amos = amos

    def tick(
        self,
        *,
        scope: Mapping[str, Any] | None = None,
        domain: str = "generic",
        processor_ids: Sequence[str] | None = None,
        auto_commit_low_risk: bool = True,
    ) -> dict[str, Any]:
        return self.amos.run_maintenance_distiller(
            scope=scope,
            actor="svc:maintenance_distiller",
            domain=domain,
            processor_ids=processor_ids,
            auto_commit_low_risk=auto_commit_low_risk,
        )


class SelfModelCalibrator:
    def __init__(self, amos: Amos):
        self.amos = amos

    def run(
        self,
        *,
        agent_id: str,
        scope: Mapping[str, Any] | None = None,
        record: bool = True,
    ) -> dict[str, Any]:
        return self.amos.calibrate_self_model(
            agent_id=agent_id, scope=scope, record=record
        )


class AgenticRecallAuditor:
    def __init__(self, amos: Amos):
        self.amos = amos

    def audit(
        self,
        *,
        agent_id: str,
        cues: Sequence[str] | None = None,
        scope: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        recall = self.amos.retrieve_agentic_recall(
            agent_id=agent_id, cues=cues, scope=scope
        )
        balance = {
            "success_count": len(recall["successes"]),
            "failure_count": len(recall["failures"]),
            "blocked_count": len(recall["blocked"]),
            "correction_count": len(recall["corrections"]),
            "other_agent_count": len(recall["other_agent_actions"]),
            "shared_system_count": len(recall["shared_system_actions"]),
            "external_count": len(recall["external_actions"]),
            "unknown_responsibility_count": len(
                recall["unknown_responsibility_actions"]
            ),
            "material_counterevidence_count": len(recall["material_counterevidence"]),
            "expired_self_narrative_count": len(recall["expired_self_narratives"]),
        }
        return {
            "status": "audited",
            "agent_id": agent_id,
            "graph_version": recall["graph_version"],
            "balance": balance,
            "source_packet_id": recall["source_packet_id"],
        }


class SMPWorker:
    def __init__(self, amos: Amos):
        self.amos = amos

    def run(
        self,
        *,
        scope: Mapping[str, Any] | None = None,
        target_refs: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        return self.amos.run_smp_analysis(scope=scope, target_refs=target_refs)
