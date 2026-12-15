"""Minimal stdlib HTTP adapter for the AMOS v1 API surface."""

from __future__ import annotations

import hmac
import json
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Mapping
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, cast

from .errors import (
    AccessDenied,
    AmosError,
    BatchTooLarge,
    CASConflict,
    CognitiveWorkspaceBudgetExceeded,
    RequestDeadlineExceeded,
    StaleFrameError,
    ValidationError,
)
from .governance_service import GovernanceService
from .index_service import VectorModelSnapshotCache
from .request_context import remaining_seconds, request_context, record_read_effects, trace_stage
from .schemas import CONSTITUTIONAL_ATOM_TYPES
from .service import Amos
from .workers import (
    BackgroundMemoryPolicyWorker, ContinuousMaintenance, ExpiringMaintenanceLeaseGate,
    PassiveCheckpointWorker,
)


# Exact UI observations use normal scope/access/lifecycle checks, but never
# become learning packets or queue behind the SQLite feedback writer.
OBSERVATION_PATHS = frozenset({
    "/v1/canonical-records:batch-get",
    "/v1/evidence:get",
    "/v1/evidence:batch-get",
    "/v1/memory-heads:get",
})


class _FairAdmission:
    """Bounded priority admission with FIFO classes and starvation control."""

    def __init__(self, capacity: int, *, interactive_burst_limit: int = 4):
        self.capacity = max(1, int(capacity))
        self.interactive_burst_limit = max(1, int(interactive_burst_limit))
        self._condition = threading.Condition()
        self._interactive_waiters: deque[object] = deque()
        self._standard_waiters: deque[object] = deque()
        self._active = 0
        self._consecutive_interactive = 0

    def _next_waiter(self) -> object | None:
        if self._interactive_waiters and (
            not self._standard_waiters
            or self._consecutive_interactive < self.interactive_burst_limit
        ):
            return self._interactive_waiters[0]
        if self._standard_waiters:
            return self._standard_waiters[0]
        if self._interactive_waiters:
            return self._interactive_waiters[0]
        return None

    def acquire(
        self, *, timeout: float, request_class: str = "standard"
    ) -> bool:
        deadline = time.monotonic() + max(0.0, float(timeout))
        waiter = object()
        interactive = str(request_class).casefold() == "interactive"
        queue_for_class = (
            self._interactive_waiters if interactive else self._standard_waiters
        )
        with self._condition:
            queue_for_class.append(waiter)
            while (
                self._next_waiter() is not waiter
                or self._active >= self.capacity
            ):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    queue_for_class.remove(waiter)
                    self._condition.notify_all()
                    return False
                self._condition.wait(timeout=remaining)
            queue_for_class.popleft()
            self._active += 1
            if interactive:
                self._consecutive_interactive += 1
            else:
                self._consecutive_interactive = 0
            self._condition.notify_all()
            return True

    def release(self) -> None:
        with self._condition:
            self._active = max(0, self._active - 1)
            self._condition.notify_all()

    def status(self) -> dict[str, int | str]:
        with self._condition:
            return {
                "policy": "interactive_priority_bounded_burst",
                "capacity": self.capacity,
                "active": self._active,
                "waiting": (
                    len(self._interactive_waiters)
                    + len(self._standard_waiters)
                ),
                "waiting_interactive": len(self._interactive_waiters),
                "waiting_standard": len(self._standard_waiters),
                "interactive_burst_limit": self.interactive_burst_limit,
                "consecutive_interactive": self._consecutive_interactive,
            }


class _SingleFlight:
    """Coalesce identical reads until the leader publishes its cache entry."""

    def __init__(self):
        self._lock = threading.Lock()
        self._flights: dict[str, threading.Event] = {}

    def enter(self, key: str) -> tuple[bool, threading.Event]:
        with self._lock:
            event = self._flights.get(key)
            if event is not None:
                return False, event
            event = threading.Event()
            self._flights[key] = event
            return True, event

    def finish(self, key: str, event: threading.Event) -> None:
        with self._lock:
            if self._flights.get(key) is event:
                self._flights.pop(key, None)
                event.set()

    def status(self) -> dict[str, int]:
        with self._lock:
            return {"in_flight": len(self._flights)}


class _FairServicePool:
    """Priority-aware access to independent AMOS request connections.

    The heavy-work gate protects CPU and I/O capacity, but every request still
    needs a service connection.  Keeping a second FIFO queue at that boundary
    could otherwise place interactive work behind already queued background
    reads after it had won heavy admission.
    """

    def __init__(self, services: list[Amos], *, interactive_burst_limit: int = 4):
        if not services:
            raise ValueError("service pool requires at least one service")
        self.capacity = len(services)
        self.interactive_burst_limit = max(1, int(interactive_burst_limit))
        self._condition = threading.Condition()
        self._available: deque[Amos] = deque(services)
        self._interactive_waiters: deque[object] = deque()
        self._standard_waiters: deque[object] = deque()
        self._active_interactive = 0
        self._active_standard = 0
        self._consecutive_interactive = 0

    def _next_waiter(self) -> object | None:
        if self._interactive_waiters and (
            not self._standard_waiters
            or self._consecutive_interactive < self.interactive_burst_limit
        ):
            return self._interactive_waiters[0]
        if self._standard_waiters:
            return self._standard_waiters[0]
        if self._interactive_waiters:
            return self._interactive_waiters[0]
        return None

    def acquire(
        self, *, timeout: float, request_class: str = "standard"
    ) -> Amos | None:
        deadline = time.monotonic() + max(0.0, float(timeout))
        waiter = object()
        interactive = str(request_class).casefold() == "interactive"
        queue_for_class = (
            self._interactive_waiters if interactive else self._standard_waiters
        )
        with self._condition:
            queue_for_class.append(waiter)
            while self._next_waiter() is not waiter or not self._available:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    queue_for_class.remove(waiter)
                    self._condition.notify_all()
                    return None
                self._condition.wait(timeout=remaining)
            queue_for_class.popleft()
            service = self._available.popleft()
            if interactive:
                self._active_interactive += 1
                self._consecutive_interactive += 1
            else:
                self._active_standard += 1
                self._consecutive_interactive = 0
            self._condition.notify_all()
            return service

    def release(self, service: Amos, *, request_class: str = "standard") -> None:
        interactive = str(request_class).casefold() == "interactive"
        with self._condition:
            self._available.append(service)
            if interactive:
                self._active_interactive = max(0, self._active_interactive - 1)
            else:
                self._active_standard = max(0, self._active_standard - 1)
            self._condition.notify_all()

    def qsize(self) -> int:
        with self._condition:
            return len(self._available)

    def status(self) -> dict[str, int | str]:
        with self._condition:
            return {
                "policy": "interactive_priority_bounded_burst",
                "capacity": self.capacity,
                "available": len(self._available),
                "active": self._active_interactive + self._active_standard,
                "active_interactive": self._active_interactive,
                "active_standard": self._active_standard,
                "waiting": (
                    len(self._interactive_waiters)
                    + len(self._standard_waiters)
                ),
                "waiting_interactive": len(self._interactive_waiters),
                "waiting_standard": len(self._standard_waiters),
                "interactive_burst_limit": self.interactive_burst_limit,
                "consecutive_interactive": self._consecutive_interactive,
            }


class AmosHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    MAX_CONNECTIONS = 64
    MAX_REQUEST_BYTES = 32 * 1024 * 1024
    MAX_RESPONSE_BYTES = 64 * 1024 * 1024
    IO_TIMEOUT = 15.0
    # Headers and the JSON body are separate writes. Don't hold the body
    # waiting for a delayed ACK of the headers on persistent connections.
    TCP_NODELAY = True
    write_trace = None
    CLOSE_AFTER_PATHS: frozenset[str] = frozenset()
    request_queue_size = 64
    REQUEST_SERVICE_COUNT = 4
    HEAVY_REQUEST_CAPACITY = 2
    DEFAULT_REQUEST_DEADLINE_SECONDS = 30.0
    INVENTORY_CACHE_TTL_SECONDS = 60.0
    HEAVY_PATHS = frozenset({
        "/v1/packets:retrieve",
        "/v1/cognitive-workspaces:compile",
        "/v1/interaction-projections:compile",
        "/v1/reasoning-frames:compile",
        "/v1/reasoning-pages:load",
        "/v1/self-awareness:retrieve",
        "/v1/agentic-recall:retrieve",
        "/v1/shared-views:retrieve",
    })

    def __init__(
        self,
        server_address: tuple[str, int],
        db_path: str,
        *,
        maintenance_processor_paths: list[str] | None = None,
        governance_principals: Mapping[str, Mapping[str, Any]] | None = None,
        checkpoint_every: int = 0,
        checkpoint_changes: int = 0,
        transaction_captures: bool = False,
        continuous_maintenance: bool = False,
        bounded_maintenance: bool = False,
        partition_journal: bool = False,
        pace_model: bool = False,
        warm_recent: bool = False,
        native_lsa: bool = False,
    ):
        if type(checkpoint_every) is not int or checkpoint_every < 0:
            raise ValueError("checkpoint_every must be a nonnegative integer")
        if type(checkpoint_changes) is not int or checkpoint_changes < 0:
            raise ValueError("checkpoint_changes must be a nonnegative integer")
        if checkpoint_changes and checkpoint_every:
            raise ValueError("select only one checkpoint trigger")
        if native_lsa:
            from importlib.util import find_spec
            import sys

            if (sys.version_info[:2] != (3, 12) or sys.implementation.name != "cpython"
                    or find_spec("amos._lsa_product") is None):
                raise ValueError("native LSA requires the experimental CPython 3.12 build")
        if bounded_maintenance or pace_model or warm_recent or native_lsa or partition_journal:
            continuous_maintenance = True
        if (checkpoint_every or checkpoint_changes or continuous_maintenance) and str(db_path) == ":memory:":
            raise ValueError("maintenance workers require a file-backed database")
        if type(transaction_captures) is not bool:
            raise ValueError("transaction_captures must be a boolean")
        self.transaction_captures = transaction_captures
        self.db_path = db_path
        self._connections = threading.BoundedSemaphore(self.MAX_CONNECTIONS)
        self.maintenance_processor_paths = list(maintenance_processor_paths or [])
        self.governance_principals = {
            str(token): dict(principal)
            for token, principal in dict(governance_principals or {}).items()
            if str(token)
        }
        self.vector_model_snapshots = VectorModelSnapshotCache()

        self.checkpoints = None

        def notify(changed):
            if self.checkpoints is not None:
                self.checkpoints.notify(changed)

        def new_amos() -> Amos:
            service = Amos(
                db_path,
                maintenance_processor_paths=self.maintenance_processor_paths,
                vector_model_snapshots=self.vector_model_snapshots,
            )
            if checkpoint_changes:
                service.store.checkpoint_notify = notify
            return service

        self.amos = new_amos()
        self.request_services = [
            self.amos,
            *[
                new_amos()
                for _ in range(self.REQUEST_SERVICE_COUNT - 1)
            ],
        ]
        # Keep the public primary service first so ordinary sequential requests
        # retain the existing test/embedding seam while overlapping requests
        # receive isolated SQLite connections.
        self.request_service_pool = _FairServicePool(self.request_services)
        self.observation_amos = new_amos()
        self.observation_admission = _FairAdmission(1)
        self.heavy_admission = _FairAdmission(self.HEAVY_REQUEST_CAPACITY)
        self.retrieval_singleflight = _SingleFlight()
        self.health_amos = new_amos()
        self.capacity_amos = new_amos()
        self.inventory_amos = new_amos()
        self.inventory_summary_amos = new_amos()
        self.inventory_refresh_amos = new_amos()
        self.ready_amos = new_amos()
        self.health_lock = threading.Lock()
        self.capacity_lock = threading.Lock()
        self.inventory_lock = threading.Lock()
        self.inventory_summary_lock = threading.Lock()
        self.inventory_cache_lock = threading.Lock()
        self.inventory_cache: dict[str, Any] | None = None
        self.inventory_cache_at_monotonic: float | None = None
        self.inventory_cache_at_epoch_seconds: float | None = None
        self.inventory_refresh_error: str | None = None
        self.inventory_refresh_thread: threading.Thread | None = None
        self.ready_lock = threading.Lock()
        self.maintenance_amos = new_amos()
        self.policy_worker_amos = new_amos()
        if bounded_maintenance:
            self.policy_worker_amos.store.enable_bounded_maintenance()
        self.maintenance_lock = threading.Lock()
        self.maintenance_leases = ExpiringMaintenanceLeaseGate()
        self.memory_policy_worker = BackgroundMemoryPolicyWorker(
            self.policy_worker_amos,
            execution_lock=self.maintenance_lock,
            maintenance_admission=self.maintenance_leases.admission,
        )
        self.service_lock = threading.RLock()
        self.closing = False
        self.continuous = None
        handler = make_handler()
        handler.disable_nagle_algorithm = self.TCP_NODELAY
        super().__init__(server_address, handler)
        if continuous_maintenance:
            def idle():
                for gate in (self.request_service_pool, self.observation_admission, self.heavy_admission):
                    status = gate.status()
                    if status["waiting"] or status["active"]:
                        return False
                return True

            self.continuous = ContinuousMaintenance(
                new_amos, self.maintenance_leases.admission, bounded=bounded_maintenance,
                pace_model=pace_model, warm_idle=idle if warm_recent else None,
                native_lsa=native_lsa, partition_journal=partition_journal,
            )
            self.policy_worker_amos.policy.online_publication = True
            self.continuous.start()
        self.memory_policy_worker.start()
        if checkpoint_every or checkpoint_changes:
            self.checkpoints = PassiveCheckpointWorker(
                self.amos.store, checkpoint_every, changes=checkpoint_changes,
            )
            self.checkpoints.start()

    def process_request(self, request, client_address):
        request.settimeout(self.IO_TIMEOUT)
        if not self._connections.acquire(blocking=False):
            try:
                request.settimeout(0.05)
                request.sendall(
                    b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                )
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._connections.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._connections.release()

    def _publish_inventory_cache(self, payload: Mapping[str, Any]) -> float:
        """Publish one immutable operational sample for opt-in UI reads."""

        sampled_at_epoch_seconds = time.time()
        with self.inventory_cache_lock:
            self.inventory_cache = dict(payload)
            self.inventory_cache_at_monotonic = time.monotonic()
            self.inventory_cache_at_epoch_seconds = sampled_at_epoch_seconds
            self.inventory_refresh_error = None
        return sampled_at_epoch_seconds

    def inventory_health_payload(self, amos: Amos) -> dict[str, Any]:
        """Compute and cache one exact inventory diagnostic."""

        payload = amos.health_memory_inventory()
        payload["background_policy_worker"] = self.memory_policy_worker.status()
        sampled_at_epoch_seconds = self._publish_inventory_cache(payload)
        return {
            **payload,
            "diagnostic_cache": {
                "consistency": "exact",
                "freshness": "fresh",
                "age_seconds": 0.0,
                "sampled_at_epoch_seconds": sampled_at_epoch_seconds,
                "refreshing": False,
                "ttl_seconds": self.INVENTORY_CACHE_TTL_SECONDS,
            },
        }

    def _refresh_inventory_cache(self) -> None:
        """Refresh a stale UI sample without occupying a request handler."""

        try:
            if not self.inventory_lock.acquire(
                timeout=self.DEFAULT_REQUEST_DEADLINE_SECONDS
            ):
                return
            try:
                with self.service_lock:
                    if self.closing:
                        return
                with request_context(
                    deadline_epoch_seconds=(
                        time.time() + self.DEFAULT_REQUEST_DEADLINE_SECONDS
                    ),
                    request_id="inventory-cache-refresh",
                ):
                    payload = (
                        self.inventory_refresh_amos.health_memory_inventory()
                    )
                payload["background_policy_worker"] = (
                    self.memory_policy_worker.status()
                )
                with self.service_lock:
                    closing = self.closing
                if not closing:
                    self._publish_inventory_cache(payload)
            finally:
                self.inventory_lock.release()
        except (AmosError, RuntimeError, sqlite3.Error, ValueError) as exc:
            with self.inventory_cache_lock:
                self.inventory_refresh_error = (
                    f"{type(exc).__name__}: {exc}"
                )[:1000]
        finally:
            with self.inventory_cache_lock:
                if self.inventory_refresh_thread is threading.current_thread():
                    self.inventory_refresh_thread = None
            with self.service_lock:
                closing = self.closing
            if closing:
                self.inventory_refresh_amos.close()

    def _ensure_inventory_refresh(self) -> bool:
        """Start one exact refresh without making the requesting thread wait."""

        with self.service_lock:
            if self.closing:
                return False
        with self.inventory_cache_lock:
            refreshing = bool(
                self.inventory_refresh_thread is not None
                and self.inventory_refresh_thread.is_alive()
            )
            if refreshing:
                return True
            worker = threading.Thread(
                target=self._refresh_inventory_cache,
                name="amos-inventory-cache-refresh",
                daemon=True,
            )
            self.inventory_refresh_thread = worker
            worker.start()
            return True

    def cached_inventory_health(self) -> dict[str, Any]:
        """Return a bounded sample while exact integrity refreshes in background."""

        with self.inventory_cache_lock:
            cached = (
                dict(self.inventory_cache)
                if self.inventory_cache is not None
                else None
            )
            sampled_at = self.inventory_cache_at_monotonic
            sampled_at_epoch_seconds = self.inventory_cache_at_epoch_seconds
            refresh_error = self.inventory_refresh_error
            if (
                cached is None
                or sampled_at is None
                or sampled_at_epoch_seconds is None
            ):
                missing = True
                age = 0.0
                stale = True
                refreshing = False
            else:
                missing = False
                age = max(0.0, time.monotonic() - sampled_at)
                stale = age >= self.INVENTORY_CACHE_TTL_SECONDS
                refreshing = bool(
                    self.inventory_refresh_thread is not None
                    and self.inventory_refresh_thread.is_alive()
                )
        if missing:
            refreshing = self._ensure_inventory_refresh()
            sampled_at_epoch_seconds = time.time()
            if self.inventory_summary_lock.acquire(timeout=1.0):
                try:
                    try:
                        cached = (
                            self.inventory_summary_amos.health_memory_inventory(
                                include_integrity=False
                            )
                        )
                        cached["background_policy_worker"] = (
                            self.memory_policy_worker.status()
                        )
                    except (AmosError, RuntimeError, sqlite3.Error, ValueError) as exc:
                        cached = {
                            "profile": "amos.memory-inventory-health.v1",
                            "diagnostic_scope": "refresh_pending",
                            "graph_version": (
                                self.inventory_summary_amos.store.graph_version()
                            ),
                            "quality": {
                                "status": "refreshing",
                                "warnings": [
                                    "inventory_summary_temporarily_unavailable"
                                ],
                                "integrity_exact": False,
                            },
                            "diagnostic_error": (
                                f"{type(exc).__name__}: {exc}"
                            )[:1000],
                        }
                finally:
                    self.inventory_summary_lock.release()
            else:
                cached = {
                    "profile": "amos.memory-inventory-health.v1",
                    "diagnostic_scope": "refresh_pending",
                    "graph_version": self.inventory_summary_amos.store.graph_version(),
                    "quality": {
                        "status": "refreshing",
                        "warnings": ["inventory_summary_admission_deferred"],
                        "integrity_exact": False,
                    },
                }
        if stale and not refreshing:
            refreshing = self._ensure_inventory_refresh()
        return {
            **dict(cached or {}),
            "diagnostic_cache": {
                "consistency": "bounded-summary" if missing else "cached",
                "freshness": "stale" if stale else "fresh",
                "age_seconds": round(age, 3),
                "sampled_at_epoch_seconds": sampled_at_epoch_seconds,
                "refreshing": refreshing,
                "ttl_seconds": self.INVENTORY_CACHE_TTL_SECONDS,
                "last_refresh_error": refresh_error,
            },
        }

    def server_close(self) -> None:
        with self.service_lock:
            self.closing = True
        self.memory_policy_worker.stop(timeout=30.0)
        if self.continuous is not None:
            self.continuous.stop()
        if self.checkpoints is not None:
            self.checkpoints.stop()
        with self.inventory_cache_lock:
            inventory_refresh = self.inventory_refresh_thread
        if inventory_refresh is not None and inventory_refresh.is_alive():
            inventory_refresh.join(timeout=30.0)
        try:
            super().server_close()
        finally:
            with self.maintenance_lock:
                self.maintenance_amos.close()
            with self.service_lock:
                self.policy_worker_amos.close()
                self.health_amos.close()
                self.capacity_amos.close()
                self.inventory_amos.close()
                self.inventory_summary_amos.close()
                if (
                    inventory_refresh is None
                    or not inventory_refresh.is_alive()
                ):
                    self.inventory_refresh_amos.close()
                self.ready_amos.close()
                self.observation_amos.close()
                for service in self.request_services:
                    service.close()


def make_handler() -> type[BaseHTTPRequestHandler]:
    class AmosHandler(BaseHTTPRequestHandler):
        server_version = "AmosHTTP/1.0"
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            self._handle("GET")

        def do_POST(self) -> None:
            self._handle("POST")

        def log_message(self, _format: str, *args: Any) -> None:
            return

        def _handle(self, method: str) -> None:
            deadline = self._request_deadline_epoch()
            request_id = str(self.headers.get("X-Request-ID") or "") or None
            with request_context(
                deadline_epoch_seconds=deadline,
                request_id=request_id,
                trace=self.server.write_trace,
                record_read_effects=not (
                    method == "POST"
                    and self.path.split("?", 1)[0] in OBSERVATION_PATHS
                    and self.headers.get("X-AMOS-Read-Purpose") == "observation"
                ),
            ):
                self._handle_with_context(method)

        def _handle_with_context(self, method: str) -> None:
            # Keep only explicitly pooled, completely consumed requests alive.
            self.close_connection = True
            self.reusable = False
            try:
                trace_stage("parse_start")
                body = self._read_json() if method == "POST" else {}
                trace_stage("parsed")
                server = cast(AmosHTTPServer, self.server)
                self.reusable = (
                    method == "POST"
                    and self.request_version == "HTTP/1.1"
                    and self.headers.get("Connection", "").lower() == "keep-alive"
                    and "Content-Length" in self.headers
                    and self.path.split("?", 1)[0] not in server.CLOSE_AFTER_PATHS
                )
                path = self.path.split("?", 1)[0]
                remaining = self._request_deadline_remaining()
                if remaining <= 0:
                    self._write_json(
                        {
                            "status": "error",
                            "error": "request deadline exhausted before dispatch",
                            "code": "request_deadline_exhausted",
                            "retryable": True,
                        },
                        status=HTTPStatus.SERVICE_UNAVAILABLE,
                    )
                    return
                if method == "POST" and path in {
                    "/v1/maintenance-distiller:run",
                    "/v1/memory-policy:run",
                }:
                    with server.service_lock:
                        closing = server.closing
                    if closing:
                        self._write_json(
                            {
                                "status": "error",
                                "error": "server is shutting down",
                                "retryable": True,
                            },
                            status=HTTPStatus.SERVICE_UNAVAILABLE,
                        )
                        return
                    maintenance_admission = (
                        server.maintenance_leases.admission()
                    )
                    if not maintenance_admission["allowed"]:
                        self._write_json(
                            {
                                "status": "deferred",
                                "error": (
                                    "AMOS maintenance is paused for foreground "
                                    "recovery"
                                ),
                                "code": "maintenance_lease_active",
                                "retryable": True,
                                "retry_after_ms": int(
                                    float(
                                        maintenance_admission.get(
                                            "retry_after_seconds", 1.0
                                        )
                                    )
                                    * 1000
                                ),
                                "maintenance_admission": (
                                    maintenance_admission
                                ),
                            },
                            status=HTTPStatus.SERVICE_UNAVAILABLE,
                        )
                        return
                    # A semantic processor may make bounded model calls. Keep
                    # that work out of the request-service pool and serialize
                    # it with the service-owned policy worker so duplicate
                    # distillations cannot contend for the same model substrate.
                    if not server.maintenance_lock.acquire(timeout=remaining):
                        self._write_json(
                            {
                                "status": "error",
                                "error": (
                                    "AMOS maintenance capacity was unavailable "
                                    "before deadline"
                                ),
                                "code": "maintenance_capacity_exhausted",
                                "retryable": True,
                            },
                            status=HTTPStatus.SERVICE_UNAVAILABLE,
                        )
                        return
                    try:
                        maintenance_admission = (
                            server.maintenance_leases.admission()
                        )
                        if not maintenance_admission["allowed"]:
                            return self._write_json(
                                {
                                    "status": "deferred",
                                    "error": (
                                        "AMOS maintenance is paused for "
                                        "foreground recovery"
                                    ),
                                    "code": "maintenance_lease_active",
                                    "retryable": True,
                                    "retry_after_ms": int(
                                        float(
                                            maintenance_admission.get(
                                                "retry_after_seconds", 1.0
                                            )
                                        )
                                        * 1000
                                    ),
                                    "maintenance_admission": (
                                        maintenance_admission
                                    ),
                                },
                                status=HTTPStatus.SERVICE_UNAVAILABLE,
                            )
                        if path == "/v1/maintenance-distiller:run":
                            return self._write_json(
                                server.maintenance_amos.run_maintenance_distiller(
                                    **body
                                )
                            )
                        return self._write_json(
                            server.policy_worker_amos.run_memory_policy(**body)
                        )
                    finally:
                        server.maintenance_lock.release()
                if method == "GET" and path == "/v1/ready":
                    if not server.ready_lock.acquire(timeout=remaining):
                        return self._write_saturated()
                    try:
                        return self._dispatch(
                            server, method, body, amos=server.ready_amos
                        )
                    finally:
                        server.ready_lock.release()
                if method == "GET" and path == "/v1/health/memory":
                    if not server.health_lock.acquire(timeout=remaining):
                        return self._write_saturated()
                    try:
                        return self._dispatch(
                            server, method, body, amos=server.health_amos
                        )
                    finally:
                        server.health_lock.release()
                if method == "GET" and path == "/v1/health/capacity":
                    if not server.capacity_lock.acquire(timeout=remaining):
                        return self._write_saturated()
                    try:
                        return self._dispatch(
                            server, method, body, amos=server.capacity_amos
                        )
                    finally:
                        server.capacity_lock.release()
                if method == "GET" and path == "/v1/health/memory-inventory":
                    if str(
                        self.headers.get("X-AMOS-Diagnostic-Consistency") or ""
                    ).casefold() == "stale-while-refresh":
                        cached = server.cached_inventory_health()
                        if cached is not None:
                            return self._write_json(cached)
                    if not server.inventory_lock.acquire(timeout=remaining):
                        return self._write_saturated()
                    try:
                        return self._dispatch(
                            server, method, body, amos=server.inventory_amos
                        )
                    finally:
                        server.inventory_lock.release()
                if not record_read_effects():
                    if not server.observation_admission.acquire(
                        timeout=self._request_deadline_remaining(),
                        request_class="interactive",
                    ):
                        return self._write_saturated(stage="observation_read_admission")
                    try:
                        return self._dispatch(
                            server, method, body, amos=server.observation_amos
                        )
                    finally:
                        server.observation_admission.release()
                request_amos: Amos | None = None
                heavy_acquired = False
                request_class = (
                    "interactive"
                    if str(
                        self.headers.get("X-AMOS-Request-Class") or ""
                    ).casefold()
                    == "interactive"
                    else "standard"
                )
                flight_key: str | None = None
                flight_event: threading.Event | None = None
                flight_leader = False
                try:
                    if method == "POST" and path == "/v1/packets:retrieve":
                        flight_key = json.dumps(
                            {"path": path, "body": body},
                            ensure_ascii=False,
                            sort_keys=True,
                            separators=(",", ":"),
                        )
                        flight_leader, flight_event = (
                            server.retrieval_singleflight.enter(flight_key)
                        )
                        if not flight_leader and not flight_event.wait(
                            timeout=self._request_deadline_remaining()
                        ):
                            return self._write_saturated(
                                stage="retrieval_singleflight_wait"
                            )
                    if method == "POST" and path in server.HEAVY_PATHS:
                        heavy_acquired = server.heavy_admission.acquire(
                            timeout=self._request_deadline_remaining(),
                            request_class=request_class,
                        )
                        if not heavy_acquired:
                            return self._write_saturated(
                                stage="heavy_request_admission"
                            )
                    request_amos = server.request_service_pool.acquire(
                        timeout=self._request_deadline_remaining(),
                        request_class=request_class,
                    )
                    if request_amos is None:
                        return self._write_saturated(
                            stage="request_service_admission"
                        )
                    with server.service_lock:
                        closing = server.closing
                    if closing:
                        self._write_json(
                            {
                                "status": "error",
                                "error": "server is shutting down",
                                "retryable": True,
                            },
                            status=HTTPStatus.SERVICE_UNAVAILABLE,
                        )
                        return
                    trace_stage("admitted")
                    self._dispatch(server, method, body, amos=request_amos)
                finally:
                    if request_amos is not None:
                        server.request_service_pool.release(
                            request_amos,
                            request_class=request_class,
                        )
                    if heavy_acquired:
                        server.heavy_admission.release()
                    if flight_leader and flight_key and flight_event is not None:
                        server.retrieval_singleflight.finish(
                            flight_key, flight_event
                        )
            except RequestDeadlineExceeded as exc:
                self._write_json(
                    {
                        "status": "error",
                        "error": str(exc),
                        "code": "request_deadline_exhausted",
                        "stage": exc.stage,
                        "request_id": exc.request_id,
                        "retryable": True,
                    },
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                )
            except StaleFrameError as exc:
                self._write_json(
                    {
                        "status": "error",
                        "error": str(exc),
                        "code": "stale_revision",
                        "error_code": "stale_frame",
                        "expected_revision": exc.expected_revision,
                        "current_revision": exc.current_revision,
                        "retryable": False,
                    },
                    status=HTTPStatus.CONFLICT,
                )
            except CASConflict as exc:
                self._write_json(
                    {
                        "status": "error",
                        "error": str(exc),
                        "code": "compare_and_swap_conflict",
                        "retryable": False,
                    },
                    status=HTTPStatus.CONFLICT,
                )
            except AccessDenied as exc:
                self._write_json(
                    {"status": "error", "error": str(exc)},
                    status=HTTPStatus.FORBIDDEN,
                )
            except BatchTooLarge as exc:
                self._write_json(
                    {
                        "status": "error",
                        "code": "batch_too_large",
                        "error": str(exc),
                        "retryable": False,
                    },
                    status=HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                )
            except CognitiveWorkspaceBudgetExceeded as exc:
                self._write_json(
                    {
                        "status": "error",
                        "error": str(exc),
                        "code": "cognitive_workspace_budget_exceeded",
                        "retryable": False,
                        "budget": exc.budget,
                        "minimum_budget": exc.minimum_budget,
                        "exceeded_dimensions": exc.exceeded_dimensions,
                    },
                    status=HTTPStatus.BAD_REQUEST,
                )
            except AmosError as exc:
                self._write_json(
                    {"status": "error", "error": str(exc)},
                    status=HTTPStatus.BAD_REQUEST,
                )
            except json.JSONDecodeError as exc:
                self._write_json(
                    {"status": "error", "error": f"invalid json: {exc}"},
                    status=HTTPStatus.BAD_REQUEST,
                )
            except KeyError as exc:
                self._write_json(
                    {"status": "error", "error": f"missing field: {exc}"},
                    status=HTTPStatus.BAD_REQUEST,
                )
            except sqlite3.OperationalError as exc:
                message = str(exc)
                if (
                    "database is locked" in message.lower()
                    or "database is busy" in message.lower()
                ):
                    self._write_json(
                        {
                            "status": "error",
                            "error": message,
                            "retryable": True,
                        },
                        status=HTTPStatus.SERVICE_UNAVAILABLE,
                    )
                    return
                self._write_json(
                    {"status": "error", "error": message},
                    status=HTTPStatus.INTERNAL_SERVER_ERROR,
                )
            except NotImplementedError:
                self._write_json(
                    {"status": "error", "error": "unknown endpoint"},
                    status=HTTPStatus.NOT_FOUND,
                )

        def _dispatch(
            self,
            server: AmosHTTPServer,
            method: str,
            body: dict[str, Any],
            *,
            amos: Amos | None = None,
        ) -> None:
            amos = amos or server.amos
            path = self.path.split("?", 1)[0]
            if method == "GET":
                if path == "/v1/ready":
                    # Sidecar readiness must remain constant-time as the memory
                    # graph grows. Full graph-quality diagnostics belong to
                    # /v1/health/memory and are intentionally not part of boot.
                    return self._write_json({
                        "status": "ready",
                        "graph_version": amos.store.graph_version(),
                    })
                if path == "/v1/health/memory":
                    payload = amos.health_memory(run_policy=False)
                    payload["background_policy_worker"] = (
                        server.memory_policy_worker.status()
                    )
                    return self._write_json(payload)
                if path == "/v1/health/memory-inventory":
                    return self._write_json(
                        server.inventory_health_payload(amos)
                    )
                if path == "/v1/health/capacity":
                    payload = amos.health_capacity()
                    if server.continuous is not None:
                        payload["continuous_maintenance"] = server.continuous.status()
                    if server.checkpoints is not None:
                        payload["early_checkpoints"] = server.checkpoints.status()
                    payload["request_admission"] = {
                        "service_capacity": server.REQUEST_SERVICE_COUNT,
                        "service_available": server.request_service_pool.qsize(),
                        "service_pool": server.request_service_pool.status(),
                        "observation_reads": server.observation_admission.status(),
                        "total_read_service_capacity": server.REQUEST_SERVICE_COUNT + 1,
                        "heavy": server.heavy_admission.status(),
                        "retrieval_singleflight": (
                            server.retrieval_singleflight.status()
                        ),
                        "wait_policy": "priority_until_request_deadline",
                        "default_request_deadline_seconds": (
                            server.DEFAULT_REQUEST_DEADLINE_SECONDS
                        ),
                    }
                    return self._write_json(payload)
                if path == "/v1/llm-reviewer/policy":
                    return self._write_json(amos.llm_reviewer_policy())
                if path == "/v1/memory-policy":
                    payload = amos.memory_policy_status()
                    payload["background_policy_worker"] = (
                        server.memory_policy_worker.status()
                    )
                    payload["maintenance_leases"] = (
                        server.maintenance_leases.status()
                    )
                    return self._write_json(payload)
                if path == "/v1/maintenance-leases":
                    return self._write_json(
                        server.maintenance_leases.status()
                    )
                if path == "/v1/maintenance-processors":
                    return self._write_json(amos.list_maintenance_processors())
                if path == "/v1/verify":
                    return self._write_json(amos.verify_integrity())
                raise NotImplementedError

            if path == "/v1/events:capture":
                if self.headers.get("X-AMOS-Capture-Receipt") == "amos.capture-receipt.v1":
                    body["compact_receipt"] = True
                return self._write_json(amos.capture_event(**body))
            if path == "/v1/refs:classify":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.reference-classification.v1"}:
                    raise ValidationError(
                        "reference classification profile must be "
                        "'amos.reference-classification.v1'"
                    )
                return self._write_json(amos.classify_refs(**request))
            if path == "/v1/reference-leases:sync":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.reference-lease-sync.v1"}:
                    raise ValidationError(
                        "reference lease profile must be "
                        "'amos.reference-lease-sync.v1'"
                    )
                return self._write_json(amos.sync_reference_leases(**request))
            if path == "/v1/canonical-records:batch-get":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.canonical-record-batch.v1"}:
                    raise ValidationError(
                        "canonical record batch profile must be "
                        "'amos.canonical-record-batch.v1'"
                    )
                request["_batch_bytes"] = min(16 * 1024**2, server.MAX_RESPONSE_BYTES)
                result = amos.get_canonical_records(**request)
                if request.get("heads") and request.get("payload_only") and record_read_effects():
                    result["supports_prior_read"] = True
                    if server.transaction_captures:
                        result["supports_transaction_capture"] = True
                        result["supports_verified_evidence"] = True
                return self._write_json(result)
            if path == "/v1/maintenance-leases:acquire":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.maintenance-lease.v1"}:
                    raise ValidationError(
                        "maintenance lease profile must be "
                        "'amos.maintenance-lease.v1'"
                    )
                self._authorization_context(
                    server,
                    request,
                    required=bool(server.governance_principals),
                )
                owner_ref = str(request.get("owner_ref") or "").strip()
                reason = str(request.get("reason") or "").strip()
                if not owner_ref or not reason:
                    raise ValidationError(
                        "maintenance lease owner_ref and reason are required"
                    )
                return self._write_json(
                    server.maintenance_leases.acquire(
                        owner_ref=owner_ref,
                        reason=reason,
                        ttl_seconds=request.get("ttl_seconds"),
                    )
                )
            if path == "/v1/maintenance-leases:renew":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.maintenance-lease.v1"}:
                    raise ValidationError(
                        "maintenance lease profile must be "
                        "'amos.maintenance-lease.v1'"
                    )
                self._authorization_context(
                    server,
                    request,
                    required=bool(server.governance_principals),
                )
                lease_id = str(request.get("lease_id") or "").strip()
                if not lease_id:
                    raise ValidationError(
                        "maintenance lease lease_id is required"
                    )
                return self._write_json(
                    server.maintenance_leases.renew(
                        lease_id=lease_id,
                        ttl_seconds=request.get("ttl_seconds"),
                    )
                )
            if path == "/v1/maintenance-leases:release":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.maintenance-lease.v1"}:
                    raise ValidationError(
                        "maintenance lease profile must be "
                        "'amos.maintenance-lease.v1'"
                    )
                self._authorization_context(
                    server,
                    request,
                    required=bool(server.governance_principals),
                )
                lease_id = str(request.get("lease_id") or "").strip()
                if not lease_id:
                    raise ValidationError(
                        "maintenance lease lease_id is required"
                    )
                return self._write_json(
                    server.maintenance_leases.release(lease_id=lease_id)
                )
            if path == "/v1/memory-transactions:commit":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.memory-transaction.v1"}:
                    raise ValidationError(
                        "memory transaction profile must be "
                        "'amos.memory-transaction.v1'"
                    )
                if "transaction_capture" in request and not server.transaction_captures:
                    raise ValidationError("transaction captures are disabled")
                atoms = list(request.get("atoms") or [])
                protected = any(
                    isinstance(atom, Mapping)
                    and (
                        str(atom.get("type") or "")
                        in {*CONSTITUTIONAL_ATOM_TYPES, "adjudication"}
                        or GovernanceService.is_immutable_primary_record(atom)
                    )
                    for atom in atoms
                )
                context = self._authorization_context(
                    server, request, required=protected
                )
                request["authorization_context"] = context
                if protected and context.get("actor"):
                    request["actor"] = str(context["actor"])
                return self._write_json(
                    amos.commit_memory_transaction(**request)
                )
            if path == "/v1/memory-transactions:observe":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {
                    None,
                    "amos.memory-transaction-observation-request.v1",
                }:
                    raise ValidationError(
                        "memory transaction observation request profile must be "
                        "'amos.memory-transaction-observation-request.v1'"
                    )
                return self._write_json(
                    amos.observe_memory_transaction(**request)
                )
            if path == "/v1/cognitive-workspaces:compile":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.cognitive-workspace-request.v1"}:
                    raise ValidationError(
                        "cognitive workspace request profile must be "
                        "'amos.cognitive-workspace-request.v1'"
                    )
                policy_schedule = None
                if bool(request.get("run_policy", False)):
                    policy_schedule = server.memory_policy_worker.request_tick(
                        trigger="compile_cognitive_workspace",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                workspace = amos.compile_cognitive_workspace(**request)
                if policy_schedule is not None:
                    workspace["policy_schedule"] = policy_schedule
                return self._write_json(workspace)
            if path == "/v1/interaction-projections:compile":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {
                    None,
                    "amos.interaction-projection-request.v2",
                }:
                    raise ValidationError(
                        "interaction projection request profile must be "
                        "'amos.interaction-projection-request.v2'"
                    )
                return self._write_json(
                    amos.compile_interaction_projection(**request)
                )
            if path == "/v1/memory-heads:get":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {None, "amos.memory-head-request.v1"}:
                    raise ValidationError(
                        "memory head request profile must be "
                        "'amos.memory-head-request.v1'"
                    )
                return self._write_json(amos.get_memory_head(**request))
            if path == "/v1/memory-series:versions:get":
                request = dict(body)
                profile = request.pop("profile", None)
                if profile not in {
                    None,
                    "amos.memory-series-version-request.v1",
                }:
                    raise ValidationError(
                        "memory series version request profile must be "
                        "'amos.memory-series-version-request.v1'"
                    )
                return self._write_json(
                    amos.get_memory_series_versions(**request)
                )
            if path == "/v1/memory-heads:rebuild":
                return self._write_json(amos.rebuild_memory_heads())
            if path == "/v1/atoms:propose":
                return self._write_json(
                    amos.propose_memory_atoms(
                        body["candidates"],
                        actor=body.get("actor", "http"),
                        scope=body.get("scope"),
                    )
                )
            if path == "/v1/atoms:commit":
                atoms = body.get("atoms")
                candidates = (
                    atoms
                    if isinstance(atoms, list)
                    else [body.get("atom")]
                )
                protected = any(
                    isinstance(atom, Mapping)
                    and (
                        str(atom.get("type") or "")
                        in {*CONSTITUTIONAL_ATOM_TYPES, "adjudication"}
                        or GovernanceService.is_immutable_primary_record(atom)
                    )
                    for atom in candidates
                )
                context = self._authorization_context(
                    server, body, required=protected
                )
                actor = (
                    str(context["actor"])
                    if protected and context.get("actor")
                    else body.get("actor", "http")
                )
                if atoms is not None:
                    return self._write_json(
                        amos.commit_memory_atoms(
                            atoms,
                            actor=actor,
                            authorization_context=context,
                            idempotency_key=body.get("idempotency_key"),
                        )
                    )
                return self._write_json(
                    amos.commit_atom(
                        body["atom"],
                        actor=actor,
                        idempotency_key=body.get("idempotency_key"),
                        authorization_context=context,
                    )
                )
            if path == "/v1/atoms:update":
                current = amos.store.get_atom(str(body.get("atom_id") or ""))
                protected = bool(
                    current
                    and (
                        current.get("type")
                        in {*CONSTITUTIONAL_ATOM_TYPES, "adjudication"}
                        or GovernanceService.is_immutable_primary_record(current)
                        or any(
                            key
                            in {
                                "ratification",
                                "epistemic_standing",
                                "normative_standing",
                                "operational_authority",
                                "constitutional_standing",
                            }
                            for key in dict(body.get("payload_patch") or {})
                        )
                    )
                )
                context = self._authorization_context(
                    server, body, required=protected
                )
                return self._write_json(
                    amos.update_atom(
                        body["atom_id"],
                        payload_patch=body.get("payload_patch"),
                        set_fields=body.get("set_fields"),
                        expected_version=body.get("expected_version"),
                        actor=(
                            str(context["actor"])
                            if protected and context.get("actor")
                            else body.get("actor", "http")
                        ),
                        authorization_context=context,
                        idempotency_key=body.get("idempotency_key"),
                    )
                )
            if path == "/v1/proposals:ratify":
                context = self._authorization_context(server, body, required=True)
                return self._write_json(
                    amos.ratify_proposal(
                        proposal_ref=body["proposal_ref"],
                        adjudication_ref=body["adjudication_ref"],
                        expected_version=body["expected_version"],
                        actor=str(context["actor"]),
                        authorization_context=context,
                        idempotency_key=body.get("idempotency_key"),
                    )
                )
            if path == "/v1/proposals:resolve":
                context = self._authorization_context(server, body, required=True)
                return self._write_json(
                    amos.resolve_proposal(
                        proposal_ref=body["proposal_ref"],
                        adjudication_ref=body["adjudication_ref"],
                        expected_version=body["expected_version"],
                        actor=str(context["actor"]),
                        authorization_context=context,
                        idempotency_key=body.get("idempotency_key"),
                    )
                )
            if path == "/v1/constitutional-records:replace":
                context = self._authorization_context(server, body, required=True)
                return self._write_json(
                    amos.replace_constitutional_record(
                        current_ref=body["current_ref"],
                        successor_ref=body["successor_ref"],
                        adjudication_ref=body["adjudication_ref"],
                        expected_current_version=body[
                            "expected_current_version"
                        ],
                        expected_successor_version=body[
                            "expected_successor_version"
                        ],
                        actor=str(context["actor"]),
                        authorization_context=context,
                        idempotency_key=body.get("idempotency_key"),
                    )
                )
            if path == "/v1/provenance:analyze":
                return self._write_json(amos.analyze_provenance(**body))
            if path == "/v1/ratifications:diachronic-status":
                return self._write_json(
                    amos.diachronic_ratification_status(**body)
                )
            if path == "/v1/atoms:archive":
                current = amos.store.get_atom(str(body.get("atom_id") or ""))
                protected = bool(
                    current
                    and (
                        current.get("type")
                        in {*CONSTITUTIONAL_ATOM_TYPES, "adjudication"}
                        or GovernanceService.is_immutable_primary_record(current)
                    )
                )
                context = self._authorization_context(
                    server, body, required=protected
                )
                return self._write_json(
                    amos.archive_atom(
                        body["atom_id"],
                        reason=body.get("reason", "archived"),
                        expected_version=body.get("expected_version"),
                        actor=(
                            str(context["actor"])
                            if protected and context.get("actor")
                            else body.get("actor", "http")
                        ),
                        authorization_context=context,
                    )
                )
            if path == "/v1/atoms:merge":
                return self._write_json(amos.merge_atoms(**body))
            if path == "/v1/atoms:get":
                request = dict(body)
                atom_id = request.pop("atom_id")
                policy_schedule = None
                if bool(request.get("run_policy", True)):
                    policy_schedule = server.memory_policy_worker.request_tick(
                        trigger="retrieve_atom",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                packet = amos.retrieve_atom(atom_id, **request)
                if policy_schedule is not None:
                    packet["policy_schedule"] = policy_schedule
                return self._write_json(packet)
            if path == "/v1/evidence:batch-get":
                request = {**body, "_batch_bytes": min(16 * 1024**2, server.MAX_RESPONSE_BYTES)}
                return self._write_json(amos.retrieve_evidence_batch(**request))
            if path == "/v1/evidence:get":
                request = dict(body)
                evidence_id = request.pop("evidence_id")
                policy_schedule = None
                if bool(request.get("run_policy", True)):
                    policy_schedule = server.memory_policy_worker.request_tick(
                        trigger="retrieve_evidence",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                packet = amos.retrieve_evidence(evidence_id, **request)
                if policy_schedule is not None:
                    packet["policy_schedule"] = policy_schedule
                return self._write_json(packet)
            if path == "/v1/packets:retrieve":
                request = dict(body)
                policy_schedule = None
                if bool(request.get("run_policy", True)):
                    policy_schedule = server.memory_policy_worker.request_tick(
                        trigger="retrieve_packet",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                packet = amos.retrieve_packet(**request)
                if policy_schedule is not None:
                    packet["policy_schedule"] = policy_schedule
                return self._write_json(packet)
            if path == "/v1/reasoning-frames:compile":
                request = self._reasoning_request(body, page=False)
                if bool(request.get("run_policy", True)):
                    server.memory_policy_worker.request_tick(
                        trigger="compile_memory_frame",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                frame = amos.compile_memory_frame(**request)
                return self._write_json(frame)
            if path == "/v1/reasoning-pages:load":
                request = self._reasoning_request(body, page=True)
                if bool(request.get("run_policy", True)):
                    server.memory_policy_worker.request_tick(
                        trigger="load_memory_page",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                page = amos.load_memory_page(**request)
                return self._write_json(page)
            if path == "/v1/retrieval-outcomes":
                return self._write_json(amos.record_retrieval_outcome(**body))
            if path == "/v1/maintenance:request":
                return self._write_json(amos.request_maintenance(**body))
            if path == "/v1/deletion-requests":
                return self._write_json(amos.request_deletion(**body))
            if path == "/v1/runtime-state":
                return self._write_json(amos.record_runtime_state(**body))
            if path == "/v1/self-assessments":
                return self._write_json(amos.record_self_assessment(**body))
            if path == "/v1/self-awareness:retrieve":
                return self._write_json(amos.retrieve_self_awareness(**body))
            if path == "/v1/agentic-recall:retrieve":
                return self._write_json(amos.retrieve_agentic_recall(**body))
            if path == "/v1/shared-views:retrieve":
                request = dict(body)
                policy_schedule = None
                if bool(request.get("run_policy", True)):
                    policy_schedule = server.memory_policy_worker.request_tick(
                        trigger="retrieve_shared_view",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                view = amos.retrieve_shared_view(**request)
                if policy_schedule is not None:
                    view["policy_schedule"] = policy_schedule
                return self._write_json(view)
            if path == "/v1/shared-views:refresh":
                request = dict(body)
                policy_schedule = None
                if bool(request.get("run_policy", True)):
                    policy_schedule = server.memory_policy_worker.request_tick(
                        trigger="refresh_shared_view",
                        scope=request.get("scope") or {},
                    )
                    request["run_policy"] = False
                view = amos.refresh_shared_view(**request)
                if policy_schedule is not None:
                    view["policy_schedule"] = policy_schedule
                return self._write_json(view)
            if path == "/v1/procedures:execution-policy":
                return self._write_json(amos.evaluate_procedure_execution(**body))
            if path == "/v1/capacity:configure":
                return self._write_json(amos.configure_capacity_budget(**body))
            if path == "/v1/smp:analyze":
                return self._write_json(amos.run_smp_analysis(**body))
            if path == "/v1/memory-policy:configure":
                return self._write_json(amos.configure_memory_policy(**body))
            if path == "/v1/memory-policy:run":
                return self._write_json(amos.run_memory_policy(**body))
            if path == "/v1/maintenance-distiller:run":
                raise RuntimeError(
                    "maintenance distiller must use the isolated execution lane"
                )
            raise NotImplementedError

        def _reasoning_request(
            self, body: dict[str, Any], *, page: bool
        ) -> dict[str, Any]:
            common = {
                "need",
                "purpose",
                "depth",
                "scope",
                "requester",
                "target_processor",
                "memory_mode",
                "token_or_byte_budget",
                "run_policy",
            }
            allowed = common | (
                {"frame_id", "revision", "page", "allow_evidence_advance"} if page else {"task_context"}
            )
            if page and not isinstance(body.get("allow_evidence_advance", False), bool):
                raise ValidationError("allow_evidence_advance must be a boolean")
            required = (
                {"frame_id", "revision", "page"} if page else {"need", "purpose"}
            )
            unknown = sorted(set(body) - allowed)
            missing = sorted(required - set(body))
            if unknown:
                raise ValidationError(
                    "unknown reasoning request field(s): " + ", ".join(unknown)
                )
            if missing:
                raise ValidationError(
                    "missing reasoning request field(s): " + ", ".join(missing)
                )
            request = dict(body)
            object_fields = {"scope"}
            if page:
                object_fields.update({"revision", "page"})
            else:
                object_fields.add("task_context")
            for field in sorted(object_fields):
                if (
                    field in request
                    and request[field] is not None
                    and not isinstance(request[field], dict)
                ):
                    raise ValidationError(f"{field} must be an object")
            text_fields = {"requester", "target_processor", "depth", "memory_mode"}
            if page:
                text_fields.add("frame_id")
            else:
                text_fields.update({"need", "purpose"})
            for field in sorted(text_fields):
                if field in request and (
                    not isinstance(request[field], str)
                    or not request[field].strip()
                ):
                    raise ValidationError(f"{field} must be a non-empty string")
            if page:
                for field in ("need", "purpose"):
                    if field in request and request[field] is not None and (
                        not isinstance(request[field], str)
                        or not request[field].strip()
                    ):
                        raise ValidationError(
                            f"{field} must be null or a non-empty string"
                        )
            if "run_policy" in request and not isinstance(request["run_policy"], bool):
                raise ValidationError("run_policy must be a boolean")
            budget = request.get("token_or_byte_budget")
            if budget is not None and (
                isinstance(budget, bool) or not isinstance(budget, (int, dict))
            ):
                raise ValidationError(
                    "token_or_byte_budget must be an integer or object"
                )
            return request

        def _read_json(self) -> dict[str, Any]:
            server = cast(AmosHTTPServer, self.server)
            if (
                "Transfer-Encoding" in self.headers
                or len(self.headers.get_all("Content-Length", [])) > 1
            ):
                raise ValidationError("ambiguous request length")
            try:
                length = int(self.headers.get("Content-Length", "0") or "0")
            except ValueError as exc:
                raise ValidationError("invalid Content-Length") from exc
            if not 0 <= length <= server.MAX_REQUEST_BYTES:
                raise ValidationError("request exceeds byte limit")
            raw = bytearray()
            while len(raw) < length:
                remaining = self._request_deadline_remaining()
                if remaining <= 0:
                    raise RequestDeadlineExceeded("request_body")
                self.connection.settimeout(min(server.IO_TIMEOUT, remaining))
                try:
                    data = self.rfile.read1(min(length - len(raw), 65536))
                except TimeoutError as exc:
                    raise RequestDeadlineExceeded("request_body") from exc
                if not data:
                    raise ValidationError("incomplete request body")
                raw.extend(data)
            if not raw:
                return {}
            try:
                data = json.loads(raw.decode("utf-8"))
            except UnicodeDecodeError as exc:
                raise ValidationError("invalid UTF-8 request") from exc
            if not isinstance(data, dict):
                raise json.JSONDecodeError("expected JSON object", raw.decode("utf-8"), 0)
            return data

        def _request_deadline_epoch(self) -> float:
            raw = str(self.headers.get("X-Request-Deadline-Epoch-Ms") or "")
            if not raw:
                return time.time() + cast(
                    AmosHTTPServer, self.server
                ).DEFAULT_REQUEST_DEADLINE_SECONDS
            try:
                return min(time.time() + 600, int(raw) / 1000.0)
            except (ValueError, OverflowError):
                return 0.0

        def _request_deadline_remaining(self) -> float:
            remaining = remaining_seconds()
            if remaining is not None:
                return remaining
            return max(0.0, self._request_deadline_epoch() - time.time())

        def _write_saturated(
            self, *, stage: str = "request_capacity_admission"
        ) -> None:
            self._write_json(
                {
                    "status": "error",
                    "error": "AMOS request capacity was unavailable before deadline",
                    "code": "request_capacity_exhausted",
                    "stage": stage,
                    "retry_after_ms": 250,
                    "retryable": True,
                },
                status=HTTPStatus.SERVICE_UNAVAILABLE,
            )

        def _authorization_context(
            self,
            server: AmosHTTPServer,
            body: Mapping[str, Any],
            *,
            required: bool,
        ) -> dict[str, Any]:
            supplied = dict(body.get("authorization_context") or {})
            forbidden = sorted(
                {"identity_ref", "actor", "capabilities"}.intersection(supplied)
            )
            if forbidden:
                raise AccessDenied(
                    "identity, actor, and capabilities are transport-authenticated; "
                    "caller JSON cannot supply: " + ", ".join(forbidden)
                )
            header = str(self.headers.get("Authorization") or "")
            principal: dict[str, Any] | None = None
            if header.startswith("Bearer "):
                candidate = header[7:]
                for token, configured in server.governance_principals.items():
                    if hmac.compare_digest(candidate, token):
                        principal = dict(configured)
                        break
            if required and principal is None:
                raise AccessDenied(
                    "cognitive governance requires an authenticated service principal"
                )
            return {**supplied, **(principal or {})}

        def _write_json(
            self, payload: dict[str, Any], *, status: HTTPStatus = HTTPStatus.OK
        ) -> None:
            trace_stage("encode")
            if not record_read_effects():
                payload = {**payload, "read_effects_recorded": False,
                           "observation_only": True}
            server = cast(AmosHTTPServer, self.server)
            raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode(
                "utf-8"
            )
            trace_stage("encoded")
            if len(raw) > server.MAX_RESPONSE_BYTES:
                status = HTTPStatus.INTERNAL_SERVER_ERROR
                raw = b'{"status":"error","code":"response_too_large","retryable":false,"error":"Response exceeds byte limit. Reconcile any mutation by key."}'
            self.connection.settimeout(
                min(server.IO_TIMEOUT, max(0.05, self._request_deadline_remaining()))
            )
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.close_connection = not (self.reusable and status == HTTPStatus.OK and not server.closing)
            self.send_header("Connection", "close" if self.close_connection else "keep-alive")
            request_id = self.headers.get("X-Request-ID")
            if (
                request_id
                and len(request_id) <= 256
                and "\r" not in request_id
                and "\n" not in request_id
            ):
                self.send_header("X-Request-ID", request_id)
            self.end_headers()
            try:
                self.wfile.write(raw)
                if not self.close_connection:
                    self.connection.settimeout(min(5.0, server.IO_TIMEOUT))
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                self.close_connection = True
                return

    return AmosHandler


def serve(
    host: str,
    port: int,
    db_path: str,
    *,
    maintenance_processor_paths: list[str] | None = None,
    governance_principals: Mapping[str, Mapping[str, Any]] | None = None,
    checkpoint_every: int = 0,
    checkpoint_changes: int = 0,
    transaction_captures: bool = False,
    continuous_maintenance: bool = False,
    bounded_maintenance: bool = False,
    partition_journal: bool = False,
    pace_model: bool = False,
    warm_recent: bool = False,
    native_lsa: bool = False,
) -> None:
    server = AmosHTTPServer(
        (host, port),
        db_path,
        maintenance_processor_paths=maintenance_processor_paths,
        governance_principals=governance_principals,
        checkpoint_every=checkpoint_every,
        checkpoint_changes=checkpoint_changes,
        transaction_captures=transaction_captures,
        continuous_maintenance=continuous_maintenance,
        bounded_maintenance=bounded_maintenance,
        partition_journal=partition_journal,
        pace_model=pace_model, warm_recent=warm_recent, native_lsa=native_lsa,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()
