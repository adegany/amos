"""Extra write workloads for project_load. All files live in the private fixture."""

from __future__ import annotations

import gc
import math
import threading
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from types import SimpleNamespace

MIX = ("exact", "frame", "packet", "capture", "scoped", "exact", "transition", "page")


def seed_completed(records, state, count, *, active=False):
    """Exercise real progress updates and terminal-run indexing before timing."""
    criteria = ["Review completed"]
    definition = records.put("definition", {"definition": {
        "mission": {"purpose": "Review evidence"}, "deliverables": {"criteria": criteria},
    }})
    state["active_configuration_ref"] = records.put("configuration", {"definition_ref": definition})
    for n in range(count):
        work, run = f"work-{n}", f"run-{n}"
        state["work"][work] = records.put("work", {
            "work_id": work, "run_id": run, "generation": 1, "status": "completed",
            "item": {"criteria": criteria}, "verification": {"satisfied": True},
        })
        state["runs"][run] = records.put("run", {
            "work_id": work, "run_id": run, "state": "completed", "workflow_ref": f"flow-{n}",
        })
    if not active:
        return ()
    state["work"]["active"] = records.put("work", {
        "work_id": "active", "run_id": "live", "generation": 1, "status": "running",
        "item": {"criteria": criteria},
    })
    # Isolate the cost of changing a reference from creating the run evidence.
    leases = [records.put("run", {
        "work_id": "active", "run_id": "live", "state": "running",
        "workflow_ref": "flow-live", "lease": n,
    }) for n in range(2)]
    state["runs"]["live"] = leases[1]
    return leases


def restore_directory(store, memory, project, payload):
    """Reconstruct the saved revision using only evidence from the reopened fixture."""
    from cogito.executive import project_directory

    offline = SimpleNamespace(scope=memory.scope, agent_id=memory.agent_id,
                              get=lambda ref: store.get_evidence(ref)["payload"])
    return project_directory.expand(offline, project, payload)


class ProjectWrites:
    """Exercise the Jev adapter and complete ProjectRecords saves separately."""

    def __init__(self, path, memory, kinds, args):
        self.memory = memory
        self.width = len(kinds)
        self.words = args.words
        self.size = args.value_bytes
        self.noisy = args.noisy_project
        self.lifetime = args.project_lifetime
        self.cycle = Counter()
        self.slot_counts = Counter()
        self.locks = [threading.Lock() for _ in range(args.clients)]
        self.versions = {}
        self.workflow = None
        self.records = None
        self.bundled = getattr(args, "bundle_project_receipt", False)
        self.initial_operations = getattr(args, "initial_operations", 0)
        self.append_operations = getattr(args, "append_operations", False)
        self.compact_operations = getattr(args, "compact_project_operations", False)
        self.completed = getattr(args, "completed_work", 0)
        self.initial_progress = {}
        if "save" in kinds:
            from cogito.executive.store import WorkflowStore
            from cogito.projects.records import ProjectRecords

            self.workflow = WorkflowStore(path.parent / "workflow.db")
            service = SimpleNamespace(
                agent=memory.agent_id,
                now=lambda: datetime.now(timezone.utc),
                runtime=SimpleNamespace(memory=memory, store=self.workflow),
            )
            self.records = service.records = ProjectRecords(service)
            self.definition = self.records.put(
                "definition", {"definition": {"mission": {"purpose": "Review evidence"}}}
            )
        for kind in ("advance", "save"):
            if kind not in kinds:
                continue
            for i in range(args.clients):
                project = f"{kind}-{i}"
                self.versions[project] = 1
                details = {"summary": "review " * self.words}
                if kind == "save":
                    details["project_state"] = {
                        "project_ref": project, "execution_owner": "autonomous",
                        "lifecycle": "active", "version": 1, "learning": {},
                        "runs": {}, "work": {}, "draft_definition_ref": self.definition,
                    }
                    if self.initial_operations or self.append_operations:
                        state = details["project_state"]
                        state["operations"] = {}
                        for n in range(self.initial_operations):
                            self.records.remember(state, f"initial-{n}", "review", {"step": n},
                                                  {"record_ref": self.definition})
                memory.transition(
                    "project", project, "Review evidence", "active", [],
                    project + "-1", {}, work_details=details,
                )
                if kind == "save" and self.completed:
                    state, head = self.records.load(project)
                    leases = seed_completed(self.records, state, self.completed, active=True)
                    self.records.commit(state, head, actor=memory.agent_id, reason="seed progress")
                    self.versions[project] = state["version"]
                    self.initial_progress[project] = SimpleNamespace(
                        work=state["work"], runs=state["runs"], ref=state["execution_progress_ref"], leases=leases,
                    )

    def close(self):
        if self.workflow is not None:
            self.workflow.close()

    def run(self, kind, n):
        from cogito.executive.contracts import digest

        if kind == "put":
            key = f"put-{n}"
            return "put", key, self.memory.put("load", {"value": "x" * self.size}, key)
        cycle = n // self.width
        slot = cycle % len(self.locks)
        if self.noisy and len(self.locks) > 1:
            slot = 0 if cycle % 5 else 1 + (cycle // 5) % (len(self.locks) - 1)
        project = f"{kind}-{slot}"
        with self.locks[slot]:
            self.slot_counts[slot] += 1
            if kind == "lifecycle":
                return self._step_project(slot)
            version = self.versions[project]
            if kind == "advance":
                prior = f"{project}-{version}"
                head = {"head_ref": "goal:jev:" + digest(prior), "head_version": version}
                key = f"{project}-{version + 1}"
                ref = self.memory.transition(
                    "project", project, "Review evidence", "active", [], key, head,
                    work_details={"summary": "review " * self.words},
                )
            else:
                state, head = self.records.load(project)
                assert state["version"] == head["head_version"] == version
                if self.completed:
                    state["runs"]["live"] = self.initial_progress[project].leases[version % 2]
                sources = []
                if version % 5 == 0:
                    lesson = self.records.put("learning", {
                        "statement": f"Review {project} evidence at version {version}",
                        "confidence": 0.7, "actor": "load-test", "status": "adopted",
                        "scope": "project", "applicability": "Review",
                        "evidence_refs": [self.definition], "counter_evidence_refs": [],
                    })
                    state["learning"]["review"] = lesson
                    sources.append(lesson)
                if self.append_operations:
                    request_id = f"update-{version}"
                    args = {"step": version}
                    assert self.records.operation(state, request_id, "review", args) is None
                    self.records.remember(state, request_id, "review", args, {"saved": version})
                result = self.records.commit(
                    state, head, actor="load-test", reason="review", source_refs=sources
                )
                assert result["version"] == version + 1
                ref = result["last_receipt_ref"]
            self.versions[project] += 1
            return kind, project, version + 1, ref

    def _step_project(self, slot):
        # Exercise AMOS's explicit terminal-head contract on synthetic series.
        # This is separate from the end-to-end Jev save measurement.
        series, index = divmod(self.cycle[slot], self.lifetime)
        project = f"cycle-{slot}-{series}"
        version = index + 1
        terminal = version == self.lifetime
        ref = f"{project}-v{version}"
        atom = {
            "type": "goal", "id": ref, "scope": self.memory.scope,
            "payload": {"objective": "Review evidence", "project_ref": project,
                        "revision": version, "status": "closed" if terminal else "active",
                        "summary": "review " * self.words},
        }
        if terminal:
            atom["decay_policy"] = {"retain_archived_head": True}
        result = self.memory.client.commit_memory_transaction(
            actor=self.memory.agent_id, scope=self.memory.scope, idempotency_key=ref,
            atoms=[atom], receipt_source_type="lifecycle",
            head_updates=[{
                "series_kind": "project_work", "series_id": project, "new_head_ref": ref,
                "expected_head_ref": f"{project}-v{index}" if index else None,
                "expected_head_version": index,
            }],
        )
        assert result["heads"][0]["head_version"] == version
        self.cycle[slot] += 1
        return "lifecycle", project, version, result["receipt_id"]

    def verify(self, store, check):
        if check[0] == "put":
            _, key, ref = check
            row = store.get_evidence(ref)
            saved = store.get_idempotency(store.conn, "load-test", key)
            return bool(row and saved and row["event_id"] == saved["event_id"]
                        and row["source_ref"] == key and row["payload"] == {"value": "x" * self.size})
        kind, project, version, ref = check
        rows = store.list_memory_head_history(
            scope=self.memory.scope, series_kind="project_work",
            series_id=project, versions=[version],
        )
        evidence = store.get_evidence(ref)
        if not evidence or len(rows) != 1:
            return False
        row = rows[0]
        atom = store.get_atom(row["head_ref"])
        if not atom or atom["payload"]["revision"] != version:
            return False
        payload = evidence["payload"]
        if kind == "lifecycle":
            terminal = version == self.lifetime
            return (row["journal_event_id"] == payload.get("event_id")
                    and atom["id"] == f"{project}-v{version}"
                    and atom["payload"]["status"] == ("closed" if terminal else "active")
                    and (not terminal or atom["decay_policy"].get("retain_archived_head") is True))
        if kind == "advance":
            return row["journal_event_id"] == (
                payload.get("event_id") or payload.get("event", {}).get("event_id")
            )
        state = atom["payload"]["work_details"]["project_state"]
        if self.completed:
            if getattr(self.memory.client, "compact_project_work", False):
                if not restore_directory(store, self.memory, project, atom["payload"]):
                    return False
            initial = self.initial_progress[project]
            if (state["work"] != initial.work
                    or state["runs"] != {**initial.runs, "live": initial.leases[(version - 1) % 2]}
                    or state["execution_progress_ref"] != initial.ref
                    or state["operational_index"]["open_run_ids"] != ["live"]):
                return False
        lesson = state["learning"].get("review")
        if self.initial_operations or self.append_operations:
            from cogito.executive.contracts import digest
            from cogito.projects import operation_history

            start = 2 if self.completed else 1
            expected = self.initial_operations + (version - start if self.append_operations else 0)
            root = state.get("operation_history")
            if bool(root) != self.compact_operations:
                return False
            if root:
                page = store.get_evidence(root["ref"])
                if (not page or root["count"] != expected
                        or (self.append_operations and page["event_id"] != row["journal_event_id"])):
                    return False
            elif len(state["operations"]) != expected:
                return False

            records = SimpleNamespace(
                runtime=self.records.runtime, get=lambda ref: store.get_evidence(ref)["payload"]
            )
            if self.append_operations:
                key = digest(["review", f"update-{version - 1}"])
                if operation_history.entry(records, state, key) != {
                    "input_digest": digest({"step": version - 1}), "result": {"saved": version - 1}
                }:
                    return False
            if version == self.versions[project]:
                history = operation_history.materialize(records, state)
                if len(history) != expected:
                    return False
                for n in range(self.initial_operations):
                    if history.get(digest(["review", f"initial-{n}"])) != {
                        "input_digest": digest({"step": n}), "result": {"record_ref": self.definition}
                    }:
                        return False
                if self.append_operations:
                    for n in range(start, version):
                        if history.get(digest(["review", f"update-{n}"])) != {
                            "input_digest": digest({"step": n}), "result": {"saved": n}
                        }:
                            return False
        if self.bundled:
            from cogito.executive.contracts import digest

            event = store.get_event(row["journal_event_id"])
            key = (event or {}).get("idempotency_key")
            if not key or evidence["source_ref"] != "project:transition:" + digest(payload):
                return False
            saved = store.get_idempotency(store.conn, self.memory.agent_id, key)
            transition = store.get_idempotency(store.conn, self.memory.agent_id, evidence["source_ref"])
            final = store.get_idempotency(store.conn, self.memory.agent_id, key + ":receipt")
            summary = saved["response"] if saved else {}
            receipt = store.get_evidence(summary.get("receipt_id", ""))
            if (not transition or not final or not receipt
                    or summary.get("capture_id") != ref
                    or transition["event_id"] != evidence["event_id"]
                    or final["event_id"] != receipt["event_id"]
                    or receipt["payload"]["event_id"] != row["journal_event_id"]
                    or receipt["payload"].get("capture_id") != ref
                    or saved["event_id"] != row["journal_event_id"]
                    or ref not in atom["payload"]["source_refs"]):
                return False
            if lesson and (version - 1) % 5 == 0:
                projection = store.get_atom("semantic:jev:project-lesson:" + digest(lesson))
                if not projection or projection["evidence_refs"] != [lesson, self.definition]:
                    return False
        return (state["version"] == payload["version"] == version
                and state["last_receipt_ref"] == ref
                and (not lesson or store.get_evidence(lesson) is not None))


class WriteTrace:
    """Join content-free stage timings by logical attempt, including retries."""

    spans = {
        "client_wait": ("request", "pool_ready"),
        "body_parse": ("parse_start", "parsed"),
        "admission": ("parsed", "admitted"),
        "feedback": ("feedback_start", "feedback_done"),
        "prepare": ("prepare", "prepared"),
        "writer_wait": ("writer_queue", "writer_acquired"),
        "sqlite_begin": ("writer_acquired", "begun"),
        "writer_work": ("begun", "commit_start"),
        "commit": ("commit_start", "committed"),
        "encode": ("encode", "encoded"),
        "body_delivery": ("headers", "last_byte"),
        "decode": ("last_byte", "decoded"),
        "exact_read": ("exact_read", "decoded"),
    }

    def __init__(self, server, client, db_path):
        self.events = defaultdict(list)
        self.rows = defaultdict(list)
        self.server = server
        self.client = client
        self.wal = db_path.with_name(db_path.name + "-wal")
        self.gc_runs = 0
        self.gc_ns = 0
        self.gc_start = 0
        self.lock = threading.Lock()
        server.write_trace = client.write_trace = self.mark
        gc.callbacks.append(self.collect)

    def close(self):
        gc.callbacks.remove(self.collect)
        self.server.write_trace = self.client.write_trace = None

    def collect(self, phase, info):
        if phase == "start":
            self.gc_start = time.monotonic_ns()
        elif self.gc_start:
            self.gc_runs += 1
            self.gc_ns += time.monotonic_ns() - self.gc_start
            self.gc_start = 0

    def mark(self, key, stage):
        if key.startswith("trial-"):
            with self.lock:
                self.events[key].append((stage, time.monotonic_ns()))

    def counters(self):
        # The WAL checkpoint sequence changes on WAL restart. Observational
        # only, never issue a checkpoint on behalf of the benchmark.
        try:
            with self.wal.open("rb") as stream:
                sequence = stream.read(16)[12:16]
        except FileNotFoundError:
            sequence = None
        return (self.gc_runs, self.server.memory_policy_worker.status()["run_count"], sequence,
                self.gc_ns)

    def finish(self, key, kind, scheduled, started, ended, cpu, before):
        after = self.counters()
        with self.lock:
            events = self.events.pop(key, [])
        times = Counter()
        pending = {}
        for stage, timestamp in events:
            for name, (first, last) in self.spans.items():
                if stage == first:
                    pending[name] = timestamp
                if stage == last and name in pending:
                    times[name] += timestamp - pending.pop(name)
        row = {k: round(v / 1e6, 4) for k, v in times.items()}
        row.update(
            total=round(1000 * (ended - scheduled), 4),
            scheduled_wait=round(1000 * (started - scheduled), 4),
            process_cpu=round(1000 * cpu, 4),
            requests=sum(stage == "request" for stage, _ in events),
            commits=sum(stage == "committed" for stage, _ in events),
            gc=after[0] - before[0], policy_ticks=after[1] - before[1],
            gc_elapsed=round((after[3] - before[3]) / 1e6, 4),
            wal_restart=int(before[2] != after[2]),
        )
        self.rows[kind].append(row)

    def summary(self):
        result = {}
        for kind, rows in self.rows.items():
            keys = set().union(*rows)
            result[kind] = {
                "n": len(rows),
                "request_counts": dict(Counter(r["requests"] for r in rows)),
                "commit_counts": dict(Counter(r["commits"] for r in rows)),
                "p95": {k: sorted(r.get(k, 0) for r in rows)[math.ceil(len(rows) * 0.95) - 1]
                        for k in sorted(keys)},
                "slowest": sorted(rows, key=lambda r: r["total"], reverse=True)[:5],
            }
        return result
