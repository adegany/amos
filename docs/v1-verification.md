# AMOS V1-Local Verification Matrix

This document maps the verified implementation boundary in
[`v1-local-contract.md`](v1-local-contract.md) to code and tests. The checked-in
runtime profile is one AMOS HTTP service process with one service-owned SQLite
store. See the [architecture](architecture.md) and
[operations guide](operations.md) for the current profile. PostgreSQL DDL
describes a future adapter.

Status terms:

- **Implemented:** checked-in behavior with automated verification.
- **Partial:** only the stated v1-local subset is implemented.
- **Evidence plus bounded smoke checks** means the benchmark is reproducible
  and pytest applies thresholds to a small workload.

## Architecture and artifact coverage

| Area | Implementation | Primary tests |
| --- | --- | --- |
| Public API composition | `src/amos/service.py` stable `Amos` API entry point | `tests/test_architecture.py`, plus the entire suite through the stable entry point |
| Constitutional self-ratification | `src/amos/governance_service.py`, `src/amos/schemas.py`, `schemas/constitutional_governance.schema.json` | `tests/test_constitutional_governance.py` |
| Mutations and lifecycle | `src/amos/mutations_service.py`, `src/amos/access_service.py`, `src/amos/graph_service.py` | `tests/test_schema_and_mutations.py` |
| Retrieval, attention, ranking, and lifecycle modes | `src/amos/retrieval_service.py`, `src/amos/index_service.py` | `tests/test_retrieval.py`, `tests/test_constitutional_governance.py` |
| Coherent reasoning frames and demand pages | `src/amos/reasoning_service.py` | `tests/test_reasoning_frames.py`, `tests/test_mirror_agent_demo.py` |
| Self-model and shared views | `src/amos/views_service.py` | `tests/test_self_models.py` |
| Stewardship and SMP | `src/amos/stewardship_service.py`, `src/amos/maintenance.py`, `src/amos/smp.py` | `tests/test_maintenance.py` |
| Automatic policy and capacity | `src/amos/policy_service.py`, `src/amos/capacity_service.py`, `src/amos/workers.py` | `tests/test_policy_and_capacity.py` |
| Routine text-index preservation and targeted stale-row restoration | `src/amos/index_service.py`, `src/amos/policy_service.py`, `src/amos/store.py` | `tests/test_policy_and_capacity.py::test_routine_policy_preserves_transactional_text_index` (update/delete correctness, zero routine rewrites, restoration after pruning or cleanup is disabled, and replay) |
| Host adapters and generic defaults | `src/amos/adapter.py`, `src/amos/index_service.py`, `src/amos/policy_service.py` | `tests/test_memory_adapter.py` |
| External processor packs | `src/amos/maintenance.py`, `src/amos/stewardship_service.py` | `tests/test_processor_packs.py` |
| Processor worksets and hierarchical evidence coverage | `src/amos/maintenance.py`, `src/amos/stewardship_service.py` | `tests/test_processor_packs.py` |
| Edge derivation and legacy migration | `src/amos/graph_service.py`, `src/amos/store.py` | `tests/test_maintenance.py` |
| Graph/proposal/processor quality diagnostics | `src/amos/policy_service.py` | `tests/test_policy_and_capacity.py` |
| Journal and health verification | `src/amos/diagnostics_service.py`, `src/amos/store.py` | `tests/test_schema_and_mutations.py`, `tests/test_policy_and_capacity.py` |
| Readiness, inventory diagnostics, and retryable HTTP failures | `src/amos/http_api.py`, `src/amos/diagnostics_service.py` | `tests/test_cli_http.py` |
| Journal compaction eligibility and snapshot recovery | `src/amos/store.py`, `src/amos/journal_replay.py` | `tests/test_storage_compaction.py`, including `test_ineligible_journal_compaction_does_not_decode_archives` (below-threshold skip without decoding retained state) |
| SQLite concurrency and maintenance fairness | `src/amos/store.py`, `src/amos/service.py`, `src/amos/index_service.py`, `src/amos/policy_service.py` | `tests/test_concurrency.py` |
| Exact reads, observation mode and diagnostic admission | `src/amos/http_api.py`, `src/amos/request_context.py`, `src/amos/continuity_service.py` | `tests/test_observation_reads.py`, `tests/test_cli_http.py` |
| Guarded project writes, compact capture and transaction receipts, verified evidence | `src/amos/continuity_service.py`, `src/amos/mutations_service.py`, `src/amos/store.py` | `tests/test_transaction_capture.py`, `tests/test_write_latency.py` |
| Pinned model inputs and online publication under writes | `src/amos/index_service.py`, `src/amos/_lsa_worker.py`, `src/amos/store.py` | `tests/test_continuous_maintenance.py`, `tests/test_scale_contracts.py` |
| Worker admission, paced publication, grouped inputs and scheduled work | `src/amos/workers.py`, `src/amos/policy_workset.py`, `src/amos/policy_service.py` | `tests/test_bounded_maintenance.py`, `tests/test_continuous_maintenance.py` |
| Journal format, offline conversion, fallback recovery and evidence-only page advancement | `src/amos/journal_chunks.py`, `src/amos/store.py`, `src/amos/reasoning_service.py` | `tests/test_scale_recovery.py` |
| Incremental snapshots, sealing, ownership, corruption and interrupted publication | `src/amos/journal_chunks.py`, `src/amos/journal_fold.py`, `src/amos/store.py` | `tests/test_journal_partitions.py`, `tests/test_continuous_maintenance.py` |
| Workload validation and regression checks | `benchmarks/project_load.py`, `benchmarks/check_load.py` | `tests/test_scale_load.py`, `tests/test_scale_gate.py`, `tests/test_benchmark.py` |
| HTTP and CLI adapters | `src/amos/http_api.py`, `src/amos/cli.py` | `tests/test_cli_http.py` |
| Restart examples, cited evidence, guarded saves and stale edits | [HTTP examples](../usage_examples/README.md) | `tests/test_usage_examples.py` |
| Mirror Agent reference integration | `usage_examples/mirror_agent/mirror_agent_demo.py`, `usage_examples/mirror_agent/mirror_agent_ui.py` | `tests/test_mirror_agent_demo.py` (packets, frames/pages, exact lookup, canonical graph metadata, governed proposals, truthful feedback, browser endpoints) |
| JSON Schema artifacts | `schemas/*.schema.json`, dependency-free runtime mirror in `src/amos/schemas.py` | `tests/test_schema_and_mutations.py::test_runtime_enforces_typed_payload_contracts`, `tests/test_schema_and_mutations.py::test_runtime_enforces_json_schema_property_types_and_score_bounds` |
| Canonical interaction continuity | `src/amos/continuity_service.py`, `schemas/memory_transaction.schema.json`, `schemas/memory_head.schema.json`, `schemas/cognitive_workspace.schema.json`, `schemas/interaction_projection.schema.json` | `tests/test_continuity.py` |
| SQLite setup | `migrations/sqlite/001_initial.sql` for the initial tables, `src/amos/store.py` for runtime schema initialization and updates | Initial migration check below, store and recovery tests above |
| Postgres target contract | `migrations/postgres/001_initial.sql` | Artifact only; runtime verification is intentionally absent |

## Acceptance status

| Gate | Status | Current verification evidence and boundary |
| --- | --- | --- |
| Schema | Partial | Envelope separation, required fields, property types, enum constraints and scores are tested. [Some optional HTTP fields](v1-local-contract.md#11-authoritative-schema-format) are absent from the static schemas. |
| Journal | Implemented | Events include authorization context, expected versions, checksums, and projection status. |
| Projection | Implemented | Canonical mutations append events and project graph changes transactionally. |
| Replay | Implemented | `DiagnosticsService.verify_replay()` rebuilds from the latest compressed snapshot plus the live tail. Chain verification checks retained event bodies and truthfully labels older digest-only segment boundaries. |
| Retrieval and attention | Implemented | Graph-version cache keys, token candidate indexing, semantic fallback, scoped edge activation, score components, omissions, provenance, degradation, and attention traces are tested. |
| Self-awareness and agentic recall | Implemented | Runtime capability suppression, commitments, calibration, responsibility attribution, counterevidence, and self-narrative expiry are tested. |
| Shared memory | Implemented | Common graph-version views plus identity-specific overlays and evidence omissions are tested. |
| Authorization | Implemented | Scope, visibility, mutation roles, trust levels, capabilities, and evidence visibility are independently exercised. |
| Constitutional authorship | Implemented | External sources can remain evidence, but only an identity-matched `self_ratification` capability can adopt a proposal; generic mutation and privileged maintenance cannot substitute for that transition. |
| Deletion | Partial | Expired atom/edge payload rows are physically purged behind tombstones and retired identities; hot indexes/cache and compacted journal bodies are removed. External evidence archives, key management, and backups are not owned by v1-local. |
| Capacity | Partial | Used SQLite main-file bytes plus WAL drive one pressure mode, maintenance escalation, and packet degradation. Per-tier and external-store budgets are planned. |
| SMP and processor packs | Implemented | Deterministic proposal envelopes, review gates, low-risk auto-commit policy, and external processor loading are tested. |
| Memory policy | Implemented | Scheduled and forced policy, cleanup, distillation, and opt-in model, journal and idempotency workers are covered. Independent workers respect admission and policy checks. |
| Concurrency | Implemented for one process | Tests cover pinned reads, deadlines, FIFO writer admission, single-flight scheduled policy, bounded cleanup and safe model publication when text changes. The store can publish an earlier coherent model and identify it as stale. |
| Performance | Evidence plus bounded smoke checks | The [local benchmark](../benchmarks/README.md) measures writes, exact and repeated batch reads, cache hits and misses, deliberation, provenance, frames, pages, maintenance, journal verification, replay and SQLite file sizes. `tests/test_benchmark.py` checks writer admissions and requires deliberation and provenance p95 below one second on a 24-atom workload. |
| Observability | Implemented with declared constants | Health, capacity, index freshness, retrieval outcomes, and deletion residuals are reportable. Projection lag is fixed at zero for the transactional single-process profile. |
| Procedure policy | Implemented | Procedures are advisory; autonomous execution is denied by default. |
| LLM reviewer default | Implemented | Disabled and non-authoritative by default. |
| Durable-agent identity | Documentation contract | Agent identity is distinct from processor/model identity; dedicated runtime enforcement remains integration work. |

## Upgrade and recall checks

The v0.10.0 rehearsal used a disposable store written by v0.9.1. After
four eight-event compactions and six more writes, the store contained 38
events. It retained two full segments, two snapshots and 16 compact receipts.
The [offline conversion](operations.md#upgrade-an-existing-journal) converted
both retained segments and both snapshots. A second pass converted zero.
The journal head and graph version matched before and after. A keyed retry
kept version 38. Recovery from the preceding snapshot reproduced the latest
state. A new write passed journal and replay checks at version 39.

The [recall comparison](../benchmarks/README.md#compare-recall) matched
all four packet cases against v0.9.1. All 16 frame cases differed. The
fixture requests source binding and half the cases require scoped seeds.
The new descriptors carry source digests and scoped discovery limits the
eligible records. Across the tested budgets the previous build exposed 28
pages and this build exposed 22. These counts describe what fit in the
frames. They do not measure answer quality. Against the pre-release source
at `9c99c18`, all 20 cases and 22 pages matched.

## Performance evidence

Run a small local measurement in a fresh checkout. The benchmark creates a
temporary store by default. Use a new file if passing `--db`.

```sh
python3 benchmarks/benchmark_amos.py --atoms 24 --retrievals 2 \
  --exact-lookups 2 --reasoning-frames 1 --max-items 8 --markdown
```

This measures the **in-process API**. Add `--run-policy` to time a forced
maintenance pass. It does not exercise HTTP, concurrent callers or continuous
workers. Record the database size, fixture, machine, model configuration and
load before comparing latency across runs.

See the [v0.10.0 results and commands](../benchmarks/README.md#local-results-for-v0100)
for a 100-atom run with maintenance, including receipt reuse and the final
storage footprint.

The [project workload guide](../benchmarks/README.md#project-workloads)
describes the optional client driver required for end-to-end loopback tests.
The December 14 studies are historical measurements on specific revisions.
Their promotion, rollback and branch instructions applied to those trials.
Use [current server settings](operations.md#choose-a-server-profile) and
[the current journal upgrade procedure](operations.md#upgrade-an-existing-journal)
for deployment.

| Question | Evidence and boundary |
| --- | --- |
| Which reads improved? | The [scale trial](amos-scale-trial.md) separated frame, packet, exact lookup and write costs. The [scoped review](scoped-counterevidence-review-20261211.md) covers retrieval quality. |
| How much time is spent on writes? | The [HTTP write study](amos-write-latency.md) separates project creation and updates. The [architecture review](amos-architecture-review.md) tracks growth as one project's history grows. |
| Can maintenance keep up? | [Sustained traffic](amos-sustained-maintenance.md) and [bounded worker trials](amos-bounded-maintenance.md) measure model inputs, journal age, cleanup and queue depth. Some runs selected the optional native solver. |
| How do snapshots and project state scale? | [Partition tests](amos-journal-partitions.md), [operation history](amos-project-operations.md) and [compact directories](amos-project-directory.md) exercise different data shapes and client versions. |
| What remains unproven? | The [qualification plan](amos-next-performance-plan.md) defines a matched control and per-class latency targets. The [load checker](../benchmarks/check_load.py) rejects unsuitable comparisons. |

In the [large-project mixed workload](../benchmarks/results/project-directory/mixed.json),
four clients used six request classes. At 20 calls/s the final run completed
1,800 calls with a save p95 of 31.32 ms and a peak of two outstanding calls.
At 100 calls/s the two one-minute trials peaked at 19 and 15 outstanding
calls, above the limit of four. Earlier hour-long results used other workloads.
A tenfold throughput increase with a tenfold reduction in every class's p95
remains unverified.

## Verification commands

```bash
python3 -m compileall -q src
python3 -m pytest -q
db="$(mktemp -d)/check.sqlite3"
PYTHONPATH=src python3 -m amos.cli --db "$db" memory-policy
python3 - <<'PY'
import json
from pathlib import Path
for path in sorted(Path("schemas").glob("*.json")):
    json.loads(path.read_text())
print("schemas ok")
PY
python3 - <<'PY'
import sqlite3
from pathlib import Path
conn = sqlite3.connect(":memory:")
conn.executescript(Path("migrations/sqlite/001_initial.sql").read_text())
for table in [
    "amos_event_journal",
    "amos_atoms",
    "amos_edges",
    "amos_evidence",
    "amos_tombstones",
    "amos_packet_cache",
    "amos_derived_index_metadata",
]:
    conn.execute(f"SELECT 1 FROM {table} LIMIT 0")
print("sqlite migration ok")
PY
```

The HTTP endpoint tests skip explicitly when a sandbox forbids loopback
sockets. Outside such sandboxes they exercise the real stdlib HTTP adapter.
