# AMOS Roadmap

This document tracks work beyond the verified v1-local profile. Checked-in
behavior and partial gates are defined by the
[`v1-local contract`](v1-local-contract.md) and mapped to evidence in the
[`verification matrix`](v1-verification.md). The
[`design spec`](design-spec.md) remains the long-term architecture.

## Shipped in v1-local

The [architecture](architecture.md) describes the current implementation.
The [operations guide](operations.md) distinguishes the default service
from features a launcher can enable.

- Canonical typed atoms, evidence, associative edges, schemas, lifecycle
  operations, access policy, and an append-only checksum journal.
- A thin public facade over explicit mutation, retrieval, reasoning, view,
  graph, indexing, stewardship, policy, capacity, and diagnostic services.
- Exact reads and bounded batches for evidence, atoms and heads. Separate
  observation reads let dashboards avoid creating feedback records.
- Associative packets, scoped retrieval, attention traces, feedback,
  self-awareness, agentic recall and shared views.
- Ordered interaction streams, discourse revisions, bounded workspaces,
  coherent reasoning frames and revision-bound pages.
- Atomic memory transactions with version guards, keyed receipts, optional
  bundled captures and verified evidence. Clients can implement [compact
  project histories](architecture.md#compact-projects-are-a-client-format).
- Constitutional self-ratification, proposal resolution, provenance analysis
  and authenticated amendments.
- Deterministic distillation, SMP analysis, canonical `semantic_facets` and
  `graph_relations`, processor packs, governed proposals, and review gates.
- Background policy scheduling, capacity pressure, retention, storage cleanup,
  SQLite compaction, index refresh, and cache invalidation.
- Optional independent model, journal and idempotency workers with paced
  publication and partitioned snapshot extensions.
- A single v2 journal writer, a legacy reader, offline conversion, compact
  receipts, previous-snapshot recovery and replay verification.
- A standard-library HTTP adapter, Python API, CLI, [runnable examples](../usage_examples/README.md),
  Mirror Agent, tests and [local and HTTP benchmarks](v1-verification.md#performance-evidence).

## Current hardening

- Extend the [large-project trials](amos-project-directory.md#mixed-writes-and-reads)
  with matched histories and sustained traffic. Track scheduled latency,
  slow individual requests, queue growth and maintenance lag per workload.
- Close [static schema gaps](v1-local-contract.md#11-authoritative-schema-format)
  for optional transaction and page fields and add parity tests.
- Exercise retrieval quality, scoped counterevidence and coherent page
  revalidation against larger, more varied histories.
- Verify independent restore, deletion handling and audit coverage at scale.
  Automate workload-specific regression checks before making capacity claims.

## Beyond v1-local

### Production storage and concurrency

- Implement and verify the Postgres runtime adapter described by the migration
  contract.
- Add a multi-process concurrency and consistency model, service-level cache
  invalidation, and production connection management.
- Define supported backup, restore, encryption-key, and external evidence-object
  ownership contracts.

### Journal recovery and retention

- Add an external cold-segment archive for payload-deep audit beyond the local
  compact-receipt boundary.
- Add signed or externally anchored snapshot and compact-segment manifests.
- Define enforcement boundaries for external archives, backups, and
  crypto-shredding.

### Capacity and scale

- Replace the single SQLite-file budget with per-tier and external-store
  capacity accounting.
- Add scoped budgets, production watermarks, expansion requests, and
  multi-tenant shielding.
- Establish production-scale latency and storage acceptance gates.

### Distributed service model

- Specify multi-instance coordination, client capabilities, pub/sub, and
  consistency guarantees.
- Preserve scope isolation and deterministic conflict handling across replicas.
- Keep authoritative application control outside AMOS while exposing auditable
  memory and proposal contracts to integrations.
