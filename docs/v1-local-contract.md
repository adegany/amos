# AMOS V1-Local Contract

**Status:** Verified implementation contract for the checked-in single-process
SQLite service profile.

The [runtime architecture](architecture.md) traces a request and the
[operations guide](operations.md) covers launch profiles and upgrades.
This document specifies defaults, API behavior and acceptance evidence. The longer-term architecture remains in
[`design-spec.md`](design-spec.md); planned work remains in
[`roadmap.md`](roadmap.md). Statements here use these status terms:

- **Implemented:** present in code and covered by automated tests or a checked
  repository artifact.
- **Partial:** the checked-in implementation covers only the explicitly named
  subset.
- **Planned:** architecture or deployment work not provided by v1-local.

## 1. V1 implementation baseline

The checked-in v1-local implementation uses the following concrete defaults.
These choices are intentionally conservative: they favor auditability, replay,
schema validation, and simple operations over maximum scale.

### 1.1 Authoritative schema format

V1 uses JSON Schema 2020-12 as the authoritative schema format.

```text
authoritative schemas:
  JSON Schema 2020-12

canonical interchange:
  JSON-compatible records

generated code:
  allowed for application models, validators, and API clients

schema compatibility:
  additive optional fields are minor-compatible
  required-field changes require a new schema_version
  semantic changes require a new schema_version
```

Generated Protobuf, Avro, or typed language models may be produced from the JSON Schemas later, but they are derived artifacts in v1.

The runtime remains dependency-free, so `src/amos/schemas.py` mirrors the
applicable envelope and per-type payload constraints in Python rather than
loading a third-party JSON Schema evaluator. Contract tests cover required
fields, property types, enum constraints, envelope separation, and canonical
score bounds. Changes to either representation must update those parity tests.

The static schema files do not describe every optional HTTP input. In
particular, [the transaction schema](../schemas/memory_transaction.schema.json)
omits `transaction_capture`, `verify_new_evidence` and `provenance_read`.
[The page request schema](../schemas/memory_page_request.schema.json) omits
`allow_evidence_advance`. Both reject undeclared fields during strict schema
validation. The running service accepts these extensions under the conditions
below. A schema-only client should use ordinary transactions and exact page
revisions until it supports the extensions.

### 1.2 Storage backend

V1-local storage layout

```text
service boundary:
  HTTP API server owns one SQLite database and a bounded pool of isolated Amos
  request connections

primary database:
  SQLite

canonical graph:
  normalized relational columns + JSON payloads

event journal:
  logical append-only sequence across amos_event_journal, retained segments
  and compact receipts for pruned ranges

evidence:
  amos_evidence stores captured records in SQLite
  external objects identified by source_ref remain under host control

derived vector index:
  replaceable derived lexical and LSA indexes; v1 does not require a bundled
  vector database

packet cache:
  SQLite table keyed by graph_version and request signature
```

Derived indexes and response caches are disposable. Retain canonical records,
evidence and required audit data according to the applicable lifecycle policy.

V1-local SQLite service profile:

```text
connection profile:
  foreign key enforcement enabled
  busy timeout configured for foreground/background contention
  WAL journal mode for file-backed databases
  synchronous=NORMAL for service-owned local durability/performance balance

canonical write profile:
  strong mutations use explicit transactions
  all in-process connections share FIFO writer admission for the same database
  maintenance reacquires admission for every bounded batch so queued foreground
  writes can run between batches
  batch atom commits preflight duplicate ids before writing
  keyed batch retries resolve the original all-or-nothing operation without
  duplicating atoms or journal events. Compaction can shorten old replies
  atom rows, edge rows, and journal entries commit atomically
  packet cache lookup is graph-version keyed; each ordinary successful mutation
  batch physically retires at most 128 stale rows while feedback receipts remain
  strong deletion paths physically purge packet copies before acknowledgement

read/query profile:
  composite service reads use one revision-pinned WAL snapshot
  a read snapshot never upgrades to a write transaction
  cache and feedback writes are coalesced into one short post-snapshot effect
  receipt-only reads skip that effect for an existing receipt with matching
  packet ID, graph version and feedback contents in the pinned snapshot
  associative retrieval bounds its payload scan, unions full-index lexical and
  graph candidates, and reports candidate_scan_truncated when latent recall is
  operating over a bounded hot subset
  filtered atom queries support type, lifecycle, health, deletion, limit, and
  ordering constraints
  SQL count helpers back health and derived-index status without loading the
  full graph
  graph-edge degree maps and ref-scoped edge reads are preferred over repeated
  full-edge scans
```

Derived search metadata is stored in each atom's `index_refs` under a processor
specific key such as `amos.v1.search`. This metadata may include normalized
search text, token lists, deterministic TF-IDF/character-hash vectors, and
graph-version vector-model metadata. The disposable `amos_atom_text_index` table
provides token document-frequency counts and candidate prefiltering. The
disposable `amos_token_latent_vectors` table stores the latest maintenance-built
token -> latent vector projection. All of this is rebuildable from canonical
atom payloads and must not become the canonical source of memory truth.

PostgreSQL remains a proposed backend for deployments that need multiple API
instances, independent writer processes, database-managed role separation,
replication, point-in-time recovery, JSONB/GIN indexing, or stronger operational
tooling. Postgres migration artifacts may be kept as a target contract, but
they are not required to prove v1 correctness.

### 1.3 Deployment topology

V1 strong-writer topology:

```text
one HTTP API service process owns the SQLite database for a shared Amos instance
independent WAL connections serve concurrent reads without a global read lock
database-scoped FIFO admission plus SQLite transactions serialize strong writes
maintenance policy execution is single-flight across all connections for the database
row-level expected_version checks for atoms and edges
unique constraints for idempotency keys
event journal as the transactional outbox for later projections
in-process or service-coordinated workers for derived indexes and packet cache refresh
```

Multiple API instances, direct multi-process writers, read replicas, cluster
consensus, multi-primary writes, and cross-region active-active replication are
post-v1 concerns. Route all clients of a shared file through the owner.

The HTTP adapter admits up to 64 connections, with a separate pool of four
normal request services. Two heavy slots bound expensive reads before they
borrow from this pool. A fifth service is reserved for supported observation
reads. Readiness, diagnostics and policy execution use separate connections.
Interactive admission allows a burst of four before a waiting standard
request. Duplicate packet requests can wait on an in-flight retrieval before
taking a slot. Request priority does not change SQLite writer ordering.

Default deadlines, exact-read limits and retry behavior are listed in the
[developer guide](developer-guide.md#request-budgets-and-exact-reads).

### 1.4 Initial ontology governance

V1 ships with a small relation and entity-type dictionary.

Seed entity types:

```text
user
agent
service
project
workspace
tool
file
document
concept
policy
procedure
task
environment
capability
limitation
runtime_state
self_assessment
agentic_trace
action_outcome
self_narrative
organization
```

Seed relation IDs:

```text
rel:prefers
rel:avoids
rel:requires
rel:forbids
rel:working_on
rel:owns
rel:uses
rel:depends_on
rel:supports
rel:contradicts
rel:supersedes
rel:derived_from
rel:applies_to
rel:caused_by
rel:similar_to
rel:part_of
rel:has_capability
rel:has_limitation
rel:currently_available
rel:currently_denied
rel:made_commitment
rel:satisfied_commitment
rel:miscalibrated_on
rel:decided
rel:acted_on
rel:produced_outcome
rel:corrected_by
rel:constrained_by
rel:attributed_to
rel:shared_responsibility_for
```

Dictionary update policy:

```text
system-defined relation:
  added only through schema/dictionary migration

tenant-defined relation:
  allowed only for tenant admins

agent-defined relation:
  not allowed in v1; agents may propose relation candidates for review

deprecated relation:
  remains resolvable while retained records reference it
```

### 1.5 Default retrieval weights

V1 activation score starts with transparent hand-tuned weights. Implementations should normalize each score component to `0.0..1.0`, multiply by the configured weight, subtract penalties, then clamp the final score to `0.0..1.0`.

```text
direct_cue_match: 0.22
semantic_similarity: 0.14
edge_activation: 0.12
recency: 0.08
confidence: 0.12
utility: 0.12
salience: 0.08
goal_relevance: 0.08
procedural_applicability: 0.04
attention_focus: 0.14
attention_type_boost: 0.08
attention_counterevidence: 0.08
attention_novelty: 0.05

contradiction_penalty: -0.30
staleness_penalty: -0.18
attention_suppression_penalty: -0.20
access_penalty: suppress
redundancy_penalty: -0.15
confounding_penalty: suppress unless explicitly requested
```

Agentic recall ranking profile additions:

```text
agency_match: 0.16
attribution_confidence: 0.12
correction_learning_relevance: 0.10

over_attribution_penalty: -0.25
omitted_counterevidence_penalty: -0.25
ignored_failure_penalty: -0.20
```

When the `agentic_recall` profile is active, positive weights must be renormalized so agency-related cues do not crowd out scope, evidence, contradiction, and current-runtime constraints.

Calibration loop:

```text
1. Start with default weights.
2. Log score_components and retrieval outcomes.
3. Review failures where correction_after_use_count increases.
4. Tune weights by offline replay fixtures before changing production defaults.
5. Version ranking profiles as ranker_profile_id.
```

### 1.6 Default packet budgets

V1 default packet budgets:

```text
reasoner:
  max_items: 24
  token_budget: 6000
  include_conflicts: true
  include_provenance: compact

planner:
  max_items: 20
  token_budget: 4500
  include goals, commitments, constraints, procedures

executor:
  max_items: 16
  token_budget: 3500
  include procedures, permissions, tool constraints, recovery notes

critic:
  max_items: 32
  token_budget: 8000
  include evidence refs, conflicts, retrieval telemetry, health flags

steward:
  max_items: 64
  token_budget: 12000
  include maintenance history, health candidates, graph neighborhoods

self_awareness:
  max_items: 100
  token_budget: 24000
  include self-model, current runtime state, capabilities, limitations,
  open commitments, uncertainties, recent errors, and evidence refs
  required role self-awareness fields are structural and are not dropped
  by generic packet budget ordering

shared_coordination:
  max_items: 48
  token_budget: 9000
  include shared goals, commitments, constraints, common assumptions,
  conflicts, audience, ownership, and per-agent overlay refs

agentic_recall:
  max_items: 40
  token_budget: 7000
  include agentic traces, action outcomes, corrections, limitations,
  external constraints, attribution counterevidence, and optional SelfNarrative refs
```

Packets must enforce both item and token/byte budgets. If budget limits suppress relevant material, the packet must include `budget_exhausted` in `omissions`.

### 1.7 Retention control defaults

The authority and retention windows below describe the design policy. In
v1-local, `retention_class` is stored as metadata. Decay and cleanup use atom
decay and proposal policies, lifecycle and health states, and service settings.
[V1 automatic memory policy](#111-v1-automatic-memory-policy)

The design assigns control by retention class.

```text
ephemeral:
  system-controlled

session:
  system-controlled with user-visible deletion

recent:
  system-controlled with admin-configurable TTL

project:
  admin-configurable

durable:
  user-configurable or admin-configurable, depending on owner scope

compliance:
  compliance-controlled; cannot be shortened by agents

user_pinned:
  user-controlled unless compliance/legal policy forbids retention
```

The design targets these retention windows.

```text
ephemeral:
  minutes to 24 hours

session:
  until session close plus configured grace period

recent:
  30 to 90 days

project:
  life of project plus configured archive period

durable:
  indefinite until corrected, deleted, or superseded

compliance:
  deployment policy

user_pinned:
  indefinite until user unpins or deletes
```

### 1.8 Backup and deletion default

**Partial.** V1-local implements logical deletion, tombstones, edge
suppression, hot-index cleanup, packet-cache invalidation and policy-driven
physical removal of eligible rows. AMOS owns the replay snapshots in SQLite.
External evidence objects, independent backups, key management and their
retention policies remain deployment responsibilities.

Deployments integrating those external stores must provide this policy:

```text
hot database:
  logical delete and tombstone immediately through the strong write path

evidence archive:
  encrypt evidence objects by tenant/workspace key where feasible

snapshots:
  store deleted-sensitive payloads encrypted or rebuild snapshots after deletion

offline backups:
  configure and disclose a maximum residual retention window

crypto-shredding:
  delete tenant/workspace/object key to make encrypted evidence unrecoverable
```

The v1-local response currently discloses a default 30-day offline-backup
residual window; that is a policy declaration, not backup-system enforcement.
An integrating deployment must prevent restored backups from reintroducing
deleted memories without replaying deletion events.

### 1.9 Journal rollup format

**Implemented.** All new compactions use `amos-chunks-v2`, independent of
the HTTP API version and worker settings. The reader also accepts retained
`zlib-json-v1` payloads. The offline [upgrade command](operations.md#upgrade-an-existing-journal)
converts retained segments and snapshots atomically. Pruned bodies remain
absent. Older v1-only readers cannot read v2 data.

The [store](../src/amos/store.py) verifies a live prefix before publishing
the compressed event segment and corresponding replay state. The
[codec](../src/amos/journal_chunks.py) stages chunks by digest. Publication
rechecks the prefix, pins the manifests' chunks, retires covered live events
and replaces old full bodies with compact receipts in one transaction.
Readers replay from the latest snapshot through the remaining live events.

With ordinary defaults, the segment minimum is 128 events beyond a retained
tail of 128. The pressure minimum is 64. Selection targets at most 512 events
and 67,108,864 bytes per segment. A single large event may occupy a segment
on its own, subject to codec limits. Automatic policy retains at least two
snapshots once available. The store keeps at least one intervening full
segment per adjacent retained snapshot pair.

The continuous journal worker can extend eligible snapshots and, with
`--partition-journal`, seal groups of changes. Full reconstruction remains
available for edits that cannot extend a snapshot. See [journal storage](architecture.md#journal-storage)
and [corruption and recovery tests](../tests/test_scale_recovery.py).

Before decoding retained snapshots or segment bodies, compaction computes
`eligible_event_count = max(0, live_event_count - retain_tail_events)` within the
same read snapshot used to plan the segment. If this is below the effective
`min_events` threshold, it returns `status: skipped` with
`reason: journal_segment_below_minimum` and `compacted_event_count: 0`.
The result also reports `eligible_event_count`, `live_event_count`, `min_events`,
and `retain_tail_events`. The threshold is clamped to at least one and at most
`max_events`; policy supplies the normal or pressure-specific segment minimum.
This skipped path does not decode retained journal state.

```text
CompactedJournalSegment
  segment_id
  schema_version
  start_graph_version
  end_graph_version
  first_event_id
  last_event_id
  first_previous_event_hash
  last_event_hash
  event_count
  codec
  events_digest
  payload_retained
  payload_pruned_at
  created_at

CanonicalJournalSnapshot
  through_graph_version
  through_event_id
  through_event_hash
  codec
  state_digest
  compressed replay state

CompactEventReceipt
  immutable event identity and graph version
  original payload digest and event checksum links
  bounded memory-transaction refs when applicable
  compact receipt digest
```

Digest-only segments prove range and checksum-chain boundaries but do not claim
that a shredded payload can still be recomputed. Diagnostics report that
verification scope explicitly. Compact receipts are audit accelerators and
exact-reference records, not replacements for deletion policy or an external
cold archive; they do not retain discarded canonical payload bodies.

### 1.10 V1 evaluation suite

Implementation must include deterministic fixtures for:

```text
schema validation:
  reject payloads that duplicate envelope fields

journal projection:
  replay atom commit, update, merge, archive, tombstone, delete

idempotency:
  same key and same payload returns same result; same key and different payload fails

CAS conflict:
  stale expected_version produces conflict result

scope isolation:
  project A cannot retrieve project B memory without explicit policy

evidence visibility:
  atom can be visible while evidence detail is denied

retrieval ranking:
  scoped preference beats generic preference

contradiction rendering:
  contradicted memories appear only with conflict context

self-awareness retrieval:
  stale capability is suppressed when runtime state says unavailable

agentic recall attribution:
  an agent retrieves its own traces and outcomes, while another agent's actions
  appear only as other_agent or shared_system responsibility

agentic recall balance:
  successes, failures, blocked actions, corrections, limitations, and external
  constraints are represented when relevant to the self-claim

self-narrative drift:
  generated SelfNarrative expires or rebuilds after contrary AgenticTrace,
  ActionOutcomeRecord, or SelfAssessmentRecord evidence

shared-view convergence:
  reasoner, planner, and executor receive the same common goal and constraint refs
  at the same graph_version, with different role overlays

shared-view access filtering:
  an agent without evidence permission sees an omission reason while another
  authorized agent sees the evidence ref in its overlay

self-report calibration:
  claimed capability without successful verification increases overconfident_claim_rate

commitment tracking:
  open commitment appears in self-awareness packet until fulfilled, cancelled, or superseded

deletion:
  deleted atom is absent from packets, indexes, caches, and replayed graph

tombstone prevention:
  deleted memory is not recreated from old evidence when recreation_policy forbids it

capacity degradation:
  orange/red pressure reduces recall and marks packet degradation

SMP authority:
  high-risk SMP recommendation requires review before mutation

automatic memory policy:
  background worker ticks and explicit operator runs perform deterministic
  maintenance, create provenance-linked distilled atoms, refresh derived
  indexes, remove expired cold atoms, compact SQLite storage when idle,
  invalidate packet cache, persist policy state, and journal memory_policy_run
  events without an LLM
```

### 1.11 V1 automatic memory policy

The HTTP server starts one scheduled policy worker. Its default timer checks
every 60 seconds. Due decisions use the stored schedule, pressure and cleanup
rules. The optional [continuous workers](operations.md#choose-a-server-profile)
can advance the model, journal and idempotency records between scheduled
passes. Worker flags are process settings outside the persisted policy.

With `maintenance.enabled` and `maintenance.rebuild_indexes` enabled, a due
index phase refreshes configured derived indexes. Atom mutations already update
`amos_atom_text_index` in the same transaction. Routine policy runs reuse those
rows while applying configured hot-index pruning and LSA/metadata refresh.
Full text-index reconstruction occurs when `semantic_lexical_vectors` metadata
is absent, for a forced policy pass (`force: true` / CLI `--force`), or through
an explicit `IndexMaintainer.rebuild()` call. Reconstruction uses bounded
`maintenance.index_write_batch_size` batches and re-reads atoms under the writer.

When stale pruning is disabled by either
`storage_cleanup.remove_stale_from_hot_index: false` or
`storage_cleanup.enabled: false`, routine index maintenance restores only stale
atoms with no text-index rows, including rows removed by earlier storage-only
cleanup. Deleted atoms and archived, superseded, or deleted lifecycle states
remain excluded. The phase's `rebuilt_atom_count` and `write_batch_count` count
text reconstruction or repair work, so both can be zero while derived-index
metadata and configured LSA vectors still refresh.

A fresh store uses these effective defaults.

```yaml
enabled: true

schedule:
  every_graph_versions: 25
  every_seconds: 300
  run_on_pressure: true
  pressure_min_interval_seconds: 300
  pressure_catchup_interval_seconds: 60

maintenance:
  enabled: true
  repair_reference_contracts: true
  max_reference_contract_repairs: 2048
  run_smp: true
  max_smp_atoms: 128
  run_steward: true
  max_steward_atoms: 128
  max_steward_edge_mutations: 128
  rebuild_indexes: true
  rebuild_lsa: true
  lsa_dimensions: 32
  lsa_max_terms: 300
  index_write_batch_size: 64
  invalidate_packet_cache: true

distillation:
  enabled: true
  min_source_atoms: 6
  max_source_atoms: 10
  candidate_types:
    - action_outcome
    - agentic_trace
    - belief
    - episode
    - preference
  distillation_type: automatic_policy
  archive_sources: false
  approved_by: null

maintenance_distiller:
  enabled: true
  auto_commit_low_risk: true
  processor_ids: []
  domain: generic
  max_atoms: 128
  max_events: 64
  max_retrieval_outcomes: 64
  reviewer:
    enabled: false
    authority: draft_only

decay:
  enabled: true
  write_batch_size: 32
  max_atoms: 256
  max_active_atoms: 256
  max_proposed_atoms: 256
  require_atom_policy: true
  pressure_archive_policyless: true
  pressure_archive_proposed: true
  proposal_pressure_min_age_seconds: 3600
  archive_proposed_after_seconds: null
  pressure_max_archives_per_run: 256
  pressure_low_water_ratio: 0.8
  pressure_protected_types:
    - adjudication
    - commitment
    - covenant
    - policy
    - primal_guidance
    - self_model
  capacity_assessment_targets:
    - 256
    - 512
    - 768
  capacity_headroom_ratio: 0.2
  archive_superseded: true
  archive_superseded_after_seconds: 0
  mark_stale_after_seconds: null
  archive_after_seconds: null
  low_utility_threshold: null

storage_cleanup:
  enabled: true
  trigger: idle_or_pressure
  run_on_pressure: true
  pressure_modes: [orange, red]
  pressure_min_interval_seconds: 300
  pressure_catchup_interval_seconds: 60
  idle_after_seconds: 300
  min_interval_seconds: 900
  max_deletions_per_tick: 256
  protect_hot_references: true
  remove_archived_from_hot_index: true
  remove_superseded_from_hot_index: true
  remove_stale_from_hot_index: true
  delete_archived_after_seconds: 604800
  delete_stale_after_seconds: 1209600
  delete_superseded_after_seconds: 604800
  purge_deleted_after_seconds: 3600
  pressure_delete_archived_after_seconds: 86400
  pressure_delete_stale_after_seconds: 604800
  pressure_delete_superseded_after_seconds: 86400
  pressure_purge_deleted_after_seconds: 0
  pressure_profiles:
    orange:
      delete_archived_after_seconds: 86400
      delete_stale_after_seconds: 604800
      delete_superseded_after_seconds: 86400
      purge_deleted_after_seconds: 0
      max_deletions_per_tick: 256
    red:
      delete_archived_after_seconds: 86400
      delete_stale_after_seconds: 604800
      delete_superseded_after_seconds: 86400
      purge_deleted_after_seconds: 0
      max_deletions_per_tick: 256
  protected_types:
    - adjudication
    - commitment
    - covenant
    - policy
    - primal_guidance
    - self_model
  compact_idempotency_after_seconds: 3600
  pressure_compact_idempotency_after_seconds: 300
  max_idempotency_compactions_per_tick: 512
  write_batch_size: 32
  max_index_prune_atoms_per_tick: 512
  journal_compaction:
    enabled: true
    max_events_per_segment: 512
    min_events_per_segment: 128
    pressure_min_events_per_segment: 64
    max_segment_bytes: 67108864
    retain_tail_events: 128
    retain_snapshots: 2
    retain_full_segments: 2
  sqlite_compaction:
    checkpoint_wal: true
    checkpoint_mode: PASSIVE
    pressure_checkpoint_mode: TRUNCATE
    incremental_vacuum: true
    incremental_vacuum_pages: 4096
    vacuum_enabled: false
    vacuum_idle_after_seconds: 1800
    vacuum_min_interval_seconds: 86400
```

Pressure profiles are optional application-owned overrides. Missing values
inherit the legacy `pressure_*` retention fields and the global deletion cap.
Before physical purge, cleanup always preserves current memory heads and
externally leased references. With `protect_hot_references` enabled it also
protects candidates referenced by active, proposed or current-head atoms.
A dependency is an exact candidate ID in another atom's payload or evidence
values, or a live non-supersession edge in either direction. Object keys,
partial matches in prose and payload self-references do not count.
Supersession edges are excluded because a committed
canonical successor and its journal receipt are the deletion authority for the
older projection.

The v1 HTTP service starts a background memory-policy worker. Foreground
service calls do not need to complete maintenance before responding:

```text
GET /v1/ready
  returns status ready and graph_version through a dedicated connection

GET /v1/health/memory
  reports memory health and background worker status
  reports canonical atoms and non-deleted graph edges as atoms and edges
  includes quality diagnostics for active atom pressure, active superseded
  atoms, isolated active atoms, and derived-index graph lag
  does not run a policy tick inline

GET /v1/health/memory-inventory
  reports counts by type and lifecycle, reference integrity, and index lag
  computes exact diagnostics by default
  X-AMOS-Diagnostic-Consistency: stale-while-refresh opts into a cached sample
  or a bounded summary while exact diagnostics refresh in the background

GET /v1/health/capacity
  reports used and allocated bytes, capacity pressure, journal_storage,
  request_admission and concurrency.writer_admission
  includes continuous_maintenance and early_checkpoints only when enabled

GET /v1/verify
  returns journal and replay results at one read revision
  inspect both statuses and the reported verification_scope

POST /v1/events:capture
  X-AMOS-Capture-Receipt: amos.capture-receipt.v1 selects a small reply
  the response format does not alter the identity of a keyed mutation

POST /v1/memory-transactions:commit
  atomically applies typed changes and compare-and-swap head transitions
  receipt_source_type requests a nested receipt and requires idempotency_key
  prior_read binds the processor and prior payload digest for one existing project head
  transaction_capture requires --transaction-captures, prior_read and a receipt
  verify_new_evidence verifies new actor-visible evidence alongside the capture
  provenance_read resolves cited source references within the guarded transaction

POST /v1/memory-transactions:observe
  returns a checksum-checked projection by exact event ID
  complete_visibility=false means some details were withheld

POST /v1/memory-heads:get and POST /v1/memory-series:versions:get
  resolve current or exact historical heads under scope and access checks

POST /v1/cognitive-workspaces:compile and POST /v1/interaction-projections:compile
  compile protected interaction context or project an ordered transcript

POST /v1/packets:retrieve
  returns a packet from the current graph view
  defaults to memory_mode operational_recall, which admits active atoms only
  accepts optional top-level payload_filter fields (AND across fields, OR
  across each field's values) before candidate generation
  accepts optional result_payload_filter fields after graph activation, so
  helper nodes can activate an eligible result without consuming a packet slot
  supports retrieval_mode skill_discovery for per-cue MaxSim ranking,
  adapter-supplied exclusion penalties, and typed skill-graph traversal
  queues a background policy tick when run_policy is true

POST /v1/atoms:get
  resolves one already-known atom_id without lexical, semantic, or associative
  ranking
  preserves scope, access, lifecycle, health, supersession, and evidence
  visibility checks
  queues a background policy tick when run_policy is true

POST /v1/canonical-records:batch-get
  accepts up to 2048 explicit atom IDs and 1024 canonical heads for one
  revision-pinned read snapshot
  returns each visible atom payload once in items_by_id and preserves the same
  scope, access, lifecycle, health, and supersession boundaries as exact reads
  ordinary payload_only reads with heads advertise supports_prior_read
  --transaction-captures also advertises supports_transaction_capture and
  supports_verified_evidence on these reads
  does not invoke associative ranking or schedule memory policy work

POST /v1/evidence:batch-get
  accepts evidence_ids (at most 128), scope, requester, target_processor
  returns one exact-evidence packet per distinct input ID in first-seen
  order from one revision-pinned snapshot
  enforces the ordinary scope/access checks per record; omissions remain explicit
  does not run policy work; feedback retention remains enabled by default
  X-AMOS-Read-Purpose: observation uses one reserved read connection and skips
  feedback retention; observation_only and read_effects_recorded mark this mode
  observation mode also supports canonical-records:batch-get, evidence:get and
  memory-heads:get; it cannot change mutation or associative-recall behavior

POST /v1/maintenance-leases:acquire|renew|release
  lets a foreground recovery phase defer new maintenance starts with an opaque,
  bounded, expiring lease; duplicate owner/reason acquisition replaces the old
  lease and a crashed holder self-releases on expiry
  preserves queued worker requests for execution after the lease is released

POST /v1/reasoning-frames:compile
  accepts need, purpose, depth, task_context, trusted scope and a token/byte budget
  compiles complete relational units rather than a fixed count of ranked atoms
  exposes page descriptors for omitted units and compressed residents with deeper detail

POST /v1/reasoning-pages:load
  accepts an original descriptor and frame revision, optionally revalidating
  a source-bound page across a short evidence-only advance
  returns focused or supporting detail while preserving conclusions,
  constraints, commitments, temporal sequence, conflicts and source references

POST /v1/proposals:ratify
  performs the only proposed-to-active transition
  binds the proposal version, identity-authored adjudication, constitutional
  references, objections, scope and bearer-authenticated self_ratification
  capability in one event

POST /v1/proposals:resolve
  applies authenticated rejected, revised, withdrawn, deferred or contested
  disposition while preserving dissent and review triggers

POST /v1/constitutional-records:replace
  atomically supersedes one constitutional head and activates its proposed
  successor after amendment adjudication and diachronic checks

POST /v1/provenance:analyze
  reports root evidence, independence groups, testimony families, common
  ancestors, ancestry depth and circular support

POST /v1/ratifications:diachronic-status
  evaluates independent reconstruction confirmations and minimum intervals

POST /v1/memory-policy:run
  runs the policy synchronously as an explicit operator/admin action
```

The in-process service API still exposes `run_memory_policy()` and
`retrieve_atom(run_policy=True)` / `retrieve_packet(run_policy=True)` for tests,
CLI use, and embedded deployments
that intentionally want a synchronous tick. The shared-service contract is that
connected agents do not own lifecycle maintenance themselves.

### Constitutional self-ratification

V1-local implements constitutional self-ratification as a generic memory
invariant. AMOS authenticates and records the decision; it does not decide what
the identity ought to believe.

HTTP deployments configure bearer-token principals at server startup. A
principal binds identity, exact service actor, and capabilities. Protected
operations reject those fields when supplied in caller JSON. Creation of an
adjudication requires `self_adjudication`; positive transition requires
`self_ratification`.

```text
consulted source:
  may supply evidence, testimony, arguments or counterarguments
  never supplies ratification authority

proposed atom:
  epistemic_standing.status = candidate
  normative_standing.status = candidate
  operational_authority.status = withheld

adjudication atom:
  names the proposal as subject_ref
  records claim_kind, outcome, reasons for and against, active
  covenant/primal-guidance refs, unresolved objections, dissent, review
  triggers, four-domain standing and reconstruction metadata
  carries deterministic risk_class, exact predecessor_diff and an
  advisory_critic record
  ratifier.mode is exactly self_ratification

standing domains:
  epistemic may be settled but never operative
  normative and operational may be operative but never settled
  constitutional standing separately records inherited or ratified authority
  a normatively operative covenant is not thereby epistemically settled

ratify_proposal:
  requires expected_version and self_ratification capability
  requires authenticated identity_ref == adjudication ratifier.identity_ref
  requires matching proposal/adjudication envelope scope
  atomically activates the proposal, projects governance edges and appends
  proposal_ratified with both records and expected-version context
  any threshold above one confirmation requires a nonzero interval
  materially_distinct_evidence counts only confirmations containing evidence
  not present in an earlier qualifying confirmation
  AMOS recomputes risk_class and predecessor_diff from canonical atoms and
  rejects caller-selected or stale values
  high-impact risk classes enforce their minimum threshold even when a caller
  supplies a weaker one
  constitutional classes require an available advisory-only critic record
```

Generic update, archive, and delete cannot dispose of or activate a proposed
atom; those authority-changing outcomes require `ratify_proposal` or
`resolve_proposal`. They also cannot rewrite epistemic, normative, operational,
or ratification fields. Generic merge, distillation, and automatic maintenance
cannot alter constitutional records or launder proposed/contested sources into
active derived memory. Retention policy may evict a stale proposal for bounded
storage, but that event is not a cognitive rejection. Constitutional
creation and amendment use separate `constitutional_authoring` and
`constitutional_amendment` capabilities; immutable primal guidance remains
immutable even to a privileged service actor. Entrenched records additionally
require `constitutional_entrenched_amendment`; changing a named protected field
requires `constitutional_protected_field_amendment` and every capability listed
in `amendment_requirements.required_capabilities`.
The proposed successor must carry an exact canonical path-level
`predecessor_diff`. It cannot remove or weaken its own amendment requirements,
protected fields, auditability, incident disclosure, or evidence requirements
in the same replacement.

An atom whose `primary_record.immutable` flag is true requires the
transport-authenticated `constitutional_incident_recording` capability at
creation. Generic update, archive, delete, merge, and retrieval-feedback paths
cannot suppress or rewrite that primary record. Explanations, disputes,
appeals, and receipt-backed outcomes remain separate append-only atoms.

`assessment_qualification` memory heads are permitted for typed
`self_assessment` atoms. The atom payload must bind the head `series_id` as
`assessment_series_id` and carry the next integer `revision`. This is continuity
and CAS machinery only; AMOS does not interpret evaluator scores as authority.

`authority_record` memory heads are permitted for immutable application-owned
`procedure` revisions. The atom payload must bind the head `series_id` as
`authority_series_id` and carry the next integer `authority_revision`. AMOS
provides CAS continuity and supersession history; it does not interpret or
grant the application's asserted authority. The first head update may include
an exact `legacy_predecessor_ref` when adopting a pre-head record; that
predecessor is superseded atomically with head creation.

Retrieval and reasoning accept one of three lifecycle modes:

```text
operational_recall:
  active atoms only

deliberation:
  active and proposed atoms
  conflicts included
  counterevidence required

historical_review:
  active, proposed, archived and superseded atoms
```

Reasoning units expose `active_conclusion_refs`,
`candidate_conclusion_refs`, `contested_conclusion_refs`, and
`rejected_or_superseded_refs`. Governance projections preserve ratification,
standing, objections, dissent, covenants and diachronic metadata through frame
compression and demand paging.

### Revision-bound reasoning memory

Reasoning frames and pages are generated views over canonical atoms and edges;
they are not new atom types and are not durable state. A frame revision is the
pair `graph_version` plus `journal_head`. Page descriptors contain the frame ID,
that revision, coherent source/relationship references and a deterministic
descriptor digest. Page loading requires an exact revision match by default.
A revision conflict returns HTTP 409 with `code: "stale_revision"`,
`expected_revision`, `current_revision` and `retryable: false`. Recompile
the frame after this error.

The optional evidence-only path requires `task_context.bind_page_sources`
at compilation, a descriptor with `source_revision_digest` and
`allow_evidence_advance: true` on load. The live tail must connect both
revisions through at most 64 consecutive `evidence_captured` events. Gaps,
intervening mutations or a pruned chain cannot prove this condition. AMOS
rechecks the descriptor and access rules and returns the current page
revision on success. [Executable example](../tests/test_scale_recovery.py)

`scope` is trusted transport input supplied by the runtime, never by model tool
arguments. Both seed discovery and required relational closure apply scope and
access visibility before an endpoint can enter a unit or descriptor. The model
may identify a page ID, need, purpose and depth; the runtime resolves that ID to
the complete descriptor retained from the active frame.

The runtime may supply top-level `task_context.human_id`, `project_id`, and
`project_thread_id` or `conversation_id` as additional trusted semantic scope.
These identifier fields must be non-empty strings; thread aliases must agree,
and they must not conflict with explicit request scope. Untagged records and
records tagged `global` remain eligible. Any atom explicitly tagged in its
envelope scope or payload with a different human, project, or thread is excluded
as a seed and from mandatory/supporting closure. The normalized semantic scope
is digest-bound into each page descriptor and applied again during page load.
Free-form task text and model page requests never create or widen this scope.

The frame budget covers the entire serialized response: structural sections,
resident units, bounded page descriptors, omissions and provenance. The full
trusted request determines the frame ID and a response-visible request digest;
the response does not spend the frame budget echoing the request's free text or
duplicated runtime context. Orientation echoes only bounded semantic/task
fields. Units remain coherent while admission proceeds from complete form, to
essential projection, reference summary, and reference-only form. Every
compressed form retains active, candidate, contested and rejected/superseded
conclusions, governing constraints and
commitments, causal/temporal sequence, conflicts, supersession and source
references before peripheral detail is removed, and keeps a descriptor for the
omitted detail. An omitted unit receives a descriptor only if that descriptor
also fits. `token_estimate` and `budget.used_bytes` describe the complete JSON
response rather than only item bodies. They are computed over compact,
key-sorted JSON encoded as UTF-8 with non-ASCII characters represented by JSON
escapes; integrations must reproduce that explicit budget encoding instead of
assuming their local canonical-JSON Unicode policy.

Candidate discovery and relationship traversal also derive internal work
allowances from the requested byte budget. These are resource-safety bounds,
not caller-visible atom slots and not a second output quota. If candidate or
mandatory/supporting traversal reaches its allowance, the frame sets
`truncated`, records an explicit unknown and trace reason, and digest-binds
visible boundary atom/edge references into the affected page descriptor so the
continuation can be loaded. A larger context budget proportionally raises the
allowance; the API intentionally has no `max_items` control for reasoning
frames. Page compression proceeds from essential projection, to compact
reference summaries, to reference-only form while retaining active-conclusion,
constraint, commitment, conflict, supersession, temporal-sequence, and source
references.

Every compiled reasoning frame also stores a compact feedback packet under its
`frame_id`. The packet contains only the atom refs resident in returned units
and their association traces. A client may therefore submit the existing
retrieval-outcome contract with `packet_id = frame_id`; AMOS accepts feedback
only for refs that were actually resident in that frame.

The packet endpoints remain available for associative recall, and
`/v1/atoms:get` remains the exact-ID path. AMOS does not select an application
memory mode on its own: it enforces the mode explicitly selected by the caller.
The client runtime retains its active working-memory set and enforces total-cycle
budgets. `X-Request-ID` is
echoed on JSON responses for cross-service tracing without logging request
bodies.

Policy scope is interpreted differently for retrieval and service-owned cleanup.
An empty retrieval scope sees only global/unscoped memory. An empty service-owned
decay or storage-cleanup scope means whole-store maintenance, so tenant- or
run-scoped superseded atoms are still archived by the background worker. Passing
an explicit scope narrows the maintenance pass to that scope.

When due, the policy should:

```text
run SMP analysis
run the memory steward for low-risk reversible cleanup
create provenance-linked semantic distillations when enough eligible source
  atoms are available
build a bounded evidence window and run registered maintenance processor packs
read canonical `semantic_facets` and `graph_relations` directly from active
  atoms through the built-in generic processor
do not infer similarity or support merely because two unscoped registry
  procedures share a generic subject and procedure intent
commit only low-risk, policy-allowed proposals such as add_atom distillations
execute deterministic decay rules from atom decay_policy and configured global
  bounds after distillation and processor commits
archive active or lifecycle-superseded atoms named by active replacements in
  that same policy pass when archive_superseded is enabled
defer medium/high-risk proposals, health changes, merges, archives, access
  policy changes, and ambiguous claims to explicit review
never create or amend covenants, primal guidance, identity commitments,
  standing, operational authority, or ratification records
never create active derived output from proposed, contested, or unratified
  source atoms
apply configured hot-index pruning for archived/superseded/stale atoms
physically purge expired archived/superseded/stale/deleted atom and edge
  payload rows through tombstone and retired-identity projection paths
compact old idempotency responses so duplicate-response cache rows do not
  dominate the hot SQLite file
publish journal snapshots, compact full event segments, and shred old bodies
  after bounded exact-reference receipts are durable
checkpoint the SQLite WAL during idle or pressure cleanup; keep full VACUUM
  gated by its configured idle window and interval
refresh rebuildable derived-index metadata
refresh dependency-free lexical and LSA derived vector indexes
invalidate packet cache
persist memory_policy_state
append a memory_policy_run event
```

Canonical graph metadata is producer-normalized, deterministic input rather
than an AMOS inference from prose. `semantic_facets` declare subject, intent,
outcome direction, confidence, provenance, and optional time/metric/control
dimensions. A facet may include `semantic_context_key` to prevent a generic
associator from mixing otherwise similar records from unrelated projects or
domains; activity-role facets do not imply support merely because they are
sequential. `graph_relations` declare ontology relation ids and endpoints,
using `$self` for the owning atom. AMOS validates both structures at ingestion,
ignores them while the owning atom is proposed, and re-evaluates them after
constitutional self-ratification. Structural relations may be
auto-committed; causal and other non-low-risk declarations remain reviewable.
Intrinsic and explicitly declared edges carry the owning atom's evidence and
confidence by default. A relation may supply narrower evidence/confidence
directly; graph replay preserves those values. Steward maintenance refreshes
legacy intrinsic edges by merging newly available provenance and retaining the
stronger confidence instead of leaving structurally current edges evidentially
empty.

Decay execution is deterministic and non-generative. By default, v1-local only
applies time, utility, and expiry rules to active atoms with explicit atom-level
`decay_policy` rules, except for active atoms superseded by active replacements
when `archive_superseded` is enabled. `max_atoms` bounds the complete hot set,
while `max_active_atoms` and `max_proposed_atoms` independently bound the
lifecycle-active and proposed populations. When a bound is reached, pressure
archiving targets the configured `pressure_low_water_ratio` of the bounds
(80% by default). The worker prioritizes eligible proposals, then eligible
policyless active atoms. Proposed atoms need recognized retention metadata and
must meet `proposal_pressure_min_age_seconds`.

The same producer-owned retention object may declare a stable
`deduplication_key` and `archive_after_seconds`. Maintenance archives duplicate
proposals only when that explicit key, atom type, and scope match, retaining the
candidate with stronger evidence and then stable age/id ordering. It archives a
proposal after its explicit retention window; the global
`archive_proposed_after_seconds` is an optional fallback. AMOS does not infer
semantic equivalence from prose and does not delete the producer's separate
audit history. Active pressure cleanup preserves `decay_policy.enabled = false`,
future `retain_until` rules, recognized explicit atom decay rules, and configured
`pressure_protected_types`. Candidates are ordered deterministically: isolated
before connected, unhealthy before healthy, then lower utility, lower salience,
older access/update time, and atom id. `pressure_max_archives_per_run` caps
pressure-driven archives per pass. Pending lifecycle and storage-cleanup work
have separate catch-up intervals, both defaulting to 60 seconds.
Memory health also reports a non-mutating `capacity_assessment` across the
configured candidate targets. It recommends the smallest target that preserves
`capacity_headroom_ratio` for the current hot count and warns when the
configured target no longer has that headroom. Deployments should use this
signal with retrieval-quality and maintenance-latency measurements rather than
raising `max_atoms` solely to suppress pressure warnings.

Capacity diagnostics retain the v1-local hot-set definition: lifecycle-active
atoms plus dormant proposals. `quality.lifecycle_counts` makes that composition
explicit. `quality.hot_atom_*`, `quality.lifecycle_active_atom_*`, and
`quality.proposed_atom_*` expose each count and configured bound; the legacy
`quality.active_atom_count` field remains a hot-total compatibility alias.
Graph isolation is narrower: `isolated_active_atoms` contains only
lifecycle-active canonical atoms, while `isolated_proposed_atoms` reports
proposal isolation separately as expected dormant state and does not raise the
active-graph isolation warning.
`quality.graph_quality` additionally reports active connected components,
atom-type and relation distributions, top-degree concentration, confidence and
edge-derivation histograms, and unresolved reference samples. Proposal age,
explicit deduplication, covered-source counts, and recent per-processor proposal,
commit, deferral, and idempotent-replay totals are exposed separately. These are
diagnostics, not deterministic semantic acceptance rules.
Supported v1-local rules include `expires_at`, `retain_until`,
`mark_stale_after_seconds`, `archive_after_seconds`, and
`low_utility_threshold`; operator policy can relax `require_atom_policy` to
apply global stale/archive/low-utility thresholds.
Applied decay actions are journaled as `decay_policy_applied`, update atom
version/health/lifecycle state, refresh derived token rows, and invalidate packet
cache. Vector preparation occurs on a read snapshot; decay publishes in bounded
write batches (default 32), rechecks the canonical revision, atom version, and
current-head protection in each batch, and skips a stale plan rather than
overwriting a concurrent update. Current-head repair is committed atomically
with its journal event.

Storage cleanup is deterministic and is due after either its idle window or
configured orange/red capacity pressure. Pressure bypasses the idle gate and
uses its own minimum interval. Cleanup applies the configured hot token index
pruning rules for archived, superseded, and stale atoms. Once their retention
window elapses, bounded write batches journal a minimal removal projection and
tombstone, physically delete the atom row, replace incident edge rows with
minimal retired identities, and purge packet copies. Rows that were only
logically deleted are purged after a short grace period. Each batch revalidates
atom version, scope, and current-head protection before publication and yields
writer admission before the next batch.

Idempotency response bodies compact after one hour by default and after five
minutes under pressure. Journal compaction verifies event checksums, publishes
a compressed canonical snapshot, retains a bounded full-event tail, and then
physically discards older segment bodies. Digest-only segment manifests retain
chain boundaries, while compact receipts retain immutable event IDs and bounded
memory-transaction observations. Replay uses the latest snapshot plus live
tail. Verification clearly reports whether older events were checked through
digest-only boundaries rather than claiming their discarded payloads remain.

Capacity pressure uses `used_size_bytes`, also reported as `size_bytes`,
which is the SQLite main file minus `freelist_space_bytes` plus WAL.
`allocated_size_bytes` and `managed_size_bytes` report the full main file
plus WAL. The report lists SHM bytes separately.

Normal cleanup uses a `PASSIVE` checkpoint and pressure cleanup defaults to
`TRUNCATE`. New databases select incremental auto-vacuum before schema
creation, and cleanup reclaims a bounded number of free pages. Existing
databases need one explicitly enabled, idle-gated full `VACUUM` to adopt
incremental auto-vacuum and visibly shrink pre-existing file slack.

In continuous mode routine scheduled maintenance handles lexical repairs.
The model worker builds from frozen inputs and rechecks model identity,
indexed term changes, visibility and admission before publishing. Safe
concurrent growth can yield `published_partial_progress: true` and
`status: stale` together. The model stays labeled with the build revision.
An invalidated candidate leaves the previous generation intact. Steward
clustering and conflict planning use a pinned snapshot and reject stale
canonical publication. [Search freshness](architecture.md#search-freshness)

V1-local policy execution profile:

```text
SMP analysis:
  analyzes active eligible atoms
  bounds pairwise semantic link analysis to likely candidate pairs
  ranks candidates by type compatibility, lexical overlap, current semantic
  vector similarity, recency, and policy limits rather than comparing every atom
  to every other atom

maintenance evidence window:
  uses configured limits for atoms, events, and retrieval outcomes
  lets each processor request a narrower lifecycle/type/profile workset without
  widening caller scope or limits
  applies hierarchical maintenance scope to atoms and evidence, so whole-store
  or tenant passes include evidence retained at narrower run/project scopes
  may add graph neighbors through at most two bounded hops after typed candidates
  prioritizes directly referenced evidence before other visible evidence
  reports candidate, truncation, lifecycle/type, graph-boundary, and unresolved
  evidence coverage per processor
  keeps processor packs side-effect-free

retrieval policy scheduling:
  packet retrieval may enqueue policy work but should not block on SMP,
  stewardship, distillation, index refresh, or cache invalidation in HTTP mode

component scheduling:
  storage pressure may run bounded cleanup and lifecycle work without invoking
  semantic repair, SMP, stewardship, distillation, or a full index rebuild
  cleanup and semantic clocks advance independently, so frequent cleanup cannot
  postpone periodic semantic maintenance
  repeated no-op retention scans back off independently from bounded index,
  idempotency, journal, checkpoint, and incremental-vacuum housekeeping

health reporting:
  reports graph size, event count, edge count, pressure, stale indexes,
  background worker status, and policy due state using bounded reads
```

Automatic distillation is non-LLM. It creates a canonical semantic memory with
source refs, policy metadata, `layer = consolidated_long_term`, and
`retention_class = distilled`. Source archival is disabled by default unless an
explicit approval policy enables it. Candidate selection excludes source atoms
already covered by active derived semantic memory and records assigned to the
`domain_processor` distillation lane. Remaining candidates are partitioned by
an explicit producer cohort when present, otherwise by the conservative
scope/type/profile/kind fallback; one packet never spans those coherence groups.

The memory policy is observable and tunable through the V1 HTTP API and CLI.
Manual `run` operations are operator overrides or worker ticks; they are not
the primary maintenance path.

#### 1.11.1 Processor-pack distiller worker

The V1 distiller worker generalizes SMP beyond the built-in AMOS cleanup
heuristics. A processor pack receives a bounded `EvidenceWindow` and returns
side-effect-free `MaintenanceProposal` records. The AMOS service, not the
processor, applies policy gates and journaled mutations.

Evidence window:

```text
atoms:
  processor-requested visible lifecycle/type/profile workset in scope
edges:
  visible graph neighborhood for selected atoms
evidence:
  visible supporting evidence records
retrieval_outcomes:
  recent packet-use telemetry
events:
  recent event-journal entries
scope:
  request scope
domain:
  generic or domain-specific label
graph_version:
  source graph version
coverage:
  candidate, selected, truncated, edge-boundary, and evidence-resolution counts
```

Maintenance proposal:

```text
proposal_id:
  stable id derived from processor, action, source refs, and payload digest
processor_id:
  registered deterministic processor pack supplied by AMOS or by an installed
  client package
processor_version:
  pack version
action:
  add_atom | mark_health | review_cluster | review_conflict | review_required | ...
risk_level:
  low | medium | high
confidence:
  bounded numeric confidence
reason_code:
  machine-readable reason
source_refs:
  canonical refs that support the proposal
target_refs:
  refs that would be changed, if any
evidence_refs:
  supporting evidence refs
payload:
  proposed mutation or review details
```

Only `risk_level = low` with `action = add_atom` or `action = add_edge` is
auto-committable in V1. A committed atom must be a derived canonical atom with
source refs, proposal id, processor id, and policy metadata. A committed edge
must have two active endpoints, allowed relation semantics, evidence/confidence,
and a derivation record naming the processor and proposal. Other actions are
returned as deferred proposals and journaled in `maintenance_distillation_run`;
they are not silently discarded.

The default registry in the AMOS package includes only generic AMOS
maintenance:

```text
amos.maintenance.generic.v1:
  adapter around the deterministic SMP for health, duplicate, and conflict
  proposals
```

Client packages may register additional processors in-process or load them at
service startup through import paths. Those processors must live in the client
package, implement the generic `MaintenanceProcessor` contract, and return
side-effect-free `MaintenanceProposal` records. This keeps AMOS reusable across
agents: integrations write typed atoms and evidence into shared AMOS; client
processors inspect those canonical records; low-risk derived memories are
committed through the shared service policy; high-risk or ambiguous changes
remain review items.

A processor may optionally implement `window_request(scope=..., domain=...)`
and return a `MaintenanceWindowRequest`. Lifecycle, atom-type, producer-profile,
neighbor, evidence/event/outcome, and size preferences narrow its workset; the
service still enforces the caller's scope and ceilings. Shared helpers expose
explicit producer hints, cohort keys, source coverage, evidence diversity, and
idempotent derived-memory proposal construction without interpreting free prose.

Every newly projected edge carries `derivation`. Intrinsic/canonical structural
edges, explicit producer relations, semantic-facet associations, and
processor-reviewed relations use distinct derivation kinds. Existing databases
receive an explicit `migrated_relation_classification` marker; migration does
not pretend to know an unavailable historical producer.

Processor packs should promote repeated, evidence-backed experiences into
compact reusable memories rather than copying every source event into a prompt
surface. Source atoms and evidence remain auditable; the promoted atom carries
the operational lesson.

V1 local tooling exposes this boundary through the CLI and HTTP service
constructor. Operators pass external processors as `module:attribute` import
paths, list registered processors before running a domain-specific distiller,
and select processors by stable `processor_id`. The AMOS package itself should
not claim to bundle client-domain packs such as training-flight processors
unless those processors live in the package and are registered by default.

### 1.12 Procedural memory execution policy

V1 procedural memory is advisory by default.

```text
advisory procedure:
  can be rendered to reasoner, planner, or executor as guidance

executable procedure:
  requires explicit approval, tool permission binding, precondition schema,
  rollback/recovery plan, and review_status approved

autonomous execution:
  not allowed in v1 for procedures that change external state
```

The executor may use procedures to choose actions only within its existing tool permissions and policy constraints.

### 1.13 LLM reviewer default

V1 LLM reviewer default:

```text
enabled_by_default:
  false

allowed_when_enabled:
  ambiguous atomization
  scope refinement suggestions
  contradiction analysis suggestions
  natural-language explanation drafting

forbidden:
  direct canonical mutation
  deletion approval
  access-policy change
  autonomous preference alteration
```

LLM reviewer output must use the same SMP output envelope: `processor_id`, `processor_version`, `input_refs`, `output_type`, `confidence`, `reason_code`, `evidence_refs`, `recommended_action`, and `risk_level`.

### 1.14 Post-v1 extension points

Post-v1 work may add a production Postgres backend, multi-instance service
deployment, direct worker processes, multi-primary replication, learned ranking,
generated Protobuf or Avro artifacts, executable procedures, and default
LLM-review workflows. Those changes must preserve the v1 journal, replay,
deletion, authorization, and packet contracts unless a versioned migration
explicitly replaces them.

---

## 2. Implementation status and acceptance evidence

The v1-local implementation currently includes these concrete repository artifacts from the contracts above:

```text
schema artifacts:
  MemoryAtom envelope schema
  typed payload schemas
  SourceEvent schema
  EvidenceRecord schema
  AssociationEdge schema
  EventJournalEntry schema
  MemoryPacketRequest and MemoryPacket schemas
  SharedMemoryView schema
  SelfModelAtom, CapabilityAtom, LimitationAtom schemas
  RuntimeStateSnapshot and SelfAssessmentRecord schemas
  AgenticTrace, ActionOutcomeRecord, and SelfNarrative schemas
  AccessPolicy and Scope schemas
  DeletionRequest and MemoryTombstone schemas
  CapacityBudget and CapacityHealthReport schemas
  SMP output schema

storage artifacts:
  SQLite migration for the v1 service-owned store
  optional/future Postgres migration contract
  live event journal and runtime-created v2 segments, snapshots, chunks and pins
  compact event receipts and idempotency records
  current memory heads and series version history
  atoms migration
  edges migration
  evidence metadata migration
  tombstones migration
  packet cache metadata migration
  derived index metadata migration
  rebuildable atom token candidate index
  retrieval outcome telemetry table

service artifacts:
  capture_event endpoint
  atomic memory-transaction endpoint
  access-filtered checksum-verified memory-transaction observation endpoint
  access-filtered memory-head lookup endpoint
  access-filtered journal-projected memory-series version lookup endpoint
  cognitive-workspace compilation endpoint
  ordered interaction-projection endpoint
  journal-derived memory-head rebuild endpoint
  propose_memory_atoms endpoint
  commit_memory_atoms endpoint
  archive_atom and merge_atoms endpoints
  retrieve_memory_packet endpoint
  record_retrieval_outcome endpoint
  retrieval outcome utility/salience feedback loop
  request_maintenance endpoint
  constitutional self-ratification endpoint
  root provenance analysis endpoint
  diachronic ratification-status endpoint
  memory-policy status/configure/run endpoints
  memory-policy decay executor
  maintenance-processor listing endpoint
  maintenance-distiller endpoint
  deletion endpoint
  runtime-state endpoint
  self-assessments endpoint
  self-awareness retrieval endpoint
  agentic-recall retrieval endpoint
  shared-view retrieval and refresh endpoints
  procedure execution-policy endpoint
  capacity configure endpoint
  capacity health endpoint
  memory health endpoint
  deterministic SMP analysis endpoint
  LLM reviewer policy endpoint
  journal/replay verification endpoint
  stdlib HTTP adapter
  CLI commands for init, capture, commit, retrieve, ratify-proposal,
  provenance-analysis, diachronic-status, self-awareness, agentic-recall,
  steward, distill, merge, maintenance, memory policy, maintenance processors,
  capacity, SMP analysis, health, upgrade-journal, verify, and serve

HTTP workers:
  scheduled memory policy by default
  optional continuous model, journal and idempotency workers
  optional passive early checkpoints

in-process operation adapters:
  journal verification adapter
  index maintenance adapter
  packet cache invalidation adapter
  capacity governor adapter
  memory steward adapter
  self-model calibrator
  agentic recall auditor
  SMP adapter
  synchronous memory policy adapter
  distiller maintenance adapter
```

Acceptance status:

| Gate | Status | Verified v1-local boundary |
| --- | --- | --- |
| Schema | Partial | Runtime tests cover envelope separation, required fields, property types and scores. Some optional HTTP request fields lack matching static declarations. |
| Journal | Implemented | Canonical graph mutations append checksummed `EventJournalEntry` records with authorization and expected-version context. |
| Projection | Implemented | Strong mutations append their event and project graph changes in one SQLite transaction. |
| Interaction continuity | Implemented | Per-conversation interaction-stream CAS binds immutable event order; v2 discourse-state entries retain caller-defined class/authority provenance; heads advance independently; both indexes rebuild from the retained journal; v2 interaction projections can include bounded access-filtered typed linked lineage without semantic interpretation. |
| Replay | Implemented | The graph and memory-head indexes rebuild from the latest verified compressed snapshot plus the live tail. Recent segments retain exact events; older bodies become compact receipts and digest-only chain boundaries with an explicit verification scope. |
| Retrieval and attention | Implemented | Packets expose graph version, provenance, omissions, degradation, score components, attention trace, bounded candidate selection, and scoped edge activation. |
| Self-awareness and agentic recall | Implemented | Structural self views, responsibility attribution, counterevidence, and generated self-narrative expiry are tested. |
| Shared memory | Implemented | Common graph-version views and identity-specific overlays/omissions are tested. |
| Authorization | Implemented | Scope, visibility, mutation roles, trust, capabilities, and evidence visibility are independently exercised. |
| Deletion | Partial | Expired atom and edge payload rows are physically removed after durable tombstone/retired-identity publication; hot derived state and packet copies are purged. External evidence archives, encryption keys, and backups remain integration responsibilities. |
| Capacity | Partial | Used SQLite main-file bytes plus WAL drive one pressure mode, cleanup/checkpoint escalation, and packet degradation. Per-tier budgets and external-object-store capacity are planned. |
| SMP and processor packs | Implemented | Deterministic processors produce advisory proposals; only policy-approved low-risk derived atoms and eligible edges auto-commit. |
| Memory policy | Implemented | Background and operator-triggered deterministic maintenance paths are tested without an LLM. |
| Performance | Evidence plus bounded smoke checks | [In-process checks and HTTP trials](v1-verification.md#performance-evidence) cover distinct workloads. Sustained production capacity remains unqualified. |
| Observability | Implemented with declared constants | Readiness, memory inventory, capacity, worker status, index freshness, retrieval outcomes, and deletion residuals are reportable. Projection lag is fixed at zero in the single-process transactional profile. |

[`v1-verification.md`](v1-verification.md) maps implemented and partial gates to
the exact artifacts and tests. Planned portions are not represented as passing
acceptance gates.

---
