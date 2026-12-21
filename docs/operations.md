# Operating a local AMOS service

Use one service process per database. Route clients through it. Run the
commands below from the repository root with Python 3.10 or later. For an
installed package, `amos` replaces `PYTHONPATH=src python3 -m amos.cli`.

## Upgrading from v0.9.1

The v0.10.0 release keeps the `/v1` routes. Plan the storage and client
changes before opening an existing database.

1. **Preserve a rollback point.** Stop the old writer and test a backup.
   Follow [the journal procedure](#upgrade-an-existing-journal) on a copy
   first. Even the default scheduled policy can create v2 archives. An
   older binary needs the pre-upgrade backup once that happens.
2. **Check host rules.** If your application relied on domain-specific
   search, skill or archival behavior, configure its [startup processor](#keep-host-rules-consistent)
   on the test copy and on the final service. Confirm expected recall and
   retention decisions. A generic deployment needs no processor.
3. **Refresh reasoning frames.** Discard cached descriptors at the upgrade
   boundary and compile a fresh frame. [Scoped seeds and source binding](developer-guide.md#4a-compile-and-page-coherent-reasoning-memory)
   can change which items fit a given budget. Check `unknowns` and use
   the new descriptors for subsequent page loads.
4. **Check the client before enabling optional writes.** Ordinary keyed
   transactions still work. Negotiate [prior reads and transaction captures](developer-guide.md#atomic-writes-and-retries)
   on the serving instance. Continuous workers and bundled captures are
   independent options.

The [upgrade rehearsal](v1-verification.md#upgrade-and-recall-checks) covers
a retained legacy journal, a live tail and a retry after conversion.

## Choose a server profile

For a new instance, choose a dedicated writable directory. The server creates
a missing database. Check the path first when restarting an existing store.

```sh
export PYTHONPATH=src
db="$HOME/.local/share/amos/example.sqlite3"
python3 -m amos.cli --db "$db" serve --host 127.0.0.1 --port 8765
```

The default HTTP server starts a scheduled policy worker. It checks for due
work on a timer and accepts requests from reads. The default schedule uses
25 graph versions or 300 seconds, with separate pressure and cleanup rules.
A timer tick can find no work due. The [effective policy](v1-local-contract.md#111-v1-automatic-memory-policy)
can differ on an existing database.

For ongoing writes, the following profile adds independent workers, paces
model rebuilds and enables incremental journal partitions. It also enables
bundled project captures for compatible clients. Stop the previous process
before using this alternative on the same file.

```sh
python3 -m amos.cli --db "$db" serve --host 127.0.0.1 --port 8765 \
  --bounded-maintenance --pace-model --partition-journal --transaction-captures
```

All switches below are **off by default** and apply to the server process.
A launcher can choose different defaults. Keep the selected flags in its
configuration. The continuous and early checkpoint workers require a file.
Clients negotiate [bundled captures](developer-guide.md#atomic-writes-and-retries)
separately from worker settings. Each client owns its
[project layout](architecture.md#compact-projects-are-a-client-format).

| `serve` option | Effect |
| --- | --- |
| `--continuous-maintenance` | Adds separate model, journal and idempotency workers alongside scheduled policy. |
| `--bounded-maintenance` | Enables continuous workers, limits repeated policy scans for supported work, groups model inputs and reuses proofs of previously verified chunks. |
| `--pace-model` | Enables continuous workers and coalesces builds according to measured build time. Policy, visibility or model changes can bypass the delay. |
| `--partition-journal` | Enables continuous workers and seals groups of v2 snapshot changes. All new compactions already use v2. |
| `--warm-recent` | Enables continuous workers and prepares recently used vectors when idle. |
| `--native-lsa` | Enables continuous workers and the experimental native solver. Startup requires CPython 3.12 and the optional `amos._lsa_product` extension. |
| `--transaction-captures` | Allows a guarded project transaction to include a keyed evidence capture. This is independent of maintenance. Clients must [negotiate the capability](developer-guide.md#atomic-writes-and-retries). |
| `--checkpoint-every N` or `--checkpoint-changes N` | Optionally attempt early passive WAL checkpoints after writer admissions or changed rows. Select at most one positive trigger. SQLite automatic checkpoints remain enabled. |

With `--partition-journal`, only the journal worker connection uses a
4,096-page automatic WAL checkpoint threshold. The worker requests a passive
checkpoint after publication even when both early checkpoint options are off.
Large transactions can still trigger an automatic checkpoint during commit.
Foreground connections keep their normal threshold and synchronous mode.

Incremental journal publication applies `edge_committed` projections in order.
A `maintenance_distillation_run` records the outcome of those commits without
applying them again. The partitioned worker removes retired edges from every
older projection but remembers their IDs, so a duplicate insert cannot bring
them back. Legacy feedback that needs the prior edge still requires full replay.

To go back to scheduled policy alone, drain work and restart without any
switch that enables continuous workers. Leave transaction captures enabled
while clients depend on them. Changing worker flags does not convert the
journal, change retention or expand compact project records.

## Keep host rules consistent

Plain AMOS needs no external processor. For a database with custom search or
retention rules, load the [adapter](developer-guide.md#host-memory-adapters)
on startup. Make its package importable and pass the processor path before
the subcommand, including on offline commands that rebuild indexes or apply
policy. For example, a host can set `PROCESSOR` to `package.module:Processor`.

```sh
python3 -m amos.cli --db "$db" --maintenance-processor "$PROCESSOR" \
  serve --host 127.0.0.1 --port 8765 --bounded-maintenance
```

When upgrading a database that used built-in domain rules, install the matching
host processor before opening it with this version. Check
`GET /v1/maintenance-processors` and verify known searches and lifecycle
decisions on a copy. The server does not infer a host from stored records.
Opening without the processor selects generic rules and can change future
index entries and archival decisions. Keep the same configuration on restore.

## Monitor the service

Run these requests from another terminal. Use readiness for frequent probes.
Reserve verification and exact inventory scans for diagnostics.

```sh
base=http://127.0.0.1:8765/v1
curl -fsS "$base/ready"
curl -fsS "$base/health/capacity"
curl -fsS "$base/health/memory"
curl -fsS "$base/memory-policy"
```

| Question | Where to look |
| --- | --- |
| Can the service read the store? | `ready` reports `status` and `graph_version`. This check can pass while a model is catching up. |
| Where are callers waiting? | In capacity, compare `request_admission.service_pool`, `heavy`, `observation_reads` and `concurrency.writer_admission.waiting_by_lane`. Inspect `lane_timing` for cumulative waits and holds in nanoseconds. |
| Is the model current? | In memory health, compare `vector_model.pending_term_changes`, `published_graph_version` and `latent_tokens` over time. A store with no published model can report null fields. Unrelated events can advance the graph without changing indexed terms. |
| Is the journal moving? | In capacity, compare `journal_storage.live_event_count` with `through_graph_version` and the policy's retention and segment minimum. Watch progress across several samples. |
| Is work blocked? | In memory policy, check `background_policy_worker`, `maintenance_leases` and effective settings. A recovery lease can defer work. The default lease lasts 180 seconds and the maximum is 900 seconds. |
| Is the store under pressure? | Capacity reports `pressure_mode`, `used_size_bytes`, `allocated_size_bytes`, `freelist_space_bytes` and `wal_size_bytes`. Check lifecycle and proposal budgets separately before interpreting an archive decision. |

`concurrency.writer_admission.lane_timing.read_effect.count` counts writer
admissions. Several new receipts from a batch can share one admission.
[Repeated exact reads](architecture.md#how-a-read-becomes-context) can
reuse receipts without increasing the count. Measure read volume at the
client or HTTP layer.

When enabled, `GET /v1/health/capacity` includes `continuous_maintenance`.
Counters restart with the process. Compare `errors` and `last_error` with
`deferred`, `stale` and `running`. The value of `completed` depends on the worker.

| Worker | Unit completed | Why it can stay idle |
| --- | --- | --- |
| `model` | Model publications, including safe partial progress | No indexed terms changed, a paced build is waiting, or maintenance or index rebuilds are disabled. |
| `journal` | Events compacted | With default settings the worker keeps 128 live events and needs at least 128 more. It can briefly coalesce a burst. |
| `idempotency` | Stored responses compacted | Normal eligibility starts at one hour. Each worker pass takes at most the smaller of the configured batch and compaction limits. |

Continuous workers respect the enabled policy and recovery leases. Both
storage workers require cleanup enabled and a trigger other than `idle`.
Journal compaction has its own enable switch. Routine online policy still
handles lifecycle work and text repair. Forced or pressure-triggered cleanup
can perform storage work itself. Avoid forcing policy just to see counters
move. Inspect [publication behavior](architecture.md#search-freshness) when
`stale` and `completed` increase together.

## Upgrade an existing journal

Use this procedure for retained `zlib-json-v1` snapshots and segments.
The service reads legacy archives, but new compactions always produce
`amos-chunks-v2`. Starting a new writer can therefore change compatibility
even before an explicit conversion. A v1-only binary cannot read v2 archives.

1. Stop new submissions, let claimed work and active writes finish, then
   stop the process that owns AMOS. For an embedded deployment, stop its
   launcher and prevent automatic restart during the upgrade.
2. Preserve a consistent, independent SQLite backup including any committed
   WAL data. Test the restore in isolation. Keep external evidence separately.
   Allow room for new chunks and the WAL. A database file copied alone while
   writers are active can omit committed data.
3. Set `db` to the existing file in a fresh shell. Use the new checkout.
   Rehearse the commands on the independent copy first. If the deployment
   uses a processor, include `--maintenance-processor "$PROCESSOR"` before
   each subcommand.

```sh
export PYTHONPATH=src
db="/path/to/existing/amos.sqlite3"
test -s "$db" && python3 -m amos.cli --db "$db" verify
```

4. Confirm that `journal.status` and `replay.status` are both `ok` at the
   same graph version. Save `journal.journal_head` and `journal.graph_version`
   for comparison. Then convert the retained archives and verify again.

```sh
python3 -m amos.cli --db "$db" upgrade-journal &&
  python3 -m amos.cli --db "$db" verify
```

5. Compare the pre- and post-upgrade graph version and journal head. The
   conversion reports `codec`, `segments`, `snapshots` and `graph_version`.
   It checks decoded contents and commits all replacements together with
   `synchronous=FULL`. Rerunning it skips converted payloads. IDs, receipts,
   pruned ranges and the live tail stay intact.
6. Restart with compatible readers. Check readiness, policy and capacity,
   then read known records and history before resuming ordinary work.

## Verify and recover

Offline `verify` and online `GET /v1/verify` check the chain and replay
within one read snapshot. **Inspect both JSON statuses.** The CLI can exit
successfully after reporting a failed check. Require `journal.status` and
`replay.status` to equal `ok` at the same `graph_version`.

- `fully_verified_event_count` covers available event payloads.
  `digest_only_event_count` and `compact_receipt_count` describe older
  history. A valid checksum boundary cannot reveal a discarded body.
- Replay compares reconstructed atoms, edges, tombstones, current heads
  and head history with stored projections. The latest snapshot and live
  tail make this possible after old bodies have been removed.
- If verification fails, keep writers stopped and preserve the database
  and WAL. Investigate a copy. The [recovery tests](../tests/test_scale_recovery.py)
  show how the store can reconstruct a damaged latest snapshot using
  an intact predecessor and intervening segment. The store checks the
  expected digest before restoration. Use this release or a compatible newer
  build for repair. Older v2 readers can read an intact manifest but may
  be unable to reproduce its edge-ID chunk boundaries if the manifest is
  damaged. The repair path accepts both fixed and content-dependent boundaries
  and runs separately from `upgrade-journal`. No automatic downgrade is provided.

An independent restore returns to the backup's point in time. Reconcile
later writes and deletions before resuming. Payload-level audits beyond
local retention require an external archive managed by the deployment.
