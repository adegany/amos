# Where AMOS needs a design change

14 December 2026 · Performance review on `codex/amos-10x`

> **Historical review.** The project write path has since changed. See [how a save works today](architecture.md#follow-a-project-save).

**Keep the current store for the next experiments. Change what a project save has to process.** The most expensive case we reproduced occurs with a single client and almost no lock contention. A project revision carries its operation history through loading, copying, hashing, serialization, search indexing, journal projection and storage. Independent of that, all writers share one ordered database commit path. The first problem inflates the cost of each request. The second lets one long transaction delay unrelated work.

The [operation-history implementation and measurements](amos-project-operations.md) follow up on the first recommendation. They cover ordinary saves, new operation results, completed work, and the remaining performance limits.

## Growing one project

The usual mix opens more projects as it runs. Its save workload exercises eight existing series across saves and advances, but each save keeps a small project state. To distinguish growth of a single project from growth in the number of projects, the [client size probe](../benchmarks/README.md#project-workloads) added completed operation records using the client's record writer. The saved result points to the same definition. Each subsequent review leaves that history unchanged.

Each load and save used the host adapter and AMOS on loopback, one caller, a new 80-seed fixture, a prebuilt model, four warmups and 60 timed iterations. The project had no active configuration or new learning. This isolates history overhead. Reads retained feedback. Each iteration made two HTTP exchanges and two AMOS SQLite commits and produced three journal events. All 480 timed saves verified on reopen. Both [ascending](../benchmarks/results/journal-partitions/project-size.json) and [descending](../benchmarks/results/journal-partitions/project-size-reverse.json) runs passed journal and replay checks.

| Unchanged operations | State bytes | HTTP request + response bytes per save | Event payload bytes per save¹ | Save p50 ms, two runs | Save p95 ms, two runs |
|---:|---:|---:|---:|---:|---:|
| 0 | 335 | 6,551 | 9,196 | 5.01 / 5.01 | 6.57 / 6.22 |
| 32 | 6,798 | 19,668 | 25,013 | 9.08 / 9.30 | 10.59 / 11.05 |
| 256 | 52,046 | 111,508 | 135,669 | 29.14 / 30.12 | 32.20 / 36.68 |
| 1,024 | 207,182 | 426,388 | 515,061 | 151.70 / 150.03 | 167.60 / 166.95 |

¹ The byte columns use the ascending run. Event payloads are the logical JSON bytes in live events, before compression. The measurements exclude HTTP headers, SQLite page overhead and subsequent journal compaction.

At 1,024 operations, p95 writer wait was 0.023–0.025 ms and measured AMOS commit time was 1.58–1.62 ms. Even the initial load cost 13.82–22.23 ms at p95. The project head grew although the measured update was small. The client stores operation results under `project_state.operations` and hashes the entire successor when deriving the project key. AMOS [prepares the new atom](../src/amos/continuity_service.py) and [indexes nested payload values](../src/amos/index_service.py). Its [vector encoder](../src/amos/smp.py) counts and hashes character sequences, including those in operation digests. The lexical token filter alone does not remove them from the vector input.

An [offline index comparison](../benchmarks/results/journal-partitions/project-index.json) used the same reopened atom with and without its operation map in the search input. At 1,024 operations the search text shrank from 92,826 to 666 bytes. Median index construction fell from 99.11 to 0.68 ms. Encoding the full text alone took 93.51 ms. These are separate measurements and cannot be subtracted directly from end-to-end percentiles. The lexical token set matched, but the vectors differed at every nonempty size. Excluding metadata needs explicit retrieval and ranking tests. No stored vector or production search behavior changed.

## What the write path tells us

In the second pass through the [30 calls/s comparison](../benchmarks/results/journal-partitions/traces.json), enabling partitioning, change-triggered checkpoints and bundled saves reduced save p95 from 13.59 to 10.97 ms. The p95 time inside AMOS commits fell from 4.55 to 0.80 ms. Waiting for the writer took 0.034 ms in the combined case. Work inside the writer before commit still took 3.41 ms, already around the entire provisional save budget of 3.24 ms. Stages can overlap and their individual p95s are not additive.

The [single-caller probe](../benchmarks/results/journal-partitions/warm.json) also exposes a floor for small captures. A compact 16-byte value took 0.36 ms at p95 through the direct service API and 0.98 ms through the HTTP client with early checkpoints. Both exceed the provisional 0.18–0.19 ms budgets for puts and captures. Removing HTTP alone would leave substantial work in AMOS. The comparison includes differences in dispatch and client handling and cannot assign all the difference to sockets.

At high load the [FIFO coordinator](../src/amos/store.py) serializes foreground, read-feedback and maintenance work for one database. Journal appends read the last event hash and increment a shared graph version. At 100 calls/s a 50 ms pause spans about five arrivals, already more than the four-client queue allowance if none finish. The earliest partition-only stress run spent about 23.5% of elapsed time holding the writer in aggregate, with individual foreground and maintenance holds near 300 and 218 ms. The figures include scheduling delays and the driver counts completed requests blocked behind earlier ones. This is evidence of bursts. It does not establish sustained saturation of SQLite. Replacing the database while keeping that global ordering dependency would leave a serialized path.

## Recommended sequence and decision points

1. **Bound the project head.** Keep the current revision, active configuration, status, current work and a reference to an immutable versioned manifest. Move operation results, historical runs and completed work behind keyed lookups. Preserve the exact request ID, argument digest, stored result and revision history. Commit the new references and head in the same guarded transaction. Support both formats, lazy conversion and reconstruction of any prior revision. Test duplicates, stale heads, concurrent changes, access revocation, lost acknowledgments, local index recovery and rollback. Repeat the same 0–1,024 operation test and include large active run and work maps. A useful initial engineering target is less than 25% growth in ordinary save p95 across that range with roughly constant request and journal sizes.
2. **Define the searchable project representation.** Make a versioned, explicit list of semantic fields. Keep raw evidence, digests and receipts directly retrievable and governed. Compare exact, associative and near-tie results across projects and scopes, including queries that rely on old references. Account for vector rebuild cost and compatibility during migration. A cache or faster native encoder can reduce CPU while the representation is reviewed.
3. **Limit work inside each writer admission.** Track the slowest holds by operation, measure WAL stalls with pinned readers and separate model, policy and journal work. Move deterministic preparation outside admission and recheck all versions and access inside. Give cleanup smaller publication batches and a bounded verification schedule with a retained, verified fallback. The current partition writer still verifies every inherited chunk. Compare grouping only writes that are already queued, preserving strict ordering, failure isolation, deadlines and acknowledgment after commit. Do not add a wait to fill a batch at low rates.
4. **Measure a lower-overhead local path.** Compare direct and pooled binary or local IPC calls with the same authorization, feedback, retry and durability contract. Profile JSON encoding, hashing, allocation and SQL per route. If the direct cost remains above target, prototype a smaller canonical write and projection path before investing in a transport migration.
5. **Use evidence to decide on multiple writers.** Run separate hot-project and independent-project loads at equal accumulated history. If short writes still queue steadily as writer utilization approaches capacity, prototype independent consistency domains with separate logs, version counters, maintenance budgets and recovery. Define cross-scope references, authorization, global reads, replay order and cross-domain transactions first. A single hot project would still require ordered changes. A new database engine is worth comparing at that point.

## Release decision

Keep production unchanged. [Implementation results and test limits](amos-journal-partitions.md) include the sustained tests. The earlier [qualification plan](amos-next-performance-plan.md) requires a valid sustained baseline, a tenfold increase in completed throughput, per-class p95 at one tenth of that baseline, and no p99 regressions. The provisional budgets come from a short historical sample. There is no qualified denominator yet. Continue with matched fixtures, representative retention limits, retrieval parity, integrity and automatic catch-up checks before promotion.
