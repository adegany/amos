# Large active projects on the AMOS performance branch

December 14, 2026 · Local `codex/amos-10x` checkouts

> **Historical trial.** The reported launch settings applied to this experiment. See [compact project compatibility](architecture.md#compact-projects-are-a-client-format) for current readers.

**This trial used an opt-in client directory.** For projects with 1,024 completed task/run pairs, warm load-and-save p95 fell from 123–126 ms to 9–10 ms. The [promotion criteria](amos-next-performance-plan.md) still require lower latency, bounded queues and longer matched runs. These measurements use disposable projects on a shared host. The [AMOS journal upgrade](../README.md#upgrade-and-verify-the-journal) is independent of the client directory layout.

## Why the size of a project mattered

The [previous iteration](amos-project-operations.md) took old operation results out of the active search document. Two other growing maps remained. Every heartbeat copied all task and run references into a new revision and fed those IDs through tokenization, vector generation, transaction storage and journal serialization. At 1,024 pairs the two baseline runs spent 85.6–85.8 ms at p95 preparing the save and about 0.02 ms waiting for the writer. Changing commit durability would have left the dominant cost intact.

The new layout borrows the separation of index entries and large values from [WiscKey](https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu). Progress refresh follows [Salsa's input validation principle](https://salsa-rs.github.io/salsa/reference/algorithm.html). Both changes use existing AMOS transactions and evidence records.

- On a guarded save with at least 128 combined entries, the client stores the two maps as one immutable, actor-visible evidence record. The head records its reference, digest and changes. Each key has at most one replacement or deletion. The next update beyond 32 distinct keys or 4,096 encoded bytes writes a fresh base. Reading the references for a historical revision takes its own head and one base.
- The AMOS transaction verifies page identity and actor visibility and publishes the base, any operation pages, the guarded head and the receipts atomically. The client pins the stored bytes for conflict detection. It checks project, owner, scope, profile, digest and reference types before exposing independent, complete maps. Cold catalogs use bounded evidence batches.
- An unchanged execution identity, plan and set of references let the client reuse the existing progress snapshot. A changed work item or run is still evaluated, including newly confirmed actions and invalidations. Open workflows are checked on every save. Read-only snapshots share cached data. Mutable responses remain detached. Display and execution caches retain separate budgets.
- AMOS validates caller fields once, reuses ordered token counts for lexical retrieval and vector generation, and avoids logarithms for singleton terms. The old expanded n-gram list helper had only a test caller. Its reference algorithm now lives in the test. [Index comparisons](../benchmarks/results/project-directory/indexes.json) matched all 516 generated projections after excluding the generated update time. They included nested values, Unicode, skill exclusions, archived atoms and four project sizes.

## Cost per save

Each [client size probe](../benchmarks/README.md#project-workloads) starts with 1,024 prior operations. There are four warmups and 60 timed load-and-save cycles per size per order. Setup and a separate cold-adapter read are excluded. Each cell shows p95 in milliseconds in ascending / descending order. The inline cleanup control used client `86c495a`. The compact column used the final catalog reader.

| Completed task/run pairs | Previous branch | Cleanup, inline maps | Cleanup, compact enabled |
|---:|---:|---:|---:|
| 0 | 6.74 / 6.92 | 6.45 / 7.24 | 7.77 / 8.49 |
| 32 | 9.71 / 9.34 | 9.31 / 10.14 | 9.60 / 10.06 |
| 256 | 27.84 / 30.84 | 23.58 / 23.90 | 7.64 / 7.19 |
| 1,024 | 126.42 / 122.97 | 111.65 / 103.26 | 9.27 / 10.12 |

At 1,024 pairs the stored state fell from 77,195 to 754 bytes. Combined HTTP bodies fell from 164,432 to 7,464 bytes per save and journal payloads from about 214,300 to 10,360 bytes. Each timed save used two requests and wrote zero new directory pages. Preparation took 1.32 / 1.39 ms at p95. No durability setting changed.

Renewing one active lease alongside the 1,024 completed pairs took 12.79 / 12.11 ms at p95, down from 144.38 / 133.85 ms. This alternates two prewritten run records and isolates the cost of updating the reference. It excludes creating a new run, completing a task or replacing the base. The [save measurements](../benchmarks/results/project-directory/saves.json) include cold reads, setup time, stage timings and validation counts.

**Trade-offs.** Conversion at 1,024 pairs including the operation history cost 93–106 ms. A fresh adapter needed a page fetch and took 5.3 / 13.4 ms to load the compact head against 2.7 / 3.3 ms inline with cleanup. These are single cold observations. Reading every reference and publishing a replacement base still scale with the size of the project. Full progress snapshots are still written when meaningful execution changes. The workload uses short synthetic IDs. Longer IDs can exhaust the change budget earlier.

### Small projects and host load

The 60-save sweeps flagged a regression at zero pairs. A [200-save comparison](../benchmarks/results/project-directory/small.json) during other load tests also showed slower p95 for empty projects, 13.47–14.06 ms versus 7.00–7.91 ms previously. Durable commit p95 was 2.52–3.71 ms versus 0.60–0.66 ms. With the other load generators stopped and the run order reversed, empty projects measured 6.89–6.92 ms versus 7.01–7.85 ms. At 32 pairs the repeat measured 8.51–9.11 ms versus 8.87–10.17 ms. These projects stay inline. Host contention is a plausible contributor and the data do not establish a consistent improvement for small projects.

## Mixed writes and reads

Four clients used six equally frequent request classes. Each save project began with 1,024 prior operations, 1,024 completed tasks and one live lease. Each save renews the lease, appends an operation and periodically records a lesson. All six classes include scheduled wait time. The [mixed measurements](../benchmarks/results/project-directory/mixed.json) retain both the earlier trials and the final branch results.

| Source | Offered/s | Completed calls | Completed/s | Save p95 / p99 ms | Peak outstanding | Automatic catch-up |
|---|---:|---:|---:|---:|---:|---:|
| Previous | 20 | 1,800 | 19.95 | 175.96 / 195.00 | 5 | 11.04 s |
| Final | 20 | 1,800 | 20.00 | 31.32 / 39.04 | 2 | 1.00 s |
| Previous, stopped early | 100 | 1,500 | 35.53 | 25,955 / 27,052 | 961 | 1.61 s |
| Final, concurrent tests | 100 | 6,000 | 99.98 | 92.45 / 140.32 | 19 | 6.83 s |
| Final, separate run | 100 | 6,000 | 99.99 | 45.01 / 79.73 | 15 | 9.43 s |

At 20/s, exact-read p95 dropped from 107.92 to 5.12 ms and the process used 12.47 CPU seconds versus 56.18. The earlier candidate before catalog batching measured 23.96 ms save p95 at 20/s and 51.62 ms at 100/s. The tests shared a host and overlapped different amounts of regression work. The measurements cannot isolate the effect of the catalog change on tail latency.

At 100/s the previous branch stopped accepting new calls after three consecutive backlog samples. Its rate includes draining accepted calls. The final runs completed the full one-minute schedule. They verified 5,000 committed writes and 1,000 feedback reads apiece, with zero invalid commits, missing receipts or maintenance errors. All runs passed journal-chain and replay checks on reopen. Across the final runs, sampled model age peaked at 13 seconds and eligible journal age at four seconds.

**The trial fell short of the release criteria.** The 100/s tests exceeded the four-client queue limit. The 20/s test is short and each class has 300 observations. Every class at 20/s still misses its illustrative p95 budget, including 3.242 ms for a project save. The new workload has no hour-long matched qualification or next scheduled policy-pass check. The comparison tool now rejects mismatched completed-task counts.

The next target is the number of reads and writer transactions per operation append. At 20/s the mixed save path used seven HTTP requests at p95 compared with two in the warm size probe. At 100/s under contention the p95 writer wait was 12.67 ms and feedback cost 13.49 ms. In the separate 100/s repeat, writer wait fell to 1.87 ms while save p95 still reached 45.01 ms. Stage percentiles are measured separately and cannot be added. Any attempt to combine reads should preserve the access check and feedback receipt for every record.

## Safety, rollout and reproduction

- Use the paired readers before writing compact heads. The client option is `AmosClient(compact_project_work=True)`. It implies bundled receipts. Compact operation history is separately configurable. AMOS must advertise prior-read guards, transaction captures and verified evidence. Without that support a save uses inline maps. The client constructor defaults to off. A host can enable compact writes in its launch configuration.
- The client presents full work and run maps. Raw AMOS atoms contain `execution_directory` in place of the two maps. Exact operational access should go through the paired reader. Project objectives remained searchable in the scope test. Removing reference text from the active search document can change ranking. Generic recall parity covers 20 cases and 22 pages.
- For rollback, disable compact writes on all writers, republish affected heads through the compatible client adapter, and verify the complete inline maps before switching readers. Historical compact versions always need a compatible reader. Keep the referenced evidence with the database. No production head was converted during this trial.
- The final regression checks covered 452 AMOS tests and 1,367 selected client tests. A separate disposable client archive at `e419a4f` passed 1,411 tests with the first change and 189 focused tests with the final catalog change.
- The tests cover altered and missing data, foreign scope and owner, response loss, stale writers, lease changes, confirmed actions, reopened tasks, plan and execution-cycle changes, replacement bases, deletion, historical recovery after journal compaction and database backup. A separate seeded check reconstructed 600 revisions in reverse order including switches to inline format.
- AMOS and the client use the local `codex/amos-10x` branches. Candidate runtime commits are `617ea18` and `558480c`. The prior runtime uses `cdc8775` and `f0e58ba`. The intermediate mixed runs used `617ea18` and `86c495a` before batching cold catalog reads.

Follow the [private fixture setup](amos-journal-partitions.md#reproducing-the-workloads). Use the [client size probe](../benchmarks/README.md#project-workloads) without the native worker. Repeat with `--reverse` and with `--renew-lease`. Omit `--compact-project-work` for the inline control. The original ordinary control predates the separate cold read. For the [mixed workload](../benchmarks/project_load.py), use the candidate harness with each paired source tree and its own isolated native worker. Omit `--compact-project-work` for the previous branch. For 100/s change the rate and call count to 100 and 6,000.

```bash
nice -n 15 python -B "$CLIENT_ROOT/benchmarks/project_size_probe.py" --samples 60 --compact \
    --vary-completed-work --compact-project-work

nice -n 16 python -B benchmarks/project_load.py --atoms 80 --words 64 --clients 4 \
    --mix exact,capture,put,transition,advance,save --sample-seconds 5 \
    --bounded-maintenance --pace-model --reuse-loaded-project --stop-on-failure \
    --settle-seconds 30 --trace-policy --partition-journal --native-lsa \
    --active-limit 16384 --hot-limit 16384 --rate 20 --calls 1800 --window-seconds 15 \
    --checkpoint-changes 256 --bundle-project-receipt --initial-operations 1024 \
    --append-operations --write-trace --compact-project-operations \
    --completed-work 1024 --compact-project-work
```
