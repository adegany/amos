# Project saves with growing operation histories

14 December 2026 · Local `codex/amos-10x` branches · AMOS `a08d225` and client `f0e58ba`

> **Historical trial.** See the [guarded write contract](developer-guide.md#atomic-writes-and-retries) for current capability checks.

The [active-project follow-up](amos-project-directory.md) measures completed task and run references, lease updates and mixed traffic at 20 and 100 calls/s.

**The trial fell short of the release criteria.** The cleaned branch passed the one-hour test at 20 calls/s with growing operation histories. Ordinary saves at 1,024 prior results took about 6 ms at p95. Completed task and run references still make large projects expensive, and every class missed its provisional latency budget.

## What changed

In this workload, a project keeps the outcomes of earlier requests so a retry can return a stored result. Every saved revision previously carried those results in `project_state.operations`. The [architecture review](amos-architecture-review.md) found that, with 1,024 prior results, indexing the next revision could take longer than all database work combined.

On an eligible save, the client now replaces the inline ledger with an `operation_history` descriptor containing the root evidence ID, digest and count. Each immutable page identifies its project, owner, scope, format and key prefix. A lookup follows one path using a digest of the operation key. A leaf holds up to 64 results or 16 KiB of encoded entries. A single larger result stays intact and remains subject to the normal request and response limits. An append replaces the changed leaf and its ancestors, including any newly split branches. Unchanged saves carry the old descriptor and create no pages. Each prior head retains its own root.

The client owns operation history, record encoding and retry handling. The [AMOS transaction](../src/amos/continuity_service.py) verifies canonical page identities and actor visibility, checks both reference namespaces under the writer, and commits the new pages with the guarded head, transition evidence, learning updates and receipt. The client checks the returned page IDs. A missing page, wrong owner, changed result, mismatched digest or failed head comparison stops the affected operation. Retries use the original operation and argument digests. A missed response does not authorize another effect.

### Cleanup and checks

- AMOS now encodes and validates each new page once for storage and uses the insert's row count to detect a skipped insert. The guarded retry path reuses the request digest and the stored idempotency record. Supersession updates the service-owned successor directly. Graph projection resolves only references a relationship actually cites.
- Connection and heavy-request admission use one priority and timeout implementation with separate capacity limits. The journal distinguishes a missing chunk from an oversized one in one bounded read. It still checks inherited data before publication. Obsolete experiment branches and unused imports were removed.
- The client reads a project's configuration and definition once per save. Operation retries, action recovery and discussion requests share one lookup. Prepared page hashes use the existing canonical JSON format without repeatedly converting plain records. Cold export reads pages level by level in bounded exact batches.
- Model building consumes grouped documents directly and counts document frequencies without building a second set of document IDs per term. The obsolete matrix-only worker entry was removed. The [model comparison](../benchmarks/results/project-operations/model-cleanup.json) found matching outputs for 32 cases and a 12,000-document fixture. Across five builds of that fixture, median time was 330.92 ms before and 292.40 ms after. Peak process memory was 62.8 and 52.3 MiB. Both measurements ran during a separate stress test on a shared host.

## Save costs by project size

The [client size probe](../benchmarks/README.md#project-workloads) uses one caller, a generated project, 80 seed atoms and loopback HTTP. Each trial starts from the same kind of inline revision. Conversion time includes the first full read and save and is reported separately. Four warmups precede 60 timed load-and-save operations at each size. In the append trials each warmup and measured save also checks a new request ID and records the result. The endpoint, journal partition, model, feedback and actor scope are held constant within each pair. These are local latency measurements.

Each cell gives the ascending and descending runs, in that order. Times include the caller's reads and the confirmed write.

| Prior operations | Inline ordinary p95 ms | Compact ordinary p95 ms | Inline append p95 ms | Compact append p95 ms |
|---:|---:|---:|---:|---:|
| 0 | 6.73 / 6.31 | 5.70 / 6.18 | 12.02 / 13.63 | 7.83 / 7.40 |
| 32 | 10.81 / 10.70 | 6.12 / 6.70 | 13.68 / 13.80 | 8.20 / 8.30 |
| 256 | 32.73 / 34.75 | 5.85 / 6.39 | 35.98 / 39.17 | 8.89 / 8.72 |
| 1,024 | 161.27 / 160.54 | 6.43 / 6.17 | 173.61 / 169.26 | 10.34 / 9.94 |

The 1,920 timed saves passed receipt, journal and replay checks. The original contents and all appends matched after materialization. At 1,024 results ordinary latency fell by a factor of 25–26 and append latency by about 17 compared with the same build using inline storage. Ordinary compact p95 rose 12.8% in one order and held flat in the other, within the initial 25% growth target. Append p95 rose about one third across the same sizes. Conversion took 57–64 ms in the four runs at 1,024 results.

In the ascending run at 1,024 entries the unchanged state shrank from 207,182 to 463 bytes. Request and response bodies averaged 426,422 and 6,846 bytes per save in the respective formats. Logical journal payloads fell from 515,061 to 9,560 bytes. Both used two requests and wrote three journal events per save. Appends at this size wrote 224 pages in 60 saves including splits and needed four or five requests for lookup and publication. Combined HTTP bodies averaged 29,624 bytes for a compact append, against 440,365 inline. These byte counts exclude HTTP headers, SQLite page overhead, WAL and subsequent compaction.

The [ordinary inline](../benchmarks/results/project-operations/clean-inline.json) and [ordinary compact](../benchmarks/results/project-operations/clean-compact.json) trials have reverse-order [inline](../benchmarks/results/project-operations/clean-inline-reverse.json) and [compact](../benchmarks/results/project-operations/clean-compact-reverse.json) repeats. The [append inline](../benchmarks/results/project-operations/clean-inline-append.json) and [append compact](../benchmarks/results/project-operations/clean-compact-append.json) trials also have reverse-order [inline](../benchmarks/results/project-operations/clean-inline-append-reverse.json) and [compact](../benchmarks/results/project-operations/clean-compact-append-reverse.json) repeats. Earlier `ops-*` files in the [results directory](../benchmarks/results/project-operations) are development measurements taken during concurrent load. They are excluded from this table.

### Remaining cost of completed work

A [separate series](../benchmarks/results/project-operations/completed-work.json) held the 1,024 compacted operation results constant and enabled an active configuration. Each synthetic completed task had a run, criterion and verification status. Progress and all task and run references stayed intact across 40 timed saves per size. There were no new operations or learning updates.

| Completed task and run pairs | Active state bytes | Save p95 ms | AMOS preparation p95 ms |
|---:|---:|---:|---:|
| 0 | 569 | 6.73 | 1.04 |
| 32 | 2,883 | 9.05 | 3.00 |
| 256 | 19,547 | 26.06 | 12.35 |
| 1,024 | 77,195 | 123.61 | 82.80 |

At 1,024 pairs, p95 writer wait was 0.023 ms and commit was 1.00 ms. Percentiles are not additive. The remaining `work` and `runs` maps still travel with the head. They participate in progress computation, scheduling, recovery and search. A follow-up should separate terminal references from active records with explicit handling for reopening, invalidation, receipts, historical views and changes to retrieval.

## Mixed traffic on the cleaned build

Each run started with four projects containing 1,024 inline results apiece and four more projects used for head advances. The driver cycled through exact retrieval, capture, put, project creation, advance and project save with four clients. Every save performed an operation lookup and added a new result. Every fifth save in each series also updated learning. The first four saves included conversion in the compact case. Both short runs used the same offered rate of 20 calls/s, tracing, 15-second windows and synthetic active and combined limits of 16,384. No other qualification workload ran alongside them.

| 90-second run | Save p95 / p99 ms | Exact read p95 ms | Peak outstanding | Automatic catch-up |
|---|---:|---:|---:|---:|
| [Inline](../benchmarks/results/project-operations/mixed-inline.json) | 208.30 / 237.84 | 141.79 | 7 | 8.84 s |
| [Compact](../benchmarks/results/project-operations/mixed-compact.json) | 21.81 / 67.52 | 3.04 | 2 | 7.83 s |

Both runs completed 1,800 calls, checked 1,500 logical writes and retained 300 feedback IDs. They had no request failures, missing receipts, invalid commits, invalid heads or journal and replay errors. The inline control exceeded the four-call allowance. These are diagnostic results at a fixed rate. They cannot establish the maximum sustainable rate or a qualified latency ratio. Preparation p95 on project saves fell from 122.29 to 2.12 ms. The first 15 seconds of compact saves had p95 of 68.10 ms, then 19.74–22.92 ms in subsequent windows.

### One hour at 20 calls/s

The [hour-long run](../benchmarks/results/project-operations/growing20.json) completed all 72,006 calls in 3,600.27 seconds, including six boundary calls. It verified 60,005 logical writes and 12,001 feedback IDs. There were 12,001 calls in each class. All 12,001 project saves appended a result. After reopening, the verifier checked the operation added at each revision and all 16,097 entries on the four latest project heads, including the 4,096 initial results.

| Class | p95 ms | p99 ms | Provisional p95 budget ms |
|---|---:|---:|---:|
| Exact read | 3.193 | 12.627 | 0.531 |
| Capture | 1.739 | 11.920 | 0.188 |
| Put | 2.087 | 10.686 | 0.182 |
| Create project | 5.050 | 17.419 | 1.302 |
| Advance head | 8.790 | 17.235 | 1.650 |
| Project save | 22.188 | 37.949 | 3.242 |

The workload and recovery checks passed. Peak outstanding calls reached four, exactly the limit. The five-second samples alone showed a peak of two. Model input and eligible journal age peaked at 13 and 8 seconds. During traffic, the worker published 295 models and compacted 110,340 events. Automatic catch-up took 6.67 seconds. The next policy pass completed, all 80 original seeds remained active, 300 latent vectors survived, and no model terms were pending on reopen. There were no failed requests, maintenance errors, invalid heads, invalid writes or missing feedback. Journal and replay checks passed.

The first and last complete 15-minute windows had save p95 of 20.78 and 23.41 ms. Save p99 rose from 27.46 to 49.21 ms. This was a single test on a shared host with synthetic retention limits, an optional native solver and no per-request tracing. It does not establish capacity above 20 calls/s. All six p95 measurements exceed the provisional budgets in the [qualification plan](amos-next-performance-plan.md). A qualifying sustained control, repeated matched trials, representative retrieval checks and a longer soak are still required before claiming the overall tenfold goal.

### Regression evidence

The [cleaned build](../benchmarks/results/project-operations/verification-cleanup.json) passed all 452 AMOS tests and 1,352 selected client tests in 70 files. Applying the client changes from `36caaa0..f0e58ba` to a disposable archive of `e419a4f` yielded 1,357 passes in those files. Generic recall matched AMOS `3c0c326` on 20 cases and 22 pages. Ruff checks for Python errors, undefined and unused names and loop variable capture passed for AMOS source, tests, benchmarks and the changed client Python files.

Recovery tests cover stale heads, changed inputs, missing and tampered pages, scope and actor isolation, interrupted inserts, process exits on both sides of commit, lost responses, rebuilding the local scheduling index, compaction, restore and historical exports. The paired workflow also tested learning and deduplicated notification delivery. The [initial tests](../benchmarks/results/project-operations/verification-ops.json) preceded the cleanup.

## Compatibility and rollout limits

All trials used temporary stores and ephemeral loopback ports. AMOS must advertise both transaction captures and verified evidence on the guarded read. Start an isolated server with `--transaction-captures` and use `AmosClient(compact_project_operations=True)` on the paired client to opt in. The option also requests bundled receipts. Reusing a previously loaded head remains independently optional. Inline projects stay inline on an older server. No deployment, migration, default flag change or production data access was required.

Upgrade every reader before permitting a compact writer. An old reader expects an inline ledger. A compact head omits that field so it cannot be mistaken for an empty operation history. The first eligible save converts the whole existing ledger. Projects close to the request size or deadline limit need a separate migration rehearsal. Original inline revisions are retained. New actor-scoped pages do not retroactively change earlier access policies.

For rollback, first stop new writes and reconcile uncertain requests with the supporting server. With the new reader still installed, disable compact writes, load each compact head, export its operations, and save a normal successor. Compare the complete result digest, count, head revision and receipt before restoring old clients. Historical compact heads still require a compatible reader. Do not drop their pages. Storage for superseded pages and other project history continues to grow. A backup alone cannot recover later commits.

The active project objective remains searchable. A focused test found the target for “apricot” and “orchard horticulture” in both formats while excluding a matching project in another scope. Operation-only text leaves the active search input and can change rankings. Exact request lookup and a complete export remain available. The generic recall comparison does not establish ranking equivalence for all migrated projects.

## Reproducing the comparison

Use the paired branch revisions and the isolated setup in the [journal report](amos-journal-partitions.md#reproducing-the-workloads). Before switching to the temporary native solver copy, run each size probe with and without `--compact`, then repeat the pair with `--reverse`. Use fresh generated fixtures for every command.

```bash
nice -n 17 python -B "$CLIENT_ROOT/benchmarks/project_size_probe.py" --samples 60 --compact
nice -n 17 python -B "$CLIENT_ROOT/benchmarks/project_size_probe.py" --samples 60 --compact --append
nice -n 17 python -B "$CLIENT_ROOT/benchmarks/project_size_probe.py" --samples 40 --compact --vary-completed-work
```

For the mixed comparison use the temporary native solver copy and the Bash arrays from the journal report. Repeat the short trial without `--compact-project-operations` for its inline control. Keep the original stop rules enabled.

```bash
history=(--initial-operations 1024 --append-operations)
nice -n 15 python -B benchmarks/project_load.py "${base[@]}" "${sized[@]}" "${changes[@]}" \
    "${history[@]}" --stop-on-failure --compact-project-operations \
    --rate 20 --calls 1800 --write-trace --window-seconds 15
nice -n 15 python -B benchmarks/project_load.py "${base[@]}" "${sized[@]}" "${changes[@]}" \
    "${qualification[@]}" "${history[@]}" --compact-project-operations \
    --rate 20 --calls 72006 --window-seconds 900
```
