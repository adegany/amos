# AMOS throughput and latency qualification

14 December 2026 · Local `codex/amos-10x` branches · AMOS `24754f1` and `6bbd492` · client `d673f13`

> **Historical trial.** For the current worker flags, defaults and counters, see [server profiles](operations.md#choose-a-server-profile).

**The trial fell short of the release criteria.** The [next performance plan](amos-next-performance-plan.md) calls for a tenfold increase in completed throughput, p95 at or below a tenth of the qualified control for every class and no p99 regressions. There is still no qualifying control. Service capacity, internal compute improvements and client response times are reported separately.

Later tests cover [partitioned journal publication and bundled writes](amos-journal-partitions.md) and [growing project histories](amos-project-operations.md).

## Endurance and operating limits

The six-class workload cycles through exact reads, full captures, evidence puts, project creation, head advances and full project saves. The five-class workload omits creation and updates eight existing projects. Each starts with 80 active seeds of 64 words and four clients. Timings include scheduling, retries, feedback, decoding and errors. A save includes client reads, evidence, learning and the final receipt. Tests used loopback HTTP, generated private SQLite files and disposable ports, with ordinary durability settings. Runs overlapped on a shared host and volume. These are engineering measurements.

**The best sustained result was one hour at 20 calls/s.** That run used explicit capacity for growing projects, pacing, grouped model input, the optional CPython solver and guarded project reuse. This is a single pass at the four-call limit. The ordinary solver exceeded the limit by one. The [earlier 20/s trial](amos-sustained-maintenance.md) stopped at 33m 55s.

| Hour and solver | Checked writes | Save p95 / p99 ms | Peak uncollected | Model / eligible peak age | Automatic catch-up | Workload checks |
|---|---:|---:|---:|---:|---:|---|
| [10/s, existing projects, Python](../benchmarks/results/bounded-maintenance/repeat-existing10.json) | 28,804 | 13.95 / 18.97 | 1 | 21 / 18 s | 15.37 s | Pass |
| [10/s, growing, Python](../benchmarks/results/bounded-maintenance/repeat-sized10.json) | 30,005 | 15.84 / 24.66 | 1 | 17 / 17 s | 6.40 s | Pass |
| [20/s, growing, Python](../benchmarks/results/bounded-maintenance/sized20.json) | 60,005 | 17.32 / 49.63 | 5 | 18 / 12 s | 21.36 s | Peak and follow-up |
| [20/s, growing, native](../benchmarks/results/bounded-maintenance/solver20.json) | 60,005 | 17.74 / 47.73 | 6 | 13 / 9 s | 2.12 s | Peak |
| [20/s, grouped, Python](../benchmarks/results/bounded-maintenance/grouped20.json) | 60,005 | 16.14 / 27.59 | 5 | 17 / 10 s | 15.64 s | Peak |
| [20/s, grouped, native](../benchmarks/results/bounded-maintenance/grouped-solver20.json) | 60,005 | 16.48 / 29.10 | 4 | 13 / 12 s | 2.98 s | Pass |

The first four rows used AMOS `24754f1` and the last two used `6bbd492`. The growing workloads in this table use 16,384 as both active and combined capacity. Existing projects use default capacity. All six runs completed the offered rate, 36,006 or 72,006 calls per hour, including six boundary calls. The verified logical write rates were 8.00, 8.33 and 16.67/s for the three loads. Every one of these runs retained the 80 active seeds and 300 vectors, with no request failures, invalid heads, missing feedback, invalid commits, worker errors or journal and replay failures on reopen. One run observed a skipped follow-up within its 150-second wait. That remains a failure. For the grouped runs we allowed 395 seconds to observe a full 300-second policy interval, leaving the 30-second automatic catch-up budget unchanged.

At 20/s the passing run retained 12,009 open project heads, verified 12,001 feedback IDs, published 295 models and compacted 110,410 journal events during traffic. After catch-up, another policy pass completed and the reopened model had zero pending changes. The prior [existing-project](../benchmarks/results/bounded-maintenance/existing-10.json) and [growing](../benchmarks/results/bounded-maintenance/sized-10.json) 10/s pilots without pacing reached two uncollected calls each with save p95 of 18.19 and 18.77 ms.

**History still matters.** The first and last 15 minutes show the cost of growing projects. Journal values are medians of the latest observed worker duration when its run counter advances, over 180 scheduled five-second samples per quarter. They are elapsed times, including time outside the writer. A sample may miss a segment. No sample in either quarter of the passing hours showed an accumulation of uncollected calls, although the per-arrival maximum reached four.

| Hour | Save p95 ms | Save p99 ms | Journal median ms | Final fixture / peak WAL MiB |
|---|---:|---:|---:|---:|
| 10/s existing | 13.36 → 13.50 | 17.94 → 17.44 | 79 → 107 | 269 / 8.0 |
| 10/s growing | 13.29 → 17.52 | 18.21 → 40.70 | 86 → 118 | 305 / 7.5 |
| 20/s grouped Python | 14.23 → 16.96 | 20.32 → 41.02 | 97 → 148 | 611 / 15.2 |
| 20/s grouped native | 15.00 → 17.06 | 22.24 → 37.41 | 95 → 149 | 611 / 16.1 |

In the passing 20/s hour, the median live journal tail moved from 196 to 196.5 events. The median sampled segment time rose about 56%, above the proposed 25% screen. The controlled batch test below separates growth from changes in request size. The slowest journal pass took 5.61 s and the longest measured maintenance writer hold was 73 ms. Save start delay at p99 rose from 0.90 to 8.29 ms. At 3,169.25 seconds, the fourth outstanding call coincided with journal and receipt work. The timing alone cannot identify the cause.

### Higher rates

At 60/s, both 100-second trials used the grouped native solver and completed 6,000 calls with 5,000 checked writes. The [16,384-record fixture](../benchmarks/results/bounded-maintenance/solver60.json) peaked at three uncollected calls with a 14.76 ms save p95, 26.88 ms p99, 13 s peak model input age, 4 s eligible age and 12.64 s catch-up. The next policy pass retained all 80 seeds. With [default capacity](../benchmarks/results/bounded-maintenance/default60.json), the peak was five and save p95 was 16.52 ms. All 80 seeds stayed active through automatic catch-up, then the next policy pass archived every one. Neither run establishes an hourly rate.

Both 100/s trials stopped at **28m 55s** after three consecutive five-second backlog samples. Each completed 173,500 calls at 99.987/s up to the stop, verified 144,583 writes and 28,917 feedback IDs, and reopened with all 80 seeds, 300 vectors, no pending model changes and clean journal and replay checks. The early stop precluded the next policy check. Each was scheduled for 360,006 calls. These trials used the 80-seed workload, 30-second timing windows and different solver and capacity settings.

| 100/s trial | Save p95 / p99 ms | First queue violation | Peak uncollected | Last three samples | Peak model / eligible age | Catch-up |
|---|---:|---:|---:|---|---:|---:|
| [Default capacity, Python](../benchmarks/results/bounded-maintenance/default100.json) | 94.35 / 605.74 | 4.71 s | 217 | 79, 123, 41 | 18 / 16 s | 13.54 s |
| [81,920 capacity, native](../benchmarks/results/bounded-maintenance/solver100.json) | 89.85 / 435.00 | 11.42 s | 179 | 31, 159, 35 | 15 / 15 s | 6.05 s |

At the worst sampled points, 116 and 148 calls were still waiting for execution. The peak uncollected count also includes active calls and completions waiting behind an earlier call. The higher limit allowed for a projected minimum of 60,089 active records over the planned hour. At the stop, 28,925 heads were open on each fixture. The latest policy passes skipped 5,828 and 5,698 stale plans. Retention under uninterrupted high load is unresolved.

Both journal workers stopped advancing at 512 extensions during the final backlog samples, when the fourth rollover was due. The number of isolated folds stayed at three as the number of ordinary full builds increased from one to two. Maximum journal times reached 14.45 and 14.26 seconds. The latest [post-stop snapshot metadata](../benchmarks/results/bounded-maintenance/rollover.json) showed about 318 MiB uncompressed per store, above the [256 MiB child-process input limit](../src/amos/journal_fold.py). This is consistent with a return to folding in the server process. The exact input size of the failing pass was not recorded. Reproduce this boundary independently before changing resource limits. The much earlier queue misses show that fixing rollover alone would leave the 100/s case unqualified.

The accelerated [800-record test](../benchmarks/results/bounded-maintenance/stress160.json) increased words per seed from 64 to 640 and put size from 16 to 160 bytes. It used 2,048 active and combined limits, 256-event segments and five-second policy requests. It completed 6,000 calls at 99.98/s, verified all 5,000 writes and caught up in 5.09 s. Save p95 was 51.56 ms, p99 was 129.15 ms and the peak was 19 uncollected calls. Ten of the 19 had already completed behind an older request. All 800 seeds were active after initial catch-up, then 186 were archived. The [16-byte variant](../benchmarks/results/bounded-maintenance/stress100.json) also reached 19 and archived 186 seeds.

The lower bound of 1,808 active records fit under 2,048. An outstanding cleanup can still reduce the population to 80% of that limit. Policy reported 1,824 active records after normal rules, a catch-up target of 1,638 and exactly 186 pressure archives. The driver now warns separately about the lower catch-up target before traffic. The [4,096-record rerun](../benchmarks/results/bounded-maintenance/stress4096.json) retained all 800 seeds. Save p95 was 87.13 ms and the peak of 21 still exceeded the four-call limit. These one-minute stress tests overlapped other local work. They cannot establish a timing effect from capacity alone.

### Retention at default capacity

In the [default 10/s run](../benchmarks/results/bounded-maintenance/default-10.json), policy saw 294 active records after its normal rules. The configured high water mark was 256, with a target of 204. It selected eligible policyless records under pressure and archived 52 of the 80 seeds. Five exact reads returned `archived` and the driver stopped at 125 seconds. Reopened journal and replay checks were clean. The seeds are required live data, so the trial failed. In the [default 20/s run](../benchmarks/results/bounded-maintenance/default20.json) policy archived 53 seeds at 60 seconds. Earlier failures occurred as late as idle catch-up. These are lifecycle changes. No physical deletion of seeds was observed.

The driver now reports the minimum active population implied by existing records plus new open heads. At 10/s that is 88 + 6,001 before learning records. At 20/s it is 88 + 12,001. Health excludes current heads from reclaimable counts and warns when heads alone reach capacity. Higher limits apply only to separately sized test fixtures. Service capacity defaults, access rules and project closure behavior stayed the same. Real projects still need an explicit policy for keeping heads and required evidence live.

## Control and latency

The [historical build](amos-sustained-maintenance.md) paired AMOS `3c0c326` with client `36caaa0` and lost vectors even at 0.5/s. A [separate reference patch](../benchmarks/results/bounded-maintenance/reference.patch) retains feedback when cache admission is skipped, retains a coherent model across stale builds and instruments its inputs. It changes no client code. The patch applies to an archived copy of AMOS, outside both worktrees. Its frequency comparison detects divergence, without providing a count of pending term updates.

The [0.5/s](../benchmarks/results/bounded-maintenance/ref-half.json) and [10/s](../benchmarks/results/bounded-maintenance/ref-10.json) repaired trials both retained 300 latent vectors and all tracked feedback. Both stopped after 30 seconds with input age at 41 seconds, including model preparation before traffic. A separate [120-second diagnostic](../benchmarks/results/bounded-maintenance/ref-rollover.json) left the stop switch off to observe a maintenance interval. It completed 1,200 calls with no missing receipts, reached 90 uncollected calls and ended with model input age of 131 seconds. This disqualifies the reference. Using that stall as a speedup denominator would be misleading.

The following targets are only the planning budgets from the earlier short 30/s measurement. The [ordinary](../benchmarks/results/bounded-maintenance/final-basic.json) and [paced](../benchmarks/results/bounded-maintenance/final-paced.json) 30/s probes each completed 1,200 calls and verified 1,000 writes. The [instrumented repeat](../benchmarks/results/bounded-maintenance/final-traced.json) measured 15.27 ms p95 for saves. None of these short probes qualifies a service rate.

| Caller operation | Illustrative p95 budget | Ordinary p95 | Paced p95 |
|---|---:|---:|---:|
| Exact read | 0.531 ms | 4.011 ms | 2.828 ms |
| Full capture | 0.188 ms | 1.820 ms | 1.743 ms |
| Evidence put | 0.182 ms | 1.593 ms | 1.708 ms |
| Project creation | 1.302 ms | 7.324 ms | 6.515 ms |
| Head advance | 1.650 ms | 8.714 ms | 7.686 ms |
| Full project save | 3.242 ms | 15.155 ms | 13.946 ms |

In the traced 30/s run, per-save p95 for total SQLite commit time was 4.69 ms and writer work was 3.43 ms. Writer admission wait was only 0.046 ms. For creation and advance, commit p95 was 4.36 and 4.04 ms. For capture and put, commit p95 was only 0.100 and 0.089 ms. These are independent percentiles, so adding them would overstate the cost of a typical request. Optimizing writer admission alone is unlikely to achieve any of the six targets.

**Write path.** The client can reuse one immutable, principal- and scope-bound snapshot from an exact project load. The commit consumes it only for the same head object, project, client, reference and version. AMOS verifies authorization, visibility, version and payload digest under the writer. Copied or disabled snapshots and observation reads retain the ordinary path. The client reuses the configuration lookup during a commit. [Four alternating probes](../benchmarks/results/bounded-maintenance/project-reuse.json) reduced p95 HTTP exchanges per save from seven to six. Save p95 ranged from 15.63–16.91 ms with reuse off and 14.47–14.80 ms with it on.

AMOS reuses canonical bytes when persisting a large full capture response, avoids redundant successor normalization and counts repeated character n-grams directly while preserving accumulation order. [Serial probes](../benchmarks/results/bounded-maintenance/captures.json) measured 0.355 ms p95 for a 16-byte compact direct capture and 0.836 ms for the compact HTTP path after the change. The earlier direct figure was 0.318 ms. At 64 KiB, direct full capture stayed close to 8.7 ms. At 2 MiB it fell from 53.45 to 49.17 ms, across just 12 samples per mode. Small writes remain above budget even before HTTP. No durability setting was relaxed and no acknowledgment was moved ahead of commit.

## Policy and recovery work

[Before](../benchmarks/results/bounded-maintenance/checkpoints-base.json) and [after](../benchmarks/results/bounded-maintenance/checkpoints-bound2.json) results use independent copies of each frozen history. Each lane starts from the same checkpoint. The [pinned-reader variant](../benchmarks/results/bounded-maintenance/checkpoints-pin.json) was run during development before the final edge query change. These runs isolate maintenance behavior. The control data intentionally overfills default capacity and all policies archive the seeds. They verify matching archive counts by reason. The fixture fails the active-retention requirement.

| Revision | Heads | Full policy before | Full policy after | Cumulative decay writer time before → after |
|---:|---:|---:|---:|---:|
| 5,277 | 571 | 751 ms | 270 ms | 121 → 100 ms |
| 25,130 | 2,729 | 4,261 ms | 919 ms | 828 → 340 ms |
| 55,224 | 6,000 | 10,910 ms | 2,035 ms | 3,126 → 781 ms |
| 100,171 | 10,885 | 24,249 ms | 3,680 ms | 9,686 → 1,390 ms |

The [background queries](../src/amos/policy_workset.py) filter invalid references, project only needed fields, bound evidence windows, restrict head rechecks to the write batch and check edge endpoints in SQL. Scope filtering precedes limits. Duplicate and contradiction detection retain global context. The existing rotating stewardship cursor and the global revision guard remain. The work still includes graph-wide scans. At the largest checkpoint, the longest measured decay writer interval fell from 413 to 134 ms. Continuous input can still invalidate a plan.

[Journal extension](../benchmarks/results/bounded-maintenance/journal.json) still reads and hashes every inherited compressed chunk. Only identical bytes with an already validated raw digest and length avoid decompression. Proofs cover one previous manifest. New chunks are verified before publication, with existing v2 recovery and receipt semantics. The fourth 128-event extension at the largest checkpoint fell from 469 to 210 ms. The first took 632 ms with proofs and 611 ms without. Recovery cost still increases with history.

[Full folds](../benchmarks/results/bounded-maintenance/fold.json) run in a disposable process for eligible v2 snapshots. Input is frozen before releasing the reader. The child has no database handle. It verifies, replays and returns ordinary v2 groups for verification and publication in the parent. Full folds took 1.61 vs 1.17 seconds at 25k and 5.31 vs 4.09 seconds at 100k. Both state digests matched the ordinary fold and replay passed. Process isolation costs extra wall time. It does not remove the need to rebuild the full state.

### Comparable journal batches

The [segment probe](../benchmarks/journal_probe.py) aligned the snapshot boundary on a copy of each frozen history, then submitted 12 batches of 128 identical-size 2 KiB captures. Three batches warmed the proof cache and rotated older segments. Nine measured segments ranged from 411,904 to 412,160 bytes, a difference of 0.06%. All copies reopened and passed journal and replay verification. The first [backlog-inclusive run](../benchmarks/results/bounded-maintenance/segments.json) took 57 to 185 ms per segment. Collection alone took 102 ms at the largest history. That starting fixture contained 32,769 unpinned chunks.

[After clearing the backlog](../benchmarks/results/bounded-maintenance/segments-clean.json), all four runs ended with zero unpinned chunks. Segment time still grew 81%, exceeding the 25% engineering screen for comparable input sizes. The largest measured increase came from validating the inherited state. Snapshot bytes still grow with history. Times below are medians in milliseconds. Publication includes pinning and receipt insertion. Writer time sums all write intervals for one segment including publication. These columns overlap.

| Starting revision | Segment | Inherited verification | Stage | Pin | Receipt insertion | Publication | All writer time | Collection |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5,277 | 53.95 | 6.86 | 10.44 | 2.85 | 0.87 | 9.83 | 23.60 | 3.25 |
| 25,130 | 63.15 | 11.77 | 11.55 | 3.01 | 1.43 | 13.26 | 26.25 | 3.62 |
| 55,224 | 80.25 | 18.17 | 13.21 | 3.21 | 1.72 | 13.01 | 30.94 | 5.05 |
| 100,171 | 97.78 | 26.39 | 15.21 | 3.20 | 1.76 | 13.72 | 32.90 | 5.88 |

An [offline alternative](../benchmarks/results/bounded-maintenance/segments-prefetch.json) selected up to 256 unpinned digests outside the writer, then checked pins again during each 32-row delete. The largest case took 102.86 ms per segment and 32.79 ms of total writer time. The evidence does not justify adopting that collector. The service retains the existing collector.

## Publication and project lifetime

[Two jobs per process](../benchmarks/results/bounded-maintenance/model-phases.json) saved roughly 1–3% over starting processes independently. The solver used about five seconds per job. At the largest checkpoint, input extraction took 320 ms, JSON encoding 61 ms and matrix construction 130–138 ms. The [optional CPython 3.12 experiment](../benchmarks/results/bounded-maintenance/product.json) uses a compensated matrix product with reassociation and floating-point contraction disabled. Model computation took 616–710 ms versus 5.14–5.22 seconds. All 300 vectors matched at each checkpoint, with additional near-tie and randomized product comparisons. This is a compute-stage result. The extension is absent from normal builds.

The [grouped-input comparison](../benchmarks/results/bounded-maintenance/input-check.json) retained identical vectors across all four frozen histories. Grouping selected terms by atom ID in the pinned SQL query reduced the 100k worker input from 11,239,558 to 1,342,203 bytes at 124,141 occurrences. Extraction fell from 314 to 186 ms and encoding from 55.62 to 4.43 ms. The driver also switched from scanning active rows to checking the 80 known seed IDs, reducing that check from 47.87 to 0.066 ms on the same history. Both changes preceded the final 20/s runs, so the difference between rows cannot be credited entirely to the solver or service. The two grouped runs differ in solver selection.

The [short mixed-read runs](../benchmarks/results/bounded-maintenance/reads.json) used 640 calls at 5/s in two orders. Pacing reduced completed publications from 23 to 12, with peak sampled input age up to 17 seconds. Pacing waits at most 12 seconds from build start and shortens the interval as peak build time increases. Visibility or configuration changes bypass the delay. Optional warmup reloads active records from the recent vector cache, up to 64 IDs and a 25 ms cooperative budget, stopping on request pressure, generation drift or a recovery lease. It creates no packet or authorization cache.

| Read p95 | Continuous | Paced | Paced with warmup |
|---|---:|---:|---:|
| Frame | 101–103 ms | 77–90 ms | 81–89 ms |
| Page | 133–142 ms | 81–110 ms | 87–94 ms |
| Packet | 46–50 ms | 50 ms | 45–52 ms |

The first paced frame p99 rose from 131 to 137 ms and the repeat rose from 137 to 143 ms. Warmup had mixed results. Keep both options separately selectable.

The [lifetime workload](../benchmarks/results/bounded-maintenance/life.json) sends 80% of updates to one slot. A separate synthetic AMOS series explicitly closes every 12th revision with archived-head retention. The ordinary schedule completed 1,440 calls and 1,200 verified writes, with 19 closed heads archived and 80 seeds live. Forcing maintenance every five seconds [invalidated six consecutive model builds](../benchmarks/results/bounded-maintenance/life-fast.json). At 40 seconds the model had not advanced and input age reached 45 seconds. The [prototype](../benchmarks/results/bounded-maintenance/life-native.json) and [opt-in worker](../benchmarks/results/bounded-maintenance/life-solver.json) published 90 and 88 models during the same 1,440-call test. Both peaked at two seconds input age and five seconds eligible queue age. The opt-in run caught up in 2.23 seconds with no invalid heads, verified 1,200 writes and recorded save p95 of 19.01 ms. These are small diagnostics. The client still applies its own project closure policy.

## Work remaining before a release review

1. **Make journal work proportional to changes.** Reproduce the 256 MiB boundary on a single fixture and record fold input, time in the main process and peak memory. Prototype a small root over immutable partitions on copies. Bound the verifier by time and bytes and retain a recoverable generation until all inherited data have passed verification. Track unpinned chunk count, bytes and age through full folds, interruptions and competing collectors. Repeat the matched segment test and require no growing cleanup backlog. Keep the v2 writer until a compatible reader and independent restore pass.
2. **Separate write costs by operation.** For project creation, advance and full saves, test a negotiated single commit that validates the prior head and atomically records evidence, learning, retries and the receipt. Compare independent requests sharing a durable commit only when already queued. Time out or roll back each failure safely. For exact reads, capture and put, measure a local transport with the same visibility and feedback contract and isolate the direct durable cost. A transport change on its own cannot close the measured small-capture gap.
3. **Keep projects live deliberately.** Define which evidence must remain active, when a project can close and what to do before an admission would exceed capacity. The forecast only warns. It cannot reserve capacity for future learning or enforce the contract. For recurring policy work, test a durable per-scope queue of changed records and neighbors, indexed expiration and a fair recovery sweep against the complete scan. Keep global revalidation for graph-wide decisions until equivalence is demonstrated.
4. **Requalify from a valid reference.** Confirm the ordinary and accelerated cases, test larger uneven project lifetimes and extend cold-read and search visibility coverage. Validate the optional solver across supported environments. Measure the additive index startup lock and peak disk size on representative data. Use a dedicated host and volume for a sustainable control sweep, three independent matched hour pairs, equal-history comparisons and a 24-hour growth test. No valid control or 10× candidate exists yet, so the three pairs and 24-hour run were withheld. No local disk guard was relaxed.

## Verification, reproduction and rollback

The [final run](../benchmarks/results/bounded-maintenance/verification.json) passed all **400 AMOS tests** and **299 selected client tests**. The client main branch had advanced to `e419a4f` while the performance branch stayed on the original base. Applying the branch diff to a disposable archive of that commit and checking the AMOS client, project, recovery and four changed client test files gave 162 passes. No main branch was modified. Twenty paired recall cases and 22 pages matched the original. A separate development run forced the optimized workset on for 133 existing maintenance, processor, concurrency and recovery cases. Additional tests cover scoped timestamp ties, stale plans, duplicate and contradiction handling, a corrupted inherited chunk, subprocess failure and transfer limits, exact receipt bytes, repeated n-grams, access to the warm cache and cancellation. The [rollback probe](../benchmarks/results/bounded-maintenance/rollback.json) restored an independent SQLite backup, checked retry and feedback records, then opened the newer original fixture with the preceding side-branch code. The old code could read a write made after the backup and add a new write that the candidate could read back. Journal, replay and SQLite integrity checks passed.

The [evidence directory](../benchmarks/results/bounded-maintenance/) holds aggregate timings, phase counts, configuration and failures. Series names distinguish pilot and final builds. The [trial summary](../benchmarks/results/bounded-maintenance/summary.json) records per-trial issues against the hourly requirements. It excludes the separate speedup and regression tests, which require a qualifying control. The initial 10/s pilots began during development, before the final edge projection, evidence tie-break and write-path refinements. The paced repeats and 20/s trials use the committed implementation. The forecast correction and offline segment measurements in `33cfc10` affect benchmark reporting only. The raw 2,048-record results predate that correction. The initial 5k–100k histories came from a deliberately fast 130/s generator on the prior branch. Those checkpoints are for cost isolation only. The [driver](../benchmarks/project_load.py) now supports `--history-probe` and `--pinned-reader` to make equivalent disposable copies. Add `--segment-probe --bounded-maintenance` to `--history-probe` to include the fixed capture test after clearing the backlog. History collection is diagnostic and excluded from rate qualification. Instrumentation and overlapping trials affect timing. Run randomized, independent comparisons on isolated hardware for release decisions.

Run from AMOS with the [client checkout](../benchmarks/README.md#project-workloads) in `CLIENT_ROOT`, on a disposable volume. The shell examples use a fresh private temporary directory and generated fixtures.

```bash
export TMPDIR="$(mktemp -d)"
export PYTHONPATH="$PWD/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks"
mix=exact,capture,put,transition,advance,save
common=(--atoms 80 --words 64 --clients 4 --sample-seconds 5 --stop-on-failure
        --bounded-maintenance --reuse-loaded-project --trace-policy --pace-model
        --window-seconds 900 --settle-seconds 30 --post-policy-seconds 395)
sized=(--active-limit 16384 --hot-limit 16384)
python -B benchmarks/project_load.py "${common[@]}" --rate 10 --calls 36006 \
    --mix exact,capture,put,advance,save > "$TMPDIR/existing.json"
python -B benchmarks/project_load.py "${common[@]}" "${sized[@]}" --rate 10 \
    --calls 36006 --mix "$mix" > "$TMPDIR/sized10.json"
python -B benchmarks/project_load.py "${common[@]}" "${sized[@]}" --rate 20 \
    --calls 72006 --mix "$mix" > "$TMPDIR/sized20.json"
```

The first four rows of the endurance table used `--post-policy-seconds 150`. Use 395 seconds for new runs. For default pressure omit both capacity overrides. For the 60/s diagnostic use `--rate 60 --calls 6000 --window-seconds 30` and the native setup below. The large stress test used `--atoms 800 --words 640 --rate 100 --calls 6000 --value-bytes 160 --stress --segment-events 256 --active-limit 2048 --hot-limit 2048 --window-seconds 30` in place of the corresponding settings. The pilot hours used 300-second windows, no pacing and 110 seconds to observe the follow-up policy pass. Each hour-long workload schedules six additional calls to include a complete measured hour. The gate retains the maximum number of submitted and uncollected calls even when later completions are waiting behind an earlier request. It rejects missing observations, failures, early stops, unverified settlement and a skipped follow-up pass. Use [check_load.py](../benchmarks/check_load.py) only for matched control and candidate inputs.

The optional native trial requires CPython 3.12, a C compiler and Python headers. Use a fresh directory outside the checkout. [Model phase](../benchmarks/model_probe.py) and [product](../benchmarks/native_probe.py) probes accept offline generated checkpoint paths. No compiler is invoked by the service. The ordinary installation contains no compiled module.

```bash
python -B benchmarks/native_probe.py --prepare "$TMPDIR/native"
PYTHONPATH="$TMPDIR/native/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks" \
    nice -n 15 python -B benchmarks/project_load.py "${common[@]}" "${sized[@]}" \
    --native-lsa --rate 20 --calls 72006 --mix "$mix" > "$TMPDIR/native20.json"
```

For rollback, stop the private candidate and restart with its prior flags and client settings. `--bounded-maintenance`, `--pace-model`, `--warm-recent` and `--native-lsa` each enable continuous workers and default to off. The client option `reuse_loaded_project` is off by default. The opt-in index on evidence capture time is additive and may remain in place. Creation takes the SQLite writer at startup. Test its lock duration on representative data before any migration. The journal stays on v2. Preserve the current database, WAL and subsequent writes. Restoring an older image alone would discard later writes.
