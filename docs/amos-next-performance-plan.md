# AMOS next performance plan

14 December 2026 · Proposed work after [sustained maintenance qualification](amos-sustained-maintenance.md) · No production change

> **Historical plan.** Some proposals have since shipped. Compare the [current architecture](architecture.md) with the [remaining targets](roadmap.md#current-hardening).

[Implementation and qualification results](amos-bounded-maintenance.md) cover the follow-up trials, remaining bottlenecks and reasons to hold promotion.

**First make the cost of an existing request independent of unrelated history.** Keep the continuous workers opt-in. They meet the tested maintenance-age budget, but average throughput conceals stalls. In parallel, measure the minimum cost of a single durable operation. That will tell us whether the current write path can reach a tenth of today's latency even with empty queues.

The two hour-long 10/s runs separate part of the problem. The standard workload had 48.15 ms full-save p95 and 11 peak uncollected requests. All 80 active seeds were archived during catch-up. Updating eight existing projects preserved all 80 seeds, with 24.92 ms save p95 and eight peak uncollected requests. Even the existing-project run missed the four-request gate. The 20/s trial failed at 33m 55s, the 100/s trial at 4m 25s and the scaled soak at 50s. Both maintenance and the caller path need independent tests.

## What the next release has to demonstrate

Use the same caller-visible contract for every comparison. Count one logical save, including its reads, evidence, learning and final receipt. Start latency at the scheduled arrival and include failures, time in line, retries and decoding. Track successful durable operations per second separately from logical requests and internal HTTP exchanges.

1. Find the highest sustainable control rate **R₀** by stepping up offered traffic and then refining the interval between the last pass and first failure. Fix workload, data shape, lifecycle policy, durability, client count and hardware before testing. Require at least one hour and 1,000 observations per class per trial. The original control lost vectors even at 0.5/s. There is currently no valid denominator.
2. Keep the original as a historical control. If the failure reproduces, build a separately labelled reference with only the minimum correctness repairs for feedback and coherent model retention. Audit that diff and publish both result sets. A comparison with a repaired reference measures the gain against that reference only. Report absolute capacity until a control qualifies.
3. At the candidate rate require **at least 10 × R₀ completed throughput**, **each class p95 at most 0.1 × its qualified control p95** and no p99 regression. Also compare both builds at the same offered rates. Match starting history and add comparisons at equal accumulated write counts so that faster growth does not obscure per-operation cost.
4. Keep every existing correctness and queue check. No early stops, lost feedback, unexpected archive, stale visibility, invalid retry, failed replay or dropped model. Achieve at least 99% of the offered rate. Keep peak uncollected calls within the client count, live model and eligible maintenance age within 30 seconds and automatic catch-up within 30 seconds. Require a clean post-catch-up reopen and verify again after the next scheduled lifecycle pass.

These provisional budgets are one tenth of the [short 30/s original measurement](../benchmarks/results/write-latency/mix-original.json). They size experiments. Replace them with the qualified control measurements for release decisions.

| Caller operation | Illustrative p95 budget | Previous 30/s branch p95 |
|---|---:|---:|
| Exact read | 0.531 ms | 2.958 ms |
| Full capture | 0.188 ms | 1.687 ms |
| Evidence put | 0.182 ms | 1.708 ms |
| Create project | 1.302 ms | 4.707 ms |
| Advance head | 1.650 ms | 8.875 ms |
| Full project save | 3.242 ms | 17.294 ms |

The [direct tiny capture probe](amos-write-latency.md) measured 0.332 ms p95 inside the service. Even eliminating all transport time leaves a gap to 0.188 ms in this illustrative comparison. The next cycle should test that lower bound early.

## 1. Identify where time goes and validate retention

**Start here.** Extend [project_load](../benchmarks/project_load.py), [write_workload](../benchmarks/write_workload.py) and [check_load](../benchmarks/check_load.py) before selecting a new storage or transport design.

- Record per-route histograms over fixed time windows, including scheduled-to-start delay, active execution, client and HTTP admission, writer wait and hold, SQLite commit, response delivery and decode. Separate executor backlog, active calls and completed calls waiting behind an earlier future. Keep the original uncollected-call gate. Account for any delay in the sampling thread.
- Correlate outliers with phase start and end, scanned and changed rows, journal extension versus full fold, bytes read and verified, pinned WAL age, checkpoint work, process and worker CPU, collection pauses, model generation and first cache fill. Measure successful and discarded work separately. Record counts, durations and sizes without retaining request bodies. Compare instrumented and uninstrumented runs.
- Create repeatable isolated checkpoints at approximately 5,000, 25,000, 55,000 and 100,000 revisions. Reopen independent copies, warm identically, then run policy alone, journal alone, model alone and all work together. Exercise ordinary and accelerated policy and include a pinned reader. Use single-lane variations only for diagnosis. Qualify the full system.
- Preserve the six-class test that creates a new project every sixth arrival. Separately replay updates to eight existing projects, a realistic start/update/close mix, one noisy project alongside quieter ones, and the older frame, packet and page routes. Include cases with archived and revoked records. Report the active, proposed, superseded, protected and archive-eligible populations for each scope through catch-up.
- Audit the retention decision log in [PolicyService](../src/amos/policy_service.py). Each created project introduces a protected current head. At 10/s for one hour the driver creates 6,001 such heads against default active and combined targets of 256. A quiet interval can allow previously invalidated decay plans to commit. Trace pressure, skipped plans, head counts, chosen reasons and retained references to verify the cause. The 80 archived seeds were a workload failure. The run did not demonstrate physical deletion.
- Specify which project evidence must stay live. Keep protected heads and required evidence available, implement explicit close and retention semantics for projects if needed, and surface capacity exhaustion before accepting unsustainable growth. Test both default pressure behavior and a separately sized project configuration. Avoid blanket limit increases or reads that silently include archived content.

**Decision point.** Reproduce the hold-time spikes at fixed history sizes and explain the post-traffic archive decisions. Use the traces to choose which maintenance pass to optimize first. Start the serial write experiments in section 4 at the same time.

## 2. Bound the work done on each maintenance pass

At 10/s, median sampled journal compaction time rose from 110 to 257 ms across the hour. The sampled input age stayed below 15 seconds. This makes growth in work per pass a higher priority than increasing worker frequency.

**Policy first.** [Reference repair and decay](../src/amos/policy_service.py) enumerate atoms and heads. [SMP analysis, stewardship and distillation](../src/amos/stewardship_service.py) can materialize the population before applying a limit. The global revision checks in decay can discard a complete plan after an unrelated write.

1. Push deterministic filters and ordering into indexed SQL. Fetch IDs, versions and required metadata before full payloads. Resolve heads and edges for a bounded candidate set. Retain exact scope checks, stable tie-breaking and dependency coverage.
2. For recurring work, record changed IDs and affected neighbors transactionally, coalesce duplicate work and resume from a durable cursor. Cover time-triggered expiry with an indexed due-time scan. Guarantee a bounded rotating sweep for missed changes and measure the oldest unprocessed item. Advance a cursor only with a durable result or recorded retry.
3. Limit each pass by records, bytes and elapsed time. Prepare CPU work outside the writer. Revalidate versions, heads, references, access and policy under the writer. Retain the global revision guard for decisions that depend on the whole graph until an equivalent dependency check is proven. Requeue conflicts fairly.
4. Compare actions against the current complete scan over identical pinned snapshots. Test missed updates, scope changes, expiry, reactivation, interleaved edits, lease interruptions, crash and resume. Require eventual equivalence after drain and no starvation of a quieter scope.

**Journal next.** [Prefix extension](../src/amos/journal_chunks.py) currently decodes every inherited chunk for verification. [Publication](../src/amos/store.py) pins every key and periodically rematerializes the full state. Both are credible sources of history-dependent work. Confirm their share before changing the format.

1. First reduce repeated work within a pass. Prepare receipt payloads outside the writer, measure the final pin, receipt insertion and retirement transactions, and bound segment admission by measured bytes and time. Preserve a single atomic publication boundary. Test opt-in changes against v2 before introducing a new codec.
2. If inherited reads or full folds dominate, prototype immutable partitioned maps with a small root manifest. Update affected partitions and rebuild cold partitions incrementally under a bounded budget. Pin the complete reachable generation before releasing anything. Verify newly written data and retain a verified recovery generation until the successor and required inherited data have passed integrity checks. A stalled verifier must defer retirement and surface pressure.
3. Preserve journal hash continuity, ordered head history, tombstones, edge identity, compact retry receipts and exact replay. Inject interrupted staging, damaged parent and leaf chunks, an invalid digest, older-reader access, competing collectors and a crash on either side of publication. Verify independent backup recovery and an append after restore. Require a compatible reader rollout before any new writer format.

**Proposed engineering screen.** At matched inputs and byte sizes, keep last-quarter median segment time within 25% of the first quarter, with no rising debt or missed validation. Require an hour at 20/s without a queue or lifecycle failure before retrying the high-rate qualification. This is an intermediate test. The 10× release criteria still apply.

## 3. Reduce publication cost and cold reads

[Online builds](../src/amos/index_service.py) now produce coherent generations. The standard hour published 569 times, roughly once every 6.3 seconds. A fingerprint change can cause fresh encoding on the next read. The short frame and page regressions warrant testing that explanation separately from other policy work.

- Measure input extraction, interprocess transfer, matrix and solver time, publication, cache invalidations, first-read encoding and steady-state reuse by generation.
- Experiment with coalescing small updates under a deadline. Start early enough to include observed high-percentile build time, retries and a safety margin inside the 30-second limit. Use one outstanding build per store. Prioritize visibility and deletion invalidation. Never serve a stale prohibited result to meet the latency target.
- Compare demand-driven encoding with a bounded warmup of recently requested vectors keyed by store, content, processor and exact model generation. Cancel warmup on drift, queued foreground work or a recovery lease. Preserve authorization at read time.
- If input capture dominates, send a compact deterministic representation of pinned document and term IDs. If solving dominates, measure a persistent isolated worker with process lifetime and memory limits. Check deterministic ordering and parity on near ties, Unicode, new terms, edits, deletions, large inputs and repeated restarts.
- Require the 20 recall cases and 22 pages to match and extend coverage to contradiction, mandatory evidence, supersession, active deletion and noisy-project cases. Compare cold and warm p95 and p99 at equal load. Track how long each new write takes to become searchable.

## 4. Shorten the durable write path

**Measure the serial floor first.** Repeat small, 64 KiB and multi-MiB writes through the direct API, loopback HTTP and the complete client adapter at low load and under sustained traffic. Attribute time to payload conversion, canonical hashing, validation, indexing, SQL and acknowledgment. Include duplicates, conflicting keys and partial replies.

- In [capture](../src/amos/mutations_service.py) and [memory transactions](../src/amos/continuity_service.py), use profiles to remove remaining duplicate conversions and database reads. Prepare immutable material outside the writer with final validation inside. Keep event and payload digests, head comparison, feedback and receipt semantics byte-compatible. Measure actual writer hold separately from writer wait.
- In the client's project store, test retaining the guarded snapshot from `load` through `_commit` to avoid the second work lookup. Fetch distinct definition and configuration references once per operation. Bind reuse to principal, scope, series, version, digest and policy. Preserve feedback and fail closed if permission or head changes. The previous seven-versus-eight exchange experiment saved little elapsed time, so verify a measurable benefit before expanding the protocol.
- If round trips still dominate complete saves, prototype a capability-negotiated project commit carrying staged immutable evidence and the expected head. Reconcile replay of the same project key, evidence references, learning change and final receipt under timeout. Keep the existing client path for older peers. Check crash recovery between the AMOS commit and the local scheduling index update.
- If durable commit or writer admission dominates, compare a bounded queue of independent writes grouped into one SQLite transaction, with per-operation failure isolation, deadline handling, ordered head checks, fairness and immediate dispatch at low load. Acknowledge only after the enclosing transaction commits. Test rollback, duplicate requests and process exit before and after commit. Reject the experiment if waiting to form groups worsens tail latency.
- If transport alone still exceeds budget, benchmark a compatible local transport. If the storage-only floor exceeds budget after those changes, compare alternative storage engines on a generated replica with identical durability, atomicity and restore tests. Do not change durability, omit feedback, acknowledge early or count a batch as a single cheap request.

## 5. Requalify and decide

| Stage | Required evidence before advancing |
|---|---|
| Each isolated change | Branch-only flag, functional and differential tests, repeated short fixtures, measured benefit in the targeted phase, no quality loss or new tail regression |
| Endurance | Both 10/s one-hour mixes, then the six-class hour at 20/s. Include policy rollover, receipt eligibility, an idle interval and a restart. Report first and last 15-minute distributions, backlog slopes, retention and disk growth |
| Rate and latency | Repeat the 60/s fixture and 100/s stress case. Find R₀ on a dedicated host and volume. Alternate control and candidate order for three independent matched pairs. Run each for at least one hour and 1,000 observations per class. Require every pair to pass |
| Combined growth | Run a 24-hour soak at the qualified target with scaled records, payloads, concurrent starts, uneven tenants and representative project lifetimes. Check the accelerated policy separately. Size the volume from measured bytes per operation, WAL, temporary data, backup and restore space. Replace the local 8 GiB test guard only with a verified isolated capacity budget |
| Review | Independently restore a backup, replay exact evidence, feedback and retries, compare model quality, verify rollback including writes after the backup, record migration locks and peak disk use. Present results for an explicit production decision |

Keep all experiments on isolated side branches and private fixtures. A stopped or mismatched trial remains a failure. If any class misses its target, report that class, the measured floor and the next experiment. Do not claim an overall speedup from the passing classes alone.
