# Sustained writes, model publication and journal maintenance

14 December 2026 · Local `codex/amos-10x` branches

> **Historical trial.** Later builds added bounded policy work and journal partitioning. See [server profiles](operations.md#choose-a-server-profile).

Continuous maintenance closed the backlog in the 60/s repeat. It also kept publishing during the failed 100/s large-data soak. The price was higher caller latency, and the soak stopped early. There is still no qualifying control rate or evidence for a 10× release.

## What changed

AMOS `6537b95` and `0807713` build on `a8f8be6`. The client remained at `bc69e92`. The server option `--continuous-maintenance` defaults to off. The equivalent constructor option is `continuous_maintenance=True`. It starts three [workers](../src/amos/workers.py) on separate file-backed SQLite connections. The ordinary policy still handles lifecycle, text repair, stale index pruning, forced work and pressure rules. A disabled policy and a foreground recovery lease both block new work. The workers recheck admission and policy when publishing. A rejected journal pass can leave unreferenced staged chunks for subsequent collection.

- **Model publication.** Read frequencies, token rows, configuration and revision from a pinned view. Release the reader before computing the matrix and vectors in an isolated process for large background builds. Encode the vectors before taking the writer. Publish a complete generation at its actual input revision. If appends or a validated head replacement intervened, mark it stale and continue from newer inputs. The term count and epoch must account for all removals. Other removals, visibility changes, edits, deletion, a changed policy or another publication invalidate the attempt. The [implementation](../src/amos/index_service.py) keeps existing deadlines and arithmetic.
- **Journal.** Extend verified v2 snapshots with ordered map updates for append and head-replacement events. Validate inherited chunks, preserve known edge IDs and fall back to a full snapshot for edits, deletions and unsupported events, or after 128 extensions. Stage up to 32 chunks or 2 MiB per batch. A single local compactor publishes only after rechecking the segment and snapshot boundary. Keep the configured live tail and at least two recovery generations. Revalidating inherited chunks and periodically rebuilding the full state still cost more as history grows.
- **Retry receipts.** Compact eligible responses in bounded batches with the configured age and conditional updates. The opt-in workers can perform storage work under active traffic with the default `idle_or_pressure` trigger. They leave explicit idle-only cleanup to the scheduled policy. They never shorten the age to the pressure setting.
- **Observation.** `/v1/health/capacity` reports worker counts, errors, deferrals and timings. Model readiness includes the input and publication times, revision and unpublished term changes. An intermediate publication increments both the completed and stale counters. The [driver](../benchmarks/project_load.py) samples live work and records automatic catch-up separately.

## Matched write workload

Four callers share an equally weighted mix of exact reads, full captures, client puts, new projects, head advances and full project saves, with 80 beliefs and 64 observation words each. The rate is the total offered operations per second. Scheduled latency includes queuing, retries and decoding. All databases, listeners and client workflow indexes were disposable. Runs used loopback only and reduced CPU priority. Several ran concurrently on the same host, so differences in the tails need replication on dedicated hardware. No production service, production data, deployment or external provider was involved.

The first two rows compare the same build at the 40-second sample. The next two compare 6,000-call runs at the end of traffic. The [earlier result](../benchmarks/results/write-latency/sample-default.json) has shutdown counters only.

| At 60/s | Published revision | Pending term changes | Live journal events |
|---|---:|---:|---:|
| Workers off, 40 s | 80 | 26,392 | 3,777 |
| Workers on, 40 s | 2,994 | 5,695 | 200 |
| Previous branch, 100 s | 80 | 66,268 | 8,787 |
| Workers on, 100 s | 8,303 | 7,212 | 483 |
| Workers on, 8.05 s after last request | 9,299 | 0 | 128 |

With the workers on, 15 model publications and 8,816 compacted journal events were visible under load. Sampled input age peaked at 12 seconds, and the oldest journal event in an eligible batch reached 5 seconds. All 5,000 writes and 1,000 tracked feedback IDs verified on reopen. The 300 latent vectors and 80 active seeds survived. The peak was eight uncollected calls, above the four-client release limit. Advance p95 moved from 9.77 to 11.41 ms and full-save p95 from 14.66 to 20.98 ms. Full-save p99 rose from 22.41 to 44.89 ms.

With the workers off, sustained lag stopped the run at 40 seconds. Scheduled policy later caught up the model, archived all 80 seeds and left 3,274 live events after the 30-second observation window. All 2,000 submitted writes verified. This shorter run cannot provide a matched latency comparison.

## Extended qualification

No control produced a sustainable baseline. The original pair at 0.5, 1, 2 and 10/s stopped after 38, 75, 130 and 650 calls. It had zero latent vectors on reopen in all four cases. Missing feedback IDs were 0, 1, 1 and 8 respectively. Each control was paired with a tenfold offered rate for screening. **All four comparisons failed.** The checker suppresses both throughput and latency ratios. This is a rate sweep with early stops. It cannot establish three repeatable one-hour pairs at a qualified rate.

| Offered/s | Elapsed | Completed/s | Checked writes | Save p95 ms | Peak uncollected | Publications during traffic | Max model input age | Automatic catch-up |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 5 | 5m 05s | 4.987 | 1,270 | 17.14 | 1 | 44 | 16 s | 8.90 s |
| 10 | 60m 01s | 9.999 | 30,005 | 48.15 | 11 | 569 | 14 s | 21.14 s |
| 20 | 33m 55s | 19.998 | 33,916 | 122.83 | 25 | 319 | 15 s | 10.64 s |
| 100 | 4m 26s | 99.576 | 22,083 | 575.41 | 168 | 40 | 14 s | 7.92 s |

Each candidate verified all submitted writes and tracked feedback IDs on reopen. All journal and replay checks passed, and all four kept 300 latent vectors. Publication and journal progress alone do not qualify a run.

- **5/s.** Policy archived 68 seeds during traffic. Four exact reads returned an archived omission. No request was widened to include archived data.
- **10/s.** All 36,006 operations completed with 6,001 tracked feedback IDs. At the end of traffic all 80 seeds were active, 1,319 term changes remained and the journal was compacted through revision 55,127 of 55,377. During catch-up the normal lifecycle policy archived all 80 seeds. The final model reached revision 55,418, leaving 163 live events. Both the queue and retention checks failed. Full-save p99 was 488.73 ms. The workload creates a new protected project head every sixth request, far beyond the default 256-record active and combined targets over an hour.
- **20/s and 100/s.** Both stopped after three consecutive backlog samples. At 20/s the last three samples had 21, 18 and 22 uncollected calls. At 100/s they had 5, 40 and 155. Save p99 was 660 ms and 1,299 ms respectively. All seeds remained active. Sampled peak WAL sizes were 58.8 and 80.3 MiB.
- **History growth.** At 10/s, the median most recent compaction duration in five-second samples rose from 110 ms over the first 15 minutes to 257 ms over the last 15. At 20/s the corresponding medians for the first two quarters of an hour were 147 and 254 ms. These are sampled worker times and do not measure writer occupancy. Earlier exploratory runs also failed, with archiving at 125 seconds at 10/s and backlog at 3,025 seconds at 20/s followed by archiving. Timing and policy outcomes vary across runs.

**Existing projects only.** A separate one-hour diagnostic at 10/s removed the new-project operation and updated eight existing projects. It completed all 36,006 calls, verified 28,804 writes and 7,202 feedback IDs and retained all 80 active seeds through reopen. The model published 579 times during traffic with peak input age of 17 seconds. The journal reached revision 51,872 of 52,015. Automatic catch-up took 7.99 seconds. Advance p95 was 18.22 ms, full-save p95 was 24.92 ms and full-save p99 was 281.50 ms. Peak uncollected calls reached eight, still above four. The changed mix and different histories make this a diagnostic comparison. It shows that stalls also occur without new project creation.

**Interpretation.** The strict gate permits at most four uncollected calls at any point. This measure counts arrival-ordered futures and can include completions waiting on an earlier call. It is separate from the SQLite writer queue. The driver stops after three consecutive five-second samples above four or with maintenance age above 30 seconds. It also stops on a detected failed call, missing receipt, worker error, seed change or loss of latent vectors. After traffic, workers have up to 30 seconds without a manual tick. Catch-up requires zero pending terms, a nonempty latent model, no eligible idempotency rows and fewer live events than the retained tail plus the minimum segment size. A successful catch-up can still fail the separate seed retention check. The default one-hour receipt retention means the accelerated run provides most of the evidence for receipt compaction.

## Combined growth and retrieval

The planned 24-hour challenge used 800 seed records with 640 observation words each, 160-byte client put values, the same six operations at 100/s, and accelerated storage policy. This increases both record count and words per record tenfold. Both active and combined limits were 2,048 for this test only. Segments held up to 256 events, with an eight-event minimum and tail. Receipt age and requested policy intervals were five seconds. The 100/s challenge is a stress rate because no control qualified.

| AMOS | Stop sample | Writes verified | Peak uncollected | Full-save p95 | Automatic catch-up |
|---|---:|---:|---:|---:|---:|
| `6537b95` | 15 s | 1,250 | 218 | 2,053 ms | 9.21 s |
| `0807713` | 50 s | 4,166 | 149 | 1,390 ms | 14.89 s |

**Both attempts failed from client backlog.** The second completed 5,000 calls at 97.05/s. The last three five-second samples had 59, 85 and 141 uncollected requests. The model published five times during traffic. Peak sampled input age was 18 seconds. Journal compaction reached revision 8,192 of 8,495 before the automatic window, and the final live tail was eight. All 800 records stayed active, all 300 latent vectors survived and all 834 tracked receipts were present on reopen. Neither attempt establishes durability, resource growth or latency over 24 hours.

An instrumented diagnostic at 20/s on the larger data showed writes spending up to hundreds of milliseconds inside transactions during the first matrix build. The ordinary policy also spent substantial time listing atoms across reference checks, SMP analysis, stewardship, distillation and decay. The isolated matrix build preserved arithmetic and reduced the initial stall in the retry. The runs ended at different times. They cannot isolate the cause of later stalls.

A separate 320-call read-heavy repeat at 5/s passed 120 write checks and retained 240 tracked feedback IDs. Frame, page and packet p95 were 98.69, 113.28 and 41.83 ms respectively, versus 46.33, 54.57 and 37.64 ms in the [previous trial](amos-write-latency.md). There were only 40 samples for each of these classes. Remeasure on an isolated machine and separate the first read after a model change from warm reads.

## Correctness, rollback and next steps

The AMOS suite passed 373 tests, and the paired client and project subset passed 62. The pinned recall differential against the original matched 20 cases and 22 pages. [Failure tests](../tests/test_continuous_maintenance.py) cover head changes during publication, visibility and deletion races, loss of admission, competing publication, worker shutdown, corruption and recovery, and the transition across the 128-extension limit. An independent SQLite backup taken at revision 24 after seven extensions reopened on the preceding side branch, advanced to 26 and advanced again on this branch to 28. Both preserved the published fingerprint, feedback, old and new receipts, chain and replay.

For rollback, stop new arrivals, let active requests finish and restart without `--continuous-maintenance`. Keep the database and WAL together. Switching off the workers leaves existing v2 snapshots intact. Use the current recovery code for damaged incremental manifests. The preceding side branch can read intact v2 extensions. Original pre-v2 binaries require a verified compatible backup and reconciliation of later writes. Production-sized migration, failure recovery and restore remain untested.

Before promotion, profile periodic policy scans, full journal folds and cold reads after publication on dedicated hardware with representative project sizes. Measure writer hold time and end-to-end latency through several policy intervals as history grows. Size retention for protected heads and active records without changing visibility to pass a benchmark. Establish a control that retains feedback and latent retrieval, then repeat three matched hours and a combined 24-hour soak. No deployment or production setting changed.

The [next performance plan](amos-next-performance-plan.md) separates history growth, policy, cold reads and per-write costs.

## Reproduce

The [recorded trials](../benchmarks/results/sustained-maintenance/) contain aggregate measurements and live samples. `control*` used archived AMOS `3c0c326` and client `36caaa0` sources with the same driver. The `candidate*` files use `0807713` and `bc69e92`. `pairs.json` records each [gate](../benchmarks/check_load.py) result. `hour10`, `hour20` and `soak-large` are exploratory runs launched before the matrix change. `soak-retry` is the final attempt. The existing-project diagnostic removes project creation and leaves the same four callers, four advance projects and four save projects.

Start in AMOS and set `CLIENT_ROOT` to the [client checkout](../benchmarks/README.md#project-workloads). The commands below select the new workers explicitly. They run against generated, disposable fixtures and can take hours. For control trials, point the two environment paths at the archived source pair, remove `--continuous-maintenance` and `--settle-seconds 30`, and schedule at least 6,000 arrivals and an hour of traffic. For the disabled comparison keep the new sources and the settlement option, removing only `--continuous-maintenance`.

```bash
set -eu
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks"
mix=exact,capture,put,transition,advance,save
run_trial() {
    nice -n 15 python -B benchmarks/project_load.py --clients 4 --sample-seconds 5 \
        --continuous-maintenance --settle-seconds 30 --stop-on-failure "$@"
}
run_trial --atoms 80 --words 64 --mix "$mix" --rate 60 --calls 6000
for rate in 5 10 20 100
do
    run_trial --atoms 80 --words 64 --mix "$mix" --rate "$rate" --calls "$((rate*3600+6))"
done
run_trial --atoms 80 --words 64 --mix exact,capture,put,advance,save --rate 10 --calls 36006
run_trial --atoms 800 --words 640 --mix "$mix" --rate 100 --calls 8640006 \
    --stress --active-limit 2048 --hot-limit 2048 --segment-events 256 --value-bytes 160
run_trial --atoms 80 --words 64 --rate 5 --calls 320
```

The driver checks for 8 GiB of free space and stops near an 8 GiB database footprint per fixture. This local guard would also limit a successful full-day run. A future qualification host needs an explicit measured space budget for the intended duration, including WAL, backups and recovery.
