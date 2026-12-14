# AMOS scale trial on codex/amos-10x

14 December 2026 · Development only · **Hold promotion**

The 80-record frame trial improved caller p95 from **1,835.739 ms to 36.996 ms** while completing **0.5 and 6.0 requests/s**, respectively. This is a 49.6× p95 improvement at 12× the paced rate. Both samples lasted about 48 seconds. They establish a useful short-run result. Neither sample establishes sustainable capacity.

## What the evidence supports

The mixed trial included one standard frame, one scoped frame, one packet, one evidence capture, one project transition, one frame followed by a trace write and a page read, and two exact reads per eight arrivals. Four clients used the real Jev HTTP client on a private loopback port. Arrivals followed the clock independently of prior completions. The baseline attempted 32 operations at 0.5/s. The branch attempted 320 at 5/s.

| Mixed operation | Baseline n | Branch n | Baseline p95 ms | Branch p95 ms | Ratio |
| --- | ---: | ---: | ---: | ---: | ---: |
| Standard frame | 4 | 40 | 1,858.929 | 47.281 | 39.3× |
| Scoped frame | 4 | 40 | 189.275 | 9.991 | 18.9× |
| Associative packet | 4 | 40 | 474.737 | 32.555 | 14.6× |
| Frame, trace and page | 4 | 40 | 13,714.626 | 100.130 | 137.0× |
| Exact atom | 8 | 80 | 116.592 | 2.690 | 43.3× |
| Evidence capture | 4 | 40 | 1.956 | 1.863 | **1.05×** |
| Project transition | 4 | 40 | 22.960 | 4.528 | **5.07×** |

All 352 operations completed. Four baseline page loads needed new frames. The branch needed no refresh. Both stores ended with 300 latent tokens. Replay and journal validation passed. All 12 baseline and 120 branch write checks passed after restart, along with feedback membership checks for the returned packet and frame IDs. The branch still had 27 term changes awaiting publication after shutdown.

**The mixed gate failed.** The baseline fell behind its offered load and completed only 0.423/s. The branch reached 5/s, but the apparent 11.83× ratio uses an overloaded denominator. With only four baseline observations in most classes, p95 is the maximum. These are diagnostics. We do not have a validated maximum sustainable baseline rate. Exact reads also benefit from less queueing behind large operations.

### Checks on the weak spots

- **Short writes.** In a separate 20/s test of 40 operations each for exact reads, evidence captures and transactions, both builds completed 120/120. Exact p95 went from 2.787 to 2.061 ms, capture from 1.866 to 1.651 ms, and transaction from 9.568 to 7.731 ms. HTTP exchanges fell from 200 to 120 and aggregate request and response body bytes from 1,977,829 to 562,850. These smaller gains are the better indication of isolated write performance.
- **Maintenance.** An early branch stress run saw frame p95 of 4,831 ms. Moving the deterministic eigensolver into a separate process for large background builds and bounding HTTP reuse brought this to 51.187 ms in a 330-operation repeat with 13 worker passes. The server and client used about 6.9 CPU seconds and the worker processes used 21.5. All 450 feedback-bearing reads mapped to 218 durable IDs. The 90 write checks passed. Before the explicit drain there were 16 eligible idempotency rows and 15 eligible events. After waiting for the age threshold and running a policy tick there were zero and one. This demonstrates catch-up after traffic stops. A sustained drain under load still needs proving.
- **Ten times the record count.** In the 800-record, 160-operation mixed test at 5 offered/s, frame p95 reached 201 ms and page p95 reached 242 ms. There were no failures or missing sampled receipts. This 32-second test had no scheduled maintenance tick.
- **Larger payloads.** At 240 records with 512 synthetic observation words each, the original branch packet representation exhausted all ten packet budgets. An opt-in empty-result fallback removed a redundant payload copy while retaining the exact top-level payload and text. All 40 repeat operations passed with unchanged budgets. The ten packet requests used this fallback. Frame p95 reached 1,393 ms with only ten samples, including cold start. Treat this newly returned content as a deliberate coverage change requiring separate evaluation.

### Why capacity and journal settings matter

Each of these trials offered 165 operations at 5/s with 800 seeded records. The mix added exact record and evidence batches and workspace compilation. Background maintenance was requested every five seconds, with a minimum of eight eligible events per segment. The last column counts eligible events beyond the eight-event retained tail after one explicit drain tick. The initial journal includes the seed writes. The combined limit applies to active and proposed records together.

| Combined limit | Active limit | Events per segment | Seeds still active | Successful operations | Frame p95 ms | Eligible events after drain |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | 256 | 64 | 352 | 127 | 565.9 | 569 |
| 256 | 1024 | 64 | 320 | 127 | 563.1 | 570 |
| 256 | 1024 | 256 | 320 | 127 | 549.7 | 6 |
| 1024 | 1024 | 64 | 800 | 165 | 553.3 | 492 |
| 1024 | 1024 | 256 | 800 | 165 | 571.7 | 4 |

The first three rows each missed 25 exact reads and 13 batches because records were archived. Raising only the active limit left the combined cap in force. A larger journal batch fixed the backlog independently of archival. The last row passed all 45 commit checks and retained all 114 unique receipt IDs across 226 feedback-bearing reads. All 800 seeds stayed active. No read was widened to include archived content. Both limits of 1,024 and the 256-event batch were **test settings only**. Sizing a real installation also requires budgeting for protected heads, proposed atoms and growth.

Even that last run had a 571.7 ms frame p95, an 830.9 ms packet p95, a 39.7 ms capture p95 and a 41.0 ms transaction p95. There were 15 samples in each of these classes. The last model was 27 term changes behind at shutdown. An explicit catch-up rebuild took 5.96 seconds. The backlog dropped to zero term changes and four eligible journal events remained below the minimum batch size. These timings still require load and recovery qualification.

## Branch and safety boundaries

AMOS implementation `6e6d5bd` started at `3c0c326` and Cogito-Jev at `36caaa0`. Pair this branch with Cogito-Jev `29d94a0`. The checkouts are separate worktrees. Existing primary checkout edits were excluded. Tests used generated inputs and temporary file-backed SQLite databases. There was no production traffic, database copy, service restart, configuration change or rollout.

The server and real Jev client ran on the same host with loopback HTTP and four client threads. Test processes used reduced CPU priority. Other activity, including isolated test suites, can affect timing. Python was 3.12.2. The private databases used WAL and synchronous NORMAL on both builds. The standard frame and page limits were 4,000 tokens each and the packet limit was 6,000. A logical attempt starts at its scheduled arrival and includes retries, client waits and page refreshes. The 30-second limit counts late completions as failures. The generator stops if pending operations exceed its deadline window or free temporary space drops below 1 GiB. p50, p95 and p99 use nearest ranks. Rate is successful completions divided by the longer of scheduled duration or actual elapsed time.

The generated fixture has eight project labels. Increasing the atom count scales records per project. It does not recreate a production-sized history, record distribution or project count. CPU time covers the load generator and server, with completed solver processes reported separately. Peak resident memory includes fixture preparation. Writer timing includes server connection startup. Cache and backlog values are diagnostics. A repeated packet ID can serve multiple eligible reads. A durable ID check alone cannot prove the quality of subsequent learning.

## Implementation and compatibility

- Exact supersession checks start from matching indexed edges. Triggers maintain token statistics and project aliases transactionally. Scoped discovery uses a deterministic recency tie-break. Candidate representations are memoized inside a pinned read and shared by model and content fingerprint. Frame packing uses byte bounds, lazy variants and final canonical validation.
- Each published model freezes document count, frequencies and latent vectors together. An older store cannot supply its original document frequencies. The migration freezes the available inputs and an explicit rebuild is needed before comparison. While a background build is running, append-only term growth can publish an intermediate model at its actual input revision, flagged stale. Competing removals or replacement publications reject a stale build. Current visibility checks still run. CPU-intensive background solves use a short-lived local Python subprocess and the same deterministic arithmetic.
- A successful feedback-bearing read persists compact membership even if cache insertion is skipped. Expired writer tickets are removed safely. Writer and SQLite lock admission check the remaining deadline. Once a mutation starts, reconcile a lost reply with the same key. The Jev branch uses an opt-in compact receipt and stores it with the head change in one transaction containing two journal events. The old full-response path remains available. Legacy retries require an exact request digest. Changed inputs must fail closed.
- Jev uses coherent head and payload reads, splits oversized exact batches, bounds evidence caches and reuses explicitly pooled connections. Each successful sub-batch has its own revision. Use a single successful canonical request when the whole set must share a revision. Closed non-project goals explicitly allow archival. No existing goals were bulk-converted. An opt-in page reload accepts at most 64 unbroken evidence-only advances with the same visible sources, versions and relationships. All other changes require a refresh or an explicit stale result.
- The server retains four request services and two heavy lanes. It bounds client connections to 64, requests to 32 MiB, responses to 64 MiB and pooled idle time to five seconds. Oversized multi-record reads can split at a 16 MiB visible-data threshold. Single records still face the hard HTTP limit. The final JSON response limit is checked after serialization. Memory pressure from large simultaneous bodies needs separate measurement.
- Cleanup uses an indexed pending set, byte-limited batches and independent queue age and byte checks. The new journal writer stages content-addressed chunks with 2 MiB decoded parts, verifies them before publication and pins the prior snapshot and necessary tail under normal policy. The reader supports the old format. The new snapshot still materializes logical replay state in memory. Compressed byte totals for separate snapshots can count shared chunks more than once.

## Verification

The final AMOS suite passed 329 tests. The broader Jev run passed 4,021 with two skips, one expected failure and one deselection. The deselected calendar test invokes a production worker interpreter via a hard-coded path. The broad run preceded the last transport and payload revisions. A fresh 112-test client and Jev subset passed on the final paired code. The comparison of pinned inputs matched 20 cases and 22 page loads, including ranking, Unicode budgets, hidden content and corrections. This comparison exercises the existing packet shape. The compact empty-packet path has separate regression and load tests.

Recovery tests interrupted publication, damaged a replacement snapshot, reconstructed it from a v1 predecessor and retained events, checked the live tail, reopened the repaired copy and appended more data. Tests also exercise archived transaction retries, missing legacy receipts, changed inputs, durable feedback under contention, restart, vector eviction, archive and reopen, deadlines and stale pages. A shared chunk damaged in both generations still needs an independent backup. The recovery method is for an offline copy. There is no automatic in-place repair on startup.

## Reproduction

Use a disposable checkout of the AMOS branch with its paired Jev worktree as a sibling. The examples use source archives for the original versions. The load command accepts neither a database path nor a server URL. The trial JSON files in [the results directory](../benchmarks/results/scale-trial/) contain the recorded parameters and aggregate metrics. Files named `base-*` use the original code. `new-stress`, `final-large` and `final-denser` are earlier diagnostic branch runs with fewer counters and elapsed-time rate accounting. `revised-*` and `stress-800*` include the instrumented comparisons. `stress-800-both` varies the active limit and journal batch, `stress-800-hot` adjusts both record limits, and `stress-800-tuned` applies all three. Missing switches in earlier runs use the defaults. The stress fixture uses an accelerated schedule independent of service defaults.

```bash
set -eu
work=$(mktemp -d)
mkdir "$work/amos" "$work/jev"
git archive 3c0c326 src | tar -x -C "$work/amos"
git -C ../cogito-jev archive 36caaa0 src | tar -x -C "$work/jev"
export TMPDIR="$work" PYTHONDONTWRITEBYTECODE=1
export COGITO_AMOS_CHECKOUT="$PWD" PYTHONPATH="$PWD/src:$PWD/../cogito-jev/src"
python -B -m pytest -q -p no:cacheprovider
python -B benchmarks/check_recall.py "$work/amos"
COGITO_AMOS_CHECKOUT="$work/amos" PYTHONPATH="$work/amos/src:$work/jev/src" \
  nice -n 12 python -B benchmarks/project_load.py --atoms 80 --words 64 \
  --calls 32 --rate 0.5 > "$work/base.json"
nice -n 12 python -B benchmarks/project_load.py --atoms 80 --words 64 \
  --calls 320 --rate 5 > "$work/candidate.json"
mix=exact,frame,packet,capture,scoped,exact,transition,page,evidence,batch,workspace
nice -n 12 python -B benchmarks/project_load.py --atoms 800 --words 64 \
  --calls 165 --rate 5 --stress --mix "$mix" --active-limit 1024 --hot-limit 1024 \
  --segment-events 256 > "$work/large.json"
python -B benchmarks/check_load.py "$work/base.json" "$work/candidate.json"
```

The last command should exit 1 for these short runs. The pair check requires an hour per trial, 100 samples per class, at least 99% of offered rate, no failed operations, no invalid receipts, no p99 regression, at least 10× completed throughput and at least 10× p95 improvement for each class. These sample and pacing thresholds are proposed screening criteria. Passing one pair cannot authorize rollout.

## Before a production review

1. Profile the remaining write budget at the transport, evidence serialization, feedback and durable commit boundaries. In this mixed sample a tenfold capture improvement would require about 0.196 ms end to end. Preserve receipts, acknowledgement semantics and durability. A useful comparison should also measure full project time separately from provider calls.
2. Size the active set and maintenance throughput from the target project distribution. Include a noisy project, concurrent project starts, protected and closed heads, large evidence, deeper histories and pressure. Verify quality against known answers, contradictions and mandatory evidence. Compare cold and warm paths at the same load. Keep the branch defaults separate from any proposed configuration changes.
3. Use a dedicated host and volume for a representative sanitized copy. The earlier review estimated about 60 GiB for the source and 600 GiB for proportional byte growth before backups, WAL and temporary space. Measure migration locks and disk peaks, recovery time, publication age, queue slopes and WAL behavior. Rehearse rollback on an independent backup with verified evidence, feedback and idempotency. No production-sized migration or restore has been performed.
4. Find the highest sustainable matched baseline meeting class limits, then run three independent one-hour trials at 10× that rate and a 24-hour soak with simultaneous growth. The short tests already miss release criteria. Those long tests and any production shadowing remain pending.
5. Deploy the compatible AMOS reader before a Jev client using new request fields. Keep the old writer format during initial compatibility checks and verify the setting on a disposable copy. Old binaries cannot read v2 journal data. Reverting the writer flag alone cannot downgrade existing chunks. Keep a verified pre-upgrade copy and an explicit plan to preserve any subsequent writes. Do not direct a prior reader at a migrated store.
