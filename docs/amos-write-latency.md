# AMOS write latency trial

14 December 2026 · Local development only

> **Historical trial.** For current retry and capture behavior, see [atomic writes and retries](developer-guide.md#atomic-writes-and-retries).

**The repeated 40 ms HTTP delay is fixed.** Creating a project and advancing one now have separate tests. In three 1,000-update runs, warm p95 fell from 56.89–57.00 ms on the previous side branch to 8.35–8.46 ms. The original implementation took 18.22 ms in a separate 1,000-update control. The branch recovers its earlier regression and improves on the original. It still misses the 10× release goal.

## Revisions and isolation

| Pair | AMOS | Client |
|---|---|---|
| Original control | `3c0c326` | `36caaa0` |
| Previous side branch | `74dbbfe` | `29d94a0` |
| Revised write implementation | `2a1800d` | `bc69e92` |

Both worktrees are on `codex/amos-10x`. The tests used archived sources for controls, generated data, private loopback listeners, file-backed SQLite databases in temporary directories and reduced CPU priority. WAL, synchronous NORMAL and SQLite automatic checkpoints stayed enabled. There were no production requests, production database copies, deployment changes or external provider calls.

## What changed

- AMOS enables `TCP_NODELAY` on accepted HTTP sockets. The [transport comparison](../benchmarks/write_probe.py) alternated fresh and reused connections to the same exact work record. Reused response body p95 fell from 41.47 ms with split writes to 0.054, 0.053 and 0.066 ms across three runs with the new setting. An 8 KiB buffer also met the 1 ms goal. Socket configuration preserves normal response handling, including I/O timeouts. The server can close selected routes through `CLOSE_AFTER_PATHS`.
- The client uses a separate four-connection pool for keyed captures and receipt-producing transactions. The calls inside a project commit share a request ID and deadline, including pool waits and retries. Partial replies discard the connection. A transport retry sends the same bytes and key. A timeout leaves the outcome uncertain and the caller can reconcile by replaying the original operation.
- The client reuses a project snapshot during commit when the server advertises support and the client, principal, scope, series, reference and version match. AMOS checks visibility and payload digest against the row selected by the final head compare-and-swap. It records exact-read feedback in the same transaction. The client falls back to its regular exact read on uncertainty. Traced saves at p95 used seven HTTP exchanges versus eight with reuse disabled. This alone produced no clear total p95 gain.
- The server prepares canonical capture bytes and request hashes before writer admission, reuses serialized data for journal and evidence insertion, and indexes each successor once when its model is unchanged. The transaction retries preparation under the writer if the model changed. Both linked events, projections, durable receipts and the head still commit atomically.
- Callers needing only the evidence ID can send `X-AMOS-Capture-Receipt: amos.capture-receipt.v1`. This small response also supplies the event ID, checksum and revision. The client requests it for `AmosMemory.put`. The format stays outside the mutation digest. An older server can return a full response. A full retry can recover the original response from a retained event. Once the event is pruned the existing compact-reference contract applies.
- An **optional** early checkpoint worker uses PASSIVE on a dedicated connection. Set `--checkpoint-every 20` on an isolated server to try it. It coalesces writer admissions and reports attempts, incomplete work and errors in capacity health. The default is off. It improved some tails but increased I/O frequency and did not fix sustained maintenance debt.

## Measurements

### Warm and scheduled writes

The [warm probe](../benchmarks/write_probe.py) alternated a new project with the next revision of one existing project. It used 80 beliefs, 64 observation words, a rebuilt model, three warmups and one caller with the expected head in hand. Two of 3,000 revised updates exceeded 35 ms, versus all 3,000 on the previous branch. Every version check, journal check and replay passed. The previous warm control ran as an inline version of this probe.

The [scheduled test](../benchmarks/project_load.py) used four client threads and a fixed six-operation mix. All rates below are logical operations per second, including reads. Latency starts at scheduled arrival and includes client queueing, retries and decoding. The full save exercises `ProjectRecords.load` and `commit`, a private client workflow index, staged evidence and a learning change every fifth version. It uses synthetic project state without external work or live account data.

At 30 offered/s for 1,200 operations, each row below has 200 observations per build. Values are nearest-rank p95 in milliseconds. The last column uses the optional early checkpoint worker.

| Operation | Original | Previous branch | Revised default | Revised with early checkpoints |
|---|---:|---:|---:|---:|
| Exact read | 5.308 | 2.260 | 2.958 | 2.926 |
| Full evidence capture | 1.879 | 1.855 | 1.687 | 1.821 |
| Client evidence put | 1.818 | 3.669 | 1.708 | 1.768 |
| Create project | 13.015 | 8.083 | 4.707 | 4.401 |
| Advance project | 16.501 | 48.754 | 8.875 | 6.210 |
| Full project save | 32.415 | 154.444 | 17.294 | 14.587 |

All four runs verified 1,000 writes after reopening. The previous branch completed 29.91/s. The others reached 30/s. Exact-read p99 rose from 2.54 ms on the previous branch to 5.74 ms by default. Client put p99 was 6.13 ms versus the original 2.02 ms. These are open regressions. Other isolated tests overlapped some runs on this shared host, and these short samples cannot establish stable tail performance.

### Capture size

For 240 client puts with 64 KiB values at 50/s, p95 went from **12.072 ms on the previous side branch to 2.806 ms on the revision**. With compact responses switched off on the revised build it was 11.048 ms. Total response bodies dropped from 31,849,571 to 95,741 bytes. The evidence and its journal entry remain available.

| 64 KiB trial | Client and server CPU seconds | Total foreground writer hold (ms) | Sampled peak WAL bytes |
|---|---:|---:|---:|
| Previous branch | 1.056 | 604.6 | 4,190,072 |
| Revised with full response | 0.821 | 393.6 | 4,190,072 |
| Revised with compact receipt | 0.513 | 215.7 | 4,194,192 |

All three runs recorded 253 writer admissions including startup. The shorter total writer occupancy did not eliminate outliers. The longest hold rose from 12.5 to 15.4 ms. The sampled WAL peak measures file size, and checkpoint reuse means it cannot establish total bytes written.

In the interleaved microbenchmark, tiny compact capture took 0.332 ms p95 directly and 0.836 ms over HTTP. Even the direct call exceeded the illustrative 0.187 ms budget from the earlier 20/s control. A 2 MiB value produced a 398-byte receipt and 37.97 ms HTTP p95 versus 76.15 ms with the full reply. There were only ten large samples per path. The 64 KiB interleaved trial had heavier commit tails than the paced put test. Keep the two workloads separate.

### Longer mixed trials

Each run scheduled 6,000 operations, with 1,000 per class. The 30/s runs (`lower-*`) ran concurrently on separate fixtures. The 60/s runs (`sample-*`) were sequential. The table shows caller p95 in milliseconds, with the original rows retained to diagnose stalls. The completion rate counts successful client responses before checking retained feedback.

| Build | Offered/s | Completed/s | Create | Advance | Full save | Missing exact-read receipts |
|---|---:|---:|---:|---:|---:|---:|
| Original | 30 | 30.00 | 8,703.28 | 8,685.69 | 8,755.16 | 91 |
| Revised default | 30 | 30.00 | 8.15 | 9.55 | 15.82 | 0 |
| Original | 60 | 56.73 | 11,533.79 | 11,533.64 | 11,549.22 | 101 |
| Revised default | 60 | 60.00 | 8.23 | 9.77 | 14.66 | 0 |
| Revised with early checkpoints | 60 | 60.00 | 4.51 | 5.90 | 13.51 | 0 |

**All five runs verified 5,000 writes each after reopening.** The journal and replay were consistent in every run. Each revised trial also retained all 1,000 tracked feedback IDs. At 60/s the revised default delivered exact reads in 2.44 ms, full captures in 1.64 ms and client puts in 1.53 ms at p95. Advance and full-save p99 were 18.70 and 22.41 ms.

**Neither original run qualifies as a baseline.** The original finished with zero latent vectors in both runs. Its median advance took about 12–13 ms, but stalls pushed p95 into seconds. In original AMOS `3c0c326`, `_flush_deferred_writes` can skip both hot cache and feedback persistence when a writer is busy. That matches the missing IDs, although the trials did not trace individual skips. The [side branch](../src/amos/store.py) retains feedback independently of cache admission. The [pair checker](../benchmarks/check_load.py) withholds speedup ratios when either run fails qualification. It checks the scheduled counts per class and requires a verification record for every write.

**The revised branch also fails qualification.** Its published model still reflected the seed at revision 80. There were 66,383 unpublished term changes at 30/s and 66,268 at 60/s with the default settings. Both runs retained 300 latent vectors. Peak uncollected calls were five and eight respectively, above the four-client limit. This counter includes completed futures waiting for earlier calls to be collected. It does not measure the SQLite queue. The original peaks were 385 and 789. All these runs were shorter than the required hour.

### Where individual slow requests spent their time

The [trace collector](../benchmarks/write_workload.py) joins spans across exchanges belonging to one logical operation. In the intermediate 30/s trace, the slowest save took 18.84 ms, including 5.36 ms in commit, 3.33 ms in writer work and 0.06 ms waiting for the writer. The WAL restarted during this save. In the 800-record stress run, the slowest full capture took 43.87 ms with just 0.01 ms of writer wait and 0.22 ms in commit. Seven garbage collections occurred during it. CPU and collection counters span the process, so the trace does not establish causation.

At 300/s, 1,126 ms of the slowest 1,189 ms save elapsed before a client thread started work. This reflects accumulated demand for the entire service. The same save waited 17.6 ms for the writer. To quantify the benefit of batching, first separate time waiting for workers from the service time that causes this queue to build.

### Pressure, maintenance and retrieval

- With 100/s offered for 18 seconds, early checkpoints and accelerated maintenance, the branch completed 99.97/s. It verified 1,500 writes and all returned feedback IDs checked by the load driver. At shutdown 19,960 term changes awaited publication. Even after a manual rebuild and policy tick, 169 idempotency rows and at least 1,024 journal events were eligible. The queue inspection is capped at 1,024.
- In the intermediate trial with 800 seed records at 30/s, all seeds stayed active and all 750 writes verified. Full-save p95 was 27.09 ms, full capture 20.92 ms and advance 11.64 ms. At least 1,024 eligible journal events still remained after the manual drain. These stress fixtures used active and combined limits of 2,048, a 256-event segment limit and a five-second maintenance schedule.
- At 300/s offered, an intermediate run using default checkpoint settings completed 260.55/s. With early checkpoints and timing enabled a separate run completed 251.03/s. Its save p95 was 1,146 ms. The wait from scheduled arrival to the start of execution alone reached 1,107 ms p95. The per-stage percentiles cannot be summed. The queue grew throughout this stress test. The 10× rate remains unverified.
- All 20 pinned recall cases and 22 page loads matched. The earlier 320-operation mixed workload at 5/s completed with zero failures. Frame p95 was 46.33 ms and page p95 54.57 ms. Packet p95 was 37.64 ms versus the previous 32.56 ms. The small samples and competing test traffic warrant a separate repeat before promotion.

## Correctness and rollback

The final AMOS suite passed **356 tests**. The broad client run passed **4,028**, with two skips, one expected failure and one deselection. The excluded calendar test invokes a hard-coded production interpreter. The broad run started before the last client changes. The final paired client and project subset passed **155 tests**.

The tests cover abrupt process exit immediately before and after commit, lost and partial replies, slow responses, stale pooled sockets, conflicting and duplicate keys, competing advances, model publication during preparation, changed or revoked prior work, archived records, Unicode and numeric serialization, feedback recovery and pinned readers during checkpointing.

A separate rollback exercise created new receipts, compacted the journal and idempotency records, and restored an independent SQLite backup. It ran the previous pair, both mixed-version pairs, then the new pair again. Each stage replayed the same evidence and first transition, advanced the project once and checked journal and replay integrity. The final graph revision was 13. This exercise covers rollback to the previous side branch on a synthetic database. A production-size migration and restoration rehearsal remains outstanding.

For isolated rollback, stop issuing new trials and keep the database and WAL together. Disable the checkpoint experiment with `--checkpoint-every 0`. The client accepts `pooled_writes=False`, `compact_captures=False` and `reuse_project_snapshot=False` independently. Reproducing the original server switches for successor indexing and compact nested captures requires the historical revision. The branch now reuses the prepared index and captures a compact receipt directly. For code rollback use fresh checkouts of the previous pair and a verified backup copy. Reconcile uncertain results using the same keys and original payloads.

## Reproduce

[Recorded trials](../benchmarks/results/write-latency/) contain aggregate timing and verification data. `mix-original` and `mix-prev` are the short controls. `write-final-*` uses the revised default or explicitly configured worker. `tail-*` and `probe-*` are serial probes. `paired-new-*` includes intermediate diagnostics on the write branch, before the final request digest and checkpoint worker changes. Earlier JSON files may omit options subsequently introduced with disabled defaults.

From the AMOS checkout, with the [client checkout](../benchmarks/README.md#project-workloads) in `CLIENT_ROOT`, use the following commands. They only create disposable fixtures. To run the controls, export each pinned revision’s `src` tree into separate temporary directories and point `PYTHONPATH` at that pair while retaining this benchmark driver.

```bash
set -eu
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$PWD/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks"
nice -n 15 python -B benchmarks/write_probe.py --case transitions
nice -n 15 python -B benchmarks/write_probe.py --case transport
nice -n 15 python -B benchmarks/write_probe.py --case captures --value-bytes 65536 --samples 100
nice -n 15 python -B benchmarks/project_load.py --atoms 80 --words 64 --mix put --calls 240 --rate 50 --value-bytes 65536
mix=exact,capture,put,transition,advance,save
nice -n 15 python -B benchmarks/project_load.py --atoms 80 --words 64 --clients 4 --mix "$mix" --calls 6000 --rate 30
nice -n 15 python -B benchmarks/project_load.py --atoms 80 --words 64 --clients 4 --mix "$mix" --calls 1800 --rate 100 \
  --stress --active-limit 2048 --hot-limit 2048 --segment-events 256 --checkpoint-every 20 --write-trace
```

## Recommendation

Next, measure how quickly the model can publish changes and the journal can compact during continuous updates. Track the age and size of both backlogs and verify that they stabilize under traffic. Repeat the tail comparisons on an isolated host. Writer wait was small at moderate load, and the direct capture cost still exceeds the illustrative target. Keep group commit, a storage migration and a new transport out of the default path until a measured bottleneck justifies their complexity.

**The release gate remains closed.** No sustainable baseline R₀ has been established. The failed latency and maintenance checks preclude a 10× claim. The three one-hour qualification pairs with at least 1,000 samples per class and the combined 24-hour soak remain outstanding. There was no deployment or production promotion.
