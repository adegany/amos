# AMOS journal and project write qualification

14 December 2026 · Isolated `codex/amos-10x` worktrees · AMOS `6019f1e` and client `998499d`

> **Historical trial.** The current writer always produces v2. Use the [upgrade procedure](operations.md#upgrade-an-existing-journal) for existing stores.

**The trial fell short of the release criteria.** The [architecture review](amos-architecture-review.md) covers the growing-project test and recommendations.

## What changed in the journal

[The partitioned writer](../src/amos/journal_chunks.py) reads the existing v2 format. With `--partition-journal`, the continuous journal worker keeps the inherited maps in their original order. It appends the latest projections and seals the changing suffix after 16 steps or 1 MiB. An oversized prior suffix above 2 MiB becomes immutable without another merge. This avoids reconstructing the whole state at the 128-extension boundary for supported appends and head swaps. Removal, general edits, and an oversized manifest can still force a full rebuild.

The worker verifies every inherited compressed chunk on every pass. It skips decompression only when the compressed hash, raw digest and length match an earlier verification. It checks admission between chunks after about 20 ms or before crossing 8 MiB of decoded lengths. These are cooperative checks. The SQLite read snapshot stays pinned until validation finishes. Neither proof reuse nor a partial pass authorizes publication. The worker retains at least two generations and the intervening segment. [Recovery](../src/amos/store.py) reconstructs by the recorded digest, even with a damaged manifest.

Sealed chunks now share protection from garbage collection across snapshots. The first shared publication adds a small ownership table and a delete trigger inside the same SQLite transaction. An older v2 writer still sees normal chunk pins. When it retires the last snapshot in a series, the trigger releases the shared pins. A new full snapshot pins its own state. Owners, event receipts, manifest, version checks, live event removal and snapshot retirement commit together.

### Reproducing the rollover

The [controlled probe](../benchmarks/partition_probe.py) made two copies of a generated archive at extension depth 127. Each writer ran in its own fresh process and applied the same 21 two-event head changes. The second update crossed the old rollover. The 264 MiB fixture reached 277,433,752 decoded bytes at that step, above the 256 MiB isolated fold limit. The earlier writer rebuilt in the server process. Both layouts recovered equal state digests, accepted an identical keyed retry and passed journal, previous-generation and replay checks. Archived text was deliberately compressible.

| Archived text | Earlier rollover | Partitioned step | First cold verification and extension | Seal | Earlier / partitioned writer peak at rollover |
|---|---:|---:|---:|---:|---:|
| [8 MiB](../benchmarks/results/journal-partitions/rollover-8.json) | 340.46 ms | 8.20 ms | 28.52 ms | 8.45 ms | 39 / 36 MiB |
| [264 MiB](../benchmarks/results/journal-partitions/rollover-264.json) | 1,983.58 ms | 9.48 ms | 283.54 ms | 14.85 ms | 315 / 38 MiB |

The 8 MiB case also used an earlier fold subprocess peaking at about 45 MiB. The large-case medians across all 21 steps were 8.97 and 8.84 ms. The large change is specific to the rollover. Recovery still materializes complete state.

### Equal-size incremental batches

The [previous layout](../benchmarks/results/journal-partitions/segments-plain.json) and [shared partitions](../benchmarks/results/journal-partitions/segments-shared.json) used disposable copies of the same four generated histories. Each trial aligned the snapshot boundary, warmed up with three batches, collected pre-existing orphans, then measured nine batches of 128 captures of 2 KiB each. All copies finished with zero unpinned chunks and clean reopen checks. The table reports medians. Counts include rows inserted during pinning of both the segment and snapshot. Timings overlap.

| Initial revision | Pin rows before → after | Publication ms before → after | Total ms before → after | Inherited verification ms after |
|---:|---:|---:|---:|---:|
| 5,277 | 1,123 → 130 | 9.96 → 5.89 | 47.89 → 45.90 | 7.44 |
| 25,130 | 1,155 → 130 | 11.97 → 7.40 | 57.72 → 53.78 | 12.11 |
| 55,224 | 1,155 → 130 | 12.41 → 8.70 | 72.18 → 70.55 | 19.00 |
| 100,171 | 1,155 → 130 | 13.58 → 9.11 | 92.75 → 87.79 | 26.87 |

The total still grew 91% from the smallest to the largest history, exceeding the 25% target. Reading the sealed pin set, hashing inherited bytes, handling the complete edge ID set and collecting unpinned chunks still depend on retained history.

## Commit and HTTP behavior

- `--checkpoint-changes N` wakes a [dedicated passive checkpoint worker](../src/amos/workers.py) after successful outer transactions report roughly N row changes across server connections. Row counts only approximate WAL activity. Nested writes contribute once. Aborts send no hint. Wakeups coalesce, a pinned reader can delay progress, and a failed notification cannot turn a committed write into an error. SQLite retains WAL, `synchronous=NORMAL` and automatic checkpoints. There is no early acknowledgment or stronger power-loss guarantee.
- `--transaction-captures` advertises support on a payload-only canonical head read with normal read effects. The client must also opt in with `AmosClient(bundle_project_receipt=True)`. For a matching existing project, the client uses its transition timestamp as the evidence time and predicts the evidence ID. AMOS independently checks the identity against source, payload, timestamp and scope. The [transaction](../src/amos/continuity_service.py) writes the normal keyed transition, the head change and the canonical receipt in order under one SQLite commit. The graph and receipts retain three events. The initial load still commits its feedback. New project creation and standalone captures keep their existing contracts.
- When all external learning references are already present in the source list, AMOS uses the normal typed visibility check during preparation and validates again under the writer. Activation of the new lesson and supersession remain part of the head transaction. The original lesson evidence can already exist independently. A stale head, changed visibility, conflicting identity or failed final receipt rolls back the entire bundled write.
- Missing capability, observation mode or an unsuitable snapshot selects the ordinary client path before sending. After sending a bundle, the client requires confirmation of both IDs. A lost reply permits a byte-identical keyed retry. A mismatch or downgrade fails closed. The client can reconstruct a missed local scheduling update from the canonical head.

## Project saves and checkpoint cost

Five settings ran in the order below and again in reverse. Each [instrumented comparison](../benchmarks/results/journal-partitions/traces.json) offered 1,800 calls at 30/s across six request classes, with 300 full saves, four clients and the same private model, retention and pooled client settings. Runs overlapped other diagnostic activity, especially the first pass. These small trials are unsuitable for estimating sustainable throughput. Every commit, packet, journal and replay check passed.

| New options | Trace labels | Save p95 ms | Save p99 ms | AMOS commit stage p95 ms |
|---|---|---:|---:|---:|
| None | standard1 / 2 | 16.05 / 13.59 | 24.26 / 18.86 | 4.98 / 4.55 |
| Partitioning | partition1 / 2 | 22.34 / 14.19 | 28.50 / 17.11 | 9.02 / 4.78 |
| Partitioning + early checkpoints | early1 / 2 | 17.81 / 12.49 | 46.91 / 15.78 | 2.29 / 0.84 |
| All three | combined1 / 2 | 14.61 / 10.97 | 22.39 / 14.27 | 1.88 / 0.80 |
| Partitioning + bundled receipts | bundle1 / 2 | 11.86 / 12.19 | 15.60 / 19.01 | 4.42 / 4.60 |

Bundling removed one request and one AMOS SQLite commit from each ordinary save, taking both counts from three to two. The first save also looked up the definition. The 60 saves with learning in each run went from six to four HTTP requests and five to four AMOS SQLite commits. Counts exclude the client's local scheduling projection, whose latency is included in the save. The trial setup kept guarded load reuse enabled.

An initial [checkpoint comparison](../benchmarks/results/journal-partitions/checkpoint-sweep.json) used the Python solver and 1,200 requests per setting at 30/s. The 128, 256 and 512 row triggers attempted 390, 217 and 115 checkpoints. Save commit p95 fell from 4.15 ms to 0.70, 0.87 and 0.99 ms. Save p95 was 12.64 ms without early checkpoints and 13.92, 12.68 and 12.60 ms with them. We selected 256 as a middle setting to test, with no claim it is optimal. Lower commit times alone did not consistently improve complete saves. The triggers leave ordinary automatic checkpoints active.

[Warm one-client measurements](../benchmarks/results/journal-partitions/warm.json) used 1,000 samples per transition and small capture, 100 per 64 KiB capture and 12 per 2 MiB capture. Early checkpoints reduced first-project p95 from 11.56 to 8.10 ms and advance p95 from 13.28 to 9.28 ms. Small compact HTTP capture p95 rose from 0.90 to 0.98 ms. At 64 KiB the same measure fell from 8.91 to 6.52 ms. At 2 MiB it was 36.89 and 36.77 ms, where p95 is just the maximum of the small sample. These measurements exclude sustained maintenance and are sensitive to host load.

## Endurance before the project-history change

The six classes ran against small project heads on four clients with 80 seeds. The 60/s fixture used synthetic active and combined limits of 16,384 and the 100/s runs used 81,920. The native model worker ran from a temporary checkout. The first 100/s trial used the partition writer before shared pins. The final two tests also used shared pins, sliced verification, a 256-change checkpoint trigger and bundled project receipts. The later [project operation tests](amos-project-operations.md) use a separate build and growing project states.

| Run | Calls completed / planned | Writes checked | Save p95 / p99 ms | Peak uncollected | Peak model / eligible age | Automatic catch-up |
|---|---:|---:|---:|---:|---:|---:|
| [Early partitions, 100/s](../benchmarks/results/journal-partitions/partition100.json) | 119,000 / 180,006 | 99,166 | 50.54 / 168.96 | 64 | 14 / 4 s | 11.86 s |
| [Final short run, 60/s](../benchmarks/results/journal-partitions/final60.json) | 6,000 / 6,000 | 5,000 | 11.39 / 27.38 | 4 | 13 / 4 s | 12.64 s |
| [Final stress run, 100/s](../benchmarks/results/journal-partitions/final100.json) | 328,000 / 360,006 | 273,333 | 123.94 / 592.22 | 130 | 17 / 6 s | 4.06 s |

Both 100/s runs stopped after three consecutive five-second samples exceeded the four-client allowance. Neither ran the subsequent policy check. The short trial finished the policy check but lasted just 100 seconds. All three recovered their seeds, feedback IDs and verified writes with no request, maintenance, head, journal or replay failures. The final stress run retained 54,667 feedback IDs and published 268 models during traffic.

**The final stress run lasted 54 minutes 40 seconds.** Its average of 99.98 calls/s applies only to that interval. The first and last complete 30-second windows had save p95 of 14.25 and 407.18 ms. The corresponding p95 delays before execution were 0.27 and 295.73 ms. Of 656 five-second samples, 63 exceeded four outstanding calls. The largest sample held 105, including 97 queued, while the per-arrival peak reached 130. Aggregate writer hold time was about 25% of the interval, with individual maintenance and foreground holds reaching 846 and 574 ms. This points to intermittent delays that grew with retained history. It does not isolate the cause of every pause. The branch has moved past the previous rollover failure, but sustained high-rate latency still fails the gate.

## Test scope and rollback

All checks used generated data, loopback servers on disposable ports and temporary files. Both repositories stayed on `codex/amos-10x`. No live service configuration, production database or main checkout was changed. The benchmarks ran at reduced scheduling priority on a shared host. The early experiments overlapped. The final endurance workloads ran one at a time from frozen sources. Some project probes and regression tests shared the host during the final 100/s run. Hardware and filesystem contention limit causal claims.

The [verification record](../benchmarks/results/journal-partitions/verification.json) covers the AMOS suite, selected client suites and recall parity. Tests include process exit on either side of journal publication and the project commit, interrupted verification, a pinned WAL reader, ownership retirement, a corrupted leaf and manifest, stale and hidden data, conflicting keys, ambiguous references, a failed last insert, a lost HTTP response, a server downgrade, and the client rebuilding its scheduling index after a missed update. The [rollback probe](../benchmarks/results/journal-partitions/rollback-pins.json) restored an independent backup. The preceding side-branch AMOS reader and writer at `11cc385` opened the newer journal, verified a post-backup write, appended a new event and compacted. The current writer verified the result and checked that shared pins were released. This exercised a previous v2 reader. A v1-only reader cannot read these archives.

For a side-branch rollback, stop new bundled saves, reconcile any in-flight keyed requests with the supporting server and disable client bundling. Then disable the new server options. The v2 writer can keep the ownership table and trigger. Preserve the current database and WAL. Rolling back to the independent backup alone would discard newer writes.

### Reproducing the workloads

From the AMOS side branch with the [client checkout](../benchmarks/README.md#project-workloads) in `CLIENT_ROOT`, run in Bash with CPython 3.12, headers and a C compiler. Only the temporary copy uses the native solver. The three new server options and client bundling all default off.

```bash
export TMPDIR="$(mktemp -d)"
export PYTHONPATH="$PWD/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks"
python -B benchmarks/partition_probe.py --archived-mib 264
python -B benchmarks/write_probe.py --case transitions --checkpoint-changes 256
python -B benchmarks/native_probe.py --prepare "$TMPDIR/native"
export PYTHONPATH="$TMPDIR/native/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks"
base=(--atoms 80 --words 64 --clients 4 --mix exact,capture,put,transition,advance,save
      --sample-seconds 5 --bounded-maintenance --pace-model --reuse-loaded-project
      --native-lsa --trace-policy --settle-seconds 30)
changes=(--partition-journal --checkpoint-changes 256 --bundle-project-receipt)
sized=(--active-limit 16384 --hot-limit 16384)
nice -n 15 python -B benchmarks/project_load.py "${base[@]}" "${sized[@]}" "${changes[@]}" \
    --rate 30 --calls 1800 --write-trace --window-seconds 15 > "$TMPDIR/trace.json"
qualification=(--stop-on-failure --post-policy-seconds 395)
nice -n 15 python -B benchmarks/project_load.py "${base[@]}" "${sized[@]}" "${changes[@]}" \
    "${qualification[@]}" --rate 20 --calls 72006 --window-seconds 900 > "$TMPDIR/hour.json"
```

For equal-size batch checks, use [journal_probe.py](../benchmarks/journal_probe.py) with `--drain` on generated offline history copies, then repeat with `--partition-journal`. The enlarged capacity settings apply only to synthetic fixtures. Actual project lifecycle and capacity decisions need a separate review.
