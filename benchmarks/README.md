# Benchmark AMOS

Run these commands from the repository root with Python 3.10+. The
[standalone benchmark](benchmark_amos.py) uses the standard library and
the in-process AMOS API. It creates a fresh SQLite store. The optional
[HTTP workload](#project-workloads) also needs a host driver.

```sh
python3 benchmarks/benchmark_amos.py --atoms 100 --run-policy --markdown
```

Omit `--markdown` for JSON. Without `--run-policy`, the benchmark skips the
forced policy pass. It reports journal and replay checks at the end of
either run. A failed check or missing exact lookup yields a nonzero exit
status. The footprint includes the database, WAL and shared memory while
the connection is still open.

- `--retrievals N` sends N pairs of packet requests. Cold and warm samples
  use the reported cache miss or hit. When N exceeds the atom count,
  the benchmark revisits earlier cues, so both calls in a pair can hit.
- `--exact-lookups N` measures N single-atom lookups. Separately it reads
  one batch of up to 16 atoms and repeats that batch N times. The
  [feedback receipt](../docs/architecture.md#how-a-read-becomes-context)
  survives the first read. The repeat timings exclude the initial write.
- `--reasoning-frames N` compiles N frames and loads the first page of
  each frame that exposes one. Check `reasoning_page_loads` before
  interpreting page latencies.
- The default database is removed on exit. Use `--keep-db` to retain it
  under the printed path or `--db PATH` to create and retain a named file.
  Choose a new path without SQLite sidecars. JSON reports the path and
  retention flag in `parameters.db` and `parameters.db_retained`.

## Local results for v0.10.0

One [100-atom run](results/local-v0.10.0.json) on Linux x86-64 used
Python 3.12.2 and SQLite 3.46.0. The command above reproduces the workload.
The recorded run omitted `--markdown` for JSON output and used
`--db amos.sqlite3` in an empty directory to verify the store again after
reopening it.

| Operation | Samples | p50 (ms) | p95 (ms) |
| --- | ---: | ---: | ---: |
| Commit one atom | 100 | 1.126 | 1.828 |
| Exact atom lookup | 20 | 0.352 | 0.385 |
| Repeat a 16-atom batch | 20 | 0.753 | 0.826 |
| Packet cache miss | 20 | 22.270 | 27.524 |
| Packet cache hit | 20 | 0.283 | 0.342 |

The initial batch needed one writer admission. Its repeats needed zero.
The forced policy pass took 4.76 seconds. The open store occupied 6,713,400
bytes across three files. Journal and replay checks passed at graph
version 225. These are single-process measurements on generated records.
They exclude HTTP traffic, competing clients and continuous workers.

## Compare recall

Set `BASELINE` to an independent checkout or unpacked archive containing
`src/amos`. For example, to check whether local edits change recall
relative to the current commit, run the following in a Git checkout.

```sh
BASELINE="$(mktemp -d)"
git archive HEAD src | tar -x -C "$BASELINE"
python3 -B benchmarks/check_recall.py "$BASELINE"
```

The [comparison](check_recall.py) creates one disposable fixture, copies
it for both readers and compares four packet rankings and 16 frame and
page cases under fixed clocks. It reports the baseline page count in
`pages` and the local count in `candidate_pages`. Differences cause a
nonzero exit. Inspect them before drawing conclusions about quality.
[The v0.9.1 comparison](../docs/v1-verification.md#upgrade-and-recall-checks)
shows how a change in descriptor contents can affect a budget.

## Check journal recovery

On Linux, the [partition probe](partition_probe.py) creates its own fixtures
and compares ordinary and partitioned compaction across a rollover. Allow
at least 8 GiB of free temporary space plus six times the archived size.

```sh
PYTHONPATH=src python3 -B benchmarks/partition_probe.py --archived-mib 1
```

Look for `equal: true`, `journal: "ok"`, `replay: "ok"` and successful
retry and recovery on both paths. The [segment](journal_probe.py) and
[model](model_probe.py) probes take closed, disposable fixture files.
Keep them separate from live service databases.

## Project workloads

The [open-loop workload](project_load.py) and [warm write probe](write_probe.py)
measure both sides of the loopback boundary. They require an optional host
benchmark module named `amos_project_client` on `PYTHONPATH`. Normal service
startup, the standalone benchmark and [result checks](check_load.py) do not
import it.

Set `CLIENT_ROOT` to the checkout providing the driver. These examples assume
its Python packages live in `src` and its driver in `benchmarks`.

```sh
export PYTHONPATH="$PWD/src:$PWD/benchmarks:$CLIENT_ROOT/src:$CLIENT_ROOT/benchmarks"
python3 -B benchmarks/write_probe.py --case transitions --samples 8
python3 -B benchmarks/project_load.py --atoms 80 --calls 24 --rate 10 \
  --clients 4 --mix exact,capture,put,transition,advance,save
```

These short runs check the driver and service together. In the six-class
run, expect four observations per class and 20 verified writes. Check
`failures`, `missing_receipts`, `invalid_commits` and `maintenance_errors`
along with `journal` and `replay`. For a sustained comparison use
`python3 benchmarks/check_load.py baseline.json candidate.json`. The
[qualification checks](check_load.py) include at least an hour per run,
1,000 observations per class, live samples, automatic catch-up and the
next scheduled policy pass. A short run will fail these checks.

The driver defines `SCOPE`, `READ` (read request arguments), `PROCESSORS`
(startup processor import paths), and `RevisionConflict`. Its
`connect(port, *, timeout, options=None)` creates a client for the private
loopback server and a project memory interface. The workload calls the
client's read, capture, frame and page methods and the memory interface's
`transition` method. `ProjectWrites(path, memory, kinds, args)` owns project
fixtures, `run(kind, n)`, `slot_counts`, `verify(store, check)` and `close()`.
Use the [driver call sites](project_load.py) for the exact request and result
shapes. A host that measures compact layouts also supplies its own
`$CLIENT_ROOT/benchmarks/project_size_probe.py`.

## Historical reports

Study links under [results](results/) describe generated fixtures and the
paired revisions used at the time. Client test files in historical verification
manifests are listed by basename. Timings, revision IDs and test outcomes are
unchanged. For paired comparisons use a driver compatible with both tested
versions. A short smoke run cannot qualify a sustained workload.
