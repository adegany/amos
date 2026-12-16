# Benchmark dependencies

Run the standalone measurement and recall comparison from the AMOS root.
The second command expects an independent baseline checkout or source archive.

```sh
PYTHONPATH=src python -B benchmarks/benchmark_amos.py --atoms 100
python -B benchmarks/check_recall.py "$BASELINE"
```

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
python -B benchmarks/write_probe.py --case transitions --samples 8
python -B benchmarks/project_load.py --atoms 80 --calls 24 --rate 10 \
  --clients 4 --mix exact,capture,put,transition,advance,save
```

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
