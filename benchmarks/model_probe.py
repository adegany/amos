"""Separate matrix, solve and process costs on a generated project_load checkpoint."""

from __future__ import annotations

import json
import resource
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path


def worker():
    """Run exactly two jobs in a short-lived, CPU-only process on the same input."""
    resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
    resource.setrlimit(resource.RLIMIT_CPU, (180, 181))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    from amos import index_service
    from amos.schemas import digest

    solve = index_service._top_symmetric_components
    times = {}

    def measured(*args, **kwargs):
        started = time.monotonic()
        times["matrix_ms"] = round((started - before) * 1000, 2)
        result = solve(*args, **kwargs)
        times["solve_ms"] = round((time.monotonic() - started) * 1000, 2)
        return result

    index_service._top_symmetric_components = measured
    for _ in range(2):
        data = json.loads(sys.stdin.buffer.readline())
        before = time.monotonic()
        result = index_service.IndexService._compute_lsa_vectors(**data)
        times["total_ms"] = round((time.monotonic() - before) * 1000, 2)
        print(json.dumps(dict(times, digest=digest(result))), flush=True)


def probe(path):
    from amos import Amos
    from amos.index_service import _isolated_lsa
    from amos.schemas import digest

    # Open only an offline copy. Never attach to the server database.
    with tempfile.TemporaryDirectory() as tmp:
        target = Path(tmp) / "history.db"
        shutil.copyfile(path, target)
        with closing(Amos(target)) as service, service.store.read_snapshot():
            cfg = service.memory_policy()["maintenance"]
            start = time.monotonic()
            inputs = dict(
                rows=service.store.token_atom_index_rows(max_terms=cfg["lsa_max_terms"]),
                graph_version=service.store.graph_version(),
                dimensions=cfg["lsa_dimensions"], max_terms=cfg["lsa_max_terms"],
            )
            read = time.monotonic() - start
    start = time.monotonic()
    encoded = json.dumps(inputs, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    encode = time.monotonic() - start
    expected = None
    individual = []
    for _ in range(2):
        start = time.monotonic()
        result = _isolated_lsa(**inputs)
        individual.append(round((time.monotonic() - start) * 1000, 2))
        if not result.get("vectors") or (expected and digest(result) != expected):
            raise ValueError("non-deterministic or missing model")
        expected = digest(result)
    start = time.monotonic()
    process = subprocess.run(
        [sys.executable, "-I", "-B", "-S", str(Path(__file__).resolve()), "--worker"],
        input=encoded * 2, stdout=subprocess.PIPE, check=True, timeout=240,
    )
    pair = time.monotonic() - start
    runs = [json.loads(line) for line in process.stdout.splitlines()]
    if len(runs) != 2 or any(r.pop("digest") != expected for r in runs):
        raise ValueError("reused process model differs")
    return {
        "revision": inputs["graph_version"], "rows": len(inputs["rows"]), "bytes": len(encoded),
        "extract_ms": round(1000 * read, 2), "encode_ms": round(1000 * encode, 2),
        "one_job_process_ms": individual, "two_job_process_ms": round(pair * 1000, 2),
        "phases": runs, "equal_vectors": True,
    }


if __name__ == "__main__":
    if sys.argv[1:] == ["--worker"]:
        worker()
    else:
        print(json.dumps([probe(Path(arg)) for arg in sys.argv[1:]]))
