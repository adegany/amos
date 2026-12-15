"""Compare the optional matrix product in a disposable CPython 3.12 subprocess."""

from __future__ import annotations

import json
import random
import resource
import shutil
import subprocess
import sys
import sysconfig
import tempfile
import time
from contextlib import closing
from pathlib import Path


def product_worker(directory):
    resource.setrlimit(resource.RLIMIT_AS, (1024**3, 1024**3))
    resource.setrlimit(resource.RLIMIT_CPU, (180, 181))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
    sys.path.insert(0, directory)
    from _lsa_product import product
    from amos import _service_support as support
    from amos.index_service import IndexService

    original = support._matrix_vector_product
    randoms = random.Random(42)
    for size in (1, 2, 3, 6, 11, 32, 64, 96, 128, 300):
        def samples(size=size):
            return [randoms.uniform(-1, 1) * 2 ** randoms.randint(-30, 30) for _ in range(size)]
        matrix = [samples() for _ in range(size)]
        for _ in range(20):
            vector = samples()
            if original(matrix, vector) != product(matrix, vector):
                raise ValueError("product mismatch")
    for matrix, vector in (([[1]], [0.1]), ([[0.1, 1.0]], [0.1]), ([], [0.1])):
        try:
            product(matrix, vector)
        except (TypeError, ValueError):
            continue
        raise ValueError("invalid matrix accepted")
    tie = [[1.0 if i == j else 1e-12 * (i+j) for j in range(18)] for i in range(18)]
    def near():
        return support._top_symmetric_components(tie, count=12, labels=[f"étude-{n}" for n in range(18)])
    expected = near()
    support._matrix_vector_product = product
    if near() != expected:
        raise ValueError("near-tie mismatch")
    inputs = json.load(sys.stdin)
    times = {}
    reference = None
    for name, op in (("python", original), ("native", product)):
        support._matrix_vector_product = op
        started = time.monotonic()
        result = IndexService._compute_lsa_vectors(**inputs)
        times[name + "_ms"] = round((time.monotonic() - started) * 1000, 2)
        if not result.get("vectors") or (reference is not None and result != reference):
            raise ValueError("model mismatch")
        reference = result
    print(json.dumps(dict(times, revision=inputs["graph_version"], vectors=len(result["vectors"]),
                          products=200, near_tie=True, equal=True)))


def build(directory):
    if sys.version_info[:2] != (3, 12) or sys.implementation.name != "cpython":
        raise RuntimeError("This experimental comparison requires CPython 3.12")
    output = directory / ("_lsa_product" + sysconfig.get_config_var("EXT_SUFFIX"))
    subprocess.run([
        "cc", "-std=c11", "-O3", "-shared", "-fPIC", "-fno-fast-math", "-ffp-contract=off",
        "-I", sysconfig.get_path("include"), str(Path(__file__).with_name("lsa_product.c")),
        "-o", str(output),
    ], check=True, timeout=30)


def probe(files):
    from amos import Amos

    runs = []
    with tempfile.TemporaryDirectory(prefix="amos-product-") as tmp:
        build(Path(tmp))
        for n, path in enumerate(files):
            target = Path(tmp) / f"copy-{n}.db"
            shutil.copyfile(path, target)
            with closing(Amos(target)) as service, service.store.read_snapshot():
                cfg = service.memory_policy()["maintenance"]
                inputs = dict(
                    rows=service.store.token_atom_index_rows(max_terms=cfg["lsa_max_terms"]),
                    graph_version=service.store.graph_version(),
                    dimensions=cfg["lsa_dimensions"], max_terms=cfg["lsa_max_terms"],
                )
            result = subprocess.run(
                [sys.executable, "-I", "-B", "-S", str(Path(__file__).resolve()), "--worker", tmp],
                input=json.dumps(inputs, allow_nan=False).encode(), stdout=subprocess.PIPE,
                check=True, timeout=200,
            )
            runs.append(json.loads(result.stdout))
    return runs


def prepare(destination):
    """Create a new private copy. Never compile into the source checkout."""
    root = Path(__file__).resolve().parents[1]
    destination = Path(destination).resolve()
    if destination.is_relative_to(root):
        raise ValueError("select a new directory outside the checkout")
    destination.mkdir(mode=0o700)
    shutil.copytree(root / "src", destination / "src",
                    ignore=shutil.ignore_patterns("__pycache__", "*.so", "*.pyd"))
    build(destination / "src" / "amos")
    print("Prepared isolated experimental package in", destination)



if __name__ == "__main__":
    if sys.argv[1] == "--prepare":
        prepare(sys.argv[2])
    elif sys.argv[1] == "--worker":
        product_worker(sys.argv[2])
    else:
        print(json.dumps(probe(sys.argv[1:])))
