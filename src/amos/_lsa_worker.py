"""One isolated CPU job for a background index pass. No database handles."""

import json
import sys
from pathlib import Path

if __name__ == "__main__":
    # Isolated mode ignores the working directory and user import paths.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from amos.index_service import IndexService

    if sys.argv[1:] == ["--native"]:
        if sys.version_info[:2] != (3, 12) or sys.implementation.name != "cpython":
            raise RuntimeError("native LSA requires CPython 3.12")
        from amos import _service_support
        from amos._lsa_product import product

        # This disposable process serves exactly one pinned, finite matrix.
        _service_support._matrix_vector_product = product

    inputs = json.load(sys.stdin)
    if "documents" in inputs:
        from amos.store import TokenDocuments

        inputs["rows"] = TokenDocuments(inputs.pop("documents"), inputs.pop("count"))
    json.dump(IndexService._compute_lsa_vectors(**inputs), sys.stdout, allow_nan=False)
