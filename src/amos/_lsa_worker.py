"""One isolated CPU job for a background index pass. No database handles."""

import json
import sys
from pathlib import Path

if __name__ == "__main__":
    # Isolated mode ignores the working directory and user import paths.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from amos.index_service import IndexService, _top_symmetric_components

    inputs = json.load(sys.stdin)
    compute = IndexService._compute_lsa_vectors if "rows" in inputs else _top_symmetric_components
    json.dump(compute(**inputs), sys.stdout, allow_nan=False)
