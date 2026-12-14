"""One isolated CPU job for a background index pass. No database handles."""

import json
import sys
from pathlib import Path

if __name__ == "__main__":
    # Isolated mode ignores the working directory and user import paths.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from amos._service_support import _top_symmetric_components

    json.dump(
        _top_symmetric_components(**json.load(sys.stdin)), sys.stdout, allow_nan=False
    )
