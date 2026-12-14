"""CPU-only v2 fold worker. No database or paths from the caller."""

import sys
from pathlib import Path

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from amos.journal_fold import compute

    compute(sys.stdin.buffer, sys.stdout.buffer)
