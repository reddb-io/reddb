from pathlib import Path
import sys

_CHAOS_DIR = str(Path(__file__).resolve().parent)
if _CHAOS_DIR not in sys.path:
    sys.path.insert(0, _CHAOS_DIR)

from harness.journal import Journal

__all__ = ["Journal"]
