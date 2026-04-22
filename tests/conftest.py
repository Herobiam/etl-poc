"""Shared pytest fixtures."""

from __future__ import annotations

import sys
from pathlib import Path

# Make `etl`, `plugins`, and `dags` importable during tests.
ROOT = Path(__file__).resolve().parent.parent
for sub in ("", "plugins", "dags"):
    p = str(ROOT / sub) if sub else str(ROOT)
    if p not in sys.path:
        sys.path.insert(0, p)
