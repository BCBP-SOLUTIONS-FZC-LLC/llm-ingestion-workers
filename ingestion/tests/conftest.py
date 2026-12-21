"""Shared test setup: the folder Temporal's test server is downloaded into must exist.

The SDK downloads the dev server and the time-skipping server into ``TEMPORAL_DOWNLOAD_DIR`` but
does not create it, so a fresh CI runner (cache miss) failed with "No such file or directory".
"""

from __future__ import annotations

import os
from pathlib import Path

if _dest := os.environ.get("TEMPORAL_DOWNLOAD_DIR"):
    Path(_dest).mkdir(parents=True, exist_ok=True)
