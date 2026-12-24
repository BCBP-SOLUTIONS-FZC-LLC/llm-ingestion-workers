"""Where recorded histories live and how a test writes one (LLD 17.2).

A history is written only when ``RECORD_HISTORIES=1`` (``make record-histories``). Re-recording is
allowed until the first deploy and never to make a replay pass after it.
"""

from __future__ import annotations

import os
from pathlib import Path

from temporalio.client import WorkflowHistory

HISTORIES = Path(__file__).resolve().parent / "histories"


def record_history(history: WorkflowHistory, name: str) -> None:
    if os.environ.get("RECORD_HISTORIES") == "1":
        HISTORIES.mkdir(parents=True, exist_ok=True)
        (HISTORIES / f"{name}.json").write_text(history.to_json() + "\n")
