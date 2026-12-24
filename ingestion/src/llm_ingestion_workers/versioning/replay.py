"""Replay recorded histories against the current workflow code (LLD 17.2, IWV-3).

A history file is the JSON of one finished run, named ``<scenario>.json``; it replays under the
workflow id the run had. A change to the order or number of commands that is not behind
``workflow.patched`` makes a replay raise ``NondeterminismError``, which fails the build.
"""

from __future__ import annotations

import json
from pathlib import Path

from temporalio.client import WorkflowHistory
from temporalio.converter import DataConverter
from temporalio.worker import Replayer


def _workflow_id(text: str, default: str) -> str:
    """The id the run had, from its first event: an erase checks its own id (IWE-2)."""
    first = json.loads(text)["events"][0].get("workflowExecutionStartedEventAttributes", {})
    return str(first.get("workflowId") or default)


def load_histories(directory: Path) -> dict[str, WorkflowHistory]:
    """Every ``*.json`` in the directory, by scenario name; each replays under its own id."""
    out = {}
    for p in sorted(directory.glob("*.json")):
        text = p.read_text()
        out[p.stem] = WorkflowHistory.from_json(_workflow_id(text, p.stem), text)
    return out


async def replay_all(
    workflows: list[type],
    histories: dict[str, WorkflowHistory],
    data_converter: DataConverter | None = None,
) -> dict[str, BaseException | None]:
    """Replay each history; the value is the error it raised, or None when it replayed.

    ``data_converter`` is for histories whose payloads the codec encrypted (live ones): the
    replayer decodes what the history holds and encodes the commands the code issues, which it then
    compares by type and throws away.
    """
    replayer = (
        Replayer(workflows=workflows, data_converter=data_converter)
        if data_converter
        else Replayer(workflows=workflows)
    )
    out: dict[str, BaseException | None] = {}
    for name, history in histories.items():
        try:
            await replayer.replay_workflow(history)
            out[name] = None
        except Exception as e:  # noqa: BLE001  (every failure is a finding, reported by name)
            out[name] = e
    return out
