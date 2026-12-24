"""The erase gate decision (LLD 6.3, IWE-1, IWE-2): plain code, no Temporal.

The gate fails closed. Only a plain ``proceed`` lets a delete run; ``abandon``, ``refuse``,
``hold``, ``gone``, an error and any kind this code does not know end the workflow with nothing
deleted. A first ``wait`` is allowed once (IAM's cache must expire); a second one is a refusal.
The wait of the tenant soak (the engine's code ``tenant_soak``) is not IAM's and is never counted:
the engine says how long is left and the workflow sleeps that long, as often as it is told.
"""

from __future__ import annotations

from typing import Literal

from llm_ingestion_workers.errors import SOAK_WAIT
from llm_ingestion_workers.types import EraseInput

GateAction = Literal["proceed", "wait", "abandoned", "refused", "held"]
# The engine answers "proceed" with an ``ok`` outcome whose code is "proceed" (LLD 4.2, EA-8).
PROCEED = ("ok", "proceed")


def decide_gate(kind: str | None, code: str = "", *, already_waited: bool = False) -> GateAction:
    """What the workflow does with one answer of ``erase_should_proceed``.

    ``kind`` is None when the call raised an error (a failure is never a proceed).
    """
    if kind is None:
        return "refused"
    if (kind, code) == PROCEED:
        return "proceed"
    if kind == "wait":
        if code == SOAK_WAIT:
            return "wait"  # the soak is the engine's clock, not IAM's cache
        return "refused" if already_waited else "wait"
    if kind == "hold":
        return "held"
    if kind == "gone" or (kind, code) == ("refuse", "abandon") or kind == "abandon":
        return "abandoned"
    return "refused"  # refuse, quarantine, and any kind not known


def id_matches_input(workflow_id: str, erase: EraseInput) -> bool:
    """IWE-2: the workflow id must be ``erase:{scope}:{target_id}`` of its own input."""
    return workflow_id == f"erase:{erase.scope}:{erase.target_id}"
