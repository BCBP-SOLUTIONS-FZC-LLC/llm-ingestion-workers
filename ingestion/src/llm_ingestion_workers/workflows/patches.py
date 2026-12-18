"""The patch registry (LLD 5.5, IWV-1, IWV-4): every ``workflow.patched`` id is listed here first.

A change to the order or number of commands in a workflow goes behind ``patched("<id>")`` so that
histories recorded before it replay unchanged. A patch is removed only when Temporal's visibility
shows no open workflow started before the build that introduced it (IWV-4); ``removal`` says what
to check. ``test_patches`` fails on a patch call whose id is not listed, a listed id that nothing
calls, and any call of ``workflow.patched`` that does not go through ``patched`` below.

The registry is empty: no command order has changed since the first recorded histories.
"""

from __future__ import annotations

from dataclasses import dataclass

from temporalio import workflow


@dataclass(frozen=True)
class Patch:
    """One patch marker: where it is, why it exists and when it may go."""

    id: str
    workflow: str  # the workflow type name that calls it
    reason: str
    removal: str  # the visibility check that must be clean before the call is deleted (IWV-4)
    # UTC time (ISO 8601, ``Z``) of the build that introduced it: ``patch-audit`` asks visibility
    # for open workflows started before it. Empty is allowed only until the first deploy.
    introduced: str = ""


REGISTRY: dict[str, Patch] = {}


def patched(patch_id: str) -> bool:
    """``workflow.patched`` for a registered id; an unregistered id is a bug, not a new patch."""
    if patch_id not in REGISTRY:
        raise ValueError(f"patch {patch_id!r} is not in the registry (workflows/patches.py)")
    return workflow.patched(patch_id)
