"""The patch registry (LLD 5.5, IWV-1, IWV-4): every ``workflow.patched`` id is listed here first.

A change to the order or number of commands in a workflow goes behind ``patched("<id>")`` so that
histories recorded before it replay unchanged. A patch is removed only when Temporal's visibility
shows no open workflow started before the build that introduced it (IWV-4); ``removal`` says what
to check. ``test_patches`` fails on a patch call whose id is not listed, a listed id that nothing
calls, and any call of ``workflow.patched`` that does not go through ``patched`` below.

The first patch is ``erase-objects-and-caches`` (engine 0.4.0): the erase gained two deletes, a
four-way verify and the tenant scope, so the histories recorded before it must replay as they were.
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


REGISTRY: dict[str, Patch] = {
    "erase-objects-and-caches": Patch(
        id="erase-objects-and-caches",
        workflow="EraseScopeWorkflow",
        reason="engine 0.4.0 adds delete_objects, delete_caches, the four counts of verify and "
        "the tenant scope; a run recorded before it issued points and rows only and ended a "
        "tenant erase refused",
        removal="no open EraseScopeWorkflow started before the build that introduced it",
    ),
    "erase-tenant-regate": Patch(
        id="erase-tenant-regate",
        workflow="EraseScopeWorkflow",
        reason="engine 0.4.0 refuses a tenant delete (a ValueError) unless the registry says the "
        "tenant is being purged and its soak has run out; a retry never cures that, so a tenant "
        "step that ends in the hold `unclassified` asks the gate again and ends on its answer "
        "(one more activity command in that branch)",
        removal="no open EraseScopeWorkflow of scope tenant started before the build that "
        "introduced it",
    ),
    "ingest-parse-chunk": Patch(
        id="ingest-parse-chunk",
        workflow="IngestVersionWorkflow",
        reason="engine 0.4.0 has parse and chunk: a `parsing` version goes on past "
        "resolve_collection to parse and chunk and ends `chunked`; a run recorded before ended "
        "`resolved` there (a `received` version still ends `resolved`, before intake_checks, and "
        "needs no patch)",
        removal="no open IngestVersionWorkflow started before the build that introduced it",
    ),
    "reindex-parse-chunk": Patch(
        id="reindex-parse-chunk",
        workflow="ReindexVersionWorkflow",
        reason="engine 0.4.0 has parse and chunk: a re-index runs them after prepare_reindex and "
        "ends `chunked`; a run recorded before ended `planned` there",
        removal="no open ReindexVersionWorkflow started before the build that introduced it",
    ),
}


def patched(patch_id: str) -> bool:
    """``workflow.patched`` for a registered id; an unregistered id is a bug, not a new patch."""
    if patch_id not in REGISTRY:
        raise ValueError(f"patch {patch_id!r} is not in the registry (workflows/patches.py)")
    return workflow.patched(patch_id)
