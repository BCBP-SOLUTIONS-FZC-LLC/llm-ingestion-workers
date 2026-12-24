"""Task queue names, the role-to-queue table and the registration lists (LLD 5.3).

Activity names are strings here so this module stays importable from workflows and tests. A new
activity is added to exactly one list; ``test_queues`` fails if an erase activity lands on an
ingest queue or the reverse (IWQ-2).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

Role = Literal["ingest", "erase"]
ROLES: tuple[Role, ...] = ("ingest", "erase")

INGEST_QUEUE = "llm-ingestion"
INGEST_CONTROL_QUEUE = "llm-ingestion-control"
ERASE_QUEUE = "llm-ingestion-erase"
ERASE_CONTROL_QUEUE = "llm-ingestion-erase-control"
ALL_QUEUES = (INGEST_QUEUE, INGEST_CONTROL_QUEUE, ERASE_QUEUE, ERASE_CONTROL_QUEUE)


@dataclass(frozen=True)
class RoleQueues:
    """What one role polls: its work queue and its control queue (LLD 3.4)."""

    work: str
    control: str
    deployment: str  # the Deployment (and Temporal worker deployment) name, derived from the role
    workflows: tuple[str, ...]
    work_activities: tuple[str, ...]
    control_activities: tuple[str, ...]


ROLE_QUEUES: dict[Role, RoleQueues] = {
    "ingest": RoleQueues(
        work=INGEST_QUEUE,
        control=INGEST_CONTROL_QUEUE,
        deployment="llm-ingestion-workers-ingest",
        workflows=("IngestVersionWorkflow", "ReindexVersionWorkflow", "PromotionCopyWorkflow"),
        work_activities=(
            "resolve_collection",
            "intake_checks",
            "parse",
            "chunk",
            "enrich",
            "embed_store",
            "copy_pass",
            "catch_up_pass",
        ),
        control_activities=(
            "admit_version",
            "version_state",
            "record_hold",
            "release_hold",
            "quarantine_version",
            "supersede_after_cancel",
            "prepare_reindex",
            "report_result",
            "promotion_state",
            "await_closed",
        ),
    ),
    # source_delete joins work_activities when promotion is built (ING ID-43, LLD 5.3).
    "erase": RoleQueues(
        work=ERASE_QUEUE,
        control=ERASE_CONTROL_QUEUE,
        deployment="llm-ingestion-workers-erase",
        workflows=("EraseScopeWorkflow",),
        work_activities=(
            "read_placement",
            "fence_and_hide",
            "delete_points",
            "delete_rows",
            "delete_objects",
            "delete_caches",
            "verify",
            "ledger_and_publish",
        ),
        control_activities=(
            "erase_should_proceed",
            "list_open_work",
            "version_state",
            "record_hold",
            "release_hold",
            "await_closed",
        ),
    ),
}

# Control activities both roles register, each on its own role's control queue (LLD 5.3).
SHARED_CONTROL_ACTIVITIES = frozenset(ROLE_QUEUES["ingest"].control_activities) & frozenset(
    ROLE_QUEUES["erase"].control_activities
)


def queues_for_role(role: Role) -> RoleQueues:
    """The queues, workflows and activities of one role."""
    return ROLE_QUEUES[role]


def work_queue_for_workflow(workflow_type: str) -> str:
    """The work queue a workflow type starts on (IWQ-1): erase on the erase queue, rest on ingest.

    The engine's ``task_queue_for`` is the one the starters use; this is the same table for the
    workers' own tests and registration.
    """
    for queues in ROLE_QUEUES.values():
        if workflow_type in queues.workflows:
            return queues.work
    raise KeyError(f"unknown workflow type: {workflow_type}")
