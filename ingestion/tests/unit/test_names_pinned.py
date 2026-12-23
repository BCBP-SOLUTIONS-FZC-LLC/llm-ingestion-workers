"""W1.9: names are pinned (LLD 17.4, IWV-2). Runs in ``make test`` and ``make ci``.

The literals are copies on purpose: a rename of a workflow, an activity, a queue or a search
attribute fails here and must be a new name. The order of commands is pinned next door in
``tests/workflow/test_names_and_order.py`` and by the replay histories.
"""

from __future__ import annotations

from temporalio import activity, workflow

from llm_ingestion_workers import queues
from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow


def test_workflow_names() -> None:
    assert (
        names.INGEST_WORKFLOW,
        names.REINDEX_WORKFLOW,
        names.ERASE_WORKFLOW,
        names.PROMOTION_WORKFLOW,
    ) == (
        "IngestVersionWorkflow",
        "ReindexVersionWorkflow",
        "EraseScopeWorkflow",
        "PromotionCopyWorkflow",
    )
    assert (
        workflow._Definition.must_from_class(IngestVersionWorkflow).name == "IngestVersionWorkflow"
    )
    assert workflow._Definition.must_from_class(EraseScopeWorkflow).name == "EraseScopeWorkflow"
    assert {n for r in queues.ROLE_QUEUES.values() for n in r.workflows} == {
        "IngestVersionWorkflow",
        "ReindexVersionWorkflow",
        "EraseScopeWorkflow",
        "PromotionCopyWorkflow",
    }


def test_queue_names() -> None:
    assert queues.ALL_QUEUES == (
        "llm-ingestion",
        "llm-ingestion-control",
        "llm-ingestion-erase",
        "llm-ingestion-erase-control",
    )


def test_search_attribute_names() -> None:
    assert names.SEARCH_ATTRIBUTES == ("TenantId", "IngestKind", "HoldReason")


def test_activity_names_by_queue() -> None:
    ingest, erase = queues.ROLE_QUEUES["ingest"], queues.ROLE_QUEUES["erase"]
    assert ingest.work_activities == (
        "resolve_collection", "intake_checks", "parse", "chunk", "enrich", "embed_store",
        "copy_pass", "catch_up_pass",
    )  # fmt: skip
    assert ingest.control_activities == (
        "admit_version", "version_state", "record_hold", "release_hold", "quarantine_version",
        "supersede_after_cancel", "prepare_reindex", "report_result", "promotion_state",
        "await_closed",
    )  # fmt: skip
    assert erase.work_activities == (
        "read_placement", "fence_and_hide", "delete_points", "delete_rows", "delete_objects",
        "delete_caches", "verify", "ledger_and_publish",
    )  # fmt: skip
    assert erase.control_activities == (
        "erase_should_proceed", "list_open_work", "version_state", "record_hold", "release_hold",
        "await_closed",
    )  # fmt: skip


def test_the_wrappers_register_under_the_pinned_names() -> None:
    """A wrapper renamed in code but not here would stop answering the workflow's calls."""
    registered = {
        activity._Definition.must_from_callable(getattr(ControlActivities, n)).name
        for n in dir(ControlActivities)
        if not n.startswith("_") and callable(getattr(ControlActivities, n))
        and activity._Definition.from_callable(getattr(ControlActivities, n)) is not None
    }  # fmt: skip
    pinned = (
        set(queues.ROLE_QUEUES["ingest"].control_activities)
        | set(queues.ROLE_QUEUES["erase"].control_activities)
        | {"resolve_collection"}
    )
    assert registered <= pinned, sorted(registered - pinned)


def test_the_activities_the_ingest_workflow_calls_are_on_their_queues() -> None:
    from llm_ingestion_workers.workflows.steps import CONTROL_ACTIVITIES

    r = queues.ROLE_QUEUES["ingest"]
    assert {
        "admit_version",
        "version_state",
        "record_hold",
        "release_hold",
        "quarantine_version",
    } <= set(r.control_activities)
    assert "resolve_collection" in r.work_activities
    assert CONTROL_ACTIVITIES >= set(r.control_activities)


def test_erase_ends() -> None:
    assert (names.END_ERASED, names.END_ABANDONED, names.END_REFUSED, names.END_HELD) == (
        "erased",
        "abandoned",
        "refused",
        "held",
    )


def test_ingest_ends() -> None:
    """What a run of ``IngestVersionWorkflow`` or ``ReindexVersionWorkflow`` ends with is the first
    line of history a person reads (LLD 6.1). ``resolved`` and ``chunked`` name where the run
    stopped for want of an engine function (``intake_checks``, ``enrich``): neither is indexed."""
    assert (
        names.END_GONE, names.END_NOT_MINE, names.END_QUARANTINED, names.END_RESOLVED,
        names.END_CHUNKED, names.END_INDEXED, names.END_PLANNED,
    ) == ("gone", "not_mine", "quarantined", "resolved", "chunked", "indexed", "planned")  # fmt: skip
