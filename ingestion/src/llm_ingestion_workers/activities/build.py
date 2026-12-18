"""What ``worker.main`` loads: the role's workflows and activity lists (LLD 5.3).

Only what exists is registered. A name in ``ROLE_QUEUES`` with no method yet (promotion,
object and cache deletes, the ingest work steps after ``resolve_collection``) is skipped; the
queue table stays the one list of where each activity belongs (IWQ-2), so a method added later
lands on the queue the table names with no edit here.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from temporalio.client import Client

from llm_ingestion_workers.activities.cancel import CancelActivities
from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import ENGINE_VERSION, EngineApi
from llm_ingestion_workers.activities.erase import EraseActivities
from llm_ingestion_workers.config import Settings
from llm_ingestion_workers.queues import queues_for_role
from llm_ingestion_workers.worker import Registrations
from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from llm_ingestion_workers.workflows.reindex import ReindexVersionWorkflow

WORKFLOWS: dict[str, type] = {
    "IngestVersionWorkflow": IngestVersionWorkflow,
    "ReindexVersionWorkflow": ReindexVersionWorkflow,
    "EraseScopeWorkflow": EraseScopeWorkflow,
}


def _by_name(*holders: object) -> dict[str, Callable[..., Any]]:
    """Every ``activity.defn`` method of the holders, by its Temporal name."""
    found: dict[str, Callable[..., Any]] = {}
    for holder in holders:
        for attr in dir(holder):
            fn = getattr(holder, attr)
            defn = getattr(getattr(fn, "__func__", fn), "__temporal_activity_definition", None)
            if defn is not None and defn.name:
                found[defn.name] = fn
    return found


def registrations(settings: Settings) -> Registrations:
    """The registrations of ``settings.worker_role``: nothing of the other role."""
    names = queues_for_role(settings.worker_role)

    # ``engine`` is the bootstrap's Engine; only worker.py may import its type (IWD-8, IWD-11).
    def activities(engine: Any, client: Client) -> tuple[list[Any], list[Any]]:
        port = EngineApi(engine.context)
        found = _by_name(ControlActivities(port), EraseActivities(port), CancelActivities(client))
        return (
            [found[n] for n in names.work_activities if n in found],
            [found[n] for n in names.control_activities if n in found],
        )

    return Registrations(
        workflows=[WORKFLOWS[w] for w in names.workflows if w in WORKFLOWS],
        activities=activities,
        engine_version=ENGINE_VERSION,
    )
