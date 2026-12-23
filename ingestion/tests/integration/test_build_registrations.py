"""``activities.build.registrations`` on the real engine and a real Temporal client.

The worker process test (``test_worker_process.py``) runs the same function in a subprocess, which
coverage does not follow. This one calls it in process, so what each role registers is measured and
checked: the role's workflows, each activity on the queue ``queues.ROLE_QUEUES`` names, and nothing
of the other role (IWQ-2).
"""

from __future__ import annotations

import os

import pytest
from temporalio.testing import WorkflowEnvironment

from llm_ingestion_workers.activities.build import registrations
from llm_ingestion_workers.config import Settings
from llm_ingestion_workers.queues import queues_for_role
from tests.integration.stack import Stack

pytestmark = pytest.mark.integration

LOCAL = {"APP_ENV": "local", "TEMPORAL_ADDRESS": "localhost:7233"}


def _names(fns: list[object]) -> set[str]:
    return {getattr(getattr(f, "__func__", f), "__temporal_activity_definition").name for f in fns}


@pytest.mark.parametrize("role", ["ingest", "erase"])
async def test_each_role_registers_only_its_own_lists(
    stack: Stack, monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    for k, v in {**LOCAL, "WORKER_ROLE": role}.items():
        monkeypatch.setenv(k, v)
    reg = registrations(Settings(_env_file=None))  # type: ignore[call-arg]
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as env:
        work, control = reg.activities(stack.engine, env.client)
    table = queues_for_role(role)
    assert _names(work) <= set(table.work_activities)
    assert _names(control) <= set(table.control_activities)
    assert {w.__name__ for w in reg.workflows} <= set(table.workflows)
    if role == "erase":
        assert "EraseScopeWorkflow" in {w.__name__ for w in reg.workflows}
    assert reg.engine_version
    assert "await_closed" in _names(control)  # the one activity on the worker's own client
    if role == "ingest":  # the engine's long stages that exist; intake_checks and enrich do not
        assert {"resolve_collection", "parse", "chunk", "embed_store"} <= _names(work)
        assert not {"intake_checks", "enrich"} & _names(work)
    else:
        assert not {"parse", "chunk", "embed_store"} & _names(work)
