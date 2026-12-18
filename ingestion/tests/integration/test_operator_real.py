"""W5.9 on a real namespace: the operator commands against a real Temporal dev server that has the
search attributes ``IngestKind`` and ``HoldReason`` registered (``start_local(search_attributes=)``),
real workflows and the real engine on real Postgres and Qdrant. Nothing is scripted.

What this does not prove: the cluster operator registering the attributes on the shared cluster
(IOQ-3 stays open), and the workers setting ``HoldReason`` themselves (no workflow does yet). The
held ingest below is really held on ``rg_unavailable`` (R&G is a closed port), but the test sets
the attribute when it starts the workflow, because nothing else does.
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.common import (
    SearchAttributeKey,
    SearchAttributePair,
    TypedSearchAttributes,
)
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment

from llm_ingestion_workers.operator import commands
from llm_ingestion_workers.operator.audit import AuditLog
from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import IngestInput
from llm_ingestion_workers.workflows import names, patches
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from tests.integration.stack import Doc, Stack
from tests.integration.support_cancel import cancel_workers
from tests.integration.support_erase import erase_input, erase_workers, start_erase
from tests.integration.support_ingest import ingest_input
from tests.integration.test_erase_real_engine import until_held as until_held_state
from tests.integration.test_erase_real_engine import until_waiting

pytestmark = pytest.mark.integration

HOLD = SearchAttributeKey.for_keyword(names.SEARCH_ATTRIBUTE_HOLD_REASON)
KIND = SearchAttributeKey.for_keyword(names.SEARCH_ATTRIBUTE_INGEST_KIND)


@pytest.fixture
async def env() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(
        download_dest_dir=dest, search_attributes=[HOLD, KIND]
    ) as e:
        yield e


def records(path: Path) -> list[dict[str, object]]:
    return [json.loads(x) for x in path.read_text().splitlines()]


async def start_held_ingest(client: Client, stack: Stack, d: Doc) -> tuple[uuid.UUID, str]:
    v = await stack.version(d, 1, "received", placed=False)
    inp: IngestInput = ingest_input(d, v)
    wid = f"ingest:{v}:0"
    await client.start_workflow(
        IngestVersionWorkflow.run,
        inp,
        id=wid,
        task_queue=INGEST_QUEUE,
        execution_timeout=timedelta(days=365),
        search_attributes=TypedSearchAttributes(
            [SearchAttributePair(HOLD, "rg_unavailable"), SearchAttributePair(KIND, "first")]
        ),
    )
    await until_held_state(stack, d, v)
    return v, wid


async def listed(client: Client, audit: AuditLog, reason: str, want: list[str]) -> None:
    """Visibility is eventually consistent: ask until it says what the run knows is true."""
    got: list[str] = []
    for _ in range(100):
        got = await commands.held(client, audit, reason)
        if got == want:
            return
        await asyncio.sleep(0.1)
    pytest.fail(f"held --reason {reason} said {got}, wanted {want}")


async def test_held_lists_by_the_search_attribute_and_cancel_ends_the_workflow(
    stack: Stack, env: WorkflowEnvironment, tmp_path: Path
) -> None:
    audit_file = tmp_path / "audit"
    audit = AuditLog(str(audit_file), actor="op")
    d = await stack.doc()
    async with cancel_workers(env.client, stack):
        _, wid = await start_held_ingest(env.client, stack, d)

        await listed(env.client, audit, "rg_unavailable", [wid])
        assert await commands.held(env.client, audit, "qdrant_unavailable") == []

        await commands.cancel(env.client, audit, wid)
        with pytest.raises(WorkflowFailureError) as e:
            await env.client.get_workflow_handle(wid).result()
        assert isinstance(e.value.cause, CancelledError), "IWC-4: Cancelled, not failed"
        await listed(env.client, audit, "rg_unavailable", [])

    cancel_records = [r for r in records(audit_file) if r["command"] == "cancel"]
    assert [r["result"] for r in cancel_records] == ["requested", "ok"]
    assert all(r["workflow_id"] == wid and r["actor"] == "op" for r in cancel_records)
    held_records = [
        r for r in records(audit_file) if r["command"] == "held" and r["result"] == "ok"
    ]
    assert held_records[-1]["workflow_ids"] == [], "the record holds the ids the query returned"


async def test_an_erase_is_cancelled_only_with_its_id_repeated(
    stack: Stack, env: WorkflowEnvironment, tmp_path: Path
) -> None:
    audit = AuditLog(str(tmp_path / "audit"))
    d = await stack.doc()
    v = await stack.version(d, 1)
    await stack.make_indexed(d, v, 2, 1)
    async with erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "document_version", v))
        await until_waiting(erase)  # really held: R&G is down, so read_placement waits
        with pytest.raises(commands.Refused):
            await commands.cancel(env.client, audit, erase.id)
        assert (await erase.describe()).status.name == "RUNNING"

        await commands.cancel(env.client, audit, erase.id, confirm_erase=erase.id)
        with pytest.raises(WorkflowFailureError) as e:
            await erase.result()
        assert isinstance(e.value.cause, CancelledError)
    assert [r["result"] for r in records(tmp_path / "audit")] == ["refused", "requested", "ok"]


async def test_patch_audit_asks_visibility_for_open_workflows_older_than_the_patch(
    stack: Stack, env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """IWV-4: a patch is removable only when no workflow is open that started before it."""
    (tmp_path / "w.py").write_text("from p import patched\nif patched('p1'):\n    pass\n")

    def registry(introduced: datetime) -> dict[str, patches.Patch]:
        stamp = introduced.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {"p1": patches.Patch("p1", names.INGEST_WORKFLOW, "why", "no open", stamp)}

    audit = AuditLog(str(tmp_path / "audit"))
    d = await stack.doc()
    async with cancel_workers(env.client, stack):
        _, wid = await start_held_ingest(env.client, stack, d)
        later = datetime.now(UTC) + timedelta(hours=1)
        earlier = datetime.now(UTC) - timedelta(hours=1)
        report = None
        for _ in range(100):  # visibility lags the start by a moment
            report = await commands.patch_audit(env.client, audit, registry(later), tmp_path)
            if report.open_before.get("p1") == 1:
                break
            await asyncio.sleep(0.1)
        assert report and report.open_before == {"p1": 1} and report.removable == []
        assert report.problems == []

        none_older = await commands.patch_audit(env.client, audit, registry(earlier), tmp_path)
        assert none_older.open_before == {"p1": 0} and none_older.removable == ["p1"]
        await commands.cancel(env.client, audit, wid)
