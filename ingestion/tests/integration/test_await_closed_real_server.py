"""W5.4: ``await_closed`` against a real Temporal dev server, and every error it must not read as closed.

The dev server is the Go server production runs. (Temporal's time-skipping test server answers a
missing workflow with ``NOT_FOUND`` and no detail, so it cannot show the difference between a
missing workflow and a missing namespace, which is the point here.) The workflows are real runs
(a sleeper, a failure, a completion) and the lookups are real RPCs. The two errors no
unauthenticated server produces, ``PERMISSION_DENIED`` and ``DEADLINE_EXCEEDED``, are proven on the
pure mapping in ``tests/unit/test_await_closed_mapping.py``.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from temporalio.client import Client
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.activities.cancel import (
    ACK_TIMEOUT,
    CLOSED,
    CancelActivities,
)
from llm_ingestion_workers.errors import UNCLASSIFIED_TYPE
from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import Outcome
from tests.integration.support_ingest import local_server
from tests.workflow.cancel_probe import Fails, Sleeper

pytestmark = pytest.mark.integration


def wid() -> str:
    return f"ingest:{uuid.uuid4()}:0"


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    async with (
        local_server() as e,
        Worker(e.client, task_queue=INGEST_QUEUE, workflows=[Sleeper, Fails]),
    ):
        yield e


def acts(client: Client) -> CancelActivities:
    return CancelActivities(client, ack_timeout_s=0.6, poll_s=0.1)


async def ask(client: Client, *ids: str) -> Outcome:
    out: Outcome = await ActivityEnvironment().run(acts(client).await_closed, list(ids))
    return out


async def start(env: WorkflowEnvironment, workflow_id: str) -> None:
    await env.client.start_workflow(Sleeper.run, 10**7, id=workflow_id, task_queue=INGEST_QUEUE)


async def test_a_running_workflow_is_not_closed_and_the_answer_says_how_many(
    env: WorkflowEnvironment,
) -> None:
    w = wid()
    await start(env, w)
    r = await ask(env.client, w)
    assert (r.kind, r.code, r.counts) == ("wait", ACK_TIMEOUT, {"open": 1})


async def test_every_closed_status_is_closed(env: WorkflowEnvironment) -> None:
    ids = {name: wid() for name in ("completed", "failed", "cancelled", "terminated")}
    await env.client.execute_workflow(Sleeper.run, 0, id=ids["completed"], task_queue=INGEST_QUEUE)
    failed = await env.client.start_workflow(Fails.run, id=ids["failed"], task_queue=INGEST_QUEUE)
    with pytest.raises(Exception):  # noqa: B017, PT011 - the failure is the point
        await failed.result()
    for name in ("cancelled", "terminated"):
        await start(env, ids[name])
    await env.client.get_workflow_handle(ids["cancelled"]).cancel()
    await env.client.get_workflow_handle(ids["terminated"]).terminate()
    for name, w in ids.items():
        r = await ask(env.client, w)
        assert (r.kind, r.code) == ("ok", CLOSED), name


async def test_a_workflow_id_that_does_not_exist_is_closed(env: WorkflowEnvironment) -> None:
    r = await ask(env.client, wid())
    assert (r.kind, r.code) == ("ok", CLOSED)


async def test_one_open_id_keeps_the_whole_answer_open(env: WorkflowEnvironment) -> None:
    open_one, gone = wid(), wid()
    await start(env, open_one)
    r = await ask(env.client, gone, open_one)
    assert (r.kind, r.counts) == ("wait", {"open": 1})


async def test_a_wrong_namespace_is_raised_never_read_as_closed(env: WorkflowEnvironment) -> None:
    """The server answers ``NOT_FOUND`` for it too, with a different detail (IWC-8)."""
    other = await Client.connect(env.client.service_client.config.target_host, namespace="nope")
    with pytest.raises(ApplicationError) as e:
        await ask(other, wid())
    assert e.value.type == UNCLASSIFIED_TYPE


async def test_an_unreachable_server_is_raised_never_read_as_closed() -> None:
    """A real ``UNAVAILABLE``: a client whose address nothing listens on."""
    dead = await Client.connect("127.0.0.1:1", lazy=True)
    with pytest.raises(ApplicationError) as e:
        await ask(dead, wid())
    assert e.value.type == UNCLASSIFIED_TYPE


@pytest.mark.parametrize("bad", ["", "ingest:not-a-uuid:0", "erase:tenant:" + str(uuid.uuid4())])
async def test_an_id_outside_the_known_shapes_is_refused(
    env: WorkflowEnvironment, bad: str
) -> None:
    with pytest.raises(ApplicationError) as e:
        await ask(env.client, bad)
    assert e.value.type == UNCLASSIFIED_TYPE


async def test_no_ids_is_refused_not_closed(env: WorkflowEnvironment) -> None:
    with pytest.raises(ApplicationError):
        await ask(env.client)


async def test_a_tender_or_document_erase_to_wait_for_is_a_valid_id(
    env: WorkflowEnvironment,
) -> None:
    r = await ask(env.client, f"erase:tender:{uuid.uuid4()}")  # no such erase: closed
    assert (r.kind, r.code) == ("ok", CLOSED)
