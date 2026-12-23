"""The real worker process, started as ``worker.main`` does in the image, for both roles.

A subprocess we own (stopped by pid) runs ``worker.main`` with a valid environment against a real
Temporal dev server we start and the running ``ingestion-dev`` stack. Nothing here contacts R&G:
its address is a closed port and no registered step calls it. The process gets free ops and
metrics ports because the LLD's fixed ones (8080, 9464) may be taken on a developer machine.
"""

from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import httpx
import pytest
from temporalio.api.enums.v1 import TaskQueueType
from temporalio.api.taskqueue.v1 import TaskQueue
from temporalio.api.workflowservice.v1 import DescribeTaskQueueRequest
from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment

from llm_ingestion_workers.queues import ROLE_QUEUES, Role
from llm_ingestion_workers.types import IngestInput
from llm_ingestion_workers.workflows import names
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from tests.support_wb import free_port
from tests.support_wb_stack import BOUNCER, QDRANT_PORT, stack_is_up  # noqa: F401  (autouse skip)

pytestmark = pytest.mark.integration

DATABASE_URL = f"postgresql://ing_activity_login:devpassword@localhost:{BOUNCER}/llm_corpus"
ENTRY = (
    "from llm_ingestion_workers.worker import main; "
    "main(ops_port=int({ops}), metrics_address='127.0.0.1:{metrics}')"
)


@pytest.fixture(scope="module")
async def server() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as env:
        yield env


def start_process(
    role: Role,
    address: str,
    ops: int,
    metrics: int,
    extra: dict[str, str] | None = None,
) -> subprocess.Popen[bytes]:
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": os.environ.get("HOME", ""),
        "APP_ENV": "test",
        "WORKER_ROLE": role,
        "TEMPORAL_ADDRESS": address,
        "BUILD_ID": "process-test",
        "WORKER_SHUTDOWN_GRACE_SECONDS": "90",
        "DATABASE_URL": DATABASE_URL,
        "QDRANT_URL": f"http://localhost:{QDRANT_PORT}",
        "RG_BASE_URL": "http://127.0.0.1:1",  # a closed port: R&G is the owner's, never called
        **(extra or {}),
    }
    code = ENTRY.format(ops=ops, metrics=metrics)
    return subprocess.Popen([sys.executable, "-c", code], env=env)  # noqa: S603


async def wait_ready(proc: subprocess.Popen[bytes], ops: int) -> None:
    async with httpx.AsyncClient() as c:
        for _ in range(300):
            assert proc.poll() is None, f"the worker exited with {proc.returncode}"
            try:
                if (await c.get(f"http://127.0.0.1:{ops}/ready")).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError("the worker never became ready")


async def pollers(client: Client, queue: str, kind: int) -> int:
    resp = await client.workflow_service.describe_task_queue(
        DescribeTaskQueueRequest(
            namespace=client.namespace, task_queue=TaskQueue(name=queue), task_queue_type=kind
        )
    )
    return len(resp.pollers)


def stop(proc: subprocess.Popen[bytes]) -> int:
    proc.send_signal(signal.SIGTERM)
    return proc.wait(timeout=60)


@pytest.mark.parametrize("role", ["ingest", "erase"])
async def test_the_process_polls_its_own_queues_only_and_serves_work(
    server: WorkflowEnvironment, role: Role
) -> None:
    ops, metrics = free_port(), free_port()
    mine = ROLE_QUEUES[role]
    other = ROLE_QUEUES["erase" if role == "ingest" else "ingest"]
    client = server.client
    proc = start_process(role, client.service_client.config.target_host, ops, metrics)
    try:
        await wait_ready(proc, ops)
        wf, act = TaskQueueType.TASK_QUEUE_TYPE_WORKFLOW, TaskQueueType.TASK_QUEUE_TYPE_ACTIVITY
        assert await pollers(client, mine.work, act) == 1
        assert await pollers(client, mine.control, act) == 1
        assert await pollers(client, mine.work, wf) == 1  # each role registers its workflows
        assert await pollers(client, other.work, act) == 0
        assert await pollers(client, other.control, act) == 0

        tenant, version = str(uuid.uuid4()), str(uuid.uuid4())
        if role == "ingest":
            handle = await client.start_workflow(
                IngestVersionWorkflow.run,
                IngestInput(tenant, version, 0, "trace-wf", "corr-wf"),
                id=f"process-test:{version}",
                task_queue=mine.work,
                execution_timeout=timedelta(minutes=2),
            )
            assert await handle.result() == names.END_GONE  # admit_version ran on the real engine
        else:
            out = await client.execute_activity(
                "version_state",
                args=[tenant, version],
                id=f"process-test:{version}",
                task_queue=mine.control,
                start_to_close_timeout=timedelta(seconds=30),
            )
            assert out is not None  # the real engine answered: no such version
    finally:
        code = stop(proc)
    assert code == 0


async def test_the_erase_process_reaches_s3_and_valkey_and_runs_a_whole_erase(
    server: WorkflowEnvironment,
) -> None:
    """``worker.main`` of the erase role with ``S3_BUCKET``, ``VALKEY_URL`` and the ledger bucket
    set (floci for S3: Built only): the engine it builds deletes objects and cache keys.

    The process uses a throwaway database, so no ledger row lands in the shared dev one.
    """
    from llm_ingestion_workers.types import EraseInput
    from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow
    from tests.integration.stack import (
        FLOCI_URL,
        LEDGER_BUCKET,
        REGION,
        SOURCE_BUCKET,
        VALKEY_URL,
        WORKING_BUCKET,
        need_floci,
        open_stack,
    )

    need_floci()
    stack = await open_stack()
    ops, metrics = free_port(), free_port()
    client = server.client
    d = await stack.doc()
    v = uuid.uuid4()  # a version that never arrived: nothing to fence, intermediates to delete
    await stack.put_object(f"{d.tenant}/ingestion/{v}/ir.json")
    await stack.put_cache(d.tenant, "ir", f"{v}:p1")
    extra = {
        "DATABASE_URL": f"postgresql://ing_activity_login:devpassword@localhost:{BOUNCER}/{stack.db_name}",
        "S3_BUCKET": WORKING_BUCKET,
        "SOURCE_BUCKET": SOURCE_BUCKET,
        "LEDGER_BUCKET": LEDGER_BUCKET,
        "S3_ENDPOINT_URL": FLOCI_URL,
        "AWS_REGION": REGION,
        "AWS_ACCESS_KEY_ID": "test",  # floci accepts any pair
        "AWS_SECRET_ACCESS_KEY": "test",
        "VALKEY_URL": VALKEY_URL,
    }
    proc = start_process("erase", client.service_client.config.target_host, ops, metrics, extra)
    try:
        await wait_ready(proc, ops)
        handle = await client.start_workflow(
            EraseScopeWorkflow.run,
            EraseInput("document_version", str(v), str(d.tenant), str(uuid.uuid4()), "t", 0),
            id=f"erase:document_version:{v}",
            task_queue=ROLE_QUEUES["erase"].work,
            execution_timeout=timedelta(minutes=2),
        )
        assert await handle.result() == names.END_ERASED
        assert await stack.objects(f"{d.tenant}/ingestion/{v}/") == 0
        assert await stack.caches(d.tenant) == 0
    finally:
        code = stop(proc)
        await stack.close()
    assert code == 0


async def test_the_engine_a_worker_builds_has_no_starter_though_the_pod_sets_the_address(
    server: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With the pod's ``TEMPORAL_ADDRESS`` set, the engine's own default settings would carry it
    (so ``build`` would open a starter); ``default_engine_settings`` does not."""
    from ingestion.engine.bootstrap import Settings as EngineSettings  # type: ignore[attr-defined]

    from llm_ingestion_workers.worker import default_engine_settings

    for k, v in {
        "APP_ENV": "test",
        "TEMPORAL_ADDRESS": server.client.service_client.config.target_host,
        "DATABASE_URL": DATABASE_URL,
        "QDRANT_URL": f"http://localhost:{QDRANT_PORT}",
        "RG_BASE_URL": "http://127.0.0.1:1",
    }.items():
        monkeypatch.setenv(k, v)
    assert EngineSettings().temporal_address, (
        "the control: the engine's own default reads the pod's"
    )
    assert default_engine_settings().temporal_address is None
