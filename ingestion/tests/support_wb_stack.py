"""A real dev server plus the real engine on the local stack, for the worker bootstrap tests.

``run`` is the production bootstrap: observability first, the client, the real engine built from
the Ingestion Service's local stack (the worker role's login behind PgBouncer; nothing is
written), the work and the control worker on one client, the ops server. The workflow and the
activities in ``integration/worker_probe.py`` stand for the wrappers built elsewhere. R&G's service
is not contacted: the engine's R&G client only opens when a call is made.
"""

from __future__ import annotations

import asyncio
import os
import socket
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from ingestion.engine import ENGINE_API_VERSION
from ingestion.engine.bootstrap import Engine
from ingestion.engine.bootstrap import Settings as EngineSettings  # type: ignore[attr-defined]
from prometheus_client import CollectorRegistry
from temporalio.client import Client
from temporalio.testing import WorkflowEnvironment

from llm_ingestion_workers import worker as worker_mod
from llm_ingestion_workers.config import Settings
from llm_ingestion_workers.observability.setup import build_runtime, setup_observability
from llm_ingestion_workers.queues import INGEST_QUEUE
from tests.integration import worker_probe
from tests.support_wb import free_port, make_settings

BOUNCER = os.environ.get("ING_PGBOUNCER_PORT", "25536")
QDRANT_PORT = os.environ.get("ING_QDRANT_REST_PORT", "26335")
DATABASE_URL = os.environ.get(
    "WORKERS_TEST_DATABASE_URL",
    f"postgresql://ing_activity_login:devpassword@localhost:{BOUNCER}/llm_corpus",
)
RG_URL = os.environ.get("RG_BASE_URL", "http://127.0.0.1:28080")  # only named; never called


def _up(port: str | int) -> bool:
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", int(port))) == 0


@pytest.fixture(scope="module", autouse=True)
def stack_is_up() -> None:
    """Skip, saying why, where the Ingestion Service's stack is not running."""
    if not (_up(BOUNCER) and _up(QDRANT_PORT)):
        pytest.skip("the Ingestion Service stack is down (PgBouncer, Qdrant): make stack-up there")


def engine_settings() -> EngineSettings:
    """The engine's settings for the local stack."""
    return EngineSettings(  # type: ignore[call-arg]
        _env_file=None,
        environment="test",
        database_url=DATABASE_URL,
        qdrant_url=f"http://localhost:{QDRANT_PORT}",
        rg_base_url=RG_URL,
    )


def registrations() -> worker_mod.Registrations:
    """The probe workflow and activities, on the lists of the ingest role."""

    def activities(engine: Engine, _client: Client) -> tuple[list[Any], list[Any]]:
        worker_probe.ENGINE[:] = [engine]
        return [worker_probe.chunk], [worker_probe.version_state, worker_probe.record_hold]

    return worker_mod.Registrations([worker_probe.Probe], activities, ENGINE_API_VERSION)


@dataclass
class Stack:
    """A dev server whose client uses the production runtime, and the settings of the pod."""

    env: WorkflowEnvironment
    settings: Settings
    runtime_port: int


@pytest.fixture(scope="module")
async def stack() -> AsyncIterator[Stack]:
    """Module-scoped: starting the dev server is the slow part."""
    settings = make_settings()
    port = free_port()
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    runtime = build_runtime(settings, f"127.0.0.1:{port}")
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest, runtime=runtime) as e:
        yield Stack(e, settings, port)


@dataclass
class Running:
    """A started ``run``: its ops address, its stop event and its task."""

    ops: str
    stop: asyncio.Event
    task: asyncio.Task[None]


async def start(stack: Stack, *, stop: asyncio.Event | None = None, **kw: Any) -> Running:
    """Start ``run`` as a task on a fresh metrics registry and a free ops port."""
    setup_observability(stack.settings, registry=CollectorRegistry())
    stop = stop or asyncio.Event()
    port = free_port()
    task = asyncio.create_task(
        worker_mod.run(
            kw.pop("settings", stack.settings),
            registrations(),
            engine_version=ENGINE_API_VERSION,
            engine_settings=engine_settings(),
            stop=stop,
            client=stack.env.client,
            ops_port=port,
            ops_host="127.0.0.1",
            **kw,
        )
    )
    return Running(f"http://127.0.0.1:{port}", stop, task)


async def until_ready(r: Running) -> None:
    """Wait for ``/ready`` to answer 200; surface a start-up error instead of waiting."""
    async with httpx.AsyncClient() as c:
        for _ in range(200):
            if r.task.done():
                await r.task
            try:
                if (await c.get(r.ops + "/ready")).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            await asyncio.sleep(0.1)
    raise AssertionError("the worker never became ready")


async def get(url: str) -> httpx.Response:
    """One GET."""
    async with httpx.AsyncClient() as c:
        return await c.get(url)


async def finish(r: Running) -> None:
    """Stop the run and wait for its clean exit."""
    r.stop.set()
    await asyncio.wait_for(r.task, 30)


async def run_and_scrape(stack: Stack, workflow_id: str) -> tuple[str, str]:
    """One probe workflow through a running worker; returns (ops scrape, runtime scrape)."""
    r = await start(stack)
    try:
        await until_ready(r)
        done = await stack.env.client.execute_workflow(
            worker_probe.Probe.run, 0.0, id=workflow_id, task_queue=INGEST_QUEUE
        )
        assert done == "done"  # the work and both control activities ran, each on its own queue
        ops = (await get(r.ops + "/metrics")).text
        runtime = (await get(f"http://127.0.0.1:{stack.runtime_port}/metrics")).text
    finally:
        await finish(r)
    return ops, runtime
