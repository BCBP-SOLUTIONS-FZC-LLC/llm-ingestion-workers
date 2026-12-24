"""The ops server: ``/health``, ``/live``, ``/ready`` and ``/metrics`` on one port (LLD 3.4, 16.2).

It is ``fastapicommon``'s own platform app (health, ``/metrics``, the HTTP series and the access
log), served by ``uvicorn`` as **one task in the worker's event loop**: no thread, no second
process. Only ``/ready`` is replaced, by a live check (see ``Readiness``). Tracing is off on it:
probe traffic is not worth a span.

* ``/health`` and ``/live``: the event loop answers.
* ``/ready``: both workers are polling and stay so, the client certificate is not expired and the
  engine's pools answer. It is cleared first when the worker is told to stop, so the pod leaves
  rotation while the drain runs; ``/live`` and ``/metrics`` answer until the process exits.

``uvicorn.Server.serve`` takes over SIGTERM and SIGINT and re-raises the signal when it exits. That
would bypass the worker's graceful stop, so ``capture_signals`` does nothing: the worker owns the
signals.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field

import uvicorn
from fastapi import FastAPI
from fastapicommon.bootstrap import create_platform_app
from fastapicommon.health import create_health_router

from llm_ingestion_workers.config import Settings

Check = Callable[[], bool | Awaitable[bool]]


@dataclass(slots=True)
class Readiness:
    """What ``/ready`` reports: the flag, and every check, each time it is asked.

    The flag is set once both workers poll and cleared when the stop begins. A check is a live
    question (a worker still running, a certificate still valid, the pools answering), so a pod
    whose workers died or whose certificate lapsed leaves rotation instead of staying "ready" (LLD
    16.2). A check that raises is "not ready".
    """

    ready: bool = False
    checks: list[Check] = field(default_factory=list)

    async def ok(self) -> bool:
        """Ready now: the flag and every live check."""
        if not self.ready:
            return False
        for check in self.checks:
            result = check()
            if inspect.isawaitable(result):
                result = await result
            if not result:
                return False
        return True


def build_ops_app(settings: Settings, readiness: Readiness) -> FastAPI:
    """The platform app with ``/ready`` answered by ``readiness``."""
    # Same identity as ``setup_observability``: the app's own init is then a no-op.
    quiet = settings.model_copy(
        update={"enable_tracing": False, "build_version": settings.build_id}
    )
    app = create_platform_app(settings=quiet)
    app.include_router(create_health_router([readiness.ok]))
    # The platform's check-less /ready is found first; the new one (the last route) goes ahead.
    app.router.routes.insert(0, app.router.routes.pop())
    return app


class OpsServer(uvicorn.Server):
    """A uvicorn server that leaves the process's signal handlers to the worker."""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        """Do nothing: the worker's own SIGTERM and SIGINT handlers stay in place."""
        yield


class OpsServerError(RuntimeError):
    """The ops server could not start (the port is taken, say)."""


@dataclass(slots=True)
class RunningOps:
    """A started ops server and the task running it."""

    server: OpsServer
    task: asyncio.Task[None]

    @property
    def port(self) -> int:
        """The bound port (useful when started on port 0)."""
        return int(self.server.servers[0].sockets[0].getsockname()[1])

    async def stop(self) -> None:
        """Ask the server to exit and wait for it. Safe to call twice."""
        self.server.should_exit = True
        await self.task


async def _serve(server: OpsServer) -> None:
    """``server.serve()`` with uvicorn's ``sys.exit(3)`` on a failed bind turned into an error.

    A ``SystemExit`` in a task would tear the event loop down; an exception lets ``run`` tidy up.
    """
    try:
        await server.serve()
    except SystemExit:
        raise OpsServerError("the ops server could not bind its port") from None


async def start_ops(
    settings: Settings,
    readiness: Readiness,
    port: int,
    host: str = "0.0.0.0",  # noqa: S104 - probes and scrapes come from outside the pod
) -> RunningOps:
    """Start the ops server as a task in the running loop; return once it accepts connections.

    ``log_config=None`` leaves uvicorn's loggers on the root logger that ``fastapicommon``
    configured, so they come out in the platform format.
    """
    config = uvicorn.Config(
        build_ops_app(settings, readiness),
        host=host,
        port=port,
        log_config=None,
        access_log=False,
        lifespan="off",
        timeout_graceful_shutdown=5,
    )
    server = OpsServer(config)
    task = asyncio.create_task(_serve(server))
    while not server.started:
        if task.done():  # the bind failed: surface the error instead of waiting forever
            await task
            raise OpsServerError("the ops server stopped before it started")
        await asyncio.sleep(0.01)
    return RunningOps(server, task)
