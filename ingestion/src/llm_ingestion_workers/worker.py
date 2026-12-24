"""Worker bootstrap: one process, two Temporal workers on one client (LLD 3.4, 12.4, 15, 16.2).

``run`` reads nothing from the environment itself: ``Settings`` is read and validated by the caller
(a bad or missing value, or the other role's credential, stops the process before this point).
Then, in this order:

1. observability (IWD-10): the one metrics identity, logging and tracing, **before** the engine is
   built, because the engine registers its own collector under the identity active at that moment;
2. the client, with the client certificate from mounted files and the encrypting data converter;
3. the engine, built once for the process (IWD-8: the one call of ``bootstrap.build``);
4. the **work worker** (the role's workflows and long activities) and the **control worker**
   (activity-only, its own slots, so a state write never waits behind a parse), on one client;
5. the ops server, one task in this loop.

On ``SIGTERM`` or ``SIGINT`` ``/ready`` goes to 503 first, both workers stop polling and in-flight
activities get ``WORKER_SHUTDOWN_GRACE_SECONDS``, then the ops server, the engine and the tracer
stop, in that order, so ``/live`` and ``/metrics`` answer for the whole drain.

What a role registers is passed in as ``Registrations``: the workflow list and a function that
builds the work and control activity lists from the engine.
"""

from __future__ import annotations

import asyncio
import importlib
import signal
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from fastapicommon.logging import get_logger
from ingestion.engine.bootstrap import Engine, build

# bootstrap imports Settings without exporting it; IWD-11 allows nothing deeper than bootstrap.
from ingestion.engine.bootstrap import Settings as EngineSettings  # type: ignore[attr-defined]
from pydantic import ValidationError
from temporalio.client import Client
from temporalio.converter import DataConverter
from temporalio.runtime import Runtime
from temporalio.service import TLSConfig
from temporalio.worker import Worker

from llm_ingestion_workers.codec.failure import build_data_converter
from llm_ingestion_workers.codec.payload_codec import StaticKeyProvider
from llm_ingestion_workers.config import Settings
from llm_ingestion_workers.observability.app_metrics import app_metrics, certificate_seconds_left
from llm_ingestion_workers.observability.ops import Readiness, start_ops
from llm_ingestion_workers.observability.setup import (
    RUNTIME_METRICS_ADDRESS,
    build_interceptors,
    build_runtime,
    setup_observability,
    shutdown_observability,
)

log = get_logger(__name__)
OPS_PORT = 8080  # LLD 14.1: the ops server, scraped at /metrics
POOL_PROBE_SECONDS = 2.0

Callables = Sequence[Callable[..., Any]]


@dataclass(frozen=True)
class Registrations:
    """What the pod registers: the role's workflows and the builder of its activity lists."""

    workflows: Sequence[type]
    activities: Callable[[Engine, Client], tuple[Callables, Callables]]  # (work, control)
    engine_version: str  # the engine release this image carries, for ``engine_info``


def tls_config(settings: Settings) -> TLSConfig | bool:
    """Client-certificate TLS from mounted files; the system store is trusted, no API key."""
    if not settings.temporal_tls_cert_path or not settings.temporal_tls_key_path:
        return False  # Settings requires both outside local, dev and test
    with (
        open(settings.temporal_tls_cert_path, "rb") as cert,
        open(settings.temporal_tls_key_path, "rb") as key,
    ):
        return TLSConfig(client_cert=cert.read(), client_private_key=key.read())


def data_converter(settings: Settings) -> DataConverter:
    """The encrypting converter; Temporal's default only where no key is set (local, dev, test)."""
    if settings.payload_codec_key_id and settings.payload_codec_key_path:
        keys = StaticKeyProvider.from_file(
            settings.payload_codec_key_id, settings.payload_codec_key_path
        )
        return build_data_converter(keys)
    return DataConverter.default


async def connect(settings: Settings, runtime: Runtime) -> Client:
    """Connect with the client certificate, the data converter and the process runtime."""
    return await Client.connect(
        settings.temporal_address,
        namespace=settings.temporal_namespace or "default",
        tls=tls_config(settings),
        runtime=runtime,
        data_converter=data_converter(settings),
    )


def default_engine_settings() -> EngineSettings:
    """The engine's settings from the environment, without a workflow starter.

    ``TEMPORAL_ADDRESS`` is this pod's own setting (LLD 15) and the engine reads the same name to
    build a starter for the Ingestion Service's J1, J2, J3 and J8, which these workers never use:
    without this a pod would open a second Temporal connection it does not need.
    """
    return EngineSettings(temporal_address=None)


def lookup_from(engine: Engine) -> Callable[[str, str], Awaitable[tuple[str, str] | None]]:
    """The engine's ``version_state`` as plain codes ``(state, tombstone)``, for ``restart``.

    It is the engine's own read under the tenant given: another tenant's version answers None, as
    an absent one does. The tombstone is ``""`` when there is none.
    """
    from llm_ingestion_workers.activities.engine_api import EngineApi, Gone

    port = EngineApi(engine.context)

    async def lookup(tenant_id: str, version_id: str) -> tuple[str, str] | None:
        try:
            s = await port.version_state(uuid.UUID(tenant_id), uuid.UUID(version_id))
        except Gone:
            return None
        return s.state, s.tombstone or ""

    return lookup


@asynccontextmanager
async def version_lookup() -> AsyncIterator[
    Callable[[str, str], Awaitable[tuple[str, str] | None]]
]:
    """``lookup_from`` an engine built from this pod's settings, closed on every exit (LLD 14.7).

    Run it in a worker pod, so the engine settings are the pod's own. The operator command is its
    own process, so this is its one ``build`` (IWD-8), after the metrics identity (IWD-10).
    """
    setup_observability(Settings())  # type: ignore[call-arg]  # before build: IWD-10
    engine = await build(default_engine_settings())
    try:
        yield lookup_from(engine)
    finally:
        await engine.aclose()


def _pools_answer(engine: Engine) -> Callable[[], Any]:
    """A readiness check: one empty transaction through the engine's pool, for a throwaway tenant.

    It opens a connection, binds the tenant and commits, and touches no row. The engine has no
    health call of its own yet, so this uses its public runner.
    """

    async def answers() -> bool:
        async def nothing(_tx: Any) -> bool:
            return True

        try:
            async with asyncio.timeout(POOL_PROBE_SECONDS):
                return bool(await engine.context.runner.run(uuid.uuid4(), nothing))
        except Exception:
            return False

    return answers


async def run(
    settings: Settings,
    registrations: Registrations,
    *,
    engine_version: str,
    engine_settings: EngineSettings | None = None,
    stop: asyncio.Event | None = None,
    client: Client | None = None,
    ops_port: int = OPS_PORT,
    ops_host: str = "0.0.0.0",  # noqa: S104 - probes and scrapes come from outside the pod
    metrics_address: str = RUNTIME_METRICS_ADDRESS,
) -> None:
    """Run both workers until ``stop`` is set (``SIGTERM`` or ``SIGINT`` when none is given).

    ``client`` is for tests that already hold a connection; otherwise the process connects with
    its own runtime, whose Prometheus endpoint is ``metrics_address``.
    """
    setup_observability(settings)  # before build: IWD-10
    app_metrics().engine(engine_version)
    client = client or await connect(settings, build_runtime(settings, metrics_address))
    engine = await build(engine_settings or default_engine_settings())
    try:
        queues = settings.queues
        work_activities, control_activities = registrations.activities(engine, client)
        grace = timedelta(seconds=settings.worker_shutdown_grace_seconds)
        work = Worker(
            client,
            task_queue=queues.work,
            workflows=registrations.workflows,
            activities=work_activities,
            max_concurrent_activities=settings.work_slots,
            max_concurrent_workflow_tasks=settings.max_concurrent_workflow_tasks,
            graceful_shutdown_timeout=grace,
            interceptors=build_interceptors(settings, queues.work),
        )
        control = Worker(
            client,
            task_queue=queues.control,
            activities=control_activities,
            max_concurrent_activities=settings.max_concurrent_control_activities,
            graceful_shutdown_timeout=grace,
            interceptors=build_interceptors(settings, queues.control),
        )
        if stop is None:
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, stop.set)
        readiness = Readiness()
        readiness.checks.append(lambda: work.is_running and control.is_running)
        readiness.checks.append(_pools_answer(engine))
        if settings.temporal_tls_cert_path:
            cert = settings.temporal_tls_cert_path
            readiness.checks.append(lambda: certificate_seconds_left(cert) > 0)
        ops = await start_ops(settings, readiness, ops_port, ops_host)
        try:
            async with work, control:  # polling starts here
                readiness.ready = True
                log.info("polling", role=settings.worker_role, ops_port=ops.port)
                await stop.wait()
                readiness.ready = False  # leave rotation first, then drain within the grace period
                log.info("draining", grace_seconds=settings.worker_shutdown_grace_seconds)
            log.info("drained")  # leaving the block waited for the in-flight activities
        finally:
            await ops.stop()  # last of the servers, so /live and /metrics answer for the drain
            log.info("ops_stopped")
    finally:
        await engine.aclose()
        log.info("engine_closed")
        shutdown_observability()


REGISTRATIONS_MODULE = "llm_ingestion_workers.activities.build"


def load_registrations(settings: Settings) -> Registrations:
    """``activities.build.registrations(settings)``: the role's workflows and activity lists.

    Loaded by name because that module belongs to the activity rows and may not exist yet; a missing
    one stops the process with a plain message instead of polling with nothing registered.
    """
    try:
        module = importlib.import_module(REGISTRATIONS_MODULE)
    except ModuleNotFoundError:
        raise SystemExit(f"cannot start: {REGISTRATIONS_MODULE} is not built yet") from None
    registrations: Registrations = module.registrations(settings)
    return registrations


def main(*, ops_port: int = OPS_PORT, metrics_address: str = RUNTIME_METRICS_ADDRESS) -> None:
    """Console entry point. A bad or missing setting exits 2 naming the setting, never a value.

    The two addresses are the LLD's fixed ones; a test that starts the process beside other
    services passes free ones.
    """
    try:
        settings = Settings()  # type: ignore[call-arg]
    except ValidationError as e:
        for err in e.errors(include_input=False, include_url=False, include_context=False):
            where = ".".join(str(x) for x in err["loc"]).upper() or "settings"
            sys.stderr.write(f"invalid setting {where}: {err['msg']}\n")
        raise SystemExit(2) from None
    registrations = load_registrations(settings)
    asyncio.run(
        run(
            settings,
            registrations,
            engine_version=registrations.engine_version,
            ops_port=ops_port,
            metrics_address=metrics_address,
        )
    )


if __name__ == "__main__":
    main()
