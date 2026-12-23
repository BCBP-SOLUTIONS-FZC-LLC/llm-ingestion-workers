"""W0.8, W0.9 and W0.10 content checks on a real Temporal dev server and the real engine.

See ``tests/support_wb_stack.py`` for what runs. The lint over the same scrapes is
``test_metrics_lint.py``.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import os
import re
import signal
import subprocess
import sys
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from ingestion.engine import ENGINE_API_VERSION
from ingestion.engine.bootstrap import build
from pydantic import ValidationError
from temporalio.client import Client

from llm_ingestion_workers import worker as worker_mod
from llm_ingestion_workers.codec.payload_codec import AesGcmPayloadCodec, CodecKeyError
from llm_ingestion_workers.observability.metrics import PREFIX
from llm_ingestion_workers.observability.ops import OpsServerError, Readiness, start_ops
from llm_ingestion_workers.queues import INGEST_QUEUE
from tests.integration import worker_probe
from tests.support_wb import free_port, make_settings
from tests.support_wb_stack import (
    Running,
    Stack,
    engine_settings,
    finish,
    get,
    run_and_scrape,
    stack,  # noqa: F401 - the fixture
    stack_is_up,  # noqa: F401 - the autouse fixture
    start,
    until_ready,
)

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


async def test_run_polls_both_queues_and_the_metrics_are_where_the_lld_puts_them(
    stack: Stack,  # noqa: F811
) -> None:
    ops, runtime = await run_and_scrape(stack, "wb-probe-1")
    # activity side, on the ops endpoint (fastapicommon)
    assert re.search(r'activity_outcomes_total\{activity="chunk".*kind="ok"', ops)
    assert 'kind="hold"' in ops and 'code="embed_busy"' in ops
    assert 'kind="error"' in ops and 'code="Transient"' in ops
    assert PREFIX + "activity_duration_seconds_bucket" in ops
    assert re.search(PREFIX + r'slots_in_use\{.*queue="llm-ingestion"', ops)
    assert re.search(PREFIX + r'slots_in_use\{.*queue="llm-ingestion-control"', ops)
    assert f'engine_version="{ENGINE_API_VERSION}"' in ops
    assert "platform_" in ops  # fastapicommon's own series on the same page
    # IWD-10, the second reason: the engine was built after the identity, so its collector is there
    assert "# TYPE " + PREFIX + "quarantine_total counter" in ops
    # workflow side, on the runtime endpoint (Temporal's meter)
    for name in (
        "hold_waits_total", "hold_wait_seconds_count", "admission_waits_total",
        "workflow_ends_total", "cancel_ack_seconds_count", "cancel_ack_timeouts_total",
        "gone_total", "continue_as_new_total", "erase_passes_total",
    ):  # fmt: skip
        assert PREFIX + name in runtime, name
    assert "temporal_" in runtime  # the SDK's own telemetry shares that endpoint
    # a workflow-side metric is not on the ops endpoint, an activity-side one not on the runtime's
    assert PREFIX + "hold_waits_total" not in ops
    assert PREFIX + "activity_outcomes_total" not in runtime
    # no id or content in any label of either page
    for text in (ops, runtime):
        assert not re.search(r'[{,](tenant|tender|document|version|workflow|request)_id="', text)


async def test_ready_is_503_until_polling_and_503_again_while_draining(stack: Stack) -> None:  # noqa: F811
    r = await start(stack)
    try:
        await until_ready(r)
        assert (await get(r.ops + "/ready")).status_code == 200
        r.stop.set()
        for _ in range(100):
            if (await get(r.ops + "/ready")).status_code == 503:
                break
            await asyncio.sleep(0.02)
        else:
            raise AssertionError("/ready never went 503 once the stop began")
    finally:
        await asyncio.wait_for(r.task, 30)


async def test_sigterm_drains_the_in_flight_activity_then_stops_ops_then_the_engine(
    stack: Stack,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """LLD 12.4: /ready 503 at once, the running activity finishes, then ops, engine and tracer."""
    events: list[str] = []

    class Recorder:
        def info(self, event: str, **fields: object) -> None:
            events.append(event)

        warning = info

    monkeypatch.setattr(worker_mod, "log", Recorder())
    original_aclose = worker_mod.Engine.aclose

    async def aclose(self: worker_mod.Engine) -> None:
        events.append("engine_close_called")
        await original_aclose(self)

    monkeypatch.setattr(worker_mod.Engine, "aclose", aclose)
    handlers = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    worker_probe.IN_FLIGHT.clear()
    # stop=None: the worker installs its own SIGTERM handler, as in production
    r = await start_unstopped(stack)
    try:
        await until_ready(r)
        handle = await stack.env.client.start_workflow(
            worker_probe.Probe.run, 3.0, id="wb-drain", task_queue=INGEST_QUEUE
        )
        await asyncio.wait_for(worker_probe.IN_FLIGHT.wait(), 20)  # the activity is running
        os.kill(os.getpid(), signal.SIGTERM)
        for _ in range(100):
            if (await get(r.ops + "/ready")).status_code == 503:
                break
            await asyncio.sleep(0.05)
        else:
            raise AssertionError("/ready never went 503 during the drain")
        assert "drained" not in events  # still draining
        assert (await get(r.ops + "/live")).status_code == 200  # ops answers during the drain
        assert (await get(r.ops + "/metrics")).status_code == 200
        await asyncio.wait_for(r.task, 30)  # no SystemExit and no re-raised signal
        # the drain let the in-flight activity finish and record its result; the workflow itself
        # carries on on another pod (this worker stopped polling), so it is running, not failed
        history = await handle.fetch_history()
        done = [e for e in history.events if e.HasField("activity_task_completed_event_attributes")]
        failed = [e for e in history.events if e.HasField("activity_task_failed_event_attributes")]
        assert len(done) == 1 and not failed
        assert (await handle.describe()).status.name == "RUNNING"
        await handle.terminate()
    finally:
        for sig, handler in handlers.items():
            signal.signal(sig, handler)
    order = [
        "polling",
        "draining",
        "drained",
        "ops_stopped",
        "engine_close_called",
        "engine_closed",
    ]
    assert [e for e in events if e in order] == order, events


async def start_unstopped(stack: Stack) -> Running:  # noqa: F811
    """``start`` with no stop event, so ``run`` installs the signal handlers."""
    from prometheus_client import CollectorRegistry

    from llm_ingestion_workers.observability.setup import setup_observability

    setup_observability(stack.settings, registry=CollectorRegistry())
    port = free_port()
    from tests.support_wb_stack import registrations

    task = asyncio.create_task(
        worker_mod.run(
            stack.settings,
            registrations(),
            engine_version=ENGINE_API_VERSION,
            engine_settings=engine_settings(),
            client=stack.env.client,
            ops_port=port,
            ops_host="127.0.0.1",
        )
    )
    return Running(f"http://127.0.0.1:{port}", asyncio.Event(), task)


def _cert(path: Path, *, expired: bool) -> str:
    """A real self-signed certificate, valid or expired."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "wb-test")])
    now = dt.datetime.now(dt.UTC)
    start, end = (
        (now - dt.timedelta(days=10), now - dt.timedelta(days=1))
        if expired
        else (now - dt.timedelta(days=1), now + dt.timedelta(days=30))
    )
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(start)
        .not_valid_after(end)
        .sign(key, hashes.SHA256())
    )
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return str(path)


@pytest.mark.parametrize("expired", [False, True])
async def test_readiness_follows_the_client_certificate(
    stack: Stack,  # noqa: F811
    tmp_path: Path,
    expired: bool,
) -> None:
    """A lapsed certificate takes the pod out of rotation. ``connect`` is bypassed (a dev server
    takes no TLS), so only the readiness check reads the file."""
    cert = _cert(tmp_path / "tls.crt", expired=expired)
    settings = make_settings(temporal_tls_cert_path=cert, temporal_tls_key_path=cert)
    r = await start(stack, settings=settings)
    try:
        if expired:
            await asyncio.sleep(2)
            assert r.task.done() is False
            assert (await get(r.ops + "/ready")).status_code == 503
        else:
            await until_ready(r)
    finally:
        await finish(r)


async def test_the_pool_probe_is_true_on_a_live_engine_and_false_on_a_closed_one() -> None:
    from prometheus_client import CollectorRegistry

    from llm_ingestion_workers.observability.setup import setup_observability

    setup_observability(make_settings(), registry=CollectorRegistry())  # identity before build
    engine = await build(engine_settings())
    probe = worker_mod._pools_answer(engine)  # noqa: SLF001
    assert await probe() is True
    await engine.aclose()
    assert await probe() is False


async def test_readiness_follows_a_failing_pool_check() -> None:
    from llm_ingestion_workers.observability.ops import Readiness

    state = {"ok": True}

    async def pools() -> bool:
        return state["ok"]

    ready = Readiness(ready=True, checks=[pools, lambda: True])
    assert await ready.ok() is True
    state["ok"] = False
    assert await ready.ok() is False
    assert await Readiness(ready=False).ok() is False


async def test_ops_server_probes_and_a_taken_port() -> None:
    settings = make_settings()
    from prometheus_client import CollectorRegistry

    from llm_ingestion_workers.observability.setup import setup_observability

    setup_observability(settings, registry=CollectorRegistry())
    readiness = Readiness()
    ops = await start_ops(settings, readiness, 0, "127.0.0.1")
    try:
        base = f"http://127.0.0.1:{ops.port}"
        assert (await get(base + "/health")).status_code == 200
        assert (await get(base + "/live")).status_code == 200
        assert (await get(base + "/ready")).status_code == 503  # not polling yet
        readiness.ready = True
        assert (await get(base + "/ready")).status_code == 200
        assert (await get(base + "/nope")).status_code == 404
        scrape = await get(base + "/metrics")
        assert scrape.status_code == 200 and "platform_" in scrape.text

        def boom() -> bool:
            raise RuntimeError("secret text")

        readiness.checks.append(boom)  # a raising check is "not ready", never a 500
        assert (await get(base + "/ready")).status_code == 503
        with pytest.raises(OpsServerError):
            await asyncio.wait_for(start_ops(settings, Readiness(), ops.port, "127.0.0.1"), 10)
    finally:
        await ops.stop()
        await ops.stop()  # safe twice


async def test_connect_uses_the_encrypting_converter_and_the_runtime(
    stack: Stack,  # noqa: F811
    tmp_path: Path,
) -> None:
    from llm_ingestion_workers.observability.setup import build_runtime

    key = tmp_path / "key"
    key.write_bytes(b"k" * 32)
    cfg = stack.env.client.service_client.config
    settings = make_settings(
        temporal_address=cfg.target_host, payload_codec_key_id="k1", payload_codec_key_path=str(key)
    )
    client = await worker_mod.connect(settings, build_runtime(settings, f"127.0.0.1:{free_port()}"))
    assert isinstance(client, Client)
    assert isinstance(client.data_converter.payload_codec, AesGcmPayloadCodec)
    assert client.namespace == "default"


def test_the_pod_refuses_to_start_without_tls_codec_key_or_namespace_outside_dev() -> None:
    full = {
        "temporal_namespace": "llm-ingestion-prod",
        "temporal_tls_cert_path": "/c",
        "temporal_tls_key_path": "/k",
        "payload_codec_key_id": "k1",
        "payload_codec_key_path": "/key",
    }
    make_settings(environment="prod", **full)  # complete: accepted
    for missing in full:
        with pytest.raises(ValidationError, match=missing.upper()):
            make_settings(environment="prod", **{k: v for k, v in full.items() if k != missing})


def test_a_missing_or_short_codec_key_file_stops_the_start(tmp_path: Path) -> None:
    gone = make_settings(payload_codec_key_id="k1", payload_codec_key_path=str(tmp_path / "none"))
    with pytest.raises(CodecKeyError):
        worker_mod.data_converter(gone)
    short = tmp_path / "short"
    short.write_bytes(b"x")
    with pytest.raises(CodecKeyError):
        worker_mod.data_converter(
            make_settings(payload_codec_key_id="k1", payload_codec_key_path=str(short))
        )
    assert worker_mod.data_converter(make_settings()).payload_codec is None  # local only


def test_tls_files_are_read_and_both_are_needed(tmp_path: Path) -> None:
    assert worker_mod.tls_config(make_settings()) is False
    cert, key = tmp_path / "c", tmp_path / "k"
    cert.write_bytes(b"CERT")
    key.write_bytes(b"KEY")
    tls = worker_mod.tls_config(
        make_settings(temporal_tls_cert_path=str(cert), temporal_tls_key_path=str(key))
    )
    assert not isinstance(tls, bool)
    assert tls.client_cert == b"CERT" and tls.client_private_key == b"KEY"


@pytest.mark.parametrize(
    ("order", "observer_active"), [("identity_first", True), ("build_first", False)]
)
def test_the_engine_registers_its_collector_only_if_the_identity_came_first(
    order: str, observer_active: bool
) -> None:
    """IWD-10, on the real engine in a fresh process (the identity is process-wide).

    The wrong order does not fail: the engine's observer silently has no collectors, which is why
    ``worker.run`` fixes the order and the architecture test pins it.
    """
    code = (
        "import asyncio, sys\n"
        "from ingestion.engine.bootstrap import build\n"
        "from llm_ingestion_workers.observability.setup import setup_observability\n"
        "from tests.support_wb import make_settings\n"
        "from tests.support_wb_stack import engine_settings\n"
        "async def main():\n"
        "    if sys.argv[1] == 'identity_first':\n"
        "        setup_observability(make_settings())\n"
        "    engine = await build(engine_settings())\n"
        "    print('active=' + str(engine.context.observer.active))\n"
        "    await engine.aclose()\n"
        "asyncio.run(main())\n"
    )
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code, order], capture_output=True, text=True, check=False, cwd=ROOT
    )
    assert f"active={observer_active}" in done.stdout, done.stderr[-500:]


def test_main_with_no_environment_exits_2_naming_settings_and_no_value() -> None:
    """The image's entry point: ``python -m llm_ingestion_workers.worker`` with nothing set."""
    env = {k: v for k, v in os.environ.items() if k.upper() not in _SETTING_NAMES}
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "llm_ingestion_workers.worker"],
        capture_output=True, text=True, check=False, cwd="/", env=env,
    )  # fmt: skip
    assert done.returncode == 2, done.stderr
    assert "WORKER_ROLE" in done.stderr and "TEMPORAL_ADDRESS" in done.stderr
    assert "Traceback" not in done.stderr


def test_main_with_a_secret_set_never_prints_it() -> None:
    env = {k: v for k, v in os.environ.items() if k.upper() not in _SETTING_NAMES}
    env |= {
        "OPENBAO_TOKEN_FILE": "/s3cr3t-token-path",
        "WORKER_ROLE": "erase",
        "TEMPORAL_ADDRESS": "x:1",
        "APP_ENV": "local",
    }
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-m", "llm_ingestion_workers.worker"],
        capture_output=True, text=True, check=False, cwd="/", env=env,
    )  # fmt: skip
    assert done.returncode == 2 and "OPENBAO_TOKEN_FILE" in done.stderr
    assert "s3cr3t-token-path" not in done.stderr + done.stdout


_SETTING_NAMES = {f.upper() for f in worker_mod.Settings.model_fields} | {"APP_ENV", "ENVIRONMENT"}


def test_a_missing_registrations_module_stops_the_start_with_a_plain_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker_mod, "REGISTRATIONS_MODULE", "llm_ingestion_workers.no_such_module")
    with pytest.raises(SystemExit, match="not built yet"):
        worker_mod.load_registrations(make_settings())
