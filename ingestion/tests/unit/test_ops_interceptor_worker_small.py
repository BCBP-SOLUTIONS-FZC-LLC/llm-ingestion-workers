"""Unit tests of the ops server, the activity interceptor, the app metrics and worker helpers.

The ops server is started for real on port 0 and called over HTTP. A ``scripted`` double below is
fault injection of our own code, not a stand-in for a peer.
"""

from __future__ import annotations

import asyncio
import datetime
import socket
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from prometheus_client import CollectorRegistry
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers import worker
from llm_ingestion_workers.observability import app_metrics as am
from llm_ingestion_workers.observability.interceptor import MetricsInterceptor
from llm_ingestion_workers.observability.ops import (
    OpsServerError,
    Readiness,
    start_ops,
)
from llm_ingestion_workers.observability.setup import setup_observability
from llm_ingestion_workers.types import Outcome
from tests.support_wb import make_settings


@pytest.fixture
def registry() -> CollectorRegistry:
    """A private collector registry with the platform identity set on it."""
    reg = CollectorRegistry()
    setup_observability(make_settings(), registry=reg)
    return reg


# ---- ops server -------------------------------------------------------------------------------


async def _get(port: int, path: str) -> httpx.Response:
    async with httpx.AsyncClient() as client:
        return await client.get(f"http://127.0.0.1:{port}{path}")


async def test_readiness_flag_and_every_check() -> None:
    calls: list[str] = []

    async def late() -> bool:
        calls.append("late")
        return True

    assert await Readiness().ok() is False  # the flag is not set
    ok = Readiness(ready=True, checks=[lambda: True, late])
    assert await ok.ok() is True and calls == ["late"]
    assert await Readiness(ready=True, checks=[lambda: False, late]).ok() is False
    assert await Readiness(ready=True, checks=[late, lambda: False]).ok() is False


async def test_ops_server_serves_probes_and_metrics(registry: CollectorRegistry) -> None:
    readiness = Readiness()
    ops = await start_ops(make_settings(), readiness, 0, "127.0.0.1")
    try:
        assert (await _get(ops.port, "/health")).status_code == 200
        assert (await _get(ops.port, "/live")).status_code == 200
        assert (await _get(ops.port, "/ready")).status_code == 503
        readiness.ready = True
        assert (await _get(ops.port, "/ready")).status_code == 200
        readiness.checks.append(lambda: False)
        assert (await _get(ops.port, "/ready")).status_code == 503
        assert (await _get(ops.port, "/metrics")).status_code == 200
    finally:
        await ops.stop()
        await ops.stop()  # safe twice


async def test_ops_server_refuses_a_taken_port(registry: CollectorRegistry) -> None:
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        with pytest.raises(OpsServerError):
            await asyncio.wait_for(start_ops(make_settings(), Readiness(), port, "127.0.0.1"), 10)


# ---- interceptor ------------------------------------------------------------------------------


class _Next:
    """Scripted: fault injection of our own code, not a stand-in for a peer."""

    def __init__(self, result: Any = None, exc: BaseException | None = None) -> None:
        self.result, self.exc = result, exc

    async def execute_activity(self, input: Any) -> Any:  # noqa: A002
        if self.exc:
            raise self.exc
        return self.result


def _input(*args: Any) -> Any:
    def an_activity() -> None: ...

    return SimpleNamespace(fn=an_activity, args=list(args))


def _wrap(next_: _Next) -> Any:
    return MetricsInterceptor("q-test").intercept_activity(next_)  # type: ignore[arg-type]


async def test_interceptor_counts_an_outcome_and_frees_the_slot(
    registry: CollectorRegistry,
) -> None:
    arg = SimpleNamespace(trace_id="t", correlation_id="c")
    result = Outcome(kind="hold", code="some_code")
    got = await _wrap(_Next(result)).execute_activity(_input(arg))
    assert got is result
    text = "".join(
        s.name + str(s.labels) + str(s.value)
        for fam in registry.collect()
        for s in fam.samples
        if "activity_outcomes_total" in s.name
    )
    assert "hold" in text and "some_code" in text
    # no argument at all is fine too
    await _wrap(_Next(None)).execute_activity(_input())


async def test_interceptor_counts_an_error_and_reraises(registry: CollectorRegistry) -> None:
    boom = ApplicationError("x", type="KeyDown")
    with pytest.raises(ApplicationError):
        await _wrap(_Next(exc=boom)).execute_activity(_input())
    with pytest.raises(RuntimeError):
        await _wrap(_Next(exc=RuntimeError("y"))).execute_activity(_input())
    codes = {
        s.labels.get("code")
        for fam in registry.collect()
        for s in fam.samples
        if "activity_outcomes_total" in s.name
    }
    assert {"KeyDown", "RuntimeError"} <= codes


async def test_interceptor_counts_a_cancellation_as_error(registry: CollectorRegistry) -> None:
    with pytest.raises(asyncio.CancelledError):
        await _wrap(_Next(exc=asyncio.CancelledError())).execute_activity(_input())
    codes = {
        s.labels.get("code")
        for fam in registry.collect()
        for s in fam.samples
        if "activity_outcomes_total" in s.name
    }
    assert "Cancelled" in codes


# ---- app metrics ------------------------------------------------------------------------------


def _certificate(path: Path, *, days: int) -> None:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "t")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now - datetime.timedelta(days=2))
        .not_valid_after(now + datetime.timedelta(days=days))
        .sign(key, hashes.SHA256())
    )
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))


def test_certificate_seconds_left(tmp_path: Path) -> None:
    live, dead, junk = tmp_path / "a.pem", tmp_path / "b.pem", tmp_path / "c.pem"
    _certificate(live, days=1)
    _certificate(dead, days=-1)
    junk.write_text("not a certificate")
    assert 80_000 < am.certificate_seconds_left(str(live)) <= 86_400
    assert am.certificate_seconds_left(str(dead)) == 0.0
    assert am.certificate_seconds_left(str(junk)) == 0.0
    assert am.certificate_seconds_left(str(tmp_path / "missing")) == 0.0


def test_app_metrics_do_nothing_where_metrics_are_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(am, "platform_metrics_enabled", lambda: False)
    monkeypatch.setattr(am, "_disabled", None)
    m = am.app_metrics()
    assert m.enabled is False and am.app_metrics() is m
    m.activity_done("a", "ok", "", 0.1)
    m.parse_pages("l", "success", 3)
    m.slot_taken("q")
    m.slot_freed("q")
    m.engine("1.0")
    with pytest.raises(ValueError):
        m.parse_pages("l", "bogus", 1)


def test_app_metrics_record_pages_and_engine(registry: CollectorRegistry) -> None:
    m = am.app_metrics()
    m.parse_pages("native", "success", 4)
    m.parse_pages("native", "success", 0)
    m.engine("9.9.9")
    pages = {
        (x.labels["lane"], x.labels["outcome"]): x.value
        for fam in registry.collect()
        for x in fam.samples
        if x.name == "llm_ingestion_workers_parse_pages_total"
    }
    assert pages == {("native", "success"): 4.0}
    info = [
        x.labels["engine_version"]
        for fam in registry.collect()
        for x in fam.samples
        if x.name == "llm_ingestion_workers_engine_info"
    ]
    assert info == ["9.9.9"]


# ---- worker helpers ---------------------------------------------------------------------------


def test_tls_config_reads_the_mounted_files(tmp_path: Path) -> None:
    assert worker.tls_config(make_settings()) is False
    cert, key = tmp_path / "c", tmp_path / "k"
    cert.write_bytes(b"cert")
    key.write_bytes(b"key")
    got = worker.tls_config(
        make_settings(temporal_tls_cert_path=str(cert), temporal_tls_key_path=str(key))
    )
    assert got.client_cert == b"cert" and got.client_private_key == b"key"  # type: ignore[union-attr]


def test_data_converter_encrypts_only_where_a_key_is_set(tmp_path: Path) -> None:
    from temporalio.converter import DataConverter

    assert worker.data_converter(make_settings()) is DataConverter.default
    keyfile = tmp_path / "key"
    keyfile.write_bytes(b"k" * 32)
    conv = worker.data_converter(
        make_settings(payload_codec_key_id="k1", payload_codec_key_path=str(keyfile))
    )
    assert conv.payload_codec is not None


class _Runner:
    """Scripted: fault injection of our own code, not a stand-in for a peer."""

    def __init__(self, mode: str) -> None:
        self.mode = mode

    async def run(self, tenant: Any, fn: Any) -> Any:
        if self.mode == "raise":
            raise ConnectionError
        if self.mode == "hang":
            await asyncio.sleep(60)
        return await fn(None)


def _engine(mode: str) -> Any:
    return SimpleNamespace(context=SimpleNamespace(runner=_Runner(mode)))


async def test_pools_answer_true_false_on_error_and_on_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert await worker._pools_answer(_engine("ok"))() is True
    assert await worker._pools_answer(_engine("raise"))() is False
    monkeypatch.setattr(worker, "POOL_PROBE_SECONDS", 0.05)
    assert await worker._pools_answer(_engine("hang"))() is False
