"""W0.10 unit: the 14 metrics of LLD 14.1, their labels, the central labels, logs and tracing setup."""

from __future__ import annotations

import json
import logging
import re
import subprocess
import sys
from pathlib import Path

import pytest
from fastapicommon.metrics import metrics_registry
from fastapicommon.metrics.registry import COUNTER, GAUGE, HISTOGRAM, default_registry
from fastapicommon.telemetry import active_tracing_config, shutdown_tracing
from prometheus_client import CollectorRegistry, generate_latest
from temporalio.runtime import MetricBuffer, Runtime, TelemetryConfig

from llm_ingestion_workers.observability.app_metrics import app_metrics, outcome_of_kind
from llm_ingestion_workers.observability.interceptor import (
    MetricsInterceptor,
    activity_name,
    failure_of,
    outcome_of,
)
from llm_ingestion_workers.observability.metrics import ALLOWED_LABELS, PREFIX, Metrics, _attrs
from llm_ingestion_workers.observability.setup import (
    build_interceptors,
    build_runtime,
    platform_labels,
    setup_observability,
)
from llm_ingestion_workers.types import Outcome
from tests.support_wb import make_settings

ROOT = Path(__file__).resolve().parents[2]

# What a non-local environment must set (LLD 15), so Settings accepts an environment the registry refuses.
FULL = {
    "temporal_namespace": "ns",
    "temporal_tls_cert_path": "/c",
    "temporal_tls_key_path": "/k",
    "payload_codec_key_id": "k1",
    "payload_codec_key_path": "/key",
}

# LLD 14.1, in its order: name, type, labels, and which side records it (IWD-12).
TABLE = [
    ("activity_duration_seconds", HISTOGRAM, ("activity", "outcome"), "app"),
    ("activity_outcomes_total", COUNTER, ("activity", "kind", "code"), "app"),
    ("hold_waits_total", COUNTER, ("code", "stage"), "workflow"),
    ("hold_wait_seconds", HISTOGRAM, ("code",), "workflow"),
    ("admission_waits_total", COUNTER, (), "workflow"),
    ("workflow_ends_total", COUNTER, ("workflow", "end"), "workflow"),
    ("cancel_ack_seconds", HISTOGRAM, ("workflow",), "workflow"),
    ("cancel_ack_timeouts_total", COUNTER, ("workflow",), "workflow"),
    ("gone_total", COUNTER, ("workflow",), "workflow"),
    ("parse_pages_total", COUNTER, ("lane", "outcome"), "app"),
    ("continue_as_new_total", COUNTER, ("workflow",), "workflow"),
    ("erase_passes_total", COUNTER, ("scope", "clean"), "workflow"),
    ("slots_in_use", GAUGE, ("queue",), "app"),
    ("engine_info", GAUGE, ("engine_version",), "app"),
]


@pytest.fixture
def registry() -> CollectorRegistry:
    """A private collector registry with the platform identity set on it."""
    reg = CollectorRegistry()
    setup_observability(make_settings(), registry=reg)
    return reg


@pytest.mark.parametrize(("name", "kind", "labels", "side"), TABLE)
def test_every_metric_passes_the_platform_registrys_check(
    name: str, kind: str, labels: tuple[str, ...], side: str
) -> None:
    default_registry().check_custom(kind, PREFIX + name, labels, "llm", "llm-ingestion-workers")
    assert set(labels) <= ALLOWED_LABELS  # the closed list of LLD 14.2


def test_the_engines_own_label_pair_is_on_the_closed_list() -> None:
    default_registry().check_custom(
        COUNTER,
        PREFIX + "quarantine_total",
        ("reason", "class"),
        "llm",
        "llm-ingestion-workers",
    )
    assert {"reason", "class"} <= ALLOWED_LABELS


def test_a_label_off_the_list_raises_and_names_no_value() -> None:
    with pytest.raises(ValueError, match="tenant_id") as e:
        _attrs(tenant_id="11111111-1111-1111-1111-111111111111")
    assert "1111" not in str(e.value)


def _buffered_runtime() -> tuple[Runtime, MetricBuffer]:
    buffer = MetricBuffer(1000)
    return Runtime(telemetry=TelemetryConfig(metrics=buffer, attach_service_name=False)), buffer


def test_the_workflow_side_metrics_are_the_nine_of_the_lld_and_record() -> None:
    """Built on a real SDK meter (no server needed): names, kinds and labels as recorded."""
    runtime, buffer = _buffered_runtime()
    m = Metrics(runtime.metric_meter)
    m.hold_wait("embed_busy", "embed_store", 42.0)
    m.admission_wait()
    m.workflow_end("IngestVersionWorkflow", "indexed")
    m.cancel_ack("IngestVersionWorkflow", 0.4)
    m.cancel_ack_timeout("IngestVersionWorkflow")
    m.gone("IngestVersionWorkflow")
    m.continue_as_new("IngestVersionWorkflow")
    m.erase_pass("tenant", clean=False)
    seen = {u.metric.name: dict(u.attributes) for u in buffer.retrieve_updates()}
    wanted = {PREFIX + n for n, _, _, side in TABLE if side == "workflow"}
    assert set(seen) == wanted and len(wanted) == 9
    assert seen[PREFIX + "erase_passes_total"] == {"scope": "tenant", "clean": "false"}
    assert seen[PREFIX + "admission_waits_total"] == {}
    assert set().union(*(set(a) for a in seen.values())) <= ALLOWED_LABELS


def test_the_activity_side_metrics_are_the_five_of_the_lld(registry: CollectorRegistry) -> None:
    m = app_metrics()
    m.activity_done("parse", "hold", "embed_busy", 1.5)
    m.parse_pages("native", "success", 3)
    m.parse_pages("native", "success", 0)  # nothing to count
    with pytest.raises(ValueError, match="vocabulary"):
        m.parse_pages("native", "parsed", 1)
    m.slot_taken("llm-ingestion")
    m.engine("0.3.0")
    text = generate_latest(registry).decode()
    wanted = {PREFIX + n for n, _, _, side in TABLE if side == "app"}
    families = {ln.split()[2] for ln in text.splitlines() if ln.startswith("# TYPE ")}
    assert wanted <= families | {w.removesuffix("_total") for w in families}
    assert len(wanted) == 5
    assert app_metrics() is m  # one set per registry, so a second call cannot register twice


def test_the_central_labels_are_on_every_series_of_the_ops_registry(
    registry: CollectorRegistry,
) -> None:
    app_metrics().activity_done("chunk", "ok", "", 0.01)
    app_metrics().slot_taken("llm-ingestion")
    own = [
        ln
        for ln in generate_latest(registry).decode().splitlines()
        if ln.startswith(("platform_", PREFIX))
    ]
    assert own
    for line in own:
        for label in ('domain="llm"', 'service="llm-ingestion-workers"', 'environment="test"'):
            assert label in line, line[:120]


def test_the_runtime_gets_the_same_three_labels_as_global_tags() -> None:
    s = make_settings()
    assert platform_labels(s) == {
        "domain": "llm",
        "service": "llm-ingestion-workers",
        "environment": "test",
    }
    assert build_runtime(s, "127.0.0.1:0") is not None
    off = build_runtime(make_settings(enable_metrics=False))
    assert off is not None
    with pytest.raises(ValueError, match="environment"):
        platform_labels(make_settings(environment="production", **FULL))


def test_metrics_off_means_no_collectors_and_no_failure() -> None:
    """In a fresh process: the identity is process-wide, so an earlier test would hide the case."""
    code = (
        "from prometheus_client import CollectorRegistry\n"
        "from llm_ingestion_workers.observability.app_metrics import app_metrics, outcome_of_kind\n"
        "from llm_ingestion_workers.observability.setup import setup_observability\n"
        "from tests.support_wb import make_settings\n"
        "reg = CollectorRegistry()\n"
        "setup_observability(make_settings(enable_metrics=False), registry=reg)\n"
        "m = app_metrics()\n"
        "m.activity_done('x', 'ok', '', 1.0); m.slot_taken('q'); m.engine('1')\n"
        "assert m.enabled is False and list(reg.collect()) == []\n"
        "print('off-ok')\n"
    )
    done = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code], capture_output=True, text=True, check=False, cwd=ROOT
    )
    assert done.stdout.strip() == "off-ok", done.stderr


def test_a_bad_environment_stops_the_start() -> None:
    with pytest.raises(ValueError, match="environment"):
        setup_observability(
            make_settings(environment="production", **FULL), registry=CollectorRegistry()
        )


def test_the_process_identity_is_not_replaced_by_a_second_call_without_a_registry() -> None:
    """Both the process and the engine ask for the one identity; a real second one is refused."""
    from fastapicommon.metrics import MetricsIdentityMismatchError, MetricsOptions, init_metrics

    setup_observability(make_settings(), registry=CollectorRegistry())
    with pytest.raises(MetricsIdentityMismatchError):
        init_metrics(
            MetricsOptions(
                service_name="llm-ingestion-workers",
                build_version="t1",
                domain="llm",
                environment="dev",  # a second identity
            )
        )
    assert metrics_registry() is not None


def test_logs_are_one_json_line_in_production_and_carry_the_sdk_loggers(
    capfd: pytest.CaptureFixture[str],
) -> None:
    from fastapicommon.logging import get_logger

    prod = make_settings(
        environment="prod",
        temporal_namespace="ns",
        temporal_tls_cert_path="/c",
        temporal_tls_key_path="/k",
        payload_codec_key_id="k1",
        payload_codec_key_path="/key",
        enable_metrics=False,
    )
    setup_observability(prod, registry=CollectorRegistry())
    get_logger("t").warning("polling", queue="llm-ingestion")
    logging.getLogger("temporalio.worker").warning("sdk says hello")
    lines = [json.loads(x) for x in capfd.readouterr().err.strip().splitlines()]
    assert {"msg": "polling", "level": "warn"}.items() <= lines[-2].items()
    assert lines[-2]["queue"] == "llm-ingestion"
    assert lines[-1]["msg"] == "sdk says hello"


def test_tracing_is_installed_only_where_an_endpoint_is_set() -> None:
    try:
        setup_observability(make_settings(), registry=CollectorRegistry())
        assert active_tracing_config() is None
        assert [type(i).__name__ for i in build_interceptors(make_settings(), "q")] == [
            "MetricsInterceptor"
        ]
        traced = make_settings(otel_exporter_otlp_endpoint="http://127.0.0.1:1")
        assert [type(i).__name__ for i in build_interceptors(traced, "q")] == [
            "TracingInterceptor",
            "MetricsInterceptor",
        ]
        setup_observability(traced, registry=CollectorRegistry())
        config = active_tracing_config()
        assert config is not None and config.service_name == "llm-ingestion-workers"
    finally:
        shutdown_tracing()


def test_the_interceptor_reads_outcomes_names_and_failures() -> None:
    from temporalio import activity
    from temporalio.exceptions import ApplicationError

    @activity.defn(name="registered_name")
    async def fn() -> None:  # pragma: no cover - only its definition is read
        return None

    assert activity_name(fn) == "registered_name"
    assert activity_name(lambda: None) == "<lambda>"
    assert outcome_of(Outcome(kind="hold", code="embed_busy")) == ("hold", "embed_busy")
    assert outcome_of("not an outcome") == ("ok", "")
    assert outcome_of(Outcome(kind="ok")) == ("ok", "")
    assert failure_of(ApplicationError("x", type="Transient")) == ("error", "Transient")
    assert failure_of(ValueError("a secret")) == ("error", "ValueError")  # the class, never text
    assert MetricsInterceptor("q").intercept_activity(object())  # type: ignore[arg-type]


def test_activity_kinds_fold_into_the_registrys_three_outcomes(registry: CollectorRegistry) -> None:
    assert [outcome_of_kind(k) for k in ("ok", "hold", "quarantine", "gone", "wait", "refuse")] == [
        "success", "failure", "failure", "failure", "failure", "failure",
    ]  # fmt: skip
    assert outcome_of_kind("error") == "error"
    app_metrics().activity_done("parse", "hold", "embed_busy", 1.5)
    text = generate_latest(registry).decode()
    assert re.search(r'activity_duration_seconds_count\{activity="parse".*outcome="failure"', text)
    assert re.search(
        r'activity_outcomes_total\{activity="parse",code="embed_busy".*kind="hold"', text
    )
