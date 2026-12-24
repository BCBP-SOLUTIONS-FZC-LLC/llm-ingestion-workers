"""Logging, metrics, tracing and the Temporal runtime of a worker process (LLD 14.1 to 14.4).

Two Prometheus endpoints exist, by design (IWD-12):

* the **ops server** (``ops.py``, port 8080) serves ``/metrics`` from ``fastapicommon``: the five
  activity- and process-side ``llm_ingestion_workers_*`` metrics, the engine's own, and
  ``platform_*``;
* the **Temporal runtime** below serves the SDK's own telemetry and the nine workflow-side metrics
  (``metrics.py``) on port 9464.

``platform_labels`` is the one place that says which ``domain``, ``service`` and ``environment``
every series carries: ``init_metrics`` stamps them on the first endpoint and the runtime's
``global_tags`` stamp the same three on the second.

Logs and the tracer provider come from ``fastapicommon``, the same setup the engine logs through, so
the process has one log format. ``configure_logging`` installs its handler on the root logger, so
the SDK's Python loggers come out in that format too. Workflow code keeps the SDK's workflow logger.
"""

from __future__ import annotations

from typing import Any

from fastapicommon.logging import configure_logging
from fastapicommon.metrics import MetricsOptions, init_metrics
from fastapicommon.metrics.registry import default_registry
from fastapicommon.telemetry import TracingConfig, init_tracing, shutdown_tracing
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig
from temporalio.worker import Interceptor

from llm_ingestion_workers.config import Settings
from llm_ingestion_workers.observability.app_metrics import app_metrics
from llm_ingestion_workers.observability.interceptor import MetricsInterceptor
from llm_ingestion_workers.observability.metrics import BUCKETS

SERVICE_NAME = "llm-ingestion-workers"
RUNTIME_METRICS_ADDRESS = "0.0.0.0:9464"  # noqa: S104 - scraped from outside the pod (LLD 14.1)


def platform_labels(settings: Settings) -> dict[str, str]:
    """The three central labels, from the one place both endpoints read them.

    ``environment`` is checked against the registry's vocabulary here as ``init_metrics`` does, so
    a bad ``APP_ENV`` fails the start on either path.
    """
    return {
        "domain": settings.observability_domain,
        "service": SERVICE_NAME,
        "environment": default_registry().normalize_environment(settings.environment),
    }


def build_runtime(settings: Settings, bind_address: str = RUNTIME_METRICS_ADDRESS) -> Runtime:
    """The process runtime; it serves no metrics where ``ENABLE_METRICS`` is false."""
    if not settings.enable_metrics:
        return Runtime(telemetry=TelemetryConfig())
    return Runtime(
        telemetry=TelemetryConfig(
            metrics=PrometheusConfig(bind_address=bind_address, histogram_bucket_overrides=BUCKETS),
            global_tags=platform_labels(settings),
            attach_service_name=False,  # the SDK's own label; ours is `service`, in global_tags
        )
    )


def build_interceptors(settings: Settings, queue: str) -> list[Interceptor]:
    """Tracing where an exporter endpoint is set, and the metrics interceptor of ``queue``.

    The SDK's tracing interceptor carries the trace context the starter put in the headers through
    every activity and child workflow, so one trace covers a request, its workflow and each
    activity. Spans hold codes and counts only.
    """
    out: list[Interceptor] = []
    if settings.otel_exporter_otlp_endpoint:
        from temporalio.contrib.opentelemetry import TracingInterceptor

        out.append(TracingInterceptor())
    out.append(MetricsInterceptor(queue))
    return out


def setup_observability(settings: Settings, *, registry: Any = None) -> None:
    """Platform logging; platform metrics where enabled; a tracer provider where configured.

    Call it once, before the engine is built (IWD-10): the engine registers its own collector under
    whatever identity is active then. ``init_metrics`` validates the identity against the platform
    registry (domain ``llm``, this service, a known environment) and the process fails to start on
    a bad one. ``registry`` is for tests: a private ``prometheus_client`` collector registry.
    """
    configure_logging(level=settings.log_level or None, environment=settings.environment or None)
    if settings.enable_metrics:
        labels = platform_labels(settings)
        init_metrics(
            MetricsOptions(
                service_name=SERVICE_NAME,
                build_version=settings.build_id,
                domain=labels["domain"],
                environment=labels["environment"],
            ),
            registry=registry,
        )
    app_metrics()  # built now, so a bad name fails the start, not an activity
    if settings.otel_exporter_otlp_endpoint:
        init_tracing(
            TracingConfig.from_env(
                service_name=SERVICE_NAME,
                service_version=settings.build_id,
                domain=settings.observability_domain,
                environment=settings.environment,
                endpoint=settings.otel_exporter_otlp_endpoint,
            )
        )


def shutdown_observability() -> None:
    """Flush and stop the tracer provider at process shutdown (nothing if none was installed)."""
    shutdown_tracing()
