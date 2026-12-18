# ADR-0004: Two named exceptions to "fastapicommon only" (IWD-12)

Status: accepted. Source: Ingestion Workers LLD 3.3 (IWD-5, IWD-12), 14.1; the Worker Pool's ADR-0006.

## Context

Logs, metrics and traces go through `fastapicommon` only (IWD-5). Two things cannot.

## Decision

1. Temporal's own runtime telemetry (schedule-to-start, task failures, backlog) is served by the
   Temporal SDK on a second port, 9464. `fastapicommon` cannot emit it.
2. Workflow code runs in Temporal's sandbox and may not import `fastapicommon` (IWD-1). The nine
   metrics that can only be recorded inside a workflow use `workflow.metric_meter()` and are served
   on the same port 9464.

Everything recorded from an activity or the worker process is a `fastapicommon` collector, served by
the ops server's `/metrics` on port 8080.

The Temporal runtime is built with the same central labels (`domain`, `service`, `environment`) as
`global_tags`, so both endpoints carry them, and the metrics lint checks both scrapes.

## Consequences

- The pod has two scrape endpoints. The chart names both ports (`ops`, `sdk-metrics`) and one
  PodMonitor, off by default, scrapes both (option A of the Worker Pool). Whether Platform scrapes
  or takes OTLP is Platform's to say (IOQ-20).
- `worker.py` initialises the `fastapicommon` metrics once, before `ingestion.engine.bootstrap.build`
  (IWD-10).
- No other direct use of `logging`, `structlog`, `prometheus_client`, `opentelemetry` or `print` is
  allowed; the architecture test fails on one.
