# Load test plan: Ingestion Workers

Row W8.4 (Ingestion Workers LLD 17.1, 16.3). This is the plan, committed so that the first run on a
real cluster starts from it. **Nothing here has been run**: the tests need a cluster, the platform's
KEDA Temporal scaler (IOQ-9) and real documents. Every number below is a design default from the
LLD, not a measurement, and no pass criterion is invented: where the LLD states none, the first
measurement sets it and the plan says so.

## What is measured, and with what

The series are the ones in `docs/observability/metric-registry.md`; a load test adds no metric.

| Question | Series |
|---|---|
| Is a queue served | `temporal_activity_schedule_to_start_latency_bucket`, `temporal_num_pollers` by `task_queue` |
| How many slots are busy | `llm_ingestion_workers_slots_in_use` by `queue` |
| How long admission waits | `llm_ingestion_workers_admission_waits_total`, `llm_ingestion_workers_hold_waits_total{code="admission"}` |
| How many pods | the `Deployment` replica count and the KEDA `ScaledObject` status |
| Did erases finish | `llm_ingestion_workers_workflow_ends_total{workflow="erase"}`, `llm_ingestion_workers_erase_passes_total` |

## 1. Admission under a burst

*Setup.* A real cluster, the Ingestion Service's per-tenant cap (`admit.tenant_parsing_max`, the
engine's `admit_version`, LLD 8.3, EA-4), documents from Tender's test set.

*Run.* One tenant sends N versions at once (N well above the cap); a second tenant sends a few
during the burst.

*Read.* How many of the first tenant's versions are `parsing` at any time (the cap, not more); how
long the second tenant's first version waits to be admitted; that a wait is not active time (the
workflow bound is not used up by it).

*Not tested:* the order across tenants. The round-robin is **deferred by the owner** (decision of 21
December 2026, Ingestion Service LLD 17.3), so the per-tenant cap is the whole of fairness and the
second tenant's wait is **recorded, not asserted**. Reopen when the round-robin is reopened (row
W5.3).

*Pass.* The cap is never exceeded; no version is quarantined for waiting. The acceptable wait of the
second tenant is set from the first measurement (the LLD gives none).

## 2. Scaling on backlog

*Setup.* The ingest `ScaledObject` (one pod per queued activity on `llm-ingestion`, between 2 and 10,
one parse slot per pod, LLD 16.3) and the erase one (one pod per 20 queued activities, between 1 and
2), both from the chart with `autoscaling.enabled`.

*Run.* Fill `llm-ingestion` with N queued parses; hold; drain. Repeat on `llm-ingestion-erase` with
document erases.

*Read.* Replicas against queue depth over time; schedule-to-start on the work queue while it is
scaling; that the control queues' schedule-to-start stays under 5 s (the proposed SLO, LLD 14.6)
while every work slot is busy.

*Pass.* The deployment reaches its maximum for a deep queue and returns to its minimum when it is
empty; no pod is scaled in while it holds a parse (the termination grace, LLD 12.4). The time to
scale is recorded and sets IWAL-2's work-queue bound, which the LLD leaves unnamed.

## 3. Erase throughput

*Setup.* The erase deployment at one and at two pods (20 slots each), real Postgres, Qdrant, Valkey
and S3 holding versions with a realistic number of chunks, points and objects.

*Run.* A rising number of simultaneous document erases, then tender erases, then one tenant erase
over a large tenant (the quiescence loop runs two quiet passes after the first).

*Read.* Erases finished per minute; the longest erase; `slots_in_use` on `llm-ingestion-erase`; the
hold waits by code (a store that throttles shows as `source_throttled` or `qdrant_unavailable`);
whether an erase misses the document bound of 24 h (`erase.document_bound_s`, AL-8).

*Pass.* Every erase ends `erased` with all four counts at zero (points, rows, objects, caches) and
two verifies; none is quarantined (an erase never quarantines); none exceeds the document bound.
The throughput that is enough is a product decision (the LLD gives none) and is set from the first
measurement.

## What can be rehearsed without a cluster

The behaviour (not the load) of each scenario is already exercised on this machine by the
integration tests against the real engine: `tests/integration/test_erase_real_engine.py`,
`test_erase_tenant_real_engine.py`, `test_control_queue_not_starved.py`. They prove the workflow's
order, the verify and the control queue's independence; they say nothing about throughput.
