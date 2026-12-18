# RB-W3 Stuck queue, no poller, unacknowledged cancel

Alerts: IWAL-2 (a control queue waits), IWAL-4 (no poller on a queue), AL-6 (a cancel is not
acknowledged; Ingestion Service LLD 15.5, which names its own RB-4). On call: the Ingestion team.
Source: Ingestion Workers LLD 5.3, 8.5, 11.2, 14.5.

## The four queues
`llm-ingestion`, `llm-ingestion-control` (ingest deployment) and `llm-ingestion-erase`,
`llm-ingestion-erase-control` (erase deployment). An erase never waits behind a parse: the erase
activities are on the erase deployment only (IWQ-2).

## No poller (IWAL-4)
1. Are the pods up and ready? `/ready` is 200 only when both workers are running, the database
   pools answer and the client certificate is not expired (`worker.py`).
2. If not ready because of the certificate, RB-W4. If the database does not answer, RB-W10.
3. `temporal_num_pollers{poller_type="activity_task"}` per `task_queue` shows what Temporal sees.

## A queue waits (IWAL-2)
1. `llm_ingestion_workers_slots_in_use{queue=...}` against the slots (LLD 11.2: ingest work 1,
   erase work 20, each control queue 8). All slots busy on a control queue means the state writes
   wait: look for activities that run long.
2. `temporal_worker_task_slots_available` per `task_queue` is the SDK's view of the same.
3. Scaling is by queue backlog through the platform's KEDA scaler (LLD 16.3); not built here.

## A cancel is not acknowledged (AL-6)
1. The erase or supersession waits and sends the cancel again, as long as it takes; nothing is
   fenced or deleted before every id is closed (IWC-6). `cancel_ack_timeouts_total` counts each
   60 s timeout.
2. Find the workflow that was asked to cancel: its id is `ingest:{version}:{attempt}`. A running
   activity hears the cancel in the heartbeat Temporal next sends (at most 24 s or 48 s, 0.8 × its
   heartbeat timeout, Ingestion Workers LLD IWA-11); a dead worker's activity is closed by its
   heartbeat timeout (30 s or 60 s).
3. If the target is wedged, cancel it from outside:
   `python -m llm_ingestion_workers.operator --audit-file <file> cancel <workflow id>`. It writes
   an audit record. An erase is cancelled only with `--confirm-erase <the same id>` and leaves its
   ledger intent open.

## Not built
`restart` of a lost workflow (RB-W5); the cluster side of IOQ-2, IOQ-3 (rules for who may start
and cancel, the search attributes).
