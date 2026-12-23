# RB-W7 Database restore

No alert. On call: the Ingestion team, with Platform. Source: Ingestion Workers LLD 16.7;
Ingestion Service LLD ID-24 and 17.8.

## Why the workers are stopped
`DR_MODE` is a setting of the Ingestion Service and no engine function checks it (LLD 16.7), so a
worker that keeps polling would parse, store and delete against a database that is being replaced.

## Order (LLD 16.7)
1. `DR_MODE` on in both services, and both worker deployments to zero
   (`llm-ingestion-workers-ingest`, `llm-ingestion-workers-erase`).
2. Restore the database and Qdrant.
3. The Ingestion Service restores, replays its S3 ledger (J8) and runs its checks. Scale the
   **erase** deployment up for the replay: J8 starts `erase:*` workflows and only the erase workers
   run them.
4. R&G's consistency job.
5. Consumers resume, the Ingestion Service's first. Scale the **ingest** deployment up once step 3
   has passed.
6. `DR_MODE` off.

Open workflows keep their history. On return each re-reads its row before it acts (LLD 8.6). An
`erase:*` workflow either finishes against the restored rows or is started again under the same id.

## Commands (names checked in the code of engine 0.4.0; none of it was run here)
* Scale: `kubectl -n llm-ingestion-workers scale deployment/llm-ingestion-workers-ingest
  deployment/llm-ingestion-workers-erase --replicas=0`, and back up in the order above (the
  deployment names are the chart's).
* J8, the ledger check or replay: `python -m ingestion.engine.jobs j8` (check) and
  `python -m ingestion.engine.jobs j8-replay` (after a restore), one Kubernetes Job in the
  Ingestion Service's deployment. Its docstring says that in restore mode, where no start is
  allowed, **the steps run directly inside the Job** from the ledger entry's own placement (a tenant
  erase waits for the gate), not through `erase:*` workflows. If that is so the erase deployment is
  not needed for the replay, which differs from LLD 16.7 and from step 3 above; the Ingestion
  Service wins, and the point is open with its owner (LI-18, Platform to confirm).

## Not built
The Ingestion Service's post-restore consistency job (R&G's, step 4) does not exist here. The drill
(`W8.5`) has not been run: it needs a staging cluster and a real restore.
