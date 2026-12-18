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

## Not built
J8 (the ledger replay) and the Ingestion Service's post-restore consistency job do not exist, so
steps 3 and 6 are manual and have no command. The S3 ledger object is not written (the engine has
no S3 yet).
