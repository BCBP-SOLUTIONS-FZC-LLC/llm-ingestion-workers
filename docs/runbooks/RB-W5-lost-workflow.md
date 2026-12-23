# RB-W5 Lost workflow

No alert names it. On call: the Ingestion team. Source: Ingestion Workers LLD 8.6, 12.2, 14.7.

## The rule
The row is the truth. A workflow that is lost (Temporal lost it, or it was terminated) is started
again from the version's row under the same id, for rows in `received` or `parsing` only. No state
lives only in Temporal (LLD 8.6).

## What exists
* The ids: `ingest:{document_version_id}:{attempt}` (first ingest attempt 0), `erase:{scope}:{target_id}`.
  Reuse policy: ingest and re-index allow a duplicate only after a failure; an erase allows a
  duplicate (Ingestion Service LLD ID-34).
* `python -m llm_ingestion_workers.operator --audit-file <file> held --reason <code>` lists the
  running workflows held for a reason.
* `python -m llm_ingestion_workers.operator --audit-file <file> restart --tenant <tenant id> [--attempt <n>] <document version id>`
  starts `ingest:{version}:{attempt}` the way the Ingestion Service's starter does (same type, queue,
  input and reuse policy; a test compares the two on a real server). `--attempt` is the version's
  `manual_retry` count (zero until a retry was asked); the command cannot read the row, so say it.
  It reads the version first, through the engine under the tenant you name, and refuses with nothing
  started when that tenant has no such version (a wrong tenant looks the same), the version is not
  `received` or it is purged; the refusal is audited with a reason and no id is used up. Otherwise
  it answers "started" or "already started: nothing changed" (the run is open, or ended normally),
  and the audit record holds the two ids and the attempt. Run it in a worker pod: it opens the
  engine with the pod's own database settings.
  Only a certificate the Temporal authorizer lets start workflows can run it (LLD 13.4, IOQ-2).
* The Ingestion Service's J2 does the same for every `received` version older than a minute, one
  tenant at a time (`python -m ingestion.engine.jobs j2`, engine 0.4.0; read, not run here).

## Not built, say so rather than guess
* Restarting an **erase**. `restart` is for the ingest id family. An erase is started again by the
  Ingestion Service: a redelivered purge event, or J8 (RB-W8, RB-W7).
* A retry (attempt 1 or more) runs `ReindexVersionWorkflow` by the Ingestion Workers LLD 5.2, but
  the Ingestion Service's starter starts `IngestVersionWorkflow` for every attempt; `restart`
  mirrors the starter, so it does the same. This is a difference between the two documents, open
  with the Ingestion owner.
