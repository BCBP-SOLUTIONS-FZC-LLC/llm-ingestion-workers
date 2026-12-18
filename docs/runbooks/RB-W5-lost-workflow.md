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

## Not built, say so rather than guess
* **`restart <document_version_id>`** exists as a command that records the request and ends with
  "not built": the Ingestion Service has no J2 sweep and no starter to ask (it has no code that
  starts a workflow; `intake` only reports that one should start). The same for J8, the ledger
  replay that starts an erase again.
* So today a lost workflow cannot be restarted by a command in either repository.
