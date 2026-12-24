# RB-W10 Dependency outage

Alerts: AL-2 (Ingestion Service LLD 15.5; `AL2HoldRefusalOrAtOnce` here), AL-8 for an erase that
keeps waiting (`AL8EraseStillRetrying`). On call: the Ingestion team. Source: Ingestion Workers
LLD 8.1, 8.2, 12.1.

## What a dependency outage does
An engine step that cannot reach a dependency answers a hold, or fails transiently and becomes the
hold `retries_exhausted` once its attempts are used (IWH-2). The ingest workflow records the hold,
waits with full jitter (30 s doubling to 3,600 s) and tries the same step again. **Nothing is
quarantined before the liveness bound of 86,400 s**, except the exempt holds, which never reach it
(IWH-3, IWH-4). An erase never quarantines: it waits and retries for as long as it takes.

## Find the dependency
`llm_ingestion_workers_hold_waits_total` by `code` and `stage`, or list the workflows by code:
`python -m llm_ingestion_workers.operator --audit-file <file> held --reason <code>` (it needs the
`HoldReason` search attribute, which nothing sets yet; see Not built).

| Hold code | What is down or refusing | Check |
|---|---|---|
| `rg_unavailable` | R&G (C-I1 and C-I2) | R&G's service and the pod's egress |
| `collection_frozen` | R&G answered `409 COLLECTION_FROZEN` (exempt: it waits and alerts) | R&G |
| `key_service_unavailable`, `key_access_denied` | the key service; a refused credential is exempt and alerts at once (IOQ-16) | the key service; a Platform kill-switch |
| `qdrant_unavailable`, `database_unavailable`, `scope_store_unavailable` | Qdrant, Postgres | the store; PgBouncer |
| `gateway_quota`, `residency_capacity`, `ocr_unavailable` | the Model Gateway (a refusal alerts, AL-2) | the Gateway |
| `profile_unavailable` | the Domain Profile Service | that service |
| `dependency_paused` | the engine paused a dependency after repeated failures | the dependency named by the earlier holds |
| `retries_exhausted`, `unclassified` | a transient error used all attempts; `unclassified` is a defect and alerts at once | the activity's failure in history |

`parse` and `chunk` are in the engine (0.4.0, untagged) and hold for the key service
(`key_service_unavailable`, a refused credential `key_access_denied`), the Gateway's OCR route
(`ocr_unavailable`) and R&G's profile file (`profile_unavailable`); a document that is a scan with
no OCR route holds until the liveness bound and is then quarantined. `intake_checks`, `enrich` and
the store (`embed_store`, which the workflows do not run before `enrich` exists) are not built, so
their holds cannot occur yet. Today the workflows run `resolve_collection`, `parse`, `chunk` and the
erase steps.

## Act
Restore the dependency. Held workflows retry by themselves; there is no step to release them.
After a long outage the full jitter spreads their retries (IWH-1). To stop one workflow, RB-W3.

## Not built
Nothing sets the `HoldReason` search attribute (a workflow does not upsert it when it records a
hold), and the cluster operator has not registered it (IOQ-3), so `held` finds nothing on a real
cluster yet; it is proven on a dev server where the test sets the attribute.
