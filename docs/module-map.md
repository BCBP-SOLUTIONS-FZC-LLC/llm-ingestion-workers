# Module map

One row per module of `ingestion/src/llm_ingestion_workers/` (Ingestion Workers LLD 3.2): what it is
for, what it assumes, whether Temporal replay can see it, and what it must never do. Rules are the
ids of Ingestion Workers LLD 3.3 (`IWD-`), 13 (`IWS-`) and 5 to 8 (`IWT-`, `IWV-`, `IWA-`). "Exists" is checked in the
tree when this file was last edited; a module not marked exists is planned, with its build row in
`docs/build-tracker.md`. The imports a layer may take are enforced by `ingestion/tests/architecture`.

**Replay safety** has three values. *Replayed*: runs inside workflow code, so a change to it changes
commands and needs `workflow.patched` or a new name (IWV-1, IWV-2). *Not replayed*: activity or
process code, which Temporal never replays and may change freely. *Pure data*: imported by both, so a
change to a field of a type that is in a recorded history needs the same care as a workflow change.

## Package root

| Module | Purpose | Assumes | Replay safety | Security |
|---|---|---|---|---|
| `queues.py` (exists) | Queue names, the role-to-queue table (work and control queue, Deployment name, workflows, activity lists) | The four queue names are fixed; an activity is in exactly one list (IWQ-2) | Pure data: a queue name is in every history | An erase activity on an ingest queue, or the reverse, would break the two-identity rule: `test_queues` fails on it |
| `types.py` (exists) | The plain types of workflow inputs, activity results and heartbeats | Ids, counts and closed codes only | Pure data | No field may carry text (IWS-5); `test_types_and_payloads` scans every field name |
| `errors.py` (exists) | Failure types, fixed messages and the closed code lists (copies of the Ingestion Service's; `test_closed_lists` compares them with the engine's registry) | A code is closed; a new one is added in the Ingestion Workers LLD first | Pure data | Fixed message, no `details`, no chaining (IWS-6) |
| `tuning.py` (exists) | Workflow numbers as code (ADR-0003) | Each equals the Ingestion Service default of the same meaning (IWH-9) | Replayed: a change needs the replay gate (IWV-3) | None |
| `config.py` (exists) | Validated settings, read once; queue and Deployment names derived from `WORKER_ROLE` | A bad value stops the process; outside local, dev and test the namespace, the certificate, the codec key are required | Not replayed. Workflow code never reads it (IWT-3) | A pod refuses the other role's credential (IWS-12); validation errors hide their input so a secret never reaches a log |
| `worker.py` (exists) | Bootstrap per role: metrics identity first (IWD-10), then the engine pools (IWD-8), then a work worker and a control worker on one client, the ops server | `WORKER_ROLE` set; the Temporal certificate and codec key readable | Not replayed | Calls `ingestion.engine.bootstrap` once per process; refuses to start without the codec key |

## `workflows/`

Imports the standard library, `temporalio` and `types` only (IWD-1, IWD-7). No I/O, no clock, no
randomness except `workflow.now()` and `workflow.random()` (IWT-1, IWT-2).

| Module | Purpose | Assumes | Replay safety | Security |
|---|---|---|---|---|
| `ingest.py` (exists) | `IngestVersionWorkflow`: the steps of `stepper.ORDER` as far as the engine has them (`resolve_collection`, `parse`, `chunk`); it ends `resolved` before `intake_checks` for a `received` version and `chunked` before `enrich` for a `parsing` one, neither indexed (LLD 6.1). It writes no state: every change is the engine's, inside an activity | Activities return the result shapes of Ingestion Workers LLD 4.4; a hold is a code, never a quarantine until its bound | Replayed | Carries ids and codes only |
| `reindex.py` (exists) | `ReindexVersionWorkflow`: `prepare_reindex`, then the steps from `parse` the engine has; ends `chunked` (patch `reindex-parse-chunk`) | Same as ingest | Replayed | Same |
| `erase` (exists) | `EraseScopeWorkflow`: document, tender and tenant erase, the soak, two quiet passes; the new steps are behind the patch `erase-objects-and-caches` | The erase gate (`erase_gate.py`) decides when the first delete may run (IWA-11) | Replayed | Runs only on the erase queue |
| `promotion` (planned) | `PromotionCopyWorkflow` | A promotion report arrives before its deadline | Replayed | Same |
| `stepper.py` (exists) | The hold loop, admission, the quarantine and `pipeline`: `ORDER`, `BUILT`, `STOPS_AT`; the keys `parse` and `chunk` wrote travel in the `Continuation` | A step not in `BUILT` ends the run, named, and is never skipped or faked | Replayed | Carries object keys (ids), never content |
| `registry.py`, `steps.py`, `reasons.py`, `names.py`, `clock.py`, `erase_gate.py`, `patches.py` (exist) | How a workflow schedules an activity and waits out a hold; the quarantine triple a bound or timeout writes; the pinned workflow and search-attribute names (IWV-2); the active clock (active seconds only, holds and admission waits excluded); the erase gate (fails closed: only a plain `proceed` lets a delete run); the workflow classes by type name (`registry.py`); the patch registry (`patches.py`, IWV-1) | Names never change; a new behaviour is a new name | Replayed | `names.py` is pinned by `test_names_and_order` |

## `activities/`

Imports `temporalio.activity`, the plain types and `ingestion.engine` only through `engine_api.py`
(IWD-2, IWD-11).

| Module | Purpose | Assumes | Replay safety | Security |
|---|---|---|---|---|
| `ports.py` (planned) | `EnginePort`, the `Protocol` activities depend on | Names no database, S3 or Qdrant type | Not replayed | The hexagonal boundary (ADR-0001) |
| `engine_api.py` (exists) | The one module that imports `ingestion.engine`; the adapter that implements the port | The installed engine matches `engine_api_snapshot.json` | Not replayed | Binds the tenant in every call (IWS-2); never imports `ingestion.domain`, `application`, `infrastructure` or `presentation` |
| `_guard.py` (exists) | Maps an engine error to an outcome kind (`ok`, `hold`, `quarantine`, `gone`, `wait`, `refuse`, `error`) and a fixed message | Every engine error is mapped; an unknown error is `error` | Not replayed | Raises with a fixed message, no `details`, no chaining |
| `control.py` (exists) | Wrappers of the engine functions built so far, one line each over the guard | No state between calls (IWA-9); ids arrive as strings and become UUIDs inside the guard | Not replayed | A malformed id ends as the guard's `unclassified` failure |
| `ingest.py` (exists) | The wrappers of `parse`, `chunk` and `embed_store`: heartbeat port and stop token, `Outcome.ref` (the IR's or the set's key, matched to its shape) and `ids` (`cancel_ids`, matched) | A shutdown is retryable, a cancel is a cancel; the engine's refusal of an unenriched set is `Unclassified` | Not replayed | No content, no key of the cryptographic kind; fixed failure messages |
| `build.py` (exists) | The work and control activity lists per role | Equals `queues.py` | Not replayed | Registers an erase activity only on the erase role |
| `heartbeat.py`, `await_closed` (planned) | Heartbeat helper; the wait for a workflow to close | `await_closed` uses Temporal's own client and is IWD-3's one exception | Not replayed | Reads no error as "closed" that is not (IWC-8) |

## `codec/`

| Module | Purpose | Assumes | Replay safety | Security |
|---|---|---|---|---|
| `payload_codec.py` (exists) | AES-256-GCM payload codec, key id as associated data, `KeyProvider` port | The key is a mounted 32-byte file | Not replayed, but a recorded history needs the key to replay | ADR-0002; a missing key stops the worker |
| `failure.py` (exists) | The failure converter with `encode_common_attributes=True` | Used by every client the process builds | Not replayed | A message or stack trace is encoded before it is stored |

## `observability/`

| Module | Purpose | Assumes | Replay safety | Security |
|---|---|---|---|---|
| `metrics.py` (exists) | Workflow-side metrics on `workflow.metric_meter()`, port 9464 (ADR-0004) | Only labels of the closed list | Replayed (it runs in workflow code; the meter is replay-aware) | No tenant, tender, document or version id as a label (IWD-6) |
| `app_metrics.py`, `ops.py`, `setup.py`, `interceptor.py` (exist) | Activity-side `fastapicommon` collectors; the ops server (`/health`, `/live`, `/ready`, `/metrics`, port 8080); runtime and identity setup; the tracing interceptor | The identity is set once, before the engine bootstrap | Not replayed | `/ready` is a live check of both workers, the certificate and the pools, not a flag set once |

## `versioning/` and `operator/`

| Module | Purpose | Assumes | Replay safety | Security |
|---|---|---|---|---|
| `versioning/` (exists: `audit.py` scans for patch calls, `replay.py` replays histories) | Worker Deployment names, the patch registry, replay helpers | A patch is removed only when no open workflow started before the build that added it (IWV-4) | Replayed (patch markers) | None |
| `operator/` (exists: `held`, `cancel`, `restart`, `patch-audit`, `replay-live`; `audit.py`) | Audited operator commands (Ingestion Workers LLD 14.7) | A visibility query is built only from a closed code or a canonical UUID (IWS-11) | Not replayed | Every command is audited; no content is read |

## Outside the package

| Path | What it holds |
|---|---|
| `deploy/helm/llm-ingestion-workers/` | One chart: a Deployment, ServiceAccount and NetworkPolicy per role, a secret, certificate secret and codec key per role, probes, named ports, an optional PodMonitor and KEDA scaler |
| `Dockerfile` | One image for both roles; `WORKER_ROLE` chooses |
| `ingestion/tests/{unit,workflow,contract,integration,architecture}/` | Tiers of Ingestion Workers LLD 17.1; `replay/`, `security/` and `real_engine/` follow with their rows |
