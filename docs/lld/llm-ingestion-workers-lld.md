# Ingestion Workers — Low-Level Design

## Tender Management SaaS Platform — LLM Subsystem

| Field | Value |
|---|---|
| Document type | Low-Level Design (LLD) |
| Service | `llm-ingestion-workers`: the Temporal workers of the Ingestion Service. Repository `llm-ingestion-workers`, **created** on GitHub at `git@github.com:BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers.git` (2026-12-10); no code in it yet |
| Revision | 0.4 (draft), 2026-12-10. Supersedes rev 0.3, rev 0.2 and rev 0.1 (2026-12-10) |
| Base HLD | `LLM Service High-Level Design` v0.36 (PR #8, merged to `main` on 10 December 2026, commit f431afa, approved and merged by the TL): §5.1 Ingestion, §5.4 LLM Worker Pool (now Retrieval & Generation only), §5.4a Ingestion Workers, §5.7 shared infrastructure, §6 Ingestion pipeline, §17 scaling, §18.2 repositories |
| Parent design | **Ingestion Service LLD rev 0.12** (`docs/lld/llm-ingestion-lld.md` in `llm-ingestion`, cited as **ING**). ING owns the data model, the state machine, the pipeline stages, erasure, the engine and every write. This document specifies only how those are run on Temporal |
| Template | **Worker Pool LLD rev 0.19** (`docs/lld/llm-lld-workers-service.md` in `llm-retrieval-generation-workers`, cited as **WPL**). Its layout, rules and tooling are followed. What may be copied and what may not is the Worker Pool's own list, `llm-retrieval-generation-workers` `docs/ingestion-patterns-from-the-worker-pool.md` (cited as **PAT**) |
| Peer documents | Retrieval & Generation LLD rev 2.190 (`main`, commit a7083e8; cited as R&G LLD); Tender Service LLD v0.17; the Workflow Engine team's answers recorded in WPL §20.2 |
| Language and runtime | Python 3.15 (inside the HLD's "3.12 or newer" baseline, as in ING OQ-14 and WPL D-5), Temporal Python SDK. No LangGraph |
| Deployment stage | Repository created; not built. No code, no tests, no deployment exist |
| Owner | Amaan (Ingestion) |
| Reviewer, Approver | To be named, with ING D-0 |
| Status | **Draft.** Not reviewed, not signed. Every decision marked *proposed* waits for its approver (§20). The repository decision is the TL's and is written down: HLD v0.36 (PR #8, approved and merged by the TL, 10 December 2026) and the creation of this repository (ING D-2, OQ-3 closed; WPL D-4, I-1) |

> **Scope note.** This document refines ING §9 (Workflows and the Worker Pool) into an implementable design for one repository with two deployments. It does not restate ING. A rule that ING owns is cited by its id and not repeated. Where this document needs something ING does not give, it is written down as an **ask of the engine** (§4.7, `EA-n`) or as a **deviation** (§1.3, `D-n`) and is never resolved silently. ING stays authoritative for every write, state and event.

---

## Table of Contents

1. [Document Overview](#1-document-overview)
2. [Responsibilities and Boundaries](#2-responsibilities-and-boundaries)
3. [Architecture and Repository Layout](#3-architecture-and-repository-layout)
4. [The Engine Boundary](#4-the-engine-boundary)
5. [Execution Model on Temporal](#5-execution-model-on-temporal)
6. [Workflows](#6-workflows)
7. [Activities](#7-activities)
8. [Holds, Waits and Cancellation](#8-holds-waits-and-cancellation)
9. [Data Access and Write Authority](#9-data-access-and-write-authority)
10. [Events](#10-events)
11. [Concurrency and Capacity](#11-concurrency-and-capacity)
12. [Failure Handling and Recovery](#12-failure-handling-and-recovery)
13. [Security](#13-security)
14. [Observability](#14-observability)
15. [Configuration](#15-configuration)
16. [Deployment and Scaling](#16-deployment-and-scaling)
17. [Testing Strategy](#17-testing-strategy)
18. [Open Questions and Sign-off Register](#18-open-questions-and-sign-off-register)
19. [Appendix — Error Taxonomy](#19-appendix--error-taxonomy)
20. [Appendix — Decision Register](#20-appendix--decision-register)
21. [Appendix — Invariant Index](#21-appendix--invariant-index)
22. [Appendix — Traceability Matrix](#22-appendix--traceability-matrix)
23. [Revision History](#23-revision-history)
24. [Appendix — Build Slices and Critical Path](#24-appendix--build-slices-and-critical-path)

---

## 1. Document Overview

`llm-ingestion-workers` runs the Ingestion Service's durable work on Temporal: the pipeline that carries one document version from the handover to searchable chunks, the retry of a quarantined version, the erasure of a document, a tender or a tenant, and the copy of a tender into a restricted corpus. It holds **no business logic and no data access**. Every step is a call into the Ingestion engine (`ingestion.engine`), imported by a pinned tag from `llm-ingestion` (ING §9.2). What this repository adds is the orchestration: the order of steps, waiting, retrying, holding, cancelling and versioning.

### 1.1 What this service runs

| Deployment | Task queue | Workflows | Nature |
|---|---|---|---|
| `llm-ingestion-workers-ingest` | `llm-ingestion` (work) and `llm-ingestion-control` (control, §5.3) | `IngestVersionWorkflow`, `ReindexVersionWorkflow`, `PromotionCopyWorkflow` | Memory-bound. One parse per pod (ING WK-5). Minutes to hours per document |
| `llm-ingestion-workers-erase` | `llm-ingestion-erase` (work) and `llm-ingestion-erase-control` (control) | `EraseScopeWorkflow` (document version, tender, tenant) | I/O-bound. Many activities at once. Never waits behind a parse (ING WK-9) |

Both deployments are built from **one image** and pin **one engine tag**. They differ only in the queues they poll, their concurrency, their identity and their scaling (ING ID-31).

### 1.2 Relationship to the HLD and the peers

| Peer | What the workers take from it | What the workers give it | Contract |
|---|---|---|---|
| Ingestion Service (`llm-ingestion`) | The engine API by pinned tag; workflow starts from its consumers, I-1, I-6, I-7 and sweeps | Runs its workflows; nothing else | ING §9, this document §4 |
| Temporal cluster (Workflow Engine team) | Namespace `llm-ingestion-<env>`, mTLS, Worker Deployments | Polling and history | WPL §5.1, WE-1 to WE-5 |
| Worker Pool (`llm-retrieval-generation-workers`) | Patterns, CI shape, chart shape (PAT) | Nothing at run time | PAT |
| Model Gateway | Nothing directly. The engine calls `embed` and OCR from inside an activity | Nothing | ING §7.6, §21.3 |
| Retrieval & Generation | Nothing directly. The engine calls C-I1, C-I2, C-I4, C-I6, C-I8 from inside an activity | Nothing | ING §21.2 |
| Platform | Kubernetes namespace `llm-ingestion-workers`, IRSA roles, secrets, the autoscaler, the codec key | Nothing | ING OQ-2 |

### 1.3 What this document decides, and what it defers

**Decides.** The workflow types, names and ids; the task queues and their control queues; the activity wrappers, their timeouts, heartbeats and retry policies; how a `Hold` waits; how cancellation is sent and acknowledged; workflow versioning and replay; the payload codec and failure hygiene; pod security for the parser sandbox; the two deployments' identities, configuration, scaling and tests.

**Defers, with an owner.** The Temporal namespace's environment names and the certificates (Workflow Engine team, Platform); the Kubernetes namespace, IRSA roles and the codec key's custody (Platform); the engine additions of §4.7 (Ingestion engine owner); the parse timeouts, which wait for the OCR benchmark (ING OQ-5); the strength of the parser sandbox (ING OQ-34).

**Deviations.** Each is a place where this document differs from the HLD, ING or WPL. Each goes into the HLD alignment PR (ING OQ-25) or back to ING as an edit.

| # | The HLD, ING or WPL says | This document | Section |
|---|---|---|---|
| D-1 | ~~The HLD puts ingestion and generation workers in one repository, `llm-workers`~~ **Closed.** HLD v0.36 (PR #8) makes the Ingestion workers a separate deployment in their own repository (§5.4a, §18.2 lines 2637 to 2642) | Own repository `llm-ingestion-workers` and own Kubernetes namespace `llm-ingestion-workers` (the HLD leaves the namespace and the queue names open; decided here, ING ID-31, for the HLD alignment PR) | §3.2, §16.1 |
| D-2 | ING §9.2 lists `cancel_workflows` as an engine function | The engine has no `temporalio` (ING DEP-6, WPL WD-4) and cannot cancel a workflow. Cancellation is a workflow command here, and the wait for its acknowledgement is a workers-side activity (`await_closed`) | §8.4, §8.5 |
| D-3 | ING §9.1 has one work queue per worker | Each worker also polls a **control queue**, so a state write (quarantine, hold, notify) never waits behind a parse (WPL §3.4, LW-16) | §5.3 |
| D-4 | ING §9.2's engine table has no function to quarantine after a timeout, record a hold, read a version's state, admit a version, close a superseded version after its workflow is cancelled, list the work to cancel, check a tenant soak, or read a promotion job | Requested as engine additions EA-1 to EA-10 | §4.7 |
| D-5 | The Workflow team's default is *pinned* workflows (WPL WE-5) | All four workflows **auto-upgrade** with patch markers, because a held version or a tenant soak can wait for days (as WPL LW-12 does for its long parent) | §5.5 |
| D-6 | ING §9.1 says `ReindexVersionWorkflow` is its own workflow | It is, but it runs under the version's ingest id (`ingest:{document_version_id}:{attempt}`), so ING ST-4's "one workflow per version" holds across a retry | §5.2 |

### 1.4 How a document moves through the workers

```mermaid
sequenceDiagram
    participant S as Ingestion Service
    participant T as Temporal (llm-ingestion-<env>)
    participant W as ingest worker
    participant E as erase worker
    participant EN as ingestion.engine (in the worker)
    S->>T: start IngestVersionWorkflow ingest:{dvid}:0 on llm-ingestion
    T->>W: workflow task
    W->>EN: admit_version (control)
    W->>EN: resolve_collection, intake_checks
    W->>EN: parse (heartbeats), chunk, enrich
    W->>EN: embed_store (steps 1 to 11 of ING §7.7)
    Note over W: Hold → timer with jitter, record_hold (control), retry
    Note over W: Quarantine → quarantine_version (control), end
    S->>T: start EraseScopeWorkflow erase:document_version:{dvid} on llm-ingestion-erase
    T->>E: workflow task
    E->>T: cancel ingest:{dvid}:* (workflow command)
    E->>E: await_closed (workers activity)
    E->>EN: fence_and_hide, delete_*, verify, verify again, ledger_and_publish
```

### 1.5 Design principles

1. **Workflows plan, activities work.** Workflow code performs no I/O (WPL WDT-1).
2. **One write path.** No SQL, no `boto3`, no `qdrant_client`, no raw HTTP in this repository. Every read and write is an engine call (WPL WD-3, ING DEP-6).
3. **The row is the truth.** Every wait wakes on a timer and reads the version's row through the engine. Nothing waits for a signal (WPL principle 8). ING §6 is the state machine; this service never decides a state.
4. **No content in history.** Workflow input, activity results, heartbeat details and failure messages carry ids, counts and codes only (ING INT-8). The payload codec encrypts even those (§13.2).
5. **A hold is not a failure.** A busy or down dependency ends an activity with `Hold`; the workflow waits and tries again. A quarantine comes only from the engine's classification (ING INT-9, ID-11).
6. **Erasure never waits for parsing.** Erasure runs on its own queue, worker and identity (ING WK-9).
7. **A repeat is safe.** Every activity can run twice. The engine makes it idempotent (ING §13.2).
8. **A version that no longer exists is not a failure.** A purge or a supersession ends the workflow quietly with a metric and no page (WPL principle 9).

### 1.6 How to read this document

| Kind | Form | Where defined |
|---|---|---|
| This document's rules | `IWD-` (layers), `IWB-` (engine boundary), `IWQ-` (queues), `IWT-` (determinism), `IWV-` (versioning), `IWA-` (activities), `IWH-` (holds and waits), `IWC-` (cancellation), `IWS-` (security), `IWO-` (operations) | §21 |
| This document's decisions | `LI-n` | §20 |
| Deviations | `D-n` | §1.3 |
| Asks of the Ingestion engine | `EA-n` | §4.7 |
| Open questions | `IOQ-n` | §18 |
| Rules of the parent and the template | ING `ST-4`, `WK-5`, `INT-8` and the rest; WPL `WD-1`, `WV-1`, `LW-12` and the rest | ING, WPL, cited by id |

- *Design default* marks a starting value that is not a measurement. *To be measured* marks a number with no source yet.
- "Now" means what is built to go live first; "later" means after that.

### 1.7 Terms used throughout

| Term | Meaning |
|---|---|
| Engine | `ingestion.engine`, the versioned, `temporalio`-free API in `llm-ingestion` (ING §9.2) |
| Work queue | The queue a worker polls for workflow tasks and long activities |
| Control queue | A second queue, polled by the same pods with its own slots, for short state writes and reads (§5.3) |
| Hold | An engine outcome meaning "a dependency is busy or down; try later" (ING ST-2, INT-9). Carries `hold_reason` |
| Quarantine | An engine outcome meaning "the file or a contract is bad"; carries the reason of ING §22.2 |
| Gone | An engine outcome meaning "the version, tender or tenant was purged or superseded; stop quietly" (EA-6) |
| Attempt | The integer in `ingest:{document_version_id}:{attempt}`; 0 for the first ingest, the `reindex_request` count after (ING ST-4) |
| Scope | For an erase: `document_version`, `tender` or `tenant` (ING §4.2) |

---

## 2. Responsibilities and Boundaries

### 2.1 In scope

| # | Responsibility | Section |
|---|---|---|
| R-1 | Run `IngestVersionWorkflow`: admit, resolve, intake checks, parse, chunk, enrich, embed and store, in ING's order | §6.1 |
| R-2 | Run `ReindexVersionWorkflow` for a quarantined version retried through I-1 | §6.2 |
| R-3 | Run `EraseScopeWorkflow` for a document version, a tender and a tenant, including the tenant soak and the quiescence loop | §6.3 |
| R-4 | Run `PromotionCopyWorkflow` (*out of launch*, ING D-7: the Lead's answer, unless R&G confirms it is needed) | §6.4 |
| R-5 | Hold, wait and retry without quarantining a document for a busy dependency | §8.1 to §8.3 |
| R-6 | Cancel a version's workflow before a purge or supersession, and wait for the acknowledgement | §8.4, §8.5 |
| R-7 | Keep content out of history, heartbeats, failures, logs and labels | §13.2 |
| R-8 | Host the parser sandbox at pod level | §13.3 |
| R-9 | Version workflows safely across deploys, with a replay gate | §5.5, §17.2 |
| R-10 | Expose health, readiness and metrics; scale on queue backlog | §14, §16 |

### 2.2 Out of scope (owned elsewhere)

| Not here | Owner |
|---|---|
| Every read and write of Postgres, Qdrant, S3 and Valkey; every call to R&G, the Gateway, the key service and the Domain Profile Service | The engine (ING §3, §7) |
| The state machine, quarantine reasons, the visibility rule, erasure order, the ledger | ING §6, §7.8, §8 |
| Consuming Tender and IAM events; the routes I-1 to I-9; starting workflows | The Ingestion Service (ING §5, §7.1, §11) |
| Sweeps J1 to J8, including the orphan start J2 and the liveness bound J1 | The Ingestion Service's CronJobs (ING §13.4) |
| The outbox relay and every published event | The Ingestion Service (ING §11, §17.2) |
| Generation and extraction workflows | `llm-retrieval-generation-workers` |
| The Temporal cluster, its backups and retention | Workflow Engine team |

### 2.3 Ownership splits that need stating

| Split | Rule | Source |
|---|---|---|
| Who starts a workflow | Only the Ingestion Service (consumers, I-1, I-6, I-7, J2). A workflow here never starts another workflow except a cancel request (§8.5) | ING §7.1.1, ST-4 |
| Who chooses the queue | The starter, by workflow type: `erase:*` ids to `llm-ingestion-erase`, all others to `llm-ingestion` | ING §9.1, §16 |
| Who writes state | The engine, inside an activity. The workflow never infers a state | ING ST-1 |
| Who cancels | An `EraseScopeWorkflow` cancels the ingest, re-index and promotion workflows of its scope. An `IngestVersionWorkflow` cancels a lower version's workflow when its store says so (EA-7) | ING ST-4, §6.4, §8.2 to §8.4 |
| Who quarantines on a timeout | The workflow, through the engine's `quarantine_version` (EA-1). ING J1 is the backstop | ING S-05, J1 |

### 2.4 Ownership at a glance

| Concern | Ingestion Service | Engine (in the worker pod) | Workers (this repo) | Temporal |
|---|---|---|---|---|
| Workflow start | **starts** | | | records |
| Step order, waits, retries | | | **owns** | executes |
| State, rows, points, objects | reads through routes | **writes** | never | |
| Cancellation | | | **sends, awaits** | delivers |
| History content | | returns ids only | **encodes** | stores |
| Parser child processes | | **spawns** | hosts (pod security) | |

---

## 3. Architecture and Repository Layout

### 3.1 Components

```mermaid
flowchart LR
    T[Tender events] --> S[Ingestion Service<br/>llm-ingestion, namespace llm-rag]
    S -->|start workflow| TM[Temporal<br/>llm-ingestion-&lt;env&gt;]
    TM --> WI[llm-ingestion-workers-ingest<br/>queue llm-ingestion]
    TM --> WE[llm-ingestion-workers-erase<br/>queue llm-ingestion-erase]
    WI -->|imports| ENG[ingestion.engine<br/>pinned engine-vX.Y.Z]
    WE -->|imports| ENG
    ENG --> PG[(llm_corpus<br/>schema ingestion)]
    ENG --> QD[(Qdrant)]
    ENG --> S3[(S3)]
    ENG --> VK[(Valkey)]
    ENG --> GW[Model Gateway]
    ENG --> RG[R&G internal routes]
    ENG --> KS[Key service]
    ENG --> DP[Domain Profile Service]
```

The engine is **code, not a service**. It runs inside the worker pod that imports it, under that pod's identity (§13.5).

### 3.2 Repository layout

`llm-ingestion-workers` is its own repository (D-1), `git@github.com:BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers.git` (`https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers`), a `uv` workspace with one member, `ingestion`, in the Worker Pool's shape (PAT). One member builds one image; the two deployments are two Deployments of that image (§16.1).

```
llm-ingestion-workers/
  pyproject.toml                 uv workspace root, locked
  uv.lock
  ingestion/
    pyproject.toml               requires-python 3.15; pins the engine by tag (§4.6)
    src/llm_ingestion_workers/
      workflows/                 IngestVersionWorkflow, ReindexVersionWorkflow, EraseScopeWorkflow, PromotionCopyWorkflow
      activities/                thin wrappers over the engine; _guard.py (error mapping); await_closed; heartbeat.py
      codec/                     payload codec and failure converter (§13.2)
      queues.py                  queue names and the role-to-queue table (§5.3)
      tuning.py                  workflow numbers as code, not settings (WPL ADR-0004)
      worker.py                  bootstrap per role: a work worker and a control worker
      versioning/                deployment names, patch markers, replay helpers
      observability/             metrics, tracing, logging setup through fastapicommon
      operator/                  audited operator commands (§14.7)
    tests/
      unit/ workflow/ replay/histories/ security/ integration/ contract/engine_api_v1.json fakes/fake_engine.py
    real_engine/                 tests against the real engine and real stores (§17.1)
  Dockerfile                     one image
  deploy/helm/llm-ingestion-workers/   one chart; one Deployment per work queue (§16)
  docs/
    lld/llm-lld-ingestion-workers.md
    adr/  runbooks/
  .github/workflows/             ci.yml, release.yml, engine-bump.yml, vuln-scan.yml
  Makefile  VERSIONING.md  CHANGELOG.md  .claude/CLAUDE.md
```

### 3.3 Layer rules

The Worker Pool's rules, copied as is (PAT, WPL §3.3), with the engine's name changed.

| # | Rule |
|---|---|
| IWD-1 | `workflows/` imports only the standard library, `temporalio` and the plain types `llm_ingestion_workers.types`. Nothing that touches a database, S3, HTTP or the clock (WPL WD-1) |
| IWD-2 | `activities/` imports `temporalio.activity`, the engine's **public** API (`ingestion.engine`) and the plain types. Never `ingestion.domain`, `ingestion.application`, `ingestion.infrastructure` or `ingestion.presentation` (WPL WD-2) |
| IWD-3 | No SQL in this repository. No `asyncpg`, `boto3`, `qdrant_client` or raw HTTP client import. Every read and write goes through the engine (WPL WD-3). The one exception is the Temporal client used by `await_closed` (§8.5), which is Temporal's own SDK |
| IWD-4 | The engine never imports this repository and has no `temporalio` dependency (WPL WD-4, ING DEP-6) |
| IWD-5 | Logging, metrics and tracing through `fastapicommon` only. Never `import logging`, `prometheus_client` or `opentelemetry` directly (WPL WD-5) |
| IWD-6 | Nothing logs, labels or traces content (ING SEC-1, INT-8) |
| IWD-7 | `temporalio.activity` and `temporalio.workflow` imports are confined to `activities/` and `workflows/` (WPL WD-7) |
| IWD-8 | `ingestion.engine.bootstrap` is called once per process, in `worker.py`, to build pools and clients (ING §9.2) |

### 3.4 Process model

One process per pod. It runs **two Temporal workers** on one client (WPL §3.4):

- a **work worker** on the work queue (`llm-ingestion` or `llm-ingestion-erase`), running workflow tasks and the long activities;
- a **control worker** on the matching control queue, activity-only, with its own slots, running short state reads and writes (§5.3).

The process also runs a small HTTP server for `/health`, `/live`, `/ready` and `/metrics` (§16.2) and the engine's connection pools. The role (`ingest` or `erase`) is a setting (`WORKER_ROLE`, §15); the queues are derived from it, never configured one by one.

Parsing spawns child processes from inside the `parse` activity, through the engine (ING §7.3). They are children of the worker process, inherit the pod's limits and run under the controls of §13.3.

### 3.5 Runtime and versions

- Python 3.15, with the same base image digest as `llm-ingestion`, because the worker imports the engine (ING OQ-14, WPL §3.5).
- `temporalio` pinned in the range `llm-retrieval-generation-workers` uses (`>=1.37,<2`, `llm-retrieval-generation-workers` `generation/pyproject.toml`). No LangGraph.
- The image is built from a locked `uv sync` with the base image pinned by digest (WPL §3.5).
- The engine wheel brings the parser libraries chosen by the scorecard (ING §18.8). Native parser binaries (for example `pdfium`, OCR runtimes) come with the engine's dependencies; the workers' image adds no parser of its own (IWB-1).

---
## 4. The Engine Boundary

### 4.1 Principle

The workers call the engine and nothing else. The engine is a plain async Python package with no `temporalio` import (ING DEP-6, §9.2). The workers wrap each engine function as a thin activity, turn its outcome into something a workflow can branch on, and keep every byte of content out of Temporal. The engine does the work, owns the transactions and decides every state; the workers decide only *when* to call it again.

### 4.2 The public API the workers consume

ING §9.2 defines one engine function per activity. This table adds which worker runs it, on which queue, and what the workflow does with each outcome. Functions marked **EA** are asked of the engine (§4.7) and were adopted into ING §9.2 in rev 0.10 (EA-10 with promotion, which is out of launch).

| Engine function | Worker | Queue | Input (ids only) | Normal result | Source |
|---|---|---|---|---|---|
| `admit_version` **EA-4** | ingest | control | tenant, version id | `admitted` or `wait(seconds)` | ING ID-23, OQ-36 |
| `version_state` **EA-3** | ingest, erase | control | tenant, version id | state, tombstone status, `hold_reason`, `role_version`, `collection_id` present | ING §4.3.1 |
| `resolve_collection` | ingest | work | tenant, version id | placement written (P-1) | ING §7.2 |
| `intake_checks` | ingest | work | tenant, version id | checks passed; S-02 written | ING §7.1.4 |
| `parse` | ingest | work | tenant, version id, object version id | IR reference, page counts, `pages_needs_review` | ING §7.3 |
| `chunk` | ingest | work | tenant, version id, IR reference | chunk set reference, chunk count | ING §7.4 |
| `enrich` | ingest | work | tenant, version id, chunk set reference, pinned profile version | enriched chunk set reference | ING §7.5 |
| `embed_store` | ingest | work | tenant, version id, chunk set reference, generation | chunk count, point count, `indexed_notified`, `cancel_ids` **EA-7** | ING §7.6, §7.7 |
| `record_hold`, `release_hold` **EA-2** | ingest, erase | control | tenant, version id, hold reason | hold recorded or released | ING §4.3.1 `hold_reason`, `held_since`, `hold_seconds` |
| `quarantine_version` **EA-1** | ingest | control | tenant, version id, reason, cause, stage | cleanup done; S-03 or S-05 and `DocumentQuarantined` written | ING §7.8 |
| `supersede_after_cancel` **EA-7** | ingest | control | tenant, version id | partial data removed; S-07 written | ING §6.4 |
| `prepare_reindex` | ingest | control | tenant, version id, request id | plan: keep the IR or re-parse | ING §9.2, §10.1 |
| `erase_should_proceed` **EA-8** | erase | control | scope, target id | `proceed`, or `abandon` if the registry no longer says `purging` | ING §8.4, ID-26 |
| `list_open_work` **EA-5** | erase | control | scope, target id | `cancel_ids` (ingest, re-index, promotion), and for a tenant `wait_ids` (open document and tender erases, waited for and never cancelled; ING ID-33), from rows | ING §8.2 to §8.4 |
| `read_placement` | erase | erase | scope | placement saved in the ledger; counts | ING §8.3 |
| `fence_and_hide` | erase | erase | scope | versions `purged`; points hidden | ING §8.2 steps 2, 3 |
| `delete_points`, `delete_rows`, `delete_objects`, `delete_caches` | erase | erase | scope | counts deleted | ING §8.2 step 4, §8.5 |
| `verify` | erase | erase | scope | per-store counts (must be zero) | ING §8.2 step 5 |
| `ledger_and_publish` | erase | erase | scope, verified counts | ledger entry id; `DocumentPurged` written | ING §8.2 step 6, §8.6 |
| `copy_pass`, `catch_up_pass` | ingest | work | migration id | counts copied and compared | ING §10.3 |
| `report_result` | ingest | control | migration id | the C-I8 answer | ING §10.3 step 4 |
| `promotion_state` **EA-10** | ingest | control | migration id | the `promotion_job` status, including whether C-I10 has been received | ING §4.3.3, §10.3 |
| `source_delete` | ingest | work | migration id | source deleted and verified | ING §10.3 step 6 |

`cancel_workflows` in ING §9.2 is **not** an engine function here: cancelling a workflow needs Temporal, and the engine has none (D-2). It becomes a workflow command plus the workers' own activity `await_closed` (§8.5).

Every loop over collections, generations, batches or pages runs **inside** the engine function, not in the workflow. A tenant erase over thousands of collections is therefore a few activities, not thousands, and no list of ids enters history (§5.7).

### 4.3 The plain types

The workers' types live in `llm_ingestion_workers.types`, the one module workflows may import besides `temporalio` (IWD-1). They mirror the engine's input and output models, as plain frozen dataclasses with no behaviour, so the workflow sandbox never imports the engine.

| Type | Fields | Notes |
|---|---|---|
| `IngestInput` | `tenant_id`, `document_version_id`, `attempt`, `trace_id`, `correlation_id` | Set by the starter from the verified envelope (ING §9.1: `tenant_id` mandatory) |
| `ReindexInput` | `IngestInput` fields and `request_id` | `attempt` ≥ 1 |
| `EraseInput` | `scope`, `target_id`, `tenant_id`, `ledger_id`, `trace_id` | `scope` is `document_version`, `tender` or `tenant` |
| `PromotionInput` | `tenant_id`, `migration_id`, `trace_id` | |
| `Outcome` | `kind` (`ok`, `hold`, `quarantine`, `gone`, `wait`), `code`, `stage`, small counts | The one shape every wrapper returns (§4.4) |
| `Continuation` | `active_seconds`, `hold_started_at`, `stage` | Carried across continue-as-new (§5.7). Integers and codes only |

A contract test compares these types with the engine's models at the pinned tag (IWB-4).

### 4.4 Errors across the boundary

The engine raises its own typed errors (ING §9.2: `Hold`, `Quarantine`, `Cancelled`), each with a fixed, content-free message. The wrappers translate them **once**, in `activities/_guard.py`, as the Worker Pool does (PAT `_guard.run_activity`). An outcome that the workflow must branch on is a **normal result**, not a failure, so no failure text reaches history and Temporal's retry policy never confuses a hold with a crash (WPL §4.4 does the same for `QuotaRefused`).

| Engine outcome | Activity result | Retry inside the activity | Workflow effect |
|---|---|---|---|
| Success | `Outcome(kind="ok")` with ids and counts | n/a | Next step |
| `Hold(reason)` | `Outcome(kind="hold", code=reason)` | none: a hold is the engine's verdict after its own call retries (ING §13.3) | `record_hold`, wait with jitter, retry the same step (§8.1) |
| `Quarantine(reason, cause, stage)` | `Outcome(kind="quarantine", code=reason, stage=stage)`. The engine has already cleaned up and written S-03 or S-05 | none | End. No retry (ING ST-6) |
| `Cancelled` | Temporal `CancelledError` re-raised | none | The workflow was cancelled; it ends cancelled (§8.4) |
| `Gone` **EA-6** (purged, superseded, tenant purged) | `Outcome(kind="gone", code=...)`; counted as `llm_ingestion_workers_gone_total` | none | End quietly: a metric, no page (principle 8) |
| A transient error (`5xx`, timeout, throttle inside one call) that the engine surfaces as retryable | `ApplicationError(type="Transient", message=<fixed>)`, retryable | up to the activity's attempts (§5.6) | After the attempts: treated as `Hold("retries_exhausted")` (§8.1) |
| Activity start-to-close or heartbeat timeout | Temporal `TimeoutError` | up to the activity's attempts | After the attempts: `quarantine_version` with the stage's timeout reason (§8.1, IWH-5) |
| Any other exception | `ApplicationError(type="Unclassified", message=<fixed>)`, retryable | up to the attempts | Then `Hold("unclassified")` and an alert. ING §9.2: an unknown error class is a defect and ends as `Hold` with an alert |

**Failure hygiene** (WPL WS-11). Every `ApplicationError` is raised with a fixed message, **no `details` and no exception chaining** (`raise ... from None`). Heartbeat details carry counts only. The failure converter encodes common attributes (§13.2).

### 4.5 Rules at the boundary

| # | Rule |
|---|---|
| IWB-1 | The workers import `ingestion.engine` and nothing else from `llm-ingestion`. An architecture test fails the build otherwise (WPL WB-1) |
| IWB-2 | The engine's public API is versioned (`ENGINE_API_VERSION`, semantic). The workers pin an exact `engine-vX.Y.Z` tag (ING §9.2) |
| IWB-3 | Engine changes are additive. A removed function stays until no open workflow can call it: at least the longest open workflow plus a margin, checked by visibility, not by a fixed number of days (WPL WB-3; IWV-4) |
| IWB-4 | A contract test in **both** repositories compares the engine's public API with a recorded snapshot (`tests/contract/engine_api_v1.json`) and fails if the shape moves without a version change (ING CI-5, WPL WB-4) |
| IWB-5 | No engine function returns document text, chunk text, a key or a vector **to the workflow**. A function may hold content in memory within its own call. An activity result and a workflow input never carry it (ING INT-8) |
| IWB-6 | Every engine write re-checks the version's state inside its transaction (ING TRG-2, §7.7 step 4 fence). A write that finds the version gone returns `Gone` and writes nothing |
| IWB-7 | Every engine function is idempotent for the same arguments (ING §13.2). The workers rely on it to retry |
| IWB-8 | The engine receives a **heartbeat port** and a **stop token** from the wrapper, and never imports Temporal to get them (EA-9) |

### 4.6 Distribution

The engine ships in `llm-ingestion`'s wheel and is pinned by an annotated `engine-vX.Y.Z` tag over git, as `llm-retrieval-generation-workers` pins R&G's engine (`generation/pyproject.toml`: `retrieval-generation = { git = ..., tag = "engine-v1.6.0" }`; WPL H-8):

```toml
[tool.uv.sources]
llm-ingestion = { git = "ssh://git@github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion.git", tag = "engine-v0.1.0" }
```

A scheduled job, `.github/workflows/engine-bump.yml`, opens a pull request when a new `engine-v*` tag appears in `llm-ingestion`, runs the contract test and the replay suite, and leaves the merge to a person (WPL §4.6). The Worker Pool's own `engine-bump.yml` names R&G's repository only and is not reused (PAT). The image's build id carries the engine tag (IWV-5). Who bumps the pin is the Ingestion owner (ING OQ-3). The Dockerfile fetches the private engine with a BuildKit secret, never baked into a layer, as `llm-retrieval-generation-workers`' Dockerfile does.

### 4.7 Asks of the Ingestion engine

ING rev 0.6 did not provide these; they are adopted in ING §9.2 (rev 0.10), whose rows carry the same ids. Each is needed by a workflow here. Until each exists, the workers build against a fake (`tests/fakes/fake_engine.py`) with the shape stated.

| # | Ask | Why | Blocks |
|---|---|---|---|
| EA-1 | `quarantine_version(tenant, version, reason, cause, stage)`: remove partial data, then S-03 or S-05 with the `quarantine` row and `DocumentQuarantined` in one transaction (ING §7.8). Idempotent: a version already quarantined for this attempt returns `ok` | A timeout or exhausted retries happens **outside** the engine call, so the workflow must ask for the quarantine. ING names "stage handler, sweep" as the writer of S-05 and has no function for it | Slice 2 |
| EA-2 | `record_hold(tenant, version, reason)` sets `hold_reason` and `held_since` if not set; `release_hold(tenant, version)` clears them and adds the interval to `hold_seconds` (ING §4.3.1, J1) | J1 and I-2 read the hold from the row; only the workflow knows when it starts and ends | Slice 2 |
| EA-3 | `version_state(tenant, version)`: state, tombstone status, `hold_reason`, `role_version` | Every wake reads the row (principle 3); a workflow ends quietly when the version is purged or superseded | Slice 1 |
| EA-4 | `admit_version(tenant, version)`: `admitted`, or `wait(seconds)` with `hold_reason = admission` recorded, by ING ID-23's per-tenant limits and round-robin | ING ID-23 admits at intake; the mechanism is open (OQ-36). A workflow-side wait keeps the handover acknowledged and the row first | Slice 5 |
| EA-5 | `list_open_work(scope, target)`: the deterministic workflow ids (`ingest:{dvid}:{attempt}`, `promotion:{migration_id}`) of every version and promotion in the scope that is not terminal (`cancel_ids`), and for a tenant the open `erase:*` ids of the tenant (`wait_ids`, never cancelled; adopted in ING §9.2, ID-33) | The erase must cancel them first (ING §8.2 step 1, §8.3 step 1, §8.4 step 1); the ids are derivable from rows | Slice 6 |
| EA-6 | A typed `Gone` outcome, raised by any function when the version, tender or tenant is purged, superseded or under erase | Ends a workflow quietly instead of as a failure (principle 8) | Slice 1 |
| EA-7 | `embed_store` returns `cancel_ids`: the workflow ids of lower versions that ING §6.4 says must be cancelled before they are marked superseded; then `supersede_after_cancel(tenant, version)` removes their partial data and writes S-07 | ING ST-4 makes supersede "cancel the workflow first and wait for its acknowledgement"; an engine call cannot cancel | Slice 5 |
| EA-8 | `erase_should_proceed(scope, target)`: after the tenant soak, `proceed` if `tenant_registry` still says `purging`, else `abandon` | ING ID-26: the soak exists so a forged or replayed purge can be stopped. The workflow needs to read the decision after the wait | Slice 6 |
| EA-9 | Every long engine function takes a `heartbeat(counts)` callback and a `stop` token. `parse` checks `stop` at each page boundary and raises a retryable `Interrupted`; `embed_store` and the erase deletes check it per batch | The engine has no Temporal; the wrapper turns Temporal's heartbeat and cancellation into these two ports (IWB-8). ING §17.3: "a long parse ends at a page boundary with a retryable error and resumes from the OCR cache" | Slice 2 |
| EA-10 | `promotion_state(migration)`: the `promotion_job` status, and whether I-7 (C-I10) has asked for the source delete | I-7 "always accepts" and starts the delete as a job (ING §5.3); with no signals here, the promotion workflow learns of it from the row (§6.4) | Slice 8 |

---

## 5. Execution Model on Temporal

### 5.1 Namespace and cluster

The workflows run in the Temporal namespace **`llm-ingestion-<env>`** on the cluster the Workflow Engine team operates (HLD §5.7 names `llm-ingestion`; the environment form follows the Worker Pool's `llm-generation-<env>`, WPL PL-9). The cluster's deployment, storage, retention and visibility are the operator's. The workers are an infrastructure client only (HLD line 2288).

| Item | What the Workflow team answered for the Worker Pool | What this service does |
|---|---|---|
| One namespace per domain and environment (WE-1, WE-2) | Yes; the pattern is the operator's | `TEMPORAL_NAMESPACE` is **required** outside local, dev and test; default form `llm-ingestion-<env>` (IOQ-1) |
| mTLS (WE-3) | A client certificate and key from mounted files; the system trust store; no CA path, no API key | The same two settings (§15). One certificate for the Ingestion Service (starter) and one per worker deployment (pollers), so the authorizer can tell them apart (IOQ-2) |
| Retention and search attributes (WE-4) | Per namespace, set by the operator | Retention 14 days after close (*design default*); search attributes `TenantId` (exists), `IngestKind`, `HoldReason` (IOQ-3) |
| Worker Versioning (WE-5) | On, with a deployment name and a build id; default *pinned* | Worker Deployments per work queue; workflows auto-upgrade (§5.5, D-5) |

### 5.2 Workflow types, names and ids

*LLD decision, LI-1.* The names below are fixed by this document. The ids are ING ST-4's.

| Workflow | Type name | Id | Id reuse policy | Started by |
|---|---|---|---|---|
| First ingest of a version | `IngestVersionWorkflow` | `ingest:{document_version_id}:0` | **allow duplicate failed only** (J2 can restart a terminated or failed run under the same id; ING ST-4, ID-34) | intake consumer (ING §7.1.1), J2 |
| Retry of a quarantined version | `ReindexVersionWorkflow` | `ingest:{document_version_id}:{attempt}`, `attempt` = the `reindex_request` count (≥ 1) | **allow duplicate failed only** (ING ST-4, ID-34) | I-1 (ING §5.3), J2 |
| Erase | `EraseScopeWorkflow` | `erase:{scope}:{target_id}` | **allow duplicate** (a closed id may run again: a ledger replay after a restore, ING §8.6, J8) | purge consumers (ING §8.2 to §8.4), J8 |
| Promotion copy | `PromotionCopyWorkflow` | `promotion:{migration_id}` | reject duplicate (a new attempt is a new `migration_id`, ING §10.3 step 8) | I-6 (ING §5.3) |
| Signals | **None.** A purge cancels; everything else is read from the row | | | |
| Queries | **None.** Status is read from the tables through I-2 to I-5 (ING §5.2) | | | |

"Already started" is success for every starter (ING ST-4). A `ReindexVersionWorkflow` reuses the ingest id family, so "one workflow per version" (ING ST-4) holds across a retry: a version has at most one open `ingest:{dvid}:*` (D-6).

### 5.3 Task queues

*LLD decision, LI-2 (ING ID-31).* Two work queues, each with a control queue, in the Worker Pool's `llm-<kind>` form (`llm-retrieval-generation-workers` `queues.py`).

| Queue | Kind | Polled by | Carries |
|---|---|---|---|
| `llm-ingestion` | work | `llm-ingestion-workers-ingest` | workflow tasks of ingest, re-index and promotion; `resolve_collection`, `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store`, `copy_pass`, `catch_up_pass`, `source_delete` |
| `llm-ingestion-control` | control | `llm-ingestion-workers-ingest` | `admit_version`, `version_state`, `record_hold`, `release_hold`, `quarantine_version`, `supersede_after_cancel`, `prepare_reindex`, `report_result`, `promotion_state`, `await_closed` |
| `llm-ingestion-erase` | work | `llm-ingestion-workers-erase` | workflow tasks of erase; `read_placement`, `fence_and_hide`, `delete_*`, `verify`, `ledger_and_publish` |
| `llm-ingestion-erase-control` | control | `llm-ingestion-workers-erase` | `erase_should_proceed`, `list_open_work`, `version_state`, `record_hold`, `release_hold`, `await_closed` |

| # | Rule |
|---|---|
| IWQ-1 | The starter chooses the work queue by workflow type: `EraseScopeWorkflow` on `llm-ingestion-erase`, every other type on `llm-ingestion` (ING §9.1, §16 `TEMPORAL_TASK_QUEUE_INGEST`, `TEMPORAL_TASK_QUEUE_ERASE`). One function in the engine, `task_queue_for(workflow_type)`, used by every start path including J2 and J8, so a restarted workflow lands where it started (WPL WQ-3) |
| IWQ-2 | **Erasure never waits for parsing** (ING WK-9). No ingest, re-index or promotion activity is registered on the erase queues, and no erase activity on the ingest queues. A test asserts the registration lists (§17.4) |
| IWQ-3 | Only workflows name a control queue, when they schedule a control activity. A starter never does (WPL §5.3) |
| IWQ-4 | A control activity is short (≤ 300 s) and never parses, embeds or deletes in bulk, except `quarantine_version`'s cleanup of one version's partial data, which heartbeats |
| IWQ-5 | **Tier queues later.** The HLD gives enterprise and strict tenants dedicated queues (HLD line 524). When Platform provisions them they are `llm-ingestion-enterprise` and `llm-ingestion-strict`, each one more Deployment of the same image (ING §9.1). Erasure keeps one queue for every tenant. Residency for inference is enforced at the Gateway (ING SEC-4), so a strict ingest queue is capacity isolation, not residency, until the HLD names regions (WPL WQ-8) |
| IWQ-6 | The plan and residency mode are read once at start from the starter's input, never mid-run (WPL WQ-6). Until IWQ-5 is built every tenant uses `llm-ingestion` |

**Why a control queue.** The ingest work queue has **one activity slot per pod** (ING WK-5). With ten pods busy parsing scanned documents for an hour each, a `quarantine_version` or a `record_hold` on the work queue would wait an hour. On the control queue, with its own slots on the same pods, it runs within seconds (WPL LW-16).

### 5.4 Determinism and the sandbox

The Worker Pool's rules, copied as is (WPL §5.4, PAT).

| # | Rule |
|---|---|
| IWT-1 | No I/O in workflow code. Every read, write, model call, Qdrant query and S3 access is in an activity |
| IWT-2 | Time from `workflow.now()`, randomness from `workflow.random()` (seeded by Temporal). Jitter (§8.1) uses `workflow.random()`, never `random` |
| IWT-3 | No threads, no environment reads, no global mutable state. Workflow numbers are code constants in `tuning.py` (WPL ADR-0004), never settings, because a setting that differs between two pods breaks replay |
| IWT-4 | Workflow code imports only through the sandbox-safe list (IWD-1) |
| IWT-5 | A workflow never loops without a timer or an activity between iterations |

### 5.5 Versioning

*LLD decision, LI-3, following WPL LW-12 and departing from the Workflow team's default (D-5).* Every workflow here can wait for a long time: a version held on `409 COLLECTION_FROZEN` or `tenant_collection_unresolved` has no end state until the cause clears (ING ST-2); a tenant erase soaks for three days (ING ID-26); a promotion can run for 18 hours (ING §10.3 step 7). Pinned workflows would keep every old build alive for that long. All four workflows therefore **auto-upgrade** onto the newest build at their next task, which is safe only with patch markers and a replay gate.

| # | Rule |
|---|---|
| IWV-1 | Any change to the order or number of commands in a workflow uses `workflow.patched("id")`, so old histories replay unchanged (WPL WV-1) |
| IWV-2 | Workflow, activity and search-attribute names are never changed. A new behaviour is a new name (WPL WV-2) |
| IWV-3 | A replay test runs in CI over recorded histories of every shipped workflow version, including a held version, a version held across a continue-as-new, a tenant erase in its soak and a promotion in catch-up (ING WK-8, CI-8; §17.2). A change that breaks replay fails the build |
| IWV-4 | A patch is removed only when Temporal visibility shows **no open workflow started before the build that introduced it**. A fixed number of days is not enough, because exempt holds have no bound. `make patch-audit` runs the visibility query and is part of the release checklist |
| IWV-5 | Each work queue is one **Worker Deployment**, named for its deployment (`llm-ingestion-workers-ingest`, `llm-ingestion-workers-erase`). The build id is the image tag, which carries the engine tag (WPL WV-5) |
| IWV-6 | Activities are not versioned by Temporal: an activity runs on whichever build polls it. An engine change that alters an activity's contract is a new activity name (IWV-2) |

If the cluster does not support Worker Deployments (WPL PL-6 open), the fallback is build-id sets with the same markers and replay gate (WPL §17.4).

### 5.6 Timeouts, heartbeats and retries

*Design defaults*, set against ING §13.3 and §16 and tuned at the first integration run (ING CFG-1). Parse values wait for the OCR benchmark (ING OQ-5, L19). Every activity is scheduled with cancellation type `TRY_CANCEL` (WPL §5.6).

| Activity | Queue | Start-to-close | Heartbeat timeout | Attempts | Backoff | Never retried |
|---|---|---|---|---|---|---|
| `admit_version`, `version_state`, `record_hold`, `release_hold`, `erase_should_proceed`, `list_open_work`, `promotion_state` | control | 30 s | none | 5 | 1 s doubling, cap 10 s, full jitter | none |
| `quarantine_version`, `supersede_after_cancel` | control | 300 s | 30 s | 5 | as above | none |
| `prepare_reindex` | control | 60 s | none | 5 | as above | none |
| `report_result` | control | 60 s (R&G answers in 5 s, 3 tries inside, ING §13.3) | none | 3 | as above | `409 MIGRATION_MISMATCH`, `404`, `400` (returned as outcomes, ING §10.3) |
| `await_closed` | control | `cancel.ack_timeout_s` + 30 s = 90 s | 15 s | 1 (the workflow retries, §8.5) | n/a | n/a |
| `resolve_collection` | work | 60 s | none | 3 | 1 s doubling, cap 30 s, full jitter (ING §13.3) | none |
| `intake_checks` | work | 300 s | 30 s | 3 | as above | none |
| `parse` | work | `PARSE_START_TO_CLOSE_SECONDS`, 7,200 s *design default*, *to be measured* (ING OQ-5) | 60 s, beaten every 20 s by a background task (IWA-3) | 3 | as above | none |
| `chunk` | work | 900 s | 60 s | 3 | as above | none |
| `enrich` | work | 300 s | 60 s | 3 | as above | none |
| `embed_store` | work | 3,600 s | 60 s (after each batch, and by the background task) | 3 | as above | none |
| `copy_pass`, `catch_up_pass`, `source_delete` | work | 14,400 s | 60 s | 3 | as above | none |
| `read_placement`, `ledger_and_publish` | erase | 120 s | none | 3 | as above | none |
| `fence_and_hide`, `delete_points`, `delete_rows`, `delete_objects`, `verify` | erase | 1,800 s | 30 s | 3 | as above | none |
| `delete_caches` | erase | 300 s | 30 s | 3 | as above | none |

| # | Rule |
|---|---|
| IWA-1 | Activity attempts are few: work activities at most 3, control-queue state writes 5 with a 10 s cap (ING §13.3, ID-35). Long outages are covered by the **workflow's hold loop**, not by activity retries (ING WK-2, EM-6) |
| IWA-2 | A heartbeat carries counts only (pages done, batches done), never ids of content and never text (WPL WA-16) |
| IWA-3 | **The heartbeat does not depend on the call.** A long activity runs a background task that heartbeats every third of its heartbeat timeout for the life of the activity, so a single slow OCR page or embed batch never misses a beat (ING §7.3 Heartbeat, WK-3; WPL WA-14) |
| IWA-4 | A heartbeat that reports a cancellation, or a worker shutdown, sets the engine's `stop` token (EA-9). The engine stops at the next page or batch boundary |
| IWA-5 | An engine transaction rolls back cleanly on `CancelledError` and returns its connection to the pool (WPL WA-15) |

### 5.7 History bounds

An `IngestVersionWorkflow` without a hold writes about 40 events (six work activities, a few control activities). Each wake of a hold loop adds a timer, a `version_state` and possibly a `record_hold`: about 6 events. At the backoff cap of 3,600 s (ING `hold.backoff_cap_s`) that is about 150 events a day, so a 30-day exempt hold adds about 4,500, under the alert threshold of 10,000 (WPL §5.7).

*LLD decision, LI-4 (WPL LW-13).* **Continue-as-new is used only when Temporal suggests it** (`workflow.info().is_continue_as_new_suggested()`), and only inside a hold wait, never mid-step. It carries the input and a `Continuation` (§4.3): active seconds so far, when the current hold started, and the stage to resume. The row is the truth, so the next run re-reads it (EA-3) before acting.

An `EraseScopeWorkflow` stays small because every loop over collections, generations and objects runs inside its activities (§4.2). The quiescence loop of a tenant purge (ING §8.4 step 1) adds about 10 events a pass; it ends after two clean passes.

---
## 6. Workflows

Every workflow is a thin sequence of activities (ING §9.1). The pseudocode below is the specification of order and branching; the code follows it line for line, and the replay suite pins it (IWV-3).

### 6.1 `IngestVersionWorkflow`

**Input:** `IngestInput` (§4.3). **Queue:** `llm-ingestion`. **Id:** `ingest:{document_version_id}:0`.

```text
run(input, cont = none):
    stage  = cont.stage or "start"
    clock  = ActiveClock(cont.active_seconds)            # counts active time only (IWH-4)

    s = control version_state(version)                    # EA-3
    if s is gone                       -> end quietly ("gone")
    if s.state not in {received, parsing}
                                       -> end quietly ("not_mine")   # a redelivery; another attempt owns it (ING §7.1.3 check 3)

    if stage == "start":
        admit loop:                                        # §8.3; not active time, not a liveness hold
            r = control admit_version(version)
            if r.kind == wait          -> sleep(r.seconds); continue
        stage = "resolve"

    for step in [resolve_collection, intake_checks, parse, chunk, enrich, embed_store] from stage:
        r = run_step(step)                                 # the hold loop of §8.1
        if r.kind == quarantine        -> end ("quarantined")          # the engine wrote S-03 or S-05
        if r.kind == gone              -> end quietly ("gone")
        if clock.active > WORKFLOW_ACTIVE_BOUND_SECONDS
                                       -> control quarantine_version(parse_timeout, workflow_timeout, step); end
        stage = next(step)

    for wid in r.cancel_ids:                               # EA-7: lower versions that never reached indexed
        cancel_and_await(wid)                              # §8.5
        control supersede_after_cancel(version_of(wid))
    end ("indexed")                                        # DocumentIndexed was written by embed_store step 11, or by J5
```

Notes:

- **`resolve_collection` and `intake_checks` run only while the state is `received`.** `intake_checks` writes S-02. A held tenant-level version stays in `resolve_collection`'s hold loop with `tenant_collection_unresolved`, exempt from the liveness bound (ING §7.2, ST-2).
- **`embed_store` runs steps 1 to 11 of ING §7.7** in one activity, vectors in memory (ING OQ-20). A version that cannot be visible ends with no `DocumentIndexed`; that is the engine's decision (ING §7.7 step 9).
- **A held version keeps the stage it was in.** A hold never moves a version backwards (ING ST-3).
- **The workflow writes no state itself.** Each state change is the engine's, inside an activity.

### 6.2 `ReindexVersionWorkflow`

**Input:** `ReindexInput`. **Queue:** `llm-ingestion`. **Id:** `ingest:{document_version_id}:{attempt}`, `attempt` ≥ 1.

I-1 has already moved the version from `quarantined` to `parsing` (S-06) and written the `reindex_request` (ING §5.3). The workflow:

```text
run(input):
    s = control version_state(version)
    if s is gone or s.state != parsing  -> end quietly
    plan = control prepare_reindex(version, request)      # keep a live IR, or parse again (ING §4.6: IR expires after 180 days)
    continue as IngestVersionWorkflow's step loop from "parse"
    # on any end, the engine marks the reindex_request done or failed (ING J4 is the backstop)
```

A role correction never starts this workflow (ING ST-6, §10.2). A live `indexed` version is never re-run (ING §10.1).

### 6.3 `EraseScopeWorkflow`

**Input:** `EraseInput`. **Queue:** `llm-ingestion-erase`. **Id:** `erase:{scope}:{target_id}`. The consumer has already written the tombstone or marker and the ledger intent in S3 before starting it (ING INT-13).

```text
run(input):
    if scope == tenant:
        run_erase(read_placement)                         # C-I2 per collection, saved in the ledger BEFORE the soak (ING §8.4)
        sleep_until(input.not_before)                     # the soak: tenant.purge_soak_days (ING ID-26), computed by the consumer
        if control erase_should_proceed(scope, target) == abandon
                                       -> end ("abandoned"), alert       # EA-8: the registry no longer says purging

    passes_clean = 0
    loop:                                                  # one pass for a document; a quiescence loop for a tenant (ING §8.4 step 1)
        w = control list_open_work(scope, target)          # EA-5: cancel_ids, and for a tenant wait_ids (open erases)
        for wid in w.cancel_ids: cancel_and_await(wid)     # §8.5; nothing is erased before every id is closed (ING §8.2 step 1)
        for wid in w.wait_ids: await_closed([wid])         # an erase is waited for, never cancelled (ING ID-33)
        if scope == document_version: run_erase(fence_and_hide)   # ING §8.2 steps 2, 3; tender and tenant scope run no fence (ING E-1, ID-33)
        run_erase(read_placement)                          # C-I2 per collection, else the saved placement (ING §8.3 step 3)
        run_erase(delete_points); run_erase(delete_rows)
        run_erase(delete_objects); run_erase(delete_caches)
        v = run_erase(verify)
        if v.nonzero                   -> continue                       # a non-zero count is a retry, never a quarantine
        w = control list_open_work(scope, target)          # close anything still open, then verify again (ING §8.2 step 5)
        if w.cancel_ids or w.wait_ids:
            for wid in w.cancel_ids: cancel_and_await(wid)
            for wid in w.wait_ids: await_closed([wid])
            passes_clean = 0; continue
        v = run_erase(verify)
        if v.nonzero                   -> passes_clean = 0; continue
        passes_clean += 1
        if scope != tenant or passes_clean == 2 -> break

    run_erase(ledger_and_publish)                          # ledger complete; DocumentPurged per collection (document scope only)
    end ("erased")
```

`run_erase` is the hold loop of §8.1 with one difference: **an erase never quarantines** (ING §9.2, INT-9). Exhausted attempts and holds wait and retry for as long as it takes; AL-8 pages when a document erase is older than its bound or a tenant erase reaches day 5 (ING §15.5). A tender erase also records the C-I6 intent inside `ledger_and_publish` (ING §8.3 step 5).

| Scope | Passes | Publishes | Source |
|---|---|---|---|
| `document_version` | one, then the second verify | `DocumentPurged` per collection the version was in, none if it never had one | ING §8.2 |
| `tender` | one, then the second verify | nothing (E-1) | ING §8.3 |
| `tenant` | until two consecutive clean passes, after the soak; reference collections excluded by the engine | nothing; `tenant_registry` set to `purged` | ING §8.4 |

### 6.4 `PromotionCopyWorkflow` (*out of launch*, ING D-7: the Lead's answer, unless R&G confirms it is needed)

**Input:** `PromotionInput`. **Queue:** `llm-ingestion`. **Id:** `promotion:{migration_id}`. Started by I-6 (C-I7).

```text
run(input):
    run_step(copy_pass)
    loop:
        run_step(catch_up_pass)                            # re-syncs is_current and role too (ING §10.3 step 3)
        r = control report_result(migration)               # C-I8
        if r == active                 -> break                          # R&G cut over inside the call; the engine moved collection_id (ING §10.3 step 5)
        if r == incomplete             -> continue                       # 409 MIGRATION_INCOMPLETE
        if r in {mismatch, failed, defect} -> end ("abandoned" or "failed"), alert
        if now > deadline              -> control report_result(failed, "report_deadline"); end ("failed")
    wait for source delete:                                # C-I10 arrives on I-7, which marks the job row; the row is the truth
        every PROMOTION_POLL_SECONDS: if control promotion_state(migration) == source_delete_requested -> break   # EA-10
        if waited > PROMOTION_SOURCE_DELETE_WAIT_SECONDS -> end ("cutover_no_delete"), alert       # the source is kept, never deleted blind
    run_step(source_delete)                                # compares per-version counts, deletes only if all match (ING §10.3 step 6)
    end ("source_deleted")
```

The deadline is `promotion.report_deadline_s` (64,800 s, below R&G's 86,400 s, ING §16), passed in the input by I-6 so the workflow stays deterministic. A purge of the tender cancels this workflow first (ING §8.3 step 1, §6.3 here).

### 6.5 One document, end to end

```mermaid
stateDiagram-v2
    [*] --> Admit: start ingest:{dvid}:0
    Admit --> Admit: wait (admission)
    Admit --> Resolve
    Resolve --> Resolve: hold (frozen, 5xx, no tenant route)
    Resolve --> Intake
    Intake --> Intake: hold (key service, S3)
    Intake --> Parse: S-02 by the engine
    Parse --> Parse: hold (OCR busy) / retry at page boundary
    Parse --> Chunk
    Chunk --> Enrich
    Enrich --> Enrich: hold (profile service)
    Enrich --> EmbedStore
    EmbedStore --> EmbedStore: hold (Gateway quota, Qdrant)
    EmbedStore --> Done: indexed, visible, notified
    Resolve --> Quarantined
    Intake --> Quarantined
    Parse --> Quarantined
    EmbedStore --> Quarantined
    Admit --> Gone
    Parse --> Cancelled: erase or supersede
    Done --> [*]
    Quarantined --> [*]
    Gone --> [*]
    Cancelled --> [*]
```

---

## 7. Activities

### 7.1 What every activity does first and last

| # | Rule |
|---|---|
| IWA-6 | **First:** read the tenant and ids from the input, bind the trace and correlation ids to the context (ING §11.2), start the background heartbeat if the activity has a heartbeat timeout (IWA-3), and call the engine with the heartbeat port and stop token (EA-9). The engine binds the tenant inside each transaction (ING RLS-1) |
| IWA-7 | **Last:** map the outcome through `_guard` (§4.4), record the outcome metric (§14.1), stop the heartbeat task, return a small model. Never return content (IWB-5) |
| IWA-8 | An activity never reads the tenant from anywhere but its input, which the starter set from the verified envelope (ING RLS-5, §9.1) |
| IWA-9 | An activity holds no state between calls. Pools and clients come from `ingestion.engine.bootstrap`, built once per process (IWD-8) |

### 7.2 The activity catalogue

The engine owns what each function does (ING §9.2). The workers own the wrapper's behaviour below.

| Activity | Heartbeat details | Idempotency the wrapper relies on | Wrapper notes |
|---|---|---|---|
| `admit_version` | none | Re-admission of an admitted version returns `admitted` | `wait` carries seconds, never a queue position |
| `version_state` | none | Read only | Returns codes only |
| `resolve_collection` | none | Placement written once (ING §4.3.1) | `410` returns `quarantine` (`collection_purging`), `409 FROZEN` returns `hold` (ING §7.2) |
| `intake_checks` | parts read | Checks are pure until S-02 | No S3 call before the key-prefix check (ING SEC-10) |
| `parse` | pages done, pages total | IR is content-addressed; OCR pages cached (ING §7.3) | §7.3 |
| `chunk`, `enrich` | sections done | Pure functions of their inputs (ING §7.4, §7.5) | |
| `embed_store` | batches done | Primary key and point id overwrite (ING §7.7) | Returns `cancel_ids` (EA-7) |
| `quarantine_version` | rows removed | A second call for the same attempt returns `ok` (EA-1) | Called only by a workflow; never for an erase |
| `record_hold`, `release_hold` | none | `held_since` set once; release adds once (EA-2) | |
| `supersede_after_cancel` | rows removed | Compare-and-set (ING ST-5) | Only after `await_closed` returned `closed` |
| `prepare_reindex` | none | One open `reindex_request` per version (ING §4.3.3) | |
| erase activities | batches done | Deleting nothing is success; verify decides (ING §13.2) | Never quarantine |
| `copy_pass`, `catch_up_pass`, `source_delete` | points done | By point id (ING §10.3) | |
| `report_result` | none | `migration_id` (ING §10.3) | Answers mapped to outcomes, not failures |
| `await_closed` | ids still open (count) | Read only | The workers' own activity (§8.5); the only one that uses the Temporal client |

### 7.3 The `parse` activity

`parse` is the one activity that decides the ingest worker's shape.

| Concern | Design |
|---|---|
| One at a time | The ingest work worker has **one activity slot per pod** (`MAX_CONCURRENT_ACTIVITIES = 1`, ING WK-5), so one document's bytes are in memory per pod |
| Memory | The decrypted file lives only in memory and in the child's private tmpfs, never on a persistent disk (ING §7.3 Decrypt). The pod's memory limit covers the parent, the children and the tmpfs (§16.1); the figure is *to be measured* (ING `parse.child_rss_mb`) |
| Children | The engine spawns each parser as a child process with no network, no credentials and a seccomp profile (ING SEC-18). The pod gives them a read-only root, a memory-backed scratch volume and no service-account token (§13.3) |
| Heartbeat | The background task beats every 20 s (IWA-3); the heartbeat details hold pages done and pages total |
| Cancellation | A cancelled heartbeat sets `stop`; the engine finishes the current page, aborts any upload of a half-written IR and raises `Cancelled` (ING WK-4) |
| Shutdown | On `SIGTERM` the worker sets `stop` on the running parse; the engine ends at the next page boundary with a retryable `Interrupted`; the attempt resumes on another pod from the OCR cache (ING §17.3). The grace period is `WORKER_SHUTDOWN_GRACE_SECONDS` (§12.4) |
| Integrity | Nothing derived from the bytes is committed before the size and SHA-256 check at the end of the stream (ING §7.3 Integrity gate). A mismatch returns `quarantine` |
| Timeout | Start-to-close `PARSE_START_TO_CLOSE_SECONDS`; three attempts; then `quarantine_version(parse_timeout, stage_timeout)` (IWH-5) |
| Result | The IR reference (an S3 key under `ingestion/{document_version_id}/ir/`, which is an id, not content), page counts and `pages_needs_review` |

---

## 8. Holds, Waits and Cancellation

### 8.1 The hold loop

A `Hold` means a dependency is busy or down; the document is not at fault (ING INT-9). The workflow waits and tries the same step again. `run_step(step)`:

```text
run_step(step):
    n = 0
    loop:
        r = work step(...)
            on ActivityError after attempts:
                if timeout -> return control quarantine_version(timeout_reason(step), stage_timeout, step)   # IWH-5
                r = Outcome(hold, "retries_exhausted")                                                  # IWH-2
        if r.kind != hold:
            if n > 0: control release_hold(version)
            return r
        if n == 0: control record_hold(version, r.code); hold_started = now
        if not exempt(r.code) and now - hold_started > HOLD_LIVENESS_BOUND_SECONDS:
            return control quarantine_version(liveness_reason(step), hold_timeout, step)                 # IWH-3
        sleep(full_jitter(n))                                                                            # IWH-1
        if continue_as_new_suggested(): continue_as_new(input, Continuation(clock, hold_started, step))
        s = control version_state(version); if s is gone -> return gone                                  # the row is the truth
        n += 1
```

| # | Rule |
|---|---|
| IWH-1 | **Full jitter.** The wait is a random value between 0 and `min(HOLD_BACKOFF_CAP_SECONDS, HOLD_BACKOFF_BASE_SECONDS × 2^n)`, drawn with `workflow.random()`, so held workflows do not retry together after a recovery (ING §13.3 (1)). Base 30 s, cap 3,600 s (ING `hold.backoff_cap_s`), *design defaults* |
| IWH-2 | Exhausted activity attempts on a transient error become `Hold("retries_exhausted")`, never a quarantine at once (ING §13.3: "the hold timer, not the activity, covers longer outages") |
| IWH-3 | A non-exempt hold open longer than `HOLD_LIVENESS_BOUND_SECONDS` (86,400 s, ING `hold.liveness_bound_s`) is quarantined by the workflow with cause `hold_timeout`; for `embed_store` the reason is `embed_failure` or `store_failure` with cause `retry_exhausted` by the hold's code (ING §22.2). ING J1 remains the backstop for a lost or hung workflow |
| IWH-4 | **Exempt holds** (`collection_frozen`, `tenant_collection_unresolved`) never reach the liveness bound and alert instead (ING ST-2, AL-2). **Admission waits** are neither a hold for the liveness bound nor active time (ING ST-2, ID-23) |
| IWH-5 | A step whose activity times out on every attempt is quarantined with the stage's timeout: `parse_timeout` / `stage_timeout` for `parse`; `stage_failure` / `stage_timeout` otherwise (ING §22.2). A timeout is not a hold: the dependency answered nothing for longer than the step may take |
| IWH-6 | **The workflow bound** (`WORKFLOW_ACTIVE_BOUND_SECONDS`, 14,400 s, ING `workflow.bound_s`) counts active time only: time since start minus holds and admission waits (ING J1). Past it the workflow quarantines `parse_timeout` / `workflow_timeout` |
| IWH-7 | The dependency pause and the global hold budget (ING §13.3 (2), (3)) live in the engine: a paused dependency answers `Hold("dependency_paused")` at once without calling out. The workflow treats it like any hold |
| IWH-8 | Every wake re-reads the row (EA-3). A version purged, superseded or erased while held ends the workflow quietly |
| IWH-9 | The numbers in IWH-1, IWH-3 and IWH-6 are code constants in `tuning.py` (IWT-3) and **must equal** the Ingestion Service's settings of the same meaning, because J1 applies the service's values. A contract test reads both (§17.4) |

### 8.2 What each hold code means here

| Hold code (from the engine) | Exempt from the liveness bound | Typical stage | Alert |
|---|---|---|---|
| `collection_frozen` | yes | `resolve_collection` | AL-2 after a long hold |
| `tenant_collection_unresolved` | yes | `resolve_collection` | AL-2 at once (ING §7.2) |
| `admission` | yes (ING ID-23) | before the first stage | none |
| `rg_unavailable`, `scope_store_unavailable` | no | `resolve_collection`, `embed_store` | AL-2 |
| `key_service_unavailable`, `source_throttled` | no | `intake_checks`, `parse` | AL-2 |
| `ocr_unavailable`, `gateway_quota`, `residency_capacity` | no | `parse`, `embed_store` | AL-2 (ING EM-6) |
| `profile_unavailable` | no | `intake_checks`, `enrich` | AL-2 |
| `qdrant_unavailable`, `database_unavailable` | no | `embed_store` | AL-2 |
| `dependency_paused` | no | any | AL-2 |
| `retries_exhausted`, `unclassified` | no | any | `unclassified` alerts at once (ING §9.2) |

The list is closed and lives in ING §22.3 (ID-36); `source_throttled` is distinct from the quarantine cause `source_unavailable`. A code the workers do not know is treated as non-exempt and alerts (`hold_unknown_code`).

### 8.3 Admission waits

ING ID-23 limits each tenant to `admit.tenant_parsing_max` concurrent `parsing` versions and a cap of queued scanned pages, and starts waiting versions round-robin across tenants. The workflow asks `admit_version` (EA-4) before resolving; on `wait(seconds)` it sleeps and asks again. The engine records `hold_reason = admission` and owns the round-robin, so fairness lives in one place (the database) and survives a worker restart. *LLD decision, LI-5.* Using the Worker Pool's `TenantSlots` workflow instead is rejected: PAT says to copy the idea, not the mechanism, because its bottleneck (Gateway calls per section) is not parsing (ING OQ-36).

### 8.4 Being cancelled

An `IngestVersionWorkflow`, `ReindexVersionWorkflow` or `PromotionCopyWorkflow` is cancelled by an `EraseScopeWorkflow` (a purge), by a higher version's `IngestVersionWorkflow` (a supersession, EA-7), or by an operator (§14.7).

| # | Rule |
|---|---|
| IWC-1 | A cancellation reaches a running activity at its next heartbeat (≤ 20 s, IWA-3) and a sleeping workflow at once. The engine stops at the next page or batch boundary (EA-9) |
| IWC-2 | **The cancelled workflow writes nothing on the way out.** No quarantine, no hold release, no state. The canceller owns the next state: the erase fences, the superseding version supersedes (ING ST-4) |
| IWC-3 | Partial data left by the cancelled work is removed by the canceller: by the erase's deletes, or by `supersede_after_cancel` (EA-7). A late activity attempt that survives is stopped by the engine's fence (ING §7.7 step 4) and swept by the second verify or J6 |
| IWC-4 | A cancelled workflow ends in Temporal's `Cancelled` status. That is not a failure and pages nobody |

### 8.5 Cancelling, and waiting for the acknowledgement

ING ST-4: "Purge and supersede cancel the workflow first and wait for its acknowledgement; if the acknowledgement times out the state write does not happen and the caller retries." The engine cannot do this (D-2). The workers do it in two parts:

```text
cancel_and_await(wid):
    n = 0
    loop:
        external(wid).cancel()                     # a workflow command; "not found" and "already closed" are success
        r = control await_closed([wid])            # describe until closed, or CANCEL_ACK_TIMEOUT_SECONDS
        if r.all_closed -> return
        n += 1; emit cancel_ack_timeout; if n == 1: alert AL-6
        sleep(full_jitter(n))                      # then send the cancel again
```

| # | Rule |
|---|---|
| IWC-5 | `await_closed` is the workers' own activity. It uses the worker's Temporal client to `describe` each workflow id and returns when every one is closed or the timeout passes. It is the only code in this repository that calls the Temporal client from an activity (IWD-3) |
| IWC-6 | **Nothing is erased, fenced or superseded before every id is closed.** An erase or a supersession waits as long as it takes; the AL-6 metric is emitted at the first timeout and AL-6 pages when the cumulative wait for the acknowledgement passes 10 minutes (ING AL-6, ID-35) |
| IWC-7 | `CANCEL_ACK_TIMEOUT_SECONDS` is 60 (ING `cancel.ack_timeout_s`). A healthy activity acknowledges within one heartbeat interval (20 s). A dead worker's activity is closed by its heartbeat timeout (60 s), after which the workflow processes the cancel |
| IWC-8 | A workflow id that does not exist is closed. A cancel never starts a workflow |
| IWC-9 | An erase that is itself cancelled (an operator) ends without fencing; the purge consumer's ledger intent stays open and AL-8 pages, so a cancelled erase is never silent |

### 8.6 The row is the truth

Every workflow reads the version's or the job's row before it acts after a wait, and ends quietly when the row says the work is gone or owned by someone else (EA-3, EA-6). A lost workflow is restarted from its row by the Ingestion Service's J2 under the same id (ING §13.4, §17.8 Temporal loss). No state lives only in Temporal.

---
## 9. Data Access and Write Authority

### 9.1 The database role

The engine runs inside the worker pods as **`ing_activity`**, the activity-scoped role of ING §4.1 (HLD line 807, as R&G uses `rag_activity`). It has no `BYPASSRLS` (ING ID-12) and binds the tenant inside each transaction (ING RLS-1). The workers hold the connection string and nothing else.

*LLD decision, LI-6 (proposed).* **One login per deployment**, both members of `ing_activity`: `ing_activity_ingest` and `ing_activity_erase`. A login per deployment lets Platform rotate, audit and revoke each on its own and lets a later grant split narrow the erase login to deletes and the ingest login to writes (IOQ-4). Both connect through PgBouncer in transaction mode; the engine's start-up probe refuses to start on a session-wide tenant setting (ING RLS-3).

### 9.2 Transactions

Every transaction is the engine's (ING §4.4, §7.7, §8). The workers never open one, never hold one across an activity, and never retry inside one. An activity that is cancelled mid-transaction leaves it to roll back (IWA-5).

### 9.3 Stores each deployment reaches

| Store | Ingest worker | Erase worker | Through |
|---|---|---|---|
| Postgres `llm_corpus`, schema `ingestion` | read, write (rows hidden, then committed; ING §7.7) | read, delete, fence (ING §8) | engine, `ing_activity_*` |
| Qdrant | upsert, set payload, count, **delete by explicit point id inside a version that has not completed its store** (ING WK-10, ID-32) | delete (by filter and scope token), count | engine, vendored `corpusscope` (ING §3.1) |
| S3 source objects (Tender's) | **read by version** | none | engine; IRSA (§13.5) |
| S3 `{tenant_id}/ingestion/` (IR, OCR cache) | read, write | list versions, delete every version and marker | engine; IRSA |
| S3 ledger bucket (Object Lock) | none | write | engine; IRSA (ING §8.6) |
| Valkey `{tenant_id}:` keys | read, write (profile cache, parse-lane flags, dependency pause) | delete (caches) | engine |
| Key service (transit unwrap) | **unwrap** | **none** | engine (ING §14.3) |
| Model Gateway (`embed`, OCR) | call | none | engine |
| R&G internal routes | C-I1, C-I2, C-I4, C-I6, C-I8 | C-I2, C-I6 | engine |
| Domain Profile Service | read pinned profile | none | engine |
| Temporal | poll; cancel via workflow command; `describe` (`await_closed`) | the same | Temporal SDK |

The erase worker never holds the right to unwrap a key or read a source document. The ingest worker never deletes object versions or writes the ledger (§13.5); its only deletes are Qdrant points by point id for its own unfinished versions (ING WK-10).

---

## 10. Events

The workers publish **no events of their own** and consume none.

| What | Where it happens |
|---|---|
| `DocumentReceived`, `DocumentQuarantined`, `DocumentSuperseded`, `DocumentIndexed`, `DocumentPurged` | Written by the engine into the outbox, in the transaction of the state change (ING INT-1, §11.3), inside an activity running here |
| Publishing to SNS | The Ingestion Service's outbox relay, in its own process (ING §17.2). The worker pods run no relay |
| Consuming Tender and IAM events | The Ingestion Service (ING §11.4) |
| Browser or progress events | None (ING ID-17; Worker Pool LLD I-2) |

A workflow outcome is therefore never an event. An operator learns it from Temporal visibility; Tender learns it from the event the engine wrote.

---

## 11. Concurrency and Capacity

### 11.1 The bounds

| Bound | Value | Source |
|---|---|---|
| Concurrent ingest workflows doing work | 10: ingest pods (max 10) × one work slot | HLD line 425; ING WK-5, §17.3 |
| Concurrent `parsing` versions per tenant | 3 of the 10 | ING ID-23 `admit.tenant_parsing_max` |
| Erase activities at once | 2 pods × 20 slots | ING WK-5 `erase.worker_max_concurrent_activities` |
| Control activities at once | 8 per pod, both deployments | *design default* |
| Workflow tasks at once | 16 per pod | *design default* |
| Gateway, Qdrant, R&G calls | bounded inside the engine by its batch sizes and the hold budget | ING §13.3, EM-3 |

### 11.2 Slots

| Worker | Queue | `MAX_CONCURRENT_ACTIVITIES` | `MAX_CONCURRENT_WORKFLOW_TASKS` |
|---|---|---|---|
| ingest | `llm-ingestion` | **1** (one parse per pod; the lighter steps of a document also take this slot, in order) | 16 |
| ingest | `llm-ingestion-control` | 8 | n/a (activity-only) |
| erase | `llm-ingestion-erase` | 20 | 16 |
| erase | `llm-ingestion-erase-control` | 8 | n/a |

A promotion's `copy_pass` takes an ingest slot for its duration. Promotions are rare (a tender restricted after documents exist) and are *out of launch* (ING D-7, unless R&G confirms they are needed); if one is running during a burst it costs one of ten slots. Moving promotion to its own queue is a later choice (IOQ-6).

### 11.3 Capacity

| Case | Arithmetic | Source |
|---|---|---|
| Born-digital | About 0.2 s a page for the native reader (old figure). A 100-page document is minutes; a burst of 200 an hour is a queue-depth matter for 10 pods | ING §17.3 |
| Scanned | About 105 minutes for 100 pages on the one OCR figure on record; 10 pods finish about **5.7 such scans an hour**. The HLD burst and the 12-minute target are **not met** on that figure | ING §17.3, deviation 32, OQ-5 |
| Erase | I/O-bound, bounded by Qdrant and S3 delete rates; *to be measured* | ING §8 |

The workers add no capacity of their own: the OCR fleet behind the Gateway is the bottleneck for scans (ING D-3).

### 11.4 Back-pressure and fairness

1. **Admission** keeps one tenant's bulk upload from taking every slot (§8.3, ING ID-23).
2. **Queue backlog** drives scaling (§16.3). A backlog past its bound is AL-10's scale watch (ING §15.5).
3. **The dependency pause** stops held workflows from hammering a down dependency (IWH-7).
4. **Full jitter** spreads retries after a recovery (IWH-1).

---

## 12. Failure Handling and Recovery

### 12.1 Failure scenarios

| Scenario | Behaviour |
|---|---|
| A worker pod is killed mid-parse | The activity's heartbeat times out (60 s); the attempt runs on another pod and resumes from the OCR cache; nothing is committed twice (ING §7.3 Idempotency) |
| A worker is killed mid-workflow-task | Temporal replays the history on another pod; no state lost |
| A parse child is killed at its memory limit | The engine returns `quarantine` (`stage_failure` / `limit_exceeded` or `corrupt_file`, ING §7.3 Failure classes); never retried |
| The pod is OOM-killed (the parent, not a child) | Treated as a crash: the activity retries; three OOMs in a row end as `parse_timeout` / `stage_timeout`; alert IWAL-5 |
| Gateway quota or residency refusal | `Hold`; the workflow waits (ING EM-6) |
| R&G answers `409 COLLECTION_FROZEN` | Exempt hold; alert after a long hold (ING §7.2) |
| Key service down | `Hold`; never quarantine (ING §13.5) |
| Postgres down | Every activity fails transiently, then `Hold("retries_exhausted")`; workflows wait; nothing is quarantined before the liveness bound |
| Temporal down | Workers cannot poll; running activities finish but cannot report; Temporal retries them on recovery. The Ingestion Service cannot start workflows and does not acknowledge its messages; J2 starts them later (ING §13.5) |
| A purge arrives during a parse | The erase cancels and waits (§8.5); the parse stops at a page boundary; the erase fences and deletes |
| A higher version commits while a lower one is parsing | The higher version's workflow cancels the lower one (EA-7), waits, and calls `supersede_after_cancel` |
| A deploy breaks replay | CI stops it (IWV-3). If one escapes, workflow tasks fail with non-determinism; IWAL-1 pages; roll back the build (§16.6, RB-W1) |
| The codec key is missing or wrong | The worker refuses to start outside local, dev and test; readiness never passes |
| A certificate expires | Readiness fails; IWAL-3 fires before expiry |

### 12.2 Recovery paths

| Lost | Recovery |
|---|---|
| A workflow (Temporal lost it, or it was terminated) | ING J2 starts it again from the row under the same id; `received` and `parsing` rows only (ING §17.8 Temporal loss) |
| An erase workflow | The ledger entry in S3 says it is incomplete; J8 or the restore replay starts `erase:{scope}:{target}` again, which allow-duplicate permits (§5.2) |
| A promotion workflow | The `promotion_job` row; J4 closes a stale job, and R&G mints a new `migration_id` for a new attempt (ING §10.3 step 8) |
| The worker pods | Stateless; restart. Unacknowledged activities retry |

### 12.3 There is no dead-letter queue

A workflow that cannot progress holds, quarantines through the engine, or ends quietly. It never parks a message. The Ingestion Service's dead-letter queues are for its consumers only (ING §11.5).

### 12.4 Graceful shutdown

On `SIGTERM` a worker stops polling both of its queues, sets `stop` on every running activity (IWA-4), and waits up to `WORKER_SHUTDOWN_GRACE_SECONDS` (300 s, *design default*) for them to return. A parse returns at the next page boundary with a retryable `Interrupted`; a delete returns at the next batch. An activity still running at the end of the grace is retried elsewhere. The pod's `terminationGracePeriodSeconds` is the grace plus 60 s. The grace is deliberately **shorter** than the parse start-to-close: a long parse resumes from its cache instead of holding a pod for hours during a rollout (ING §17.3).

---

## 13. Security

### 13.1 Identity and tenant isolation

| # | Rule |
|---|---|
| IWS-1 | The tenant comes only from the workflow input, which the Ingestion Service set from the verified envelope (ING §9.1, RLS-5). The workers never derive a tenant from anything else |
| IWS-2 | Every engine call binds the tenant inside its transactions, under `ing_activity`, with no `BYPASSRLS` (ING RLS-1, ID-12) |
| IWS-3 | Every Qdrant call carries the four-field filter and the shard key through `corpusscope` (ING INT-12). The workers make no Qdrant call of their own (IWD-3) |
| IWS-4 | Workflow inputs carry ids only: no roles, no keys, no object metadata beyond ids (ING §7.3 Input: the wrapped key is read from the row, never carried in workflow input) |

### 13.2 No content in history

| # | Rule |
|---|---|
| IWS-5 | Workflow input, activity results, heartbeat details, search attributes and failure messages carry ids, counts and codes only (ING INT-8, SEC-1) |
| IWS-6 | **Failure hygiene.** Every `ApplicationError` is raised with a fixed message, no `details` and no chaining (WPL WS-11, §4.4) |
| IWS-7 | **Failure converter** with `encode_common_attributes=True`, so any message and stack trace the SDK writes is encoded (WPL WS-12) |
| IWS-8 | **Payload codec**: AES-256-GCM, key id as associated data, key from a mounted file, `KeyProvider` port (WPL ADR-0002, copied as is per PAT). A codec server behind single sign-on lets an operator read a history without the key leaving the platform. Custody of the key is Platform's (IOQ-5) |
| IWS-9 | **Canary test.** A canary string is planted in a fixture document's bytes, in its parsed text and in a raised engine error, and every recorded history, heartbeat detail, log line and span is scanned for it. The build fails if it appears. PAT: "Ingestion's histories carry more sensitive content than R&G's", so the scan covers document bytes and parsed text, not only prompts |
| IWS-10 | Replay histories are recorded in CI, never on a developer machine, or their paths are scrubbed (PAT: one of the Worker Pool's histories leaked a local path) |

### 13.3 Hosting the parser sandbox

The engine runs each parser in a child process with no network, no credentials, a seccomp profile, `rlimit` caps and hard limits (ING §7.3 Parser sandbox, SEC-18). The workers' pods give those children the floor they need:

| Control | Ingest pod | Erase pod |
|---|---|---|
| `runAsNonRoot`, uid 10001, `allowPrivilegeEscalation: false` | yes | yes |
| `capabilities: drop: [ALL]` | yes | yes |
| `readOnlyRootFilesystem: true` | yes | yes |
| Scratch volume | `emptyDir` with `medium: Memory` and a `sizeLimit` (the parse tmpfs, ING `parse.max_decompressed_bytes`) | small `emptyDir` |
| `seccompProfile: RuntimeDefault` for the pod; the engine's stricter per-child profile on top | yes | yes |
| Service-account token | projected for IRSA only; the engine starts children with an empty environment and a filesystem restriction (Landlock) to the scratch volume, so a child cannot read the token file (IOQ-7) | projected for IRSA |
| No swap; memory limit = request | required (ING OQ-9: "nodes without swap" is not verified) | yes |
| Network | NetworkPolicy egress per §13.5; children have no network namespace access by the engine's seccomp (`socket` denied) | NetworkPolicy |

Whether a stronger boundary (gVisor or a micro-VM runtime class) is needed is decided by the threat review of the chosen parsers (ING OQ-34). The chart has a `parseRuntimeClassName` value, empty by default, so the change is a value and not a redesign.

### 13.4 Access to Temporal

- **Connection.** Each worker connects with a client certificate and key from mounted files (`TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH`) and trusts the system store; no CA path, no API key (WPL WE-3).
- **Authorizer.** Starts come only from the Ingestion Service's certificate. Workers' certificates poll, run workflow commands (including `RequestCancelExternalWorkflowExecution`, which the server executes on the workflow's behalf) and `describe` (for `await_closed`). Signals are not used. The exact rule is the operator's (IOQ-2, WPL PL-8).

### 13.5 One identity per deployment

*LLD decision, LI-7.* The two deployments run under **separate ServiceAccounts, IRSA roles, database logins and NetworkPolicies**, so the erase worker can never decrypt a document and the ingest worker can never destroy evidence.

| | `llm-ingestion-workers-ingest` | `llm-ingestion-workers-erase` |
|---|---|---|
| ServiceAccount | `llm-ingestion-workers-ingest` | `llm-ingestion-workers-erase` |
| S3 | `GetObject`, `GetObjectVersion` on Tender's source keys (`tenants/*`, read by version); `GetObject`, `PutObject` on `*/ingestion/*` | `ListBucketVersions`, `DeleteObject`, `DeleteObjectVersion` on `*/ingestion/*`; `PutObject` on the ledger bucket (Object Lock) |
| KMS / key service | transit **unwrap** of Tender's data keys, context = envelope tenant (ING §14.3) | none |
| Database | `ing_activity_ingest` | `ing_activity_erase` |
| Egress | Temporal, PgBouncer, Valkey, Qdrant, S3, the key service, the Gateway, R&G, the Domain Profile Service | Temporal, PgBouncer, Valkey, Qdrant, S3, R&G |
| Ingress | `/health`, `/ready`, `/metrics` scraping only | the same |

All values are Platform's to provision (ING OQ-2, OQ-9); the names here are the request. Admission of these ServiceAccounts by R&G's internal routes and the Domain Profile Service follows ING OQ-16.

### 13.6 Supply chain

The image is built from the locked set with the base pinned by digest, scanned (Trivy, `pip-audit`), signed and published with a software bill of materials, with the same required CI checks as the org ruleset (`Validate / Test`, `Build image (cache)`, `Trivy CVE scan`, `Smoke tests`; PAT). The engine wheel brings the parser libraries; the licence check of ING §7.3 (no AGPL or restricted weights until Legal clears them) runs on the workers' lockfile too, because the image is what ships them.

---

## 14. Observability

### 14.1 Metrics

Names are `llm_ingestion_workers_<metric>`, the service's own prefix (PAT: never `llm_workers_*`), through `fastapicommon` with domain `llm` (ING §15.2). The Temporal SDK's own metrics are exposed on a second port (9464), as in `llm-retrieval-generation-workers`.

| Metric | Type | Labels | Feeds |
|---|---|---|---|
| `activity_duration_seconds` | histogram | `activity`, `outcome` | stage duration by stage (ING §15.2) |
| `activity_outcomes_total` | counter | `activity`, `kind` (`ok`, `hold`, `quarantine`, `gone`, `error`), `code` | AL-3 |
| `hold_waits_total` | counter | `code`, `stage` | AL-2 |
| `hold_wait_seconds` | histogram | `code` | AL-2 |
| `admission_waits_total` | counter | none | ID-23 queue-wait SLI |
| `workflow_ends_total` | counter | `workflow`, `end` (`indexed`, `quarantined`, `gone`, `cancelled`, `erased`, `abandoned`, `failed`) | SLI 2 |
| `cancel_ack_seconds` | histogram | `workflow` | AL-6 |
| `cancel_ack_timeouts_total` | counter | `workflow` | AL-6 |
| `gone_total` | counter | `workflow` | principle 8 |
| `parse_pages_total` | counter | `lane`, `outcome` | ING §15.3 lanes |
| `continue_as_new_total` | counter | `workflow` | §5.7 |
| `erase_passes_total` | counter | `scope`, `clean` | AL-8 |
| `slots_in_use` | gauge | `queue` | §16.3 |
| `engine_info` | gauge (1) | `engine_version`, `build_id` | rollout |

### 14.2 Label rules

ING §15.3 applies as is: no tenant, tender, document or version id in any label; labels only from closed lists (`activity`, `kind`, `code`, `stage`, `workflow`, `end`, `queue`, `lane`, `scope`); content is never a label. `make metrics-lint` and ING CI-6 enforce it.

### 14.3 Tracing

An interceptor starts a span per workflow task and per activity, with the `trace_id` and `correlation_id` from the input as the parent (ING §15.4), and propagates them to the engine's outbound calls. A span holds ids and codes only.

### 14.4 Logs

Structured JSON through `fastapicommon`, carrying `trace_id`, `tenant_id`, `document_version_id`, `workflow_id`, `activity` and the outcome code. Never content (ING SEC-1).

### 14.5 Alerts

The workers' metrics feed ING's alerts AL-1, AL-2, AL-3, AL-6 and AL-8 (ING §15.5). The workers add five of their own (*design defaults*, set at the first integration run).

| # | Alert | Fires when | Severity | Runbook |
|---|---|---|---|---|
| IWAL-1 | Workflow task failures | any non-determinism error, or workflow-task failures above 1 % over 10 minutes | Page | RB-W1 |
| IWAL-2 | Queue not served | schedule-to-start p95 on a control queue above 30 s, or on a work queue above its bound, for 10 minutes | Ticket; Page past 30 minutes | RB-W3 |
| IWAL-3 | Certificate expiring | a Temporal client certificate expires in under 7 days | Ticket; Page under 24 hours | RB-W4 |
| IWAL-4 | Worker not polling | a deployment has no poller on a queue for 5 minutes | Page | RB-W3 |
| IWAL-5 | Parse memory | ingest pods OOM-killed more than 3 times in an hour | Ticket | RB-W6 |

### 14.6 Service-level objectives

The workers carry ING's SLIs (ING §15.1: 1a born-digital time, 1b scanned time reported only, 2 availability, 3 stuck) and add one of their own: **control-queue schedule-to-start p95 under 5 s** (*proposed*), because a quarantine or a hold write that waits defeats the control queue's purpose. Every SLO is not yet validated (ING §15.1).

### 14.7 Runbooks and operator tooling

Runbooks: ING RB-1 to RB-9 apply. The workers add, copying the Worker Pool's set (`llm-retrieval-generation-workers` `docs/runbooks/`): RB-W1 non-determinism after a deploy, RB-W2 worker rollout and rollback, RB-W3 stuck queue, RB-W4 expiring certificate, RB-W5 lost workflow (restart through J2), RB-W6 parse memory.

Operator commands (`operator/`, audited, each writes an audit record with ids only, ING SEC-17):

| Command | Does |
|---|---|
| `held --reason <code>` | Lists held workflows by the `HoldReason` search attribute |
| `cancel <workflow id>` | Cancels one ingest, re-index or promotion workflow; never an erase without a second confirmation |
| `restart <document_version_id>` | Asks the Ingestion Service's J2 to start the version's workflow from its row |
| `patch-audit` | The visibility query of IWV-4 |

There is no administrative route (ING SEC-17).

---

## 15. Configuration

Settings are read once at start by `pydantic-settings`, validated, and the process fails fast on a bad value. **Workflow numbers are code constants in `tuning.py`, not settings** (IWT-3, WPL ADR-0004); they are listed in the second table so the two can be compared with ING §16.

**Settings**

| Setting | Default | Meaning |
|---|---|---|
| `WORKER_ROLE` | required | `ingest` or `erase`. Selects the work and control queues, the activity set and the slots (§5.3, §11.2) |
| `TEMPORAL_ADDRESS` | required | Cluster frontend |
| `TEMPORAL_NAMESPACE` | **required, no default** outside local, dev and test | `llm-ingestion-<env>` (IOQ-1) |
| `TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH` | required outside local, dev and test | mTLS (§13.4) |
| `BUILD_ID` | the image tag | Worker Deployment build id; carries the engine tag (IWV-5) |
| `MAX_CONCURRENT_ACTIVITIES` | 1 (ingest), 20 (erase) | Work queue slots (§11.2) |
| `MAX_CONCURRENT_CONTROL_ACTIVITIES` | 8 | Control queue slots |
| `MAX_CONCURRENT_WORKFLOW_TASKS` | 16 | Per pod |
| `WORKER_SHUTDOWN_GRACE_SECONDS` | 300 | §12.4 |
| `PAYLOAD_CODEC_KEY_ID`, `PAYLOAD_CODEC_KEY_PATH` | required outside local, dev and test | §13.2 |
| `DATABASE_URL` | secret | `llm_corpus` through PgBouncer as `ing_activity_ingest` or `ing_activity_erase` (§9.1) |
| `PG_BOUNCER_MODE` | `true` | Exactly `true` (ING RLS-3) |
| `QDRANT_URL`, `S3_BUCKET`, `LEDGER_BUCKET`, `VALKEY_URL` | per environment | Addresses and secret references, never secrets (ING SEC-14) |
| `RG_BASE_URL`, `GATEWAY_BASE_URL`, `DOMAIN_PROFILE_BASE_URL`, key service address | per environment | The engine's settings, with ING's names (ING §16) |
| The engine's own settings | ING §16 | Batch sizes, parse caps, call timeouts: read by `ingestion.engine.bootstrap` from the same environment |
| `ENABLE_METRICS`, `OBSERVABILITY_DOMAIN` | `true`, `llm` | §14.1 |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | per environment | §14.3 |

**Workflow constants (`tuning.py`)**

| Constant | Value | Must equal |
|---|---|---|
| `WORKFLOW_ACTIVE_BOUND_SECONDS` | 14,400 | ING `workflow.bound_s` |
| `HOLD_LIVENESS_BOUND_SECONDS` | 86,400 | ING `hold.liveness_bound_s` |
| `HOLD_BACKOFF_BASE_SECONDS`, `HOLD_BACKOFF_CAP_SECONDS` | 30, 3,600 | ING `hold.backoff_cap_s` (the cap) |
| `CANCEL_ACK_TIMEOUT_SECONDS` | 60 | ING `cancel.ack_timeout_s` |
| `PARSE_START_TO_CLOSE_SECONDS` | 7,200 (*to be measured*) | below `WORKFLOW_ACTIVE_BOUND_SECONDS` |
| `PROMOTION_POLL_SECONDS`, `PROMOTION_SOURCE_DELETE_WAIT_SECONDS` | 300, 604,800 | none |
| Activity timeouts and retry policies | §5.6 | ING `activity.*` |

**Validation rules.** `PARSE_START_TO_CLOSE_SECONDS` must exceed twice the parse heartbeat timeout; `WORKER_SHUTDOWN_GRACE_SECONDS` must exceed the longest non-parse heartbeat timeout; `MAX_CONCURRENT_ACTIVITIES` must be 1 for `WORKER_ROLE=ingest` (ING WK-5); the TLS files, the codec key and the namespace are required outside local, dev and test. A contract test fails if a "must equal" pair differs from ING's defaults (IWH-9). Changing a constant is a code change that passes the replay gate.

---

## 16. Deployment and Scaling

### 16.1 Shape

One image, one Helm chart (`deploy/helm/llm-ingestion-workers`), **one Deployment per work queue** (PAT, WPL §17.1), in Kubernetes namespace **`llm-ingestion-workers`** with its own resource quota and RBAC (D-1; the Ingestion Service runs in `llm-rag`).

```yaml
# values.yaml (sketch; every number a design default)
image: { repository: ghcr.io/bcbp-solutions-fzc-llc/llm-ingestion-workers, tag: "" }
namespace: llm-ingestion-workers
temporal: { address: "", namespace: "", tlsSecretName: llm-ingestion-workers-temporal-tls }
codecKey: { secretName: llm-ingestion-workers-codec-key, keyId: "" }
roles:
  - name: ingest
    queue: llm-ingestion
    serviceAccount: { name: llm-ingestion-workers-ingest, irsaRoleArn: "" }
    secretName: llm-ingestion-workers-ingest-secrets
    minReplicas: 2
    maxReplicas: 10
    maxConcurrentActivities: 1
    queuedActivitiesPerPod: 1
    resources: { requests: { cpu: "2", memory: 8Gi }, limits: { memory: 8Gi } }   # to be measured (ING WK-5)
    scratch: { medium: Memory, sizeLimit: 4Gi }                                    # parse tmpfs; to be measured
    parseRuntimeClassName: ""                                                      # ING OQ-34
  - name: erase
    queue: llm-ingestion-erase
    serviceAccount: { name: llm-ingestion-workers-erase, irsaRoleArn: "" }
    secretName: llm-ingestion-workers-erase-secrets
    minReplicas: 1
    maxReplicas: 2
    maxConcurrentActivities: 20
    queuedActivitiesPerPod: 20
    resources: { requests: { cpu: "500m", memory: 1Gi }, limits: { memory: 1Gi } }
worker: { maxConcurrentControlActivities: 8, maxConcurrentWorkflowTasks: 16, shutdownGraceSeconds: 300, terminationMarginSeconds: 60 }
autoscaling: { enabled: false, kedaTemporalScaler: "" }
networkPolicy: { ingressFrom: [], egressTo: {} }   # per role, §13.5
```

### 16.2 Probes

| Probe | Meaning |
|---|---|
| Liveness (`/live`) | The event loop answers |
| Readiness (`/ready`) | Both workers (work and control) are polling **and stay so**, the client certificate is not expired, and the engine bootstrap's pools answer. A live check, not a flag set once at start (WPL §17.1) |

### 16.3 Scaling

The signal is **Temporal task-queue backlog** (HLD §5.4), through the platform's KEDA Temporal scaler, as in `llm-retrieval-generation-workers`. The ingest deployment adds one pod per queued activity on `llm-ingestion` (one slot per pod), between 2 and 10 (HLD §17.1). The erase deployment adds a pod per 20 queued activities, between 1 and 2. Control queues do not drive scaling; they ride on the work pods. The ingest maximum (10) is a capacity decision: it is the HLD's ten concurrent workflows.

### 16.4 Placement

Pods spread across zones with a topology spread constraint; a disruption budget keeps at least one pod per deployment during a drain (ING §17.8 Single-AZ). Ingest pods prefer nodes with no swap (§13.3) and, if the OCR path ever runs in-pod, never land on GPU nodes: OCR is behind the Gateway (ING D-3).

### 16.5 Rollout

A rolling update by **Worker Deployment** (§5.5). A new build becomes current; all four workflows auto-upgrade at their next task (LI-3); activities run on whichever build polls them. A parse in progress on an old pod stops at a page boundary on `SIGTERM` and resumes on a new pod (§12.4). A change that fails replay never reaches a deploy (IWV-3).

### 16.6 Rollback

If IWAL-1 fires after a deploy, set the previous build as current. State lives in Postgres and in Temporal history, so a rollback loses no document. A workflow that auto-upgraded onto the bad build returns to the previous one at its next task (WPL §17.5).

### 16.7 Disaster recovery

The workers hold no state. A Temporal loss is repaired from Postgres by J2 and from the S3 ledger by J8 (ING §17.8, §8.6). During a database restore the Ingestion Service turns on `DR_MODE` (ING ID-24); the workers keep polling, and J2 and erase starts are off at the starter, so no new duplicating work arrives.

### 16.8 Delivery pipeline

GitHub Actions, mirroring `llm-retrieval-generation-workers` (PAT): on every pull request, the lock check, format, lint, strict type check, the architecture tests, the contract test against the pinned engine, the replay suite, unit and workflow tests with the coverage gate, the metrics lint, the chart check (`helm lint`, `kubeconform`), the image build, Trivy and `pip-audit`. On merge to `main`, a signed image. Releases are `v*` tags with a changelog check. The engine-bump job opens pull requests (§4.6). Required checks match the org ruleset.

---
## 17. Testing Strategy

Tests exist for what exists. Nothing here is written, run or passing: no code has been built. The method is the Worker Pool's (WPL §18), which has been built and run in `llm-retrieval-generation-workers`.

### 17.1 Layers

| Layer | What it proves | Runs |
|---|---|---|
| Unit | Outcome mapping (`_guard`), queue selection, jitter bounds, the `ActiveClock`, input and result types | Every change |
| Workflow tests, time-skipping | Every branch of §6: holds, exempt holds, the liveness bound, the workflow bound, admission waits, cancellation in and out, the tenant soak, the quiescence loop, promotion's report loop. A 30-day hold runs in milliseconds | Every change |
| Replay | Recorded histories of every shipped workflow version still replay (IWV-3, §17.2) | Every change |
| Architecture | IWD-1 to IWD-8 and IWB-1, by AST, as `llm-retrieval-generation-workers`' `test_architecture.py` | Every change |
| Contract | The engine's public API against `engine_api_v1.json` (IWB-4); the workflow inputs against what the Ingestion Service starts with; the "must equal" constants (IWH-9); the activity registration lists (IWQ-2) | Every change, in both repositories |
| Integration | The worker bootstrap, the payload codec end to end, the metrics lint, Worker Deployment versioning against a Temporal dev server | Every change |
| Real engine | `make real-engine-test`: the wrappers against the engine at the pinned tag on real Postgres 19, Qdrant, Valkey and an S3 stand-in (floci), with Gateway and R&G stubs: a fixture document through `IngestVersionWorkflow` to `indexed`, then through `EraseScopeWorkflow` to zero | Every change once slice 4 lands |
| End to end | The real Ingestion Service and real workers against R&G's real-peer stack where it applies (ING §18.7) | Each slice, and before a release |
| Failure injection | §17.6 | From slice 5 |
| Load | Admission fairness, scaling on backlog, erase throughput | Slice 8, and before a release |

### 17.2 Replay

The suite keeps a recorded history for each workflow type at each shipped version, recorded in CI (IWS-10), at least:

| Scenario | Workflow |
|---|---|
| A born-digital document to `indexed` | `IngestVersionWorkflow` |
| A version held on `collection_frozen` for 30 days, across a continue-as-new, then released | `IngestVersionWorkflow` |
| An intake quarantine, and a parse timeout quarantined by the workflow | `IngestVersionWorkflow` |
| A supersession: `cancel_ids` cancelled, awaited, superseded | `IngestVersionWorkflow` |
| An admission wait | `IngestVersionWorkflow` |
| A retry from quarantine | `ReindexVersionWorkflow` |
| A document erase during a parse | `EraseScopeWorkflow` |
| A tender erase with a promotion running | `EraseScopeWorkflow` |
| A tenant erase: soak, then two passes; and a soak that is abandoned | `EraseScopeWorkflow` |
| A promotion: incomplete, then active, then source delete; and one that never gets C-I10 | `PromotionCopyWorkflow` |

Re-recording is allowed until the first deploy and never to make a replay pass after it (PAT). A nightly replay of sampled live histories, decoded with a read-only codec key, follows when a namespace exists (WPL §18.2, planned there too).

### 17.3 Time-skipping scenarios

A hold that recovers; a hold past the liveness bound (quarantined `hold_timeout`); an exempt hold that runs for 60 days and only alerts; a workflow past its active bound; admission waits that do not count as active time; three parse timeouts (quarantined `parse_timeout`); a cancel that is acknowledged, one that times out and is sent again, and one sent to a workflow that does not exist; a tenant erase whose soak ends with the registry reverted; a promotion past its report deadline.

### 17.4 Architecture and contract tests

Fail the build if `workflows/` imports anything outside the standard library, `temporalio` and the plain types; if `activities/` imports engine internals or any database, S3, Qdrant or raw HTTP client; if anything imports `logging`, `prometheus_client` or `opentelemetry` directly; if `temporalio.activity` appears outside `activities/`; if an erase activity is registered on an ingest queue or the reverse (IWQ-2); if a `tuning.py` constant differs from ING's default of the same meaning (IWH-9); if the engine's API shape moved without a version change (IWB-4).

### 17.5 Integration and the engine pin

Integration tests install the engine at the exact pinned tag and apply that tag's migrations (ING §4.7), so the workers are tested against the schema they will meet. A test fails if the pin and the migrations disagree (WPL §18.5).

### 17.6 Failure injection

| Injection | Expected |
|---|---|
| Kill an ingest pod mid-parse | The attempt resumes on another pod from the OCR cache; one IR; no duplicate rows or points |
| Kill a pod mid-workflow-task | Replay; no lost state |
| `SIGTERM` during a parse (rollout) | The parse stops at a page boundary within the grace; the attempt resumes elsewhere (§12.4) |
| Postgres down for 10 minutes | Every workflow holds; none is quarantined; all resume (ING ADV-9) |
| Temporal down for 10 minutes | Activities finish and report on recovery; no handover lost (ING ADV-9) |
| Gateway `429` during `embed_store` | Hold; resumes; no quarantine (ING EM-6) |
| R&G `409 COLLECTION_FROZEN` for 48 hours | Exempt hold; an alert; no quarantine |
| A purge during a parse | Cancel acknowledged within one heartbeat; erase fences; a late attempt aborts at the fence (ING ADV-4) |
| A worker dead while holding an activity that is cancelled | The heartbeat timeout closes it; `await_closed` returns within 90 s |
| Every ingest work slot busy with scans | `quarantine_version`, `record_hold` and `version_state` still run within seconds on the control queue (§5.3) |
| A parse child exceeds its memory cap | Quarantine `limit_exceeded`; the pod survives |
| The codec key missing | The worker refuses to start |

### 17.7 Security tests

The canary scan (IWS-9) over every recorded history, heartbeat detail, failure, log line and span, with the canary in document bytes, parsed text and a raised error. An activity run with no tenant bound returns nothing (ING ISO-2). Two tenants side by side never see each other's rows or points (ING ISO-1, ISO-9, through the real-engine suite). In staging, an IAM policy simulation proves the erase role cannot unwrap a key or read a source object and the ingest role cannot delete an object version or write the ledger (LI-7). A start from a worker's certificate is refused by the namespace (needs IOQ-2). A parse child cannot open a socket or read the service-account token (needs IOQ-7).

### 17.8 Coverage

The gate is 95 %, as in `llm-retrieval-generation-workers` and R&G. A test that touches a line without asserting behaviour does not count.

### 17.9 Tests by slice

| Slice (§24) | Tests that gate it |
|---|---|
| 0 | Architecture tests; codec unit and end to end; the worker refuses to start without TLS, codec key or namespace outside dev |
| 1 | Workflow tests of the skeleton against the fake engine; `gone` and `not_mine` ends; first replay histories |
| 2 | Heartbeat and stop token; timeout quarantine; the canary scan; the real engine through `parse` |
| 3 | Chunk and enrich steps against the real engine on the fixture set (ING §18.10) |
| 4 | `embed_store` through the real engine; a document to `indexed` through Temporal; ISO through the real engine |
| 5 | Every hold rule (IWH-1 to IWH-9); admission; supersession with cancel and await; re-index; failure injection |
| 6 | Every erase scope; the soak; the quiescence loop; cancel and await under load; the per-deployment identity simulation |
| 7 | Parse timeouts set from the benchmark; scanned fixtures; shutdown during OCR |
| 8 | Promotion; load; `patch-audit`; the nightly replay once a namespace exists |

---

## 18. Open Questions and Sign-off Register

Each row has a position taken here, an owner and a status. No open question blocks the build of a part that does not depend on it; those that do are marked *blocks*. Items owned by ING are cited, not repeated.

| # | Item | Position taken here | Owner | Status |
|---|---|---|---|---|
| **IOQ-1** | Temporal namespace names per environment | `llm-ingestion-<env>`, required with no default outside local, dev and test | Workflow Engine team, Platform | Open, *blocks* deployment |
| **IOQ-2** | Certificates and the namespace authorizer: one certificate for the Ingestion Service (starts) and one per worker deployment (poll, workflow commands, `describe`) | As stated (§13.4) | Workflow Engine team, Platform | Open |
| **IOQ-3** | Search attributes `IngestKind` and `HoldReason`; history retention | Register both; 14 days after close | Workflow Engine team | Open |
| **IOQ-4** | Database logins `ing_activity_ingest` and `ing_activity_erase`, and a later grant split | One login per deployment, both in `ing_activity` (LI-6) | Platform | Proposed |
| **IOQ-5** | Custody of the payload codec key and the codec server | A mounted file per WPL ADR-0002 until Platform decides; a codec server behind single sign-on | Platform | Open |
| **IOQ-6** | Promotion on its own queue | On `llm-ingestion` now; its own queue only if promotions run often (§11.2) | Lead | Open |
| **IOQ-7** | A parse child reading the projected service-account token | The engine starts children with an empty environment and a Landlock rule limiting them to the scratch volume; tested in slice 2. ING OQ-34 decides whether gVisor is needed | Ingestion engine, Security | Open, *blocks* slice 2 sign-off |
| **IOQ-8** | Worker Deployments on the cluster's server version | Use them; fall back to build-id sets with the same gates (WPL PL-6) | Workflow Engine team | Open |
| **IOQ-9** | The KEDA Temporal scaler; nodes without swap for ingest pods | The platform's scaler, as `llm-retrieval-generation-workers`; a node pool label for no-swap nodes | Platform | Open, *blocks* scaling |
| **IOQ-10** | The engine asks EA-1 to EA-10 | Adopted in ING §9.2 (rev 0.10), one row each | Ingestion engine owner | Closed; the engine rows are not built |
| **IOQ-11** | Parse start-to-close and heartbeat values | 7,200 s and 60 s as *design defaults*; set from the OCR benchmark | Ingestion, Platform (ING OQ-5, L19) | Open |
| **IOQ-12** | The written record of the repository decision | Own repository `llm-ingestion-workers` (D-1) | TL | Closed: HLD v0.36 (PR #8) and the repository's creation |
| **IOQ-13** | On-call for worker pages (IWAL-1 to IWAL-5) | The Ingestion team, with ING's rota | Lead | Open (ING OQ-32) |

### Sign-off register

| Role | Name | Reads | Decision | Date |
|---|---|---|---|---|
| Owner | Amaan | end to end | Submitted | not yet |
| Reviewer | to be named (ING D-0) | end to end | | |
| Approver | to be named (ING D-0) | §20 decisions | | |
| TL | Vijay | D-1, IOQ-12 | | |
| Peer: Worker Pool | Worker Pool owner | §3, §5, §13.2, §16 against PAT | | |
| Peer: Ingestion engine | Ingestion engine owner | §4 (EA-1 to EA-10) | | |
| Peer: Workflow Engine | Workflow Engine team | §5.1, §5.5, §13.4 | | |
| Peer: Platform | to be named | §9.1, §13.3, §13.5, §15, §16 | | |
| Security | to be named | §13 | | |

---

## 19. Appendix — Error Taxonomy

### 19.1 Activity outcomes

| `kind` | Meaning | Workflow does |
|---|---|---|
| `ok` | The step finished | Next step |
| `hold` | A dependency is busy or down; `code` is the hold reason (§8.2) | Hold loop (§8.1) |
| `quarantine` | The engine quarantined the version; `code` is the ING §22.2 reason | End |
| `gone` | The version, tender or tenant is purged, superseded or under erase | End quietly |
| `wait` | Admission refused for now; carries seconds | Sleep, ask again |

### 19.2 `ApplicationError` types raised by wrappers

| Type | Retryable | Raised when |
|---|---|---|
| `Transient` | yes, within the activity's attempts | The engine surfaced a retryable error inside one call |
| `Unclassified` | yes, within the attempts | An exception the guard does not know; alerts |
| `Interrupted` | yes | The engine stopped at a page or batch boundary on shutdown (EA-9) |
| `CodecKeyMissing` | n/a (start-up) | The worker cannot load its codec key |

Every message is fixed text; no `details`; no chaining (IWS-6).

### 19.3 Quarantine reasons the workflow itself asks for

| Situation | Reason / cause | Source |
|---|---|---|
| `parse` timed out on every attempt | `parse_timeout` / `stage_timeout` | IWH-5, ING §22.2 |
| Another step timed out on every attempt | `stage_failure` / `stage_timeout` | IWH-5 |
| Active time past `WORKFLOW_ACTIVE_BOUND_SECONDS` | `parse_timeout` / `workflow_timeout` | IWH-6 |
| Non-exempt hold past the liveness bound during `embed_store` | `embed_failure` or `store_failure` / `retry_exhausted` | IWH-3 |
| Non-exempt hold past the liveness bound elsewhere | `stage_failure` / `hold_timeout` | IWH-3 |

---

## 20. Appendix — Decision Register

Every decision has a source and an approver. *Proposed* means the approver has not decided. Nothing here is signed.

| # | Decision | Reason and source | Approver | Status |
|---|---|---|---|---|
| LI-1 | Workflow type names `IngestVersionWorkflow`, `ReindexVersionWorkflow`, `EraseScopeWorkflow`, `PromotionCopyWorkflow`; ids from ING ST-4; re-index under the version's ingest id family | One workflow per version across a retry (ING ST-4); names fixed for replay (IWV-2) | Lead | Proposed |
| LI-2 | Two work queues, `llm-ingestion` and `llm-ingestion-erase`, each with a control queue | ING ID-31, WK-9; WPL LW-16 for the control queue (D-3) | Lead, Platform | Proposed |
| LI-3 | All four workflows auto-upgrade with patch markers and a replay gate | Exempt holds and the tenant soak can wait for days (D-5; WPL LW-12) | Lead, Workflow Engine team | Proposed |
| LI-4 | Continue-as-new only when suggested, only inside a hold wait, carrying a `Continuation` | Bounded history (WPL LW-13) | Lead | Proposed |
| LI-5 | Admission is the engine's (`admit_version`, round-robin in the database), not a `TenantSlots` workflow | PAT: copy the idea, not the mechanism; ING ID-23, OQ-36 | Lead | Proposed |
| LI-6 | One database login per deployment, both in `ing_activity` | Rotation, audit and a later grant split (IOQ-4) | Platform | Proposed |
| LI-7 | Separate ServiceAccount, IRSA role, login and NetworkPolicy per deployment; the erase worker cannot unwrap keys or read sources; the ingest worker cannot delete object versions or write the ledger | Least privilege; ING SEC-10, §8.6 | Platform, Security | Proposed |
| LI-8 | Hold, quarantine, gone and wait are normal activity results, not failures | No failure text in history; no retry confusion (WPL §4.4) | Lead | Proposed |
| LI-9 | The workflow quarantines at the liveness and active bounds itself; ING J1 is the backstop | A clean end with the right reason, without a cancel from a sweep (IWH-3, IWH-6) | Lead | Proposed |
| LI-10 | Cancellation is a workflow command plus the workers' `await_closed` activity; nothing proceeds before every id is closed | The engine has no Temporal (D-2); ING ST-4 | Lead | Proposed |
| LI-11 | `EraseScopeWorkflow` ids allow a duplicate after close | A ledger replay after a restore re-runs the same id (ING §8.6, J8) | Lead | Proposed |
| LI-12 | `PromotionCopyWorkflow` learns of C-I10 by reading the job row on a timer, not by a signal | The row is the truth; no signals in this service (§5.2) | Lead, R&G | Proposed |
| LI-13 | The shutdown grace (300 s) is shorter than the parse start-to-close; a parse resumes from its cache on another pod | ING §17.3; rollouts do not wait hours | Lead | Proposed |
| LI-14 | One image and one chart for both deployments; `WORKER_ROLE` selects queues, slots and activities | PAT; one build to pin and scan | Lead | Proposed |

---

## 21. Appendix — Invariant Index

### 21.1 Cross-cutting invariants

| # | Invariant |
|---|---|
| IW-1 | No content in workflow input, activity results, heartbeat details, search attributes, failures, logs, spans or metric labels (IWS-5, IWS-6, ING INT-8) |
| IW-2 | Every read and write is an engine call; this repository has no data access of its own (IWD-3) |
| IW-3 | Erasure never runs on, or waits for, the ingest queues (IWQ-2, ING WK-9) |
| IW-4 | Nothing is fenced, erased or superseded before every workflow to be cancelled is closed (IWC-6, ING ST-4) |
| IW-5 | A busy dependency never quarantines a document before the liveness bound; exempt holds never do (IWH-2 to IWH-4, ING INT-9) |
| IW-6 | Every wake re-reads the row; a gone version ends quietly (IWH-8, §8.6) |
| IW-7 | Every workflow change replays every recorded history (IWV-1, IWV-3) |
| IW-8 | A cancelled workflow writes nothing on the way out (IWC-2) |

### 21.2 Families

| Family | Range | Concern |
|---|---|---|
| IWD | IWD-1 to IWD-8 | Layers (§3.3) |
| IWB | IWB-1 to IWB-8 | Engine boundary (§4.5) |
| IWQ | IWQ-1 to IWQ-6 | Queues (§5.3) |
| IWT | IWT-1 to IWT-5 | Determinism (§5.4) |
| IWV | IWV-1 to IWV-6 | Versioning (§5.5) |
| IWA | IWA-1 to IWA-9 | Activities (§5.6, §7.1) |
| IWH | IWH-1 to IWH-9 | Holds and waits (§8.1) |
| IWC | IWC-1 to IWC-9 | Cancellation (§8.4, §8.5) |
| IWS | IWS-1 to IWS-10 | Security (§13) |
| IWAL | IWAL-1 to IWAL-5 | Alerts (§14.5) |
| EA | EA-1 to EA-10 | Asks of the engine (§4.7) |
| D, LI, IOQ | D-1 to D-6, LI-1 to LI-14, IOQ-1 to IOQ-13 | Deviations, decisions, open questions |

---

## 22. Appendix — Traceability Matrix

### 22.1 ING to this document

| ING item | What it requires | Here | Test |
|---|---|---|---|
| §9.1 workflows and activities | Four workflows, the activity order | §6 | Workflow tests; replay |
| §9.2 engine API | Thin wrappers, ids only, `Hold` / `Quarantine` / `Cancelled` | §4 | Contract test; `_guard` unit tests |
| ST-4 | One workflow per version; ids; cancel and wait before purge or supersede | §5.2, §8.5 | Time-skipping cancel tests |
| ST-2, INT-9, EM-6 | Hold, never quarantine a busy dependency; exempt holds | §8.1, §8.2 | §17.3 |
| §7.7 | Store steps 1 to 11 in one activity | §6.1 `embed_store` | Real engine |
| §8.2 to §8.4 | Erase order, two verifies, soak, quiescence loop | §6.3 | Replay; ADV-4, ADV-8 |
| §10.3 | Promotion copy, catch-up, report, source delete | §6.4 | Replay |
| WK-1 | No activity process in the service image | §1.1, §3.4 | Chart check |
| WK-2 | `Hold` is non-retryable; the workflow waits | §4.4, §8.1 | Unit, workflow |
| WK-3, WK-4 | Heartbeats from a side thread; cancellation at the next beat | IWA-3, IWA-4, §7.3 | Failure injection |
| WK-5, WK-6 | One parse per pod; scaling ranges | §11.2, §16.3 | Config validation |
| WK-8, CI-8 | Workflow versioning and a replay suite | §5.5, §17.2 | Replay |
| WK-9, ID-31 | Erasure on its own worker and queue | §5.3 | IWQ-2 test |
| INT-8, SEC-1 | No content anywhere | §13.2 | Canary scan |
| SEC-18, OQ-34 | Parser sandbox | §13.3 | Security tests |
| ID-23, OQ-36 | Admission and fairness | §8.3 | Load test |
| ID-26 | Tenant purge soak | §6.3 | Time-skipping |
| J1, J2, J8 | Backstops, restart from the row, ledger replay | §8.1, §12.2 | Integration with the service |
| OQ-3, OQ-38 | Own repository; CI/CD and patterns | §3.2, §16.8, D-1 | n/a |

### 22.2 Responsibilities to tests

| R-id | Requirement | Section | Test |
|---|---|---|---|
| R-1 | Ingest a version in ING's order | §6.1 | Real engine to `indexed`; replay |
| R-2 | Retry a quarantined version | §6.2 | Replay; workflow test |
| R-3 | Erase three scopes | §6.3 | Real engine to zero; replay; failure injection |
| R-4 | Promotion | §6.4 | Replay; rehearsal against R&G (slice 8) |
| R-5 | Hold, wait, retry | §8 | §17.3 |
| R-6 | Cancel and await | §8.5 | §17.3, §17.6 |
| R-7 | No content in history | §13.2 | Canary scan |
| R-8 | Host the sandbox | §13.3 | §17.7 |
| R-9 | Safe versioning | §5.5 | Replay; `patch-audit` |
| R-10 | Health, metrics, scaling | §14, §16 | Probes; metrics lint; load |

---

## 23. Revision History

| Rev | Date | Change |
|---|---|---|
| 0.1 | 2026-12-10 | First draft. Written from Ingestion LLD rev 0.6 (§9, ID-27, WK-1 to WK-9) in the layout of Worker Pool LLD rev 0.19 and the Worker Pool's list of patterns to copy and not to copy. Raises deviations D-1 to D-6 and engine asks EA-1 to EA-10. No code exists. Nothing is signed |
| 0.2 | 2026-12-10 | The repository is created: `git@github.com:BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers.git`. Updated the header, §3.2 and §24 (slice 0 gating, critical path). No design change |
| 0.3 | 2026-12-10 | **Synced with Ingestion LLD rev 0.10, HLD v0.36 and R&G LLD rev 2.190.** Parent design cited at rev 0.10 and every ING id re-checked (the two-workers decision is ING ID-31, WK-9; promotion is out of launch, ING D-7; the engine asks are adopted in ING §9.2). HLD cites moved to v0.36 lines; deviation D-1 and the repository decision are closed by HLD v0.36 (PR #8). The Worker Pool repository is cited by its new name `llm-retrieval-generation-workers` (the TL's rename is done on GitHub, 10 December 2026; the old URL redirects). The Worker Pool's own rename PR (#10), the re-pin PR (#9), R&G LLD rev 2.192 (PR #43) and HLD v0.37 (llm-hld-docs PR #9) are not merged, so this document still cites HLD v0.36 and R&G rev 2.190; re-cite when they merge |
| 0.4 | 2026-12-10 | **Follows Ingestion LLD rev 0.12 (owner decisions).** The ingest role deletes Qdrant points only by point id inside its own unfinished version and has no S3 delete (ING WK-10, ID-32); the erase workflow runs no fence for tender and tenant scope, reads the tenant placement before the soak, waits for open erases and never cancels them (`list_open_work` returns `cancel_ids` and `wait_ids`; ING ID-33); workflow-id reuse is per workflow (ING ID-34); control-queue retries and the AL-6 rule (ING ID-35); the hold `source_throttled` and the closed hold list (ING ID-36). Cites HLD v0.36 and R&G LLD rev 2.190 until HLD v0.37 and R&G rev 2.192 merge |

---

## 24. Appendix — Build Slices and Critical Path

Estimates are not given: no person has estimated this work. The order follows ING §27, because each workers slice wraps the engine functions that ING's slice builds. Each slice ends with something a reviewer can run.

### 24.1 Slices

| Slice | Content | Gating | Demonstrable at the end |
|---|---|---|---|
| 0 Skeleton | Into the created repository: `uv` workspace, `make ci` gates, architecture tests, the codec and failure converter, the fake engine, `worker.py` for both roles, the chart with both Deployments, the org's required checks | Repository created (2026-12-10); IOQ-12 | CI green; a worker of each role starts against a dev server and refuses to start without its codec key outside dev |
| 1 Workflow skeleton | `IngestVersionWorkflow` against the fake engine; `version_state` and `gone`; first replay histories | EA-3, EA-6 | Time-skipping tests of every branch with a fake; replay in CI |
| 2 Through parse | The engine pin; `admit_version` (pass-through), `resolve_collection`, `intake_checks`, `parse` with heartbeat and stop; timeout quarantine | ING slice 2; EA-1, EA-2, EA-9; IOQ-7 | A real version reaches `parsing` and parses; a killed pod resumes; the canary scan passes |
| 3 Chunk and enrich | `chunk`, `enrich` | ING slice 3 | Deterministic chunk sets through Temporal |
| 4 First searchable document | `embed_store` (steps 1 to 11) | ING slice 4; ING OQ-33 | A fixture document to `indexed` through Temporal on the real engine |
| 5 Lifecycle | The full hold loop, exempt holds, the bounds, admission (EA-4), supersession (EA-7) with `await_closed`, `ReindexVersionWorkflow` | ING slice 5 | Failure injection rows pass; fairness under a burst |
| 6 Erasure | `EraseScopeWorkflow` for all three scopes, the soak, the quiescence loop (EA-5, EA-8); the erase worker's own identity | ING slice 6; IOQ-4, LI-7 | A purge during a parse ends at zero with two verifies; the identity simulation passes |
| 7 Scanned lane | Parse timeouts and pod memory from the OCR benchmark | ING slice 7, OQ-5; IOQ-11 | Measured parse figures in `tuning.py` and the chart |
| 8 Hardening and promotion | `PromotionCopyWorkflow` (out of launch, ING D-7; built later), load test, `patch-audit`, runbooks RB-W1 to RB-W6, the nightly replay | ING slice 8, D-7 | A promotion rehearsal against R&G; a rollout and a rollback in staging |

### 24.2 Critical path of answers from outside the team

| Answer | Blocks | Owner |
|---|---|---|
| The engine asks EA-1 to EA-10 (IOQ-10) | Slices 1 to 6 against the real engine | Ingestion engine owner |
| Kubernetes namespace, IRSA roles, logins, CI secrets and branch rules in the created repository (ING OQ-2, IOQ-4) | Slice 0 in CI; slice 6 identity | Platform |
| Temporal namespace, certificates, authorizer, Worker Deployments (IOQ-1, IOQ-2, IOQ-8) | Any deployment | Workflow Engine team |
| The OCR benchmark (ING OQ-5) | Slice 7 | Ingestion, Platform |
| The written repository decision (IOQ-12) | Sign-off | TL |
