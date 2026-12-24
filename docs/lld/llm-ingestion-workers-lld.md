# Ingestion Workers — Low-Level Design

## Tender Management SaaS Platform — LLM Subsystem

| Field | Value |
|---|---|
| Document type | Low-Level Design (LLD) |
| Service | `llm-ingestion-workers`: the Temporal workers of the Ingestion Service. Repository `llm-ingestion-workers`, **created** on GitHub at `git@github.com:BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers.git` (2026-12-10); README and docs only, no code |
| Revision | 0.7 (draft), 2026-12-20. Supersedes rev 0.6 (2026-12-18), rev 0.5 (2026-12-16), rev 0.4, rev 0.3, rev 0.2 and rev 0.1 (2026-12-10) |
| Base HLD | `LLM Service High-Level Design` **v0.40** (`main`, read on 16 December 2026): §5.4a Ingestion Workers (line 822), §5.7 shared infrastructure (line 931), §17.1 sizing (line 2512), §18.2 repositories (row at line 2640), the Kubernetes namespaces (line 392, CHANGED v0.38). v0.36 (PR #8) made the Ingestion workers a separate deployment; v0.37 settled the repository names; v0.38 gave each deployable its own namespace |
| Parent design | **Ingestion Service LLD rev 0.13** (`docs/lld/llm-ingestion-lld.md` in `llm-ingestion`, cited as **ING**), read on `main` at commit `cc9108f` (pull request #2, merged on 17 December 2026 as a squash), so every ING cite below is by id or section, never by line. ING owns the data model, the state machine, the pipeline stages, erasure, the engine and every write. This document specifies only how those are run on Temporal |
| Template | **Worker Pool LLD rev 0.24** (`docs/lld/llm-lld-retrieval-generation-workers-service.md` in `llm-retrieval-generation-workers`, `main` commit 22907be; cited as **WPL**). Its layout, rules and tooling are followed. What may be copied and what may not is the Worker Pool's own list, `llm-retrieval-generation-workers` `docs/ingestion-patterns-from-the-worker-pool.md` (cited as **PAT**). Rev 0.20 to 0.24 changed nothing this document copies: they re-pin the engine and rename the repository (0.20, 0.21), fix slot leaks (0.22, 0.23) and answer Ingestion's W8 (0.24, I-2) |
| Peer documents | Retrieval & Generation LLD rev 2.205 (`main`, commit c10f445; cited as R&G LLD); Tender Service LLD rev 0.32 (`docs/lld/tender_service.md` on GitHub, read on 17 December 2026) and Tender's reply of 15 December 2026 (T31 to T33); Platform's encryption LLD and its reply to the AI team (`platform-encryption-lld.md`, `platform-reply-to-ai-team.md`, 15 and 16 December 2026; cited as **PEL**); IAM pull request #84 (merged, `d29eb10`); the Workflow Engine team's answers recorded in WPL §20.2 (WE-1 to WE-9), and the Workflow Execution Service's own LLD (`workflow-execution-service` `docs/lld/execution_service.md`, a peer service's assumptions, not the operator's answer) |
| Language and runtime | Python 3.15 (inside the HLD's "3.12 or newer" baseline, as in ING OQ-14 and WPL D-5), Temporal Python SDK. No LangGraph |
| Deployment stage | Repository created. Worker code and tests are written on the branch `feat/ingestion-workers-build`; nothing is merged and no deployment exists (`docs/build-tracker.md`). The engine they wrap is partly built in `llm-ingestion`: `ENGINE_API_VERSION` 0.3.0 has 16 of the 28 functions of §4.2 and is pinned by the tag `engine-v0.3.0` (§4.6, §4.7); the Ingestion Service's working tree (engine 0.4.0, untagged) has 21 of them, including `parse`, `chunk` and `embed_store`, which the build wraps (§4.2a), but not `intake_checks` or `enrich` |
| Owner | Amaan (Ingestion) |
| Reviewer, Approver | Amaan (named by the owner, 16 December 2026; the same person as the owner, so the TL may ask for an independent reviewer) |
| Status | **Draft.** On 17 December 2026 the owner decided IOQ-15 to IOQ-19 and accepted LI-1 to LI-19 (the TL may override; the tag of IOQ-19 now exists as `engine-v0.3.0`, and Platform still confirms LI-18); Platform's new library added IOQ-22 and IOQ-21 (the latter closed the same day on Platform's own LLD and Tender's code), and Tender's code added IOQ-23 (closed for Ingestion the same day on Platform's reply: Tender and Platform deliver the change); the cites were re-synced to the merged Ingestion Service `main`. Rev 0.5 is still uncommitted, so it was amended, not renumbered. Three of the nine sign-off rows are signed (S4 to S6, 16 December 2026); S5 and S6 were signed before the review fixes of rev 0.5 (IWA-11, IWB-9, IWE-1 to IWE-3, IWS-11, IWS-12) and need a second read of those sections. Rev 0.5 re-syncs the document to ING rev 0.13 and the peers above and gives every open item (§18) a position backed by evidence, an owner and an ask; items that other teams or a measurement own stay open. Every decision marked *proposed* waits for its approver (§20). The repository decision is the TL's and is written down: HLD v0.36 (PR #8, approved and merged by the TL, 10 December 2026) and the creation of this repository (ING D-2, OQ-3 closed; WPL D-4, I-1) |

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
| Retrieval & Generation | Nothing directly. The engine calls R&G from inside an activity: the ingest worker C-I1, C-I2 and C-I4 (C-I8 later, with promotion); the erase worker C-I2 and C-I6 (§9.3) | Nothing | ING §17.2, §21.2 |
| IAM | Nothing directly. The engine's `erase_should_proceed` calls I-17 (`plan-context`) before a tenant purge deletes; the erase worker is the only caller (§6.3) | Nothing | ING ID-38, §17.2; IAM PR #84 |
| Platform | Kubernetes namespace `llm-ingestion-workers`, IRSA roles, secrets, the autoscaler, the codec key, the key service and its decrypt-only policy for the ingest worker (§13.5) | Nothing | ING OQ-2, ID-37; PEL |

### 1.3 What this document decides, and what it defers

**Decides.** The workflow types, names and ids; the task queues and their control queues; the activity wrappers, their timeouts, heartbeats and retry policies; how a `Hold` waits; how cancellation is sent and acknowledged; workflow versioning and replay; the payload codec and failure hygiene; pod security for the parser sandbox; the two deployments' identities, configuration, scaling and tests.

**Defers, with an owner.** The Temporal namespace's environment names and the certificates (Workflow Engine team, Platform); the Kubernetes namespace, IRSA roles and the codec key's custody (Platform); the engine additions of §4.7 (Ingestion engine owner); the parse timeouts, which wait for the OCR benchmark (ING OQ-5); the strength of the parser sandbox (ING OQ-34).

**Deviations.** Each is a place where this document differs from the HLD, ING or WPL. Each goes into the HLD alignment PR (ING OQ-25) or back to ING as an edit.

| # | The HLD, ING or WPL says | This document | Section |
|---|---|---|---|
| D-1 | ~~The HLD puts ingestion and generation workers in one repository, `llm-workers`~~ **Closed.** HLD v0.36 (PR #8) makes the Ingestion workers a separate deployment in their own repository (§5.4a, §18.2 lines 2637 to 2642) | Own repository `llm-ingestion-workers` and own Kubernetes namespace `llm-ingestion-workers` (HLD v0.38 names the namespace, proposed until Platform confirms it; the queue names are still open in HLD §5.4a and are decided here, ING ID-31, ID-37) | §3.2, §16.1 |
| D-2 | ING §9.2 lists `cancel_workflows` as an engine function | The engine has no `temporalio` (ING DEP-6, WPL WD-4) and cannot cancel a workflow. Cancellation is a workflow command here, and the wait for its acknowledgement is a workers-side activity (`await_closed`) | §8.4, §8.5 |
| D-3 | ING §9.1 has one work queue per worker | Each worker also polls a **control queue**, so a state write (quarantine, hold, notify) never waits behind a parse (WPL §3.4, LW-16) | §5.3 |
| D-4 | ING §9.2's engine table has no function to quarantine after a timeout, record a hold, read a version's state, admit a version, close a superseded version after its workflow is cancelled, list the work to cancel, check a tenant soak, or read a promotion job | Requested as engine additions EA-1 to EA-11 (EA-1 to EA-10 adopted in ING §9.2; EA-11 is ING ID-40). EA-1 to EA-4 and EA-6 are built (engine 0.2.0); the rest are not (§4.7) | §4.7 |
| D-5 | The Workflow team's default is *pinned* workflows (WPL WE-5) | All four workflows **auto-upgrade** with patch markers, because a held version or a tenant soak can wait for days (as WPL LW-12 does for its long parent) | §5.5 |
| D-6 | ING §9.1 says `ReindexVersionWorkflow` is its own workflow | It is, but it runs under the version's ingest id (`ingest:{document_version_id}:{attempt}`), so ING ST-4's "one workflow per version" holds across a retry | §5.2 |
| D-7 | HLD §5.4a (line 836) says "one ingestion queue", and HLD §17.1 (line 2512) has one Ingestion workers line, 2 to 10 pods | Two deployments with their own queues, control queues and pod counts: ingest 2 to 10, erase 1 to 2. This is ING deviation 34 (ID-31, WK-9); it goes into the HLD alignment PR (ING OQ-25) | §5.3, §16.3 |
| D-8 | ING §9.2 gives `parse` one `start_to_close` and three attempts | `parse` also has one `schedule_to_close` for all its attempts, below the workflow's active bound (ING ID-39, decided by the owner). The earlier 3 × 7,200 s of this document exceeded the 14,400 s bound | §5.6 |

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
4. **No content in history.** Workflow input, activity results, heartbeat details and failure messages carry ids, counts and codes only (ING INT-8). The payload codec encrypts payloads; workflow ids and search attributes are not payloads and are not encrypted, so they carry the ids and codes of ING ST-4 and nothing else (IWS-11).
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
    T[Tender events] --> S[Ingestion Service<br/>llm-ingestion, namespace llm-ingestion]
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
    ENG --> IAM[IAM I-17<br/>erase worker only]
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
      activities/                thin wrappers over the engine port; ports.py (the EnginePort Protocol); engine_api.py (the one module that imports `ingestion.engine`, IWD-11); build.py (the work and control activity lists per role); _guard.py (error mapping); await_closed; heartbeat.py
      codec/                     payload codec and failure converter (§13.2)
      queues.py                  queue names and the role-to-queue table (§5.3)
      tuning.py                  workflow numbers as code, not settings (WPL ADR-0004)
      types.py, errors.py        the plain types (no text field); error codes and their fixed messages (§4.3, §19)
      config.py                  validated settings; queue and deployment names are derived, never configured
      worker.py                  bootstrap per role: a work worker and a control worker
      versioning/                deployment names, patch markers, replay helpers
      observability/             metrics.py (workflow-side, Temporal's meter), app_metrics.py (activity-side, fastapicommon), setup and the ops server (IWD-12)
      operator/                  audited operator commands (§14.7)
    tests/
      unit/ workflow/ replay/histories/ security/ integration/ contract/engine_api_snapshot.json [scripted/scripted_results.py: the scripted results LI-15 allows, decided 17 December 2026]
    real_engine/                 tests against the real engine and the real stack (§17.1)
  Dockerfile                     one image
  deploy/helm/llm-ingestion-workers/   one chart; one Deployment per work queue (§16)
  docs/
    lld/llm-ingestion-workers-lld.md
    adr/  runbooks/  module-map.md   ADRs for the engine port, the payload codec, workflow numbers as code and the named exceptions; one runbook file per RB-W id; the module map (purpose, assumptions, replay safety and security per module), as the Worker Pool keeps it
  deploy/helm/.../templates/     deployment.yaml, monitoring.yaml (scrape targets and alerts), rbac-network.yaml
  .github/workflows/             ci.yml, release.yml, engine-bump.yml, vuln-scan.yml, changelog-check.yml, validate-quality.yml, validate-test.yml, validate-dependencies.yml; .github/scripts/ as in `llm-ingestion`
  Makefile  VERSIONING.md  CHANGELOG.md  .claude/CLAUDE.md
```

### 3.3 Layer rules

The Worker Pool's rules, copied as is (PAT, WPL §3.3), with the engine's name changed.

| # | Rule |
|---|---|
| IWD-1 | `workflows/` imports only the standard library, `temporalio` and the plain types `llm_ingestion_workers.types`. Nothing that touches a database, S3, HTTP or the clock (WPL WD-1) |
| IWD-2 | `activities/` imports `temporalio.activity`, the engine's **public** API (`ingestion.engine`) and the plain types. Never `ingestion.domain`, `ingestion.application`, `ingestion.infrastructure` or `ingestion.presentation` (WPL WD-2) |
| IWD-3 | No SQL and no database driver in this repository: no `asyncpg`, `psycopg`, `psycopg2`, `sqlalchemy`, `boto3`, `botocore`, `qdrant_client` or raw HTTP client import, and no `pgcommon` import either. Every database connection, setting and operation goes through the engine, which uses `pgcommon` only (the TL's rule of 16 December 2026; ING DEP-4; WPL WD-3). The one exception is the Temporal client used by `await_closed` (§8.5), which is Temporal's own SDK |
| IWD-4 | The engine never imports this repository and has no `temporalio` dependency (WPL WD-4, ING DEP-6) |
| IWD-5 | Logging, metrics and tracing through `fastapicommon` only. Never `import logging`, `structlog`, `prometheus_client` or `opentelemetry`, and never `print` (the TL's rule of 16 December 2026; ING DEP-8; WPL WD-5) |
| IWD-6 | Nothing logs, labels or traces content, and no log field, metric label or span attribute carries a tenant, tender, document or version id (ING SEC-1, INT-8). The one exception is the engine's `key_unwrap` audit line, which Platform requires (§13.5) |
| IWD-7 | `temporalio.activity` and `temporalio.workflow` imports are confined to `activities/` and `workflows/` (WPL WD-7) |
| IWD-8 | `ingestion.engine.bootstrap` is called once per process, in `worker.py`, to build pools and clients (ING §9.2). A process has one entry point there: `run` (the worker) and `version_lookup` (the operator command `restart`, its own process, §14.7). Each calls `build` once, after the metrics identity (IWD-10); nothing else calls it |
| IWD-9 | Events, the outbox and message dedup go through `eventcommon`, in the engine only. This repository imports `eventcommon` nowhere and names no outbox or dedup table (ING DEP-9). The workers publish and consume no events (§10) |
| IWD-10 | One metrics identity per process. `worker.py` initialises the `fastapicommon` metrics once, with this service's identity, **before** it calls `ingestion.engine.bootstrap.build`. The engine's bootstrap starts no metrics of its own (engine 0.3.0, `bootstrap.py`; only the API process of `llm-ingestion` does, in `serve.py`). `fastapicommon` 0.9 raises `MetricsIdentityMismatchError` when a second identity is set in one process; the Worker Pool fixed the same thing in its bootstrap tests (`test_worker_bootstrap.py` and `test_observability_platform.py` in `llm-retrieval-generation-workers`). **A second reason for the order:** since Ingestion Service pull request #3 (merged) `build` also registers the engine's Tier 3 collector (`quarantine_total`) under whatever identity is active when it runs, and registers nothing if metrics are not initialised, so a wrong order loses that metric silently; the architecture test of §17.4 pins the order |
| IWD-11 | **The engine behind a port, with one adapter** (the Worker Pool's ADR-0001). Activities depend on a `Protocol`, `EnginePort` (`activities/ports.py`), which names no database, S3 or Qdrant type. `activities/engine_api.py` is the **only** module that imports `ingestion.engine` to call a function; `worker.py` is the one named exception, because it imports `ingestion.engine.bootstrap` (`Engine`, `build`, `Settings`) to build the engine once (IWD-8). An architecture test fails the build if any other module imports `ingestion`. A second implementation of the port exists only as the scripted results LI-15 allows (§17.1a, decided 17 December 2026). This is the hexagonal boundary of the repository: it has no domain, application or infrastructure layers of its own, because it holds no business logic (IW-2); those layers are the engine's, in `llm-ingestion` |
| IWD-12 | **Two named exceptions to "fastapicommon only"** (the Worker Pool's ADR-0006). (1) Temporal's own runtime telemetry (schedule-to-start, task failures, backlog) is served by the Temporal SDK on a second port (9464); `fastapicommon` cannot emit it. (2) Workflow code runs in Temporal's sandbox and may not import `fastapicommon` (IWD-1), so the metrics that can only be recorded inside a workflow use `workflow.metric_meter()` and are served on that same endpoint. Everything recorded from an activity or from the worker process is a `fastapicommon` collector and is served by the ops server's `/metrics` (§14.1) |

### 3.4 Process model

One process per pod. It runs **two Temporal workers** on one client (WPL §3.4):

- a **work worker** on the work queue (`llm-ingestion` or `llm-ingestion-erase`), running workflow tasks and the long activities;
- a **control worker** on the matching control queue, activity-only, with its own slots, running short state reads and writes (§5.3).

The process also runs a small HTTP server for `/health`, `/live`, `/ready` and `/metrics` (§16.2) and the engine's connection pools. The role (`ingest` or `erase`) is a setting (`WORKER_ROLE`, §15); the queues are derived from it, never configured one by one.

Parsing spawns child processes from inside the `parse` activity, through the engine (ING §7.3). They are children of the worker process, inherit the pod's limits and run under the controls of §13.3.

### 3.5 Runtime and versions

- Python 3.15, with the same base image digest as `llm-ingestion`, because the worker imports the engine (ING OQ-14, WPL §3.5).
- `temporalio` pinned in the range `llm-retrieval-generation-workers` uses (`>=1.37,<2`, `llm-retrieval-generation-workers` `generation/pyproject.toml`). No LangGraph.
- The platform libraries are pinned as `llm-ingestion` pins them: `platform-fastapicommon` `>=0.9.0,<0.10` (the workers also list it, for logs, metrics and traces), and `pgcommon` `>=0.5.0,<0.6` and `eventcommon` `>=0.7.0,<0.8`, which arrive **through the engine** and are never imported here (IWD-3, IWD-9). The lock holds one version of each. A bump of any of them is an engine bump (§4.6).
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
| `resolve_collection` | ingest | work | tenant, version id | placement (collection id, physical collection, shard key, generation, `stored_now`), written once with `DocumentReceived` (P-1). It runs intake check 1, a string test, **before** the first R&G call (ING ID-40; **EA-11**). A tenant-level version asks C-I1 with the sentinel and is not held (ING §7.2) | ING §7.2, ID-40 |
| `intake_checks` | ingest | work | tenant, version id | checks 2 to 8 passed (check 1 ran in `resolve_collection`); S-02 written | ING §7.1.4 |
| `parse` | ingest | work | tenant, version id, object version id | IR reference, page counts, `pages_needs_review`; one `schedule_to_close` budget for all its attempts (§5.6) | ING §7.3, ID-39 |
| `chunk` | ingest | work | tenant, version id, IR reference | chunk set reference, chunk count | ING §7.4 |
| `enrich` | ingest | work | tenant, version id, chunk set reference, pinned profile version | enriched chunk set reference | ING §7.5 |
| `embed_store` | ingest | work | tenant, version id, chunk set reference, generation | chunk count, point count, `indexed_notified`, `cancel_ids` **EA-7** | ING §7.6, §7.7 |
| `record_hold`, `release_hold` **EA-2** | ingest, erase | control | tenant, version id, hold reason | hold recorded or released | ING §4.3.1 `hold_reason`, `held_since`, `hold_seconds` |
| `quarantine_version` **EA-1** | ingest | control | tenant, version id, reason, stage, cause | cleanup done; S-03 or S-05 and `DocumentQuarantined` written | ING §7.8 |
| `supersede_after_cancel` **EA-7** | ingest | control | tenant, version id | partial data removed; S-07 written | ING §6.4 |
| `prepare_reindex` | ingest | control | tenant, version id, request id | plan: keep the IR or re-parse | ING §9.2, §10.1 |
| `erase_should_proceed` **EA-8** | erase | control | scope, target id | `proceed`; `abandon` if the registry no longer says `purging`; for a tenant also IAM I-17 (ING ID-38): `404` with code `TENANT_NOT_FOUND` is `proceed`, `200` is `wait(seconds)` every time it is asked (wait out IAM's 600 s cache and ask again; the engine keeps no count, so it is the workflow that refuses after the second `wait`, §6.3), a timeout, `5xx`, `401` or `403` is `refuse(code)` with `iam_unreachable`, `iam_error` or `iam_denied`, and no `IAM_BASE_URL` is `refuse(iam_not_configured)`: never purge, alert (§6.3, IWE-1) | ING §8.4, ID-26, ID-38 |
| `list_open_work` **EA-5** | erase | control | scope, target id | `cancel_ids` (ingest, re-index, promotion), and for a tenant `wait_ids` (open document and tender erases, waited for and never cancelled; ING ID-33), from rows | ING §8.2 to §8.4 |
| `read_placement` | erase | erase | scope | the placement (collection id, physical collection, shard key, generation, `purge_epoch`) saved **in the ledger row**; the answer is counts only. The placement stays in the ledger (*decided with the report*): later steps carry tenant, target and scope, and the engine reads the saved placement from the ledger and builds its own filter from it, never from a scope token (ING ID-41; the Ingestion Service LLD is worded to match) | ING §8.3, ID-41 |
| `fence_and_hide` | erase | erase | scope | versions `purged`; points hidden | ING §8.2 steps 2, 3 |
| `delete_points`, `delete_rows`, `delete_objects`, `delete_caches` | erase | erase | scope | counts deleted | ING §8.2 step 4, §8.5 |
| `verify` | erase | erase | scope | per-store counts (must be zero) | ING §8.2 step 5 |
| `ledger_and_publish` | erase | erase | scope, verified counts | ledger entry id; `DocumentPurged` written | ING §8.2 step 6, §8.6 |
| `copy_pass`, `catch_up_pass` | ingest | work | migration id | counts copied and compared | ING §10.3 |
| `report_result` | ingest | control | migration id | the C-I8 answer | ING §10.3 step 4 |
| `promotion_state` **EA-10** | ingest | control | migration id | the `promotion_job` status, including whether C-I10 has been received | ING §4.3.3, §10.3 |
| `source_delete` | **erase**, when promotion is built (ING ID-43: a filter delete of source points cannot run on an ingest pod, ID-32) | erase | migration id | source deleted and verified | ING §10.3 step 6, ID-43 |

`cancel_workflows` in ING §9.2 is **not** an engine function here: cancelling a workflow needs Temporal, and the engine has none (D-2). It becomes a workflow command plus the workers' own activity `await_closed` (§8.5).

Every loop over collections, generations, batches or pages runs **inside** the engine function, not in the workflow. A tenant erase over thousands of collections is therefore a few activities, not thousands, and no list of ids enters history (§5.7).

### 4.2a What engine 0.3.0 provides today

Read from `src/ingestion/engine/api_snapshot.json` in `llm-ingestion` (`ENGINE_API_VERSION` 0.3.0, the tag `engine-v0.3.0`, `main` at `552a5c3`, Ingestion Service pull request #4). Sixteen of the 28 functions of §4.2 are built: ten on the control side, `resolve_collection` (a work activity) and the six erase functions `read_placement`, `fence_and_hide`, `delete_points`, `delete_rows`, `verify` and `ledger_and_publish`. The Ingestion Service tests each on a real Postgres and a real Qdrant; the workers' own checks against the real engine are listed in `docs/build-tracker.md`. Every function is `async`, takes the engine's context first (built once by `ingestion.engine.bootstrap.build(settings)`; a workflow never sees it) and then ids only:

| Function (`ctx`, `tenant_id`, `version_id`, ...) | Returns (frozen dataclass) | Raises |
|---|---|---|
| `version_state` | `VersionState(document_version_id, state, tombstone, hold_reason, role_version, has_collection)` | `Gone` |
| `resolve_collection(..., trace_id="")` | `CollectionPlacement(collection_id, physical_collection, shard_key, index_generation, stored_now)` | `Hold(reason)`, `Quarantine(reason, stage, cause)`, `Gone` |
| `admit_version` | `Admitted(admitted, wait_s)` | `Gone` |
| `record_hold(..., reason)` | `HoldRecorded(hold_reason, set, alert)`; `alert` is true for a code outside the closed list (ING §22.3) | `Gone` |
| `release_hold` | `HoldReleased(released)` | `Gone` |
| `quarantine_version(..., reason, stage, cause=None, klass=None, trace_id="")` | `Quarantined(reason, klass, stage, cause, failure_count, already)`; `already` marks a repeat of the same attempt | `Gone` |
| `supersede_after_cancel(..., trace_id="")` | `Superseded(points_removed, rows_removed, already)` | `Gone`, `Hold(unclassified)` |
| `prepare_reindex(..., request_id)` | `ReindexPlan(keep_ir, attempt, moved)` | `Gone` |
| `erase_should_proceed(..., scope, target_id)` | `EraseDecision(decision, seconds, code)` | `ValueError` for an unknown scope or a tenant target that is not the tenant |
| `list_open_work(..., scope, target_id)` | `OpenWork(cancel_ids, wait_ids)` | `ValueError` as above |
| `read_placement(..., scope, target_id)` | `PlacementRead(collections, generations, from_saved)` | `Hold(rg_unavailable)`, `ValueError` |
| `fence_and_hide(..., version_id, trace_id="")` | `Fenced(found, already)` | `ValueError` when the context has no `chunks` or `intents` |
| `delete_points`, `delete_rows` `(..., scope, target_id, heartbeat=None, stop=None)` | `Deleted(points, chunk_rows, versions, tombstones)` | `Interrupted`, `ValueError` |
| `verify(..., scope, target_id)` | `Verified(points, rows)` | `ValueError` when no placement was saved |
| `ledger_and_publish(..., scope, target_id, verified)` | `Published(closed, events)` | `Hold(unclassified)` unless the argument and a fresh count are both zero |

The engine's errors are `Hold`, `Quarantine`, `Cancelled`, `Gone` and `Interrupted` (retryable: `delete_points` and `delete_rows` raise it when the `stop` token is set). The wrappers turn each result into the workers' one `Outcome` shape (§4.3, §4.4): `Admitted(admitted=False, wait_s)` becomes `Outcome(kind="wait", seconds)`, a `Hold` raised by `resolve_collection` becomes `Outcome(kind="hold", code)`, and so on. The dataclasses stay inside the activity; none of them enters a workflow or its history.

**Not in 0.3.0:** `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store`, `delete_objects`, `delete_caches`, `copy_pass`, `catch_up_pass`, `report_result`, `promotion_state` and `source_delete` (12 of the 28). `heartbeat` and `stop` (EA-9, ING ID-42) are keyword-only arguments of `delete_points` and `delete_rows`, the only long functions built so far; the others will take them from the first version of each. Pieces of the missing stages exist as `ingestion.application` and `ingestion.domain` code (the chunker, the store stage, the version and tender erase) but are not exposed through `ingestion.engine`.

**Engine 0.4.0, the Ingestion Service's working tree (22 December 2026; uncommitted, no tag `engine-v0.4.0` yet; read from `src/ingestion/engine/api_snapshot.json` there).** *Later the same day the tree gained `parse`, `chunk` and `embed_store`: 30 public async functions, 21 of the 28 of §4.2 exist (the rest of this paragraph was written for the first 27 and 18; the next paragraph says what changed).* 27 public async functions; 18 of the 28 of §4.2 exist. New for the workers: `delete_objects(ctx, tenant_id, scope, target_id, *, heartbeat, stop) -> Deleted` (S3 versions and delete markers under the scope's prefixes in the working bucket; Tender's source bucket is never touched), `delete_caches(ctx, tenant_id, scope, target_id) -> Deleted` (Valkey keys `{tenant}:{cache}:{discriminator}`), the scope `tenant` on `read_placement`, `delete_points`, `delete_rows`, `verify` and `ledger_and_publish`, `Deleted(points, chunk_rows, versions, tombstones, objects, caches)` and `Verified(points, rows, objects, caches)`; `ledger_and_publish` counts again and refuses (`Hold`) unless all four are zero. Not for the workers' activities but in the engine: `erase_tenant` (the whole of ING §8.4 steps 1 to 5 for a caller with no Temporal, handed a `close_work` callback), `list_tenants` and `sweep_j1` to `sweep_j6` and `sweep_j8` (run as Jobs of the Ingestion Service, `python -m ingestion.engine.jobs`). Still missing: `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store`, `copy_pass`, `catch_up_pass`, `report_result`, `promotion_state`, `source_delete`, and **`task_queue_for` (IWQ-1): the engine takes the two queue names from its settings (`temporal_task_queue_ingest`, `temporal_task_queue_erase`) and its starter chooses the queue itself, so the one function IWQ-1 expects in the snapshot is not there; the workers' `queues.work_queue_for_workflow` is the same table**. The workers' erase workflow does not call `erase_tenant`: it runs the same steps as activities (so each has its own timeout, heartbeat and retry) and a test compares the two on the real engine.

**Engine 0.4.0 with the ingest stages (22 December 2026, the same working tree; read from its `engine/ingest.py`).** `parse(ctx, tenant_id, version_id, *, heartbeat, stop, trace_id) -> Parsed(ir_key, pages, pages_needs_review, ocr_pages, ocr_calls, cache_hits)`, `chunk(ctx, tenant_id, version_id, ir_key, *, heartbeat, stop, trace_id) -> Chunked(chunk_set_key, chunks)` and `embed_store(ctx, tenant_id, version_id, chunk_set_key, *, heartbeat, stop, trace_id) -> Stored(chunks, committed, indexed_notified, cancel_ids)`. All three raise `Gone` for a version not in play and `ValueError` for a version with no placement or that is not `parsing`; a quarantine is written and then raised (as `resolve_collection` does); `parse` raises `Interrupted` on a stop, also during an OCR call; `embed_store` raises `Cancelled` after a batch; `Hold(ocr_unavailable)` when there is no OCR route; `chunk` and `embed_store` raise `Hold(profile_unavailable)` without a profile or token counter; the decrypt is inside `parse` (Platform's library), so a key service that is down is `Hold(key_service_unavailable)`, a refused credential `Hold(key_access_denied)` and a key that is gone the quarantine `stage_failure` / `source_decrypt_failed`. **`embed_store` refuses (`ValueError`) a chunk set that has no `profile` block, which only `enrich` writes, and `enrich` and `intake_checks` are not built (they need the Domain Profile Service): 21 of the 28.** Still missing: `intake_checks`, `enrich`, `copy_pass`, `catch_up_pass`, `report_result`, `promotion_state`, `source_delete` and `task_queue_for`. `EngineContext` gained optional fields (`sources`, `source_bucket`, `decryptor`, `parser`, `ocr`, `embedder`, `profiles`, `count_tokens`, `stages`); a function names the one it lacks. Three engine behaviours changed for the erase (the tenant hardening): `read_placement` for a tenant saves and writes nothing, and answers zeros, unless the registry says `purging`; the four delete steps and `ledger_and_publish` of a tenant raise `ValueError` unless the registry says `purged`, or `purging` with its soak run out; and `erase_should_proceed` for a tenant answers `wait(seconds left, code="tenant_soak")` until `started_at` of its ledger intent plus `TENANT_PURGE_SOAK_DAYS`, asks IAM only after that, and answers `abandon` for a tenant with no intent. How the workers meet each is in §6.3 and §7.

### 4.3 The plain types

The workers' types live in `llm_ingestion_workers.types`, the one module workflows may import besides `temporalio` (IWD-1). They mirror the engine's input and output models, as plain frozen dataclasses with no behaviour, so the workflow sandbox never imports the engine.

| Type | Fields | Notes |
|---|---|---|
| `IngestInput` | `tenant_id`, `document_version_id`, `attempt`, `trace_id`, `correlation_id` | Set by the starter from the verified envelope (ING §9.1: `tenant_id` mandatory) |
| `ReindexInput` | `IngestInput` fields and `request_id` | `attempt` ≥ 1 |
| `EraseInput` | `scope`, `target_id`, `tenant_id`, `ledger_id`, `trace_id`, `not_before` | `scope` is `document_version`, `tender` or `tenant`. `not_before` is the end of the tenant soak as an epoch second, computed by the consumer (ING ID-26); zero for the other scopes. It is an input so the workflow stays deterministic (§6.3) |
| `PromotionInput` | `tenant_id`, `migration_id`, `trace_id`, `deadline` | `deadline` is the report deadline as an epoch second, set by I-6 (§6.4) |
| `Outcome` | `kind` (`ok`, `hold`, `quarantine`, `gone`, `wait`, `refuse`), `code`, `stage`, small counts, `seconds` for `wait`, `ref` (the object key of what `parse` or `chunk` wrote), `ids` (`embed_store`'s `cancel_ids`) | The one shape every wrapper returns (§4.4). *Added with the ingest stages (the build agent's edit, not a decision):* `ref` and `ids` default to empty so a payload recorded before them decodes; a key is matched against `{tenant}/ingestion/{version}/{ir or chunks}/{sha256}.json` of this very tenant and version before it leaves the wrapper and again before it is handed back to the engine (IWB-9), and a cancel id against `ingest:{uuid}:{n}`. `refuse` is the engine declining to go on and saying why (IAM I-17 at a tenant purge, §6.3); it is not a failure and not a quarantine |
| `Continuation` | `active_seconds`, `hold_started_at`, `stage`, `ir_ref`, `set_ref` | Carried across continue-as-new **in the workflow memo**, under the key `continuation`, not in the input (§5.7). Integers, codes and the two object keys of the stages that already ran (a hold on `chunk` that continues as new must still know the IR's key); `ir_ref` and `set_ref` default to empty, so a memo written before them decodes |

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
| Activity start-to-close, schedule-to-close or heartbeat timeout | Temporal `TimeoutError` | up to the activity's attempts, and for `parse` no more than its one `schedule_to_close` budget (§5.6, ING ID-39) | After the attempts or the budget: `quarantine_version` with the stage's timeout reason (§8.1, IWH-5) |
| `erase_should_proceed` answers `wait` | `Outcome(kind="wait", seconds)` | none | Sleep, ask again once; a second `wait` is treated as `refuse` (§6.3) |
| `erase_should_proceed` answers `refuse` | `Outcome(kind="refuse", code)` | none | The tenant erase ends `refused`, never purges, and alerts (§6.3, ING ID-38) |
| Any other exception | `ApplicationError(type="Unclassified", message=<fixed>)`, retryable | up to the attempts | Then `Hold("unclassified")` and an alert. ING §9.2: an unknown error class is a defect and ends as `Hold` with an alert |

**Failure hygiene** (WPL WS-11). Every `ApplicationError` is raised with a fixed message, **no `details` and no exception chaining** (`raise ... from None`). Heartbeat details carry counts only. `_guard` maps any `code`, `stage` or `cause` outside the closed lists of ING §22.2 and §22.3 to `unclassified` before it enters an `Outcome`, a metric label, a history event or `record_hold` (IWB-9), and the unclassified-exception path logs the exception type only. The failure converter encodes common attributes (§13.2).

### 4.5 Rules at the boundary

| # | Rule |
|---|---|
| IWB-1 | The workers import `ingestion.engine` and nothing else from `llm-ingestion`. An architecture test fails the build otherwise (WPL WB-1) |
| IWB-2 | The engine's public API is versioned (`ENGINE_API_VERSION`, semantic). The workers pin an exact `engine-vX.Y.Z` tag (ING §9.2) |
| IWB-3 | Engine changes are additive. A removed function stays until no open workflow can call it: at least the longest open workflow plus a margin, checked by visibility, not by a fixed number of days (IWV-4). This **extends** WPL WB-3, which keeps a removed function for at least 60 days |
| IWB-4 | A contract test in **both** repositories compares the engine's public API with a recorded snapshot and fails if the shape moves without a version change (ING CI-5, WPL WB-4). Here the workers' copy, `tests/contract/engine_api_snapshot.json`, is **byte-equal** to `src/ingestion/engine/api_snapshot.json` at the pinned tag, as the Worker Pool's contract file is to its tag (WPL rev 0.20); `engine-bump` copies it, and `llm-ingestion`'s `tests/unit/test_engine_contract.py` is the other half |
| IWB-5 | No engine function returns document text, chunk text, a key or a vector **to the workflow**. A function may hold content in memory within its own call. An activity result and a workflow input never carry it (ING INT-8) |
| IWB-6 | Every engine write re-checks the version's state inside its transaction (ING TRG-2, §7.7 step 4 fence). A write that finds the version gone returns `Gone` and writes nothing |
| IWB-7 | Every engine function is idempotent for the same arguments (ING §13.2). The workers rely on it to retry |
| IWB-8 | The engine receives a **heartbeat port** and a **stop token** from the wrapper, and never imports Temporal to get them (EA-9). They are in the signature of every long function from the first one built (ING ID-42), because adding them later moves `ENGINE_API_VERSION`. None of the six functions of engine 0.2.0 is long, so none has them yet |
| IWB-9 | **Nothing the engine returns is trusted as a label or an id.** A code, stage or cause outside the closed lists of ING §22.2 and §22.3 becomes `unclassified` (and alerts) before it is used. The `cancel_ids`, `wait_ids` and migration ids that `embed_store` and `list_open_work` return are matched against `ingest:{uuid}:{int}`, `promotion:{uuid}` and `erase:{scope}:{uuid}` before a cancel or a wait uses them; one that does not match ends the step as a hold with an alert |

### 4.6 Distribution

The engine ships in `llm-ingestion`'s wheel and is pinned by an annotated `engine-vX.Y.Z` tag over git, as `llm-retrieval-generation-workers` pins R&G's engine (`generation/pyproject.toml`: `retrieval-generation = { git = ..., tag = "engine-v1.8.0" }`, an annotated tag; WPL H-8, rev 0.24):

```toml
[tool.uv.sources]
llm-ingestion = { git = "ssh://git@github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion.git", tag = "engine-v0.3.0" }
```

The tag `engine-v0.3.0` exists: an annotated tag on the Ingestion Service `main` at `552a5c3` (pull request #4, merged), where `ENGINE_API_VERSION` is 0.3.0. 0.2.0 was never tagged or consumed, because the snapshot changed at that version in pull request #3 and again at 0.3.0 (IOQ-19: decided on 17 December 2026; created on 20 December 2026 at the owner's word). `ingestion/pyproject.toml` pins it as above, `uv.lock` records its commit, and `make engine-pin-check` proves that the tag peels to that commit; `Validate / Quality` runs the same check (it has not run on GitHub yet).

`.github/workflows/engine-bump.yml` opens a pull request when a new `engine-v*` tag appears in `llm-ingestion`, runs the contract test and the replay suite, and leaves the merge to a person (WPL §4.6). It starts **manual only**: the Worker Pool's own `engine-bump.yml` has its schedule off and has never run on one, so a schedule is added here only after one successful manual run. That file names R&G's repository only and is not reused (PAT). The image's build id carries the engine tag (IWV-5). Who bumps the pin is the Ingestion owner (ING OQ-3). The Dockerfile fetches the private engine with a BuildKit secret, never baked into a layer, as `llm-retrieval-generation-workers`' Dockerfile does.

### 4.7 Asks of the Ingestion engine

ING rev 0.6 did not provide these; they are adopted in ING §9.2 (rev 0.10), whose rows carry the same ids. Each is needed by a workflow here. The **State** table below says which exist in engine 0.3.0; for the rest, the workers' tests use scripted activity results only where §17.1 allows it, and the real engine as each function lands.

| # | Ask | Why | Blocks |
|---|---|---|---|
| EA-1 | `quarantine_version(tenant, version, reason, stage, cause)`: remove partial data, then S-03 or S-05 with the `quarantine` row and `DocumentQuarantined` in one transaction (ING §7.8). Idempotent: a version already quarantined for this attempt returns the same `quarantine` outcome with `already` = 1 | A timeout or exhausted retries happens **outside** the engine call, so the workflow must ask for the quarantine. ING names "stage handler, sweep" as the writer of S-05 and has no function for it | Slice 2 |
| EA-2 | `record_hold(tenant, version, reason)` sets `hold_reason` and `held_since` if not set; `release_hold(tenant, version)` clears them and adds the interval to `hold_seconds` (ING §4.3.1, J1) | J1 and I-2 read the hold from the row; only the workflow knows when it starts and ends | Slice 2 |
| EA-3 | `version_state(tenant, version)`: state, tombstone status, `hold_reason`, `role_version` | Every wake reads the row (principle 3); a workflow ends quietly when the version is purged or superseded | Slice 1 |
| EA-4 | `admit_version(tenant, version)`: `admitted`, or `wait(seconds)` with `hold_reason = admission` recorded, by ING ID-23's per-tenant limit; the cross-tenant round-robin is deferred (ING §17.3) | ING ID-23 admits at intake; the mechanism is open (OQ-36). A workflow-side wait keeps the handover acknowledged and the row first | Slice 5 |
| EA-5 | `list_open_work(scope, target)`: the deterministic workflow ids (`ingest:{dvid}:{attempt}`, `promotion:{migration_id}`) of every version and promotion in the scope that is not terminal (`cancel_ids`), and for a tenant the open `erase:*` ids of the tenant (`wait_ids`, never cancelled; adopted in ING §9.2, ID-33) | The erase must cancel them first (ING §8.2 step 1, §8.3 step 1, §8.4 step 1); the ids are derivable from rows | Slice 6 |
| EA-6 | A typed `Gone` outcome, raised by any function when the version, tender or tenant is purged, superseded or under erase | Ends a workflow quietly instead of as a failure (principle 8) | Slice 1 |
| EA-7 | `embed_store` returns `cancel_ids`: the workflow ids of lower versions that ING §6.4 says must be cancelled before they are marked superseded; then `supersede_after_cancel(tenant, version)` removes their partial data and writes S-07 | ING ST-4 makes supersede "cancel the workflow first and wait for its acknowledgement"; an engine call cannot cancel | Slice 5 |
| EA-8 | `erase_should_proceed(scope, target)`: after the tenant soak, `proceed` if `tenant_registry` still says `purging`, else `abandon`; for a tenant it also asks IAM I-17 and answers `proceed` on `404` with code `TENANT_NOT_FOUND`, `wait(seconds)` on a `200` (each time: it keeps no count, and the workflow refuses after the second `wait`), and `refuse(code)` on a timeout, `5xx`, `401` or `403` (ING ID-38) | ING ID-26: the soak exists so a forged or replayed purge can be stopped. The workflow needs to read the decision after the wait. ING ID-38 adds IAM's answer, so a tenant that still exists in IAM is never purged | Slice 6 |
| EA-9 | Every long engine function takes a `heartbeat(counts)` callback and a `stop` token. `parse` checks `stop` at each page boundary and raises a retryable `Interrupted`; `embed_store` and the erase deletes check it per batch | The engine has no Temporal; the wrapper turns Temporal's heartbeat and cancellation into these two ports (IWB-8). ING §17.3: "a long parse ends at a page boundary with a retryable error and resumes from the OCR cache" | Slice 2 |
| EA-10 | `promotion_state(migration)`: the `promotion_job` status, and whether I-7 (C-I10) has asked for the source delete | I-7 "always accepts" and starts the delete as a job (ING §5.3); with no signals here, the promotion workflow learns of it from the row (§6.4) | Slice 8 |
| EA-11 | `resolve_collection` runs intake check 1 (the `object_key` prefix test, a pure string test) **first**, before it calls R&G; `intake_checks` then runs checks 2 to 8 (ING ID-40, decided by the owner) | C-I1 creates a collection row on a first call, so a key outside the tenant's area must be refused before any side effect in R&G's store. The workflow's order of activities does not change. Engine 0.2.0's `resolve_collection` does not do this yet | Slice 2 |

**Deferred for launch: EA-12, `mark_purge_refused` (owner's decision, 17 December 2026).** It would have recorded a separate `tenant_registry` state, proposed name `purge_refused`, so that a tenant waiting out its soak (3 days by default, `tenant.purge_soak_days`, inside R&G's 7) and a tenant whose purge was refused (ING ID-38) could be told apart in the registry. It is dropped because the refused erase already pages (AL-8) and has a runbook (RB-W8), and the tenant stays refused either way; the reason is in the logs. It would also have needed a decision in the Ingestion Service LLD, a migration and a contract change. Revisit it only if operators report that they cannot tell a soak from a refusal; then it is an ING decision first and an engine ask after.

**State in engine 0.3.0** (`api_snapshot.json`; §4.2a):

| Ask | State |
|---|---|
| EA-1 to EA-8 | **Built**, tested on real Postgres and Qdrant. EA-4 applies the per-tenant cap of ING ID-23 (`admit.tenant_parsing_max`, 3) in the database and answers `wait` with a retry delay; the cross-tenant round-robin is deferred by the owner (ING §17.3) and the scanned-pages cap is not built |
| EA-10 | Not built (`promotion_state`) |
| EA-9 | **Built** as keyword-only `heartbeat` and `stop` on `delete_points` and `delete_rows`, and in 0.4.0 on `delete_objects`; the fifth error class `Interrupted` is retryable (IWB-8) |
| EA-5, EA-8 for a tenant | **Built in 0.4.0** (working tree, untagged): `list_open_work` lists a tenant's ingest ids to cancel and its open erases to wait for; `erase_should_proceed` for a tenant answers `abandon` (registry not `purging`, or `DR_MODE`), `wait(600)` on IAM's `200`, `refuse(code)` and `proceed` on `404` |
| EA-11 | **Built**: `resolve_collection` runs intake check 1 first and writes the quarantine through `quarantine_version` before it raises |

---

## 5. Execution Model on Temporal

### 5.1 Namespace and cluster

The workflows run in the Temporal namespace **`llm-ingestion-<env>`** on the cluster the Workflow Engine team operates (HLD §5.7 names `llm-ingestion`; the environment form follows the Worker Pool's `llm-generation-<env>`, WPL PL-9). The cluster's deployment, storage, retention and visibility are the operator's. The workers are an infrastructure client only: HLD §5.7 (line 931) calls the Workflow Engine's cluster "an infrastructure dependency only", with no signal, event or API call between the LLM subsystem and the Workflow Engine's own workflows.

| Item | What the Workflow team answered for the Worker Pool | What this service does |
|---|---|---|
| One namespace per domain and environment (WE-1, WE-2) | Yes; the pattern is the operator's | `TEMPORAL_NAMESPACE` is **required** outside local, dev and test; default form `llm-ingestion-<env>` (IOQ-1) |
| mTLS (WE-3) | A client certificate and key from mounted files; the system trust store; no CA path, no API key | The same two settings (§15). One certificate for the Ingestion Service (starter) and one per worker deployment (pollers), so the authorizer can tell them apart (IOQ-2) |
| Retention and search attributes (WE-4) | Per namespace, set by the operator | Retention 14 days after close (*design default*, R&G's own proposal PL-8; WE-4 records no value); search attributes `TenantId` (exists), `IngestKind`, `HoldReason` (IOQ-3) |
| Worker Versioning (WE-5) | On, with a deployment name and a build id; default *pinned*. **Not wired in the code until PL-6 closes** (IWV-5, IOQ-8) | Worker Deployments per work queue; workflows auto-upgrade (§5.5, D-5) |

**Evidence read on 16 December 2026. It does not close IOQ-1, IOQ-2, IOQ-3 or IOQ-8.** The Workflow Execution Service's own LLD (`workflow-execution-service`, `docs/lld/execution_service.md`) takes the Temporal namespace as per environment and "provisioned externally" (`TEMPORAL_NAMESPACE`, required), and says that registering it and the mTLS for the connection are cluster-operator actions its chart does not perform. It registers its own search attributes (`TenantId`, `InstanceStatus`, `WorkflowVersionId`, `SubjectId`, `BusinessKey`; the Execution LLD's §3.6), so `TenantId` is the only one this service can rely on. It also calls mTLS to the frontend "conditional, not universal: required only if the shared Temporal cluster is configured to require it", while the Workflow team's written answer WE-3 says a client certificate and key from mounted files. **The two differ, and this document follows WE-3**, because that is the operator's answer to the Worker Pool and the other LLD records a peer service's assumptions. Which is right for the shared cluster is the cluster operator's to say (IOQ-2): the Workflow team's written reply puts the server version, retention, certificate issue, search-attribute registration and the exact name pattern with the operator, not with them.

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
| `llm-ingestion` | work | `llm-ingestion-workers-ingest` | workflow tasks of ingest, re-index and promotion; `resolve_collection`, `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store`, `copy_pass`, `catch_up_pass` |
| `llm-ingestion-control` | control | `llm-ingestion-workers-ingest` | `admit_version`, `version_state`, `record_hold`, `release_hold`, `quarantine_version`, `supersede_after_cancel`, `prepare_reindex`, `report_result`, `promotion_state`, `await_closed` |
| `llm-ingestion-erase` | work | `llm-ingestion-workers-erase` | workflow tasks of erase; `read_placement`, `fence_and_hide`, `delete_*`, `verify`, `ledger_and_publish`; and, when promotion is built, `source_delete` (ING ID-43: the ingest role has no filter delete, ID-32) |
| `llm-ingestion-erase-control` | control | `llm-ingestion-workers-erase` | `erase_should_proceed`, `list_open_work`, `version_state`, `record_hold`, `release_hold`, `await_closed` |

| # | Rule |
|---|---|
| IWQ-1 | The starter chooses the work queue by workflow type: `EraseScopeWorkflow` on `llm-ingestion-erase`, every other type on `llm-ingestion` (ING §9.1, §16 `TEMPORAL_TASK_QUEUE_INGEST`, `TEMPORAL_TASK_QUEUE_ERASE`). One function in the engine, `task_queue_for(workflow_type)`, used by every start path including J2 and J8, so a restarted workflow lands where it started (this **extends** WPL WQ-3, where `task_queue_for` is test-only and the API picks the queue). ING §16 says it is in the engine snapshot; **engine 0.2.0 does not have it yet** (§4.2a), and the starters do not exist either, since the service's queue consumers wait for Platform's queue. *Engine 0.4.0 (working tree):* the starter exists (`ingestion.infrastructure.temporal`) and the queue names are its settings; `task_queue_for` is still not in the engine (§4.2a), so the difference stands and is the Ingestion owner's to settle (IOQ-31) |
| IWQ-2 | **Erasure never waits for parsing** (ING WK-9). No ingest or re-index activity is registered on the erase queues, and the only promotion activity there is `source_delete` (ING ID-43; proposed here, built with promotion). No erase activity is registered on the ingest queues. A test asserts the registration lists (§17.4) |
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

*LLD decision, LI-3, following WPL LW-12 and departing from the Workflow team's default (D-5).* Every workflow here can wait for a long time: a version held on `409 COLLECTION_FROZEN` has no end state until the cause clears (ING ST-2; the hold `tenant_collection_unresolved` is no longer raised, ING §22.3); a tenant erase soaks for three days (ING ID-26); a promotion can run for 18 hours (ING §10.3 step 7). Pinned workflows would keep every old build alive for that long. All four workflows therefore **auto-upgrade** onto the newest build at their next task, which is safe only with patch markers and a replay gate.

| # | Rule |
|---|---|
| IWV-1 | Any change to the order or number of commands in a workflow uses `workflow.patched("id")`, so old histories replay unchanged (WPL WV-1) |
| IWV-2 | Workflow, activity and search-attribute names are never changed. A new behaviour is a new name (WPL WV-2, **extended** here to search-attribute names) |
| IWV-3 | A replay test runs in CI over recorded histories of every shipped workflow version, including a held version, a version held across a continue-as-new, a tenant erase in its soak and a promotion in catch-up (ING WK-8, CI-8; §17.2). A change that breaks replay fails the build |
| IWV-4 | A patch is removed only when Temporal visibility shows **no open workflow started before the build that introduced it**. A fixed number of days is not enough, because exempt holds have no bound. `make patch-audit` runs the visibility query and is part of the release checklist |
| IWV-5 | Each work queue is one **Worker Deployment**, named for its deployment (`llm-ingestion-workers-ingest`, `llm-ingestion-workers-erase`). The build id is the image tag, which carries the engine tag. This **extends** WPL WV-5, where the deployment is named for its queue; here it is named for the Kubernetes deployment, which is not a queue name |
| IWV-6 | Activities are not versioned by Temporal: an activity runs on whichever build polls it. An engine change that alters an activity's contract is a new activity name (IWV-2) |
| IWV-7 | **No patch moves a destructive command ahead of its gate or removes the gate.** A delete, a fence or a ledger write stays after the IAM check and the cancel-and-await of §6.3 and §8.5. The replay set holds a tenant erase before its gate, in its soak and past it. `EraseScopeWorkflow` keeps auto-upgrade (LI-3) under this rule |

**The registry holds one patch (22 December 2026):** `erase-objects-and-caches` on `EraseScopeWorkflow`. Engine 0.4.0 gave the erase two more deletes (`delete_objects`, `delete_caches`), a verify of four counts and the tenant scope, so a history recorded before it replays the old order (points and rows only; a tenant input ended `refused`) and a new run records the marker. Its `introduced` time is empty because nothing has been deployed: `make patch-audit` says so and exits 1 until the first deploy sets it. The three erase histories recorded before it were **not** re-recorded; seven more were recorded after it (§17.2).

If the cluster does not support Worker Deployments (WPL PL-6 open), the fallback is build-id sets with the same markers and replay gate (WPL §17.4). **Decided with the report:** the worker code is left unwired until PL-6 closes (IOQ-8). Nothing in `worker.py` turns Worker Versioning on or names a deployment to Temporal; the chart names the deployment and passes the build id, and the replay gate and patch rules above hold with or without it.

**Patches built so far** (`workflows/patches.py`, `test_patches`): `erase-objects-and-caches` (engine 0.4.0's two deletes and the tenant scope), `erase-tenant-regate` (a tenant step the engine refuses asks the gate again, §6.3), `ingest-parse-chunk` (a `parsing` version goes on past `resolve_collection`, §6.1) and `reindex-parse-chunk` (a re-index runs `parse` and `chunk` after the plan, §6.2). Each keeps the histories recorded before it replaying as they were; the replay set holds both (`tests/replay`).

### 5.6 Timeouts, heartbeats and retries

*Design defaults*, set against ING §13.3 and §16 and tuned at the first integration run (ING CFG-1). Parse values wait for the OCR benchmark (ING OQ-5, L19). The work activities of the ingest, re-index and promotion workflows (`resolve_collection`, `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store`, `copy_pass`, `catch_up_pass`) are scheduled with cancellation type `WAIT_CANCELLATION_COMPLETED` (IWA-11, LI-19): a workflow that an erase cancels is reported closed only after its running activity has returned. That takes up to 0.8 × the activity's heartbeat timeout to be seen (24 s for `intake_checks`, 48 s for `parse`, `chunk`, `enrich` and `embed_store`), not one beat interval (IWA-11). The control and erase activities use `TRY_CANCEL`, as the Worker Pool does for all of its activities (WPL §5.6): they are short, or they are the canceller's own.

| Activity | Queue | Start-to-close | Heartbeat timeout | Attempts | Backoff | Never retried |
|---|---|---|---|---|---|---|
| `admit_version`, `version_state`, `record_hold`, `release_hold`, `erase_should_proceed`, `list_open_work`, `promotion_state` | control | 30 s | none | 5 | 1 s doubling, cap 10 s, full jitter | none |
| `quarantine_version`, `supersede_after_cancel` | control | 300 s | 30 s | 5 | as above | none |
| `prepare_reindex` | control | 60 s | none | 5 | as above | none |
| `report_result` | control | 60 s (R&G answers in 5 s, 3 tries inside, ING §13.3) | none | 3 | as above | `409 MIGRATION_MISMATCH`, `404`, `400` (returned as outcomes, ING §10.3) |
| `await_closed` | control | `cancel.ack_timeout_s` + 30 s = 90 s | 15 s | 1 (the workflow retries, §8.5) | n/a | n/a |
| `resolve_collection` | work | 60 s | none | 3 | 1 s doubling, cap 30 s, full jitter (ING §13.3) | none |
| `intake_checks` | work | 300 s | 30 s | 3 | as above | none |
| `parse` | work | `PARSE_START_TO_CLOSE_SECONDS`, 7,200 s per attempt, *design default*, *to be measured* (ING OQ-5); and **one** `PARSE_SCHEDULE_TO_CLOSE_SECONDS` for all attempts together, **9,000 s, a design default decided on 17 December 2026** (IWA-10, LI-16) | 60 s, beaten every 20 s by a background task (IWA-3) | 3, within the budget | as above | none |
| `chunk` | work | 900 s | 60 s | 3 | as above | none |
| `enrich` | work | 300 s | 60 s | 3 | as above | none |
| `embed_store` | work | 3,600 s | 60 s (after each batch, and by the background task) | 3 | as above | none |
| `copy_pass`, `catch_up_pass` | work | 14,400 s | 60 s | 3 | as above | none |
| `source_delete` (erase queue, when promotion is built; ING ID-43) | erase | 14,400 s | 60 s | 3 | as above | none |
| `read_placement`, `ledger_and_publish` | erase | 120 s | none | 3 | as above | none |
| `fence_and_hide`, `delete_points`, `delete_rows`, `delete_objects`, `verify` | erase | 1,800 s | 30 s | 3 | as above | none |
| `delete_caches` | erase | 300 s | 30 s | 3 | as above | none |

| # | Rule |
|---|---|
| IWA-1 | Activity attempts are few: work activities at most 3, control-queue state writes 5 with a 10 s cap (ING §13.3, ID-35). Long outages are covered by the **workflow's hold loop**, not by activity retries (ING WK-2, EM-6) |
| IWA-2 | A heartbeat carries counts only (pages done, batches done), never ids of content and never text. This **extends** WPL WA-16, which allows "identifiers and counts"; here the ids of content are forbidden too |
| IWA-3 | **The heartbeat does not depend on the call.** A long activity runs a background task that heartbeats every third of its heartbeat timeout for the life of the activity, so a single slow OCR page or embed batch never misses a beat (ING §7.3 Heartbeat, WK-3; WPL WA-14) |
| IWA-4 | A heartbeat that reports a cancellation, or a worker shutdown, sets the engine's `stop` token (EA-9). The engine stops at the next page or batch boundary |
| IWA-5 | An engine transaction rolls back cleanly on `CancelledError` and returns its connection to the pool (WPL WA-15) |
| IWA-10 | **One budget for `parse`** (ING ID-39, decided by the owner). Three attempts of 7,200 s are 21,600 s, above the 14,400 s workflow bound (`workflow.bound_s`), so `parse` is scheduled with one `schedule_to_close_timeout` that covers all its attempts, set below the bound. **9,000 s is the design default** (LI-16, decided 17 December 2026): the bound minus the other stages at their start-to-close ceilings (intake 300 s, chunk 900 s, enrich 300 s, embed and store 3,600 s, 5,100 s together) leaves 9,300 s, rounded down. It is a design default until the OCR benchmark gives real figures (ING OQ-5, OQ-29; IOQ-11), and the service refuses to start with `parse.schedule_to_close_s` at or above its bound, so the two must move together (IWH-9). When the budget fires, no further attempt starts and the step ends as the timeout quarantine `parse_timeout` / `stage_timeout` (IWH-5). **Caution from ING ID-39:** `schedule_to_close` also counts the time a task waits in the queue, while the workflow bound counts active time only; with one slot per pod, a long queue could use up the budget before a parse starts. IWAL-2 (schedule-to-start) is how that is seen first, and a measured figure replaces the default |
| IWA-11 | **Waiting for cancellation.** An activity of a workflow that another workflow may cancel is scheduled with `WAIT_CANCELLATION_COMPLETED`. With `TRY_CANCEL` a cancelled workflow closes at once while its activity attempt keeps running on the pod until the heartbeat that carries the cancellation is reported (up to 24 s for `intake_checks` and 48 s for `parse`, `chunk`, `enrich` and `embed_store`; up to the activity's own 60 s for `resolve_collection`, which does not heartbeat; the heartbeat timeout, 30 s or 60 s, if the worker is dead), and `await_closed` would release an erase while an `embed_store` is still upserting. A tender or tenant erase runs no fence (ING ID-33), so nothing else would stop that late write. The cost is that a cancel takes as long as the SDK takes to report the heartbeat that carries it, and then as long as the engine takes to reach its next page or batch boundary. **The figures (derived, not measured in a run):** Temporal's worker sends heartbeats on at most once every 0.8 × the activity's heartbeat timeout (the SDK's documented default for `default_heartbeat_throttle_interval`, capped at 60 s by `max_heartbeat_throttle_interval`), so the background beat every third of the timeout (IWA-3, 10 s or 20 s) is flushed at that pace: 0.8 × 30 s = **24 s** and 0.8 × 60 s = **48 s**. They replace the 20 s that earlier text gave (IWC-7) |

### 5.7 History bounds

An `IngestVersionWorkflow` without a hold writes about 40 events (six work activities, a few control activities). Each wake of a hold loop adds a timer, a `version_state` and possibly a `record_hold`: about 6 events. At the backoff cap of 3,600 s (ING `hold.backoff_cap_s`) that is about 150 events a day, so a 30-day exempt hold adds about 4,500, under the alert threshold of 10,000 (WPL §5.7).

*LLD decision, LI-4 (WPL LW-13).* **Continue-as-new is used only when Temporal suggests it** (`workflow.info().is_continue_as_new_suggested()`), and only inside a hold wait, never mid-step. It carries the input unchanged and, in the workflow **memo** under the key `continuation`, a `Continuation` (§4.3): active seconds so far, when the current hold started, and the stage to resume. *Decided with the report; built in `workflows/stepper.py`.* The memo, and not a second run argument, because the starter passes one argument and the Python SDK gives an optional second one back as a plain dictionary; the memo also leaves `IngestInput` and `ReindexInput` as the starter sent them, so no recorded history needs a new input field. The row is the truth, so the next run re-reads it (EA-3) before acting.

An `EraseScopeWorkflow` stays small because every loop over collections, generations and objects runs inside its activities (§4.2). The quiescence loop of a tenant purge (ING §8.4 step 1) adds about 10 events a pass; it ends after two clean passes.

---
## 6. Workflows

Every workflow is a thin sequence of activities (ING §9.1). The pseudocode below is the specification of order and branching; the code follows it line for line, and the replay suite pins it (IWV-3).

### 6.1 `IngestVersionWorkflow`

**Input:** `IngestInput` (§4.3). **Queue:** `llm-ingestion`. **Id:** `ingest:{document_version_id}:0`.

```text
run(input):
    cont   = memo["continuation"] or none                 # written by a continue-as-new (§5.7)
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
                                       -> control quarantine_version(bound_reason(step), step, cause=bound_cause(step)); end   # IWH-6
        stage = next(step)

    for wid in r.cancel_ids:                               # EA-7: lower versions that never reached indexed
        cancel_and_await(wid)                              # §8.5
        control supersede_after_cancel(version_of(wid))
    end ("indexed")                                        # DocumentIndexed was written by embed_store step 11, or by J5
```

Notes:

- **`resolve_collection` and `intake_checks` run only while the state is `received`.** `intake_checks` writes S-02. `resolve_collection` begins with intake check 1, the `object_key` prefix test, so a key outside the tenant's area is refused before any call to R&G (ING ID-40, EA-11); the workflow's order does not change.
- **A tenant-level version is not held.** It has no `tender_id`; `resolve_collection` asks C-I1 with the tenant-wide sentinel and R&G returns the tenant's own collection, so the version goes through the same steps as any other (ING §7.2, tested against R&G's real service). The hold `tenant_collection_unresolved` is no longer raised; a row already held with it is treated as an exempt hold until it clears (§8.2).
- **`embed_store` runs steps 1 to 11 of ING §7.7** in one activity, vectors in memory (ING OQ-20). A version that cannot be visible ends with no `DocumentIndexed`; that is the engine's decision (ING §7.7 step 9). **Where the chunk sets live between `chunk`, `enrich` and `embed_store` is not built and not final** (ING OQ-20). *Direction taken:* S3, under `ingestion/{document_version_id}/chunks/` beside the IR (§7.3), once the Ingestion Service has S3; the workflow passes only the reference (§4.2). Until then none of the three activities exists.
- **A held version keeps the stage it was in.** A hold never moves a version backwards (ING ST-3).
- **The workflow writes no state itself.** Each state change is the engine's, inside an activity.

**As built (22 December 2026, engine 0.4.0; the build agent's edit, not the owner's decision).** The code is `workflows/ingest.py` over `Stepper.pipeline` (`workflows/stepper.py`): the order of the pseudocode is `stepper.ORDER` and the steps whose engine function exists are `stepper.BUILT` (`resolve_collection`, `parse`, `chunk`, `embed_store`). **The run goes on until the first step that is not built and ends there, naming where it stopped; it never skips a step and never runs one that would be refused.** `intake_checks` and `enrich` are not built (the Domain Profile Service is not), so:

| Version at the start | Steps that run | Ends | Why it stops |
|---|---|---|---|
| `received` | `resolve_collection` | `resolved` | `intake_checks` writes S-02 (`received` to `parsing`); `parse` refuses a version that is not `parsing`, and checks 2 to 8 of ING §7.1.4 must not be skipped. This is how a `received` run always ended |
| `parsing` (intake already done: a redelivery, a version a retry moved) | `resolve_collection` (idempotent), `parse`, `chunk` | `chunked` | `enrich` writes the `profile` block that `embed_store` demands; running `embed_store` on an unenriched set is a `ValueError`, which the wrapper turns into `Unclassified`, then the hold `unclassified`, then, after a day, a `stage_failure` quarantine of a good document |

`chunked` means the IR and the chunk set are in the working bucket and the version is still `parsing`: **it is not indexed.** `indexed` is the end of a run that has gone through every step (`embed_store`, then the cancel and supersede of §6.1's last loop), reachable once both missing functions exist; the code after `embed_store` is run today only by a scripted workflow (`tests/workflow/test_ingest_pipeline.py`, LI-15, no real twin). When `intake_checks` and `enrich` land they join `BUILT` behind a patch (§5.5), and `resolved` and `chunked` stop being ends. Nothing deploys these workers before that.

A step hands the next one an object key: `parse`'s `Outcome.ref` (the IR) goes to `chunk`, `chunk`'s to `embed_store`; both are carried in the `Continuation` across a continue-as-new, so a hold on `chunk` that continues as new does not parse again. `parse` is scheduled with the budget of IWA-10 and `WAIT_CANCELLATION_COMPLETED`; a timeout on every attempt, or the budget, is the quarantine `parse_timeout` / `stage_timeout` (IWH-5). The patch is `ingest-parse-chunk` (§5.5): only a `parsing` start needs it, since `received` runs the same commands as before.

### 6.2 `ReindexVersionWorkflow`

**Input:** `ReindexInput`. **Queue:** `llm-ingestion`. **Id:** `ingest:{document_version_id}:{attempt}`, `attempt` ≥ 1.

I-1 has written the `reindex_request` and left the version `quarantined`; the move to `parsing` (S-06) is `prepare_reindex`, the workflow's first step (ING §10.1, I-1). A redelivery therefore finds the version `quarantined` or already `parsing`, and the workflow accepts both. The workflow:

```text
run(input):
    s = control version_state(version)
    if s is gone                        -> end quietly ("gone")
    if s.state not in {quarantined, parsing} -> end quietly ("not_mine")
    plan = control prepare_reindex(version, request)      # keep a live IR, or parse again (ING §4.6: IR expires after 180 days)
    continue as IngestVersionWorkflow's step loop from "parse"
    # on any end, the engine marks the reindex_request done or failed (ING J4 is the backstop)
```

A role correction never starts this workflow (ING ST-6, §10.2). A live `indexed` version is never re-run (ING §10.1).

**As built (22 December 2026; the build agent's edit).** After `prepare_reindex` the version is `parsing` (S-06), so the retry runs the steps from `parse` that the engine has: `parse` and `chunk`, and ends `chunked` before `enrich` (§6.1, the same rule and the same ends). A retry recorded before the steps were wrapped ended `planned`; the name stays for those histories and the patch is `reindex-parse-chunk`. **`keep_ir` is read and not used:** no engine function returns the key of an IR already written, and `parse` is idempotent (the IR is content-addressed, finished OCR pages come from the cache), so parsing again is the retry whatever the plan says (IOQ-32).

### 6.3 `EraseScopeWorkflow`

**Input:** `EraseInput`. **Queue:** `llm-ingestion-erase`. **Id:** `erase:{scope}:{target_id}`. The consumer has already written the tombstone or marker and the ledger intent in S3 before starting it (ING INT-13).

```text
run(input):
    if workflow_id != "erase:" + scope + ":" + target_id -> end ("refused"), alert    # IWE-2: the id is the input
    if scope == tenant:
        run_erase(read_placement)                         # C-I2 per collection, saved in the ledger BEFORE the soak (ING §8.4)
        sleep_until(input.not_before)                     # the soak: tenant.purge_soak_days (ING ID-26), computed by the consumer
    gate()                                                # EA-8, for every scope (IWE-1)

    passes_clean = 0
    loop:                                                  # one pass for a document; a quiescence loop for a tenant (ING §8.4 step 1)
        gate()                                             # again before every destructive pass (IWE-3)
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

gate():
    d = control erase_should_proceed(scope, target)        # EA-8: the ledger intent or tombstone, the registry, IAM I-17 for a tenant (ING ID-38)
    if d is wait:                                          # IAM answered 200: its 600 s cache must expire first
        sleep(d.seconds); d = control erase_should_proceed(scope, target)
        if d is wait                   -> d = refuse       # a second 200: the tenant still exists in IAM
    if d is not proceed:                                   # fail closed: abandon, refuse, hold, gone, error or any unknown kind
        end ("abandoned" | "refused" | "held"), alert      # nothing is deleted; a tenant stays refused (ING ID-38)
```

| # | Rule |
|---|---|
| IWE-1 | **Every erase scope asks the engine before it deletes** (`erase_should_proceed`, EA-8). For a document version or a tender, `proceed` means an open ledger intent or tombstone exists for exactly this tenant, scope and target, and the ledger entry's tenant is the input's tenant. For a tenant it also means the registry still says `purging` and IAM has answered `404` with `TENANT_NOT_FOUND`. Anything that is not `proceed` ends the workflow without a delete: the gate fails closed on `abandon`, `refuse`, `hold`, `gone`, an error and any kind it does not know. The ends are `abandoned` (`abandon`, `gone`), `held` (`hold`) and `refused` (everything else). The engine's `refuse` carries one code: `iam_unreachable` (IAM gave no answer), `iam_denied` (`401` or `403`), `iam_error` (any other answer that is not `404` with `TENANT_NOT_FOUND`: a `5xx`, another `404`) or `iam_not_configured` (no `IAM_BASE_URL`). They are listed in the Ingestion Service LLD §22.4 (closed list); the workflow reads none of them and only counts the `code` label |
| IWE-2 | The workflow's own id must equal `erase:{scope}:{target_id}` of its input. An id that differs ends the workflow `refused`. Who may start a workflow is the cluster's rule (IOQ-2), so the workflow does not rely on it |
| IWE-3 | `erase_should_proceed` is asked again before every destructive pass of the quiescence loop, so a tenant that is reinstated, or an intent that is closed, mid-loop stops the deletes at the next pass. The call is idempotent and cheap |

`run_erase` is the hold loop of §8.1 with one difference: **an erase never quarantines** (ING §9.2, INT-9). Exhausted attempts and holds wait and retry for as long as it takes; AL-8 pages when a document erase is older than its bound or a tenant erase reaches day 5 (ING §15.5). A tender erase also records the C-I6 intent inside `ledger_and_publish` (ING §8.3 step 5).

**As built (22 December 2026, engine 0.4.0).** A tenant run saves the placement (`read_placement`), sleeps until `not_before` (an input, never a clock read: `workflow.now()` against it), then the loop of the pseudocode. Each pass asks the gate, closes open work, reads the placement, runs `delete_points`, `delete_rows`, `delete_objects` and `delete_caches` (a document version also fences first), verifies the four stores, looks at open work again and verifies again. **A tenant pass counts as quiet only if it found nothing to close and every delete removed nothing, as the engine's `erase_tenant` counts it (ING §8.4 step 1, "two passes find nothing"): the pseudocode's "passes_clean += 1 when verify is zero" is looser and the Ingestion Service wins where they differ.** A count a step's answer leaves out is never zero. `ledger_and_publish` is called only after the quiet passes, with four zeros. A first `erase_should_proceed` is asked again each pass (the pseudocode's gate before the loop is the first of these). The code is behind the patch of §5.5.

**Engine 0.4.0's tenant hardening (22 December 2026; the build agent's edit).** The soak is the engine's clock now, counted from the ledger intent's `started_at` (`TENANT_PURGE_SOAK_DAYS`); `not_before` of the input only decides how long the workflow sleeps before it first asks, and a `not_before` of zero skips nothing. The gate answers `wait(seconds left, code="tenant_soak")` until the soak is out, and the workflow sleeps that long and asks again **as often as it is told: only IAM's `wait` (no code) counts toward the refusal after the second** (`decide_gate`; the wrapper keeps the one code `tenant_soak` and drops any other, so an unknown wait counts as IAM's and fails closed). A tenant with no ledger intent is `abandon`. A delete step the engine refuses for a tenant that is no longer purging (its `ValueError`) reaches the workflow as the hold `unclassified`, which no retry cures: **a tenant erase asks the gate again after any step that ends in that hold, and ends on its answer** (`abandoned` when the registry reverted, `refused` when IAM now says no), deleting nothing more (patch `erase-tenant-regate`). A zero `PlacementRead` is not an end: it means the registry did not say `purging` at that moment, and the gate that follows decides.

**An erase records no hold** (*decided with the report; built*). The fence purges a document version's row and a tender has none, so `EraseScopeWorkflow` calls neither `record_hold` nor `release_hold` (both stay registered on the erase control queue, unused by this workflow today). What it waits on shows as `hold_waits_total` with the stage `erase` (§14.1) and as AL-8. **A gate that answers `hold` ends the run `held`**, with nothing deleted; the end is counted as `held` in `workflow_ends_total` (§14.1), not as `refused`.

**The IAM check (ING ID-38; confirmed by the owner on 17 December 2026, IOQ-15).** After the soak the engine asks IAM I-17 (`plan-context`) with the system identity IAM admits for the erase worker. `404` with code `TENANT_NOT_FOUND` (the tenant is gone) proceeds; a `404` with another code is a refusal. `200` means IAM still knows the tenant: wait out IAM's 600 s cache and ask once more. Still `200`, a timeout, `5xx`, `401` or `403` is `refuse`: the workflow ends `refused`, deletes nothing and alerts, and the tenant stays refused by the registry. Nothing restarts a refused erase by itself: J8 replays the ledger only after a restore (ING §13.4). A redelivered purge event or an operator's restart through the Ingestion Service starts `erase:tenant:{id}` again, which the id policy allows (§5.2, ING ID-34), and AL-8 pages on day 5 of R&G's 7-day soak (ING §8.4 step 6). A timeout or `5xx` refuses at once, with no retry (decided 17 December 2026, IOQ-15, LI-17).

| Scope | Passes | Publishes | Source |
|---|---|---|---|
| `document_version` | one, then the second verify | `DocumentPurged` per collection the version was in, none if it never had one | ING §8.2 |
| `tender` | one, then the second verify | nothing (E-1) | ING §8.3 |
| `tenant` | until two consecutive clean passes, after the soak and the IAM check; reference collections excluded by the engine | nothing; `tenant_registry` set to `purged` | ING §8.4, ID-38 |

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
    run_step(source_delete)                                # on the erase queue (ING ID-43); compares per-version counts, deletes only if all match (ING §10.3 step 6)
    end ("source_deleted")
```

The deadline is `promotion.report_deadline_s` (64,800 s, below R&G's 86,400 s, ING §16), passed in the input by I-6 so the workflow stays deterministic. A purge of the tender cancels this workflow first (ING §8.3 step 1, §6.3 here).

**Status.** R&G confirmed in writing on 15 December 2026 that C-I7, C-I8 and C-I10 are not needed at launch (R&G LLD rev 2.202 onward, §13.5 and OQ-41, "deferred with promotion"; at launch only C-I1's `tender_restricted` input and R&G's `TenderRestricted` consumer still run). So this workflow is designed and **not built** until the Lead asks for promotion (ING D-7, ID-43). It stays in the document so that its names are fixed before any history exists (IWV-2).

### 6.5 One document, end to end

```mermaid
stateDiagram-v2
    [*] --> Admit: start ingest:{dvid}:0
    Admit --> Admit: wait (admission)
    Admit --> Resolve
    Resolve --> Resolve: hold (frozen, 5xx)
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
| `parse` | counts only: `pages_total`, `pages_done`, `ocr_pages_done` (the engine beats them when the OCR lane begins and as it goes; before that the background beat sends `{}`) | IR is content-addressed; OCR pages cached (ING §7.3) | §7.3. Returns the IR's key as `ref` and the counts of `Parsed`. Built in `activities/ingest.py` |
| `chunk`, `enrich` | counts only (`blocks`) | Pure functions of their inputs (ING §7.4, §7.5) | `chunk` is built (`ref` is the chunk set's key); `enrich` is not |
| `embed_store` | `batches_done`, `batches` | Primary key and point id overwrite (ING §7.7) | Returns `cancel_ids` (EA-7) as `ids`, each matched to `ingest:{uuid}:{n}`. Built; the workflow never runs it until `enrich` exists (§6.1). A shutdown mid-store is the engine's `Cancelled`; the wrapper makes it the retryable `Interrupted` unless the activity was itself cancelled (IOQ-33) |
| `quarantine_version` | rows removed | A second call for the same attempt returns the same `quarantine` outcome with the count `already` = 1 (EA-1; *decided with the report*): the version is quarantined, by this call or an earlier one | Called only by a workflow; never for an erase |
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
| Heartbeat | The background task beats every 20 s (IWA-3) and Temporal's worker sends a beat on at most every 48 s (0.8 × 60 s, IWA-11); the heartbeat details hold pages done and pages total |
| Cancellation | A cancelled heartbeat sets `stop`; the engine finishes the current page, aborts any upload of a half-written IR and raises `Cancelled` (ING WK-4) |
| Shutdown | On `SIGTERM` the worker sets `stop` on the running parse; the engine ends at the next page boundary with a retryable `Interrupted`; the attempt resumes on another pod from the OCR cache (ING §17.3). The grace period is `WORKER_SHUTDOWN_GRACE_SECONDS` (§12.4) |
| Integrity | Nothing derived from the bytes is committed before the size and SHA-256 check at the end of the stream (ING §7.3 Integrity gate). A mismatch returns `quarantine` |
| Timeout | Start-to-close `PARSE_START_TO_CLOSE_SECONDS` per attempt, three attempts, all inside one `PARSE_SCHEDULE_TO_CLOSE_SECONDS` budget (IWA-10); then `quarantine_version(parse_timeout, parse, cause=stage_timeout)` (IWH-5) |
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
                if timeout -> return control quarantine_version(timeout_reason(step), step, cause=stage_timeout)   # IWH-5
                r = Outcome(hold, "retries_exhausted")                                                  # IWH-2
        if r.kind != hold:
            if n > 0: control release_hold(version)
            return r
        if n == 0: control record_hold(version, r.code); hold_started = now
        if not exempt(r.code) and now - hold_started > HOLD_LIVENESS_BOUND_SECONDS:
            return control quarantine_version(liveness_reason(step), step, cause=liveness_cause(step))   # IWH-3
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
| IWH-4 | **Exempt holds** (`collection_frozen`, `key_access_denied`, and `tenant_collection_unresolved` on a row that already carries it, which is no longer raised, ING §22.3) never reach the liveness bound and alert instead (ING ST-2, AL-2). **Admission waits** are neither a hold for the liveness bound nor active time (ING ST-2, ID-23) |
| IWH-5 | A step whose activity times out on every attempt is quarantined with the stage's timeout: `parse_timeout` / `stage_timeout` for `parse`; `stage_failure` / `stage_timeout` otherwise (ING §22.2). A timeout is not a hold: the dependency answered nothing for longer than the step may take |
| IWH-6 | **The workflow bound** (`WORKFLOW_ACTIVE_BOUND_SECONDS`, 14,400 s, ING `workflow.bound_s`) counts active time only: time since start minus holds and admission waits (ING J1). Past it the workflow quarantines with a triple the engine's registry accepts at the step it is in: `parse_timeout` / `workflow_timeout` at `parse`, and `stage_failure` / `stage_timeout` at any other step. **Checked by running the engine's `classify`:** `parse_timeout` with `workflow_timeout` at stage `embed`, `store` or `chunk` is not in the registry (ING §22.2 allows it at `parse` only), so it would be stored as `stage_failure` / `unclassified` and alert. ING J1 names no reason or stage for the same bound; whether ING §22.2 should allow `workflow_timeout` at every stage is IOQ-26 |
| IWH-7 | The dependency pause and the global hold budget (ING §13.3 (2), (3)) live in the engine: a paused dependency answers `Hold("dependency_paused")` at once without calling out. The workflow treats it like any hold |
| IWH-8 | Every wake re-reads the row (EA-3). A version purged, superseded or erased while held ends the workflow quietly |
| IWH-9 | The numbers in IWH-1, IWH-3 and IWH-6 are code constants in `tuning.py` (IWT-3) and **must equal** the Ingestion Service's settings of the same meaning, because J1 applies the service's values. A contract test reads both (§17.4) |

### 8.2 What each hold code means here

| Hold code (from the engine) | Exempt from the liveness bound | Typical stage | Alert |
|---|---|---|---|
| `collection_frozen` | yes | `resolve_collection` | AL-2 after a long hold |
| `tenant_collection_unresolved` | yes | none: **no longer raised** (ING §22.3, §7.2); a row already held with it is treated as exempt until it clears | AL-2 at once |
| `admission` | yes (ING ID-23; *decided with the report*: exempt) | before the first stage. The engine's `admit_version` records it; the workflow's hold loop never does (§8.3) | none |
| `rg_unavailable`, `scope_store_unavailable` | no | `resolve_collection`, `embed_store` | AL-2 |
| `key_service_unavailable`, `source_throttled` | no | `intake_checks`, `parse` | AL-2. A refused credential is not this hold but `key_access_denied`, below. The key-service client already classifies a `401` or `403` as `UnwrapUnavailable("access_denied")`, never as a bad document, and marks it not retryable inside one call. **Since engine 0.4.0 `parse` consumes it** (the decrypt is inside it, through Platform's library: `engine_unavailable` and `timeout` are `key_service_unavailable`, `access_denied` is `key_access_denied`, a key that is gone is the quarantine `source_decrypt_failed`; each run on the stack's OpenBao in `test_ingest_stages_real_engine.py`), and `intake_checks`, which would consume it too, is not built. The mapping to a hold is in line with ING §7.1.4 ("a key service outage is a hold, never a quarantine"). A refused credential is the exempt hold `key_access_denied` (IOQ-16, decided 17 December 2026), so a Platform kill-switch (PEL §10.1) never quarantines a document as `hold_timeout` |
| `key_access_denied` | yes | `intake_checks`, `parse` | AL-2 at once. **Decided 17 December 2026 (IOQ-16):** the key service refused the credential (a Platform kill-switch, a policy edit, an expired entitlement). The document waits and alerts, is never quarantined as `hold_timeout`, and resumes when access returns or an operator releases it. Platform's library says `access_denied` is park and alert, never redeliver. The 17th code of the closed list; ING §22.3 is amended in the same change. **Built so far:** the hold code, its exemption and its unit test, in Ingestion Service pull request #3 (open, not merged), and, in engine 0.4.0 (working tree), the stage that raises it: `parse`, which `IngestVersionWorkflow` runs for a `parsing` version (§6.1). Against the stack's OpenBao a real token with no transit grant makes `parse` answer `key_access_denied`, and the workflow waits on it exempt and a cancel ends it with nothing written. **Not built:** `intake_checks` |
| `ocr_unavailable`, `gateway_quota`, `residency_capacity` | no | `parse`, `embed_store` | AL-2 (ING EM-6) |
| `profile_unavailable` | no | `intake_checks`, `enrich` | AL-2 |
| `qdrant_unavailable`, `database_unavailable` | no | `embed_store` | AL-2 |
| `dependency_paused` | no | any | AL-2 |
| `retries_exhausted`, `unclassified` | no | any | `unclassified` alerts at once (ING §9.2) |

The list is closed and lives in ING §22.3 (ID-36), which holds 17 codes since 17 December 2026 (`key_access_denied`: the code is in Ingestion Service pull request #3, open; the stage that records it is not built); `source_throttled` is distinct from the quarantine cause `source_unavailable`. A code the workers do not know is treated as non-exempt and is recorded and counted as `unclassified`, which alerts at once (*decided with the report*: there is no separate code `hold_unknown_code`; the wrappers close the list first, IWB-9, and the workflow closes it a second time).

### 8.3 Admission waits

ING ID-23 limits each tenant to `admit.tenant_parsing_max` concurrent `parsing` versions and a cap of queued scanned pages, and starts waiting versions in arrival order within the tenant; the round-robin across tenants is deferred (ING §17.3), so the cap is the fairness mechanism. The workflow asks `admit_version` (EA-4) before resolving; on `wait(seconds)` it sleeps and asks again. The engine records `hold_reason = admission` and owns the cap, so fairness lives in one place (the database) and survives a worker restart. *LLD decision, LI-5.* Using the Worker Pool's `TenantSlots` workflow instead is rejected: PAT says to copy the idea, not the mechanism, because its bottleneck (Gateway calls per section) is not parsing (ING OQ-36).

### 8.4 Being cancelled

An `IngestVersionWorkflow`, `ReindexVersionWorkflow` or `PromotionCopyWorkflow` is cancelled by an `EraseScopeWorkflow` (a purge), by a higher version's `IngestVersionWorkflow` (a supersession, EA-7), or by an operator (§14.7).

| # | Rule |
|---|---|
| IWC-1 | A cancellation reaches a running activity in the heartbeat that Temporal's worker next sends (within 0.8 × the heartbeat timeout: ≤ 24 s for `intake_checks`, ≤ 48 s for `parse`, `chunk`, `enrich` and `embed_store`, IWA-11) and a sleeping workflow at once. The engine stops at the next page or batch boundary (EA-9) |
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
| IWC-6 | **Nothing is erased, fenced or superseded before every id is closed.** The order is this workflow's: the engine's erase steps do not check for an open ingest workflow themselves (Ingestion Service LLD OQ-54), so the cancel-and-wait of §6.3 is the only guard. An erase or a supersession waits as long as it takes; the AL-6 metric is emitted at the first timeout and AL-6 pages when the cumulative wait for the acknowledgement passes 10 minutes (ING AL-6, ID-35) |
| IWC-7 | `CANCEL_ACK_TIMEOUT_SECONDS` is 60 (ING `cancel.ack_timeout_s`). A healthy heartbeating activity acknowledges within 0.8 × its heartbeat timeout (24 s or 48 s, IWA-11) plus the time the engine takes to reach its next boundary, so 60 s leaves at least 12 s for that; `resolve_collection` does not heartbeat and ends on its own within its 60 s. A cancel that is not acknowledged in time is sent again and counted (`cancel_ack_timeouts_total`, AL-6): `await_closed` answers `wait` with the code `ack_timeout`, and only `ok` with the code `closed` counts as closed (IWC-8). A dead worker's activity is closed by its heartbeat timeout (30 s or 60 s), after which the workflow processes the cancel (this needs `WAIT_CANCELLATION_COMPLETED`, IWA-11). `await_closed` itself runs under a 90 s start-to-close (§5.6) |
| IWC-8 | A workflow id that does not exist (an RPC `NOT_FOUND`) is closed; so is a closed status. Any other `describe` error (permission denied, unavailable, a wrong namespace) is raised and is never read as closed, so the erase keeps waiting (§8.5). A cancel never starts a workflow |
| IWC-9 | An erase that is itself cancelled (an operator) ends without fencing; the purge consumer's ledger intent stays open and AL-8 pages, so a cancelled erase is never silent |

### 8.6 The row is the truth

Every workflow reads the version's or the job's row before it acts after a wait, and ends quietly when the row says the work is gone or owned by someone else (EA-3, EA-6). A lost workflow is restarted from its row by the Ingestion Service's J2 under the same id (ING §13.4, §17.8 Temporal loss). No state lives only in Temporal.

---
## 9. Data Access and Write Authority

### 9.1 The database role

The engine runs inside the worker pods as **`ing_activity`**, the activity-scoped role of ING §4.1 (HLD §5.4a, line 827: "under its own database role"; R&G's workers use `rag_activity` in the same way). It has no `BYPASSRLS` (ING ID-12) and binds the tenant inside each transaction (ING RLS-1). The workers hold the connection string and nothing else.

*LLD decision, LI-6 (decided by the owner on 17 December 2026; Platform to confirm).* **One login per deployment**, both members of `ing_activity`: `ing_activity_ingest` and `ing_activity_erase`. A login per deployment lets Platform rotate, audit and revoke each on its own and lets a later grant split narrow the erase login to deletes and the ingest login to writes (IOQ-4). Both connect through PgBouncer in transaction mode; the engine's start-up probe refuses to start on a session-wide tenant setting (ING RLS-3).

### 9.2 Transactions

Every transaction is the engine's (ING §4.4, §7.7, §8). The workers never open one, never hold one across an activity, and never retry inside one. An activity that is cancelled mid-transaction leaves it to roll back (IWA-5).

### 9.3 Stores each deployment reaches

| Store | Ingest worker | Erase worker | Through |
|---|---|---|---|
| Postgres `llm_corpus`, schema `ingestion` | read, write (rows hidden, then committed; ING §7.7) | read, delete, fence (ING §8) | engine, `ing_activity_*` |
| Qdrant | upsert, set payload, count, **delete by explicit point id inside a version that has not completed its store** (ING WK-10, ID-32) | delete (by filter, built from the saved placement), count | engine, vendored `corpusscope` (ING §3.1). The placement is read from the ledger row by the engine, which builds the filter; no activity argument is a scope token (ING ID-41) |
| S3 source objects (Tender's) | **read by version** | none | engine; IRSA (§13.5) |
| S3 `{tenant_id}/ingestion/` (IR, OCR cache) | read, write | list versions, delete every version and marker | engine; IRSA |
| S3 ledger bucket (Object Lock) | none | write | engine; IRSA (ING §8.6) |
| Valkey `{tenant_id}:` keys | read, write (profile cache, parse-lane flags, dependency pause) | delete (caches) | engine |
| Key service (OpenBao transit, **decrypt only**) | **unwrap**: `POST transit/decrypt/<key>` with the binding as context: today Tender's encoding of the envelope's tenant, the table `document_version` and the key row id (the last segment of `object_key`), later Platform's `pe1:<tenant>:<table>:<row>` (§13.5, IOQ-21, IOQ-23); the key name is an engine setting (§13.5) | **none** | engine, plain `httpx` (ING DEP-2; PEL's rule that a key-service call carries no identity headers); the Platform Python library replaces the client later |
| Model Gateway (`embed`, OCR) | call | none | engine |
| R&G internal routes | C-I1, C-I2 (the store's status read), C-I4; C-I8 later, with promotion | C-I2, C-I6 | engine (ING §17.2, §7.7) |
| IAM I-17 (`plan-context`) | none | tenant purge only, after the soak (ING ID-38) | engine; IAM admits the erase ServiceAccount and pod label |
| Domain Profile Service | read pinned profile | none | engine |
| Temporal | poll; cancel via workflow command; `describe` (`await_closed`) | the same | Temporal SDK |

The erase worker never holds the right to unwrap a key or read a source document. The ingest worker never deletes object versions or writes the ledger (§13.5); its only deletes are Qdrant points by point id for its own unfinished versions (ING WK-10).

---

## 10. Events

The workers publish **no events of their own** and consume none.

| What | Where it happens |
|---|---|
| `DocumentReceived`, `DocumentQuarantined`, `DocumentSuperseded`, `DocumentIndexed`, `DocumentPurged` | Written by the engine into the outbox (through `eventcommon`, IWD-9), in the transaction of the state change (ING INT-1, §11.3), inside an activity running here |
| `DocumentVisibilityChanged` (the sixth event, which replaces the C-I6 call once R&G's consumer runs) | Written in the transaction of any change of visibility. The hide, restore and role-change paths run in the Ingestion Service (ING §6.5); a step run here writes it only when it changes a version's visibility |
| Publishing to SNS | The Ingestion Service's outbox relay, in its own process (ING §17.2). The worker pods run no relay |
| Consuming Tender and IAM events | The Ingestion Service (ING §11.4) |
| Browser or progress events | None (ING ID-17). The Worker Pool answered its I-2 on 15 December 2026 (WPL rev 0.24): the Workflow Stream Gateway's routing file lists no Ingestion section, so none of our events would reach a browser |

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

A promotion's `copy_pass` takes an ingest slot for its duration. Promotions are rare (a tender restricted after documents exist) and are *out of launch* (ING D-7, unless R&G confirms they are needed); if one is running during a burst it costs one of ten slots. R&G confirmed in writing that promotion is not needed at launch (§6.4), so a queue of its own for it is deferred with promotion (IOQ-6, closed).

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
| Key service refuses the credential (a Platform kill-switch, an expired entitlement, a policy edit) | The client classifies `401` and `403` as `access_denied`, not as a bad document; the stage that maps it is not built. **Decided 17 December 2026 (IOQ-16):** `Hold("key_access_denied")`, an exempt hold of its own: in-flight documents wait and alert at once, are never quarantined as `hold_timeout`, and resume when access returns or an operator releases them. Not built |
| IAM does not answer `404` at a tenant purge | The tenant erase ends `refused`, deletes nothing and alerts (§6.3, ING ID-38) |
| `parse` uses its whole `schedule_to_close` budget | No further attempt starts; `quarantine_version(parse_timeout, parse, cause=stage_timeout)` (IWA-10, IWH-5) |
| A database restore (`DR_MODE`) while workflows are open | See §16.7: both worker deployments are stopped for the restore, the erase deployment returns first for the ledger replay and the ingest deployment after it; Temporal keeps every open workflow and the activities retry afterwards |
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
| IWS-8 | **Payload codec**: AES-256-GCM, key id as associated data, key from a mounted file, `KeyProvider` port (WPL ADR-0002, copied per PAT). **The codec server is not copied:** the Worker Pool's ADR says it is "not built". A codec server behind single sign-on would let an operator read a history without the key leaving the platform; it is a request to Platform, not something this repository builds (IOQ-5). Custody of the key is Platform's |
| IWS-9 | **Canary test.** A canary string is planted in a fixture document's bytes, in its parsed text, in a data key returned by the key service and in a raised engine error, and every recorded history, heartbeat detail, log line and span is scanned for it. The build fails if it appears. PAT: "Ingestion's histories carry more sensitive content than R&G's", so the scan covers document bytes and parsed text, not only prompts. A UUID planted in the workflow input is scanned for in logs, spans and metric labels in the same way (IWD-6) |
| IWS-10 | Replay histories are recorded in CI, never on a developer machine, or their paths are scrubbed (PAT: one of the Worker Pool's histories leaked a local path) |
| IWS-11 | The codec encrypts payloads only. Workflow ids (`ingest:{dvid}:n`, `erase:{scope}:{id}`) and the search attributes `TenantId`, `HoldReason` and `IngestKind` are visible to anyone who can read the namespace. They hold ids and closed codes, never content; an operator command builds a visibility query only from a code of the closed hold list or a canonical UUID (§14.7) |
| IWS-12 | **A pod holds only its own role's credentials.** The chart gives each role its own Temporal certificate secret and its own payload-codec key (the key id is associated data). The worker refuses to start if `WORKER_ROLE=erase` and `OPENBAO_ADDR`, `OPENBAO_CA_FILE`, `OPENBAO_AUTH_ROLE` or `OPENBAO_TOKEN_FILE` is set (the key service is OpenBao's transit, read through Platform's library since engine 0.4.0; the library's own names; `TRANSIT_MOUNT` and the key template have defaults and are not credentials), or if `WORKER_ROLE=ingest` and `IAM_BASE_URL` or `LEDGER_BUCKET` is set. `test_chart` fails if a role mounts the other's secret. Temporal's authorizer works per namespace, so it cannot stop an ingest certificate from polling an erase queue: IWQ-2 and these credentials are the only guard |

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
| Key service | OpenBao transit **decrypt only**, context = the binding of tenant, table `document_version` and key row id (ING §14.3; Tender's encoding today, Platform's `pe1:` after adoption, IOQ-23). Platform's design (PEL, PE-OQ-11): one explicit path `transit/decrypt/tender-document-<tenant>` per tenant with Ingestion turned on, never a wildcard, nothing on the erasure or sealing keys; access is added on enablement and removed on disablement or `TenantMembershipsPurged`, reconciled every 15 minutes, and a kill-switch runbook removes all of it in under 5 minutes | none |
| Database | `ing_activity_ingest` | `ing_activity_erase` |
| Egress | Temporal, PgBouncer, Valkey, Qdrant, S3, the key service, the Gateway, R&G (C-I1, C-I2, C-I4), the Domain Profile Service | Temporal, PgBouncer, Valkey, Qdrant, S3, R&G (C-I2, C-I6), **IAM** (I-17) |
| Ingress | `/health`, `/ready`, `/metrics` scraping only | the same |

All values are Platform's to provision (ING OQ-2, OQ-9); the names here are the request. **NetworkPolicy default (decided with the report):** egress is closed except DNS (port 53) until Platform names its peers' labels (ING OQ-16). The chart's `networkPolicy.egress.ingest` and `networkPolicy.egress.erase` lists hold the rules and are empty by default; no rule is guessed. The Egress row above is the request to Platform, not a rule. Admission of these ServiceAccounts by R&G's internal routes, IAM and the Domain Profile Service is by ServiceAccount **and** pod label, never by namespace alone (ING ID-37, §17.2; IAM's PR #84 names `llm-ingestion-workers` and `llm-ingestion-workers-erase` as proposals until Platform confirms; ING OQ-16).

**Key service, in detail.**

- **The key name is open between two teams.** Platform's LLD grants `tender-document-<tenant>` (a key per purpose: documents), while Tender's reply of 15 December 2026 (B1) wraps with `tender-erasure-<tenant>`. The engine has the name as a setting, `KEY_SERVICE_KEY_NAME` (its default is Tender's `tender-erasure-{tenant_id}`; production sets it once the two agree). **Checked 17 December 2026 on the local OpenBao:** Tender's test key, restored under `tender-document-<tenant>`, unwraps all three known-answer objects exactly as under `tender-erasure-<tenant>`, and a wrapped key given another object's row context is refused; so only the name differs, and the engine needs nothing but the setting; what Tender still has to change is IOQ-23, so this document is unaffected, but production access cannot start until Platform and Tender agree. Platform decided on 15 December (PE-D-8) that Ingestion gets decrypt-only on the document key and none on `tender-erasure-*`, so Tender has to wrap document objects under the document key (ING `docs/open-items/platform.md`, P5 and its "What Platform decided").
- **Production decrypt access waits for Platform Security's eight criteria (PE-OQ-11)**, among them an entitlement-removal test (`403` within 15 minutes), the audit trail below and the kill-switch runbook. Entitlement here means the tenant has Ingestion turned on; the source of that fact for Ingestion is not named by Platform (ING `docs/open-items/platform.md`, review finding 7). Ingestion consumes only Tender's queue and IAM's purge queue today, so it would need a new subscription and a tenant state.
- **One audit line per decrypt (PE-OQ-19).** The engine writes a `key_unwrap` line (tenant, document version, key row id, purpose, key version, outcome, correlation id; never key material or a token) through `fastapicommon` in the ingest pod. The erase pod never unwraps, so it writes none.
- **The daily archive and digest (PE-OQ-19) have no process yet.** Platform says "Ingestion writes, once a day, per tenant, an archive of that day's `key_unwrap` lines and a digest to the Object Lock bucket", retention 3, 5 or 7 years by plan (7 if unknown). It does not say which process. The position here is that it is **not a workflow and not in the workers**: it reads the central log or an audit table, must run when Temporal is down, and needs no engine function. A service sweep (J9, proposed) is the natural home; ING decides (IOQ-14).
- **The client.** Platform's Python library `platform-encryption-py` now exists (checked 17 December 2026: a public repository, version `0.1.0rc1`, no release tag, release gates pending, IOQ-22). It is synchronous, so the engine calls it with `asyncio.to_thread`. It takes only the document key (`Purpose.DOCUMENTS`; a call for the erasure key raises before any network call), logs in with a Kubernetes-auth role and a fresh service-account JWT, and splits batches above 128 items. `envelope.unwrap` needs the binding (tenant, purpose, table, row) and the wrapped key from the authenticated event; `envelope.Reader` verifies size, part count and SHA-256 before it releases the last part. Its errors are routed by `errors.retryable()`: true only for `engine_unavailable` and `timeout`; `access_denied` is park and alert (IOQ-16). The engine's key client is plain `httpx` today, by Platform's rule that a key-service call carries no identity headers; the library replaces it behind the engine's `KeyService` port once it is tagged (IOQ-22). The binding's row is the key row id of `object_key`: the original's for a duplicate (IOQ-21, closed on Platform's LLD §4.4, §4.6 and §8.4).

### 13.6 Supply chain

The image is built from the locked set with the base pinned by digest, scanned (Trivy, `pip-audit`), signed and published with a software bill of materials, with the six checks the `protect-main-branch` ruleset requires on this repository (`Build image (cache)`, `Trivy CVE scan`, `Smoke tests`, `Validate / Quality / quality`, `PR summary`, `Validate / Test / test`) and one approving review with code-owner review. PAT listed four; R&G corrected it after checking its own repository's ruleset. A seventh job, `Validate / Dependencies` (OWASP Dependency-Check, as in `llm-ingestion`), runs but is not yet a required check. Every GitHub Action is pinned by commit SHA, `uv.lock` records the engine's git revision, and CI runs `--locked` and checks that the pinned tag peels to that revision (an annotated tag can be moved). The engine wheel brings the parser libraries; the licence check of ING §7.3 (no AGPL or restricted weights until Legal clears them) runs on the workers' lockfile too, because the image is what ships them.

---

## 14. Observability

### 14.1 Metrics

Names are `llm_ingestion_workers_<metric>`, the service's own prefix (PAT: never `llm_workers_*`), through `fastapicommon` with domain `llm` (ING §15.2). The Temporal SDK's own metrics are exposed on a second port (9464), as in `llm-retrieval-generation-workers`.

| Metric | Type | Labels | Feeds |
|---|---|---|---|
| `activity_duration_seconds` | histogram | `activity`, `outcome` | stage duration by stage (ING §15.2) |
| `activity_outcomes_total` | counter | `activity`, `kind` (`ok`, `hold`, `quarantine`, `gone`, `wait`, `refuse`, `error`), `code` | AL-3 |
| `hold_waits_total` | counter | `code`, `stage` | AL-2 |
| `hold_wait_seconds` | histogram | `code` | AL-2 |
| `admission_waits_total` | counter | none | ID-23 queue-wait SLI |
| `workflow_ends_total` | counter | `workflow`, `end` (`indexed`, `quarantined`, `gone`, `cancelled`, `erased`, `abandoned`, `refused`, `held`, `failed`) | SLI 2 |
| `cancel_ack_seconds` | histogram | `workflow` | AL-6 |
| `cancel_ack_timeouts_total` | counter | `workflow` | AL-6 |
| `gone_total` | counter | `workflow` | principle 8 |
| `parse_pages_total` | counter | `lane`, `outcome` | ING §15.3 lanes |
| `continue_as_new_total` | counter | `workflow` | §5.7 |
| `erase_passes_total` | counter | `scope`, `clean` | AL-8 |
| `slots_in_use` | gauge | `queue` | §16.3 |
| `engine_info` | gauge (1) | `engine_version` | rollout |

**Tiers under the Enterprise Platform Observability Standard (checked on 17 December 2026 against the registry inside `platform-fastapicommon` 0.9.x, 136 entries).** All 14 metrics above are **Tier 3** (`<domain>_<service>_<metric>`, here `llm_ingestion_workers_*`). *Tier 1 (`platform_*`):* the workers register none themselves; the ops server's HTTP and build series come from `fastapicommon`, and the registry has no entry for an activity, a workflow, a hold, admission, a cancellation, parse pages, continue-as-new, an erase pass, a slot or an engine version. Two near names do not apply: `platform_retry_total` counts library retries, while an activity retry is Temporal's own telemetry (`temporal_*`), and `platform_message_processing_duration_seconds` is for event consumers, and an activity is not a message. `engine_info` carries the engine's version, which `platform_build_info` (the emitting service's own version) does not, so it stays Tier 3. **Checked, not assumed:** every row of the table was run through the registry's own `check_custom` under the identity `llm` / `llm-ingestion-workers`; 13 pass, and the first draft of `engine_info` was **refused** because its label `build_id` ends in `_id`, which the registry prohibits as unbounded. The label is removed: the build id is the image tag (IWV-5) and Temporal's Worker Versioning already shows it per deployment, so a metric label would add nothing. *Tier 2 (`llm_*`):* none is created here; one candidate, `activity_duration_seconds`, is IOQ-25 and needs the registry owners. *Never:* a name that carries a service name in a shared metric, a counter without `_total`, a histogram without `_seconds`, or a label outside the closed list of §14.2. The prefix is the embedding process's identity: the engine's own metric (`quarantine_total`, Ingestion Service LLD §15.2) registers as `llm_ingestion_workers_quarantine_total` in these workers, because the Ingestion Service's API process never builds the engine.

**How the central labels reach both endpoints.** `fastapicommon` adds `domain`, `service` and `environment` to the ops server's series by itself. It cannot reach the Temporal runtime, so the process builds the runtime with the same three values as `global_tags` (one function reads them for both endpoints, as `observability/setup.py` does in `llm-retrieval-generation-workers`); the metrics lint then checks that the labels are on every series of both scrapes, the SDK's own included. A workflow-side instrument may use only the labels of the closed list in §14.2: the code, not yet written, must raise on any other label name, as `_attrs` does in the R&G Workers.

**Where each metric is recorded (IWD-12).** *Workflow-side*, on `workflow.metric_meter()` and served on the Temporal runtime endpoint: `hold_waits_total`, `hold_wait_seconds`, `admission_waits_total`, `workflow_ends_total`, `cancel_ack_seconds`, `cancel_ack_timeouts_total`, `gone_total`, `continue_as_new_total`, `erase_passes_total`. *Activity- and process-side*, as `fastapicommon` collectors served by the ops server's `/metrics`: `activity_duration_seconds`, `activity_outcomes_total`, `parse_pages_total`, `slots_in_use`, `engine_info`.

**Scrape targets.** The pod therefore has two endpoints: the ops server (`/metrics`, port 8080) and the Temporal runtime (9464). The Worker Pool's chart exposes both as named ports and one PodMonitor with two endpoints (its option A; the alternatives are to relay one endpoint through the other, or to push with OTLP). This document follows option A. Whether Platform scrapes or takes OTLP is theirs to say (IOQ-20).

**Values the code uses (decided with the report).** `outcome` on `activity_duration_seconds` and `parse_pages_total` is one of `success`, `failure` or `error`, the one vocabulary of the registry: an activity's `ok` is `success`, its `error` is `error`, and every other kind (`hold`, `quarantine`, `gone`, `wait`, `refuse`) is `failure`; the detail stays on `activity_outcomes_total` as `kind` and `code`. For `workflow_ends_total`, `end` is the end the workflow returned, so an erase that the gate holds counts as `held` and not as `refused`. Today only `EraseScopeWorkflow` records it, with `workflow` = `erase` (the word, where `cancel_ack_seconds`, `gone_total` and `continue_as_new_total` use the type name `EraseScopeWorkflow`); the ingest and re-index workflows record no end yet.

### 14.2 Label rules

ING §15.3's rule applies as is (the list of allowed labels below is this document's own): no tenant, tender, document or version id in any label; labels only from the closed list of this table (`activity`, `outcome`, `kind`, `code`, `stage`, `workflow`, `end`, `queue`, `lane`, `scope`, `clean`, `engine_version`, and `reason` and `class` on the engine's own `quarantine_total`; adding one is a change to this document and passes `check_custom` first); content is never a label. `make metrics-lint` and ING CI-6 enforce it: the platform's `fastapicommon-metricslint check`, then `check --strict --allow-proposed-owner platform-gincommon` (strict about what the workers emit, not about the library's own proposals), run over **both** real scrapes (the ops server and the Temporal runtime), with the central labels `domain`, `service` and `environment` required on every series. `temporal_*` (the SDK's own telemetry) is not an exempt prefix in the registry, so the test pins it as the one named finding (IWD-12) and fails on anything else. The inventory of the registry the workers are pinned to is generated by `make metrics-inventory`, not written by hand.

### 14.3 Tracing

An interceptor starts a span per workflow task and per activity, with the `trace_id` and `correlation_id` from the input as the parent (ING §15.4), and propagates them to the engine's outbound calls. A span holds the `trace_id` and codes only, never a tenant, tender, document or version id.

### 14.4 Logs

Structured JSON through `fastapicommon`, carrying `trace_id`, `correlation_id`, the activity name and the outcome code. Never content, and never a tenant, tender, document, version or workflow id (ING SEC-1): Temporal's own UI finds a workflow by its id, and the `trace_id` ties a log line to it. The one line that names ids is the engine's `key_unwrap` audit line.

### 14.5 Alerts

The workers' metrics feed ING's alerts AL-1, AL-2, AL-3, AL-6 and AL-8 (ING §15.5, whose ids and meanings are unchanged in rev 0.13). The workers add six of their own (*design defaults*, set at the first integration run).

| # | Alert | Fires when | Severity | Runbook |
|---|---|---|---|---|
| IWAL-1 | Workflow task failures | any non-determinism error, or workflow-task failures above 1 % over 10 minutes | Page | RB-W1 |
| IWAL-2 | Queue not served | schedule-to-start p95 on a control queue above 30 s, or on a work queue above its bound, for 10 minutes | Ticket; Page past 30 minutes | RB-W3 |
| IWAL-3 | Certificate expiring | a Temporal client certificate expires in under 7 days | Ticket; Page under 24 hours | RB-W4 |
| IWAL-4 | Worker not polling | a deployment has no poller on a queue for 5 minutes | Page | RB-W3 |
| IWAL-5 | Parse memory | ingest pods OOM-killed more than 3 times in an hour | Ticket | RB-W6 |
| IWAL-6 | Tenant erase refused | any `workflow_ends_total{workflow="erase", end="refused"}`: IAM did not answer `404` after the soak (ING ID-38) | Ticket; Page when the tenant purge passes day 5 (AL-8) | RB-W8 |

### 14.6 Service-level objectives

The workers carry ING's SLIs (ING §15.1: 1a born-digital time, 1b scanned time reported only, 2 availability, 3 stuck) and add one of their own: **control-queue schedule-to-start p95 under 5 s** (*proposed*), because a quarantine or a hold write that waits defeats the control queue's purpose. Every SLO is not yet validated (ING §15.1).

### 14.7 Runbooks and operator tooling

Runbooks: ING RB-1 to RB-9 apply. The workers add, following the Worker Pool's topics (`llm-retrieval-generation-workers` `docs/runbooks/`; its runbooks are plain files with no ids, so the ids RB-W1 to RB-W10 are this document's own): RB-W1 non-determinism after a deploy, RB-W2 worker rollout and rollback, RB-W3 stuck queue, RB-W4 expiring certificate, RB-W5 lost workflow (restart through J2), RB-W6 parse memory, RB-W7 database restore (stop both deployments, bring the erase deployment up first for the ledger replay and the ingest deployment after it, §16.7), RB-W8 a refused tenant erase (check IAM, then start the erase again, §6.3), RB-W9 payload codec key rotation, RB-W10 a dependency outage (database, Qdrant, Gateway, key service: what holds and what to check). The Worker Pool keeps further runbooks (a disaster-recovery drill, a lost workflow, a purge during a run) that map onto RB-W7, RB-W5 and §8.5 here.

Operator commands (`operator/`, audited, each writes an audit record with ids only, ING SEC-17):

| Command | Does |
|---|---|
| `held --reason <code>` | Lists held workflows by the `HoldReason` search attribute |
| `cancel <workflow id>` | Cancels one ingest, re-index or promotion workflow; never an erase without a second confirmation |
| `restart --tenant <tenant id> <document_version_id>` | Starts `ingest:{version}:0` the way the Ingestion Service's starter does (same type, queue, input fields and reuse policy *allow duplicate failed only*; a test compares them on a real server). **It checks the version first** (the owner's decision of 22 December 2026): through the engine's `version_state`, under the tenant given, it refuses with nothing started when the tenant has no such version (another tenant's version looks absent, by row-level security), the version is not `received`, or its tombstone says `purged`. A workflow that ends `gone` or `not_mine` ends normally and so would use up the id `ingest:{version}:0`, after which the correct restart and J2 would answer "already started". *As built, a deviation:* the command starts the workflow itself and does not ask J2, which starts every due version of a tenant, not one; it needs a certificate the authorizer lets start workflows, which §13.4 says is the Ingestion Service's only; only attempt 0 is accepted (IOQ-29) |
| `replay-live [--hours 24] [--limit 50] [--show-ids]` | The nightly replay (§17.2): a random sample of closed runs of the pod's own role, read from Temporal and replayed with this build's workflow code and the role's codec key; the exit code is 1 when one no longer replays. Counts only unless `--show-ids`, which is for a terminal: the chart's CronJob never passes it, because a workflow id holds a version or tenant id |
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
| `RG_BASE_URL`, `GATEWAY_BASE_URL`, `DOMAIN_PROFILE_BASE_URL`, `OPENBAO_ADDR`, `OPENBAO_CA_FILE`, `OPENBAO_AUTH_ROLE` and `OPENBAO_TOKEN_FILE` (local only; the ingest role only; the key service settings of engine 0.4.0, which replaced `KEY_SERVICE_BASE_URL`, `KEY_SERVICE_TOKEN` and `KEY_SERVICE_KEY_NAME`), `IAM_BASE_URL` (the erase role only) | per environment | The engine's settings, with the names of `ingestion.infrastructure.config.Settings` (ING §16). **`IAM_BASE_URL` is the engine's `iam_base_url` setting** (`ingestion.infrastructure.config.Settings`, in the working tree of `llm-ingestion`; engine 0.3.0, not merged): with none set, `erase_should_proceed` refuses a tenant erase with `iam_not_configured`. **The engine's `Settings` is role-aware** (*decided with the report*; engine 0.3.0, working tree of `llm-ingestion`): it reads `WORKER_ROLE` (`ingest` or `erase`) from the same environment, and with a role set it no longer requires `TENDER_QUEUE_URL`, `IAM_PURGE_QUEUE_URL`, `MIGRATION_DATABASE_URL`, and, for `erase`, `KEY_SERVICE_BASE_URL`, outside local. An erase pod can therefore start without a key-service value (IWS-12). A read of a collection that R&G has already dropped, with no placement saved, holds `rg_unavailable` on every retry (Ingestion Service LLD OQ-53); an erase in that state is seen only by AL-8. The identity and policy of the key-service token are Platform's (ING OQ-9) |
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
| `PARSE_START_TO_CLOSE_SECONDS`, and the parse attempts (3) | 7,200 (*to be measured*) | ING `parse.start_to_close_s` and `parse.attempts` (the same figures, ING §16) |
| `PARSE_SCHEDULE_TO_CLOSE_SECONDS` | 9,000 (*design default*, LI-16, IWA-10) | ING `parse.schedule_to_close_s`: 9,000 in the Ingestion Service LLD since 17 December 2026, but `Settings` there still defaults it to unset (not yet in code); the service refuses to start with it at or above `workflow.bound_s` |
| `PROMOTION_POLL_SECONDS`, `PROMOTION_SOURCE_DELETE_WAIT_SECONDS` | 300, 604,800 | none |
| Activity timeouts and retry policies | §5.6 | ING `activity.*` |

**Validation rules.** `PARSE_START_TO_CLOSE_SECONDS` must exceed twice the parse heartbeat timeout; `PARSE_SCHEDULE_TO_CLOSE_SECONDS` must be at least `PARSE_START_TO_CLOSE_SECONDS` and below `WORKFLOW_ACTIVE_BOUND_SECONDS` (ING ID-39); `WORKER_SHUTDOWN_GRACE_SECONDS` must exceed the longest non-parse heartbeat timeout; `MAX_CONCURRENT_ACTIVITIES` must be 1 for `WORKER_ROLE=ingest` (ING WK-5); the TLS files, the codec key and the namespace are required outside local, dev and test; a pod refuses to start with the other role's credential (IWS-12). A contract test fails if a "must equal" pair differs from ING's defaults (IWH-9). Changing a constant is a code change that passes the replay gate.

---

## 16. Deployment and Scaling

### 16.1 Shape

One image, one Helm chart (`deploy/helm/llm-ingestion-workers`), **one Deployment per work queue** (PAT, WPL §17.1), in Kubernetes namespace **`llm-ingestion-workers`** with its own resource quota and RBAC (D-1). The Ingestion Service runs in its own namespace, `llm-ingestion`: HLD v0.38 gives every deployable one (line 392), ING ID-37 agrees, and all four names stay proposed until Platform confirms and creates them. The earlier shared `llm-rag` is gone.

```yaml
# values.yaml (sketch; every number a design default)
image: { repository: ghcr.io/bcbp-solutions-fzc-llc/llm-ingestion-workers, tag: "" }
namespace: llm-ingestion-workers
temporal: { address: "", namespace: "" }   # the certificate secret and the codec key are per role, below (IWS-12)
roles:
  - name: ingest
    queue: llm-ingestion
    serviceAccount: { name: llm-ingestion-workers-ingest, irsaRoleArn: "" }
    secretName: llm-ingestion-workers-ingest-secrets
    temporalTlsSecretName: llm-ingestion-workers-ingest-temporal-tls
    codecKey: { secretName: llm-ingestion-workers-ingest-codec-key, keyId: "" }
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
    temporalTlsSecretName: llm-ingestion-workers-erase-temporal-tls
    codecKey: { secretName: llm-ingestion-workers-erase-codec-key, keyId: "" }
    minReplicas: 1
    maxReplicas: 2
    maxConcurrentActivities: 20
    queuedActivitiesPerPod: 20
    resources: { requests: { cpu: "500m", memory: 1Gi }, limits: { memory: 1Gi } }
worker: { maxConcurrentControlActivities: 8, maxConcurrentWorkflowTasks: 16, shutdownGraceSeconds: 300, terminationMarginSeconds: 60 }
autoscaling: { enabled: false, kedaTemporalScaler: "" }
networkPolicy: { ingressFrom: [], egress: { ingest: [], erase: [] } }   # per role, §13.5; empty egress means DNS only
```

### 16.2 Probes

| Probe | Meaning |
|---|---|
| Liveness (`/live`) | The event loop answers |
| Readiness (`/ready`) | Both workers (work and control) are polling **and stay so**, the client certificate is not expired, and the engine bootstrap's pools answer. A live check, not a flag set once at start (WPL §17.1) |

### 16.3 Scaling

The signal is **Temporal task-queue backlog** (HLD §5.4a, line 828), through the platform's KEDA Temporal scaler, as in `llm-retrieval-generation-workers`. The ingest deployment adds one pod per queued activity on `llm-ingestion` (one slot per pod), between 2 and 10 (HLD §17.1). The erase deployment adds a pod per 20 queued activities, between 1 and 2. Control queues do not drive scaling; they ride on the work pods. The ingest maximum (10) is a capacity decision: it is the HLD's ten concurrent workflows.

### 16.4 Placement

Pods spread across zones with a topology spread constraint; a disruption budget keeps at least one pod per deployment during a drain (ING §17.8 Single-AZ). Ingest pods prefer nodes with no swap (§13.3) and, if the OCR path ever runs in-pod, never land on GPU nodes: OCR is behind the Gateway (ING D-3).

### 16.5 Rollout

A rolling update by **Worker Deployment** (§5.5). A new build becomes current; all four workflows auto-upgrade at their next task (LI-3); activities run on whichever build polls them. A parse in progress on an old pod stops at a page boundary on `SIGTERM` and resumes on a new pod (§12.4). A change that fails replay never reaches a deploy (IWV-3).

### 16.6 Rollback

If IWAL-1 fires after a deploy, set the previous build as current. State lives in Postgres and in Temporal history, so a rollback loses no document. A workflow that auto-upgraded onto the bad build returns to the previous one at its next task (WPL §17.5).

### 16.7 Disaster recovery

The workers hold no state. A Temporal loss is repaired from Postgres by J2 and from the S3 ledger by J8 (ING §17.8, §8.6). During a database restore the Ingestion Service turns on `DR_MODE` (ING ID-24), which stops J2, the destructive sweeps and erase *starts* at the starter.

**What `DR_MODE` does not reach, and the position (decided 17 December 2026, IOQ-17 and LI-18; Platform to confirm).** `DR_MODE` is a setting of the Ingestion Service. It is checked where an erase is started (`ingestion.application`); **no engine function checks it** (engine 0.2.0, checked), so a worker that keeps polling during a restore would go on parsing, storing and deleting against a database that is being replaced. The position is that **the workers are stopped for the restore, and the erase deployment comes back first** (RB-W7): J8 replays the ledger under `DR_MODE` by starting `erase:*` workflows, and only erase workers run them, while ingest work must not resume until the replay and its checks have passed. It needs no engine change and loses nothing: Temporal keeps every open workflow and its history, the workers hold no state, and on return each workflow re-reads its row before it acts (§8.6). R&G's proposed order, with the workers added (R&G's reply of 15 December 2026, R&G LLD §18.9; the owner decided that the relays pause under `DR_MODE`, 16 December):

1. `DR_MODE` on in both services, and **both worker deployments to zero**.
2. Restore the database and Qdrant.
3. Ingestion restores, replays its S3 ledger (J8) and runs its checks. **The erase deployment is scaled up for the replay**, because J8 starts `erase:*` workflows and only the erase workers run them.
4. R&G's consistency job (in R&G's LLD, not built there).
5. Consumers resume, Ingestion's first, then R&G's; **the ingest deployment scales back up** once step 3 has passed.
6. `DR_MODE` off.

An `erase:*` workflow open at the restore either finishes against the restored rows or is started again by the ledger replay under the same id, which §5.2 allows.

### 16.8 Delivery pipeline

GitHub Actions, mirroring `llm-retrieval-generation-workers` (PAT): on every pull request, the lock check, format, lint, strict type check, the architecture tests, the contract test against the pinned engine, the replay suite, unit and workflow tests with the coverage gate, the metrics lint, the chart check (`helm lint`, `kubeconform`), the image build, Trivy and `pip-audit`. On merge to `main`, a signed image. Releases are `v*` tags with a changelog check. The engine-bump job opens pull requests (§4.6). The `Makefile` has the Worker Pool's targets: `setup`, `install-hooks`, `lock`, `lock-check`, `fmt`, `lint`, `typecheck`, `vuln-check`, `arch`, `replay`, `record-histories`, `engine-tag-clone` (clones the engine at the pinned tag for the real-engine tests), `real-engine-test`, `metrics-lint`, `chart-check`, `metrics-inventory`, `test`, `test-ci`, `cover-check`, `ci`, `build`, `docker-build`, `trivy`; `patch-audit` (IWV-4) is added here. Required checks are the six of §13.6; `Validate / Dependencies` (OWASP Dependency-Check, as in `llm-ingestion`) also runs and is not yet required.

---
## 17. Testing Strategy

Tests exist for what exists. Nothing here is written, run or passing: no code has been built. The method is the Worker Pool's (WPL §18), which has been built and run in `llm-retrieval-generation-workers`.

### 17.1 Layers

| Layer | What it proves | Runs |
|---|---|---|
| Unit | Outcome mapping (`_guard`), queue selection, jitter bounds, the `ActiveClock`, input and result types | Every change |
| Workflow tests, time-skipping | Every branch of §6: holds, exempt holds, the liveness bound, the workflow bound, admission waits, cancellation in and out, the tenant soak and the IAM check, the quiescence loop, promotion's report loop. A 30-day hold runs in milliseconds. Activities return scripted results of the shapes of §4.4, only for what no real system can produce on demand (LI-15, §17.1a) | Every change |
| Replay | Recorded histories of every shipped workflow version still replay (IWV-3, §17.2) | Every change |
| Architecture | IWD-1 to IWD-12 and IWB-1, by AST, as `llm-retrieval-generation-workers`' `test_architecture.py` (and ING's `tests/architecture`, whose DEP-4, DEP-8 and DEP-9 are IWD-3, IWD-5 and IWD-9 here) | Every change |
| Contract | The engine's public API against `engine_api_snapshot.json`, byte-equal to the engine's own at the pinned tag (IWB-4); the workflow inputs against what the Ingestion Service starts with; the "must equal" constants (IWH-9); the activity registration lists (IWQ-2) | Every change, in both repositories |
| Integration | The worker bootstrap, the payload codec end to end, the metrics lint, Worker Deployment versioning against a Temporal dev server | Every change |
| Real engine | `make real-engine-test`: the wrappers against the engine at the pinned tag on real Postgres 19 with row-level security, Qdrant, Valkey, R&G's real service, the Model Gateway with real local models, IAM's real image and a real OpenBao: a fixture document through `IngestVersionWorkflow` to `indexed`, then through `EraseScopeWorkflow` to zero. The steps that read or write S3 wait for Platform's real S3 (§17.1a) | Every change once slice 4 lands |
| End to end | The real Ingestion Service and real workers against R&G's real-peer stack where it applies (ING §18.7) | Each slice, and before a release |
| Failure injection | §17.6 | From slice 5 |
| Load | Admission fairness, scaling on backlog, erase throughput | Slice 8, and before a release |

### 17.1a Test doubles (LI-15, decided 17 December 2026)

The owner's rule for this subsystem (ING `CONTRIBUTING.md`, "No fakes"): a test proves a behaviour against the real thing, and no stand-in is written for a peer, an AWS emulator or a model stub without the owner's word. This document first assumed a fake engine, an S3 emulator (floci) and Gateway and R&G stubs. It no longer does. The position:

1. **Behaviour is proven on the real engine and the real stack**, with the prerequisites of `llm-ingestion`'s `make test-ci` (R&G's service, the Gateway with local models, IAM's image, OpenBao, Postgres 19, Qdrant, Valkey). A slice's evidence is its real-engine row. There is no S3 emulator: the S3 steps (intake reads, the parse IR, the erase deletes and the ledger) are proven when Platform provides a real bucket, and slice evidence says so until then.
2. **Temporal's time-skipping environment gets scripted activity results only for what no real system can produce on demand**: a 30-day hold, a cancel that races an acknowledgement, a clock edge at the liveness or active bound, replay of a recorded history. The script returns the result shapes of §4.4 and encodes none of the engine's behaviour; it tests the workflow's branching and timers, which are Temporal mechanics. Each such test names the real-engine test that proves the same step, and none of them counts as slice evidence.
3. **Slice 1 runs on the real engine for the six built functions** (§4.2a) and on scripted results for the rest, replaced one by one as each function lands.
4. **Fault injection** that wraps a real transport and forwards to the real peer before it changes the answer is allowed, as in `llm-ingestion`'s `tests/peers/test_client_faults.py`.

The owner accepted item 2 on 17 December 2026 (LI-15); the scripted tests are written with slice 1.

**Update of 22 December 2026 (the owner's attitude for this build, and the Ingestion Service's tracker, section 4, second exception, 21 December 2026).** Item 1's "there is no S3 emulator" no longer holds for Built: floci, the AWS emulator of the Ingestion Service's compose, stands in for S3 **for Built only, never Proven**, and each use is a row of the tracker's section 4b. The S3 steps (the erase deletes, the ledger) are Built on floci and Proven on Platform's real bucket.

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

**As built (22 December 2026):** 22 histories, of which 7 are real erase runs recorded after the patch of §5.5 (a document and a tender erase, an erase cancelled in a hold, and a tenant erase caught in its soak, refused at the gate, abandoned after its soak and run through the soak, the gate and the quiet passes), 3 are the erase runs recorded before it (kept, never re-recorded), and 2 are scripted 30-day holds across a continue-as-new (LI-15). A test shows a variant that deletes before the gate fails the tenant histories (IWV-7). Not recorded: a tender erase with a promotion running and the promotion histories (promotion is out of launch), and an ingest to `indexed` (the stages do not exist).

Re-recording is allowed until the first deploy and never to make a replay pass after it (PAT). A nightly replay of sampled live histories, decoded with a read-only codec key, follows when a namespace exists (WPL §18.2, planned there too).

### 17.3 Time-skipping scenarios

A hold that recovers; a hold past the liveness bound (quarantined `hold_timeout`); an exempt hold that runs for 60 days and only alerts; a workflow past its active bound; admission waits that do not count as active time; three parse timeouts (quarantined `parse_timeout`); a cancel that is acknowledged, one that times out and is sent again, and one sent to a workflow that does not exist; a tenant erase whose soak ends with the registry reverted; a promotion past its report deadline.

### 17.4 Architecture and contract tests

Fail the build if `workflows/` imports anything outside the standard library, `temporalio` and the plain types; if `activities/` imports engine internals or any database, S3, Qdrant or raw HTTP client; if anything imports a database driver (`asyncpg`, `psycopg`, `psycopg2`, `sqlalchemy`), `pgcommon` or `eventcommon` (IWD-3, IWD-9), or names an outbox or dedup table; if anything imports `logging`, `structlog`, `prometheus_client` or `opentelemetry` directly, or calls `print` (IWD-5); if `worker.py` initialises metrics after `ingestion.engine.bootstrap.build` (IWD-10); if `temporalio.activity` appears outside `activities/`; if an erase activity is registered on an ingest queue or the reverse (IWQ-2); if a `tuning.py` constant differs from ING's default of the same meaning (IWH-9); if the engine's API shape moved without a version change (IWB-4); if any module other than `activities/engine_api.py` imports `ingestion` (IWD-11); if a workflow imports `fastapicommon` (IWD-1, IWD-12).

Further tests the Worker Pool keeps and this repository copies:

- **Names and order** (`test_names_and_order`): the workflow, activity, queue and search-attribute names, and the order of commands in each workflow, are pinned, so a rename cannot slip through as an ordinary change (IWV-2).
- **No text in the plain types** (`test_types_and_payloads`): a test scans every field name of `types.py` and fails on one that could carry text (IWS-5).
- **Chart** (`test_chart`, `make chart-check`): the rendered chart has one Deployment per work queue, the two identities of §13.5, the probes, the named metric ports and a PodMonitor, and no role mounts the other's certificate or codec-key secret (IWS-12).
- **Patches** (`test_patches`): every `workflow.patched` id is in the patch registry and none is removed while a workflow that needs it may be open (IWV-4).
- **A cancel that races an acknowledgement:** a cancel during `embed_store` and one during `parse` each have a workflow test showing that the erase's first delete runs only after the activity has returned (IWA-11); `await_closed` has a test for every error it must not read as closed (IWC-8).
- **The contract test runs the real engine in a subprocess** and compares its snapshot with the recorded one, as the Worker Pool does (ADR-0006), so the adapter's calls match the installed engine's signatures.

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
| A purge during a parse | Cancel acknowledged within 48 s (IWA-11); erase fences; a late attempt aborts at the fence (ING ADV-4) |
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
| 1 | Workflow tests of the skeleton on the real engine for the six built functions, and scripted results for the rest (LI-15, §17.1a); `gone` and `not_mine` ends; first replay histories |
| 2 | Heartbeat and stop token; timeout quarantine; the canary scan; the real engine through `parse` (built, 22 December 2026: `test_ingest_stages_real_engine.py`, `test_ingest_pipeline_real_engine.py`, `test_canary_scan_ingest.py`) |
| 3 | Chunk and enrich steps against the real engine on the fixture set (ING §18.10): `chunk` is built and run; `enrich` is not |
| 4 | `embed_store` through the real engine; a document to `indexed` through Temporal; ISO through the real engine (the wrapper and its refusals are built; the store itself waits for `enrich`) |
| 5 | Every hold rule (IWH-1 to IWH-9); admission; supersession with cancel and await; re-index; failure injection |
| 6 | Every erase scope; the soak; the quiescence loop; cancel and await under load; the per-deployment identity simulation |
| 7 | Parse timeouts set from the benchmark; scanned fixtures; shutdown during OCR |
| 8 | Promotion; load; `patch-audit`; the nightly replay once a namespace exists |

---

## 18. Open Questions and Sign-off Register

Each row has a position taken here, an owner and a status. No open question blocks the build of a part that does not depend on it; those that do are marked *blocks*. Items owned by ING are cited, not repeated.

| # | Item | Position taken here | Owner | Status |
|---|---|---|---|---|
| **IOQ-1** | Temporal namespace names per environment | `llm-ingestion-<env>`, required with no default outside local, dev and test. Evidence: HLD §5.7 (line 931) names `llm-ingestion` and repeats WE-1, WE-2 (one namespace per domain and per environment, the pattern the operator's); the Workflow Execution Service's LLD takes its own namespace as "provisioned externally". **Ask:** the exact strings for dev, staging and production | Cluster operator (Platform); the Workflow team's written answer WE-2 says the pattern is the operator's | Open, *blocks* deployment |
| **IOQ-2** | Certificates and the namespace authorizer: one certificate for the Ingestion Service (starts) and one per worker deployment (poll, workflow commands, `describe`) | As stated (§13.4). Evidence conflicts: WE-3 says a certificate and key from mounted files, one certificate for API and worker on the operator's side; the Execution Service's LLD says mTLS is required only if the cluster requires it (§5.1). **Ask:** does the cluster require mTLS, and can its authorizer tell two certificates apart? If not, the workers use one certificate and "starts only from the Ingestion Service" is enforced by network policy and by the workers never starting a workflow | Cluster operator (Platform); WE-3 and WE-4: issuing certificates and the start rule are the operator's | Open |
| **IOQ-3** | Search attributes `IngestKind` and `HoldReason`; history retention | Register both; 14 days after close (WE-4: per namespace, the operator's setting; `TenantId` exists). If the operator will not register them, the `held --reason` operator command (§14.7) falls back to the version row through the Ingestion Service, at the cost of a query per row | Cluster operator (Platform); WE-4: retention and search attributes are per-namespace operator settings | Open |
| **IOQ-4** | Database logins `ing_activity_ingest` and `ing_activity_erase`, and a later grant split | One login per deployment, both in `ing_activity` (LI-6) | Platform | Proposed |
| **IOQ-5** | Custody of the payload codec key and the codec server | A mounted file per WPL ADR-0002 until Platform decides; a codec server behind single sign-on | Platform | Open |
| **IOQ-6** | Promotion on its own queue | Deferred with promotion. R&G confirmed in writing on 15 December 2026 that C-I7, C-I8 and C-I10 are not needed at launch (R&G LLD rev 2.202, §13.5 and OQ-41), so nothing runs on a promotion queue; if promotion is built, `source_delete` runs on the erase queue (ING ID-43) and `copy_pass` on `llm-ingestion` (§11.2) | Lead | Closed (deferred with ING D-7) |
| **IOQ-7** | A parse child reading the projected service-account token | The engine starts children with an empty environment and a Landlock rule limiting them to the scratch volume; tested in slice 2. ING OQ-34 decides whether gVisor is needed | Ingestion engine, Security | Open, *blocks* slice 2 sign-off |
| **IOQ-8** | Worker Deployments on the cluster's server version | Use them; fall back to build-id sets with the same gates (WPL PL-6, still open in WPL rev 0.24). **Ask:** the server version, and whether it supports Worker Deployments | Cluster operator (Platform); WE-5: the operator states the server version | Open. **Decided with the report: the worker code stays unwired until PL-6 closes** (§5.5): `worker.py` sets no deployment and no versioning behaviour, and `BUILD_ID` only labels the build. The chart already names the deployment and sets `BUILD_ID` from the image tag |
| **IOQ-9** | The KEDA Temporal scaler; nodes without swap for ingest pods | The platform's scaler, as `llm-retrieval-generation-workers`; a node pool label for no-swap nodes | Platform | Open, *blocks* scaling |
| **IOQ-10** | The engine asks EA-1 to EA-11 | Adopted in ING §9.2 (rev 0.10), one row each; EA-11 (ING ID-40) is new here. EA-12 (`mark_purge_refused`) was proposed in rev 0.5 and dropped for launch by the owner on 17 December 2026 (§4.7). Built in engine 0.3.0: EA-1 to EA-9 and EA-11. Not built: EA-10 (§4.7) | Ingestion engine owner | Partly closed: 10 of 11 built |
| **IOQ-11** | Parse start-to-close, schedule-to-close and heartbeat values | 7,200 s and 60 s as *design defaults*, and a **9,000 s** `schedule_to_close` for all attempts (IWA-10, ING ID-39; decided 17 December 2026 as a design default, LI-16). Set from the OCR benchmark | Ingestion, Platform (ING OQ-5, OQ-29, L19) | Open |
| **IOQ-12** | The written record of the repository decision | Own repository `llm-ingestion-workers` (D-1) | TL | Closed: HLD v0.36 (PR #8) and the repository's creation |
| **IOQ-13** | On-call for worker pages (IWAL-1 to IWAL-6) | The Ingestion team, with ING's rota | Lead | Open (ING OQ-32) |
| **IOQ-14** | The daily key-unwrap archive and digest (PEL PE-OQ-19), and the Platform Python library | **Narrowed 17 December 2026.** *The library half is answered:* Platform's `platform-encryption-py` exists (`0.1.0rc1`, public, synchronous, no release tag; §13.5, IOQ-22). *The archive's design is approved by Platform:* PE-OQ-19 (Platform Security, 16 December 2026) says Ingestion writes, once a day and per tenant, an archive of that day's `key_unwrap` lines and a digest (counts by outcome, first and last time, a SHA-256 hash chained over the lines and the previous day's digest) to the Object Lock bucket of PE-OQ-18, with retention by the tenant's plan (3, 5 or 7 years from the day recorded; 7 if the plan is unknown at write time). It is not a workflow and not in the workers: it must run when Temporal is down and needs no engine function; a service sweep (J9, proposed) is its home. *The tenant's plan can come from IAM's I-17 response, which carries a `plan` field* (IAM swagger at `881aac5`) and is the one route our identity is admitted on; not tested for this use. *Still open:* the source of the lines (the central log or our own audit table), which plan means which number of years (Platform, Commercial), and the bucket itself (PE-OQ-18; Platform is not bought) | Ingestion (ING), Platform Security | Partly closed: the library answered, the design approved by Platform; the source, the plan mapping and the bucket are open |
| **IOQ-15** | IAM I-17 at a tenant purge: does a timeout or `5xx` refuse at once or retry first? | **Decided 17 December 2026: refuse.** ING ID-38 says refuse and alert, and the Ingestion Service LLD has no retry rule for the IAM call (checked). The erase ends `refused`, and a redelivered purge event or an operator restarts it (§6.3). R&G's 7-day soak makes the wait safe. IAM must answer `404` with the code `TENANT_NOT_FOUND`; anything else refuses (LI-17) | Ingestion owner, IAM | Closed 17 December 2026: refuse (LI-17) |
| **IOQ-16** | A kill-switch or revoked key access holds every in-flight document | **Decided 17 December 2026: a new exempt hold, `key_access_denied`.** The key-service client classifies `401` and `403` as `access_denied` (`classify_unwrap`, not retryable inside a call), and Platform's library says `access_denied` is "park and alert, never redeliver" (its Ingestion guide §4). The stage therefore maps it to `Hold("key_access_denied")`, exempt from the liveness bound: the document waits and alerts at once (AL-2) and is never quarantined as `hold_timeout`. The closed list of ING §22.3 (ID-36) becomes 17 codes in the same change. The code and its test are in Ingestion Service pull request #3 (open, not merged); the stage that records it does not exist (ING A2.3). Platform's runbook removes access in under 5 minutes (PEL §10.1), so a long outage is a deliberate act | Ingestion owner, Platform Security | Closed 17 December 2026: exempt hold `key_access_denied` (ING §22.3 amended; code in pull request #3, the stage not built) |
| **IOQ-17** | Running workers during a database restore | **Decided 17 December 2026.** Stop both deployments for the restore, and bring the erase deployment up first for the ledger replay (§16.7, RB-W7). `DR_MODE` gates only erase starts; no engine function checks it. R&G proposed the same order for its side (consumers resume after the restore and replay) | Ingestion owner, Platform | Decided; Platform to confirm (LI-18) |
| **IOQ-18** | Test doubles under the owner's no-fakes rule | **Decided 17 December 2026 (LI-15, §17.1a):** the real engine and real stack are the evidence; scripted activity results only for Temporal mechanics; no S3 emulator, no model stub | Ingestion owner | Closed 17 December 2026 (LI-15) |
| **IOQ-19** | The first `engine-v*` tag | **Decided 17 December 2026:** the first tag on the Ingestion Service `main`. Pull request #3 merged with the snapshot still at 0.2.0, which was therefore never tagged; the first tag is `engine-v0.3.0` (engine 0.3.0 at `552a5c3`, pull request #4), created on 20 December 2026 at the owner's word (§4.6) | Ingestion owner, TL | Closed |
| **IOQ-20** | Metrics scrape targets: two endpoints per pod (the ops server and the Temporal runtime), or one | Two named ports and one PodMonitor with two endpoints, as the Worker Pool's chart does (option A of its ADR-0006); nothing to build. Platform chooses between scraping and OTLP | Platform | Open |
| **IOQ-21** | The binding row of a duplicate | **Closed 17 December 2026, on Platform's design and on Tender's own code.** *Platform* (LLD §4.4, §4.6, §8.4): a duplicate is unwrapped with the original's row id. *Tender* (`tender-service` on GitHub): `Version.KeyRowID()` returns the version's own id, unless it is a duplicate that shares its original's object, when it returns the original's id (the code tests this for tender-level versions only); creating a duplicate copies the original's `object_key`, `object_version_id`, `wrapped_data_key` and `data_key_version` (`service/documents/versions.go`), and the duplicates are announced with their original, after it is encrypted (`encryption.go`, `finish`). So for every tender-level version the key row id is the last segment of `object_key`, which is what the engine uses (`key_row_id`, ING ID-40). **Never take it from `duplicate_of_version_id`:** a *restored* duplicate keeps an object of its own and a key wrapped for itself, and its event still carries `duplicate_of_version_id`. **Tender's own LLD says the same** (rev 0.32, history row of 15 December 2026): "The unwrap context's row id is the last segment of `object_key`, so a restored duplicate with its own object names its own id." One oddity in the code, `KeyRowID()` for a tenant-level restored duplicate, cannot arise today: restore is tender-scoped (it looks the original up within the tender) and tenant-level documents have no restore route. Platform's Python guide (§2) shows `event.document_version_id`, right only for a version that wrote its own object (platform.md P20). Not run on a real duplicate: Tender's known-answer object has none | Platform (library owner), Tender | Closed 17 December 2026 |
| **IOQ-22** | Release of the Platform library | `platform-encryption-py` is `0.1.0rc1` with no release tag. Its release gates are pending: Security's approval of Ingestion's production decrypt access (PE-OQ-11) and the staging matrix with real Kubernetes-auth roles. It needs `platform-fastapicommon>=0.10.0` (this service and the workers pin 0.9), `cryptography>=50` and `httpx>=0.27`, and is synchronous (an `AsyncClient` is its owners' decision before v0.2). Adoption: pin the tag when it exists, move `fastapicommon` to 0.10, replace the engine's `httpx` key client behind the `KeyService` port. **Checked 17 December 2026:** `cryptography` is Apache-2.0 OR BSD-3-Clause on PyPI (latest 51.0.1, so `>=50` is satisfiable), which clears ING CI-9 (no AGPL); `platform-fastapicommon` 0.10.0 is a MINOR, additive only ("nothing changes for existing services"; its changelog), so the move from 0.9 is the one-line widening of the pin `>=0.9.0,<0.10` in this service and the workers | Platform, Platform Security | Open |
| **IOQ-23** | Tender's adoption of the shared encryption library | **Closed for Ingestion on 17 December 2026; Tender and Platform deliver it.** *What is true today:* Tender wraps document keys under the per-tenant **erasure** key (`TRANSIT_ERASURE_KEY_TEMPLATE=tender-erasure-{tenant_id}`, plus `tender-sealing-{tenant_id}`; its production Helm values and LLD rev 0.32) with the context `<tenant>/document_version/<row>`, and neither its `go.mod` nor its code uses `platform-encryption`. *What Platform has decided* (its reply to the AI team, `platform-reply-to-ai-team.md`, and its LLD PE-D-8, PE-OQ-1, PE-OQ-12, PE-OQ-16): the policy on `tender-erasure-*` **will not be granted**; Ingestion gets decrypt only on the per-tenant document key `tender-document-{tenant_id}` (the name is proposed, and Tender and Platform confirm it), for entitled tenants only, where *entitlement means the tenant has Ingestion turned on* (not a pricing check): Platform's policy automation adds the grant when the entitlement starts and removes it when it ends or the tenant departs. The context becomes `pe1:<tenant>:<table>:<row>` (change request A2) with no migration, because nothing is persisted under the old format; Tender's known-answer keys are reissued as `golden/v1` under the document key. Tender's change request (Part B) moves document versions onto the document key and is **not merged**; Platform signs only when Tender's LLD carries it. No document gives a date. (Platform's "rev 0.23" is most likely the revision it reviewed: Tender's LLD is at 0.32 and carries none of it. Not verified.) *Nothing is left to decide for Ingestion about the key and the context* (the entitlement check is IOQ-24): the key name is the setting `KEY_SERVICE_KEY_NAME`; at adoption the engine's unwrap switches to the library's binding; our checks rerun on the reissued objects (unwrap succeeds under the document key, encrypt and read answer `403`, a wrong context fails, and decrypt under `tender-erasure-<tenant>` answers `403`). The dependency stays in §24.2: production decrypt waits for Tender's change | Tender, Platform | Closed for Ingestion 17 December 2026 (Tender and Platform deliver; no date) |
| **IOQ-24** | The entitlement check before a decrypt (PE-OQ-11 step 2): which system holds it and which event changes it | Platform's reply (§3): entitlement means the tenant has Ingestion turned on; the control that blocks access is OpenBao policy (Platform's automation adds and removes `tender-document-<tenant>`), and Platform asks Ingestion for **a second check, not the boundary**: refuse an event for a tenant that is not entitled, as a tenant being purged is refused. *Still open on Platform's side, in its words:* which system holds the entitlement and which event carries its changes; "Platform will name it. You can't build this check until we do." Ingestion consumes only Tender's queue and IAM's purge queue today, so it would need a new subscription and a tenant state (the registry of ING §7.1.3 is the natural home). Not built; not designable until Platform names the source | Platform | Open (Platform to name the source), blocks the second check, not the build |
| **IOQ-25** | A Tier 2 candidate: `activity_duration_seconds` (§14.1) | The Enterprise Platform Observability Standard puts a metric that two services of one domain emit with the same meaning in `<domain>_*`, by registry approval only (rules 11 and 12). The R&G Workers emit `activity_duration_seconds` with the same meaning, one activity attempt start to end (label `activity`; ours adds `outcome`). **Position:** both stay Tier 3 until the registry owners ratify a shared `llm_activity_duration_seconds`; if they do, both workers move together (emit both names for a period, then drop the old one). Also compared, and **not** candidates: our `workflow_ends_total` (labels `workflow`, `end`) against R&G's `workflow_completed_total` (labels `kind`, `status`): the same idea, but the outcome vocabularies differ (ours: `indexed`, `quarantined`, `gone`, `cancelled`, `erased`, `abandoned`, `refused`, `failed`), so a shared name waits until both agree on one; our `activity_outcomes_total` against R&G's `activity_failures_total` (`error_type`): different shape. R&G's `workflow_started_total`, `workflow_duration_seconds` and the rest have no counterpart here, and the other metrics of ours have none there. Nothing in this document waits on it. | Ingestion (request), R&G Workers owner (agree), the observability registry owners (ratify) | Open |
| **IOQ-26** | The reason of a workflow-bound quarantine at a step after `parse` | The Ingestion Service LLD §22.2 allows `parse_timeout` / `workflow_timeout` at stage `parse` only, and `stage_failure` has the cause `stage_timeout` but not `workflow_timeout`. J1 (ING §13.4) quarantines a `received` or `parsing` version past the same bound and names no reason or stage. **Position here:** the workflow uses only triples the registry accepts (IWH-6, §19.3), so a bound crossed during `embed_store` is `stage_failure` / `stage_timeout` with the real stage. **Ask of the Ingestion Service owner:** either allow `workflow_timeout` as a cause of `stage_failure` (a MINOR change to a published reason list) so the cause is exact, or write down that J1 and the workflow both use `stage_timeout` after `parse`. Either way J1 and the workflow must agree | Ingestion owner (ING) | **Decided with the report: the position above, built** (`bound_triple` in `workflows/reasons.py`). The ask of the Ingestion Service owner stays, so that J1 and the workflow agree |
| **IOQ-27** | A durable home for the operator audit record (§14.7) | Not chosen: no real store exists to pick. `operator/audit.py` appends one JSON line of ids and codes to a file, or to standard output for `-`. **Ask:** where Platform wants audit lines kept (ING SEC-17) | Platform, Security | Open |
| **IOQ-28** | Rotating the payload codec key (IOQ-5, IWS-12) | Not safe yet. `StaticKeyProvider.from_file` loads one key id from one mounted file, so a worker that gets a new key cannot read histories written under the old id. The provider can hold several keys (`StaticKeyProvider(keys, current)`); the loader and the chart do not feed it more than one. **Ask:** Platform's rotation design with IOQ-5 | Platform | Open |
| **IOQ-29** | The operator command `restart` (§14.7) | **Built as a deviation (22 December 2026).** The Ingestion Service now has J2 and a starter (engine 0.4.0, working tree), but J2 starts every due `received` version of a tenant, not one version, and there is no engine function to ask for one. The command therefore starts `ingest:{version}:0` itself, mirroring the starter. Three differences from this document, for the owner to accept or reverse: (1) §14.7 says it asks J2; (2) §13.4 says only the Ingestion Service's certificate starts workflows, so a worker pod's certificate will be refused by a strict authorizer (IOQ-2) and the command needs an operator identity; (3) §5.2 says a retry (attempt 1 or more) runs `ReindexVersionWorkflow`, while the service's starter starts `IngestVersionWorkflow` for every attempt, so the command refuses attempt 1 or more until the two agree; (4) the command builds the engine in its own process to read the version (IWD-8 now names two entry points), so it needs the pod's database settings, as the worker does | Ingestion owner (ING), cluster operator | Open |
| **IOQ-31** | Differences found against engine 0.4.0 (working tree, 22 December 2026) | (1) `task_queue_for` (IWQ-1) is not in the engine. (2) The engine package now declares `temporalio` for its starter (`infrastructure/temporal.py`, loaded by `bootstrap.build` when `TEMPORAL_ADDRESS` is set), against IWD-4 and ING DEP-6: the workers' IWD-4 test now excepts that one module and the dependency check is a strict expected failure. (3) `bootstrap.build` opens that starter on any pod that sets `TEMPORAL_ADDRESS`, which is these workers' own variable; `worker.default_engine_settings` turns it off for the workers. (4) `sweep_j8`'s restore mode runs the erase steps inside its own Job, not through `erase:*` workflows, which differs from §16.7 and RB-W7. (5) `ingestion.engine` has no `hold_backoff_cap_s` setting, so `HOLD_BACKOFF_CAP_SECONDS` stays an expected failure of the "must equal" test (IWH-9). **Ask:** the Ingestion owner decides each; none is changed here | Ingestion owner (ING) | Open |
| **IOQ-30** | The Python range | `>=3.15` today. The recommendation is 3.14 only for a pod that links the platform encryption library; the Technical Lead decides the range with ING OQ-14. Nothing here is changed until then. *22 December 2026:* engine 0.4.0 requires `>=3.14` and links the library, and the working tree of the Ingestion Service already moved to 3.14.11; the move for these workers (Python, `platform-fastapicommon` 0.10, the pin, the `OPENBAO_*` names) is prepared and not applied: it waits for the tag `engine-v0.4.0` | TL | Open |
| **IOQ-32** | Ends and `keep_ir` (22 December 2026, the build agent's edit) | The ingest and re-index workflows end `resolved` (before `intake_checks`) or `chunked` (before `enrich`) when the engine lacks the next step (§6.1); neither is indexed. `prepare_reindex` says whether the IR is still live, and no engine function returns the key of one already written, so the retry parses again whatever it says. Asks: confirm the two end names; give the engine a way to hand back an existing IR's key if skipping the parse is wanted | Owner (Ingestion) | Open |
| **IOQ-33** | The engine's `Cancelled` for a shutdown | `embed_store` raises `Cancelled` for every stop (a cancel and a worker shutdown alike); `parse` raises `Interrupted` for both. The wrapper makes `Cancelled` the retryable `Interrupted` when the stop was a shutdown (it knows which), so a `SIGTERM` does not end the workflow as cancelled. Ask: the engine raises `Interrupted` for a stop it did not get from a cancel, or says which | Owner (Ingestion) | Open |

### Sign-off register

| Role | Name | Reads | Decision | Date |
|---|---|---|---|---|
| Owner | Amaan | end to end | Submitted | not yet |
| Reviewer | Amaan (named by the owner, 16 December 2026) | end to end | | |
| Approver | Amaan (named by the owner, 16 December 2026) | §20 decisions | | |
| TL | Vijay | D-1, IOQ-12 | **Signed** (recorded on the owner's instruction): the TL's repository decision stands, the workers have their own repository; the HLD says the same | 2026-12-16 |
| Peer: R&G workers (`llm-retrieval-generation-workers`, the HLD's "Worker Pool") | The owner of that repository (R&G) | §3, §5, §13.2, §16 against PAT | Checked by the R&G session: 36 rule ids read, 4 differences found and corrected here (required checks, engine-bump, OWASP job, runbook ids), 3 cites changed to "extends" (WA-16, WB-3, WV-5), the codec server not copied. **Signed** by the owner on 16 December 2026 with the corrections applied; the R&G session has not re-read them | 2026-12-16 |
| Peer: Ingestion engine | Ingestion engine owner | §4 (EA-1 to EA-11) | Checked by the Ingestion session: the 28 functions equal the Ingestion LLD's table and 6 are in the engine snapshot (rev 0.7: 16 are in the snapshot of `engine-v0.3.0`; the signature is of the 16 December reading). **Signed** by the owner on 16 December 2026 | 2026-12-16 |
| Peer: Workflow Engine | Workflow Engine team | §5.1, §5.5, §13.4 | **No new signature needed.** Their written answers WE-1 to WE-9, given for the R&G workers on the same cluster, already cover what they own (one namespace per domain and per environment; a certificate and key from mounted files; worker versioning set on the worker) and agree with this design. By their own answer the namespace names, certificates, search attributes, retention and server version are the cluster operator's, so IOQ-1, 2, 3 and 8 moved to Platform | 2026-12-16 |
| Peer: Platform (also the cluster operator) | to be named | §5.1 (namespaces, certificates, retention, server version), §9.1, §13.3, §13.5, §15, §16 | | |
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
| `wait` | Admission refused for now, or IAM's cache must expire at a tenant purge (§6.3); carries seconds | Sleep, ask again |
| `refuse` | The engine will not go on and says why: IAM did not answer `404` at a tenant purge (ING ID-38). Not a failure and not a quarantine | The erase ends `refused` and alerts (§6.3) |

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
| `parse` timed out on every attempt, or used its whole `schedule_to_close` budget | `parse_timeout` / `stage_timeout` | IWH-5, IWA-10, ING §22.2, ID-39 |
| Another step timed out on every attempt | `stage_failure` / `stage_timeout` | IWH-5 |
| Active time past `WORKFLOW_ACTIVE_BOUND_SECONDS`, while at `parse` | `parse_timeout` / `workflow_timeout` | IWH-6 |
| Active time past `WORKFLOW_ACTIVE_BOUND_SECONDS`, while at any other step | `stage_failure` / `stage_timeout` (IOQ-26) | IWH-6 |
| Non-exempt hold past the liveness bound during `embed_store` | `embed_failure` or `store_failure` / `retry_exhausted` | IWH-3 |
| Non-exempt hold past the liveness bound elsewhere | `stage_failure` / `hold_timeout` | IWH-3 |

---

## 20. Appendix — Decision Register

Every decision has a source and an approver. On 17 December 2026 the owner decided every row below (the TL may override). Where another team is also the approver, that team still confirms and the row says so. This register is not a signature: the signatures are in §18.

| # | Decision | Reason and source | Approver | Status |
|---|---|---|---|---|
| LI-1 | Workflow type names `IngestVersionWorkflow`, `ReindexVersionWorkflow`, `EraseScopeWorkflow`, `PromotionCopyWorkflow`; ids from ING ST-4; re-index under the version's ingest id family | One workflow per version across a retry (ING ST-4); names fixed for replay (IWV-2) | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-2 | Two work queues, `llm-ingestion` and `llm-ingestion-erase`, each with a control queue | ING ID-31, WK-9; WPL LW-16 for the control queue (D-3) | Lead, Platform | Decided by the owner, 17 December 2026 (the TL may override); Platform to confirm |
| LI-3 | All four workflows auto-upgrade with patch markers and a replay gate | Exempt holds and the tenant soak can wait for days (D-5; WPL LW-12) | Lead, Workflow Engine team | Decided by the owner, 17 December 2026 (the TL may override); the Workflow Engine team to confirm |
| LI-4 | Continue-as-new only when suggested, only inside a hold wait, carrying a `Continuation` | Bounded history (WPL LW-13) | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-5 | Admission is the engine's (`admit_version`, the per-tenant cap in the database; the round-robin is deferred, ING §17.3), not a `TenantSlots` workflow | PAT: copy the idea, not the mechanism; ING ID-23, OQ-36 | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-6 | One database login per deployment, both in `ing_activity` | Rotation, audit and a later grant split (IOQ-4) | Platform | Decided by the owner, 17 December 2026 (the TL may override); Platform to confirm |
| LI-7 | Separate ServiceAccount, IRSA role, login and NetworkPolicy per deployment; the erase worker cannot unwrap keys or read sources; the ingest worker cannot delete object versions or write the ledger | Least privilege; ING SEC-10, §8.6 | Platform, Security | Decided by the owner, 17 December 2026 (the TL may override); Platform and Security to confirm |
| LI-8 | Hold, quarantine, gone and wait are normal activity results, not failures | No failure text in history; no retry confusion (WPL §4.4) | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-9 | The workflow quarantines at the liveness and active bounds itself; ING J1 is the backstop | A clean end with the right reason, without a cancel from a sweep (IWH-3, IWH-6) | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-10 | Cancellation is a workflow command plus the workers' `await_closed` activity; nothing proceeds before every id is closed | The engine has no Temporal (D-2); ING ST-4 | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-11 | `EraseScopeWorkflow` ids allow a duplicate after close | A ledger replay after a restore re-runs the same id (ING §8.6, J8) | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-12 | `PromotionCopyWorkflow` learns of C-I10 by reading the job row on a timer, not by a signal | The row is the truth; no signals in this service (§5.2) | Lead, R&G | Decided by the owner, 17 December 2026 (the TL may override); R&G to confirm |
| LI-13 | The shutdown grace (300 s) is shorter than the parse start-to-close; a parse resumes from its cache on another pod | ING §17.3; rollouts do not wait hours | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-14 | One image and one chart for both deployments; `WORKER_ROLE` selects queues, slots and activities | PAT; one build to pin and scan | Lead | Decided by the owner, 17 December 2026 (the TL may override) |
| LI-15 | Test doubles: the real engine and real stack are the evidence; scripted activity results only for Temporal mechanics no real system can produce on demand; no S3 emulator and no model stub (§17.1a) | The owner's no-fakes rule (ING CONTRIBUTING); IOQ-18 | Owner | Decided by the owner, 17 December 2026 (the TL may override); closes IOQ-18 |
| LI-16 | `parse` has one `schedule_to_close` budget of 9,000 s for all its attempts, below the 14,400 s workflow bound; the quarantine on expiry is `parse_timeout` / `stage_timeout` (IWA-10) | ING ID-39 (decided by the owner) fixes the rule; the number is this document's proposal until the OCR benchmark | Owner; TL for the OCR figure | Decided 17 December 2026 as a design default; the benchmark's figure replaces it (IOQ-11 stays open) |
| LI-17 | A tenant erase checks IAM I-17 after the soak and ends `refused` unless IAM answers `404` (§6.3) | ING ID-38 (a design default, confirmed by the owner on 17 December 2026); IOQ-15 | Owner, IAM | Decided by the owner, 17 December 2026 (the TL may override); closes IOQ-15 |
| LI-18 | The worker deployments are stopped for a database restore; the erase deployment returns first for the ledger replay, then the ingest deployment; `DR_MODE` stays a setting of the service (§16.7) | No engine function checks `DR_MODE`; a running worker would write into a database being replaced; IOQ-17 | Owner, Platform | Decided by the owner, 17 December 2026; Platform to confirm (IOQ-17) |
| LI-19 | The work activities of the ingest, re-index and promotion workflows wait for cancellation (`WAIT_CANCELLATION_COMPLETED`); control and erase activities use `TRY_CANCEL` (IWA-11) | With `TRY_CANCEL` a cancelled workflow closes while its activity still runs, and a tender or tenant erase runs no fence (ING ID-33), so a late write could land after the erase's first delete. The Worker Pool uses `TRY_CANCEL` for every activity (WPL §5.6) | Owner, engine owner | Decided by the owner, 17 December 2026 (the TL may override) |

---

## 21. Appendix — Invariant Index

### 21.1 Cross-cutting invariants

| # | Invariant |
|---|---|
| IW-1 | No content in workflow input, activity results, heartbeat details, search attributes, failures, logs, spans or metric labels, and no tenant, tender, document or version id in a log field, a span attribute or a metric label (IWD-6, IWS-5, IWS-6, ING INT-8). The `key_unwrap` line is the one named exception |
| IW-2 | Every read and write is an engine call; this repository has no data access of its own (IWD-3) |
| IW-3 | Erasure never runs on, or waits for, the ingest queues (IWQ-2, ING WK-9) |
| IW-4 | Nothing is fenced, erased or superseded before every workflow to be cancelled is closed (IWC-6, ING ST-4) |
| IW-5 | A busy dependency never quarantines a document before the liveness bound; exempt holds never do (IWH-2 to IWH-4, ING INT-9) |
| IW-6 | Every wake re-reads the row; a gone version ends quietly (IWH-8, §8.6) |
| IW-7 | Every workflow change replays every recorded history (IWV-1, IWV-3) |
| IW-8 | A cancelled workflow writes nothing on the way out (IWC-2) |
| IW-9 | A tenant is purged only after IAM has answered `404` with the code `TENANT_NOT_FOUND` (§6.3, ING ID-38); a `404` with any other code is a refusal. Any other answer, or none, deletes nothing |
| IW-10 | One metrics identity per process, set before the engine is built (IWD-10) |

### 21.2 Families

| Family | Range | Concern |
|---|---|---|
| IWD | IWD-1 to IWD-12 | Layers (§3.3) |
| IWB | IWB-1 to IWB-9 | Engine boundary (§4.5) |
| IWQ | IWQ-1 to IWQ-6 | Queues (§5.3) |
| IWT | IWT-1 to IWT-5 | Determinism (§5.4) |
| IWV | IWV-1 to IWV-7 | Versioning (§5.5) |
| IWA | IWA-1 to IWA-11 | Activities (§5.6, §7.1) |
| IWH | IWH-1 to IWH-9 | Holds and waits (§8.1) |
| IWC | IWC-1 to IWC-9 | Cancellation (§8.4, §8.5) |
| IWE | IWE-1 to IWE-3 | Erase gate (§6.3) |
| IWS | IWS-1 to IWS-12 | Security (§13) |
| IWAL | IWAL-1 to IWAL-6 | Alerts (§14.5) |
| EA | EA-1 to EA-11 | Asks of the engine (§4.7) |
| D, LI, IOQ | D-1 to D-8, LI-1 to LI-19, IOQ-1 to IOQ-33 | Deviations, decisions, open questions |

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
| ID-37, §17.2 | One namespace per service; admission by ServiceAccount and pod label | §13.5, §16.1 | Chart check; identity simulation |
| ID-38 | IAM I-17 is checked before a tenant purge deletes | §6.3, IW-9 | Time-skipping: `proceed`, `wait`, `refuse` |
| ID-39 | One `schedule_to_close` budget for `parse` | §5.6, IWA-10 | Workflow test; the "must equal" contract (IWH-9) |
| ID-40 | The key-prefix check runs first, before any R&G call | §4.2, EA-11 | Real engine |
| ID-41 | The placement is kept in the ledger row; the engine builds each filter from it, never from a scope token | §4.2, §9.3 | Contract; real engine |
| ID-42 | Heartbeat and stop in the signature of every long function | IWB-8, EA-9 | Contract test |
| ID-43 | `source_delete` runs on the erase deployment (a note in ING, deferred with promotion; the placement is proposed here) | §5.3, §6.4 | IWQ-2 test, when promotion is built |
| DEP-4, DEP-8, DEP-9 | Database, observability and events only through the platform libraries | IWD-3, IWD-5, IWD-9, IWD-10 | Architecture tests (§17.4) |
| §22.3 (ID-36) | The closed list of hold reasons | §8.2 | Unit: an unknown code alerts |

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
| 0.5 | 2026-12-16 | **Re-sync to Ingestion LLD rev 0.13 and the peers, with evidence for each open item (the owner's request).** *Sources:* HLD v0.40 (§5.4a, §5.7, §17.1, namespaces), ING rev 0.13 at `92083a0` (PR #2), WPL rev 0.24, R&G LLD rev 2.205, PEL, IAM PR #84, the Workflow Execution Service LLD, Tender's reply of 15 December. All 91 ING ids and 59 ING sections cited were checked by script against ING (one id, CFG-1, is defined in prose, not as a row); table columns, fences, cross-references and the 16 hold codes (equal to ING §22.3) were checked the same way. *Absorbed from ING:* ID-37 (namespace per service), ID-38 (IAM I-17 before a tenant purge: `erase_should_proceed` now answers `proceed`, `abandon`, `wait` or `refuse`; the `refuse` outcome and the `refused` end), ID-39 (one `schedule_to_close` for `parse`, IWA-10, D-8), ID-40 (EA-11), ID-41 (placement, not token), ID-42, ID-43 (`source_delete` on the erase queue), §22.3 (`tenant_collection_unresolved` no longer raised; tenant-level versions are not held). *Corrected:* the Ingestion Service namespace is `llm-ingestion`, not `llm-rag`; the `quarantine_version` argument order is `reason, stage, cause`; `EraseInput.not_before` and `PromotionInput.deadline` were used but not declared; the R&G routes per worker; the HLD cites that moved (§5.4a, §5.7). *Engine status:* §4.2a and the State table say what engine 0.2.0 has (6 of 28 functions). *Platform and the TL's rules:* IWD-3, IWD-5, IWD-9 and IWD-10 bring the TL's library rules and the metrics identity; §13.5 carries the key-service design, the audit line and the unplaced daily archive (IOQ-14). *Decisions with evidence, not decided:* the test doubles (LI-15), the parse budget number (LI-16), the IAM refusal (LI-17), the restore procedure (LI-18). *Open items:* IOQ-6 closed (deferred), IOQ-10 partly closed, IOQ-14 to IOQ-19 added; IOQ-1, 2, 3, 8, 9, 11 stay open because the Workflow Engine team, Platform or a measurement owns them. *After the R&G workers' review of 16 December:* the required checks are the six of the ruleset (verified on this repository) plus one approving review, with `Validate / Dependencies` running but not required; `engine-bump` starts manual only; the runbook ids RB-W1 to RB-W10 are this document's own; the codec server is not copied (Platform's, IOQ-5); WA-16, WB-3, WV-2, WV-5 and WQ-3 are cited as "extends". After a five-reviewer pass on 16 December 2026: activities of cancellable workflows wait for cancellation (IWA-11); a gate before every erase scope (IWE-1 to IWE-3); no tenant, tender, document or version id in a log field, a span or a label (IWD-6); closed lists and id patterns for what the engine returns (IWB-9); no patch moves a destructive command ahead of its gate (IWV-7); the codec encrypts payloads only (IWS-11); per-role credentials (IWS-12); EA-12 and LI-19 added; wording fixes. S4 to S6 are signed; the rest are not **Amended 17 December 2026, before any commit:** EA-12 (`mark_purge_refused`) dropped for launch by the owner, which makes the engine owner's signature on EA-1 to EA-11 current again; the owner's decisions recorded (IOQ-15 to IOQ-19 and LI-1 to LI-19, subject to the TL and to Platform on LI-18); `key_access_denied` added as the 17th hold code (IOQ-16; ING §22.3 amended, not built); §13.5 and IOQ-14 rewritten for Platform's new library (`platform-encryption-py` `0.1.0rc1`: public, synchronous, document key only); IOQ-21 (the binding row of a duplicate; closed the same day: Platform's LLD §4.4, §4.6, §8.4 say the original's row id) and IOQ-22 (the library's release) added; the cites to the Ingestion Service moved from the deleted branch to `main` at `cc9108f`. |
| 0.6 | 2026-12-18 | **Decisions of the build report taken as recommended (the owner's word).** Continuation travels in the workflow memo (§4.3, §5.7, §6.1); a repeat of `quarantine_version` returns the same `quarantine` outcome with `already` = 1 (§7.2, EA-1); NetworkPolicy egress is DNS only until Platform gives rules (§13.5, §16.1); the chunk-set direction is recorded, not built (§6.1); the placement stays in the ledger row (§4.2, §9.3, ID-41); Worker Deployment wiring is left unwired until PL-6 closes (§5.5, IOQ-8); IOQ-26 is decided as stated; §6.2 accepts `quarantined` and `parsing`; `unclassified` replaces `hold_unknown_code` and `admission` is an exempt hold (§8.2); `await_closed` counts only `ok`/`closed` as closed (IWC-7); cancel latency is 24 s or 48 s, not 20 s (§5.6, IWA-11, IWC-1, IWC-7, §7.3); `outcome` and `end` label values, with `held` (§14.1); the erase workflow records no hold and ends `held` (§6.3); `worker.py` is a named exception to IWD-11 (§3.3); `IAM_BASE_URL` exists (§15); the four `refuse` codes (§4.2, IWE-1). New open questions IOQ-27 to IOQ-30 (audit sink, codec key rotation, `restart`, Python range). Nothing is signed |
| 0.7 | 2026-12-20 | **The engine is pinned by its tag.** The Ingestion Service merged pull request #4 (engine 0.3.0, 16 of the 28 functions) and the owner's word created the annotated tag `engine-v0.3.0` on `552a5c3` (§4.6, IOQ-19 closed). §4.2a lists the 16 functions and the 12 not built; §4.7 says EA-1 to EA-9 and EA-11 are built and EA-10 is not (IOQ-10: 10 of 11); the header, IWD-10, the sign-off row and the slice table follow. `make engine-pin-check` checks that the tag peels to the locked commit. Nothing is signed |
| 0.8 | 2026-12-22 | **Local, unmerged: the tenant erase and the engine 0.4.0 working tree (the build agent's edit, not the owner's revision).** §4.2a and §4.7 (engine 0.4.0), §5.5 (the first patch), §6.3 (as built: the tenant scope, the quiet-pass rule), §14.7 (`restart`, `replay-live`), §17.1a (floci for Built), §17.2 (the replay set), IOQ-29 and the new IOQ-31, IWQ-1 (`task_queue_for` still absent). No decision is taken here: IOQ-29 and IOQ-31 are the owner's |
| 0.9 | 2026-12-22 | **Local, unmerged: the ingest stages and the tenant hardening of engine 0.4.0 (the build agent's edit, not the owner's revision, and no decision).** §4.2a (`parse`, `chunk`, `embed_store`: 21 of the 28; the three engine behaviours of the tenant hardening), §4.3 (`Outcome.ref` and `ids`, `Continuation.ir_ref` and `set_ref`), §5.5 (the four patches), §6.1 (as built: the run goes on to the first step that is not built and ends `resolved` or `chunked`), §6.2 (the re-index runs `parse` and `chunk`; `keep_ir` unused), §6.3 (the soak is the engine's wait and is not counted toward the IAM refusal; a refused tenant step asks the gate again), §7.2, §8.2 (`parse` records `key_access_denied`), §13.2 and §15 (the `OPENBAO_*` settings replace `KEY_SERVICE_*`, tied to the tag), §17.9. New open questions IOQ-32 and IOQ-33; IOQ-30 notes the prepared move. `intake_checks` and `enrich` are not built and nothing here fakes them |

---

## 24. Appendix — Build Slices and Critical Path

Estimates are not given: no person has estimated this work. The order follows ING §27, because each workers slice wraps the engine functions that ING's slice builds. Each slice ends with something a reviewer can run.

### 24.1 Slices

| Slice | Content | Gating | Demonstrable at the end |
|---|---|---|---|
| 0 Skeleton | Into the created repository: `uv` workspace, `make ci` gates, architecture tests (IWD-1 to IWD-12), the codec and failure converter, `worker.py` for both roles with one metrics identity (IWD-10), the chart with both Deployments, the org's required checks | Repository created (2026-12-10); IOQ-12. Needs no engine tag: the engine is pinned from slice 1 | CI green; a worker of each role starts against a Temporal dev server and refuses to start without its codec key outside dev |
| 1 Workflow skeleton | `IngestVersionWorkflow` as far as `resolve_collection`, on the **real engine** for the built functions (§4.2a) and scripted results for the rest (§17.1a); `version_state` and `gone`; first replay histories | EA-3, EA-6 (**built**); the engine pin (`engine-v0.3.0`, IOQ-19); LI-15 | Time-skipping tests of every branch reached; a real version through `admit_version`, `resolve_collection` and `quarantine_version`; replay in CI |
| 2 Through parse | The engine pin; `admit_version`, `resolve_collection` (with check 1 first, EA-11), `intake_checks`, `parse` with heartbeat, stop and the `schedule_to_close` budget (IWA-10); timeout quarantine | ING slice 2; EA-1, EA-2 (**built**), EA-9, EA-11 (not built); IOQ-7. ING ID-42 notes that ING slice 2 cannot close until this repository is picked up, which this document does | A real version reaches `parsing` and parses; a killed pod resumes; the canary scan passes |
| 3 Chunk and enrich | `chunk`, `enrich` | ING slice 3 | Deterministic chunk sets through Temporal |
| 4 First searchable document | `embed_store` (steps 1 to 11) | ING slice 4; ING OQ-33 | A fixture document to `indexed` through Temporal on the real engine |
| 5 Lifecycle | The full hold loop, exempt holds, the bounds, admission (EA-4), supersession (EA-7) with `await_closed`, `ReindexVersionWorkflow` | ING slice 5 | Failure injection rows pass; fairness under a burst |
| 6 Erasure | `EraseScopeWorkflow` for all three scopes, the soak, the IAM check (EA-8, ING ID-38), the quiescence loop (EA-5); the erase worker's own identity | ING slice 6; IOQ-4, LI-7; the IAM caller enabled for `llm-ingestion-workers-erase` (IAM PR #84, merged, disabled by default) | A purge during a parse ends at zero with two verifies; a tenant erase proceeds, waits and refuses on IAM's three answers; the identity simulation passes |
| 7 Scanned lane | Parse timeouts and pod memory from the OCR benchmark | ING slice 7, OQ-5; IOQ-11 | Measured parse figures in `tuning.py` and the chart |
| 8 Hardening and promotion | `PromotionCopyWorkflow` (out of launch, ING D-7; built later), load test, `patch-audit`, runbooks RB-W1 to RB-W10, the nightly replay | ING slice 8, ING D-7 | A promotion rehearsal against R&G; a rollout and a rollback in staging |

### 24.2 Critical path of answers from outside the team

| Answer | Blocks | Owner |
|---|---|---|
| The engine functions not yet built: `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store` and EA-10 (IOQ-10, §4.2a) | Slices 2 to 6 for those functions; EA-1 to EA-9 and EA-11 are built, and the tag `engine-v0.3.0` exists (IOQ-19) | Ingestion engine owner, TL |
| Kubernetes namespace, IRSA roles, logins, CI secrets and branch rules in the created repository (ING OQ-2, IOQ-4) | Slice 0 in CI; slice 6 identity | Platform |
| Temporal namespace, certificates, authorizer, Worker Deployments (IOQ-1, IOQ-2, IOQ-8) | Any deployment | Cluster operator (Platform); the Workflow Engine team answered for the pattern (§18) |
| The OCR benchmark (ING OQ-5) | Slice 7 | Ingestion, Platform |
| A real S3 bucket, and the ledger bucket with Object Lock (ING OQ-23) | The S3 steps of slices 2, 4 and 6, which are proven on no emulator (LI-15) | Platform |
| Platform Security's eight criteria for production decrypt (PEL PE-OQ-11), and Tender adopting Platform's document key and context encoding (IOQ-23, §13.5) | Production decrypt for the ingest worker | Platform Security, Platform, Tender |
| Platform's confirmation of the restore order (LI-18, IOQ-17); the owner's decisions of 17 December 2026 on LI-15 and IOQ-15 to IOQ-18 are recorded | The restore procedure | Platform |
| A reviewer and an approver named (ING D-0); sign-off | Sign-off of this document | TL |
