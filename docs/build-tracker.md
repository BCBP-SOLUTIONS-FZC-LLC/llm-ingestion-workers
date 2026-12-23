# Build tracker: Ingestion Workers

**Purpose.** One list of everything that must be built and proven for launch, so progress is measured against something fixed. It is derived from the Ingestion Workers LLD (`docs/lld/llm-ingestion-workers-lld.md`, rev 0.5, §24.1 slices, the rules of §3 to §16, the tests of §17 and the registers of §18 and §20) and mirrors the build tracker of the Ingestion Service (`docs/build-tracker.md` in `llm-ingestion`). It replaces guessing. **Code is written and passes locally but none of it is merged, so every Built and Proven tick below is still empty; section 7 lists what is written.** The Ingestion Service tracker keeps a short parked list for these workers (its section 2, B0 to B8); this file is the detailed one and replaces it.

## Status at a glance

*Updated 20 December 2026, and 22 December 2026 (the engine's working tree 0.4.0; see section 7 and the last paragraph below). `main` is at `0075348`; the code is on the branch `feat/ingestion-workers-build` (its pull request was closed and is to be raised again; section 7). Hand-kept until the repository has code; then a generator like the service's `make tracker-status` can take over. The numbers come from the Count command below.*

**Launch items: 57 rows, each worth the same (W0 to W8)**

| Measure | Rows | Share |
|---|---|---|
| Built (code merged, `make ci` green) | 0 of 57 | 0% |
| **Proven on the real thing (the headline)** | **0 of 57** | **0%** |
| Can start now (every real thing it needs exists here) | 19 | 33% |
| Partly: the unit part now, the rest waits | 13 | 23% |
| Waits on another team or on an unbuilt engine function | 25 | 44% |

**By slice**

| Slice | Rows | Built | Proven | Yes | Partly | Waits |
|---|---|---|---|---|---|---|
| W0 Skeleton | 15 | 0 | 0 | 13 | 2 | 0 |
| W1 Workflow skeleton | 9 | 0 | 0 | 3 | 2 | 4 |
| W2 Through parse | 6 | 0 | 0 | 0 | 3 | 3 |
| W3 Chunk and enrich | 1 | 0 | 0 | 0 | 0 | 1 |
| W4 First searchable document | 2 | 0 | 0 | 0 | 0 | 2 |
| W5 Lifecycle | 10 | 0 | 0 | 2 | 4 | 4 |
| W6 Erasure | 5 | 0 | 0 | 1 | 2 | 2 |
| W7 Scanned lane | 2 | 0 | 0 | 0 | 0 | 2 |
| W8 Hardening | 7 | 0 | 0 | 0 | 0 | 7 |
| **Total** | **57** | **0** | **0** | **19** | **13** | **25** |

**What stands behind these rows.** The workers wrap the engine of the Ingestion Service: 16 of its 28 functions exist (engine 0.3.0, pinned by the tag `engine-v0.3.0`; ten of the eleven asks EA-1 to EA-11). The Ingestion Workers LLD (rev 0.5, merged) has 19 decisions, all taken by the owner, and 26 open questions: 7 closed, 2 partly closed, 14 open, 1 proposed. Code for 44 rows is written and passes locally but is not merged (section 7), so the Built and Proven counts stay at 0 until it is. The first slice, W0, needs only one decision (the Python range) and no engine tag. Section 2 lists who each waiting row waits on.

**22 December 2026, the engine 0.4.0 in the Ingestion Service's working tree.** Its `delete_objects`, `delete_caches`, the tenant scope on the erase steps, `erase_tenant`, `list_tenants` and the sweeps J1 to J6 and J8 exist there (27 public functions; 18 of the 28 the workers wrap), uncommitted and with no tag `engine-v0.4.0`. Still missing in it: `intake_checks`, `parse`, `chunk`, `enrich`, `embed_store`, `copy_pass`, `catch_up_pass`, `report_result`, `promotion_state`, `source_delete`, and `task_queue_for`. Seven rows moved to written against it or beside it (W5.7, W5.9, W6.1, W6.2, W8.4, W8.5, W8.7; section 7). **Nothing written against 0.4.0 can merge before the engine change is merged, `engine-v0.4.0` is tagged and the pin, `uv.lock` and the snapshot are bumped.** The committed pin is still `engine-v0.3.0`.

**Later on 22 December 2026, the same working tree gained `parse`, `chunk` and `embed_store`** (30 public functions; 21 of the 28 of the Ingestion Workers LLD §4.2), moved to Python 3.14 (`requires-python >=3.14`) with `platform-fastapicommon` 0.10 and `platform-encryption` 0.2.1 (the decrypt is inside `parse`), hardened the tenant erase (the soak is the engine's wait; a delete runs only for a tenant that is purging) and replaced the key service settings by `OPENBAO_*`. The workers now wrap the three stages and run `parse` and `chunk` (section 7); `intake_checks` and `enrich` are still not built, so **no run reaches `embed_store` and none ends indexed**: an ingest of a `received` version ends `resolved`, of a `parsing` one `chunked` (Ingestion Workers LLD 6.1). Three rows moved to written (W2.3, W2.6, W5.2), three to partly (W3.1, W4.1, W4.2). The move to Python 3.14 and the pins is prepared in a scratch copy and not applied (it waits for the tag; section 7, last paragraph).

## How to read this tracker

**Two ticks per item**

| Tick | Meaning |
|---|---|
| **Built** `[l]` | The code is merged on `main` and `make ci` is green. **No fakes:** a check may not use a stand-in, stub or placeholder for another team's service or for a store. The one allowance is LI-15 (Ingestion Workers LLD §17.1a): Temporal's time-skipping environment may be given scripted activity results for what no real system can produce on demand (a 30-day hold, a cancel racing an acknowledgement, a clock edge). Such a test names its real-engine twin and never counts as evidence |
| **Proven** `[x]` | It has run on the real thing named in the fourth column (a real Temporal server, the real engine on real Postgres and Qdrant, a real document, a real peer service), and the run is written in section 6 |

**How the percentage is worked out.** Every launch item weighs the same. Built % = Built ticks ÷ items. Proven % = Proven ticks ÷ items. **Proven % is the headline number**; Built % is how much code exists. Deferred items (section 3) are not counted. If an item is split, add rows; never edit the total by hand.

**Start now?** says whether the item can start today against real things only. "Yes" means every real thing it needs exists or can be run on this machine. "Partly" and "Waits" name what is missing and who provides it. The engine functions the workers wrap are built by the Ingestion Service (its tracker, A0 to A8); a worker row that wraps one waits for it.

**How to update.** Change a tick in the same pull request as the code, and write the evidence in section 6. If the Ingestion Workers LLD changes, change the rows in the same pull request.

**Count it:**

```
awk -F'|' '/^\| W[0-9]\./ && NF==9{n++; if($7~/[lx]/)b++; if($8~/x/)p++; if($6~/Yes/)y++} END{printf "items %d, built %d (%.0f%%), proven on real %d (%.0f%%), can start now %d (%.0f%%)\n", n,b,100*b/n,p,100*p/n,y,100*y/n}' docs/build-tracker.md
```

## 1. Launch items

### W0 Skeleton (LLD slice 0)

Gated by: the Python range (the TL; Ingestion Workers LLD §3.5), IOQ-12 (closed). Needs no engine tag.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W0.1 | Repository scaffold: `uv` workspace root and member `ingestion`, `pyproject.toml`, `uv.lock`, the `src/llm_ingestion_workers/` layout (§3.2) | `uv sync --locked` is clean; `make lock-check` | Runs in the organisation's required checks | Partly: needs the Python range, 3.14 and above or 3.14 only (TL) | [ ] | [ ] |
| W0.2 | `Makefile` with the Worker Pool's targets and `patch-audit`: `setup`, `install-hooks`, `lock`, `lock-check`, `fmt`, `lint`, `typecheck`, `vuln-check`, `arch`, `replay`, `record-histories`, `engine-tag-clone`, `real-engine-test`, `metrics-lint`, `chart-check`, `metrics-inventory`, `test`, `test-ci`, `cover-check`, `ci`, `build`, `docker-build`, `trivy` (§16.8) | `make ci` is green on the skeleton; `make help` lists every target | Same in the required checks | Yes | [ ] | [ ] |
| W0.3 | Architecture tests by AST: IWD-1 to IWD-12 and IWB-1 (layers; no database, S3, Qdrant or HTTP client; no `pgcommon` or `eventcommon`; no `logging`, `prometheus_client`, `opentelemetry` or `print`; `temporalio` confined; one module imports `ingestion`; metrics initialised before the engine is built) (§3.3, §17.4) | A deliberate bad import of each kind fails the build | Same | Yes | [ ] | [ ] |
| W0.4 | Plain types `types.py`: `IngestInput`, `ReindexInput`, `EraseInput`, `PromotionInput`, `Outcome`, `Continuation`; no text field; `test_types_and_payloads` (§4.3, IWS-5) | The test scans every field name and fails on one that could carry text | Same | Yes | [ ] | [ ] |
| W0.5 | `queues.py`: the four queue names and the role-to-queue table; the registration lists per role; a test that no erase activity is on an ingest queue and the reverse (§5.3, IWQ-1 to IWQ-6) | Registration-list test | Registered on a real Temporal dev server | Yes | [ ] | [ ] |
| W0.6 | `config.py`: validated settings, derived queue and deployment names, the validation rules, refusal to start with the other role's credential (§15, IWS-12) | A start test per missing or wrong value | Same in a real cluster | Yes | [ ] | [ ] |
| W0.7 | Payload codec (AES-256-GCM, the key id as associated data, key from a mounted file, `KeyProvider` port) and the failure converter with `encode_common_attributes=True` (§13.2, IWS-6 to IWS-8) | Round-trip and failure tests | End to end against a real Temporal dev server | Yes | [ ] | [ ] |
| W0.8 | `worker.py` for both roles: a work worker and a control worker on one client; one metrics identity set before the engine is built; refuses to start without TLS, codec key or namespace outside dev (§3.4, IWD-8, IWD-10, §15) | Start tests, including the wrong-order test | Starts against a real Temporal dev server | Yes: the engine build itself waits for W1.1 | [ ] | [ ] |
| W0.9 | Ops server: `/health`, `/live`, `/ready` (both workers polling and staying so, certificate not expired, engine pools answer) and `/metrics` (§16.2) | Probe tests | Same on a real cluster | Yes | [ ] | [ ] |
| W0.10 | Observability: workflow-side metrics on `workflow.metric_meter()`, activity-side metrics through `fastapicommon`, all 14 of §14.1 as Tier 3 `llm_ingestion_workers_*`, the runtime's global tags for the central labels, the tracing interceptor, structured logs (§14.1 to §14.4, IWD-12) | Unit tests; every metric passes the registry's `check_custom` | `make metrics-lint` (`check`, then `check --strict`) over both real scrapes; central labels on every series | Yes | [ ] | [ ] |
| W0.11 | Helm chart: one Deployment per work queue, a ServiceAccount, secrets, codec key and Temporal TLS secret per role, probes, named metric ports, PodMonitor (off by default), NetworkPolicy, `parseRuntimeClassName` (§16.1, §13.5) | `helm lint`, `kubeconform`, `test_chart` (no role mounts the other's secret) | Deploys to a real cluster | Partly: render and lint now; a real cluster waits for Platform | [ ] | [ ] |
| W0.12 | `Dockerfile`: one image, base pinned by digest, locked `uv sync`, the private engine by BuildKit secret, non-root uid 10001, read-only root (§3.5, §4.6, §13.3) | `make docker-build`; Trivy clean | Built, scanned and signed in CI | Yes | [ ] | [ ] |
| W0.13 | GitHub Actions copied from `llm-ingestion`: `ci.yml`, `release.yml`, `engine-bump.yml` (manual only), `vuln-scan.yml`, `changelog-check.yml`, `validate-quality`, `validate-test`, `validate-dependencies`; the six required checks; `Push image` on merge; the PR summary with the coverage; the coverage gate at 95 percent (§16.8, §13.6, §17.8) | `actionlint` is clean; every check runs on a pull request | The required checks green on `main` | Yes | [ ] | [ ] |
| W0.14 | Repository files: `README.md`, `CHANGELOG.md`, `VERSIONING.md`, `CONTRIBUTING.md`, `.claude/CLAUDE.md`, `CODEOWNERS` (Vijay only), a pull request template, Dependabot kept disabled (§3.2) | Files exist; the changelog check passes | Same | Yes | [ ] | [ ] |
| W0.15 | ADRs (the engine port, the payload codec, workflow numbers as code, the named exceptions of IWD-12) and `docs/module-map.md` (§3.2) | Files exist | Same | Yes | [ ] | [ ] |

### W1 Workflow skeleton (LLD slice 1)

Gated by: the engine pin, EA-3 and EA-6 (built in engine 0.3.0), LI-15.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W1.1 | The engine pin: the annotated tag `engine-v0.3.0` in `llm-ingestion`, the pin in `pyproject.toml` by tag, `uv.lock` records the revision, CI checks that the tag peels to it (§4.6, IOQ-19) | Lock and peel checks pass | Same | Written: the tag `engine-v0.3.0` exists (created 20 December 2026, on `552a5c3`); the pin, `uv.lock` and `make engine-pin-check` are in the branch (section 7) | [ ] | [ ] |
| W1.2 | `EnginePort` and the one adapter `activities/engine_api.py`; the contract test: `tests/contract/engine_api_snapshot.json` byte-equal to the engine's at the tag, and the real engine's shape compared in a subprocess (§4.5, IWD-11, IWB-2, IWB-4) | A moved shape fails the test | Against the installed real engine | Waits: W1.1 | [ ] | [ ] |
| W1.3 | `_guard.run_activity`: outcome mapping, fixed messages, no `details`, no chaining, codes outside the closed lists become `unclassified` (§4.4, IWB-9, IWS-6) | A unit test per row of §4.4 | The real engine's errors mapped | Partly: the unit part now; the real errors wait for W1.1 | [ ] | [ ] |
| W1.4 | `tuning.py` workflow constants and the contract test that each "must equal" constant matches the Ingestion Service's default (§15, IWH-9) | The test fails when one differs | Same at the pinned tag | Partly: reads the service at the pin (W1.1) | [ ] | [ ] |
| W1.5 | Activity wrappers for the six functions built first: `admit_version`, `version_state`, `resolve_collection`, `record_hold`, `release_hold`, `quarantine_version`, with the timeouts of §5.6 (§4.2a, §7.2) | Wrapper unit tests | Each against the real engine on real Postgres 19 and Qdrant, and R&G's real service for `resolve_collection` | Waits: W1.1 and the real stack (R&G's service) | [ ] | [ ] |
| W1.6 | Workflow code rules and the `ActiveClock` (§5.4, IWT-1 to IWT-5) | Workflow tests | Same | Yes | [ ] | [ ] |
| W1.7 | `IngestVersionWorkflow` as far as `resolve_collection`: `version_state`, the `gone` and `not_mine` ends, the admit loop (§6.1) | Time-skipping tests of every branch reached | A real version through admit, resolve and quarantine on the real engine | Waits: W1.1, W1.5 | [ ] | [ ] |
| W1.8 | The replay harness and the first recorded histories, recorded in CI; `make replay` (§17.2, IWV-3, IWS-10) | A changed command order fails | The replay gate in the organisation's checks | Yes | [ ] | [ ] |
| W1.9 | The names-and-order test: workflow, activity, queue and search-attribute names and the order of commands are pinned (§17.4, IWV-2) | A rename fails the test | Same | Yes | [ ] | [ ] |

### W2 Through parse (LLD slice 2)

Gated by: Ingestion Service slice 2, EA-9 and EA-11 (not built), IOQ-7.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W2.1 | The background heartbeat task (every third of the timeout) and the stop token wired to Temporal cancellation and to `SIGTERM` (IWA-3, IWA-4, §7.1) | Heartbeat and stop tests | A real activity stops at a page boundary | Written: the heartbeat port and stop token are the engine's since 0.3.0 (EA-9); a real parse stops at a boundary on a cancel and on a worker shutdown (`test_ingest_stages_real_engine.py`) | [ ] | [ ] |
| W2.2 | Wrappers for `intake_checks`, and `resolve_collection` once it runs intake check 1 first (EA-11) (§7.2) | Wrapper tests | The real engine on real Postgres | Waits: the engine's `intake_checks` and EA-11 (Ingestion Service A2) | [ ] | [ ] |
| W2.3 | The `parse` activity: one slot per pod, start-to-close 7,200 s, one `schedule_to_close` budget of 9,000 s, three attempts, `WAIT_CANCELLATION_COMPLETED`, the shutdown grace (§5.6, §7.3, §12.4, IWA-10, IWA-11) | Timeout and cancel tests | A real document parses; a killed pod resumes from the cache; `SIGTERM` mid-parse | Written against engine 0.4.0 (working tree, untagged): `activities/ingest.py`; a real document parses (the Ingestion Service's public test documents, sealed by Platform's library into floci, read through the stack's OpenBao); a cancel and a shutdown mid-parse leave no IR. Proven needs Tender's real documents and objects (T35), a killed pod and real S3 | [ ] | [ ] |
| W2.4 | The timeout quarantine with registry-valid triples: `parse_timeout` at `parse`, `stage_failure` elsewhere (IWH-5, IWH-6, §19.3, IOQ-26) | A test per row of §19.3, using the engine's `classify` | Against the real engine's registry | Partly: needs the owner's answer to IOQ-26 | [ ] | [ ] |
| W2.5 | Parser sandbox hosting in the pod: non-root, read-only root, memory scratch, no service-account token, no swap (§13.3) | `test_chart` | A child cannot open a socket or read the token (IOQ-7) | Partly: the chart side is written (`test_chart`: non-root, read-only root, memory scratch, no token mount, memory limit = request); the sandbox it hosts is the engine's (Ingestion Service A3, not built) and nodes without swap are Platform's, which no chart test can show | [ ] | [ ] |
| W2.6 | The canary scan across histories, heartbeat details, failures, logs and spans (IWS-9) | The build fails when the canary appears | Same on real histories | Written for `parse` and `chunk` (`test_canary_scan_ingest.py`: a canary in a sealed document's text, scanned in every history, failure, heartbeat, span and log, with the controls); `enrich` does not exist and `embed_store` has no real run | [ ] | [ ] |

### W3 Chunk and enrich (LLD slice 3)

Gated by: Ingestion Service slice 3.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W3.1 | Wrappers for `chunk` and `enrich` (§7.2) | Deterministic chunk sets | Through real Temporal on the fixture set | Partly: the `chunk` wrapper is written and run on real documents (counts, the set's key, a repeat gives the same set); `enrich` waits for the Domain Profile Service and is not built | [ ] | [ ] |

### W4 First searchable document (LLD slice 4)

Gated by: Ingestion Service slice 4, ING OQ-33.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W4.1 | The `embed_store` wrapper (steps 1 to 11 of ING §7.7) returning `cancel_ids` (EA-7), a heartbeat after each batch (§7.2) | Wrapper tests | A fixture document to `indexed` through Temporal on the real engine | Partly: the wrapper is written (counts, `cancel_ids` as matched ids, the batch heartbeat, a shutdown is retryable); on the real engine only its refusals run, because `embed_store` refuses a chunk set no `enrich` has enriched. The store itself needs `enrich`, R&G's service and a Gateway with real models | [ ] | [ ] |
| W4.2 | Tenant isolation through the real engine: two tenants side by side never see each other's rows or points (§17.7) | Isolation tests | Same | Partly: the part that exists without the store is run (two tenants through the workflow at once: each key prefix and row set is its own, a version of the other tenant is `gone`); the rows and points half waits for W4.1 | [ ] | [ ] |

### W5 Lifecycle (LLD slice 5)

Gated by: Ingestion Service slice 5.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W5.1 | The hold loop `run_step`: full jitter, `record_hold` and `release_hold`, the liveness bound, exempt holds, the 17 hold codes, an unknown code alerts (§8.1, §8.2, IWH-1 to IWH-9) | Every hold rule has a time-skipping test | A real stuck version | Partly: the clock tests now; the real holds wait for the engine's stages | [ ] | [ ] |
| W5.2 | The stage that records `key_access_denied` (exempt hold) (§8.2, IOQ-16) | A test per row | The real key service refusing our credential | Written: `parse` records it (engine 0.4.0); a real token with no transit grant on the stack's OpenBao gives the hold, the workflow waits exempt, a cancel ends it with nothing written. A real Platform key service and role (P5, P30) are not available | [ ] | [ ] |
| W5.3 | Admission waits (`admit_version`, built; the cross-tenant order is not) (§8.3) | A wait is not active time | Fairness under a real burst | Partly: the per-tenant cap is built; the cross-tenant round-robin is deferred by the owner (ING §17.3), so the row waits until that is reopened | [ ] | [ ] |
| W5.4 | Supersession and cancel: `cancel_ids`, `cancel_and_await`, `await_closed` (the one activity that uses the Temporal client), `supersede_after_cancel` (EA-7) (§8.4, §8.5, IWC-1 to IWC-9) | A cancel racing an acknowledgement; every error `await_closed` must not read as closed | A real supersession and a real purge during a parse | Waits: the engine's EA-7 (Ingestion Service) | [ ] | [ ] |
| W5.5 | `ReindexVersionWorkflow` and the `prepare_reindex` wrapper (§6.2) | The retry path | A real retry of a quarantined version | Partly: after `prepare_reindex` the workflow runs `parse` and `chunk` and ends `chunked` (real engine, real documents); the retry cannot reach `indexed` before `enrich` exists. `keep_ir` is not used (IOQ-32) | [ ] | [ ] |
| W5.6 | Continue-as-new only when Temporal suggests it and only inside a hold wait, carrying a `Continuation` (§5.7, LI-4) | A 30-day hold across a continue-as-new in the time-skipping environment | A replay of that history | Yes | [ ] | [ ] |
| W5.7 | Patch markers, the patch registry, `test_patches`, and the replay set: a held version across a continue-as-new, a tenant erase before, in and past its gate (§5.5, §17.2, IWV-1 to IWV-7) | Replay and patch tests | The replay gate in CI | Partly: written (the first patch, `erase-objects-and-caches`, and 12 replay tests over 22 recorded histories, a tenant erase in its soak, refused, abandoned and past its gate among them); Proven is the replay gate in CI | [ ] | [ ] |
| W5.8 | The control queue never starves: with every work slot busy, control activities still finish in seconds (§5.3, §17.6) | A test with all work slots busy | A real worker on a dev server | Yes | [ ] | [ ] |
| W5.9 | Operator commands `held`, `cancel`, `restart`, `patch-audit`, each writing an audit record with ids only (§14.7) | Command tests | Against a real namespace with the search attributes | Partly: the search attributes `IngestKind` and `HoldReason` wait for the cluster operator (IOQ-3); `restart` is written against the Ingestion Service's starter (attempt 0 only, IOQ-29) | [ ] | [ ] |
| W5.10 | The failure-injection rows (§17.6): kill a pod mid-parse and mid-task, Postgres down 10 minutes, Temporal down 10 minutes, Gateway `429`, R&G `409` for 48 hours, a purge during a parse | Each row passes | The real stack | Waits: W2 to W4 and the real stack | [ ] | [ ] |

### W6 Erasure (LLD slice 6)

Gated by: Ingestion Service slice 6, IOQ-4, LI-7, the IAM caller enabled for the erase ServiceAccount.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W6.1 | `EraseScopeWorkflow` for a document version and a tender: the gate, `cancel_and_await`, `list_open_work` (EA-5), `fence_and_hide`, the deletes, `verify` twice, `ledger_and_publish` (§6.3) | Every branch tested | A purge during a parse ends at zero with two verifies | Partly: written against engine 0.4.0 (the Ingestion Service working tree, no tag yet, section 4b); the run to zero with points needs R&G's service (the owner's), and S3 is floci (Built only) until Platform has a bucket | [ ] | [ ] |
| W6.2 | The tenant scope: placement saved before the soak, the soak to `not_before`, the gate with IAM I-17 (EA-8), the quiescence loop to two clean passes (§6.3, IWE-1 to IWE-3) | Every branch tested | A tenant erase proceeds, waits and refuses on IAM's answers | Partly: written against engine 0.4.0 and IAM's real image (`404` proceeds, no address and a closed port refuse); IAM's `200` cannot be made (nothing here may write to IAM) and is scripted; the run with points needs R&G | [ ] | [ ] |
| W6.3 | The gate fails closed on `abandon`, `refuse`, `hold`, `gone`, an error and any unknown kind; the workflow id must equal its input (IWE-1, IWE-2) | Unit tests per kind | Same on the real engine | Yes: the unit part | [ ] | [ ] |
| W6.4 | One identity per deployment: ServiceAccount, IRSA role, database login and NetworkPolicy; the IAM policy simulation: the erase role cannot unwrap a key or read a source, the ingest role cannot delete an object version or write the ledger (§13.5, LI-7, §17.7) | `test_chart` | The simulation in staging | Waits: Platform (IRSA roles, logins, a cluster). The chart side (two ServiceAccounts, two IRSA annotations, two NetworkPolicies, no shared secret) is tested in `test_chart`; the IAM policy simulation, a part of what the row builds, is not written | [ ] | [ ] |
| W6.5 | Per-role settings: `IAM_BASE_URL` and `LEDGER_BUCKET` for erase, `OPENBAO_*` for ingest (engine 0.4.0's names; they replaced `KEY_SERVICE_*`; tied to the tag), and the refusal to start with the other role's value (§15, IWS-12) | Start tests | Same | Waits: the engine's bootstrap wiring of `IAM_BASE_URL` (Ingestion Service A6) | [ ] | [ ] |

### W7 Scanned lane (LLD slice 7)

Gated by: Ingestion Service slice 7, ING OQ-5, IOQ-11.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W7.1 | Parse timeouts and pod memory set from the OCR benchmark, in `tuning.py` and the chart (IWA-10, §13.3) | The values are committed with their source | Measured figures | Waits: the OCR benchmark (Platform, GPU node, real scans) | [ ] | [ ] |
| W7.2 | Scanned fixtures through the lane, and shutdown during OCR (§17.9) | Tests | Real scanned documents | Waits: real scans (Tender), the OCR model | [ ] | [ ] |

### W8 Hardening (LLD slice 8)

Gated by: Ingestion Service slice 8, a cluster.

| ID | What gets built | Built when (check) | Proven when (real thing) | Start now? | Built | Proven |
|---|---|---|---|---|---|---|
| W8.1 | The alerts IWAL-1 to IWAL-6, and the Ingestion Service alerts AL-1, AL-2, AL-3, AL-6 and AL-8 mapped to the workers' metrics (§14.5) | Rule files lint | They fire in staging | Waits: a cluster and Prometheus (Platform) | [ ] | [ ] |
| W8.2 | Runbooks RB-W1 to RB-W10, one file per id (§14.7) | The files exist | Each exercised in staging | Waits: W8.1 | [ ] | [ ] |
| W8.3 | The control-queue SLO: schedule-to-start p95 under 5 s (§14.6) | The metric exists | Measured | Waits: a cluster | [ ] | [ ] |
| W8.4 | Load tests: admission fairness, scaling on backlog through the KEDA scaler, erase throughput (§17.1, §16.3) | Test plans committed | Measured on a real cluster | Waits: a cluster and the KEDA Temporal scaler (IOQ-9, Platform). The test plans are committed: `docs/load-test-plan.md` | [ ] | [ ] |
| W8.5 | The disaster-recovery drill: both deployments to zero, the erase deployment first for the ledger replay, then the ingest deployment (§16.7, RB-W7, LI-18) | The runbook is written | A real restore in staging | Waits: staging, and Platform's confirmation of LI-18. RB-W7 is written, with one open point: engine 0.4.0's J8 replay runs the steps inside its own Job, not through `erase:*` workflows as LLD 16.7 says | [ ] | [ ] |
| W8.6 | Rollout and rollback by Worker Deployment; a breaking change fails the replay gate (§16.5, §16.6) | Replay gate in CI | A rollout and a rollback in staging | Waits: Worker Deployments on the cluster (IOQ-8) | [ ] | [ ] |
| W8.7 | The nightly replay of sampled live histories, decoded with a read-only codec key (§17.2) | The job exists | Runs against a real namespace | Waits: a namespace (cluster operator). The job is written: `operator replay-live` and a CronJob per role in the chart, off by default | [ ] | [ ] |

## 2. What the workers wait on, by owner

| Owner | What | Blocks |
|---|---|---|
| TL | The Python range: 3.14 and above, or 3.14 only (platform-encryption's limit) | W0.1 |
| Owner (Ingestion) | Merge the Ingestion Service's engine change, tag `engine-v0.4.0`, then bump the pin, `uv.lock` and the snapshot here (the written erase, tenant and replay work needs it). IOQ-26 is decided as the Ingestion Workers LLD states | W5.7, W6.1, W6.2 (merge) |
| Ingestion Service (engine) | `intake_checks` and `enrich` (both need the Domain Profile Service); `task_queue_for`. Built in the working tree since 22 December and waiting for the merge and the tag: `parse`, `chunk`, `embed_store` (with EA-7's `cancel_ids`), the decrypt and the key stage (platform-encryption 0.2.1). Asks of the engine: `Interrupted` rather than `Cancelled` for a stop that is not a cancel (IOQ-33); a way to get an existing IR's key (IOQ-32) | W2.2, W3.1, W4.1, W4.2, W5.5 |
| Platform | A cluster, namespaces, IRSA roles, logins, a real S3 bucket and ledger bucket, the KEDA scaler, nodes without swap | W0.11, W6.4, W8 |
| Workflow Engine team (cluster operator) | Namespace names, certificates, search attributes, retention, Worker Deployments on the server | W5.9, W8.6, W8.7 |
| Tender | Real documents and scanned documents | W2.3, W7.2 |
| Platform and Tender | The OCR benchmark, the GPU node | W7.1 |

## 3. Deferred: not counted, built later

| Item | Why it is not in launch |
|---|---|
| `PromotionCopyWorkflow` and `source_delete` on the erase queue | ING D-7: R&G confirmed C-I7, C-I8 and C-I10 are not needed at launch; built only when promotion is wanted |
| Tier queues `llm-ingestion-enterprise` and `llm-ingestion-strict` | IWQ-5: when Platform provisions them |
| A codec server behind single sign-on | IOQ-5: Platform's decision; not built here |
| The daily key-unwrap archive and digest | IOQ-14: an Ingestion Service sweep (J9, proposed), not a workers feature |
| EA-12, `mark_purge_refused` | Dropped for launch by the owner on 17 December 2026 (§4.7) |

## 4. What "real" needs

| Real thing | What it is here | Provided by |
|---|---|---|
| Temporal | A real dev server through the Temporal SDK's test environment (downloaded on first use); a cluster for staging | Us for dev; the cluster operator for staging |
| The engine | The Ingestion Service wheel at the pinned tag, on real Postgres 19 with row-level security, Qdrant and Valkey (`make stack-up` in `llm-ingestion`) | Us |
| R&G | R&G's real service (`make rg-up` in `llm-ingestion`) | R&G |
| Models | The Model Gateway with real local models (`make gateway-up-ollama` in R&G) | R&G |
| IAM | IAM's real image (`make iam-up` in `llm-ingestion`) | IAM |
| Key service | A real OpenBao transit mount (in the same stack) | Us for dev; Platform in production |
| S3 and the ledger bucket | A real bucket (Platform). For Built only, never Proven, the AWS emulator floci of the Ingestion Service's compose (the owner's decision of 21 December 2026, recorded in that service's tracker, section 4, second exception, and 4b); LI-15 of the Ingestion Workers LLD first excluded an emulator and 17.1a now says so | Platform; floci for Built only |
| Documents | Tender's known-answer test object; real and scanned documents | Tender |

## 4b. Stand-ins register

LI-15 allows scripted activity results for Temporal mechanics only; they are not a stand-in for a peer and never count as evidence (§17.1a). Each use is named here. Nothing in this table is a stub written by us for a peer (the Ingestion Workers rule). Added 22 December 2026, by the build agent.

| Stand-in | What it stands in for | Rows that use it | What was checked | What was not checked | Replace when |
|---|---|---|---|---|---|
| The untagged engine 0.4.0: the Ingestion Service's working tree (`/Users/amaanwani/Xpert-PMS/LLM/llm-ingestion-service`, uncommitted), installed into this venv with `uv pip install --python .venv/bin/python --reinstall-package llm-ingestion <path>` | The tag `engine-v0.4.0`, which does not exist | W5.7, W6.1, W6.2, and the tests that import it (`stack.py`, the contract snapshot, `test_tuning_contract`) | `ENGINE_API_VERSION` is `0.4.0`; `engine_api_snapshot.json` here is byte-equal to the working tree's (`cmp`); the real shape equals it in a fresh interpreter | That the owner will merge exactly this code; the install also pulled `valkey`, `jsonschema`, `referencing` and `rpds-py`, and (the later working tree) `platform-encryption` 0.2.1, `platform-fastapicommon` 0.10.0 over the locked 0.9.0, `pdfplumber`, `pdfminer-six`, `pillow`, `pypdfium2`, `openpyxl`, `et-xmlfile` and `charset-normalizer`, none of which `uv.lock` holds. The venv runs Python 3.15.2 and the engine's own range is `>=3.14`; the 3.14.11 run is in the scratch copy (section 7). `uv.lock` and `ingestion/pyproject.toml` are unchanged (`git diff --quiet`) | The engine is merged and tagged, and the pin and lock move |
| Temporal's local dev server (`WorkflowEnvironment.start_local`, `temporal` CLI 1.11.0, server 1.33.0, in memory) | The cluster's Temporal | every integration test; the nightly replay; the operator commands | Real workflows, timers (the tenant soak is a real 3 to 4 s one), cancel, history, visibility (`CloseTime`, `WorkflowType`), the codec | Mutual TLS, the authorizer (IOQ-2), the namespace's retention and limits, Worker Deployments | A staging namespace |
| Temporal's time-skipping test server (SDK 1.38.0) with scripted activity results (LI-15) | What no real system gives on demand: a three-day soak, IAM answering `200` twice, a hold of days, a count that does not fall | `tests/workflow/test_erase.py` (tenant tests included, the soak waits and the gate asked again), `test_ingest_pipeline.py` (the steps after `resolve_collection`, the timeouts, the one budget of `parse`, a hold on `chunk` across a continue-as-new, the code after `embed_store`), `test_reindex.py` | Branching, order, timers and the closed answers of the gate; each names its real-engine twin | The engine's behaviour (scripted ones encode none); never counts as evidence | Never replaced: it is the mechanism of LI-15 |
| floci 2.1.0-compat (the Ingestion Service's `make floci-up`, port 24566; started by this session and stopped at its end) | Platform's S3 (working bucket, source bucket, ledger bucket with Object Lock) | W6.1, W6.2 (`delete_objects`, the four-way verify, the S3 ledger entry); W2.3, W2.6, W3.1, W5.5 (the source bucket Tender would write, and the working bucket of the IR and the chunk set) | Versioned objects and delete markers are listed and deleted by version; Tender's source bucket object stays; a late object keeps the ledger open; the ledger's Object Lock write is accepted. The Ingestion Service's own register records floci's gaps (a `PUT` over a locked key is refused, the queue policy is not enforced, a `403` cannot be made) | Real S3 timing, throttling, permissions and IAM; the erase role's own policy | Platform's real buckets (then Proven) |
| Search attributes `IngestKind` and `HoldReason` registered on the local dev server with `start_local(search_attributes=)` | The cluster operator registering them (IOQ-3) | W5.9 | `held` finds a run by `HoldReason` | That the cluster has them; that a workflow sets `HoldReason` (none does yet; the test sets it at start) | IOQ-3 is closed on the shared cluster |
| `promtool` from the official image `prom/prometheus:v3.17.0` (image id `a6f2ddb4d32d`, already in the local Docker, not pulled again) through `make rules-check` | A `promtool` binary (none on this machine) | W8.1 | `check rules` and `test rules` pass on both rule files | That an alert fires in staging; the image's digest and signature were not verified | The CI job or a pinned binary |
| IAM's real org-membership image in the Ingestion Service's compose (`ingestion-dev-iam-org-membership-1`, port 28181), read-only `GET`s | IAM in production | W6.2 | A tenant IAM does not know answers `404`, which proceeds | `200` (no tenant can be created there), `5xx`, `401`, `403` on the wire | IAM's staging, or a way to make a tenant |
| The stack's OpenBao in dev mode (`ingestion-dev-openbao-1`, port 28200) with its dev root token read at run time from the Ingestion Service's compose file (never copied here), a tenant key made per test tenant, and objects **sealed by Platform's own library** (`platform-encryption` 0.2.1, its write side, in `tests/integration/support_source.py`; no cipher is written here). The engine decrypts with a decrypt-only token, the library's rule for `APP_ENV=local` | The key service (Platform's OpenBao, Kubernetes auth) | W2.3, W2.6, W5.2, W3.1, W5.5 | The real transit engine: unwrap, decrypt-with-integrity, `403` for a token with no grant, `key_missing` for a deleted key, a closed port as unreachable | Platform's policy, its Kubernetes login, its CA, its key names (`tender-document-` is proposed, not confirmed), Tender's real object format (T35) | Platform's key service in staging |
| The Ingestion Service's public test documents (`docs/test-documents`, read only) and the engine's own `rg-embedding-profiles-c0ca3be.json` (R&G's profile file as the service keeps it, read only) | Tender's real documents; R&G's live profile catalogue | W2.3, W2.6, W3.1, W5.5 | A 60 page PDF, a Word specification (441 numbered clauses), a corrupt and a password protected PDF, an image only scan; a text document with a canary | Real tender documents, real scans through a real OCR model (the Gateway is not configured in these runs, so the scan holds `ocr_unavailable`), the profile file's values (R&G marks them proposed) | Tender's documents and R&G's catalogue |
| R&G's service on :28080 | not used: the owner's; every test that needs it is marked `needs_rg` and written, not run | W6.1, W6.2 (the run with points) | nothing | the run of a version or tenant with points to zero | The owner runs `RUN_NEEDS_RG=1` |

## 5. Status

The ticks above count only code that is merged on `main` with `make ci` green, so they are all empty. Code for 41 of the 57 rows is written and passes locally (section 7); none of it is committed. The repository has documents, the code under `ingestion/`, a Helm chart, a Dockerfile and workflows.

## 6. Evidence log

Run on 20 December 2026 in the branch's working tree (nothing merged). The engine is installed from the tag `engine-v0.3.0` over git: `uv pip show` and the import path point at `site-packages`, `ENGINE_API_VERSION` is 0.3.0, and `engine_api_snapshot.json` is byte-equal to the engine's own at the tag (`cmp`).

| Item | Command or run | Result |
|---|---|---|
| `make ci` | lock-check, fmt-check, lint, mypy strict, architecture tests, unit and workflow tests | green: see the last line of section 7 for counts |
| Integration tier on the real stack | `TEMPORAL_DOWNLOAD_DIR=<dir> make test-ci` | see section 7 |
| 22 December, later: ingest stages, hardened tenant erase, `OPENBAO_*` | `make ci` 637 passed, 3 expected failures; `make test-ci` against the working tree, floci, IAM's image, the stack's OpenBao and a local dev server (figures in the last paragraph of section 7); the same integration tier in a Python 3.14.11 scratch copy: 27 files, all exit 0; `make replay` 15 passed; `make chart-check` 20 chart tests, kubeconform 14 of 14; `make rules-check` green | Built evidence of W2.3, W2.6, W5.2 and the partly rows; nothing Proven (untagged engine, floci, a dev OpenBao, no R&G, no cluster) |
| 22 December: tenant erase, objects and caches, replay, `restart`, `replay-live` | `make test-ci` against the engine 0.4.0 working tree (4b), floci, IAM's image, a local dev server | 689 passed, 4 skipped, coverage 95.04 percent; the Built evidence of the rows W5.7, W5.9, W6.1, W6.2, W8.7; nothing Proven (floci, the untagged engine, no R&G, no cluster) |



## 7. Written in the working tree, not merged

"Written" means the code and its tests exist, and the row's "Built when" check passes locally. The Built tick needs the merge; the Proven tick needs the run on the real thing named in the row, written in section 6. **Written: 44 of 57 rows (77.2%). Partly written: 7 (W2.2, W2.5, W3.1, W4.1, W4.2, W5.5, W8.1). Not written: 6 (W5.3, W5.10, W6.4, W7.1, W7.2, W8.6).** (22 December, later: W2.3, W5.2 from not written and W2.6 from partly moved to written; W3.1, W4.1, W4.2 from not written to partly; before that 41 written, 5 partly, 11 not written. Nothing is ticked.) (20 December: 34 written, 7 partly, 16 not written; 22 December moved W5.7, W5.9, W6.1 from partly and W6.2, W8.4, W8.5, W8.7 from not written to written, and W2.5 from not written to partly.) On 22 December `make ci` against the engine 0.4.0 working tree: 567 passed, 3 expected failures, lint, mypy strict (45 files), 70 architecture tests and 1 expected failure. `make test-ci` (real Temporal dev server, Postgres, Qdrant, Valkey, floci, IAM's image): 689 passed, 4 skipped (`needs_rg`), 3 expected failures, coverage 95.04 percent against the gate of 95 (the margin is 0.04). `make replay` 12 passed, `make chart-check` 19 chart tests and kubeconform 14 of 14, `make rules-check` green. **None of this was run against the committed pin `engine-v0.3.0`:** several tests need 0.4.0 (`stack.py`, the contract snapshot, `test_tuning_contract`, the strict IWD-4 expected failure, `default_engine_settings`, the tenant tests). Reverse the local setup with `uv sync --locked` and `git checkout ingestion/tests/contract/engine_api_snapshot.json`; that alone does not make the tree green on 0.3.0. `make ci` does not include the coverage gate (`test-ci` does). One `make ci` run failed once when the time-skipping server did not start within 5 s (a test-server start flake; the rerun passed). `validate-test.yml` starts no stack and no floci, so the integration tests do not run on GitHub as written (not changed).

| Row | Status | Real run so far | What is missing |
|---|---|---|---|
| W0.1 | written | `uv sync --locked` clean | Python range (TL) |
| W0.2 | written | `make ci` | targets `engine-tag-clone`, `real-engine-test`, `patch-audit` not built |
| W0.3 | written | 71 architecture tests, each rule shown to fail on a bad snippet | named exception for `worker.py` is not yet in the Ingestion Workers LLD |
| W0.4, W0.5, W0.6 | written | queues registered on a real Temporal dev server | settings checked in a real cluster |
| W0.7 | written | real dev server: history holds no plaintext | none |
| W0.8, W0.9 | written | `worker.main` for both roles on a real dev server and the real engine; `/ready` 200; SIGTERM order | real cluster; Worker Deployment wiring (open, PL-6) |
| W0.10 | written | 14 metrics pass the registry lint; both scrapes linted | `outcome` values not yet in the Ingestion Workers LLD |
| W0.11 | written | `helm lint`, `kubeconform` 10 of 10, 12 chart tests | a real cluster; NetworkPolicy rules (Platform) |
| W0.12 | written | image builds, Trivy 0 findings, smoke check, no-env start exits 2 | `gh_token` secret path never run (no tag) |
| W0.13 | written | `actionlint` clean | never run on GitHub; the Validate jobs fetch the engine tag with `GO_PRIVATE_TOKEN` (not verified on a runner) |
| W0.14, W0.15 | written | hooks tested in a scratch repo | changelog check on a real pull request |
| W1.1 | written | tag `engine-v0.3.0` annotated on `552a5c3`; `make lock-check` and `make engine-pin-check` pass against the real remote; the pin failed as it should against a repository without the tag | the check has not run on a GitHub runner |
| W1.2, W1.3 | written | real engine shape compared with the installed copy at the tag; snapshot byte-equal | none |
| W1.4 | written | reads the real service settings (engine 0.4.0 now has `hold_liveness_bound_s` and `cancel_ack_timeout_s`) | 2 strict xfails: `hold_backoff_cap_s` is not a service setting; `parse_schedule_to_close_s` has another default |
| W1.5 | written | nine wrappers on the real Postgres and Qdrant | `resolve_collection` placement (needs R&G) |
| W1.6, W1.8, W1.9 | written | 7 recorded histories replay; two altered workflows fail replay | histories recorded in CI |
| W1.7 | written | real engine: gone, not_mine, tenant mismatch, admission wait, `rg_unavailable` hold | success path needs R&G and the later steps |
| W2.1 | written | heartbeats seen by the server; cancel stops at a boundary; shutdown is retryable | parse and embed heartbeats (engine functions missing) |
| W2.4 | written | each triple through the real engine and read back | IOQ-26 is open: the LLD's stated position is built |
| W5.1 | written | 23 time-skipping tests; the real stuck version | none beyond scripted timing (LI-15) |
| W5.4 | written | real dev server: open, closed, missing, wrong namespace; real cancel then real `supersede_after_cancel` | `cancel_ids` of `embed_store` (function missing) |
| W5.6 | written | 30-day hold across continue-as-new, replayed | a real held version across continue-as-new |
| W5.8 | written | real `worker.main`, real long `delete_points`, negative control starves | none |
| W6.3 | written | real `erase_should_proceed` answers fed to the gate | IAM refusal only in the engine's own test |
| W6.5 | written | real IAM image: 404 proceeds; no address refuses; closed port refuses; 22 Dec: the `OPENBAO_*` names replace `KEY_SERVICE_*` (unit tests, chart test) | IAM 200 and 5xx on the wire; the names are tied to the tag; the engine's own settings still require `LEDGER_BUCKET` of an ingest pod outside local (defect for the owner, report) |
| W8.2 | written | runbooks RB-W1 to RB-W10 | each exercised in staging |
| W8.3 | written | the metric is the Temporal runtime's `temporal_activity_schedule_to_start_latency`, read from a real scrape | measured on a cluster; the SLO is proposed |
| W6.1 | written | 22 Dec: the document, tender and tenant erase through real Temporal, the real engine, Postgres, Qdrant, Valkey and floci: objects and caches deleted, Tender's source object untouched, a late object or key keeps the ledger open, the four-way verify, a purge during a held ingest cancels it first; every branch scripted in `test_erase.py` (84 tests) | the run of a version with points to zero needs R&G (`needs_rg`, written, not run); real S3 |
| W6.2 | written | 22 Dec, later: re-proved against the hardened engine (the consumer's commit seeded; the gate's own `tenant_soak` wait slept; a delete for a tenant not purging or inside its soak removes nothing; a refused tenant step asks the gate, scripted); earlier: placement saved before a real 3 to 4 s soak (history order checked), IAM's real image `404` proceeds, three passes (one removing, two quiet), registry `purged`, ledger `completed`, a second tenant untouched; the same seed through the engine's `erase_tenant` ends in the same state; abandoned (registry reverted), refused (no IAM address, closed port) keep all data | IAM `200` and `5xx` on the wire (scripted only); the run with points (`needs_rg`); a zero `not_before` skips the soak (see the report) |
| W5.7 | written | 22 Dec: first patch `erase-objects-and-caches`, `test_patches`, 12 replay tests over 22 histories; the three pre-patch erase histories replay unchanged; a delete moved ahead of the gate fails all four tenant histories | the replay gate in CI |
| W5.9 | written | 22 Dec: `held`, `cancel`, `patch-audit`, `restart` and `replay-live` on a real dev server; `restart` compared with the service's real `TemporalStarter` (type, queue, input, reuse behaviour); 23 Dec: `restart` checks the version through the real engine first and refuses a wrong tenant, an absent version and a version that is not `received` with nothing started and the id still free (real server, real Postgres; 2 integration tests, 7 unit tests) | IOQ-3 open; `restart` is a deviation from LLD 14.7, 13.4 and 5.2 (IOQ-29); only attempt 0 |
| W8.4 | written | `docs/load-test-plan.md` committed (the row's check is the plans) | nothing was run: a cluster and the KEDA scaler |
| W8.5 | written | RB-W7 names the order, the scale commands and J8's commands (read in engine 0.4.0, not run) | the drill; **open point:** J8's restore mode runs the steps in its own Job, not through `erase:*` workflows, which differs from LLD 16.7 (IOQ-31) |
| W8.7 | written | 22 Dec: `replay-live` on a real dev server with the encrypting codec: a sample of real closed runs replays, a changed build and a wrong key are found, the audit record and the CLI output hold counts and no workflow id; the chart's CronJob renders and passes `test_chart` | a real namespace; the authorizer letting the certificate read histories (IOQ-2); a decode-only key is impossible (a replay re-encodes commands), so read-only is a mount property |
| W2.2 | partly | `resolve_collection` with intake check 1 first (engine 0.3.0) | `intake_checks` is not built in the engine (needs the Domain Profile taxonomy and S3) |
| W2.6 | written | 22 Dec: the canary scan (histories, failures, heartbeats seen by the server, spans, stdout, stderr and logs, with a control per channel) runs over `parse` and `chunk` on a canary in a sealed real document, with failure paths (corrupt file, refused credential, key gone, a refused key, an unenriched set); the canary is shown to be in the IR and the chunk set | `enrich` does not exist; `embed_store` has no real run, so its text-in-memory path is not scanned |
| W2.3 | written | 22 Dec: real document through `parse` and `chunk` on real Postgres, OpenBao, floci; quarantines (corrupt, protected, hash mismatch), hold (no OCR route), gone, a cancel and a worker shutdown mid-parse leave no IR and the shutdown is retryable; scripted: timeouts, the one 9,000 s budget (two attempts, no third), exempt holds | a killed pod resuming from the OCR cache; Tender's real documents and format (T35); real S3; the OCR lane (W7) |
| W5.2 | written | 22 Dec: a real token OpenBao accepts but refuses a decrypt gives `key_access_denied` from `parse`; the workflow waits exempt and a cancel ends it with nothing written; a closed key service port is `key_service_unavailable`; a deleted key is the quarantine `source_decrypt_failed` | Platform's real key service, role and key names (P5, P30) |
| W3.1 | partly | 22 Dec: `chunk` wrapper on real documents: counts, the set's key, same IR gives same set, wrong-tenant or wrong-version key refused before the engine, `profile_unavailable` hold | `enrich` (Domain Profile Service, not built) |
| W4.1 | partly | 22 Dec: the `embed_store` wrapper: mapped counts and `cancel_ids`, an unenriched set, a missing batch size and a missing profile are refused by the real engine with nothing written; a shutdown is retryable (unit) | the store itself needs `enrich`, R&G's service and real models; no run to `indexed` |
| W4.2 | partly | 22 Dec: two tenants through the workflow at once on one worker: each prefix and row set is its own, the other tenant's version is `gone` | rows and points isolation needs `embed_store` |
| W5.5 | partly | 22 Dec: `prepare_reindex`, then `parse` and `chunk` on the real engine and real documents (a quarantined version, a redelivery, a source bad again); ends `chunked` | the retry cannot reach `indexed` before `enrich`; `keep_ir` unused (IOQ-32) |
| W2.5 | partly | 22 Dec: `test_chart` (non-root, read-only root, memory scratch below the memory limit, request = limit, no token mount, runtime class a value) | the engine's parser sandbox (not built); nodes without swap (Platform, not shown by a chart); a child that cannot open a socket |
| W8.1 | partly | alert rule files; real `promtool` check and unit tests pass | IWAL-3, IWAL-5, AL-1 and parts of AL-2, AL-3, AL-6, AL-8 need metrics that do not exist |

**22 December 2026, later: the ingest stages.** Venv-only additions of the engine install (`platform-encryption`, `platform-fastapicommon` 0.10, `pdfplumber` and the rest) are not in `uv.lock`. The move to Python 3.14, the fastapicommon pin and the engine pin is prepared as a patch in `/private/tmp/claude-502/s/537927506769/scratchpad/workers-python314-prep/` (README there) and not applied: it waits for the tag. The `OPENBAO_*` settings are already in the tree and tied to it. Open from the review: the engine's `Settings` requires `LEDGER_BUCKET` of an ingest pod outside local while IWS-12 forbids it here (both cannot start); the tenant re-gate ends an erase `refused` on a coincident IAM failure and nothing here re-drives it; a bad object key in a continuation loops as the hold `unclassified` until an operator cancels. Both `make ci` and the coverage gate (95) were run; see the report for the figures.
