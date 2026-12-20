# Contributing

An internal repository of the LLM subsystem of the XpertPMS platform. The design is the Ingestion
Workers LLD ([`docs/lld/llm-ingestion-workers-lld.md`](docs/lld/llm-ingestion-workers-lld.md)); the build status and the evidence for each row are in [`docs/build-tracker.md`](docs/build-tracker.md).

## Prerequisites

- Python 3.15 (`requires-python >=3.15`; ruff and mypy target 3.15; the image runs 3.15.2). A C toolchain builds `asyncpg` on first install (it has no 3.15 wheel yet).
- [`uv`](https://docs.astral.sh/uv/) and `make`. Docker for the image.
- GitHub ssh access to the private repository `llm-ingestion`: `uv sync` fetches the engine from its tag `engine-v0.3.0`. `GO_PRIVATE_TOKEN` is needed only for the image build.
- For the integration tier only: a checkout of `llm-ingestion` next to this repository (`../llm-ingestion-service`, or `INGESTION_SERVICE_DIR`) with R&G's checkout made by `make rg-checkout` there. The tests use its `scripts/rg_migrate.py`, its `migrations/corpus` (the engine wheel does not ship them) and R&G's migrations to build throwaway databases; the engine they run is the tag's, from `site-packages`. The stack `ingestion-dev` must be up (`make stack-up` there).
- For the chart: `helm` and `kubeconform`. PyYAML for the chart tests is supplied by `uv` for that run only.

## Development setup

```bash
git clone https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers
cd llm-ingestion-workers
make setup          # uv sync --locked
make install-hooks  # pre-commit (fmt, lint, types) and pre-push (architecture rules, chart)
make ci             # what CI runs for quality and tests
make help           # every target
```

`make test-ci` also runs the tests marked `integration`, which start a real Temporal dev server (the
first run downloads it; set `TEMPORAL_DOWNLOAD_DIR` to keep it).

## Project layout

```
ingestion/src/llm_ingestion_workers/   workflows/ activities/ codec/ observability/ versioning/ operator/, queues.py tuning.py types.py errors.py config.py worker.py
ingestion/tests/                        unit/ workflow/ contract/ integration/ architecture/
deploy/helm/llm-ingestion-workers/      the chart and its tests
docs/                                   lld/ adr/ module-map.md build-tracker.md
```

[`docs/module-map.md`](docs/module-map.md) says what each module is for and what it must never do.

## Rules that are enforced (`ingestion/tests/architecture`, `make arch`)

- `workflows/` imports only the standard library, `temporalio` and the plain types (IWD-1). No I/O, no clock but `workflow.now()`, no randomness but `workflow.random()` (IWT-1, IWT-2).
- `activities/` reaches the engine through `activities/engine_api.py` only; no other module imports `ingestion` (IWD-2, IWD-11, IWB-1).
- No database driver, SQL, `pgcommon`, `eventcommon`, `boto3` or Qdrant import in this repository (IWD-3, IWD-9).
- Logs, metrics and traces through `fastapicommon` only, with the two named exceptions of IWD-12; no `print` (IWD-5).
- No document content, id, tenant, tender or version in a log field, metric label or span attribute (IWD-6). No key or token in a log.
- Workflow numbers are constants in `tuning.py`, never settings (IWT-3, ADR-0003).
- A change to the order or number of commands in a workflow uses `workflow.patched`; names are never changed (IWV-1, IWV-2).

## Testing

| Tier | Where | Needs | Run with |
|---|---|---|---|
| Unit, workflow, contract, architecture | `ingestion/tests/{unit,workflow,contract,architecture}` | nothing | `make test`, `make arch` |
| Integration | `ingestion/tests/integration` (marker `integration`) | a real Temporal dev server | `make test-ci` |
| Chart | `deploy/helm/llm-ingestion-workers/tests` | `helm`, `kubeconform` | `make chart-check` |
| Real engine | `real_engine/` | the real stack and the peers | `make real-engine-test` (not built yet) |

- **No fakes.** A test proves a behaviour against the real thing: the real engine, a real Postgres with row-level security, a real Temporal server. Do not write a stand-in for R&G, Tender, IAM, the Gateway or Platform. The one allowance (Ingestion Workers LLD 17.1a): inside Temporal's time-skipping environment an activity may return scripted results for what no real system produces on demand (a 30-day hold, a cancel racing an acknowledgement, a clock edge). Such a test says so in its docstring, names its real-engine twin and never counts as proof.
- **Evidence.** A tracker row is ticked `[l]` when built and `[x]` only when proven on the real thing. Recount after every change.
- **Coverage.** `make cover-check` enforces 95 percent. Never lower the floor to pass (`.github/scripts/coverage-gate.sh`).

## Linting

`make fmt`, `make fmt-check`, `make lint` (ruff, `E F I UP B D ANN`, line length 100), `make typecheck` (mypy `--strict`).

## Documentation update checklist

| What changed | Documents to update |
|---|---|
| A workflow, activity or queue | the Ingestion Workers LLD section, `docs/module-map.md`, `CHANGELOG.md`; the replay gate when a workflow changed |
| A setting | `config.py`, the Ingestion Workers LLD section 15, `tests/unit/test_config.py`, the chart values |
| The engine pin or an engine function | `ingestion/pyproject.toml`, the contract snapshot, `CHANGELOG.md`, ADR-0001 if the port changed |
| The chart or the Dockerfile | `CHANGELOG.md`, `VERSIONING.md` (the *Planned* table) |
| Anything built or proven | `docs/build-tracker.md` (the tick and the evidence) |
| A base image | `make pin-base-images` (updates the Dockerfile and `.docker-digests` together) |

## Branch naming

`feat/<topic>`, `fix/<topic>`, `docs/<topic>`, `chore/<topic>` (dependencies, tooling, CI, refactors). Base new branches off the latest `main`.

## Pull request checklist

- [ ] `make ci` passes locally
- [ ] `make test-ci` passes if you touched a worker, the codec or the bootstrap
- [ ] `make chart-check` passes if you touched `deploy/` ; `make docker-build` if you touched the Dockerfile
- [ ] A changed workflow replays every recorded history (`make replay`, once built); no history was re-recorded to make it pass
- [ ] New behaviour has tests in the right tier
- [ ] `CHANGELOG.md` *Unreleased* updated (`changelog-check.yml` fails a pull request that touches `ingestion/src/`, `deploy/` or the `Dockerfile` without it)
- [ ] `uv.lock` updated if dependencies changed (`make lock-check`)
- [ ] The documentation checklist above reviewed

## Commit style

A short imperative subject (72 characters or fewer) that names the area and says why; reference the Ingestion Workers LLD section or rule id when it helps, for example `fix(codec): refuse a payload whose key id is not the associated data (IWS-8)`. Version control is the owner's: do not commit, push or tag on their behalf.

## Deployment

The image and the chart exist; nothing is deployed and the workflows have not run on GitHub yet. See [`VERSIONING.md`](VERSIONING.md).

`.github/workflows/ci.yml` on a push to `main` and on pull requests runs `Validate / Test` (unit, architecture and integration in one coverage run, 95 percent), `Validate / Quality` (lock check, format, lint, types, architecture rules, the Dockerfile digest check, `pip-audit`, the chart check), `Validate / Dependencies` (OWASP Dependency-Check at CVSS 7), `Build image (cache)`, `Trivy CVE scan`, `Smoke tests` and `PR summary`; on a push it also pushes the image by digest, scans it, tags and signs it. The organisation's ruleset requires six of these (`Build image (cache)`, `Trivy CVE scan`, `Smoke tests`, `Validate / Quality / quality`, `Validate / Test / test`, `PR summary`); `Validate / Dependencies` runs and is not yet required. `engine-bump.yml` is manual only.
