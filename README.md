# llm-ingestion-workers

Temporal workers for the LLM Ingestion Service: the ingest, re-index, promotion and erase workflows
over the engine of [`llm-ingestion`](https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion), on the
task queues `llm-ingestion` and `llm-ingestion-erase`. The workers hold no business logic and no data
access of their own: every effect is a function of `ingestion.engine`, behind one port
([ADR-0001](docs/adr/0001-engine-behind-a-port.md)).

Design: [`docs/lld/llm-ingestion-workers-lld.md`](docs/lld/llm-ingestion-workers-lld.md) (the Ingestion
Workers LLD; where it and the Ingestion Service LLD disagree on the engine, the Ingestion Service LLD
wins). What is built and proven: [`docs/build-tracker.md`](docs/build-tracker.md). Read the tracker
before assuming a stage exists. The modules: [`docs/module-map.md`](docs/module-map.md).

## Two roles, one image

One image runs both roles; `WORKER_ROLE` chooses.

| Role | Work queue | Control queue | Can | Cannot |
|---|---|---|---|---|
| `ingest` | `llm-ingestion` | `llm-ingestion-control` | unwrap a document key, read source objects, parse, embed, index | delete evidence |
| `erase` | `llm-ingestion-erase` | `llm-ingestion-erase-control` | delete points, rows, objects, write the ledger, ask IAM | unwrap a key |

Each role has its own ServiceAccount, secret, Temporal certificate, codec key and NetworkPolicy in the
chart, and a pod refuses to start with the other role's credential. Egress is DNS only until Platform
names its peers' labels; the rules go in `networkPolicy.egress.<role>` in `values.yaml` (Ingestion
Workers LLD 13.5).

## Commands

```bash
make setup            # uv sync --locked into .venv (needs the engine checkout, see below)
make install-hooks    # .githooks/pre-commit and pre-push into .git/hooks
make ci               # lock-check, fmt-check, lint, typecheck, arch, test, cover-check (95 percent)
make test-ci          # unit and integration (a real Temporal dev server) in one coverage run, then the gate
make chart-check      # helm lint --strict, kubeconform, the chart tests
make docker-build     # the image; make trivy builds it and scans it
make help             # every target
```

`make replay`, `record-histories`, `engine-tag-clone`, `real-engine-test`, `metrics-lint`,
`metrics-inventory` and `patch-audit` fail with a message until their rows are built.

## The engine

The engine is pinned by the annotated git tag `engine-v0.3.0` of `llm-ingestion` in
`ingestion/pyproject.toml` (Ingestion Workers LLD 4.6); `uv.lock` records its commit and
`make engine-pin-check` proves the tag peels to it. `uv sync` fetches the private repository over
ssh, so it needs your GitHub ssh access. `make docker-build` passes `GO_PRIVATE_TOKEN`, when set, to
the build as the BuildKit secret `gh_token` (never written to a layer). The integration tests also need
a checkout of `llm-ingestion` for its migration script (`INGESTION_SERVICE_DIR`, default the sibling
folder); see `CONTRIBUTING.md`.

## Layout

```
pyproject.toml, uv.lock      uv workspace root (one member)
ingestion/                   the package: src/llm_ingestion_workers, tests/
deploy/helm/llm-ingestion-workers/   the chart
Dockerfile                   one image
docs/                        lld/, build-tracker.md, adr/, module-map.md
.github/                     workflows, scripts, templates
```

Python 3.14 and above (the engine's range, and `platform-encryption`'s limit; the range decision is the tech lead's, IOQ-30). The platform
libraries arrive through the engine and are not imported here except `fastapicommon`.

See also: [CONTRIBUTING.md](CONTRIBUTING.md), [VERSIONING.md](VERSIONING.md), [CHANGELOG.md](CHANGELOG.md),
[.github/SECURITY.md](.github/SECURITY.md).
