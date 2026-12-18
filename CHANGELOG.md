# Changelog

All notable changes to this repository are documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning follows SemVer ([VERSIONING.md](VERSIONING.md)).

Nothing has been deployed or tagged, so everything lives under `[Unreleased]`. This file tracks what was built and what was decided; it becomes a release history when the first tag is cut. Rows built and proven are counted in [`docs/build-tracker.md`](docs/build-tracker.md), not here.

## [Unreleased]

### Added

- **Helm chart (`deploy/helm/llm-ingestion-workers`, row W0.11).** One Deployment per work queue (ingest and erase), a ServiceAccount, a secret, a Temporal certificate secret and a codec key secret per role, probes (`/live`, `/ready`), the named ports `ops` (8080) and `sdk-metrics` (9464), a PodMonitor (off by default), a NetworkPolicy per role that reaches only DNS until egress rules are set, a PodDisruptionBudget, an optional KEDA ScaledObject, and the value `parseRuntimeClassName`. The pod has a read-only root, runs as uid 10001 with all capabilities dropped and mounts no `/tmp`: `TMPDIR` is a scratch volume (a memory `emptyDir` for ingest). `make chart-check` runs `helm lint --strict`, `kubeconform` and the chart tests (no role mounts the other's secret).
- **`Dockerfile` (row W0.12).** One image for both roles; base images pinned by digest (the same two as `llm-ingestion`, looked up in the registries and recorded in `.docker-digests`); locked `uv sync`; non-root uid 10001; no compiler and no pip in the runtime stage. New targets `docker-build`, `trivy` and `pin-base-images`.
- **GitHub Actions (row W0.13), copied from `llm-ingestion` and the R&G Workers.** `ci.yml` (the six required checks, `Push image` on merge, the PR summary with coverage), `release.yml`, `engine-bump.yml` (manual only), `vuln-scan.yml`, `changelog-check.yml`, `validate-quality.yml`, `validate-test.yml` (coverage gate 95) and `validate-dependencies.yml`, with the scripts they call. Not run on GitHub yet: they need the engine pinned by tag.
- **Repository files (row W0.14).** `README.md`, `VERSIONING.md`, `CONTRIBUTING.md`, `.claude/CLAUDE.md`, `.github/CODEOWNERS` (Vijay only), a pull request template, issue templates, `SECURITY.md`, `.githooks/`, `make install-hooks`. Dependabot stays off: `.github/dependabot.yml.disabled`.
- **ADRs and the module map (row W0.15).** `docs/adr/` (the engine port, the payload codec, workflow numbers as code, the two named exceptions of IWD-12) and `docs/module-map.md`.

### Changed

- **Decisions of the build report taken as recommended (the owner's word).** Ingestion Workers LLD rev 0.6 and the code now agree on: the `Continuation` travelling in the workflow memo; a repeat of `quarantine_version` returning the same `quarantine` outcome with `already` = 1; NetworkPolicy egress DNS only until Platform gives rules; the placement staying in the ledger row; Worker Deployment wiring left until PL-6 closes; IOQ-26 as stated; the re-index state check accepting `quarantined` and `parsing`; `unclassified` for an unknown hold code and `admission` as an exempt hold; cancel latency of 24 s or 48 s (not 20 s); the `outcome` values `success`, `failure`, `error`; and `worker.py` as the named exception to IWD-11. New open questions IOQ-27 to IOQ-30 (operator audit sink, codec key rotation, `restart`, Python range).
- **An erase the gate holds is counted as `held`, not as `refused`.** `workflow_ends_total` takes the end the workflow returned (`workflows/erase.py`, test in `test_erase_gate.py`). The alert IWAL-6 now covers `refused` and `held` (`deploy/alerts`, promtool test added), so a held erase still tickets; RB-W8 says so.
- **The engine is a local path dependency (`../../llm-ingestion-service`), not the tag pin of Ingestion Workers LLD 4.6.** The tag `engine-v0.2.0` does not exist and the owner creates tags. The image build gets the checkout as a named BuildKit context. Row W1.1 moves the pin to the tag.
