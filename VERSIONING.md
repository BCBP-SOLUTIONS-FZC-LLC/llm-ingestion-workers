# Versioning and releases

This repository is a **deployed set of Temporal workers**, not a library. Nothing imports it. Its
contract with the world is what a running worker does to Temporal and to the Ingestion Service's
stores, so SemVer here follows what an operator or the Ingestion Service sees.

## Semantic versioning (SemVer)

[SemVer 2.0.0](https://semver.org/): `MAJOR.MINOR.PATCH`.

| Bump | When you change | Examples |
|------|-----------------|----------|
| **MAJOR** | Breaking change in the runtime contract (below) | Renaming a workflow, an activity, a task queue or a search attribute (IWV-2: a new behaviour is a new name, so this is a new major only when an old name is removed); changing the shape of a workflow input the Ingestion Service starts with; removing a setting; dropping the Python version the engine needs |
| **MINOR** | New backward-compatible capability | A new workflow or activity, a new optional workflow-input field, a new setting with a default, a new chart value, an engine bump that adds functions |
| **PATCH** | Backward-compatible fix | Bug fix, an activity change that alters no contract, a dependency bump with no observable change, documentation |

### What counts as the runtime contract

| In scope | Out of scope |
|---|---|
| Workflow types and their inputs and results, activity names, task queue names, search-attribute names (`ingestion/src/llm_ingestion_workers/queues.py`, `workflows/names.py`) | Internal module layout |
| Replay: every recorded history of a shipped workflow version still replays (IWV-3) | Activity internals |
| Setting **names and meaning** (`config.py`) | Defaults of settings that are design defaults |
| Metric names `llm_ingestion_workers_*` and the closed label list (Ingestion Workers LLD 14.2) | Metric help strings |
| The chart's values and object names (Deployments `llm-ingestion-workers-ingest` and `-erase`, the two ServiceAccounts, the secret names) | Resource requests and limits |
| The engine pin (`ingestion/pyproject.toml`): the engine's `ENGINE_API_VERSION` and its snapshot | Anything not exported from `ingestion.engine` |

A change that fails replay never reaches a deploy. Patch markers (`workflow.patched`) are removed
only by `make patch-audit` evidence (IWV-4).

## Supported releases

| Version | Status | Image tag | Notes |
|---------|--------|-----------|-------|
| *(none tagged)* | **Unreleased** | none | `CHANGELOG.md` lives entirely under `Unreleased`; `version` in `ingestion/pyproject.toml` is `0.1.0` and is bumped with the first tag |

**Not safe to release yet.** The engine is pinned by the tag `engine-v0.3.0`, but no workflow of this
repository has run on GitHub yet, so the image build and the Validate jobs are not proven there. Most workflows and activities are not built (see
[`docs/build-tracker.md`](docs/build-tracker.md)). No cluster, namespace or Temporal namespace has been
provided.

## Consume a release

The workers ship as a **container image**, `ghcr.io/bcbp-solutions-fzc-llc/llm-ingestion-workers`,
deployed by the chart in `deploy/helm/llm-ingestion-workers`. Pin production by a release tag or a
digest, never by `latest` or an untagged `main` build. The image tag is also the Worker Deployment
build id and carries the engine tag (IWV-5).

| Tag pattern | Produced for | Example (from `v1.2.3`) |
|-------------|--------------|--------------------------|
| `vMAJOR.MINOR.PATCH` | Every release | `v1.2.3` |
| `vMAJOR.MINOR` | Every release | `v1.2` |
| `vMAJOR` | Every release | `v1` |
| `latest` | Stable releases only | `latest` |

`ci.yml` pushes `main` and `sha-` tags on merge; `release.yml` builds, scans, pushes, signs and
publishes a GitHub release on a `v*` tag. Neither has run.

## Maintainer release process

1. Merge all changes to `main`. Confirm the blockers under "Supported releases" are resolved.
2. Move the `Unreleased` entries of `CHANGELOG.md` into `## [X.Y.Z] - YYYY-MM-DD`.
3. Bump `version` in `ingestion/pyproject.toml` and refresh the lock: `make lock && make lock-check`.
4. Run `make ci`, `make replay` and `make real-engine-test` locally.
5. Create and push an annotated tag: `git tag -a vX.Y.Z -m "vX.Y.Z"`, then `git push origin vX.Y.Z`.
6. `release.yml` re-runs the gates at the tag, scans, pushes, signs and publishes.
7. Tell the Ingestion Service's owner (the engine pin) and Platform (chart values, secrets).

## Compatibility matrix

| llm-ingestion-workers | Python | Engine | `temporalio` | `platform-fastapicommon` |
|---|---|---|---|---|
| Unreleased | `>=3.14` (the image runs 3.14.11) | git tag `engine-v0.4.0` of `llm-ingestion` (engine API 0.4.0) | 1.38.0 | `>=0.10.0,<0.11` |

`pgcommon` and `eventcommon` arrive through the engine and are never imported here.

## Planned

| Item | Status |
|---|---|
| The engine pinned by git tag (row W1.1) | Waits for the tag, which the owner creates |
| The replay gate, the metrics lint, the patch audit | Planned, with their rows |
| Turning on the schedule of `engine-bump.yml` | After one successful manual run |
| A real cluster deploy of the chart | Waits for Platform |

## Related files

| File | Purpose |
|---|---|
| [CHANGELOG.md](./CHANGELOG.md) | History; currently entirely `Unreleased` |
| [docs/lld/llm-ingestion-workers-lld.md](./docs/lld/llm-ingestion-workers-lld.md) | The Ingestion Workers LLD |
| [docs/build-tracker.md](./docs/build-tracker.md) | Build status and evidence |
| [.github/workflows/ci.yml](./.github/workflows/ci.yml) | The pull request pipeline |
