# Ingestion Workers. GNU Make 3.81 compatible. Layout follows llm-ingestion's Makefile.
# Targets that need something not built yet fail with a message (see "NOT BUILT YET"), never pass.

-include .env

APP_NAME      ?= llm-ingestion-workers
VENV          ?= .venv
PY            ?= $(VENV)/bin/python
UV            ?= $(shell command -v uv 2>/dev/null || echo $(VENV)/bin/uv)
BUILD_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# Where `WorkflowEnvironment.start_local` keeps the Temporal dev server it downloads (the tests read it).
TEMPORAL_DOWNLOAD_DIR ?=
export TEMPORAL_DOWNLOAD_DIR BUILD_VERSION

# -----------------------------
# SETUP
# -----------------------------

.PHONY: setup
setup:
	command -v uv >/dev/null 2>&1 || { echo "uv not found: install it (https://docs.astral.sh/uv/)"; exit 1; }
	$(UV) sync --locked
	@echo "Environment ready ($(VENV))"

.PHONY: install-hooks
install-hooks:
	if [ -d .git ]; then \
	  mkdir -p .git/hooks && cp .githooks/pre-commit .githooks/pre-push .git/hooks/ \
	    && chmod +x .git/hooks/pre-commit .git/hooks/pre-push && echo "Installed git hooks"; \
	else echo "not a git checkout; skipping hooks"; fi

.PHONY: help
help:
	@echo "Available commands:"
	@echo "  make setup            - uv sync --locked into .venv"
	@echo "  make install-hooks    - install .githooks/pre-commit and pre-push into .git/hooks"
	@echo "  make lock             - refresh uv.lock"
	@echo "  make lock-check       - fail if uv.lock is stale"
	@echo "  make fmt / fmt-check  - ruff format / verify"
	@echo "  make lint             - ruff check"
	@echo "  make typecheck        - mypy --strict"
	@echo "  make arch             - the architecture tests (IWD-1 to IWD-12, IWB-1)"
	@echo "  make test             - unit and architecture tests with coverage (the workflow tests use Temporal's time-skipping server)"
	@echo "  make test-ci          - unit + integration (real Temporal dev server) in one coverage run, then the gate"
	@echo "  make cover-check      - enforce 95 percent on the last coverage.xml"
	@echo "  make ci               - lock-check fmt-check lint typecheck arch test cover-check"
	@echo "  make clean            - remove build artefacts and caches"
	@echo "  make build            - uv build the wheel into dist/"
	@echo "  make vuln-check       - pip-audit on the locked deps"
	@echo "  make engine-pin-check - the engine tag in pyproject.toml peels to the commit in uv.lock (reads the remote)"
	@echo "  make chart-check      - helm lint --strict, kubeconform and the chart tests (helm, kubeconform; PyYAML through uv)"
	@echo "  make docker-build     - build the image ($(APP_NAME):dev); the engine comes from its git tag, with GO_PRIVATE_TOKEN as the build secret"
	@echo "  make trivy            - build the image, then CVE-scan it as CI does (CRITICAL,HIGH, fixed only)"
	@echo "  make pin-base-images  - look up and pin the digests of the Dockerfile base images"
	@echo "  make replay           - replay every recorded history against the workflow code (IWV-3)"
	@echo "  make record-histories - re-record them from real runs (needs the stack and a Temporal download)"
	@echo "  make rules-check      - promtool check and test of deploy/alerts (docker; the official prom/prometheus image)"
	@echo "  make patch-audit      - patch calls against the registry, then the visibility query (IWV-4)"
	@echo "  NOT BUILT YET (they fail with a message): engine-tag-clone"
	@echo "    real-engine-test"

# -----------------------------
# PYTHON BASICS
# -----------------------------

.PHONY: lock
lock:
	$(UV) lock

.PHONY: lock-check
lock-check:
	$(UV) lock --check

.PHONY: fmt
fmt:
	$(PY) -m ruff format ingestion

.PHONY: fmt-check
fmt-check:
	$(PY) -m ruff format --check ingestion
	@echo "ruff format: all files formatted"

.PHONY: lint
lint:
	$(PY) -m ruff check ingestion

.PHONY: typecheck
typecheck:
	$(PY) -m mypy

.PHONY: vuln-check
vuln-check:
	# CVE-2026-137940 (Pillow 13.0.0, GHSA-rr9w-vmjp-9cg9): an ImageMath integer divide or modulo of a
	# mode-I TIFF crashes the process. No fixed Pillow release exists (13.0.0 is the latest on PyPI on
	# 23 December 2026). Pillow comes in with the engine (llm-ingestion), which uses it only to flatten,
	# resize and JPEG-encode rendered pages in its parse sandbox; the workers never import it. Remove the
	# ignore when Pillow publishes a fix (the Ingestion Service's open item B13).
	$(UV) run --with pip-audit pip-audit --skip-editable --ignore-vuln CVE-2026-137940

# -----------------------------
# TESTS
# -----------------------------

.PHONY: arch
arch:
	$(PY) -m pytest ingestion/tests/architecture

# The default run skips the integration marker, so it needs no Temporal server.
.PHONY: test
test:
	$(PY) -m pytest --cov --cov-report=xml:coverage.xml --cov-report=term

# Unit and integration in one coverage run: tests marked `integration` start a real Temporal dev
# server (the first run downloads it; set TEMPORAL_DOWNLOAD_DIR to keep it).
.PHONY: test-ci
test-ci:
	$(PY) -m pytest -m "integration or not integration" --cov --cov-report=xml:coverage.xml --cov-report=term
	COVERAGE_THRESHOLD=95 PY=$(PY) bash .github/scripts/coverage-gate.sh

.PHONY: cover-check
cover-check:
	COVERAGE_THRESHOLD=95 PY=$(PY) bash .github/scripts/coverage-gate.sh

# -----------------------------
# REPLAY (LLD 17.2, IWV-3): a changed command order fails the build
# -----------------------------

.PHONY: replay
replay:
	$(PY) -m pytest ingestion/tests/replay -q -p no:cacheprovider

# Re-recording is allowed until the first deploy, never to make a replay pass after it. Real runs
# (the real wrappers on the real engine, a real Temporal server) and the scripted 30-day hold. The
# erase runs write the `_patched` and `erase_tenant_*` files; the three recorded before the patch
# `erase-objects-and-caches` are left as they were (they prove the old order still replays). The
# same for the ingest and re-index files recorded before the patches `ingest-parse-chunk` and
# `reindex-parse-chunk` (`reindex_planned`, `reindex_redelivered`, `scripted_ingest_hold_30d_*`):
# the new runs write `ingest_parse_*`, `reindex_parse_chunk` and the like, never over them.
.PHONY: record-histories
record-histories:
	RECORD_HISTORIES=1 $(PY) -m pytest -m "integration or not integration" -q -p no:cacheprovider \
		ingestion/tests/integration/test_ingest_real_engine.py \
		ingestion/tests/integration/test_erase_real_engine.py \
		ingestion/tests/integration/test_erase_tenant_real_engine.py \
		ingestion/tests/integration/test_ingest_pipeline_real_engine.py \
		ingestion/tests/integration/test_reindex_real_engine.py \
		ingestion/tests/workflow/test_continue_as_new.py

# -----------------------------
# ALERT RULES (LLD 14.5): the real promtool from the official image
# -----------------------------

PROMTOOL_IMAGE ?= prom/prometheus:v3.17.0
ALERTS_DIR     ?= deploy/alerts

# Lints the rule files and runs promtool's unit tests over them (input series written by hand: they
# prove the expressions and thresholds, not that an alert fires in staging).
.PHONY: rules-check
rules-check:
	docker run --rm -v "$$PWD/$(ALERTS_DIR):/rules:ro" --entrypoint promtool $(PROMTOOL_IMAGE) \
	  check rules /rules/llm-ingestion-workers.rules.yml /rules/llm-ingestion-service.rules.yml
	docker run --rm -v "$$PWD/$(ALERTS_DIR):/rules:ro" --entrypoint promtool $(PROMTOOL_IMAGE) \
	  test rules /rules/tests/workers.test.yml /rules/tests/service.test.yml

# -----------------------------
# NOT BUILT YET: each fails, none pretends
# -----------------------------

# The platform's metrics linter over both real scrapes (the ops server and the Temporal runtime),
# from a real worker on a real Temporal dev server and the Ingestion Service's local stack.
.PHONY: metrics-lint
metrics-lint:
	$(PY) -m pytest ingestion/tests/integration/test_metrics_lint.py -m integration

# The inventory of the registry inside the pinned platform-fastapicommon, generated, not written.
.PHONY: metrics-inventory
metrics-inventory:
	mkdir -p docs/observability
	$(VENV)/bin/fastapicommon-metricslint inventory -o docs/observability/platform-observability-inventory.md

# The release checklist's patch check (LLD 5.5, IWV-4): the patch calls in the workflow code against
# the registry, then Temporal's visibility for each registered patch (it needs the worker's
# environment only when a patch is registered). The audit record goes to standard output.
.PHONY: patch-audit
patch-audit:
	$(PY) -m llm_ingestion_workers.operator --audit-file - patch-audit

define NOT_BUILT
.PHONY: $(1)
$(1):
	@echo "make $(1): not built yet ($(2))"; exit 1
endef
$(eval $(call NOT_BUILT,engine-tag-clone,W1.x: only the real-engine-test target would use a clone of the tag; the engine itself installs from the tag by uv sync))
$(eval $(call NOT_BUILT,real-engine-test,W1.x: the engine adapter and real_engine/ tests))

# The engine pin (Ingestion Workers LLD 4.6, IOQ-19): the tag in ingestion/pyproject.toml must be an
# annotated engine-vX.Y.Z tag that peels to the commit recorded in uv.lock. Reads the remote; the
# token, when one is needed, comes from the caller's git credentials.
ENGINE_REPO ?= ssh://git@github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion.git
.PHONY: engine-pin-check
engine-pin-check:
	@tag=$$(sed -nE 's/^llm-ingestion = .*tag = "(engine-v[0-9]+\.[0-9]+\.[0-9]+)".*/\1/p' ingestion/pyproject.toml); \
	 [ -n "$$tag" ] || { echo "engine-pin-check: no engine-vX.Y.Z tag pin in ingestion/pyproject.toml"; exit 1; }; \
	 locked=$$(grep -oE "llm-ingestion.git\?tag=$$tag#[0-9a-f]{40}" uv.lock | grep -oE '[0-9a-f]{40}$$'); \
	 peeled=$$(git ls-remote $(ENGINE_REPO) "refs/tags/$$tag^{}" | cut -f1); \
	 [ -n "$$peeled" ] || { echo "engine-pin-check: $$tag is not an annotated tag on the remote"; exit 1; }; \
	 [ "$$locked" = "$$peeled" ] || { echo "engine-pin-check: uv.lock has '$$locked', the tag peels to '$$peeled'"; exit 1; }; \
	 echo "engine-pin-check: $$tag peels to $$peeled, as locked"

# -----------------------------
# CHART AND IMAGE
# -----------------------------

CHART_DIR   ?= deploy/helm/llm-ingestion-workers
# Schemas of the CRDs the chart can render (PodMonitor, ScaledObject); needs network.
CRD_SCHEMAS ?= https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json
TRIVY_IMAGE ?= ghcr.io/aquasecurity/trivy:latest

# The chart rendered with every optional object on (ci-values.yaml), linted and schema-checked, then
# the tests that no role mounts the other's secret, no /tmp, read-only root, non-root. The tests need
# PyYAML, which the locked dev group does not carry: uv supplies it for this run only.
.PHONY: chart-check
chart-check:
	helm lint $(CHART_DIR) --strict -f $(CHART_DIR)/ci-values.yaml
	helm template ingestion-workers $(CHART_DIR) -f $(CHART_DIR)/ci-values.yaml | \
	  kubeconform -strict -summary -schema-location default -schema-location '$(CRD_SCHEMAS)'
	$(UV) run --no-project --with pyyaml --with pytest python -m pytest -q -o addopts="" -p no:cacheprovider $(CHART_DIR)/tests

# GO_PRIVATE_TOKEN, when set, is passed as the build secret (id gh_token) that fetches the engine's
# tag pin; without it the build cannot reach the private repository.
.PHONY: docker-build
docker-build:
	docker build \
	  $(if $(GO_PRIVATE_TOKEN),--secret id=gh_token$(comma)env=GO_PRIVATE_TOKEN) \
	  --build-arg BUILD_VERSION=$(BUILD_VERSION) -t $(APP_NAME):dev .

comma := ,

.PHONY: trivy
trivy: docker-build
	@if command -v trivy >/dev/null 2>&1; then \
	  trivy image --ignorefile .trivyignore --ignore-unfixed --vuln-type os,library --severity CRITICAL,HIGH --exit-code 1 $(APP_NAME):dev; \
	 else \
	  docker run --rm -v /var/run/docker.sock:/var/run/docker.sock -v $$HOME/.cache/trivy:/root/.cache/ -v "$$PWD/.trivyignore:/.trivyignore:ro" "$(TRIVY_IMAGE)" \
	    image --ignorefile /.trivyignore --ignore-unfixed --vuln-type os,library --severity CRITICAL,HIGH --exit-code 1 $(APP_NAME):dev; \
	 fi

# Looks the digests up in the registries and writes them to the Dockerfile and .docker-digests.
.PHONY: pin-base-images
pin-base-images:
	@set -e; \
	 for img in python:3.14.11-slim-trixie ghcr.io/astral-sh/uv:0.13.12; do \
	   d=$$(docker buildx imagetools inspect $$img --format '{{.Manifest.Digest}}'); \
	   sed -i.bak -E "s|$$img(@sha256:[0-9a-f]+)?|$$img@$$d|" Dockerfile && rm -f Dockerfile.bak; \
	   echo "$$img $$d"; \
	 done > .docker-digests; \
	 echo "Digests written to .docker-digests: commit both Dockerfile and .docker-digests"

# -----------------------------
# CI
# -----------------------------

.PHONY: ci
ci: lock-check fmt-check lint typecheck arch test

# ci plus the integration tier and the coverage gate (needs the Ingestion Service stack: see test-ci).
.PHONY: ci-full
ci-full: ci test-ci

.PHONY: build
build:
	$(UV) build --package llm-ingestion-workers --out-dir dist

.PHONY: clean
clean:
	rm -rf htmlcov dist .pytest_cache .mypy_cache .ruff_cache
	rm -f coverage.xml .coverage
