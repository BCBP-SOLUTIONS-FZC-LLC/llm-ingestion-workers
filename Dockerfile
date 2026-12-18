# One image for both roles (Ingestion Workers LLD 3.2, 16.1): the Deployment sets WORKER_ROLE.
# Base images are pinned by digest, the same ones llm-ingestion pins, because the worker imports the
# engine and the Python must match (Ingestion Workers LLD 3.5). .docker-digests records them; CI fails when the two
# disagree. Dependencies come from the locked set only.
#
# The engine. Ingestion Workers LLD 4.6 pins it by git tag and fetches it with a BuildKit secret (id gh_token, never
# written to a layer). No engine tag exists yet, so for now the engine is a local path dependency
# (../../llm-ingestion-service from ingestion/, in uv.lock) and the build gets that checkout as a
# named build context that replaces the empty `engine` stage below:
#   make docker-build        (runs: docker build --build-context engine=$(ENGINE_DIR) ...)
# With the tag pin there is no context: the stage stays empty and the secret is used.
# Empty unless `--build-context engine=<checkout of llm-ingestion>` is given.
FROM scratch AS engine

FROM ghcr.io/astral-sh/uv:0.13.12@sha256:9a080616fc96583cc7014041433121eec66b0e00d255a25b4d9ba81397716fbb AS uv

FROM python:3.15.2-slim-trixie@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e AS builder

COPY --from=uv /uv /usr/local/bin/uv

# A C toolchain for the build stage only: asyncpg (through the engine) has no wheel for Python 3.15
# yet, so it is compiled here. git is for the engine's tag pin. The runtime stage has neither.
# hadolint ignore=DL3008
RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc libc6-dev git && \
    rm -rf /var/lib/apt/lists/*

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# The local engine, where uv.lock expects it: ../../llm-ingestion-service from /app/ingestion.
COPY --from=engine . /llm-ingestion-service

COPY pyproject.toml uv.lock ./
COPY ingestion/pyproject.toml ingestion/pyproject.toml
COPY ingestion/src ingestion/src

# --no-editable: the runtime stage copies only the venv, so the package and the engine are installed
# into it. The token is read from the secret file for this command only and removed after.
RUN --mount=type=secret,id=gh_token,required=false \
    set -e; \
    if [ -s /run/secrets/gh_token ]; then \
      git config --global url."https://github.com/".insteadOf "ssh://git@github.com/"; \
      git config --global credential.helper '!f() { echo username=x-access-token; echo password=$(cat /run/secrets/gh_token); }; f'; \
    fi; \
    uv sync --locked --no-dev --no-editable --package llm-ingestion-workers; \
    git config --global --unset-all credential.helper || true

FROM python:3.15.2-slim-trixie@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e

ARG BUILD_VERSION=dev

# Nothing installs at runtime: drop pip, whose vendored libraries a CVE scan can flag.
RUN python -m pip uninstall -y pip && rm -rf /usr/local/lib/python3.15/site-packages/pip*

# Fixes the pinned base lacks (the same packages llm-ingestion upgrades on the same base digest; `make
# trivy` re-checks them): upgrade only those until the base is republished, then drop this layer.
RUN apt-get update && \
    apt-get install -y --no-install-recommends --only-upgrade \
        libzstd1 libssl3t64 openssl openssl-provider-legacy libc6 libc-bin passwd login.defs && \
    rm -rf /var/lib/apt/lists/*

# BUILD_ID is the Worker Deployment build id: the image tag, which carries the engine tag (IWV-5).
ENV BUILD_ID=${BUILD_VERSION} \
    PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

LABEL org.opencontainers.image.title="llm-ingestion-workers" \
      org.opencontainers.image.source="https://github.com/BCBP-SOLUTIONS-FZC-LLC/llm-ingestion-workers" \
      org.opencontainers.image.vendor="BCBP Solutions FZC LLC" \
      org.opencontainers.image.revision="${BUILD_VERSION}"

# Numeric, non-root user so a Kubernetes runAsNonRoot check can verify it. The root filesystem is
# read only in the chart: temporary files go to TMPDIR, a volume the chart mounts.
RUN groupadd --system --gid 10001 app && \
    useradd --system --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

WORKDIR /app
COPY --from=builder --chown=10001:10001 /app/.venv /app/.venv

USER 10001:10001

# 8080: the ops server (/health, /live, /ready, /metrics). 9464: the Temporal runtime (SDK telemetry
# and the workflow-side metrics). No other inbound port.
EXPOSE 8080 9464

# Liveness only, so plain `docker run` sees a dead process; the chart's probes are authoritative.
HEALTHCHECK --interval=15s --timeout=3s --start-period=30s --retries=3 \
  CMD ["python", "-c", "import urllib.request as u; u.urlopen('http://127.0.0.1:8080/live', timeout=2)"]

# WORKER_ROLE (ingest or erase) chooses the queues and the activity set.
ENTRYPOINT ["python", "-m", "llm_ingestion_workers.worker"]
