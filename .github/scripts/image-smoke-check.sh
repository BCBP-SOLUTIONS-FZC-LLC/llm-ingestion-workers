#!/usr/bin/env bash
# Checks the built image: the production user, the worker's modules and the engine import on a
# read-only root, no compiler, no pip. Usage: image-smoke-check.sh <image>
set -euo pipefail
img=${1:?usage: image-smoke-check.sh <image>}

uid=$(docker run --rm --entrypoint id "$img" -u)
[ "$uid" = 10001 ] || { echo "::error::image runs as uid ${uid}, expected 10001"; exit 1; }

docker run --rm --read-only --entrypoint python "$img" \
  -c "import llm_ingestion_workers.config, llm_ingestion_workers.queues, ingestion.engine"
echo "image imports the worker and the engine on a read-only root"

if docker run --rm --entrypoint sh "$img" -c 'command -v gcc' >/dev/null 2>&1; then
  echo "::error::the runtime image contains a compiler"; exit 1
fi
if docker run --rm --entrypoint python "$img" -c 'import pip' >/dev/null 2>&1; then
  echo "::error::the runtime image still has pip"; exit 1
fi
echo "image: uid 10001, no compiler, no pip"

# The entrypoint with no environment must stop with exit 2 and name the missing settings, not run
# silently and not print a value.
set +e
out=$(docker run --rm "$img" 2>&1)
code=$?
set -e
[ "$code" = 2 ] || { echo "::error::no-env run exited ${code}, expected 2"; exit 1; }
echo "$out" | grep -q 'invalid setting WORKER_ROLE' \
  || { echo "::error::no-env run did not name WORKER_ROLE"; exit 1; }
echo "image: no environment stops with exit 2 naming the setting"
