# ADR-0001: The engine behind a port, with one adapter

Status: accepted. Source: Ingestion Workers LLD 3.3 (IWD-11), 4.1, 4.6; the Worker Pool's ADR-0001.

## Context

The workers hold no business logic. Every effect (Postgres, Qdrant, S3, Valkey, the Gateway, R&G, the
key service) is a function of `ingestion.engine`, the versioned API of the Ingestion Service. The
engine is code that runs inside the worker pod, not a service. It changes on its own release
cycle, and an engine change must never reach a workflow unnoticed.

## Decision

- Activities depend on a `Protocol`, `EnginePort` (`activities/ports.py`). It names no database,
  S3 or Qdrant type.
- `activities/engine_api.py` is the only module that imports `ingestion.engine`. An architecture
  test fails the build if any other module imports `ingestion` (IWD-11, IWB-1).
- The engine is pinned by an annotated `engine-vX.Y.Z` tag (Ingestion Workers LLD 4.6). The contract test compares the
  engine's public API with `engine_api_snapshot.json`, which must be byte-equal to the engine's own
  at the pinned tag (IWB-4).
- A second implementation of the port exists only as the scripted results the owner allows inside
  Temporal's time-skipping environment (Ingestion Workers LLD 17.1a). It never counts as proof.
- Until the first tag exists, the engine is a local path dependency (`../../llm-ingestion-service`).
  This differs from Ingestion Workers LLD 4.6 and is recorded in `CHANGELOG.md`; the tag pin is row W1.1.

## Consequences

- One place to read when an engine signature changes, and one place to fix.
- The workers have no domain, application or infrastructure layers of their own.
- A pin bump is a pull request a person reviews: `engine-bump.yml` opens it and never merges.
- The image carries the engine and its parser libraries; the workers add none (IWB-1).
