# RB-W6 Parse memory

Alert: IWAL-5 is **not built** (an OOM kill is a cluster series, not a workers metric; see
`docs/observability/metric-registry.md`). On call: the Ingestion team. Source: Ingestion Workers
LLD 12.1, 13.3, 7.3.

## What the design says
* A parse child killed at its memory limit is the engine's `quarantine` (`stage_failure` with cause
  `limit_exceeded` or `corrupt_file`), never retried.
* The parent pod OOM-killed is a crash: the activity retries; three in a row end as `parse_timeout`
  with cause `stage_timeout`.

## Not built
`parse` does not exist in the engine (engine 0.3.0 has no `parse`, `chunk`, `enrich` or
`embed_store`), so no memory behaviour of a parse can be observed or tuned yet. Nothing here can be
checked until it does. When it is built, the pod's memory limit and the child limits are the
settings to read; the alert needs a kube-state-metrics series added to a registry first.
