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
`parse` exists in the engine now (0.4.0, untagged) and runs here on small documents (a 60 page PDF
and a Word specification, in the tests), but no memory figure was measured: the pod's memory limit
and the child limits (`PARSE_CHILD_MEMORY_BYTES` and the rest, read from the engine's settings) are
design defaults to be set from a benchmark on real tender documents and scans (row W7.1, IOQ-11).
The alert needs a kube-state-metrics series added to a registry first.
