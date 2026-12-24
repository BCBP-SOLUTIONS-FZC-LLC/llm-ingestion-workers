# ADR-0003: Workflow numbers are code, not settings

Status: accepted. Source: Ingestion Workers LLD 15 (IWT-3); the Worker Pool's ADR-0004.

## Context

A timeout, a bound or a backoff that a workflow uses changes the commands it issues. If two pods
read different values from their environment, a replay on one pod can diverge from the history
written by the other and fail with a non-determinism error.

## Decision

- Every number a workflow uses (the active bound, the hold liveness bound, the backoff base and cap,
  the cancel acknowledgement timeout, the parse timeouts and attempts, the promotion polls) is a
  constant in `tuning.py`. No setting, no environment read, no global state in workflow code.
- Settings (`config.py`) hold only what may differ between pods without affecting replay: addresses,
  slots, the grace period, secret paths.
- A constant that must equal an Ingestion Service default is compared with it by a contract test
  (IWH-9). Changing a constant is a code change and passes the replay gate (IWV-3).

## Consequences

- A tuning change needs a release, not a config edit. That is the price of safe replay.
- The chart sets no workflow number: `values.yaml` carries slots and grace only, and the same image
  runs both roles.
