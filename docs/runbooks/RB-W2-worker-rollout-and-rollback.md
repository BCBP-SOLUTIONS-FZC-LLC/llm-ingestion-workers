# RB-W2 Worker rollout and rollback

Alert: none; use it for a planned release and for the rollback RB-W1 asks for. On call: the
Ingestion team. Source: Ingestion Workers LLD 12.4, 16.5, 16.6, 5.5, 17.2.

## Before the rollout
* `make ci` is green, which includes the architecture rules and `make replay` (IWV-3).
* `make patch-audit` is clean, and any patch the release removes has no open workflow older than
  the build that introduced it (IWV-4). It is part of the release checklist.
* The chart: `make chart-check`. The image: `make docker-build` and `make trivy`.

## What a rollout does
* A rolling update of the two deployments, `llm-ingestion-workers-ingest` and
  `llm-ingestion-workers-erase`.
* On `SIGTERM` a pod's `/ready` goes to 503, both workers stop polling, and running activities get
  `WORKER_SHUTDOWN_GRACE_SECONDS` (300 s) to stop. A delete returns at its next generation or
  batch, with a retryable `Interrupted`; an activity still running at the end is retried
  elsewhere. `terminationGracePeriodSeconds` is the grace plus 60 s (LLD 12.4).
* All workflows continue on the new build at their next task (LLD 5.5, auto-upgrade).

## Watch during it
`/ready` of the new pods, IWAL-1 (RB-W1), IWAL-4 (a queue with no poller, RB-W3).

## Rollback
Redeploy the previous image tag of both deployments. Nothing in Postgres or in history is undone.

## Not built
Worker Deployments (IWV-5): the rollout is not a server-side current-build switch yet (see RB-W1).
