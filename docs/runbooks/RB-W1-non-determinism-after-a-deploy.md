# RB-W1 Non-determinism after a deploy

Alert: IWAL-1 (`IWAL1NonDeterminism`, `IWAL1WorkflowTaskFailures`, page). On call: the Ingestion
team (the rota is the Lead's, Ingestion Service LLD OQ-32).
Source: Ingestion Workers LLD 5.5, 12.1, 16.6, 14.7.

## What it means
A build changed the order or number of commands of a workflow, and a workflow that started on an
older build cannot replay on it. Its workflow tasks fail; the workflow does not progress. No
document is lost: state is in Postgres and in Temporal history (LLD 16.6).

## Check
1. Which queue and workflow type: the labels `task_queue` and `workflow_type` on
   `temporal_workflow_task_execution_failed{failure_reason="NonDeterminismError"}`.
2. Which build: `BUILD_ID` is the image tag (chart value `image.tag`).
3. Reproduce locally on the bad build: `make replay` replays every recorded history against the
   workflow code (IWV-3). It fails only for a history that was recorded; a change no recorded
   history covers is not caught there.
4. `make patch-audit`: the patch calls in the workflow code against `workflows/patches.py`.

## Act
1. Put the previous build back: redeploy the previous image tag of the deployment. State is not
   lost, and a workflow that failed on the bad build continues on the old one at its next task.
2. Do not terminate or reset the failing workflows. A terminated erase leaves its ledger intent
   open (AL-8 pages).
3. The fix is a patch marker through `workflows/patches.py` (IWV-1): add the entry first, call
   `patched("<id>")`, record a new history, and `make replay` must pass.

## Not built
* **Worker Deployments (IWV-5).** `worker.py` does not register a Worker Deployment version yet, so
  "set the previous build as current" (LLD 16.6) is a redeploy of the previous image, not a
  server-side switch.
* The replay suite runs in CI only when the engine pin lands (W1.1).
