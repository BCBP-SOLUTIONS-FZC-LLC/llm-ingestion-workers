# RB-W8 A refused erase

Alert: IWAL-6 (`IWAL6EraseRefused`, ticket). On call: the Ingestion team. Source: Ingestion
Workers LLD 6.3 and its IAM check, IWE-1, IWE-2, 12.1.

## What a refusal is
`EraseScopeWorkflow` ended `refused` or `held` (counted apart in `workflow_ends_total`; the one alert covers both) and **deleted nothing**. It ends
that way when:
* the gate (`erase_should_proceed`) did not answer `proceed` and did not ask for a first wait: a
  `refuse`, an error, a `quarantine`, or a kind the workflow does not know;
* the gate answered `hold`: the run ends `held`;
* the workflow's id is not `erase:{scope}:{target_id}` of its input (IWE-2);
* the scope is `tenant`: the engine has no tenant erase, so the workflow does not run it.

## Check
1. Open the workflow's history in Temporal: the first activity is `erase_should_proceed`; its
   result code says why (`iam_unreachable`, `iam_denied`, `iam_error`, `iam_not_configured` are the
   engine's `refuse` codes). No activity at all means the id or the scope.
2. For an IAM code: check IAM's `plan-context` route (I-17) and the erase deployment's
   `IAM_BASE_URL` and egress. A tenant is purged only on IAM's `404` with `TENANT_NOT_FOUND`.

## Act
Fix the cause. Starting `erase:{scope}:{target_id}` again is allowed by the id policy (an erase
allows a duplicate, Ingestion Service LLD ID-34) and every step of a tender or document erase is
idempotent, but **nothing here can start it**: only the Ingestion Service's certificate starts
workflows (LLD 13.4), and the Ingestion Service has no starter or J8 replay yet.

## Not built
* Starting an erase again, by any command or tool (RB-W5).
* The tenant erase: no soak, no IAM wait, no quiescence loop. A tenant erase input ends `refused`
  today because the scope is not built, whatever IAM says.
