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
* the tenant gate said no: the registry no longer says `purging` (the run ends `abandoned`), IAM
  still knows the tenant after the second ask (`refused`), IAM did not answer, or no `IAM_BASE_URL`
  is set.

## Check
1. Open the workflow's history in Temporal: the first activity is `erase_should_proceed`; its
   result code says why (`iam_unreachable`, `iam_denied`, `iam_error`, `iam_not_configured` are the
   engine's `refuse` codes). No activity at all means the id or the scope.
   For a tenant the first activity is `read_placement` (saved before the soak), and the gate comes
   after the soak. Since engine 0.4.0 the soak is the engine's own clock: the gate answers
   `wait` with the code `tenant_soak` until the ledger intent's `started_at` plus the soak has
   passed, the workflow sleeps that long and asks again (any number of times; only IAM's code-less
   `wait` counts toward the refusal), and an intent that is missing is `abandon`. A tenant step that
   the engine refuses because the tenant is no longer purging ends in the hold `unclassified`; the
   workflow then asks the gate again and ends on its answer, `abandoned` or `refused`.
2. For an IAM code: check IAM's `plan-context` route (I-17) and the erase deployment's
   `IAM_BASE_URL` and egress. A tenant is purged only on IAM's `404` with `TENANT_NOT_FOUND`. A
   `200` makes the workflow wait 600 s once and ask again; a second `200` refuses: the tenant still
   exists in IAM.

## Act
Fix the cause. Starting `erase:{scope}:{target_id}` again is allowed by the id policy (an erase
allows a duplicate, Ingestion Service LLD ID-34) and every step of a tender or document erase is
idempotent, but **no command in this repository starts it**: only the Ingestion Service's
certificate starts workflows (LLD 13.4). The Ingestion Service does: a redelivered purge event, or
sweep J8 in its normal mode, which takes up an incomplete ledger entry through its starter so the
gate runs again (`python -m ingestion.engine.jobs j8`, engine 0.4.0; read in the engine, not run
here). The Ingestion Workers LLD 6.3 says J8 replays only after a restore; the Ingestion Service
wins where they differ and its LLD says J8 takes up incomplete entries. A refused tenant erase
stays refused by the registry until one of these starts it again; AL-8 pages on day 5 of 7.

## Not built
* Starting an erase again by a command of this repository (RB-W5).
* The alert for a tenant erase past day 5 of 7 (AL-8): no metric carries an erase's age.
