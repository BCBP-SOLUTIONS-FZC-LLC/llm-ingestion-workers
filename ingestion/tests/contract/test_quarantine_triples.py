"""W2.4, IWH-5, IWH-6, IWH-3, LLD 19.3: every triple the workflow asks ``quarantine_version`` for
is one the engine's registry accepts, so none is rewritten to ``stage_failure`` / ``unclassified``
and none alerts.

The engine's real ``classify`` is the check. The timeout rows of IWH-5 and IWH-6 follow the LLD's
stated position: ``parse_timeout`` only at stage ``parse``, ``stage_failure`` / ``stage_timeout``
at every other step. IOQ-26 (whether a bound hit outside parse should say something else) is still
OPEN; when it closes, the rows below and ``workflows/reasons.py`` change together.
"""

from __future__ import annotations

import pytest
from ingestion.domain.reasons import classify

from llm_ingestion_workers.workflows.reasons import (
    STAGE_OF,
    STORE_HOLDS,
    bound_triple,
    liveness_triple,
    timeout_triple,
)

OTHER_STEPS = [s for s in STAGE_OF if s != "parse"]


def accepted(triple: tuple[str, str, str]) -> None:
    reason, stage, cause = triple
    got = classify(reason, stage, cause)
    assert (got.reason.value, got.stage, got.cause) == triple
    assert not got.alert, "a registry-valid timeout triple must not alert"


def test_row_1_parse_timed_out_on_every_attempt_or_used_its_whole_budget() -> None:
    assert timeout_triple("parse") == ("parse_timeout", "parse", "stage_timeout")
    accepted(timeout_triple("parse"))


@pytest.mark.parametrize("step", OTHER_STEPS)
def test_row_2_another_step_timed_out_on_every_attempt(step: str) -> None:
    assert timeout_triple(step) == ("stage_failure", STAGE_OF[step], "stage_timeout")
    accepted(timeout_triple(step))


def test_row_3_active_time_past_the_bound_while_at_parse() -> None:
    assert bound_triple("parse") == ("parse_timeout", "parse", "workflow_timeout")
    accepted(bound_triple("parse"))


@pytest.mark.parametrize("step", OTHER_STEPS)
def test_row_4_active_time_past_the_bound_at_any_other_step(step: str) -> None:
    """IOQ-26 is OPEN: this is the Ingestion Workers LLD's stated position."""
    assert bound_triple(step) == ("stage_failure", STAGE_OF[step], "stage_timeout")
    accepted(bound_triple(step))


@pytest.mark.parametrize("hold", sorted(STORE_HOLDS) + ["rg_unavailable", "gateway_quota"])
def test_row_5_a_non_exempt_hold_past_the_liveness_bound_during_embed_store(hold: str) -> None:
    want = (
        ("store_failure", "store", "retry_exhausted")
        if hold in STORE_HOLDS
        else ("embed_failure", "embed", "retry_exhausted")
    )
    assert liveness_triple("embed_store", hold) == want
    accepted(want)


@pytest.mark.parametrize("step", [s for s in STAGE_OF if s != "embed_store"])
def test_row_6_a_non_exempt_hold_past_the_liveness_bound_elsewhere(step: str) -> None:
    assert liveness_triple(step, "rg_unavailable") == (
        "stage_failure",
        STAGE_OF[step],
        "hold_timeout",
    )
    accepted(liveness_triple(step, "rg_unavailable"))


def test_the_check_has_teeth_a_parse_timeout_at_another_stage_is_rewritten_and_alerts() -> None:
    """The wrong answer to IWH-5: ``parse_timeout`` anywhere but ``parse`` is not in the registry."""
    got = classify("parse_timeout", "embed", "stage_timeout")
    assert (got.reason.value, got.cause, got.alert) == ("stage_failure", "unclassified", True)
