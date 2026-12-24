"""W1.3, IWB-9: ``errors.py`` holds copies of the engine's closed lists; they must not drift.

The workers may not import the Ingestion Service's domain (IWB-1), so a test does, once.
"""

from __future__ import annotations

from ingestion.domain.reasons import REGISTRY, HoldReason, QuarantineReason
from ingestion.engine.erase import iam_decision

from llm_ingestion_workers import errors


def test_quarantine_reasons() -> None:
    assert errors.QUARANTINE_REASONS == {r.value for r in QuarantineReason}


def test_hold_reasons() -> None:
    assert errors.HOLD_REASONS == {r.value for r in HoldReason}


def test_stages_and_causes() -> None:
    assert errors.STAGES == {s for e in REGISTRY.values() for s in e.stages}
    assert errors.CAUSES == {c for e in REGISTRY.values() for c in e.causes}


def test_refuse_codes_are_the_ones_the_engine_can_answer() -> None:
    answered = {iam_decision(status).code for status in (None, 401, 403, 500, 502, 418)} | {
        "iam_not_configured"
    }  # the last is returned by erase_should_proceed itself
    assert errors.REFUSE_CODES == answered
