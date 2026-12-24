"""W1.4, IWH-9: each "must equal" constant of ``tuning.py`` against the Ingestion Service default.

The service value is read from the real ``Settings`` class in the working tree (its field default,
not an environment). A pair with no counterpart in the service today fails strictly as ``xfail``
with the reason, so it turns into a failure the day the service gets the setting (and the day
someone forgets the pair).
"""

from __future__ import annotations

import pytest
from ingestion.infrastructure.config import Settings

from llm_ingestion_workers import tuning


def default(field: str) -> object:
    return Settings.model_fields[field].default


@pytest.mark.parametrize(
    ("ours", "field"),
    [
        (tuning.WORKFLOW_ACTIVE_BOUND_SECONDS, "workflow_bound_s"),
        (tuning.PARSE_START_TO_CLOSE_SECONDS, "parse_start_to_close_s"),
        (tuning.PARSE_ATTEMPTS, "parse_attempts"),
        # engine 0.4.0 (working tree): the service now has these two settings
        (tuning.HOLD_LIVENESS_BOUND_SECONDS, "hold_liveness_bound_s"),
        (tuning.CANCEL_ACK_TIMEOUT_SECONDS, "cancel_ack_timeout_s"),
    ],
)
def test_constant_equals_the_service_default(ours: int, field: str) -> None:
    assert ours == default(field)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="the service defaults parse_schedule_to_close_s to unset (its LLD says 9,000)",
)
def test_parse_schedule_to_close_equals_the_service_default() -> None:
    assert default("parse_schedule_to_close_s") == tuning.PARSE_SCHEDULE_TO_CLOSE_SECONDS


@pytest.mark.xfail(
    strict=True,
    raises=KeyError,
    reason="the service has no setting for this pair (hold.backoff_cap_s is in its LLD 16 only); "
    "not verified in code",
)
@pytest.mark.parametrize(
    ("ours", "field"),
    [(tuning.HOLD_BACKOFF_CAP_SECONDS, "hold_backoff_cap_s")],
)
def test_pairs_the_service_has_no_setting_for(ours: int, field: str) -> None:
    assert ours == default(field)
