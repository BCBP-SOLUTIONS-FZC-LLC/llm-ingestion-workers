"""W0.6 and W1.4: the tuning rules of LLD 15, 5.6 and IWQ-4."""

from __future__ import annotations

import os
from typing import Any

import pytest
from pydantic import ValidationError

from llm_ingestion_workers import tuning
from llm_ingestion_workers.config import Settings
from llm_ingestion_workers.queues import ROLE_QUEUES
from llm_ingestion_workers.tuning import ACTIVITY_POLICIES, check_parse_budget

GOOD = (7_200, 9_000, 60, 14_400)


def test_the_shipped_values_pass_the_parse_rules() -> None:
    check_parse_budget(*GOOD)


@pytest.mark.parametrize(
    ("start", "sched", "hb", "bound", "text"),
    [
        (120, 9_000, 60, 14_400, "twice"),  # exactly twice is not more than twice
        (100, 9_000, 60, 14_400, "twice"),
        (7_200, 7_199, 60, 14_400, "at least"),
        (7_200, 14_400, 60, 14_400, "below the workflow active bound"),
        (7_200, 20_000, 60, 14_400, "below the workflow active bound"),
    ],
)
def test_each_parse_rule_refuses(start: int, sched: int, hb: int, bound: int, text: str) -> None:
    with pytest.raises(ValueError, match=text):
        check_parse_budget(start, sched, hb, bound)


def test_schedule_to_close_equal_to_start_to_close_is_allowed() -> None:
    check_parse_budget(7_200, 7_200, 60, 14_400)


def test_every_registered_activity_has_a_policy() -> None:
    names = {a for q in ROLE_QUEUES.values() for a in (*q.work_activities, *q.control_activities)}
    assert names <= set(ACTIVITY_POLICIES)


def test_iwq4_no_control_activity_runs_longer_than_300_s() -> None:
    """IWQ-4: a control activity is short, so a busy work slot never starves it."""
    control = {a for q in ROLE_QUEUES.values() for a in q.control_activities}
    assert control
    assert all(ACTIVITY_POLICIES[a].start_to_close_s <= 300 for a in control)


def test_work_activities_wait_for_cancellation_and_control_ones_do_not() -> None:
    """IWA-11: only the work activities of the ingest role use WAIT_CANCELLATION_COMPLETED."""
    ingest = ROLE_QUEUES["ingest"]
    assert all(ACTIVITY_POLICIES[a].wait_for_cancel for a in ingest.work_activities)
    assert not any(ACTIVITY_POLICIES[a].wait_for_cancel for a in ingest.control_activities)


def test_attempts_follow_iwa_1() -> None:
    for name, p in ACTIVITY_POLICIES.items():
        assert p.attempts <= 5, name
    assert ACTIVITY_POLICIES["parse"].attempts == tuning.PARSE_ATTEMPTS == 3
    assert ACTIVITY_POLICIES["admit_version"].attempts == 5


def test_the_longest_non_parse_heartbeat_is_sixty_seconds() -> None:
    assert tuning.LONGEST_NON_PARSE_HEARTBEAT_SECONDS == 60


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(os.environ):
        if key.upper() in {f.upper() for f in Settings.model_fields} | {"APP_ENV", "ENVIRONMENT"}:
            monkeypatch.delenv(key)


def make(**kw: Any) -> Settings:
    base = {"environment": "local", "worker_role": "ingest", "temporal_address": "t:1"}
    return Settings(_env_file=None, **{**base, **kw})  # type: ignore[call-arg]


@pytest.mark.usefixtures("clean_env")
def test_shutdown_grace_must_exceed_the_longest_non_parse_heartbeat() -> None:
    assert make(worker_shutdown_grace_seconds=61).worker_shutdown_grace_seconds == 61
    for grace in (60, 1):
        with pytest.raises(ValidationError, match="WORKER_SHUTDOWN_GRACE_SECONDS"):
            make(worker_shutdown_grace_seconds=grace)


@pytest.mark.usefixtures("clean_env")
def test_the_default_grace_is_valid() -> None:
    assert make().worker_shutdown_grace_seconds == 300
