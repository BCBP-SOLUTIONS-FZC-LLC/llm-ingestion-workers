"""Workflow constants and the activity timeout table (LLD 15, 5.6): code, not settings (IWT-3).

Workflows import this module, so it is plain data and the standard library only. A constant
marked "must equal" has a twin in the Ingestion Service's settings; ``test_tuning_contract`` fails
when they differ (IWH-9). Changing a value is a code change that passes the replay gate.
"""

from __future__ import annotations

from dataclasses import dataclass

WORKFLOW_ACTIVE_BOUND_SECONDS = 14_400  # must equal ING workflow.bound_s
HOLD_LIVENESS_BOUND_SECONDS = 86_400  # must equal ING hold.liveness_bound_s
HOLD_BACKOFF_BASE_SECONDS = 30
HOLD_BACKOFF_CAP_SECONDS = 3_600  # must equal ING hold.backoff_cap_s
CANCEL_ACK_TIMEOUT_SECONDS = 60  # must equal ING cancel.ack_timeout_s
PARSE_START_TO_CLOSE_SECONDS = 7_200  # must equal ING parse.start_to_close_s; to be measured
PARSE_ATTEMPTS = 3  # must equal ING parse.attempts
PARSE_SCHEDULE_TO_CLOSE_SECONDS = 9_000  # must equal ING parse.schedule_to_close_s (IWA-10)
PARSE_HEARTBEAT_TIMEOUT_SECONDS = 60
PROMOTION_POLL_SECONDS = 300
PROMOTION_SOURCE_DELETE_WAIT_SECONDS = 604_800


@dataclass(frozen=True)
class ActivityPolicy:
    """One row of LLD 5.6. ``None`` for the heartbeat means the activity does not heartbeat."""

    start_to_close_s: int
    heartbeat_s: int | None
    attempts: int
    backoff_cap_s: int  # the first retry waits one second and doubles up to this, full jitter
    wait_for_cancel: bool  # work activities: WAIT_CANCELLATION_COMPLETED (IWA-11); else TRY_CANCEL


def _control(start: int, heartbeat: int | None = None, attempts: int = 5) -> ActivityPolicy:
    return ActivityPolicy(start, heartbeat, attempts, 10, False)


def _work(start: int, heartbeat: int | None, cap: int = 30) -> ActivityPolicy:
    return ActivityPolicy(start, heartbeat, 3, cap, True)


def _erase(start: int, heartbeat: int | None) -> ActivityPolicy:
    return ActivityPolicy(start, heartbeat, 3, 30, False)


ACTIVITY_POLICIES: dict[str, ActivityPolicy] = {
    **dict.fromkeys(
        (
            "admit_version",
            "version_state",
            "record_hold",
            "release_hold",
            "erase_should_proceed",
            "list_open_work",
            "promotion_state",
        ),
        _control(30),
    ),
    "quarantine_version": _control(300, 30),
    "supersede_after_cancel": _control(300, 30),
    "prepare_reindex": _control(60),
    "report_result": ActivityPolicy(60, None, 3, 10, False),
    "await_closed": ActivityPolicy(CANCEL_ACK_TIMEOUT_SECONDS + 30, 15, 1, 10, False),
    "resolve_collection": _work(60, None),
    "intake_checks": _work(300, 30),
    "parse": _work(PARSE_START_TO_CLOSE_SECONDS, PARSE_HEARTBEAT_TIMEOUT_SECONDS),
    "chunk": _work(900, 60),
    "enrich": _work(300, 60),
    "embed_store": _work(3_600, 60),
    "copy_pass": _work(14_400, 60),
    "catch_up_pass": _work(14_400, 60),
    "source_delete": _erase(14_400, 60),
    "read_placement": _erase(120, None),
    "ledger_and_publish": _erase(120, None),
    **dict.fromkeys(
        ("fence_and_hide", "delete_points", "delete_rows", "delete_objects", "verify"),
        _erase(1_800, 30),
    ),
    "delete_caches": _erase(300, 30),
}

LONGEST_NON_PARSE_HEARTBEAT_SECONDS = max(
    p.heartbeat_s for n, p in ACTIVITY_POLICIES.items() if n != "parse" and p.heartbeat_s
)


def check_parse_budget(
    start_to_close: int, schedule_to_close: int, heartbeat: int, active_bound: int
) -> None:
    """The three parse rules of LLD 15; raises ``ValueError`` naming the one that fails."""
    if start_to_close <= 2 * heartbeat:
        raise ValueError("parse start-to-close must exceed twice the parse heartbeat timeout")
    if schedule_to_close < start_to_close:
        raise ValueError("parse schedule-to-close must be at least its start-to-close")
    if schedule_to_close >= active_bound:
        raise ValueError("parse schedule-to-close must be below the workflow active bound (ID-39)")


check_parse_budget(
    PARSE_START_TO_CLOSE_SECONDS,
    PARSE_SCHEDULE_TO_CLOSE_SECONDS,
    PARSE_HEARTBEAT_TIMEOUT_SECONDS,
    WORKFLOW_ACTIVE_BOUND_SECONDS,
)
