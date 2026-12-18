"""W1.6: the ActiveClock counts working time only (LLD 5.4, IWH-4, IWH-6)."""

from __future__ import annotations

from llm_ingestion_workers.workflows.clock import ActiveClock


def test_counts_running_time() -> None:
    c = ActiveClock(0, now=100.0)
    assert c.active(now=130.4) == 30


def test_a_pause_stops_the_count_and_resume_restarts_it() -> None:
    c = ActiveClock(0, now=0.0)
    c.pause(now=10.0)
    assert c.active(now=5000.0) == 10  # a long hold adds nothing
    c.resume(now=5000.0)
    assert c.active(now=5007.0) == 17


def test_pause_and_resume_are_idempotent() -> None:
    c = ActiveClock(0, now=0.0)
    c.pause(now=10.0)
    c.pause(now=99.0)
    c.resume(now=100.0)
    c.resume(now=200.0)
    assert c.active(now=105.0) == 15


def test_carried_seconds_resume_across_continue_as_new() -> None:
    c = ActiveClock(700, now=50.0)
    assert c.active(now=60.0) == 710


def test_a_clock_that_runs_backwards_never_lowers_the_count() -> None:
    c = ActiveClock(5, now=100.0)
    assert c.active(now=90.0) == 5
    c.pause(now=80.0)
    assert c.active(now=80.0) == 5
