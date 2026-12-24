"""W2.1 and W1.5: the heartbeat interval, the view of a version and the shape check of open-work
ids. The heartbeat and the stop token on a real server are in
``integration/test_heartbeat_and_stop.py``."""

from __future__ import annotations

from uuid import uuid4

import pytest

from llm_ingestion_workers.activities._beat import BEATS_PER_TIMEOUT, interval_of
from llm_ingestion_workers.activities.control import open_work_ids, outcome_of_view, view_of
from llm_ingestion_workers.activities.engine_api import OpenWork, VersionState
from llm_ingestion_workers.tuning import ACTIVITY_POLICIES
from llm_ingestion_workers.types import OpenWorkIds, Outcome, VersionView

HAS_BEAT = sorted(n for n, p in ACTIVITY_POLICIES.items() if p.heartbeat_s)
NO_BEAT = sorted(n for n, p in ACTIVITY_POLICIES.items() if not p.heartbeat_s)


@pytest.mark.parametrize("name", HAS_BEAT)
def test_a_beat_comes_every_third_of_the_heartbeat_timeout(name: str) -> None:
    assert interval_of(name) * BEATS_PER_TIMEOUT == ACTIVITY_POLICIES[name].heartbeat_s


def test_parse_beats_every_twenty_seconds() -> None:
    assert interval_of("parse") == 20  # LLD 5.6, IWA-3


@pytest.mark.parametrize("name", NO_BEAT)
def test_an_activity_with_no_heartbeat_timeout_has_no_interval(name: str) -> None:
    with pytest.raises(ValueError, match="no heartbeat timeout"):
        interval_of(name)


def test_the_view_keeps_the_tombstone_and_the_hold_whole() -> None:
    s = VersionState(uuid4(), "indexed", "deleted", "admission", 3, True)
    assert view_of(s) == VersionView("indexed", "deleted", "admission", 3, True)
    assert view_of(VersionState(uuid4(), "parsing", None, None, 1, False)) == VersionView(
        "parsing", "", "", 1, False
    )


def test_the_outcome_of_a_view_is_what_workflows_branch_on() -> None:
    out = outcome_of_view(VersionView("parsing", "", "admission", 3, True))
    assert out == Outcome(
        kind="ok",
        code="parsing",
        stage="admission",
        counts={"role_version": 3, "has_collection": 1, "tombstoned": 0},
    )
    assert (
        outcome_of_view(VersionView("indexed", "deleted", "", 1, False)).counts["tombstoned"] == 1
    )


def test_well_formed_open_work_ids_pass() -> None:
    a, b, c = uuid4(), uuid4(), uuid4()
    w = OpenWork(
        (f"ingest:{a}:0", f"ingest:{b}:12", f"promotion:{c}"),
        (f"erase:tender:{a}", f"erase:document_version:{b}"),
    )
    assert open_work_ids(w) == OpenWorkIds(w.cancel_ids, w.wait_ids)
    assert open_work_ids(OpenWork((), ())) == OpenWorkIds((), ())


@pytest.mark.parametrize(
    "work",
    [
        OpenWork(("ingest:not-a-uuid:0",), ()),
        OpenWork((f"ingest:{uuid4()}",), ()),  # no attempt
        OpenWork((f"ingest:{uuid4()}:-1",), ()),
        OpenWork((f"ingest:{uuid4()}:0 extra",), ()),
        OpenWork((f"ingest:{str(uuid4()).upper()}:0",), ()),
        OpenWork((f"erase:tender:{uuid4()}",), ()),  # an erase is waited for, never cancelled
        OpenWork((), (f"ingest:{uuid4()}:0",)),
        OpenWork((), (f"erase:tenant:{uuid4()}",)),  # a tenant erase never waits for itself
        OpenWork((), ("erase:tender:CANARY",)),
    ],
)
def test_an_id_outside_its_shape_fails_the_call_instead_of_being_dropped(work: OpenWork) -> None:
    with pytest.raises(ValueError):
        open_work_ids(work)
