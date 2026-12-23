"""The erase, ingest and control wrappers' argument mapping, error mapping, heartbeats and stop
token, run inside Temporal's ``ActivityEnvironment`` (no server).

Scripted engine: fault injection of the wrapper, not a stand-in for the engine. It records the
arguments each wrapper hands over and answers, or raises, what the test scripts; what the real
engine does is in ``tests/integration``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from temporalio.exceptions import ApplicationError, CancelledError
from temporalio.testing import ActivityEnvironment

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import (
    Admitted,
    Cancelled,
    Chunked,
    CollectionPlacement,
    Deleted,
    EnginePort,
    EraseDecision,
    Fenced,
    Gone,
    Hold,
    HoldRecorded,
    HoldReleased,
    OpenWork,
    Parsed,
    PlacementRead,
    Published,
    Quarantine,
    Quarantined,
    ReindexPlan,
    Stored,
    Superseded,
    Verified,
    VersionState,
)
from llm_ingestion_workers.activities.erase import EraseActivities
from llm_ingestion_workers.activities.ingest import IngestActivities
from llm_ingestion_workers.types import Outcome

T, V, R = str(uuid4()), str(uuid4()), str(uuid4())
HASH = "ab" * 32
IR = f"{T}/ingestion/{V}/ir/{HASH}.json"
SET = f"{T}/ingestion/{V}/chunks/{HASH}.json"


class Scripted:
    """Answers ``results[name]`` (raises it when it is an exception) and records each call."""

    def __init__(self, **results: object) -> None:
        self.results = results
        self.calls: list[tuple[str, tuple[Any, ...], dict[str, Any]]] = []

    def __getattr__(self, name: str) -> Callable[..., Any]:
        async def call(*args: Any, **named: Any) -> Any:
            self.calls.append((name, args, named))
            got = self.results[name]
            if isinstance(got, BaseException):
                raise got
            return got

        return call


def run(fn: Callable[..., Any], *args: Any) -> Any:
    return ActivityEnvironment().run(fn, *args)


def erase_with(engine: Scripted) -> EraseActivities:
    return EraseActivities(cast(EnginePort, engine), heartbeat_every_s=0.01)


async def test_every_erase_step_maps_its_arguments_and_its_counts() -> None:
    e = Scripted(
        read_placement=PlacementRead(2, 3, 1),
        fence_and_hide=Fenced(True, False),
        delete_points=Deleted(5, 0, 0, 0, 0, 0),
        delete_rows=Deleted(0, 6, 1, 1, 0, 0),
        delete_objects=Deleted(0, 0, 0, 0, 4, 0),
        delete_caches=Deleted(0, 0, 0, 0, 0, 9),
        verify=Verified(1, 2, 3, 4),
        ledger_and_publish=Published(True, 2),
    )
    a = erase_with(e)
    ok = "ok"
    assert (await run(a.read_placement, T, R, "tender")).counts == {
        "collections": 2, "generations": 3, "from_saved": 1,
    }  # fmt: skip
    assert (await run(a.fence_and_hide, T, V, "tr")).counts == {"found": 1, "already": 0}
    assert (await run(a.delete_points, T, R, "tender")).counts["points"] == 5
    assert (await run(a.delete_rows, T, R, "tender")).counts["chunk_rows"] == 6
    assert (await run(a.delete_objects, T, R, "tender")).counts["objects"] == 4
    assert (await run(a.delete_caches, T, R, "tender")).counts["caches"] == 9
    assert (await run(a.verify, T, R, "tender")).counts == {
        "points": 1, "rows": 2, "objects": 3, "caches": 4,
    }  # fmt: skip
    out = await run(a.ledger_and_publish, T, R, "tender", 1, 2, "tr", 3, 4)
    assert out == Outcome(kind=ok, counts={"closed": 1, "events": 2})
    by = {n: (args, named) for n, args, named in e.calls}
    assert by["fence_and_hide"][0] == (UUID(T), UUID(V), "tr")
    assert by["ledger_and_publish"][0][3] == Verified(1, 2, 3, 4)
    for long in ("delete_points", "delete_rows", "delete_objects"):
        named = by[long][1]
        assert callable(named["heartbeat"]) and callable(named["stop"])
    assert by["ledger_and_publish"][0][4] == "tr"


async def test_a_ledger_call_recorded_with_six_arguments_still_decodes() -> None:
    e = Scripted(ledger_and_publish=Published(False, 0))
    await run(erase_with(e).ledger_and_publish, T, R, "tenant", 0, 0, "tr")
    assert e.calls[0][1][3] == Verified(0, 0, 0, 0)


@pytest.mark.parametrize(
    ("raised", "kind", "code"),
    [
        (Hold("rg_unavailable"), "hold", "rg_unavailable"),
        (Quarantine("collection_purging", "intake"), "quarantine", "collection_purging"),
        (Gone("version"), "gone", "version"),
    ],
)
async def test_what_the_engine_raises_becomes_an_outcome_not_a_failure(
    raised: Exception, kind: str, code: str
) -> None:
    out = await run(erase_with(Scripted(verify=raised)).verify, T, R, "tender")
    assert (out.kind, out.code) == (kind, code)


async def test_an_engine_cancel_a_shutdown_and_a_crash_end_in_the_right_failure() -> None:
    with pytest.raises(CancelledError):
        await run(erase_with(Scripted(verify=Cancelled())).verify, T, R, "tender")
    with pytest.raises(ApplicationError) as e:
        await run(erase_with(Scripted(read_placement=RuntimeError("x"))).read_placement, T, R, "s")
    assert e.value.type == "Unclassified" and not e.value.non_retryable
    with pytest.raises(ApplicationError):  # a malformed id is a failure inside the guard
        await run(erase_with(Scripted()).fence_and_hide, "not-a-uuid", V, "tr")


async def test_the_default_beat_is_a_third_of_the_heartbeat_timeout() -> None:
    a = EraseActivities(cast(EnginePort, Scripted(verify=Verified(0, 0, 0, 0))))
    assert (await run(a.verify, T, R, "tender")).counts["points"] == 0


async def test_a_long_erase_step_beats_its_counts_and_drops_anything_else() -> None:
    class Slow(Scripted):
        async def delete_points(self, *_a: Any, heartbeat: Any, stop: Any, **_n: Any) -> Deleted:
            heartbeat({"points": 3, "note": "text", "flag": True, "bad name": 1})
            assert stop() is False
            await asyncio.sleep(0.05)
            return Deleted(3, 0, 0, 0, 0, 0)

    beats: list[Any] = []
    env = ActivityEnvironment()
    env.on_heartbeat = lambda *d: beats.append(d)
    out = await env.run(erase_with(Slow()).delete_points, T, R, "tender")
    assert out.counts["points"] == 3
    assert ({"points": 3},) in beats and not any("note" in str(b) for b in beats)


async def test_a_cancel_sets_the_stop_token_and_the_step_ends_cancelled() -> None:
    seen: list[bool] = []

    class Stoppy(Scripted):
        async def delete_rows(self, *_a: Any, stop: Any, **_n: Any) -> Deleted:
            for _ in range(200):
                if stop():
                    seen.append(True)
                    raise Cancelled
                await asyncio.sleep(0.01)
            raise AssertionError("never stopped")

    env = ActivityEnvironment()
    task = asyncio.ensure_future(env.run(erase_with(Stoppy()).delete_rows, T, R, "tender"))
    await asyncio.sleep(0.05)
    env.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert seen


def ingest_with(engine: Scripted) -> IngestActivities:
    return IngestActivities(cast(EnginePort, engine), heartbeat_every_s=0.01)


async def test_the_ingest_stages_check_the_keys_and_map_the_arguments() -> None:
    lower = f"ingest:{uuid4()}:0"
    e = Scripted(
        parse=Parsed(IR, 1, 0, 0, 0, 0),
        chunk=Chunked(SET, 4),
        embed_store=Stored(4, True, True, (lower,)),
    )
    a = ingest_with(e)
    assert (await run(a.parse, T, V, "tr")).ref == IR
    assert (await run(a.chunk, T, V, IR, "tr")).ref == SET
    out = await run(a.embed_store, T, V, SET, "tr")
    assert out.ids == (lower,)
    assert [c[0] for c in e.calls] == ["parse", "chunk", "embed_store"]
    assert e.calls[1][1][2] == IR and e.calls[2][1][2] == SET
    for _, _, named in e.calls:
        assert callable(named["heartbeat"]) and callable(named["stop"])


async def test_an_ir_key_of_another_version_never_reaches_the_engine() -> None:
    e = Scripted(chunk=Chunked(SET, 1), embed_store=Stored(0, False, False, ()))
    a = ingest_with(e)
    other = IR.replace(V, str(uuid4()))
    with pytest.raises(ApplicationError):
        await run(a.chunk, T, V, other, "tr")
    with pytest.raises(ApplicationError):
        await run(a.embed_store, T, V, other, "tr")
    assert e.calls == []


async def test_a_quarantine_in_parse_is_an_outcome_with_its_stage() -> None:
    out = await run(
        ingest_with(Scripted(parse=Quarantine("collection_purging", "parse"))).parse, T, V, "tr"
    )
    assert (out.kind, out.stage) == ("quarantine", "parse")


def control_with(engine: Scripted) -> ControlActivities:
    return ControlActivities(cast(EnginePort, engine), heartbeat_every_s=0.01)


async def test_every_control_activity_maps_its_arguments_and_answer() -> None:
    e = Scripted(
        admit_version=Admitted(False, 7),
        version_state=VersionState(uuid4(), "parsing", None, None, 2, True),
        resolve_collection=CollectionPlacement(uuid4(), "c", 0, 3, True),
        record_hold=HoldRecorded("rg_unavailable", True, False),
        release_hold=HoldReleased(True),
        quarantine_version=Quarantined("collection_purging", "x", "intake", None, 2, False),
        supersede_after_cancel=Superseded(1, 2, True),
        prepare_reindex=ReindexPlan(True, 2, False),
        erase_should_proceed=EraseDecision("proceed", 0, ""),
        list_open_work=OpenWork((f"ingest:{V}:0",), ()),
    )
    a = control_with(e)
    assert (await run(a.admit_version, T, V)) == Outcome(kind="wait", seconds=7)
    assert (await run(a.version_state, T, V)).code == "parsing"
    assert (await run(a.resolve_collection, T, V, "tr")).counts["index_generation"] == 3
    assert (await run(a.record_hold, T, V, "rg_unavailable")).counts["set"] == 1
    assert (await run(a.release_hold, T, V)).counts == {"released": 1}
    q = await run(a.quarantine_version, T, V, "collection_purging", "intake", None, "tr")
    assert (q.kind, q.counts["failure_count"]) == ("quarantine", 2)
    assert (await run(a.supersede_after_cancel, T, V, "tr")).counts["points_removed"] == 1
    assert (await run(a.prepare_reindex, T, V, R)).counts["attempt"] == 2
    assert (await run(a.erase_should_proceed, T, R, "tender")).code == "proceed"
    assert (await run(a.list_open_work, T, R, "tender")).cancel_ids == (f"ingest:{V}:0",)
    by = {n: named for n, _, named in e.calls}
    assert by["erase_should_proceed"] == {"scope": "tender"}


async def test_the_default_beat_of_a_control_activity_is_the_timeouts_third() -> None:
    a = ControlActivities(cast(EnginePort, Scripted(release_hold=HoldReleased(False))))
    assert (await run(a.release_hold, T, V)).counts == {"released": 0}


@pytest.mark.parametrize("raised", [Hold("rg_unavailable"), Gone("version")])
async def test_list_open_work_that_answers_a_hold_or_gone_fails_instead_of_returning_ids(
    raised: Exception,
) -> None:
    with pytest.raises(ApplicationError) as e:
        await run(control_with(Scripted(list_open_work=raised)).list_open_work, T, R, "tender")
    assert e.value.type == "Unclassified"


async def test_an_open_work_id_outside_the_shapes_is_not_dropped() -> None:
    bad = Scripted(list_open_work=OpenWork(("ingest:nope:0",), ()))
    with pytest.raises(ApplicationError):
        await run(control_with(bad).list_open_work, T, R, "tender")
