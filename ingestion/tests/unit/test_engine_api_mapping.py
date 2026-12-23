"""``EngineApi``: each method hands the engine function the context first and the ids in the
engine's own order (the port puts the target before the scope; the engine takes the scope first).

Scripted engine: fault injection of the wrapper, not a stand-in for the engine. The module's
engine functions are replaced by recorders, so only our argument mapping is under test; the real
calls are in ``tests/integration`` and the signatures are pinned by ``tests/contract``.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from llm_ingestion_workers.activities import engine_api
from llm_ingestion_workers.activities.engine_api import EngineApi, EngineContext

CTX = cast(EngineContext, object())
T, X, Y = uuid4(), uuid4(), uuid4()


def hb(_details: Any) -> None:
    return None


def stop() -> bool:
    return False


LONG = {"heartbeat": hb, "stop": stop}
# method, port arguments, port keywords, what the engine function must receive after the context
CASES: list[tuple[str, tuple[Any, ...], dict[str, Any], tuple[Any, ...], dict[str, Any]]] = [
    ("admit_version", (T, X), {}, (T, X), {}),
    ("version_state", (T, X), {}, (T, X), {}),
    ("resolve_collection", (T, X, "tr"), {}, (T, X, "tr"), {}),
    ("parse", (T, X, "tr"), LONG, (T, X), {**LONG, "trace_id": "tr"}),
    ("chunk", (T, X, "k", "tr"), LONG, (T, X, "k"), {**LONG, "trace_id": "tr"}),
    ("embed_store", (T, X, "k", "tr"), LONG, (T, X, "k"), {**LONG, "trace_id": "tr"}),
    ("record_hold", (T, X, "why"), {}, (T, X, "why"), {}),
    ("release_hold", (T, X), {}, (T, X), {}),
    ("quarantine_version", (T, X, "r", "s", None, "tr"), {}, (T, X, "r", "s", None),
     {"trace_id": "tr"}),
    ("supersede_after_cancel", (T, X, "tr"), {}, (T, X, "tr"), {}),
    ("prepare_reindex", (T, X, Y), {}, (T, X, Y), {}),
    ("erase_should_proceed", (T, X, "tender"), {}, (T, "tender", X), {}),
    ("list_open_work", (T, X, "tender"), {}, (T, "tender", X), {}),
    ("read_placement", (T, X, "tender"), {}, (T, "tender", X), {}),
    ("fence_and_hide", (T, X, "tr"), {}, (T, X, "tr"), {}),
    ("delete_points", (T, X, "tender"), LONG, (T, "tender", X), LONG),
    ("delete_rows", (T, X, "tender"), LONG, (T, "tender", X), LONG),
    ("delete_objects", (T, X, "tender"), LONG, (T, "tender", X), LONG),
    ("delete_caches", (T, X, "tender"), {}, (T, "tender", X), {}),
    ("verify", (T, X, "tender"), {}, (T, "tender", X), {}),
    ("ledger_and_publish", (T, X, "tender", "v", "tr"), {}, (T, "tender", X, "v", "tr"), {}),
]  # fmt: skip


@pytest.mark.parametrize(("name", "args", "named", "expect", "expect_named"), CASES)
async def test_each_method_passes_the_context_first_and_the_engines_argument_order(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    args: tuple[Any, ...],
    named: dict[str, Any],
    expect: tuple[Any, ...],
    expect_named: dict[str, Any],
) -> None:
    seen: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    answer = object()

    async def record(*a: Any, **n: Any) -> object:
        seen.append((a, n))
        return answer

    monkeypatch.setattr(engine_api, "_engine", SimpleNamespace(**{name: record}))
    assert await getattr(EngineApi(CTX), name)(*args, **named) == answer
    assert seen == [((CTX, *expect), expect_named)]


def test_the_cases_cover_every_method_of_the_port() -> None:
    methods = {
        n
        for n in vars(engine_api.EnginePort)
        if not n.startswith("_") and callable(getattr(engine_api.EnginePort, n))
    }
    assert methods == {c[0] for c in CASES}
