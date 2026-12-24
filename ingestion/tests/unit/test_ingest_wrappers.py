"""W2.3, W3.1, W4.1: what the ``parse``, ``chunk`` and ``embed_store`` wrappers hand to a workflow.

The mapping functions and the key shape check, on the engine's own result types. What each wrapper
does against the real engine is in ``integration/test_ingest_stages_real_engine.py``.
"""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest

from llm_ingestion_workers.activities._beat import Beat, stoppable
from llm_ingestion_workers.activities.engine_api import (
    Cancelled,
    Chunked,
    Interrupted,
    Parsed,
    Stored,
)
from llm_ingestion_workers.activities.ingest import chunked, parsed, stored
from llm_ingestion_workers.errors import check_ref
from llm_ingestion_workers.types import Outcome

T, V = str(uuid4()), str(uuid4())
HASH = "ab" * 32
IR = f"{T}/ingestion/{V}/ir/{HASH}.json"
SET = f"{T}/ingestion/{V}/chunks/{HASH}.json"


def test_parse_hands_back_counts_and_the_irs_key() -> None:
    out = parsed(Parsed(IR, 60, 2, 8, 3, 5), T, V)
    assert out == Outcome(
        kind="ok",
        ref=IR,
        counts={
            "pages": 60,
            "pages_needs_review": 2,
            "ocr_pages": 8,
            "ocr_calls": 3,
            "cache_hits": 5,
        },
    )


def test_chunk_hands_back_the_set_key_and_its_size() -> None:
    assert chunked(Chunked(SET, 12), T, V) == Outcome(kind="ok", ref=SET, counts={"chunks": 12})


def test_embed_store_hands_back_counts_as_integers_and_the_lower_versions() -> None:
    lower = f"ingest:{uuid4()}:0"
    out = stored(Stored(12, True, False, (lower,)))
    assert out == Outcome(
        kind="ok", counts={"chunks": 12, "committed": 1, "indexed_notified": 0}, ids=(lower,)
    )
    assert stored(Stored(0, False, False, ())).ids == ()


@pytest.mark.parametrize(
    "bad",
    [
        f"ingest:{uuid4()}:x",  # not an attempt number
        f"promotion:{uuid4()}",  # embed_store cancels ingest runs only
        "ingest:not-a-uuid:0",
        f"erase:tender:{uuid4()}",
        "",
    ],
)
def test_a_cancel_id_outside_the_known_shapes_is_refused_not_dropped(bad: str) -> None:
    """IWB-9: dropping one would let a supersession skip a version still running."""
    with pytest.raises(ValueError, match="cancel id"):
        stored(Stored(1, True, True, (f"ingest:{uuid4()}:0", bad)))


@pytest.mark.parametrize(
    ("ref", "kind"),
    [
        (IR, "ir"),
        (SET, "chunks"),
        (f"{T}/ingestion/{V}/ir/{'0' * 64}.json", "ir"),
    ],
)
def test_a_key_of_this_versions_own_shape_passes(ref: str, kind: str) -> None:
    assert check_ref(ref, kind, T, V) == ref


@pytest.mark.parametrize(
    "ref",
    [
        IR.replace(T, str(uuid4())),  # another tenant's
        IR.replace(V, str(uuid4())),  # another version's
        IR + "/",
        IR.replace("ir/", "ir/../"),
        IR.replace(".json", ".bin"),
        IR.replace(HASH, "AB" * 32),  # upper case is not what the engine writes
        IR.replace(HASH, "ab" * 31),  # a short hash
        f"{IR}\n",
        "",
        SET,  # the right shape for the other kind
        f"{T}/ingestion/{V}/ir/{HASH}.json/../../x",
    ],
)
def test_any_other_key_is_refused_before_it_enters_a_history_or_reaches_the_engine(
    ref: str,
) -> None:
    with pytest.raises(ValueError, match="object key"):
        check_ref(ref, "ir", T, V)


def test_a_parse_that_returns_another_versions_key_is_a_defect_not_an_outcome() -> None:
    with pytest.raises(ValueError, match="object key"):
        parsed(Parsed(IR.replace(V, str(uuid4())), 1, 0, 0, 0, 0), T, V)


async def test_a_stop_that_the_engine_answers_with_cancelled_on_shutdown_is_retryable() -> None:
    """``embed_store`` raises ``Cancelled`` for every stop. A worker shutdown is not a cancel of the
    workflow: it must become ``Interrupted`` (a retry on another pod), never the workflow's own
    cancellation. The shutdown flag is the one ``Beat.watch_shutdown`` sets."""
    seen: list[Beat] = []

    async def call(_heartbeat: object, stop: object) -> Outcome:
        # the shutdown has been announced: the token is set, the engine stops after a batch
        assert callable(stop)
        for _ in range(100):
            await asyncio.sleep(0.01)
            if seen and seen[0].shutdown:
                raise Cancelled
        raise AssertionError("the shutdown never reached the token")

    class Announced(Beat):
        async def watch_shutdown(self) -> None:
            self.shutdown = self.stopping = True

    import llm_ingestion_workers.activities._beat as beat_module

    original = beat_module.Beat

    def make() -> Beat:
        b = Announced()
        seen.append(b)
        return b

    beat_module.Beat = make  # type: ignore[assignment,misc]
    try:
        with pytest.raises(Interrupted):
            await stoppable(call, 0.05)  # type: ignore[arg-type]
    finally:
        beat_module.Beat = original  # type: ignore[misc]


async def test_cancelled_without_a_shutdown_stays_cancelled() -> None:
    """The same error with no shutdown is the engine saying it was told to stop: it propagates."""

    async def call(_heartbeat: object, _stop: object) -> Outcome:
        raise Cancelled

    with pytest.raises(Cancelled):
        await stoppable(call, 0.05)  # type: ignore[arg-type]
