"""IWS-5: the plain types carry ids, counts and codes, never text."""

from __future__ import annotations

import dataclasses
import re
import types as pytypes
from typing import Literal, get_args, get_origin, get_type_hints

import pytest
from temporalio.converter import DataConverter

from llm_ingestion_workers import types as plain

TYPES = [
    plain.IngestInput,
    plain.ReindexInput,
    plain.EraseInput,
    plain.PromotionInput,
    plain.Outcome,
    plain.Continuation,
    plain.VersionView,
    plain.OpenWorkIds,
]
# A name that could carry text: content, a message, a path or a title.
TEXT_NAME = re.compile(
    r"text|content|body|message|msg|snippet|title|prompt|query|chunk|excerpt|detail|reason|"
    r"description|summary|path|filename|error|exception|traceback",
    re.IGNORECASE,
)
PLAIN_SCALARS = (str, int, float, bool)
# A field whose name looks like text but holds one code from a closed list (``errors.py``).
CODE_FIELDS = frozenset({"hold_reason"})


def text_fields(cls: type) -> list[str]:
    """Names of fields that could carry text, by name or by type."""
    bad = []
    hints = get_type_hints(cls)
    for f in dataclasses.fields(cls):
        tp = hints[f.name]
        ok_type = (
            tp in PLAIN_SCALARS
            or get_origin(tp) is Literal
            or tp in (dict[str, int], tuple[str, ...])  # counts; workflow ids
        )
        if (TEXT_NAME.search(f.name) and f.name not in CODE_FIELDS) or not ok_type:
            bad.append(f.name)
    return bad


@pytest.mark.parametrize("cls", TYPES, ids=lambda c: c.__name__)
def test_no_field_can_carry_text(cls: type) -> None:
    assert text_fields(cls) == []


def test_the_scan_fails_on_a_text_field() -> None:
    @dataclasses.dataclass(frozen=True)
    class Bad:
        tenant_id: str
        chunk_text: str
        note: list[str]

    assert text_fields(Bad) == ["chunk_text", "note"]


@pytest.mark.parametrize("cls", TYPES, ids=lambda c: c.__name__)
def test_plain_frozen_dataclasses(cls: type) -> None:
    assert dataclasses.is_dataclass(cls)
    assert cls.__dataclass_params__.frozen  # type: ignore[attr-defined]
    assert not isinstance(cls, pytypes.FunctionType)


def test_field_names_follow_the_lld() -> None:
    names = {c.__name__: [f.name for f in dataclasses.fields(c)] for c in TYPES}
    assert names["IngestInput"] == [
        "tenant_id",
        "document_version_id",
        "attempt",
        "trace_id",
        "correlation_id",
    ]
    assert names["ReindexInput"] == names["IngestInput"] + ["request_id"]
    assert names["EraseInput"] == [
        "scope",
        "target_id",
        "tenant_id",
        "ledger_id",
        "trace_id",
        "not_before",
    ]
    assert names["PromotionInput"] == ["tenant_id", "migration_id", "trace_id", "deadline"]
    assert names["Outcome"] == ["kind", "code", "stage", "counts", "seconds", "ref", "ids"]
    assert names["Continuation"] == [
        "active_seconds", "hold_started_at", "stage", "ir_ref", "set_ref",
    ]  # fmt: skip
    assert names["VersionView"] == [
        "state",
        "tombstone",
        "hold_reason",
        "role_version",
        "has_collection",
    ]
    assert names["OpenWorkIds"] == ["cancel_ids", "wait_ids"]


def test_outcome_kinds_are_the_six_of_the_lld() -> None:
    assert set(get_args(plain.OutcomeKind)) == {
        "ok",
        "hold",
        "quarantine",
        "gone",
        "wait",
        "refuse",
    }
    assert set(get_args(plain.EraseScope)) == {"document_version", "tender", "tenant"}


@pytest.mark.parametrize(
    "value",
    [
        plain.IngestInput("t", "v", 1, "tr", "co"),
        plain.ReindexInput("t", "v", 2, "tr", "co", "rq"),
        plain.EraseInput("tenant", "t", "t", "l", "tr", 1_800_000_000),
        plain.PromotionInput("t", "m", "tr", 1_800_000_000),
        plain.Outcome("wait", code="IAM_WAIT", counts={"points": 3}, seconds=600),
        plain.Continuation(100, 0, "parse"),
        plain.Continuation(100, 5, "chunk", ir_ref="t/ingestion/v/ir/" + "a" * 64 + ".json"),
        plain.Outcome("ok", counts={"chunks": 3}, ref="t/ingestion/v/chunks/x.json"),
        plain.Outcome("ok", ids=("ingest:a:0", "ingest:b:1")),
        plain.VersionView("indexed", "deleted", "", 2, True),
        plain.OpenWorkIds(("ingest:a:0",), ("erase:tender:b",)),
    ],
    ids=lambda v: type(v).__name__,
)
async def test_round_trip_through_temporals_converter(value: object) -> None:
    """The payload is JSON of ids, counts and codes, and comes back as the same value."""
    converter = DataConverter.default
    payloads = await converter.encode([value])
    assert await converter.decode(payloads, [type(value)]) == [value]


async def test_a_payload_recorded_before_the_object_keys_existed_still_decodes() -> None:
    """``ref``, ``ids`` and the two ``Continuation`` keys default to empty (histories and memos
    written before them replay; no recorded payload needs a new field)."""
    converter = DataConverter.default
    old_outcome = await converter.encode(
        [{"kind": "wait", "code": "", "stage": "", "counts": {}, "seconds": 600}]
    )
    [out] = await converter.decode(old_outcome, [plain.Outcome])
    assert out == plain.Outcome("wait", seconds=600) and out.ref == "" and out.ids == ()
    old_memo = await converter.encode(
        [{"active_seconds": 9, "hold_started_at": 0, "stage": "parse"}]
    )
    [cont] = await converter.decode(old_memo, [plain.Continuation])
    assert cont == plain.Continuation(9, 0, "parse") and cont.ir_ref == cont.set_ref == ""
