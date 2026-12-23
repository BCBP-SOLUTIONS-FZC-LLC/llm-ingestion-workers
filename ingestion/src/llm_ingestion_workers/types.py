"""The plain types (LLD 4.3): frozen dataclasses of ids, counts and codes, with no text field.

The one module workflows may import besides ``temporalio`` (IWD-1). No field can carry document
content (IWS-5); ``test_types_and_payloads`` scans every field name and type.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

EraseScope = Literal["document_version", "tender", "tenant"]
OutcomeKind = Literal["ok", "hold", "quarantine", "gone", "wait", "refuse"]


@dataclass(frozen=True)
class IngestInput:
    """Set by the starter from the verified envelope; ``tenant_id`` is mandatory."""

    tenant_id: str
    document_version_id: str
    attempt: int
    trace_id: str
    correlation_id: str


@dataclass(frozen=True)
class ReindexInput(IngestInput):
    """An ingest input plus the re-index request; ``attempt`` is at least 1."""

    request_id: str


@dataclass(frozen=True)
class EraseInput:
    """``not_before`` is the end of the tenant soak (epoch seconds, zero for other scopes).

    It is an input, not a clock read, so the workflow stays deterministic.
    """

    scope: EraseScope
    target_id: str
    tenant_id: str
    ledger_id: str
    trace_id: str
    not_before: int


@dataclass(frozen=True)
class PromotionInput:
    """``deadline`` is the report deadline in epoch seconds, set by I-6."""

    tenant_id: str
    migration_id: str
    trace_id: str
    deadline: int


@dataclass(frozen=True)
class Outcome:
    """The one shape every activity wrapper returns (LLD 4.4).

    ``refuse`` is the engine declining to go on and saying why; it is not a failure and not a
    quarantine. ``ref`` is the object key of what a stage wrote (the IR, the chunk set): an id, not
    content, checked against its shape before it leaves the wrapper. ``ids`` are workflow ids
    (``embed_store``'s ``cancel_ids``), each checked the same way. Both default to empty, so a
    payload recorded before they existed still decodes.
    """

    kind: OutcomeKind
    code: str = ""
    stage: str = ""
    counts: dict[str, int] = field(default_factory=dict)
    seconds: int = 0
    ref: str = ""
    ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class Continuation:
    """Carried across continue-as-new (LLD 5.7): integers, codes and the stages' object keys."""

    active_seconds: int
    hold_started_at: int
    stage: str
    # The object keys the stages before ``stage`` wrote (``parse``'s IR, ``chunk``'s set): a hold
    # that continues as new resumes at ``chunk`` or ``embed_store`` and needs them. Ids, not
    # content; empty by default so a memo written before they existed still decodes.
    ir_ref: str = ""
    set_ref: str = ""


@dataclass(frozen=True)
class VersionView:
    """What the engine's ``version_state`` says, as plain codes (``""`` where it has none).

    ``activities/control.py`` turns it into the ``Outcome`` a workflow branches on. It is its own
    type so the tombstone and the hold are kept whole until that one place decides what a workflow
    may see.
    """

    state: str
    tombstone: str
    hold_reason: str
    role_version: int
    has_collection: bool


@dataclass(frozen=True)
class OpenWorkIds:
    """The result of ``list_open_work``: workflow ids only, each checked against its shape.

    ``cancel_ids`` are the ingest, re-index and promotion workflows an erase cancels; ``wait_ids``
    are the open erases a tenant erase waits for and never cancels (ING ID-33).
    """

    cancel_ids: tuple[str, ...] = ()
    wait_ids: tuple[str, ...] = ()
