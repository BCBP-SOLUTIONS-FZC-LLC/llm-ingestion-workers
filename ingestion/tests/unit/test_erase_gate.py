"""W6.3: the erase gate fails closed (LLD 6.3, IWE-1, IWE-2)."""

from __future__ import annotations

import pytest

from llm_ingestion_workers.types import EraseInput
from llm_ingestion_workers.workflows.erase_gate import decide_gate, id_matches_input


def test_only_a_plain_proceed_proceeds() -> None:
    assert decide_gate("ok", "proceed") == "proceed"


@pytest.mark.parametrize(
    ("kind", "code", "want"),
    [
        ("abandon", "", "abandoned"),
        ("refuse", "abandon", "abandoned"),
        ("gone", "", "abandoned"),
        ("refuse", "iam_unavailable", "refused"),
        ("hold", "database_unavailable", "held"),
        ("quarantine", "x", "refused"),
        ("ok", "", "refused"),  # an ok that does not say proceed is not a proceed
        ("ok", "anything_else", "refused"),
        ("proceed", "", "refused"),  # not in the outcome kinds: unknown fails closed
        ("brand_new_kind", "", "refused"),
        ("", "", "refused"),
        (None, "", "refused"),  # the call raised
    ],
)
def test_everything_else_fails_closed(kind: str | None, code: str, want: str) -> None:
    assert decide_gate(kind, code) == want


def test_a_first_wait_waits_and_a_second_is_a_refusal() -> None:
    assert decide_gate("wait") == "wait"
    assert decide_gate("wait", already_waited=True) == "refused"


def test_the_workflow_id_must_equal_its_input() -> None:
    e = EraseInput("tenant", "t1", "t1", "l1", "tr", 0)
    assert id_matches_input("erase:tenant:t1", e)
    for wrong in ("erase:tender:t1", "erase:tenant:t2", "ingest:t1:0", "", "erase:tenant:t1 "):
        assert not id_matches_input(wrong, e)


def test_a_held_erase_is_counted_as_held_not_as_refused() -> None:
    """LLD 14.1: ``workflow_ends_total`` carries the end as returned (decided with the report)."""
    from llm_ingestion_workers.workflows import names
    from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow

    seen: list[tuple[str, str]] = []

    class M:
        def workflow_end(self, workflow: str, end: str) -> None:
            seen.append((workflow, end))

    w = EraseScopeWorkflow()
    w.metrics = M()  # type: ignore[assignment]
    assert w._end(names.END_HELD) == names.END_HELD
    assert seen == [("erase", "held")]


def test_the_soak_wait_is_never_a_second_wait() -> None:
    """Engine 0.4.0: the gate answers ``wait(left, tenant_soak)`` until the soak is out."""
    assert decide_gate("wait", "tenant_soak") == "wait"
    assert decide_gate("wait", "tenant_soak", already_waited=True) == "wait"
    assert decide_gate("wait", "other", already_waited=True) == "refused"
