"""IWQ-1 to IWQ-6 and the registration lists (LLD 5.3)."""

from __future__ import annotations

import pytest

from llm_ingestion_workers import queues as q


def test_four_queue_names_and_no_tier_queues() -> None:
    """IWQ-5: enterprise and strict queues are not built; the names are exactly these four."""
    assert q.ALL_QUEUES == (
        "llm-ingestion",
        "llm-ingestion-control",
        "llm-ingestion-erase",
        "llm-ingestion-erase-control",
    )
    assert len(set(q.ALL_QUEUES)) == 4
    assert not any("enterprise" in n or "strict" in n for n in q.ALL_QUEUES)


def test_role_to_queue_table() -> None:
    assert q.ROLE_QUEUES["ingest"].work == "llm-ingestion"
    assert q.ROLE_QUEUES["ingest"].control == "llm-ingestion-control"
    assert q.ROLE_QUEUES["erase"].work == "llm-ingestion-erase"
    assert q.ROLE_QUEUES["erase"].control == "llm-ingestion-erase-control"
    assert q.queues_for_role("erase") is q.ROLE_QUEUES["erase"]
    assert {r.deployment for r in q.ROLE_QUEUES.values()} == {
        "llm-ingestion-workers-ingest",
        "llm-ingestion-workers-erase",
    }


def test_iwq1_erase_workflow_on_the_erase_queue_and_the_rest_on_ingest() -> None:
    assert q.work_queue_for_workflow("EraseScopeWorkflow") == q.ERASE_QUEUE
    for name in ("IngestVersionWorkflow", "ReindexVersionWorkflow", "PromotionCopyWorkflow"):
        assert q.work_queue_for_workflow(name) == q.INGEST_QUEUE
    with pytest.raises(KeyError):
        q.work_queue_for_workflow("Nope")


def _lists(role: q.Role) -> tuple[set[str], set[str]]:
    r = q.ROLE_QUEUES[role]
    return set(r.work_activities), set(r.control_activities)


def test_iwq2_no_erase_activity_on_an_ingest_queue_and_the_reverse() -> None:
    ing_work, ing_ctl = _lists("ingest")
    era_work, era_ctl = _lists("erase")
    assert not (ing_work | ing_ctl) & era_work
    assert not (era_work | era_ctl) & ing_work
    # the only names on both roles' control queues are the shared ones
    assert ing_ctl & era_ctl == q.SHARED_CONTROL_ACTIVITIES
    assert q.SHARED_CONTROL_ACTIVITIES == {
        "version_state",
        "record_hold",
        "release_hold",
        "await_closed",
    }
    # erase-only control activities are not on ingest, ingest-only ones are not on erase
    assert not {"erase_should_proceed", "list_open_work"} & ing_ctl
    assert not {"admit_version", "quarantine_version", "prepare_reindex"} & era_ctl
    # no ingest or re-index activity on the erase work queue (ING WK-9)
    assert not {"parse", "chunk", "enrich", "embed_store", "resolve_collection"} & era_work


def test_every_activity_sits_on_exactly_one_list_per_role() -> None:
    for role in q.ROLES:
        work, control = _lists(role)
        r = q.ROLE_QUEUES[role]
        assert not work & control, "an activity is on the work and the control queue"
        assert len(r.work_activities) == len(work)
        assert len(r.control_activities) == len(control)


def test_iwq3_only_workflows_name_a_control_queue() -> None:
    """A starter never names a control queue: the starter-side modules do not import them."""
    import ast
    from pathlib import Path

    root = Path(q.__file__).parent
    allowed = {"queues.py", "config.py", "worker.py"}
    names = {"INGEST_CONTROL_QUEUE", "ERASE_CONTROL_QUEUE"}
    for path in root.rglob("*.py"):
        rel = path.relative_to(root)
        if rel.parts[0] == "workflows" or (len(rel.parts) == 1 and rel.name in allowed):
            continue
        used = {n.id for n in ast.walk(ast.parse(path.read_text())) if isinstance(n, ast.Name)}
        used |= {
            a.attr for a in ast.walk(ast.parse(path.read_text())) if isinstance(a, ast.Attribute)
        }
        assert not used & names, f"{rel} names a control queue (IWQ-3)"


def test_iwq6_every_workflow_but_erase_uses_the_one_ingest_queue() -> None:
    """Until tier queues exist every tenant uses ``llm-ingestion`` (IWQ-6); no plan in the input."""
    from dataclasses import fields

    from llm_ingestion_workers.types import IngestInput

    assert {q.work_queue_for_workflow(w) for w in q.ROLE_QUEUES["ingest"].workflows} == {
        q.INGEST_QUEUE
    }
    assert not {f.name for f in fields(IngestInput)} & {"plan", "residency", "tier"}
