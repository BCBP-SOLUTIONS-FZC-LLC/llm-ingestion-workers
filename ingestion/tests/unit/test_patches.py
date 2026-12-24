"""W5.7: the patch registry and its gate (LLD 5.5, IWV-1, IWV-2, IWV-4, IWV-7).

The registry is empty (no command order has changed since the first recorded histories), so the
gate is proven on source text that does call ``patched`` and on the real wrapper: an id that is
not listed is refused, a direct ``workflow.patched`` is a violation, a listed id nobody calls is
a violation. Replay of the patched and the unpatched change is ``tests/replay/test_patches_replay.py``.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from llm_ingestion_workers.versioning.audit import scan
from llm_ingestion_workers.workflows import names, patches

WORKFLOWS = Path(patches.__file__).parent
KNOWN_WORKFLOWS = {
    names.INGEST_WORKFLOW,
    names.REINDEX_WORKFLOW,
    names.ERASE_WORKFLOW,
    names.PROMOTION_WORKFLOW,
}


def test_the_workflow_code_calls_patched_only_through_the_registry_with_listed_ids() -> None:
    found = scan(WORKFLOWS)
    assert found.violations == []
    assert found.ids == set(patches.REGISTRY), "every listed id is called and every call is listed"


def test_every_registered_patch_says_where_why_and_when_it_may_go() -> None:
    for pid, p in patches.REGISTRY.items():
        assert pid == p.id and re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", pid)
        assert p.workflow in KNOWN_WORKFLOWS
        assert p.reason.strip() and p.removal.strip()


def test_an_id_that_is_not_registered_is_refused_before_temporal_is_asked() -> None:
    with pytest.raises(ValueError, match="not in the registry"):
        patches.patched("never-listed")


def test_the_scan_finds_a_call_that_skips_the_registry(tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text(
        "from temporalio import workflow\nif workflow.patched('x'):\n    pass\n"
    )
    found = scan(tmp_path)
    assert found.ids == set() and len(found.violations) == 1 and "directly" in found.violations[0]


def test_the_scan_finds_an_id_that_is_not_a_literal(tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text(
        "from p import patched\nname = 'x'\nif patched(name):\n    pass\n"
    )
    found = scan(tmp_path)
    assert found.ids == set() and "string literal" in found.violations[0]


def test_the_scan_reads_the_ids_of_calls_through_the_wrapper(tmp_path: Path) -> None:
    (tmp_path / "a.py").write_text(
        "from p import patched\nif patched('first'):\n    pass\nif patched('second'):\n    pass\n"
    )
    assert scan(tmp_path).ids == {"first", "second"}


def test_a_listed_id_that_no_code_calls_is_a_finding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(
        patches.REGISTRY,
        "orphan",
        patches.Patch("orphan", names.INGEST_WORKFLOW, "why", "no open workflow before the build"),
    )
    assert scan(WORKFLOWS).ids != set(patches.REGISTRY)
