"""W1.8: every recorded history still replays; a changed command order fails (LLD 17.2, IWV-3).

The histories in ``histories/`` are recorded from real runs (``ingest_*``: the real wrappers on the
real engine, ``make record-histories``) and from scripted runs under LI-15 (``scripted_*``: a
30-day hold the real world cannot give on demand). No server is needed to replay.
"""

from __future__ import annotations

import pytest
from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from llm_ingestion_workers.versioning.replay import load_histories, replay_all
from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from llm_ingestion_workers.workflows.reindex import ReindexVersionWorkflow

from . import changed_orders
from .recorder import HISTORIES

# What the first recording holds; a missing file is a lost scenario, not a pass (LLD 17.2).
EXPECTED = {
    "ingest_gone",
    "ingest_not_mine",
    "ingest_quarantined_intake",
    "ingest_admission_wait",
    "ingest_hold_liveness_quarantine",
    "scripted_ingest_hold_30d_first",
    "scripted_ingest_hold_30d_last",
    "ingest_cancelled_in_hold",
    "reindex_planned",
    "reindex_redelivered",
    "reindex_refused",
    "reindex_not_mine",
    "erase_document_cancels_ingest",
    "erase_tender_nothing_placed",
    "erase_cancelled_in_hold",
}


@pytest.fixture(scope="module")
def histories() -> dict[str, WorkflowHistory]:
    return load_histories(HISTORIES)


def test_every_expected_scenario_is_recorded(histories: dict[str, WorkflowHistory]) -> None:
    assert EXPECTED <= set(histories), sorted(EXPECTED - set(histories))


async def test_every_recorded_history_replays(histories: dict[str, WorkflowHistory]) -> None:
    results = await replay_all(
        [IngestVersionWorkflow, ReindexVersionWorkflow, EraseScopeWorkflow], histories
    )
    assert {k: v for k, v in results.items() if v is not None} == {}


@pytest.mark.parametrize("variant", [changed_orders.AdmitBeforeState, changed_orders.ExtraCommand])
async def test_a_changed_command_order_fails_every_history_that_it_changes(
    histories: dict[str, WorkflowHistory], variant: type
) -> None:
    replayer = Replayer(workflows=[variant])
    for name in ("ingest_gone", "ingest_not_mine", "ingest_quarantined_intake"):
        with pytest.raises(Exception, match="[Nn]ondeterminism"):
            await replayer.replay_workflow(histories[name])
