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
    # recorded after the patch ``erase-objects-and-caches`` (engine 0.4.0, real runs); the three
    # above are the same erases recorded before it and must keep replaying
    "erase_document_cancels_ingest_patched",
    "erase_tender_objects_caches_patched",
    "erase_cancelled_in_hold_patched",
    "erase_tenant_in_soak",  # open: the placement saved, the soak timer running, no gate yet
    "erase_tenant_gate_refused",  # closed: the gate said no, nothing was deleted
    "erase_tenant_soak_abandoned",  # closed: the soak ran out, the registry had reverted
    "erase_tenant_soak_gate_two_quiet_passes",  # closed: past the gate, the whole quiescence loop
    "erase_tenant_soak_wait_by_the_gate",  # the engine's own `tenant_soak` wait, then the loop
    # recorded after the patches ``ingest-parse-chunk`` and ``reindex-parse-chunk`` (real runs on
    # the real engine); ``reindex_planned``, ``reindex_redelivered`` and
    # ``scripted_ingest_hold_30d_*`` above are the same workflows recorded before them
    "ingest_parse_chunk",
    "ingest_parse_quarantined",
    "ingest_parse_hold_liveness_quarantine",
    "ingest_key_access_denied_cancelled",
    "reindex_parse_chunk",
    "reindex_redelivered_chunked",
    "reindex_quarantined_again",
    "scripted_ingest_received_hold_30d_first",
    "scripted_ingest_received_hold_30d_last",
}
TENANT = (
    "erase_tenant_in_soak",
    "erase_tenant_gate_refused",
    "erase_tenant_soak_abandoned",
    "erase_tenant_soak_gate_two_quiet_passes",
)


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


@pytest.mark.parametrize("name", TENANT)
async def test_a_delete_moved_ahead_of_the_gate_fails_the_tenant_erase_replay(
    histories: dict[str, WorkflowHistory], name: str
) -> None:
    """IWV-7: the replay set holds a tenant erase before its gate (in the soak), refused at it and
    past it, and an edit that deletes before the gate fails every one of them."""
    with pytest.raises(Exception, match="[Nn]ondeterminism"):
        await Replayer(workflows=[changed_orders.DeleteBeforeGate]).replay_workflow(histories[name])


def _facts(history: WorkflowHistory) -> tuple[set[str], int]:
    """The activity types a history scheduled, and how many patch markers it recorded."""
    acts = {
        e.activity_task_scheduled_event_attributes.activity_type.name
        for e in history.events
        if e.HasField("activity_task_scheduled_event_attributes")
    }
    markers = sum(1 for e in history.events if e.HasField("marker_recorded_event_attributes"))
    return acts, markers


def test_the_histories_recorded_before_the_patch_keep_the_old_order() -> None:
    """The old ones have no marker and no object or cache step, and are not re-recorded (IWV-1):
    the patched code replays them as they were; the new ones carry the marker and the steps."""
    h = load_histories(HISTORIES)
    for name in ("erase_document_cancels_ingest", "erase_tender_nothing_placed"):
        acts, markers = _facts(h[name])
        assert markers == 0 and not {"delete_objects", "delete_caches"} & acts, name
    for name in ("erase_document_cancels_ingest_patched", "erase_tender_objects_caches_patched"):
        acts, markers = _facts(h[name])
        assert markers == 1 and {"delete_objects", "delete_caches"} <= acts, name


def test_the_ingest_and_reindex_histories_recorded_before_the_patches_keep_the_old_order() -> None:
    """``reindex_planned`` and ``reindex_redelivered`` end after ``prepare_reindex`` and the 30-day
    hold of a ``parsing`` version ends after ``resolve_collection``: no parse, no chunk, no marker.
    The patched code replays them as they were; the new ones run the steps and carry the marker."""
    h = load_histories(HISTORIES)
    for name in ("reindex_planned", "reindex_redelivered", "scripted_ingest_hold_30d_last"):
        acts, markers = _facts(h[name])
        assert markers == 0 and not {"parse", "chunk"} & acts, name
    for name in ("reindex_parse_chunk", "reindex_redelivered_chunked", "ingest_parse_chunk"):
        acts, markers = _facts(h[name])
        assert markers == 1 and {"parse", "chunk"} <= acts and "embed_store" not in acts, name
    acts, markers = _facts(h["ingest_parse_quarantined"])
    assert markers == 1 and "parse" in acts and "chunk" not in acts


@pytest.mark.parametrize(
    "variant", [changed_orders.ChunkBeforeParse, changed_orders.EmbedAfterChunk]
)
async def test_a_changed_order_of_the_new_steps_fails_the_replay_that_runs_them(
    histories: dict[str, WorkflowHistory], variant: type
) -> None:
    """IWV-1: parse then chunk is pinned by ``ingest_parse_chunk``; embed_store must not creep in
    ahead of ``enrich`` (a run past it would hold every document for a day)."""
    with pytest.raises(Exception, match="[Nn]ondeterminism"):
        await Replayer(workflows=[variant]).replay_workflow(histories["ingest_parse_chunk"])
