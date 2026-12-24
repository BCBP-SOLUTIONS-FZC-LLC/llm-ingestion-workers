"""W2.4 on the real engine: the quarantine wrapper stores each triple of LLD 19.3 as asked.

The unit side (the engine's ``classify`` on every row) is ``contract/test_quarantine_triples.py``.
Here the wrapper writes through the real ``quarantine_version`` on real Postgres 19 and the stored
row is read back, so a triple the registry rewrote would show.
"""

from __future__ import annotations

import pytest

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.workflows.reasons import (
    STAGE_OF,
    bound_triple,
    liveness_triple,
    timeout_triple,
)
from tests.integration.stack import Stack, act

pytestmark = pytest.mark.integration

TRIPLES = (
    [timeout_triple(s) for s in STAGE_OF]
    + [bound_triple(s) for s in STAGE_OF]
    + [liveness_triple("embed_store", h) for h in ("qdrant_unavailable", "gateway_quota")]
    + [liveness_triple(s, "rg_unavailable") for s in STAGE_OF if s != "embed_store"]
)


@pytest.mark.parametrize("triple", sorted(set(TRIPLES)), ids=lambda t: "/".join(t))
async def test_the_engine_stores_the_triple_the_workflow_asked_for(
    stack: Stack, triple: tuple[str, str, str]
) -> None:
    reason, stage, cause = triple
    acts = ControlActivities(EngineApi(stack.engine.context))
    d = await stack.doc()
    v = await stack.version(d, 1)
    out = await act(acts.quarantine_version, str(d.tenant), str(v), reason, stage, cause, "")
    assert (out.kind, out.code, out.stage) == ("quarantine", reason, stage)
    assert await stack.quarantine_row(d, v) == (reason, stage, cause)
