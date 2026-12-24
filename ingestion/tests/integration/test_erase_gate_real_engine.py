"""W6.3 on the real engine: the gate decision over what ``erase_should_proceed`` really answers.

Real Postgres and the real wrapper. The refusal by IAM (a tenant purge) needs IAM's answer and is
proven in the engine's own ``test_engine_erase.py``; here the decision function meets the shapes
the wrapper produces: proceed, abandon and the error of a bad scope.
"""

from __future__ import annotations

import pytest
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.workflows.erase_gate import decide_gate
from tests.integration.stack import Stack

pytestmark = pytest.mark.integration


async def test_the_gate_over_the_real_answers(stack: Stack) -> None:
    acts = ControlActivities(EngineApi(stack.engine.context))
    d = await stack.doc()
    v = await stack.version(d, 1)

    proceed = await acts.erase_should_proceed(str(d.tenant), str(v), "document_version")
    assert decide_gate(proceed.kind, proceed.code) == "proceed"

    # a tenant the registry does not say is `purging` is never purged
    abandon = await acts.erase_should_proceed(str(d.tenant), str(d.tenant), "tenant")
    assert decide_gate(abandon.kind, abandon.code) == "abandoned"

    # an error is not a proceed: the workflow sees the failure and the gate refuses
    with pytest.raises(ApplicationError):
        await acts.erase_should_proceed(str(d.tenant), str(d.tenant), "galaxy")
    assert decide_gate(None) == "refused"
