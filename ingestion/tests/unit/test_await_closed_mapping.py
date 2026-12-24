"""W5.4: what ``await_closed`` reads as closed, on the pure mapping (IWC-8).

``PERMISSION_DENIED`` and ``DEADLINE_EXCEEDED`` cannot be produced by an unauthenticated test
server, so they are proven here only, the way the engine proves IAM's 401 and 403. The lookups
against a real server are ``tests/integration/test_await_closed_real_server.py``.
"""

from __future__ import annotations

import pytest
from temporalio.api.enums.v1 import WorkflowExecutionStatus as S
from temporalio.service import RPCStatusCode

from llm_ingestion_workers.activities.cancel import (
    CLOSED,
    WORKFLOW_NOT_FOUND,
    error_means_closed,
    status_means_closed,
)
from llm_ingestion_workers.workflows import cancel as workflow_side

NAMESPACE_NOT_FOUND = "type.googleapis.com/temporal.api.errordetails.v1.NamespaceNotFoundFailure"


def test_the_code_the_workflow_reads_is_the_code_the_activity_answers() -> None:
    assert workflow_side.CLOSED == CLOSED


@pytest.mark.parametrize("status", list(RPCStatusCode))
def test_only_a_missing_workflow_reads_as_closed(status: RPCStatusCode) -> None:
    for details in ([], [NAMESPACE_NOT_FOUND], ["x"], [WORKFLOW_NOT_FOUND]):
        got = error_means_closed(status, details)
        assert got == (status == RPCStatusCode.NOT_FOUND and details == [WORKFLOW_NOT_FOUND])


def test_only_a_status_that_cannot_run_again_is_closed() -> None:
    closed = {
        S.WORKFLOW_EXECUTION_STATUS_COMPLETED,
        S.WORKFLOW_EXECUTION_STATUS_FAILED,
        S.WORKFLOW_EXECUTION_STATUS_CANCELED,
        S.WORKFLOW_EXECUTION_STATUS_TERMINATED,
        S.WORKFLOW_EXECUTION_STATUS_TIMED_OUT,
    }
    for status in list(S.values()):
        assert status_means_closed(status) == (status in closed), S.Name(status)
    assert not status_means_closed(
        None
    )  # CONTINUED_AS_NEW is open too: the next run is the live one
