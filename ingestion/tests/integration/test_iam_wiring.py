"""W6.5 on the real thing: ``IAM_BASE_URL`` reaches the engine and the erase gate asks IAM.

The engine reads the setting in its own ``bootstrap.build`` (an ``IamClient`` when it is set, none
when it is not). The wrapper is the real ``erase_should_proceed`` over that engine, and IAM is the
real org-membership image of the Ingestion Service's compose (``make iam-up``); a tenant that does
not exist there answers ``404``, which is the "gone" that lets a tenant purge go on (ING ID-38).
The ``200`` and ``5xx`` answers cannot be made by a test (no tenant can be created in IAM) and are
proven on the engine's pure mapping in the Ingestion Service.
"""

from __future__ import annotations

import socket
import uuid
from collections.abc import AsyncIterator
from urllib.parse import urlparse

import pytest
import pytest_asyncio

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.types import Outcome
from tests.integration.stack import IAM_URL, Stack, act, open_stack, stack_is_up

pytestmark = pytest.mark.integration


def iam_is_up() -> bool:
    u = urlparse(IAM_URL)
    try:
        socket.create_connection((u.hostname or "", u.port or 80), timeout=2).close()
    except OSError:
        return False
    return True


@pytest_asyncio.fixture(loop_scope="session")
async def with_iam() -> AsyncIterator[Stack]:
    if not await stack_is_up() or not iam_is_up():
        pytest.skip("needs the stack ingestion-dev and IAM (make iam-up in the Ingestion Service)")
    s = await open_stack(iam_url=IAM_URL)
    try:
        yield s
    finally:
        await s.close()


async def purging(stack: Stack, left_s: int = 0) -> uuid.UUID:
    """The consumer's commit: registry `purging` and the ledger intent (engine 0.4.0 needs both)."""
    tenant = uuid.uuid4()
    await stack.purge_intent(tenant, left_s)
    return tenant


async def gate(stack: Stack, tenant: uuid.UUID) -> Outcome:
    acts = ControlActivities(EngineApi(stack.engine.context))
    return await act(acts.erase_should_proceed, str(tenant), str(tenant), "tenant")  # type: ignore[no-any-return]


async def test_iam_base_url_reaches_the_engine_and_the_real_iam_answers_the_gate(
    with_iam: Stack,
) -> None:
    assert with_iam.engine.context.iam is not None
    assert await gate(with_iam, await purging(with_iam)) == Outcome(kind="ok", code="proceed")


async def test_without_iam_base_url_the_gate_refuses_and_never_purges(stack: Stack) -> None:
    assert stack.engine.context.iam is None
    assert await gate(stack, await purging(stack)) == Outcome(
        kind="refuse", code="iam_not_configured"
    )


async def test_an_address_nothing_answers_on_refuses_as_unreachable() -> None:
    if not await stack_is_up():
        pytest.skip("needs the stack ingestion-dev")
    s = await open_stack(iam_url="http://127.0.0.1:1")
    try:
        assert await gate(s, await purging(s)) == Outcome(kind="refuse", code="iam_unreachable")
    finally:
        await s.close()


async def test_the_soak_is_the_engines_own_wait_and_iam_is_not_asked_during_it(
    with_iam: Stack,
) -> None:
    """Engine 0.4.0: ``wait(seconds left, tenant_soak)`` until the ledger row's soak has run out."""
    out = await gate(with_iam, await purging(with_iam, left_s=3600))
    assert out.kind == "wait" and out.code == "tenant_soak" and 3590 <= out.seconds <= 3600


async def test_a_tenant_with_no_ledger_intent_is_abandoned(with_iam: Stack) -> None:
    tenant = uuid.uuid4()
    await with_iam.registry(tenant, "purging")
    assert (await gate(with_iam, tenant)).kind == "gone"
