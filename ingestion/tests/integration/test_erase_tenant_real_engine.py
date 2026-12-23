"""W6.2 on the real thing: the tenant scope of ``EraseScopeWorkflow`` on a real Temporal dev server,
the real engine on real Postgres 19 (row security), real Valkey and floci for S3 (Built only,
never Proven; build tracker 4b), and IAM's real org-membership image for the I-17 answer
(read-only ``GET``s: a tenant that does not exist there answers ``404``, which is the gone that lets
a purge go on). Nothing is scripted.

R&G is a closed port, so the tenant here owns rows, objects and cache keys but no collection (a
collection would need R&G's C-I2 to place it): ``read_placement`` saves an empty placement and the
points steps count zero. The run with points is ``needs_rg`` (written, not run). IAM answering
``200`` for a tenant that exists cannot be made (nothing here may write to IAM): the wait and the
second-``200`` refusal are scripted in ``tests/workflow/test_erase.py``.
"""

from __future__ import annotations

import socket
import time
import uuid
from collections.abc import AsyncIterator
from urllib.parse import urlparse

import pytest
import pytest_asyncio
from ingestion.engine import TenantErased, erase_tenant
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import CancelledError

from llm_ingestion_workers.workflows import names
from tests.integration.stack import (
    IAM_URL,
    Doc,
    Stack,
    need_floci,
    open_stack,
    stack_is_up,
)
from tests.integration.support_erase import (
    activity_names,
    erase_input,
    erase_workers,
    start_erase,
)
from tests.integration.support_ingest import local_server, record
from tests.integration.test_erase_real_engine import until_waiting

pytestmark = pytest.mark.integration

PASS = ["erase_should_proceed", "list_open_work", "read_placement", "delete_points", "delete_rows"]
PASS += ["delete_objects", "delete_caches", "verify", "list_open_work", "verify"]


def iam_is_up() -> bool:
    u = urlparse(IAM_URL)
    try:
        socket.create_connection((u.hostname or "", u.port or 80), timeout=2).close()
    except OSError:
        return False
    return True


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def tenant_stack() -> AsyncIterator[Stack]:
    """The real engine with IAM's real image behind ``IAM_BASE_URL``."""
    if not await stack_is_up() or not iam_is_up():
        pytest.skip("needs the stack ingestion-dev and IAM (make iam-up in the Ingestion Service)")
    need_floci()
    s = await open_stack(iam_url=IAM_URL)
    try:
        yield s
    finally:
        await s.close()


async def seed(
    stack: Stack, status: str = "purging", left_s: int = 0
) -> tuple[Doc, list[uuid.UUID], int]:
    """A tenant with two version rows, objects under each and under the tenant, and cache keys.

    The consumer's commit is made too (the registry flipped, the ledger intent started so that
    ``left_s`` seconds of the soak are left); the last item is when the soak ends. Engine 0.4.0
    counts the soak from that row and refuses to delete for a tenant without it.
    """
    d = await stack.doc()
    vs = [
        await stack.version(d, 1, "quarantined", placed=False),
        await stack.version(d, 2, "purged", placed=False),
    ]
    for v in vs:
        await stack.put_object(f"{d.tenant}/ingestion/{v}/ir.json")
        await stack.put_object(f"{d.tenant}/ingestion/{v}/chunks.json")
        await stack.put_cache(d.tenant, "ir", f"{v}:p1")
    await stack.put_object(f"{d.tenant}/profile/pin.json")  # tenant-wide, not under a version
    await stack.put_cache(d.tenant, "profile", "pin")
    not_before = await stack.purge_intent(d.tenant, left_s)
    await stack.registry(d.tenant, status)  # a status other than `purging` reverts it
    return d, vs, not_before


async def rows(stack: Stack, d: Doc) -> int:
    async with stack.tenant_conn(d.tenant) as c:
        return int(await c.fetchval("SELECT count(*) FROM ingestion.document_version"))


async def test_a_tenant_erase_saves_the_placement_waits_out_the_soak_and_ends_erased(
    tenant_stack: Stack,
) -> None:
    stack = tenant_stack
    d, vs, soak_ends = await seed(stack, left_s=4)
    other, other_vs, _ = await seed(stack)  # a second tenant that must come out untouched
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "tenant", d.tenant, soak_ends))
        assert await erase.result() == names.END_ERASED
        assert time.time() >= soak_ends, "the soak ended before the gate was asked"
        await record(erase, "erase_tenant_soak_gate_two_quiet_passes")
        history = await erase.fetch_history()
        ran = await activity_names(erase)

    assert ran == ["read_placement", *PASS, *PASS, *PASS, "ledger_and_publish"], (
        "placement before the soak; pass one finds data, passes two and three find none"
    )
    kinds = [e.event_type for e in history.events]
    first_timer = kinds.index(EventType.EVENT_TYPE_TIMER_STARTED)
    scheduled = [
        i for i, k in enumerate(kinds) if k == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
    ]
    assert scheduled[0] < first_timer < scheduled[1], (
        "read_placement, then the soak timer, then more"
    )
    assert "fence_and_hide" not in ran, "a tenant erase runs no fence (ING ID-33)"

    assert await rows(stack, d) == 0
    assert await stack.objects(f"{d.tenant}/") == 0 and await stack.caches(d.tenant) == 0
    assert await stack.registry(d.tenant) == "purged"
    assert (await stack.ledger(d.tenant, "tenant", d.tenant))["status"] == "completed"
    # the other tenant: every row, object and key still there
    assert await rows(stack, other) == 2
    assert await stack.objects(f"{other.tenant}/") == 5
    assert await stack.caches(other.tenant) == 3
    assert await stack.registry(other.tenant) == "purging"
    assert len(other_vs) == 2 and len(vs) == 2


async def test_a_tenant_erase_in_its_soak_has_saved_only_the_placement_and_cancels_cleanly(
    tenant_stack: Stack,
) -> None:
    """A real run caught mid-soak (an open history for the replay set), then cancelled."""
    stack = tenant_stack
    d, _, soak_ends = await seed(stack, left_s=3600)
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "tenant", d.tenant, soak_ends))
        await until_waiting(erase)  # the soak timer is in the history
        assert await activity_names(erase) == ["read_placement"]
        await record(erase, "erase_tenant_in_soak")
        await erase.cancel()
        with pytest.raises(WorkflowFailureError) as e:
            await erase.result()
        assert isinstance(e.value.cause, CancelledError)
    assert await rows(stack, d) == 2 and await stack.objects(f"{d.tenant}/") == 5
    assert await stack.registry(d.tenant) == "purging"


async def test_the_workflow_ends_where_the_engines_own_erase_tenant_ends(
    tenant_stack: Stack,
) -> None:
    """The twin: the same seed, erased by ``erase_tenant`` (the engine's whole loop, which has no
    Temporal) and by the workflow. Same end state and the same counts in the ledger's JSON."""
    stack = tenant_stack
    mine, _, _ = await seed(stack)
    theirs, _, _ = await seed(stack)
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(mine, "tenant", mine.tenant))
        assert await erase.result() == names.END_ERASED

    async def close_work(_work: object) -> bool:
        return True

    out = await erase_tenant(stack.engine.context, theirs.tenant, close_work=close_work)
    assert isinstance(out, TenantErased)
    assert (out.points, out.chunk_rows, out.objects, out.caches) == (0, 0, 5, 3)
    for d in (mine, theirs):
        assert await rows(stack, d) == 0
        assert await stack.objects(f"{d.tenant}/") == 0 and await stack.caches(d.tenant) == 0
        assert await stack.registry(d.tenant) == "purged"
        assert (await stack.ledger(d.tenant, "tenant", d.tenant))["status"] == "completed"
    assert (await stack.ledger(mine.tenant, "tenant", mine.tenant))["counts"].keys() == (
        await stack.ledger(theirs.tenant, "tenant", theirs.tenant)
    )["counts"].keys()


async def test_a_tenant_the_registry_no_longer_marks_purging_is_abandoned_and_keeps_everything(
    tenant_stack: Stack,
) -> None:
    stack = tenant_stack
    # reverted during the soak: the registry says so; the intent is still there
    d, _, soak_ends = await seed(stack, status="active", left_s=3)
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "tenant", d.tenant, soak_ends))
        assert await erase.result() == names.END_ABANDONED
        assert time.time() >= soak_ends, "the soak ran out first, then the gate said no"
        await record(erase, "erase_tenant_soak_abandoned")
        ran = await activity_names(erase)
    assert ran == ["read_placement", "erase_should_proceed"], "nothing destructive ran"
    assert await rows(stack, d) == 2
    assert await stack.objects(f"{d.tenant}/") == 5 and await stack.caches(d.tenant) == 3
    assert await stack.registry(d.tenant) == "active"


async def test_the_engines_own_soak_wait_is_slept_and_never_counted_as_iams(
    tenant_stack: Stack,
) -> None:
    """Engine 0.4.0 counts the soak itself: a caller's ``not_before`` of zero skips nothing. The
    gate answers ``wait(seconds left, tenant_soak)``, the workflow sleeps that long and asks again,
    and only then does IAM's real ``404`` let it go on. Real engine, real IAM image, real timer."""
    stack = tenant_stack
    d, _, soak_ends = await seed(stack, left_s=3)
    async with local_server() as env, erase_workers(env.client, stack):
        erase = await start_erase(env.client, erase_input(d, "tenant", d.tenant, 0))
        assert await erase.result() == names.END_ERASED
        assert time.time() >= soak_ends - 1, "the soak ran out first, in the gate's own wait"
        await record(erase, "erase_tenant_soak_wait_by_the_gate")
        ran = await activity_names(erase)
    assert ran[:5] == [
        "read_placement", "erase_should_proceed", "erase_should_proceed", "list_open_work",
        "read_placement",
    ]  # fmt: skip
    assert await stack.registry(d.tenant) == "purged"


@pytest.mark.parametrize(
    "iam_url", [None, "http://127.0.0.1:1"], ids=["not_configured", "unreachable"]
)
async def test_a_gate_iam_cannot_answer_refuses_and_keeps_everything(iam_url: str | None) -> None:
    if not await stack_is_up():
        pytest.skip("needs the stack ingestion-dev")
    need_floci()
    stack = await open_stack(iam_url=iam_url)
    try:
        d, _, _ = await seed(stack)
        async with local_server() as env, erase_workers(env.client, stack):
            erase = await start_erase(env.client, erase_input(d, "tenant", d.tenant))
            assert await erase.result() == names.END_REFUSED
            ran = await activity_names(erase)
            if iam_url:
                await record(erase, "erase_tenant_gate_refused")
        assert ran == ["read_placement", "erase_should_proceed"]
        assert await rows(stack, d) == 2 and await stack.objects(f"{d.tenant}/") == 5
        assert await stack.registry(d.tenant) == "purging", "a refused tenant stays refused"
    finally:
        await stack.close()


@pytest.mark.needs_rg
async def test_a_tenant_with_points_is_erased_to_zero_through_the_workflow(
    tenant_stack: Stack,
) -> None:
    """NEEDS R&G's service on :28080 (the owner's): written, not run by the build agent.

    ``tenant_stack`` has a closed port for R&G, so this builds its own engine on the real one. The
    tenant's collection is the test's own; the run assumes R&G answers ``404`` for it, which the
    engine reads as gone and keeps the placement saved by ``save_placement`` (Ingestion Service LLD
    8.3). Not verified against R&G's contract.
    """
    from tests.integration.stack import RG_URL

    stack = await open_stack(RG_URL, IAM_URL)
    try:
        d, vs, _ = await seed(stack)
        v = await stack.version(d, 3)
        await stack.make_indexed(d, v, 3, 3)
        await stack.save_placement(d, "tenant", d.tenant)
        assert (await stack.points(d, v), await stack.rows(d, v)) == (3, 3)
        async with local_server() as env, erase_workers(env.client, stack):
            erase = await start_erase(env.client, erase_input(d, "tenant", d.tenant))
            assert await erase.result() == names.END_ERASED
        assert await stack.points(d, v) == 0 and await rows(stack, d) == 0
        assert len(vs) == 2
    finally:
        await stack.close()
