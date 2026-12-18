"""Integration fixtures: the real stack ``ingestion-dev`` and the ``needs_rg`` guard.

``needs_rg`` tests talk to R&G's real service, which is the owner's. They are skipped unless
``RUN_NEEDS_RG=1`` is set, because ``make test-ci`` runs every marker.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio
from fastapicommon.metrics import metrics_registry
from ingestion.infrastructure.observability.metrics import METRIC_NAMES
from ingestion.infrastructure.observability.prefix import metric_prefix

from tests.integration.stack import Stack, open_stack, stack_is_up


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line(
        "markers", "needs_rg: needs R&G's real service (the owner's); set RUN_NEEDS_RG=1 to run"
    )


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    if os.environ.get("RUN_NEEDS_RG") == "1":
        return
    skip = pytest.mark.skip(reason="needs R&G's service: set RUN_NEEDS_RG=1 (the owner runs these)")
    for item in items:
        if "needs_rg" in item.keywords:
            item.add_marker(skip)


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def stack() -> AsyncIterator[Stack]:
    """A throwaway migrated database, the real engine built by ``bootstrap.build`` on it, Qdrant."""
    if not await stack_is_up():
        pytest.skip(
            "the stack ingestion-dev is not running (make stack-up in the Ingestion Service)"
        )
    s = await open_stack()
    try:
        yield s
    finally:
        await s.close()


@pytest.fixture(scope="module", autouse=True)
def release_engine_collectors() -> Iterator[None]:
    """Let each module build and close its own engine in one process.

    The engine's observer registers its collectors on the platform registry when it is built and
    never releases them (once per process in production). At the end of the module this removes
    the engine's own collectors, matched by the engine's metric names, that were not there when
    the module began. A different registry than at the start is a fresh one the module created,
    so all of the engine's collectors in it are the module's.
    """
    start = metrics_registry()
    before = set(start._names_to_collectors)  # noqa: SLF001 - there is no public listing
    yield
    registry = metrics_registry()
    if registry is not start:
        before = set()
    try:
        prefix = metric_prefix()
    except Exception:  # no identity was ever set: nothing could have registered
        return
    mine = tuple(prefix + n for kind in ("counter", "gauge") for n in METRIC_NAMES[kind])
    mine = tuple(m.removesuffix("_total") for m in mine)
    for name, collector in list(registry._names_to_collectors.items()):  # noqa: SLF001
        if name not in before and name.startswith(mine):
            with contextlib.suppress(KeyError):
                registry.unregister(collector)
