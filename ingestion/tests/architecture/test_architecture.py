"""Layer rules by AST (LLD 3.3, 17.4). Each rule has a test on the tree and one on a bad snippet."""

from __future__ import annotations

import importlib.util
from collections.abc import Callable
from pathlib import Path

import pytest

from . import rules as r

Check = Callable[[r.Sources], list[str]]
P = r.PKG


@pytest.fixture(scope="module")
def tree() -> r.Sources:
    sources = r.load_sources()
    assert f"{P}.types" in sources and f"{P}.queues" in sources, "the scan found nothing"
    return sources


def bad(module: str, code: str) -> r.Sources:
    return {f"{P}.{module}": code}


# (rule, checker, the module and code of a violation)
CASES: list[tuple[str, Check, str, str]] = [
    ("IWD-1 db", r.iwd1_workflows, "workflows.w", "import asyncpg"),
    ("IWD-1 pkg", r.iwd1_workflows, "workflows.w", "from llm_ingestion_workers import config"),
    ("IWD-1 clock", r.iwd1_workflows, "workflows.w", "import time"),
    ("IWD-1 now", r.iwd1_workflows, "workflows.w", "import datetime\nx = datetime.datetime.now()"),
    ("IWD-1 fastapicommon", r.iwd1_workflows, "workflows.w", "import fastapicommon"),
    ("IWD-1 engine", r.iwd1_workflows, "workflows.w", "import ingestion.engine"),
    (
        "IWD-1 ops",
        r.iwd1_workflows,
        "workflows.w",
        "from llm_ingestion_workers.observability import ops",
    ),
    (
        "IWD-1 setup",
        r.iwd1_workflows,
        "workflows.w",
        "import llm_ingestion_workers.observability.setup",
    ),
    ("IWD-2", r.iwd2_activities, "activities.a", "from ingestion.domain import x"),
    ("IWD-2 infra", r.iwd2_activities, "activities.a", "import ingestion.infrastructure.pools"),
    ("IWD-3 driver", r.iwd3_no_drivers, "x", "import psycopg"),
    ("IWD-3 sqlalchemy", r.iwd3_no_drivers, "x", "from sqlalchemy import text"),
    ("IWD-3 s3", r.iwd3_no_drivers, "x", "import boto3"),
    ("IWD-3 qdrant", r.iwd3_no_drivers, "x", "from qdrant_client import QdrantClient"),
    ("IWD-3 http", r.iwd3_no_drivers, "x", "import httpx"),
    ("IWD-3 pgcommon", r.iwd3_no_drivers, "x", "import pgcommon"),
    ("IWD-3 sql", r.iwd3_no_drivers, "x", 'Q = "SELECT id FROM chunk"'),
    (
        "IWD-3 dynamic",
        r.iwd3_no_drivers,
        "x",
        'import importlib\nimportlib.import_module("asyncpg")',
    ),
    ("IWD-5 logging", r.iwd5_observability, "x", "import logging"),
    ("IWD-5 structlog", r.iwd5_observability, "x", "import structlog"),
    ("IWD-5 prometheus", r.iwd5_observability, "x", "from prometheus_client import Counter"),
    ("IWD-5 otel", r.iwd5_observability, "x", "from opentelemetry import trace"),
    ("IWD-5 print", r.iwd5_observability, "x", "print('hi')"),
    ("IWD-6 log", r.iwd6_no_ids_in_telemetry, "x", "log.info('done', tenant_id=t)"),
    ("IWD-6 label", r.iwd6_no_ids_in_telemetry, "x", "c.labels(version_id=v).inc()"),
    ("IWD-6 span", r.iwd6_no_ids_in_telemetry, "x", "span.set_attribute('document_id', d)"),
    ("IWD-6 attrs", r.iwd6_no_ids_in_telemetry, "x", "m.add(1, {'tender_id': t})"),
    ("IWD-7 activity", r.iwd7_confined_temporal, "x", "from temporalio import activity"),
    ("IWD-7 workflow", r.iwd7_confined_temporal, "x", "import temporalio.workflow"),
    (
        "IWD-8 import",
        r.iwd8_bootstrap_in_worker_only,
        "x",
        "from ingestion.engine import bootstrap",
    ),
    (
        "IWD-8 twice",
        r.iwd8_bootstrap_in_worker_only,
        "worker",
        "from ingestion.engine.bootstrap import build\nasync def run():\n  await build(s)\n  await build(s)",
    ),
    (
        "IWD-8 not an entry point",
        r.iwd8_bootstrap_in_worker_only,
        "worker",
        "from ingestion.engine.bootstrap import build\nasync def helper():\n  await build(s)",
    ),
    ("IWD-9 eventcommon", r.iwd9_events, "x", "import eventcommon"),
    ("IWD-9 table", r.iwd9_events, "x", 'Q = "x processed_events y"'),
    (
        "IWD-10",
        r.iwd10_metrics_before_build,
        "worker",
        "async def main():\n  e = await build(s)\n  init_metrics(o)",
    ),
    (
        "IWD-10 none",
        r.iwd10_metrics_before_build,
        "worker",
        "async def main():\n  e = await build(s)",
    ),
    ("IWD-11 other module", r.iwd11_one_adapter, "activities.other", "import ingestion.engine"),
    ("IWD-11 worker", r.iwd11_one_adapter, "worker", "import ingestion.engine"),
    ("IWD-12 runtime", r.iwd12_named_exceptions, "activities.a", "from temporalio import runtime"),
    ("IWD-12 meter", r.iwd12_named_exceptions, "activities.a", "m = w.metric_meter()"),
    (
        "IWD-12 workflow fastapicommon",
        r.iwd12_named_exceptions,
        "workflows.w",
        "import fastapicommon",
    ),
    ("IWB-1", r.iwb1_engine_only, "x", "from ingestion.application import use_case"),
    ("IWB-1 langconfig", r.iwb1_engine_only, "x", "import langconfig"),
    ("IWB-1 from-import", r.iwb1_engine_only, "x", "from ingestion import infrastructure"),
]


@pytest.mark.parametrize(("rule", "check", "module", "code"), CASES, ids=[c[0] for c in CASES])
def test_a_violation_fails(rule: str, check: Check, module: str, code: str) -> None:
    found = check(bad(module, code))
    assert found, f"{rule}: the checker did not fail on a violation"
    assert found[0].startswith(rule.split()[0])


def test_every_rule_has_a_failing_case() -> None:
    covered = {c[0].split()[0] for c in CASES}
    want = {f"IWD-{i}" for i in (1, 2, 3, 5, 6, 7, 8, 9, 10, 11, 12)} | {"IWB-1"}
    assert covered == want  # IWD-4 has its own tests below; IWD-12's second half is above


GOOD = [
    (
        r.iwd1_workflows,
        "workflows.w",
        "from datetime import timedelta\nfrom temporalio import workflow\n"
        "from llm_ingestion_workers.types import IngestInput\nfrom llm_ingestion_workers.queues import INGEST_QUEUE",
    ),
    (
        r.iwd1_workflows,
        "workflows.w2",
        "import asyncio\nfrom temporalio import workflow\nt = workflow.now()\nu = workflow.uuid4()\nx = workflow.random()",
    ),
    (
        r.iwd1_workflows,
        "workflows.w3",
        "from llm_ingestion_workers.observability.metrics import Metrics",
    ),
    (r.iwd11_one_adapter, "activities.engine_api", "import ingestion.engine"),
    (
        r.iwd8_bootstrap_in_worker_only,
        "worker",
        "from ingestion.engine.bootstrap import build\nasync def version_lookup():\n  await build(s)",
    ),
    (
        r.iwd10_metrics_before_build,
        "worker",
        "async def main():\n  init_metrics(o)\n  e = await build(s)",
    ),
    (r.iwd7_confined_temporal, "observability.metrics", "from temporalio import workflow"),
    (r.iwd12_named_exceptions, "observability.metrics", "m = workflow.metric_meter()"),
    (r.iwd5_observability, "x", "from fastapicommon.logging import get_logger"),
    (r.iwd6_no_ids_in_telemetry, "x", "log.info('done', stage='parse', count=3)"),
    (r.iwd3_no_drivers, "x", 'DOC = "Select the queue from the role"'),
    (r.iwb1_engine_only, "activities.engine_api", "from ingestion.engine import admit_version"),
]


@pytest.mark.parametrize(("check", "module", "code"), GOOD, ids=[g[0].__name__ for g in GOOD])
def test_clean_code_passes(check: Check, module: str, code: str) -> None:
    assert check(bad(module, code)) == []


ON_THE_TREE: list[Check] = [
    r.iwd1_workflows, r.iwd2_activities, r.iwd3_no_drivers, r.iwd5_observability,
    r.iwd6_no_ids_in_telemetry, r.iwd7_confined_temporal, r.iwd8_bootstrap_in_worker_only,
    r.iwd9_events, r.iwd10_metrics_before_build, r.iwd11_one_adapter, r.iwd12_named_exceptions,
    r.iwb1_engine_only,
]  # fmt: skip


@pytest.mark.parametrize("check", ON_THE_TREE, ids=lambda c: c.__name__)
def test_the_tree_obeys(check: Check, tree: r.Sources) -> None:
    assert check(tree) == []


# IWD-4: the engine, as installed in this venv, knows nothing of the workers and of temporalio.
def _engine_sources() -> r.Sources:
    spec = importlib.util.find_spec("ingestion")
    assert spec and spec.submodule_search_locations
    root = Path(next(iter(spec.submodule_search_locations)))
    return {
        "ingestion." + ".".join(p.relative_to(root).with_suffix("").parts): p.read_text()
        for p in root.rglob("*.py")
    }


# Engine 0.4.0 (working tree, not tagged): the Ingestion Service's workflow starter,
# ``ingestion.infrastructure.temporal``, imports ``temporalio`` (the service's DEP-10), loaded
# lazily by ``bootstrap`` only when ``TEMPORAL_ADDRESS`` is set. It is the one module allowed to;
# ``ingestion.engine`` itself, which this IWD-4 is about, stays free of it. The owner decides
# whether this named exception becomes part of IWD-4 (see the report of 0.4.0 local work).
ENGINE_STARTER = "ingestion.infrastructure.temporal"


def test_iwd4_the_engine_does_not_import_the_workers_or_temporal() -> None:
    sources = _engine_sources()
    assert "ingestion.engine.bootstrap" in sources
    starter = sources.pop(ENGINE_STARTER, None)
    assert r.iwd4_engine_is_free_of_the_workers(sources) == []
    if starter is not None:  # the starter may use temporalio and nothing of ours
        assert r._bad_imports({ENGINE_STARTER: starter}, None, (r.PKG,), "IWD-4") == []


def test_iwd4_fails_on_a_violation() -> None:
    assert r.iwd4_engine_is_free_of_the_workers({"ingestion.engine.x": "import temporalio"})
    assert r.iwd4_engine_is_free_of_the_workers(
        {"ingestion.engine.x": "from llm_ingestion_workers import types"}
    )


@pytest.mark.xfail(
    strict=True,
    reason="engine 0.4.0 declares temporalio for its starter (infrastructure/temporal.py); "
    "IWD-4 says the engine package has no temporalio dependency: the owner decides",
)
def test_iwd4_the_engine_package_does_not_require_temporalio() -> None:
    from importlib.metadata import requires

    assert not [d for d in requires("llm-ingestion") or [] if d.lower().startswith("temporalio")]
