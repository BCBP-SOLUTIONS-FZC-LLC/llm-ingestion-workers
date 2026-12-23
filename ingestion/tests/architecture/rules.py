"""Checkers for the layer rules IWD-1 to IWD-12 and IWB-1 (LLD 3.3, 17.4), by AST.

A checker takes ``{dotted module name: source}`` and returns violations, so the tests run it on the
real tree and on a bad snippet that must fail. Imports are read from the syntax tree, so one inside
a function or under ``TYPE_CHECKING`` counts, and a string passed to ``import_module`` counts too.
"""

from __future__ import annotations

import ast
import re
import sys
from collections.abc import Iterator
from pathlib import Path

PKG = "llm_ingestion_workers"
SRC = Path(__file__).resolve().parents[2] / "src" / PKG
STDLIB = set(sys.stdlib_module_names)
Sources = dict[str, str]

# IWD-1: what a workflow may import besides the standard library and temporalio. The plain types
# are the rule; queues, tuning and errors are the constants every workflow needs (LLD 5.3, 6, 15).
# ``observability.metrics`` imports ``temporalio.common`` only and ``observability/__init__`` is
# empty, so it is sandbox-safe; the rest of ``observability`` (ops, setup) is not.
WORKFLOW_OK = tuple(
    f"{PKG}.{m}"
    for m in ("types", "queues", "tuning", "errors", "workflows", "observability.metrics")
)
# Standard library modules that read the clock, the machine or the network.
NONDETERMINISTIC = {
    "time", "random", "secrets", "uuid", "os", "socket", "ssl", "subprocess", "threading",
    "multiprocessing", "sqlite3", "shutil", "tempfile", "urllib", "http", "ftplib", "smtplib",
    "selectors", "signal", "logging",
}  # fmt: skip
CLOCK_CALLS = {"now", "utcnow", "today"}
DB_DRIVERS = ("asyncpg", "psycopg", "psycopg2", "sqlalchemy")
STORES = ("boto3", "botocore", "aioboto3", "qdrant_client")
HTTP_CLIENTS = (
    "httpx",
    "httpcore",
    "requests",
    "aiohttp",
    "urllib3",
    "http.client",
    "urllib.request",
)
OBSERVABILITY_LIBS = ("logging", "structlog", "prometheus_client", "opentelemetry")
ENGINE = "ingestion.engine"
ENGINE_ADAPTER = f"{PKG}.activities.engine_api"
WORKER = f"{PKG}.worker"
# IWD-12 names the module of workflow-side metrics (LLD 3.2); it is the one place outside
# workflows/ that may import temporalio.workflow.
WORKFLOW_METRICS = f"{PKG}.observability.metrics"
INIT_METRICS = {"init_metrics", "init_metrics_from_settings", "setup_observability"}
PROCESS_ENTRY_POINTS = {"run", "version_lookup"}  # IWD-8: the worker and the operator's restart
# ponytail: upper-case keywords only, so prose such as "select the queue from" is not flagged; SQL
# written in lower case is caught by the driver-import rule, not here.
SQL = re.compile(
    r"^\s*(SELECT\s.+\sFROM|INSERT\s+INTO|UPDATE\s+\S+\s+SET|DELETE\s+FROM|CREATE\s+TABLE|"
    r"ALTER\s+TABLE|DROP\s+TABLE|WITH\s+\w+\s+AS)\b",
    re.DOTALL,
)
EVENT_TABLES = re.compile(r"processed_events|outbox_events|outbox_dead_letters")
# IWD-6: names that carry an id or content. They are never a log field, metric label or span key.
ID_NAMES = re.compile(
    r"^(tenant|tender|document|doc|version|document_version|object_version|ledger|request|"
    r"migration|collection|chunk|text|content)(_id)?$"
)
TELEMETRY_CALLS = {
    "debug", "info", "warning", "warn", "error", "exception", "critical", "bind", "labels",
    "set_attribute", "set_attributes", "with_additional_attributes", "add_event",
    "add", "record", "observe", "inc",
}  # fmt: skip


def load_sources(root: Path = SRC) -> Sources:
    """Every module of the package, keyed by dotted name."""
    out: Sources = {}
    for path in sorted(root.rglob("*.py")):
        parts = path.relative_to(root.parent).with_suffix("").parts
        if parts[-1] == "__init__":
            parts = parts[:-1]
        out[".".join(parts)] = path.read_text()
    return out


def _package_of(module: str, source_is_package: bool) -> str:
    return module if source_is_package else module.rpartition(".")[0]


def imports(module: str, source: str) -> Iterator[tuple[str, int]]:
    """Absolute dotted names a module imports, with the line. ``from a import b`` yields a and a.b."""
    tree = ast.parse(source)
    pkg = _package_of(module, "__init__" in module)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for a in node.names:
                yield a.name, node.lineno
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level:
                up = pkg.rsplit(".", node.level - 1)[0] if node.level > 1 else pkg
                base = f"{up}.{base}" if base else up
            yield base, node.lineno
            for a in node.names:
                yield f"{base}.{a.name}", node.lineno
        elif isinstance(node, ast.Call):
            name = _call_name(node)
            if name in {"import_module", "__import__"} and node.args:
                arg = node.args[0]
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                    yield arg.value, node.lineno


def _call_name(node: ast.Call) -> str:
    f = node.func
    return f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else ""


def _is_workflow_call(node: ast.Call) -> bool:
    f = node.func
    return (
        isinstance(f, ast.Attribute) and isinstance(f.value, ast.Name) and f.value.id == "workflow"
    )


def under(name: str, *prefixes: str) -> bool:
    """True when ``name`` is one of the prefixes or inside one."""
    return any(name == p or name.startswith(p + ".") for p in prefixes)


def _in(module: str, package: str) -> bool:
    return module == package or module.startswith(package + ".")


def _bad_imports(sources: Sources, where: str | None, bad: tuple[str, ...], rule: str) -> list[str]:
    return [
        f"{rule}: {m}:{line} imports {name}"
        for m, src in sources.items()
        if where is None or _in(m, f"{PKG}.{where}")
        for name, line in imports(m, src)
        if under(name, *bad)
    ]


def iwd1_workflows(sources: Sources) -> list[str]:
    """Workflows import the standard library, temporalio and the plain types; no clock, no I/O."""
    out = []
    for m, src in sources.items():
        if not _in(m, f"{PKG}.workflows"):
            continue
        for name, line in imports(m, src):
            top = name.split(".")[0]
            if under(name, "temporalio", *WORKFLOW_OK):
                continue
            if top in STDLIB and top not in NONDETERMINISTIC:
                continue
            out.append(f"IWD-1: {m}:{line} imports {name}")
        for node in ast.walk(ast.parse(src)):
            if (
                isinstance(node, ast.Call)
                and _call_name(node) in CLOCK_CALLS
                and not _is_workflow_call(node)  # workflow.now() is Temporal's deterministic clock
            ):
                out.append(f"IWD-1: {m}:{node.lineno} reads the clock ({_call_name(node)})")
    return out


def iwd2_activities(sources: Sources) -> list[str]:
    """Activities never import the engine's internals; the engine's public API only."""
    internals = tuple(
        f"ingestion.{x}" for x in ("domain", "application", "infrastructure", "presentation")
    )
    return _bad_imports(sources, "activities", internals, "IWD-2")


def iwd3_no_drivers(sources: Sources) -> list[str]:
    """No database driver, object store, vector or HTTP client, no pgcommon and no SQL anywhere."""
    out = _bad_imports(sources, None, (*DB_DRIVERS, *STORES, *HTTP_CLIENTS, "pgcommon"), "IWD-3")
    for m, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and SQL.match(node.value)
            ):
                out.append(f"IWD-3: {m}:{node.lineno} holds SQL")
    return out


def iwd4_engine_is_free_of_the_workers(engine_sources: Sources) -> list[str]:
    """The engine never imports this repository and has no temporalio dependency."""
    return _bad_imports(engine_sources, None, (PKG, "temporalio"), "IWD-4")


def iwd5_observability(sources: Sources) -> list[str]:
    """Logs, metrics and traces through fastapicommon only; no print."""
    out = _bad_imports(sources, None, OBSERVABILITY_LIBS, "IWD-5")
    for m, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "print"
            ):
                out.append(f"IWD-5: {m}:{node.lineno} calls print")
    return out


def iwd6_no_ids_in_telemetry(sources: Sources) -> list[str]:
    """No log field, metric label or span attribute named like a tenant, tender, document or version id."""
    out = []
    for m, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if not (isinstance(node, ast.Call) and _call_name(node) in TELEMETRY_CALLS):
                continue
            keys = [k.arg for k in node.keywords if k.arg]
            for sub in [*node.args, *(k.value for k in node.keywords)]:
                if isinstance(sub, ast.Dict):
                    keys += [
                        k.value
                        for k in sub.keys
                        if isinstance(k, ast.Constant) and isinstance(k.value, str)
                    ]
            if _call_name(node) in {"set_attribute", "add_event"} and node.args:
                a = node.args[0]
                if isinstance(a, ast.Constant) and isinstance(a.value, str):
                    keys.append(a.value)
            out += [
                f"IWD-6: {m}:{node.lineno} puts {k} in telemetry" for k in keys if ID_NAMES.match(k)
            ]
    return out


def iwd7_confined_temporal(sources: Sources) -> list[str]:
    """temporalio.activity only in activities/; temporalio.workflow only in workflows/ (and the metrics module)."""
    out = []
    for m, src in sources.items():
        for name, line in imports(m, src):
            if under(name, "temporalio.activity") and not _in(m, f"{PKG}.activities"):
                out.append(f"IWD-7: {m}:{line} imports {name}")
            if under(name, "temporalio.workflow") and not (
                _in(m, f"{PKG}.workflows") or m == WORKFLOW_METRICS
            ):
                out.append(f"IWD-7: {m}:{line} imports {name}")
    return out


def _calls(src: str, name: str) -> list[ast.Call]:
    return [
        n for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call) and _call_name(n) == name
    ]


def iwd8_bootstrap_in_worker_only(sources: Sources) -> list[str]:
    """``ingestion.engine.bootstrap`` is imported in worker.py only; ``build`` is called once per process.

    A process has one entry point in worker.py: ``run`` (the worker) and ``version_lookup`` (the
    operator's ``restart``, its own process). Each calls ``build`` once and nothing else calls it.
    """
    out = []
    for m, src in sources.items():
        names = [(n, line) for n, line in imports(m, src) if under(n, f"{ENGINE}.bootstrap")]
        if names and m != WORKER:
            out += [f"IWD-8: {m}:{line} imports {n}" for n, line in names]
    if WORKER in sources:
        for fn in ast.walk(ast.parse(sources[WORKER])):
            if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            n = len(_calls(ast.unparse(fn), "build"))
            if n > 1 or (n == 1 and fn.name not in PROCESS_ENTRY_POINTS):
                out.append(f"IWD-8: worker.py {fn.name} calls build ({n}): one entry point, once")
    return out


def iwd9_events(sources: Sources) -> list[str]:
    """No eventcommon and no outbox or dedup table named anywhere."""
    out = _bad_imports(sources, None, ("eventcommon",), "IWD-9")
    for m, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if (
                isinstance(node, ast.Constant)
                and isinstance(node.value, str)
                and EVENT_TABLES.search(node.value)
            ):
                out.append(f"IWD-9: {m}:{node.lineno} names an outbox or dedup table")
    return out


def iwd10_metrics_before_build(sources: Sources) -> list[str]:
    """In worker.py every function that calls ``build`` initialises metrics first (IWD-10, IWB-1)."""
    if WORKER not in sources:
        return []
    out = []
    for fn in ast.walk(ast.parse(sources[WORKER])):
        if not isinstance(fn, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        calls = [n for n in ast.walk(fn) if isinstance(n, ast.Call)]
        builds = [c.lineno for c in calls if _call_name(c) == "build"]
        inits = [c.lineno for c in calls if _call_name(c) in INIT_METRICS]
        if builds and not (inits and min(inits) < min(builds)):
            out.append(
                f"IWD-10: worker.py {fn.name} builds the engine before it initialises metrics"
            )
    return out


def iwd11_one_adapter(sources: Sources) -> list[str]:
    """Only activities/engine_api.py imports ``ingestion.engine``; worker.py also, for bootstrap (IWD-8)."""
    out = []
    for m, src in sources.items():
        for name, line in imports(m, src):
            if not under(name, "ingestion"):
                continue
            if m == ENGINE_ADAPTER or (m == WORKER and under(name, f"{ENGINE}.bootstrap")):
                continue
            out.append(f"IWD-11: {m}:{line} imports {name}")
    return out


def iwd12_named_exceptions(sources: Sources) -> list[str]:
    """Runtime telemetry and workflow metrics are the only departures; nothing else touches them."""
    out = []
    for m, src in sources.items():
        for name, line in imports(m, src):
            if under(name, "temporalio.runtime") and not (
                _in(m, f"{PKG}.observability") or m == WORKER
            ):
                out.append(
                    f"IWD-12: {m}:{line} imports {name} outside observability/ and worker.py"
                )
            if under(name, "fastapicommon") and _in(m, f"{PKG}.workflows"):
                out.append(f"IWD-12: {m}:{line} imports {name} inside a workflow")
        uses = [
            n
            for n in ast.walk(ast.parse(src))
            if isinstance(n, ast.Attribute) and n.attr == "metric_meter"
        ]
        if uses and not (_in(m, f"{PKG}.workflows") or m == WORKFLOW_METRICS):
            out.append(f"IWD-12: {m}:{uses[0].lineno} uses metric_meter outside workflows/")
    return out


def iwb1_engine_only(sources: Sources) -> list[str]:
    """Nothing but ``ingestion.engine`` (and its bootstrap) is imported from the Ingestion Service."""
    allowed = (ENGINE,)
    out = []
    for m, src in sources.items():
        for name, line in imports(m, src):
            if under(name, "ingestion", "langconfig", "corpusscope") and not under(name, *allowed):
                out.append(f"IWB-1: {m}:{line} imports {name}")
    return out
