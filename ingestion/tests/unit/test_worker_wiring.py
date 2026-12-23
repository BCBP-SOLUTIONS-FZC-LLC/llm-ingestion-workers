"""The worker's wiring: the version lookup of ``restart``, the registrations loader, the entry
point's exit codes and what ``activities.build`` hands each role.

Scripted engine: fault injection of the wrapper, not a stand-in for the engine. The engine's
functions and its bootstrap are replaced by recorders; the real ones run in ``tests/integration``.
"""

from __future__ import annotations

import importlib
import os
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from llm_ingestion_workers import worker
from llm_ingestion_workers.activities import build, engine_api
from llm_ingestion_workers.activities.engine_api import ENGINE_VERSION, Gone, VersionState
from llm_ingestion_workers.config import Settings

T, V = str(uuid4()), str(uuid4())


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    names = {f.upper() for f in Settings.model_fields} | {"APP_ENV", "ENVIRONMENT"}
    for key in list(os.environ):
        if key.upper() in names:
            monkeypatch.delenv(key)


def settings(monkeypatch: pytest.MonkeyPatch, role: str) -> Settings:
    for k, v in {"APP_ENV": "local", "WORKER_ROLE": role, "TEMPORAL_ADDRESS": "t:1"}.items():
        monkeypatch.setenv(k, v)
    return Settings(_env_file=None)  # type: ignore[call-arg]


async def test_the_lookup_answers_state_and_tombstone_as_plain_codes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def version_state(_ctx: object, tenant: Any, version: Any) -> VersionState:
        assert (str(tenant), str(version)) == (T, V)
        return VersionState(version, "received", None, None, 1, False)

    monkeypatch.setattr(engine_api, "_engine", SimpleNamespace(version_state=version_state))
    lookup = worker.lookup_from(SimpleNamespace(context=object()))  # type: ignore[arg-type]
    assert await lookup(T, V) == ("received", "")


async def test_the_lookup_answers_none_for_a_version_the_tenant_does_not_have(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def version_state(*_a: Any) -> VersionState:
        raise Gone("version")

    monkeypatch.setattr(engine_api, "_engine", SimpleNamespace(version_state=version_state))
    lookup = worker.lookup_from(SimpleNamespace(context=object()))  # type: ignore[arg-type]
    assert await lookup(T, V) is None


@pytest.mark.parametrize("fails", [False, True])
async def test_the_version_lookup_sets_up_metrics_first_and_closes_the_engine_on_every_exit(
    monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    order: list[str] = []

    class Engine:
        context = object()

        async def aclose(self) -> None:
            order.append("closed")

    async def build_engine(_settings: object) -> Engine:
        order.append("built")
        return Engine()

    monkeypatch.setattr(worker, "Settings", lambda: "settings")
    monkeypatch.setattr(worker, "setup_observability", lambda s: order.append(f"observe:{s}"))
    monkeypatch.setattr(worker, "build", build_engine)
    monkeypatch.setattr(worker, "default_engine_settings", lambda: "engine-settings")
    try:
        async with worker.version_lookup() as lookup:
            assert callable(lookup)
            if fails:
                raise RuntimeError("boom")
    except RuntimeError:
        assert fails
    assert order == ["observe:settings", "built", "closed"]


def test_the_engine_settings_start_no_workflow_starter(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker, "EngineSettings", lambda **named: named)
    assert worker.default_engine_settings() == {"temporal_address": None}  # type: ignore[comparison-overlap]


def test_a_missing_registrations_module_stops_the_process_with_a_plain_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def gone(name: str) -> Any:
        raise ModuleNotFoundError(name)

    monkeypatch.setattr(importlib, "import_module", gone)
    with pytest.raises(SystemExit) as e:
        worker.load_registrations(None)  # type: ignore[arg-type]
    assert worker.REGISTRATIONS_MODULE in str(e.value)


def test_main_exits_2_naming_the_setting_and_never_its_value(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("WORKER_ROLE", "galaxy")
    with pytest.raises(SystemExit) as e:
        worker.main()
    assert e.value.code == 2
    err = capsys.readouterr().err
    assert "invalid setting WORKER_ROLE" in err and "galaxy" not in err


def test_main_runs_the_worker_with_the_roles_registrations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    s = settings(monkeypatch, "erase")
    seen: dict[str, Any] = {}

    async def run(got: Settings, regs: Any, **named: Any) -> None:
        seen.update(settings=got.worker_role, regs=regs, **named)

    monkeypatch.setattr(worker, "Settings", lambda: s)
    monkeypatch.setattr(worker, "run", run)
    worker.main(ops_port=1, metrics_address="127.0.0.1:2")
    assert seen["settings"] == "erase" and seen["engine_version"] == ENGINE_VERSION
    assert (seen["ops_port"], seen["metrics_address"]) == (1, "127.0.0.1:2")
    assert seen["regs"].workflows


@pytest.mark.parametrize("role", ["ingest", "erase"])
def test_each_role_gets_its_own_workflows_and_only_its_own_activities(
    monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    regs = build.registrations(settings(monkeypatch, role))
    assert regs.engine_version == ENGINE_VERSION and regs.workflows
    work, control = regs.activities(SimpleNamespace(context=object()), object())  # type: ignore[arg-type]
    names = build.queues_for_role(role)  # type: ignore[arg-type]
    held = {a.__name__ for a in (*work, *control)}
    assert held <= set(names.work_activities) | set(names.control_activities)
    assert work and control


def test_the_two_roles_register_different_work_activities(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def work(role: str) -> set[str]:
        regs = build.registrations(settings(monkeypatch, role))
        return {a.__name__ for a in regs.activities(SimpleNamespace(context=object()), object())[0]}  # type: ignore[arg-type]

    ingest, erase = work("ingest"), work("erase")
    assert "parse" in ingest and "parse" not in erase
    assert "delete_points" in erase and "delete_points" not in ingest
