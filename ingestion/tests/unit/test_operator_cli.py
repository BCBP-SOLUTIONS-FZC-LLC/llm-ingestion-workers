"""The operator command line end to end, with the Temporal-facing calls replaced.

Scripted engine and client: fault injection of our own wrapper (argument passing, the audit
record, exit codes, what is printed and what never is), not a stand-in for Temporal or the engine.
The commands against a real namespace are ``tests/integration/test_operator_real.py``.
"""

from __future__ import annotations

import dataclasses
import json
import runpy
import sys
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError

from llm_ingestion_workers import worker
from llm_ingestion_workers.operator import cli, commands
from llm_ingestion_workers.operator.audit import AuditLog
from llm_ingestion_workers.workflows import patches

V = str(uuid.uuid4())
T = str(uuid.uuid4())


def audit_lines(path: Path) -> list[dict[str, Any]]:
    return [json.loads(x) for x in path.read_text().splitlines()]


class Handle:
    def __init__(self, client: FakeClient) -> None:
        self.client = client

    async def cancel(self) -> None:
        if self.client.fail:
            raise ConnectionError("down")
        self.client.cancelled.append("x")


class FakeClient:
    def __init__(self, ids: list[str] | None = None, *, fail: bool = False) -> None:
        self.ids, self.fail = ids or [], fail
        self.cancelled: list[str] = []
        self.started: list[dict[str, Any]] = []
        self.queries: list[str] = []
        self.start_error: Exception | None = None

    async def list_workflows(self, query: str) -> AsyncIterator[Any]:
        self.queries.append(query)
        if self.fail:
            raise ConnectionError("down")
        for i in self.ids:
            yield type("W", (), {"id": i})()

    def get_workflow_handle(self, _wid: str) -> Handle:
        return Handle(self)

    async def start_workflow(self, *args: Any, **named: Any) -> None:
        if self.start_error:
            raise self.start_error
        self.started.append({"args": args, **named})

    async def count_workflows(self, query: str) -> Any:
        self.queries.append(query)
        return type("C", (), {"count": 2})()


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> FakeClient:
    c = FakeClient([f"ingest:{V}:0", f"ingest:{T}:0"])

    async def connect() -> FakeClient:
        return c

    monkeypatch.setattr(cli, "connect", connect)
    return c


async def test_held_prints_each_workflow_id_and_audits_the_reason(
    client: FakeClient, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "held", "--reason", "rg_unavailable"]) == 0
    assert capsys.readouterr().out.split() == client.ids
    assert 'ExecutionStatus = "Running"' in client.queries[0]
    assert [r["result"] for r in audit_lines(f)] == ["requested", "ok"]


async def test_held_records_an_error_when_the_server_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    c = FakeClient(fail=True)

    async def connect() -> FakeClient:
        return c

    monkeypatch.setattr(cli, "connect", connect)
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "held", "--reason", "rg_unavailable"]) == 1
    assert capsys.readouterr().err == "held failed: ConnectionError\n"
    assert audit_lines(f)[-1]["result"] == "error"


async def test_cancel_of_an_ingest_asks_the_server_and_says_so(
    client: FakeClient, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "cancel", f"ingest:{V}:0"]) == 0
    assert capsys.readouterr().out == "cancel requested\n" and client.cancelled
    assert [r["result"] for r in audit_lines(f)] == ["requested", "ok"]


async def test_cancel_of_an_erase_needs_its_id_repeated(
    client: FakeClient, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    f = tmp_path / "a"
    wid = f"erase:tender:{V}"
    assert await cli.run(["--audit-file", str(f), "cancel", wid]) == 1
    assert "--confirm-erase" in capsys.readouterr().err and not client.cancelled
    assert await cli.run(["--audit-file", str(f), "cancel", wid, "--confirm-erase", wid]) == 0
    assert client.cancelled


async def test_cancel_records_an_error_when_the_server_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    c = FakeClient(fail=True)
    f = tmp_path / "a"
    with pytest.raises(ConnectionError):
        await commands.cancel(c, AuditLog(str(f)), f"ingest:{V}:0")  # type: ignore[arg-type]
    assert audit_lines(f)[-1]["result"] == "error"


def stub_lookup(
    monkeypatch: pytest.MonkeyPatch, answer: tuple[str, str] | None
) -> list[tuple[str, str]]:
    asked: list[tuple[str, str]] = []

    @asynccontextmanager
    async def lookup() -> AsyncIterator[Callable[..., Any]]:
        async def one(tenant: str, version: str) -> tuple[str, str] | None:
            asked.append((tenant, version))
            return answer

        yield one

    monkeypatch.setattr(worker, "version_lookup", lookup)
    return asked


async def test_restart_starts_the_ingest_with_the_starters_id_queue_and_reuse_policy(
    client: FakeClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    asked = stub_lookup(monkeypatch, ("received", ""))
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "restart", "--tenant", T, V]) == 0
    assert capsys.readouterr().out == "started\n" and asked == [(T, V)]
    (call,) = client.started
    assert call["id"] == f"ingest:{V}:0"
    assert [r["result"] for r in audit_lines(f)] == ["requested", "ok"]


async def test_restart_of_a_run_that_is_open_changes_nothing(
    client: FakeClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    stub_lookup(monkeypatch, ("received", ""))
    client.start_error = WorkflowAlreadyStartedError("w", "ingest")
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "restart", "--tenant", T, V]) == 0
    assert "already started" in capsys.readouterr().out
    assert audit_lines(f)[-1]["result"] == "already_started"


async def test_restart_records_an_error_when_the_start_fails(
    client: FakeClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    stub_lookup(monkeypatch, ("received", ""))
    client.start_error = ConnectionError("down")
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "restart", "--tenant", T, V]) == 1
    assert capsys.readouterr().err == "restart failed: ConnectionError\n"
    assert audit_lines(f)[-1]["result"] == "error"


async def test_restart_of_a_version_that_is_not_received_exits_1_naming_the_state(
    client: FakeClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    stub_lookup(monkeypatch, ("indexed", ""))
    assert await cli.run(["--audit-file", str(tmp_path / "a"), "restart", "--tenant", T, V]) == 1
    assert "indexed, not received" in capsys.readouterr().err and not client.started


async def test_patch_audit_with_a_patch_that_has_a_time_asks_the_server(
    client: FakeClient, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:  # fmt: skip
    timed = {
        k: dataclasses.replace(p, introduced="2026-01-01T00:00:00Z")
        for k, p in patches.REGISTRY.items()
    }
    monkeypatch.setattr(patches, "REGISTRY", timed)
    f = tmp_path / "a"
    assert await cli.run(["--audit-file", str(f), "patch-audit"]) == 0
    assert capsys.readouterr().out.count("2 open before it") == len(timed)
    assert len(client.queries) == len(timed) and "StartTime < " in client.queries[0]
    assert audit_lines(f)[-1]["result"] == "ok"


class Report:
    def __init__(self, failed: dict[str, list[str]]) -> None:
        self.sampled = {"IngestVersion": 3, "EraseTender": 1}
        self.failed = failed
        self.ok = not failed


@pytest.mark.parametrize("show_ids", [False, True])
async def test_replay_live_prints_counts_and_ids_only_when_asked(
    client: FakeClient,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    show_ids: bool,
) -> None:
    for k, v in {"APP_ENV": "local", "WORKER_ROLE": "ingest", "TEMPORAL_ADDRESS": "x:1"}.items():
        monkeypatch.setenv(k, v)
    seen: dict[str, Any] = {}

    async def replay(_c: Any, _a: Any, mine: Any, _dc: Any, *, hours: int, limit: int) -> Report:
        seen.update(mine=sorted(mine), hours=hours, limit=limit)
        return Report({"IngestVersion": [f"ingest:{V}:0"]})

    monkeypatch.setattr(commands, "replay_live", replay)
    argv = ["--audit-file", str(tmp_path / "a"), "replay-live", "--hours", "5", "--limit", "7"]
    code = await cli.run(argv + (["--show-ids"] if show_ids else []))
    out = capsys.readouterr()
    assert code == 1 and seen["hours"] == 5 and seen["limit"] == 7 and seen["mine"]
    assert "IngestVersion: 3 sampled, 1 failed" in out.out
    assert (V in out.err) is show_ids


async def test_connect_uses_the_pods_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    for k, v in {"APP_ENV": "local", "WORKER_ROLE": "erase", "TEMPORAL_ADDRESS": "t:7"}.items():
        monkeypatch.setenv(k, v)
    got: dict[str, Any] = {}

    async def fake(address: str, **kw: Any) -> str:
        got.update(address=address, **kw)
        return "client"

    monkeypatch.setattr(Client, "connect", fake)
    assert await cli.connect() == "client"  # type: ignore[comparison-overlap]
    assert got["address"] == "t:7" and got["namespace"] == "default" and "runtime" not in got


def test_main_exits_with_the_codes_exit_status(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run(_argv: Any) -> int:
        return 1

    monkeypatch.setattr(cli, "run", run)
    with pytest.raises(SystemExit) as e:
        cli.main(["--audit-file", str(tmp_path / "a"), "patch-audit"])
    assert e.value.code == 1


def test_the_module_entry_point_runs_main_on_the_process_arguments(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "argv", ["operator"])  # no --audit-file: a bad line, exit 2
    with pytest.raises(SystemExit) as e:
        runpy.run_module("llm_ingestion_workers.operator", run_name="__main__")
    assert e.value.code == 2 and "--audit-file" in capsys.readouterr().err
