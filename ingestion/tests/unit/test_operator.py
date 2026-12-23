"""W5.9: the operator commands that need no Temporal server (LLD 14.7, ING SEC-17).

What a refusal, the audit record and the command line do is proven here. The commands against a
real namespace with the search attributes are ``tests/integration/test_operator_real.py``.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import pytest
from temporalio.service import RPCError, RPCStatusCode

from llm_ingestion_workers.operator import cli, commands
from llm_ingestion_workers.operator.audit import AuditLog

V = str(uuid.uuid4())


def lines(path: Path) -> list[dict[str, object]]:
    return [json.loads(x) for x in path.read_text().splitlines()]


def test_a_record_is_one_json_line_with_ids_and_codes_only(tmp_path: Path) -> None:
    f = tmp_path / "audit"
    log = AuditLog(str(f), actor="alice")
    log.write("cancel", "ok", workflow_id="ingest:x:0", count=2, workflow_ids=["a", "b"])
    log.write("held", "ok", reason="rg_unavailable")
    first, second = lines(f)
    assert first["actor"] == "alice" and first["command"] == "cancel" and first["count"] == 2
    assert first["workflow_ids"] == ["a", "b"] and "at" in first
    assert second["reason"] == "rg_unavailable"
    assert oct(f.stat().st_mode & 0o777) == "0o600"


@pytest.mark.parametrize("bad", [{"k": b"bytes"}, {"k": {"a": 1}}, {"k": [1, 2]}, {"k": None}])
def test_a_value_that_could_carry_content_is_refused(
    tmp_path: Path, bad: dict[str, object]
) -> None:
    with pytest.raises(TypeError):
        AuditLog(str(tmp_path / "audit")).write("held", "ok", **bad)  # type: ignore[arg-type]
    assert not (tmp_path / "audit").exists()


def test_the_record_goes_to_standard_output_for_a_dash(capsys: pytest.CaptureFixture[str]) -> None:
    AuditLog("-", actor="bob").write("held", "ok", reason="r")
    assert json.loads(capsys.readouterr().out)["actor"] == "bob"


async def test_held_refuses_a_reason_that_is_not_on_the_closed_list(tmp_path: Path) -> None:
    f = tmp_path / "audit"
    with pytest.raises(commands.Refused):
        await commands.held(None, AuditLog(str(f)), 'x" OR 1=1')  # type: ignore[arg-type]
    (rec,) = lines(f)
    assert rec["result"] == "refused" and "OR" not in json.dumps(rec), "the value is never echoed"


@pytest.mark.parametrize("wid", ["", "ingest:x:0", f"erase:galaxy:{V}", f"ingest:{V}", "any"])
async def test_cancel_refuses_an_id_that_is_not_an_ingest_reindex_promotion_or_erase(
    tmp_path: Path, wid: str
) -> None:
    f = tmp_path / "audit"
    with pytest.raises(commands.Refused):
        await commands.cancel(None, AuditLog(str(f)), wid)  # type: ignore[arg-type]
    assert lines(f)[0]["result"] == "refused"


@pytest.mark.parametrize("confirm", [None, "", f"erase:tender:{uuid.uuid4()}"])
async def test_an_erase_is_not_cancelled_without_its_id_repeated(
    tmp_path: Path, confirm: str | None
) -> None:
    f = tmp_path / "audit"
    with pytest.raises(commands.Refused):
        await commands.cancel(None, AuditLog(str(f)), f"erase:tender:{V}", confirm)  # type: ignore[arg-type]
    assert [r["result"] for r in lines(f)] == ["refused"]


@pytest.mark.parametrize(
    ("tenant", "version", "attempt"),
    [("../etc", V, 0), (V, "../etc", 0), (V, V, -1), (V, V, 1), ("", V, 0)],
    ids=["tenant", "version", "negative_attempt", "a_retry", "empty"],
)
async def test_restart_refuses_what_is_not_an_id_or_a_count_and_never_echoes_it(
    tmp_path: Path, tenant: str, version: str, attempt: int
) -> None:
    f = tmp_path / "audit"
    with pytest.raises(commands.Refused):
        await commands.restart(
            None,
            AuditLog(str(f)),
            tenant,
            version,
            attempt,
            lookup=_never,  # type: ignore[arg-type]
        )
    (rec,) = lines(f)
    assert rec["result"] == "refused" and "etc" not in json.dumps(rec)


async def _never(tenant: str, version: str) -> tuple[str, str] | None:
    raise AssertionError("the engine must not be asked about a bad argument")


@pytest.mark.parametrize(
    ("answer", "why", "text"),
    [
        (None, "version_not_found", "no such version"),
        (("quarantined", ""), "not_received", "quarantined, not received"),
        (("indexed", ""), "not_received", "indexed, not received"),
        (("received", "purged"), "tombstone_purged", "purged"),
    ],
    ids=["absent_or_another_tenants", "quarantined", "indexed", "purged"],
)
async def test_restart_refuses_before_it_starts_anything_so_the_id_is_not_used_up(
    tmp_path: Path, answer: tuple[str, str] | None, why: str, text: str
) -> None:
    """The client is None: a start would fail loudly. The record names the reason, never an id."""
    f = tmp_path / "audit"

    async def lookup(tenant: str, version: str) -> tuple[str, str] | None:
        return answer

    with pytest.raises(commands.Refused, match=text):
        await commands.restart(None, AuditLog(str(f)), V, V, 0, lookup=lookup)  # type: ignore[arg-type]
    assert [(r["result"], r.get("why")) for r in lines(f)] == [
        ("requested", None),
        ("refused", why),
    ]


async def test_restart_records_an_error_when_the_engine_cannot_answer(tmp_path: Path) -> None:
    f = tmp_path / "audit"

    async def lookup(tenant: str, version: str) -> tuple[str, str] | None:
        raise ConnectionError("engine down")

    with pytest.raises(ConnectionError):
        await commands.restart(None, AuditLog(str(f)), V, V, 0, lookup=lookup)  # type: ignore[arg-type]
    assert [r["result"] for r in lines(f)] == ["requested", "error"]


async def test_the_command_line_patch_audit_names_the_registered_patch_with_no_time(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Before the first deploy a patch has no ``introduced`` time, and the audit says so (exit 1).

    The registry holds ``erase-objects-and-caches``; the empty-registry path is the next test.
    """
    f = tmp_path / "audit"
    assert await cli.run(["--audit-file", str(f), "patch-audit"]) == 1
    assert "no introduced time: erase-objects-and-caches" in capsys.readouterr().err
    assert [r["result"] for r in lines(f)] == ["requested", "error"]


async def test_the_command_line_runs_patch_audit_with_an_empty_registry_and_no_server(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from llm_ingestion_workers.workflows import patches

    monkeypatch.setattr(patches, "REGISTRY", {})
    monkeypatch.setattr(
        commands, "scan", lambda _root: type("P", (), {"ids": set(), "violations": []})()
    )
    f = tmp_path / "audit"
    assert await cli.run(["--audit-file", str(f), "patch-audit"]) == 0
    assert "no patches registered" in capsys.readouterr().out
    assert [r["result"] for r in lines(f)] == ["requested", "ok"]


async def test_patch_audit_reports_a_call_that_skips_the_registry(tmp_path: Path) -> None:
    (tmp_path / "w.py").write_text("from temporalio import workflow\nworkflow.patched('x')\n")
    report = await commands.patch_audit(
        None, AuditLog(str(tmp_path / "audit")), {}, workflows_dir=tmp_path
    )
    assert report.problems and report.removable == []


async def test_patch_audit_reports_a_registered_patch_with_no_time(tmp_path: Path) -> None:
    from llm_ingestion_workers.workflows import names, patches

    (tmp_path / "w.py").write_text("from p import patched\nif patched('x'):\n    pass\n")
    registry = {"x": patches.Patch("x", names.INGEST_WORKFLOW, "why", "no open one")}
    report = await commands.patch_audit(
        None, AuditLog(str(tmp_path / "audit")), registry, workflows_dir=tmp_path
    )
    assert report.problems == ["no introduced time: x"]


def test_the_command_line_needs_a_place_for_the_audit_record(
    capsys: pytest.CaptureFixture[str],
) -> None:
    with pytest.raises(SystemExit) as e:
        cli.parser().parse_args(["held", "--reason", "x"])
    assert e.value.code == 2
    assert "--audit-file" in capsys.readouterr().err


def test_restart_names_the_tenant_on_the_command_line(tmp_path: Path) -> None:
    argv = ["--audit-file", str(tmp_path / "a"), "restart", "--tenant", V, V]
    args = cli.parser().parse_args(argv)
    assert (args.command, args.tenant, args.attempt, args.document_version_id) == (
        "restart", V, 0, V,
    )  # fmt: skip


def test_replay_live_is_a_command_and_asks_for_no_id(tmp_path: Path) -> None:
    args = cli.parser().parse_args(["--audit-file", str(tmp_path / "a"), "replay-live"])
    assert (args.command, args.hours, args.limit, args.show_ids) == ("replay-live", 24, 50, False)


class _Run:
    id, run_id = "w", "r"


class _Client:
    """A client whose one listed run cannot be read with ``status``."""

    def __init__(self, status: RPCStatusCode) -> None:
        self._status = status

    async def list_workflows(self, _query: str):  # noqa: ANN202
        yield _Run()

    def get_workflow_handle(self, *_a: object, **_k: object) -> _Client:
        return self

    async def fetch_history(self) -> None:
        raise RPCError("x", self._status, b"")


async def _replay_live(tmp_path: Path, status: RPCStatusCode) -> commands.ReplayReport:
    return await commands.replay_live(
        _Client(status),  # type: ignore[arg-type]
        AuditLog(str(tmp_path / "a"), actor="a"),
        {"ingest": object},
        None,  # type: ignore[arg-type]
    )


async def test_replay_live_skips_a_run_that_retention_removed(tmp_path: Path) -> None:
    report = await _replay_live(tmp_path, RPCStatusCode.NOT_FOUND)
    assert report.sampled == {"ingest": 0} and report.ok


async def test_replay_live_stops_on_any_other_error_and_audits_it(tmp_path: Path) -> None:
    with pytest.raises(RPCError):
        await _replay_live(tmp_path, RPCStatusCode.UNAVAILABLE)
    assert lines(tmp_path / "a")[-1]["result"] == "error"
