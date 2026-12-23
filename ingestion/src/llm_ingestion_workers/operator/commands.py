"""The operator commands of LLD 14.7: ``held``, ``cancel``, ``restart`` and ``patch-audit``.

Each takes the Temporal client and the audit log. A command writes its record first (``requested``)
and does nothing if the record cannot be written, then writes the result. There is no
administrative route in the Ingestion Service (ING SEC-17), so nothing here writes a version row.
"""

from __future__ import annotations

import random
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

from temporalio.client import Client, WorkflowHistory
from temporalio.common import WorkflowIDReusePolicy
from temporalio.converter import DataConverter
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from llm_ingestion_workers.errors import CANCEL_ID, HOLD_REASONS, WAIT_ID
from llm_ingestion_workers.operator.audit import AuditLog
from llm_ingestion_workers.queues import INGEST_QUEUE
from llm_ingestion_workers.types import IngestInput
from llm_ingestion_workers.versioning.audit import scan
from llm_ingestion_workers.versioning.replay import replay_all
from llm_ingestion_workers.workflows import names, patches

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


class Refused(Exception):
    """The arguments are not accepted; the message says which and never echoes a value."""


# What ``restart`` asks before it starts anything: the engine's ``version_state`` for the version
# under the given tenant, as plain codes ``(state, tombstone)``, or None when the tenant has no such
# version (the engine's row-level security makes another tenant's version look absent).
VersionLookup = Callable[[str, str], Awaitable[tuple[str, str] | None]]


async def held(client: Client, audit: AuditLog, reason: str) -> list[str]:
    """The ids of the running workflows whose ``HoldReason`` is ``reason``."""
    if reason not in HOLD_REASONS:
        audit.write("held", "refused", why="reason_not_on_the_closed_list")
        raise Refused("reason is not on the closed list of hold codes")
    audit.write("held", "requested", reason=reason)
    query = f'{names.SEARCH_ATTRIBUTE_HOLD_REASON} = "{reason}" AND ExecutionStatus = "Running"'
    try:
        ids = [wf.id async for wf in client.list_workflows(query)]
    except Exception:
        audit.write("held", "error", reason=reason)
        raise
    audit.write("held", "ok", reason=reason, workflow_ids=ids)
    return ids


async def cancel(
    client: Client, audit: AuditLog, workflow_id: str, confirm_erase: str | None = None
) -> None:
    """Ask one ingest, re-index or promotion workflow to cancel.

    An erase is cancelled only when the caller repeats its id as ``confirm_erase``. The cancelled
    ingest writes nothing on its way out (IWC-2), so its version keeps the state it had.
    """
    if WAIT_ID.fullmatch(workflow_id):
        if confirm_erase != workflow_id:
            audit.write("cancel", "refused", workflow_id=workflow_id, why="erase_not_confirmed")
            raise Refused("an erase is cancelled only with its id repeated as --confirm-erase")
    elif not CANCEL_ID.fullmatch(workflow_id):
        audit.write("cancel", "refused", why="not_an_ingest_reindex_promotion_or_erase_id")
        raise Refused("the id is not that of an ingest, re-index, promotion or erase workflow")
    audit.write("cancel", "requested", workflow_id=workflow_id)
    try:
        await client.get_workflow_handle(workflow_id).cancel()
    except Exception:
        audit.write("cancel", "error", workflow_id=workflow_id)
        raise
    audit.write("cancel", "ok", workflow_id=workflow_id)


async def restart(
    client: Client,
    audit: AuditLog,
    tenant_id: str,
    version_id: str,
    attempt: int = 0,
    *,
    lookup: VersionLookup,
) -> bool:
    """Start ``ingest:{version}:{attempt}`` again: what J2 does for a version whose run was lost.

    The Ingestion Service has no administrative route (ING SEC-17), and J2 starts every due
    `received` version of a tenant, not one chosen by an operator, so this starts the one workflow
    the way the service's starter does: the same type, id, queue, input fields and the reuse policy
    *allow duplicate failed only* (ING ST-4, ID-34; mirrored, not imported: ``tests`` compare the
    two on a real server). A run that is open, or ended normally, answers "already started" and
    changes nothing. The version is checked first, under the tenant given, through the engine
    (``lookup``): a version the tenant does not have, one that is not `received`, or one whose
    tombstone says `purged` is refused with nothing started, because a workflow that ends ``gone``
    or ``not_mine`` ends normally and so uses up the id ``ingest:{version}:0`` (a later correct
    restart, or J2, would then answer "already started"). Only attempt 0 is accepted (see below).
    True when this call started the run.
    """
    for what, value in (("tenant", tenant_id), ("version", version_id)):
        if not _UUID.fullmatch(value):
            audit.write("restart", "refused", why=f"not_a_{what}_id")
            raise Refused(f"the {what} argument is not an id")
    if attempt != 0:
        # A retry (attempt 1 or more) is a ``ReindexVersionWorkflow`` by LLD 5.2, with a request id
        # no operator has; the Ingestion Service's starter starts ``IngestVersionWorkflow`` for it.
        # Until the two agree (IOQ-29) only the first ingest is restarted.
        audit.write("restart", "refused", why="only_attempt_zero")
        raise Refused("only the first ingest (attempt 0) is restarted: a retry is not agreed yet")
    fields: dict[str, str | int] = {
        "tenant_id": tenant_id,
        "document_version_id": version_id,
        "attempt": attempt,
    }
    audit.write("restart", "requested", **fields)
    try:
        found = await lookup(tenant_id, version_id)
    except Exception:
        audit.write("restart", "error", **fields)
        raise
    if found is None:
        audit.write("restart", "refused", why="version_not_found")
        raise Refused("this tenant has no such version: nothing was started")
    state, tombstone = found
    if state != "received":  # a state is a fixed code, not an id: safe to name
        audit.write("restart", "refused", why="not_received")
        raise Refused(f"the version is {state}, not received: nothing was started")
    if tombstone == "purged":
        audit.write("restart", "refused", why="tombstone_purged")
        raise Refused("the version is purged: nothing was started")
    try:
        await client.start_workflow(
            names.INGEST_WORKFLOW,
            IngestInput(tenant_id, version_id, attempt, "", ""),
            id=f"ingest:{version_id}:{attempt}",
            task_queue=INGEST_QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
        )
    except WorkflowAlreadyStartedError:
        audit.write("restart", "already_started", **fields)
        return False
    except Exception:
        audit.write("restart", "error", **fields)
        raise
    audit.write("restart", "ok", **fields)
    return True


@dataclass
class PatchReport:
    """What ``patch-audit`` found, for the release checklist (IWV-4)."""

    problems: list[str] = field(default_factory=list)
    open_before: dict[str, int] = field(default_factory=dict)  # patch id -> open workflows

    @property
    def removable(self) -> list[str]:
        """Patches with no open workflow started before the build that introduced them."""
        return sorted(p for p, n in self.open_before.items() if n == 0)


async def patch_audit(
    client: Client | None,
    audit: AuditLog,
    registry: Mapping[str, patches.Patch] | None = None,
    workflows_dir: Path | None = None,
) -> PatchReport:
    """Compare the patch calls in the code with the registry, then ask visibility (IWV-4).

    A patch is removable only when no workflow is open that started before its ``introduced``
    time. ``client`` may be None only when the registry is empty.
    """
    registry = patches.REGISTRY if registry is None else registry
    root = workflows_dir or Path(patches.__file__).parent
    found = scan(root)
    report = PatchReport(problems=list(found.violations))
    report.problems += [f"called but not listed: {p}" for p in sorted(found.ids - set(registry))]
    report.problems += [f"listed but never called: {p}" for p in sorted(set(registry) - found.ids)]
    audit.write("patch-audit", "requested", patch_ids=sorted(registry))
    for pid, p in sorted(registry.items()):
        if not p.introduced:
            report.problems.append(f"no introduced time: {pid}")
            continue
        assert client is not None, "a registered patch needs the Temporal client"
        query = (
            f'ExecutionStatus = "Running" AND WorkflowType = "{p.workflow}" '
            f'AND StartTime < "{p.introduced}"'
        )
        report.open_before[pid] = (await client.count_workflows(query)).count
    audit.write(
        "patch-audit",
        "error" if report.problems else "ok",
        removable=report.removable,
        kept=sorted(p for p, n in report.open_before.items() if n),
    )
    return report


@dataclass
class ReplayReport:
    """What ``replay-live`` found: per workflow type, how many histories and which failed."""

    sampled: dict[str, int] = field(default_factory=dict)
    failed: dict[str, list[str]] = field(default_factory=dict)  # type -> workflow ids

    @property
    def ok(self) -> bool:
        """True when every sampled history replayed."""
        return not self.failed


async def replay_live(
    client: Client,
    audit: AuditLog,
    workflows: Mapping[str, type],
    data_converter: DataConverter,
    *,
    hours: int = 24,
    limit: int = 50,
    rng: random.Random | None = None,
) -> ReplayReport:
    """Replay a sample of the last ``hours`` of closed workflows against the code (LLD 17.2).

    The nightly job of the release gate: per workflow type, up to ``limit`` closed runs chosen at
    random, their histories read and replayed with this build's workflow code. A history that no
    longer replays is the failure IWAL-1 would page on after a deploy, found before one. The
    command reads and replays; it starts, signals and cancels nothing, and the codec key it is
    given should be mounted read-only. The audit record holds counts only: an unattended Job writes
    it to the central log, and a workflow id carries a version or tenant id, which no log may hold
    (IWD-6). The ids of the failures are in the returned report, for the caller to show an
    operator who asked for them. (A replay re-encodes the commands the code issues, so the key
    cannot be decode-only: the property is the job's, not the key's.)
    """
    rng = rng or random.Random()
    audit.write("replay-live", "requested", hours=hours, limit=limit, types=sorted(workflows))
    since = (datetime.now(UTC) - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")
    report = ReplayReport()
    try:
        for name, cls in sorted(workflows.items()):
            query = (
                f'WorkflowType = "{name}" AND ExecutionStatus != "Running" '
                f'AND CloseTime > "{since}"'
            )
            found = [(w.id, w.run_id) async for w in client.list_workflows(query)]
            chosen = rng.sample(found, min(limit, len(found)))
            report.sampled[name] = len(chosen)
            histories: dict[str, WorkflowHistory] = {}
            for wid, run_id in chosen:
                try:
                    histories[f"{wid}|{run_id}"] = await client.get_workflow_handle(
                        wid, run_id=run_id
                    ).fetch_history()
                except RPCError as e:
                    # Only a run that retention removed after the list is skipped. Any other
                    # error (the server down, a refused certificate) stops the job and is audited
                    # as `error`, so a night that replayed nothing never reads as `ok`. The error
                    # text names the id, so the caller prints no message.
                    if e.status is not RPCStatusCode.NOT_FOUND:
                        raise
                    report.sampled[name] -= 1
            for key, err in (await replay_all([cls], histories, data_converter)).items():
                if err is not None:
                    report.failed.setdefault(name, []).append(key.split("|")[0])
    except Exception:
        audit.write("replay-live", "error", hours=hours)
        raise
    audit.write(
        "replay-live",
        "ok" if report.ok else "failed",
        sampled=sum(report.sampled.values()),
        failed=sum(len(ids) for ids in report.failed.values()),
    )
    return report
