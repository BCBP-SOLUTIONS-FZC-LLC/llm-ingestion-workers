"""The operator commands of LLD 14.7: ``held``, ``cancel``, ``restart`` and ``patch-audit``.

Each takes the Temporal client and the audit log. A command writes its record first (``requested``)
and does nothing if the record cannot be written, then writes the result. There is no
administrative route in the Ingestion Service (ING SEC-17), so nothing here writes a version row.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from temporalio.client import Client

from llm_ingestion_workers.errors import CANCEL_ID, HOLD_REASONS, WAIT_ID
from llm_ingestion_workers.operator.audit import AuditLog
from llm_ingestion_workers.versioning.audit import scan
from llm_ingestion_workers.workflows import names, patches

_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


class Refused(Exception):
    """The arguments are not accepted; the message says which and never echoes a value."""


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


class NotBuilt(Exception):
    """The thing the command asks for does not exist yet."""


def restart(audit: AuditLog, version_id: str) -> None:
    """Not built: the Ingestion Service has no J2 sweep and no starter to ask (ING LLD 13.4).

    The request is recorded so that an operator's attempt is not silent, then it ends here.
    """
    if not _UUID.fullmatch(version_id):
        audit.write("restart", "refused", why="not_a_version_id")
        raise Refused("the argument is not a document version id")
    audit.write("restart", "not_built", document_version_id=version_id)
    raise NotBuilt("restart is not built: the Ingestion Service has no J2 sweep or starter yet")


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
