"""The command line of the operator commands: ``python -m llm_ingestion_workers.operator``.

Run it in a worker pod (``kubectl exec``) so it has the same Temporal address, certificates and
payload key as the worker. ``--audit-file`` is required: a command with nowhere to write its
record does not run. Exit codes: 0 done, 1 refused, 2 a bad command line.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
from collections.abc import Sequence

from temporalio.client import Client

from llm_ingestion_workers.operator import commands
from llm_ingestion_workers.operator.audit import AuditLog


def parser() -> argparse.ArgumentParser:
    """The command line: the audit file, then one of the four commands."""
    p = argparse.ArgumentParser(prog="operator", description="Audited operator commands.")
    p.add_argument(
        "--audit-file", required=True, help="file the audit record is appended to; - is stdout"
    )
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("held", help="list held workflows by HoldReason").add_argument(
        "--reason", required=True
    )
    c = sub.add_parser("cancel", help="cancel one ingest, re-index or promotion workflow")
    c.add_argument("workflow_id")
    c.add_argument("--confirm-erase", help="repeat the id of an erase to cancel it")
    r = sub.add_parser("restart", help="start a version's ingest workflow again (as J2 does)")
    r.add_argument("--tenant", required=True, help="the tenant id of the version")
    r.add_argument("--attempt", type=int, default=0, help="only 0 is accepted (see IOQ-29)")
    r.add_argument("document_version_id")
    sub.add_parser("patch-audit", help="the visibility query of IWV-4")
    n = sub.add_parser("replay-live", help="replay a sample of closed workflows (the nightly job)")
    n.add_argument(
        "--hours",
        type=int,
        choices=range(1, 721),
        metavar="1-720",
        default=24,
        help="how far back closed runs are sampled",
    )
    n.add_argument(
        "--limit",
        type=int,
        choices=range(1, 1001),
        metavar="1-1000",
        default=50,
        help="runs sampled per workflow type",
    )
    n.add_argument(
        "--show-ids",
        action="store_true",
        help="print the ids of runs that no longer replay (an operator's terminal, never a Job)",
    )
    return p


async def connect() -> Client:
    """The worker's own client settings (certificate, namespace, payload key), the default runtime.

    The runtime is the SDK's default, not the worker's: this process must not bind the metrics
    port the worker in the same pod holds.
    """
    from llm_ingestion_workers.config import Settings
    from llm_ingestion_workers.worker import data_converter, tls_config

    settings = Settings()  # type: ignore[call-arg]
    return await Client.connect(
        settings.temporal_address,
        namespace=settings.temporal_namespace or "default",
        tls=tls_config(settings),
        data_converter=data_converter(settings),
    )


async def _replay_live(audit: AuditLog, hours: int, limit: int, show_ids: bool) -> int:
    """The pod's own role's workflows, with the pod's own codec key (IWS-12: never the other's)."""
    from llm_ingestion_workers.config import Settings
    from llm_ingestion_workers.worker import data_converter
    from llm_ingestion_workers.workflows.registry import WORKFLOWS

    settings = Settings()  # type: ignore[call-arg]
    mine = {n: WORKFLOWS[n] for n in settings.queues.workflows if n in WORKFLOWS}
    report = await commands.replay_live(
        await connect(), audit, mine, data_converter(settings), hours=hours, limit=limit
    )
    for name, n in sorted(report.sampled.items()):
        sys.stdout.write(f"{name}: {n} sampled, {len(report.failed.get(name, []))} failed\n")
    if show_ids:  # a workflow id carries a version or tenant id: never in an unattended Job's log
        for name, ids in sorted(report.failed.items()):
            for wid in ids:
                sys.stderr.write(f"replay-live: {name} {wid} no longer replays\n")
    return 0 if report.ok else 1


async def run(argv: Sequence[str]) -> int:
    """Run one command; the exit code (0 done, 1 refused)."""
    args = parser().parse_args(argv)
    audit = AuditLog(args.audit_file)
    try:
        if args.command == "restart":
            from llm_ingestion_workers.worker import version_lookup

            async with version_lookup() as lookup:
                started = await commands.restart(
                    await connect(),
                    audit,
                    args.tenant,
                    args.document_version_id,
                    args.attempt,
                    lookup=lookup,
                )
            sys.stdout.write("started\n" if started else "already started: nothing changed\n")
        elif args.command == "patch-audit":
            from llm_ingestion_workers.workflows import patches

            # visibility is asked only for a patch that has an ``introduced`` time
            needs_server = any(p.introduced for p in patches.REGISTRY.values())
            report = await commands.patch_audit(await connect() if needs_server else None, audit)
            for pid, n in sorted(report.open_before.items()):
                sys.stdout.write(f"{pid}: {'removable' if n == 0 else f'{n} open before it'}\n")
            if not patches.REGISTRY:
                sys.stdout.write("no patches registered: nothing to remove\n")
            for problem in report.problems:
                sys.stderr.write(f"patch-audit: {problem}\n")
            return 1 if report.problems else 0
        elif args.command == "replay-live":
            return await _replay_live(audit, args.hours, args.limit, args.show_ids)
        elif args.command == "held":
            for wid in await commands.held(await connect(), audit, args.reason):
                sys.stdout.write(wid + "\n")
        else:
            await commands.cancel(await connect(), audit, args.workflow_id, args.confirm_erase)
            sys.stdout.write("cancel requested\n")
    except commands.Refused as e:
        sys.stderr.write(f"{e}\n")
        return 1
    except Exception as e:  # a traceback can quote a workflow id: name the type only
        sys.stderr.write(f"{args.command} failed: {type(e).__name__}\n")
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> None:
    """Console entry point."""
    raise SystemExit(asyncio.run(run(sys.argv[1:] if argv is None else argv)))
