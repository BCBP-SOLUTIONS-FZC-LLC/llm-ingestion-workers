"""The command line of the operator commands: ``python -m llm_ingestion_workers.operator``.

Run it in a worker pod (``kubectl exec``) so it has the same Temporal address, certificates and
payload key as the worker. ``--audit-file`` is required: a command with nowhere to write its
record does not run. Exit codes: 0 done, 1 refused or not built, 2 a bad command line.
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
    sub.add_parser("restart", help="ask J2 to start a version's workflow (not built)").add_argument(
        "document_version_id"
    )
    sub.add_parser("patch-audit", help="the visibility query of IWV-4")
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


async def run(argv: Sequence[str]) -> int:
    """Run one command; the exit code (0 done, 1 refused or not built)."""
    args = parser().parse_args(argv)
    audit = AuditLog(args.audit_file)
    try:
        if args.command == "restart":
            commands.restart(audit, args.document_version_id)
        elif args.command == "patch-audit":
            from llm_ingestion_workers.workflows import patches

            report = await commands.patch_audit(
                await connect() if patches.REGISTRY else None, audit
            )
            for pid, n in sorted(report.open_before.items()):
                sys.stdout.write(f"{pid}: {'removable' if n == 0 else f'{n} open before it'}\n")
            if not patches.REGISTRY:
                sys.stdout.write("no patches registered: nothing to remove\n")
            for problem in report.problems:
                sys.stderr.write(f"patch-audit: {problem}\n")
            return 1 if report.problems else 0
        elif args.command == "held":
            for wid in await commands.held(await connect(), audit, args.reason):
                sys.stdout.write(wid + "\n")
        else:
            await commands.cancel(await connect(), audit, args.workflow_id, args.confirm_erase)
            sys.stdout.write("cancel requested\n")
    except (commands.Refused, commands.NotBuilt) as e:
        sys.stderr.write(f"{e}\n")
        return 1
    return 0


def main(argv: Sequence[str] | None = None) -> None:
    """Console entry point."""
    raise SystemExit(asyncio.run(run(sys.argv[1:] if argv is None else argv)))
