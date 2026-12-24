"""The audit record of an operator command: ids and codes only (LLD 14.7, ING SEC-17).

One JSON line per record, appended and synced before the caller goes on, so a command that cannot
write its record does not run. The sink is a file the operator names (``-`` is standard output);
who reads it afterwards is not decided (see the runbooks). A value is a string, an int or a list of
strings: nothing else can be put in, so a document, a payload or an error text has no way in.
"""

from __future__ import annotations

import getpass
import json
import os
import sys
from collections.abc import Sequence
from datetime import UTC, datetime

Value = str | int | Sequence[str]


class AuditLog:
    """Appends records to ``path``; ``-`` writes to standard output."""

    def __init__(self, path: str, actor: str | None = None) -> None:
        self._path = path
        self._actor = actor or getpass.getuser()

    def write(self, command: str, result: str, **fields: Value) -> None:
        """One record. ``result`` is a short code: ``requested``, ``ok``, ``refused``, ``error``."""
        for k, v in fields.items():
            if not isinstance(v, str | int) and not (
                isinstance(v, Sequence) and all(isinstance(x, str) for x in v)
            ):
                raise TypeError(f"audit field {k} must be a string, an int or a list of strings")
        line = json.dumps(
            {
                "at": datetime.now(UTC).isoformat(timespec="seconds"),
                "actor": self._actor,
                "command": command,
                "result": result,
                **{k: v if isinstance(v, str | int) else list(v) for k, v in fields.items()},
            },
            sort_keys=True,
        )
        if self._path == "-":
            sys.stdout.write(line + "\n")
            sys.stdout.flush()
            return
        fd = os.open(self._path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, (line + "\n").encode())
            os.fsync(fd)
        finally:
            os.close(fd)
