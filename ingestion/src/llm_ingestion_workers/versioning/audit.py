"""Find every patch call in the workflow code, by syntax tree (LLD 5.5, IWV-1, IWV-4).

``test_patches`` runs it over ``workflows/`` and compares the ids with the registry in
``workflows/patches.py``. It lives here, not in ``workflows/``, because a workflow may import
nothing but plain data (IWD-1), and the registry is exactly that plain data.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass, field
from pathlib import Path

PATCH_FUNCTIONS = {"patched", "deprecate_patch"}
REGISTRY_FILE = "patches.py"


@dataclass
class PatchCalls:
    """What a scan found: the literal ids called, and the calls that cannot be checked."""

    ids: set[str] = field(default_factory=set)
    violations: list[str] = field(default_factory=list)


def scan(root: Path) -> PatchCalls:
    """Every call of ``patched`` or ``deprecate_patch`` under ``root``, by module.

    A call must go through the registry's ``patched`` wrapper (the only direct call of
    ``workflow.patched`` is inside ``patches.py``) and give its id as a string literal, so that
    the id can be listed. Anything else is a violation, named by file and line.
    """
    out = PatchCalls()
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            f = node.func
            name = (
                f.attr if isinstance(f, ast.Attribute) else f.id if isinstance(f, ast.Name) else ""
            )
            if name not in PATCH_FUNCTIONS:
                continue
            where = f"{path.name}:{node.lineno}"
            direct = isinstance(f, ast.Attribute)  # ``workflow.patched(...)``
            if path.name == REGISTRY_FILE:
                continue  # the wrapper's own call, and the definition
            if direct:
                out.violations.append(
                    f"{where}: calls workflow.{name} directly, use patches.patched"
                )
                continue
            arg = node.args[0] if node.args else None
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                out.ids.add(arg.value)
            else:
                out.violations.append(f"{where}: the patch id is not a string literal")
    return out
