"""W1.2, IWB-2, IWB-4: the workers' copy of the engine's API snapshot, and the adapter's calls.

Deviation from LLD 4.5 (IWB-4): the copy is compared with the snapshot in the engine's WORKING
TREE (the path dependency of this session), not with the snapshot at an ``engine-vX.Y.Z`` tag,
because no tag exists yet (W1.1 waits for the owner). The test finds the file through the
installed package, so it follows whatever is installed. Refresh the copy by copying the file.
"""

from __future__ import annotations

import inspect
import json
import subprocess
import sys
from pathlib import Path

import ingestion.engine as engine
import pytest

from llm_ingestion_workers.activities.control import ControlActivities
from llm_ingestion_workers.activities.engine_api import EngineApi, EnginePort

ENGINE_SNAPSHOT = Path(engine.__file__).parent / "api_snapshot.json"
OURS = Path(__file__).parent / "engine_api_snapshot.json"
SHAPE_SCRIPT = (
    "import json, ingestion.engine as e; from ingestion.engine.shape import shape; "
    "print(json.dumps({'version': e.ENGINE_API_VERSION, 'shape': shape()}))"
)


def test_our_copy_is_byte_equal_to_the_engines_snapshot() -> None:
    assert OURS.read_bytes() == ENGINE_SNAPSHOT.read_bytes()


def test_the_real_engines_shape_is_the_recorded_one() -> None:
    """A fresh interpreter imports the engine, so nothing this process did can hide a move."""
    out = subprocess.run(  # noqa: S603
        [sys.executable, "-I", "-c", SHAPE_SCRIPT], capture_output=True, text=True, check=True
    )
    assert json.loads(out.stdout) == json.loads(OURS.read_text())


def test_the_installed_version_is_the_recorded_one() -> None:
    assert engine.ENGINE_API_VERSION == json.loads(OURS.read_text())["version"]


def _snapshot_functions() -> dict[str, dict[str, list[str]]]:
    shape = json.loads(OURS.read_text())["shape"]
    return {k: v["params"] for k, v in shape.items() if v["kind"] == "async function"}


@pytest.mark.parametrize(
    "name",
    [n for n in vars(EnginePort) if n.islower() and not n.startswith("_") and n in vars(EngineApi)],
)
def test_the_adapter_names_every_engine_parameter_it_passes(name: str) -> None:
    """Each port method's parameters are the engine function's, minus ``ctx`` (a port detail)."""
    engine_params = set(_snapshot_functions()[name]) - {"ctx"}
    port_params = set(inspect.signature(getattr(EngineApi, name)).parameters) - {"self"}
    assert port_params <= engine_params
    required = {
        p for p, (_, default) in _snapshot_functions()[name].items() if default == "required"
    }
    assert required - {"ctx"} <= port_params, "the adapter leaves out a required argument"


def test_the_adapter_fits_the_engines_own_signatures() -> None:
    """The adapter calls the real functions; a moved parameter would fail here, not in a run."""
    for name in vars(EngineApi):
        fn = getattr(engine, name, None)
        if not inspect.iscoroutinefunction(fn):
            continue
        assert set(inspect.signature(fn).parameters) - {"ctx"} >= (
            set(inspect.signature(getattr(EngineApi, name)).parameters) - {"self"}
        ), name


def test_every_wrapped_function_exists_in_the_snapshot() -> None:
    wrapped = {
        n
        for n, f in vars(ControlActivities).items()
        if hasattr(f, "__temporal_activity_definition")
    }
    assert wrapped
    assert wrapped <= set(_snapshot_functions())
