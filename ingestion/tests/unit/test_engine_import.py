"""The engine installs from the local path and imports as ``ingestion``."""

from __future__ import annotations


def test_the_engine_imports_from_this_venv() -> None:
    import ingestion.engine as engine

    assert engine.ENGINE_API_VERSION
    assert callable(engine.admit_version)
    assert "ingestion/engine" in engine.__file__.replace("\\", "/")
