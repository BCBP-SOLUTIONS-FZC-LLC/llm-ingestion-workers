"""The engine installs from its git tag and imports as ``ingestion``."""

from __future__ import annotations


def test_the_engine_imports_from_this_venv() -> None:
    import ingestion.engine as engine

    # The tag in ingestion/pyproject.toml is engine-v0.3.0.
    assert engine.ENGINE_API_VERSION == "0.3.0"
    assert callable(engine.admit_version)
    # A copy in site-packages, not a local path.
    path = engine.__file__.replace("\\", "/")
    assert "site-packages/ingestion/engine" in path
