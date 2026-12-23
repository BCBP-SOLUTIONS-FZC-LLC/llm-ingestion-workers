"""The engine installs from its git tag and imports as ``ingestion``."""

from __future__ import annotations


def test_the_engine_imports_from_this_venv() -> None:
    import ingestion.engine as engine

    # The committed pin is engine-v0.3.0; this venv carries the 0.4.0 working tree of the service
    # (local only, see the build tracker section 4b). Either version is accepted until the re-pin.
    assert engine.ENGINE_API_VERSION in ("0.3.0", "0.4.0")
    assert callable(engine.admit_version)
    # A copy in site-packages, not a local path.
    path = engine.__file__.replace("\\", "/")
    assert "site-packages/ingestion/engine" in path
