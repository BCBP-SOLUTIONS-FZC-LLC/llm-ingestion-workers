"""The workers build the engine without its workflow starter (engine 0.4.0)."""

from __future__ import annotations

import pytest

from llm_ingestion_workers.worker import default_engine_settings


def test_the_engine_gets_no_starter_though_the_pod_sets_temporal_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("TEMPORAL_ADDRESS", "temporal.example:7233")
    monkeypatch.setenv("APP_ENV", "test")
    assert default_engine_settings().temporal_address is None
