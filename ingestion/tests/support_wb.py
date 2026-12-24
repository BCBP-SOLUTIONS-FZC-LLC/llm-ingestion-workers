"""Shared helpers of the codec, observability, ops and worker tests (agent WB's files)."""

from __future__ import annotations

import os
import socket
from typing import Any

import pytest

from llm_ingestion_workers.config import Settings

BASE: dict[str, Any] = {
    "environment": "test",
    "worker_role": "ingest",
    "temporal_address": "localhost:7233",
    "build_id": "t1",
}


def make_settings(**kw: Any) -> Settings:
    """Settings for a test: local environment, no ``.env`` file, nothing from the shell."""
    return Settings(_env_file=None, **{**BASE, **kw})  # type: ignore[call-arg]


def free_port() -> int:
    """A TCP port that was free a moment ago."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def clean_settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every variable ``Settings`` reads, so a developer's shell cannot leak in."""
    names = {f.upper() for f in Settings.model_fields} | {"APP_ENV", "ENVIRONMENT"}
    for key in list(os.environ):
        if key.upper() in names:
            monkeypatch.delenv(key)
