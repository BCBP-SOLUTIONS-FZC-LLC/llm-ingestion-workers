"""W6.5: the per-role settings of LLD 15 and IWS-12, read from the environment as a pod gets them,
and checked against the engine's own ``Settings`` (the same names, the same single source)."""

from __future__ import annotations

import os
from typing import Any

import pytest
from ingestion.infrastructure.config import Settings as EngineSettings
from pydantic import ValidationError

from llm_ingestion_workers.config import FOREIGN_SETTINGS, Settings

LOCAL = {"APP_ENV": "local", "TEMPORAL_ADDRESS": "localhost:7233"}
# What a role may hold of the role-bound settings, by environment variable name.
OWN = {
    "ingest": {
        "OPENBAO_ADDR": "https://keys",
        "OPENBAO_CA_FILE": "/etc/ca.pem",
        "OPENBAO_AUTH_ROLE": "ingestion-decrypt",
        "OPENBAO_TOKEN_FILE": "/run/token",
    },
    "erase": {"IAM_BASE_URL": "https://iam", "LEDGER_BUCKET": "ledger"},
}
FOREIGN = {"ingest": OWN["erase"], "erase": OWN["ingest"]}


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    names = {f.upper() for f in Settings.model_fields} | {"APP_ENV", "ENVIRONMENT"}
    for key in list(os.environ):
        if key.upper() in names:
            monkeypatch.delenv(key)


def pod(monkeypatch: pytest.MonkeyPatch, role: str, extra: dict[str, str]) -> Settings:
    for k, v in {**LOCAL, "WORKER_ROLE": role, **extra}.items():
        monkeypatch.setenv(k, v)
    return Settings(_env_file=None)  # type: ignore[call-arg]


@pytest.mark.parametrize("role", ["ingest", "erase"])
def test_a_role_reads_its_own_settings_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, role: str
) -> None:
    s = pod(monkeypatch, role, OWN[role])
    for name, value in OWN[role].items():
        got = getattr(s, name.lower())
        assert (got.get_secret_value() if hasattr(got, "get_secret_value") else got) == value


@pytest.mark.parametrize(("role", "name"), [(r, n) for r in FOREIGN for n in FOREIGN[r]])
def test_a_role_refuses_each_of_the_other_roles_settings_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, role: str, name: str
) -> None:
    with pytest.raises(ValidationError) as e:
        pod(monkeypatch, role, {name: FOREIGN[role][name]})
    assert name in str(e.value) and "IWS-12" in str(e.value)
    assert FOREIGN[role][name] not in str(e.value), "the value never reaches the error"


@pytest.mark.parametrize("role", ["ingest", "erase"])
def test_every_foreign_setting_is_named_at_once(monkeypatch: pytest.MonkeyPatch, role: str) -> None:
    with pytest.raises(ValidationError) as e:
        pod(monkeypatch, role, FOREIGN[role])
    assert all(name in str(e.value) for name in FOREIGN[role])


def test_the_foreign_lists_are_the_role_bound_settings_of_iws_12() -> None:
    assert {r: {n.upper() for n in v} for r, v in FOREIGN_SETTINGS.items()} == {
        "erase": set(OWN["ingest"]),
        "ingest": set(OWN["erase"]),
    }


def test_the_role_bound_names_are_the_engines_own() -> None:
    """The engine reads these from the same environment: a renamed field would silently unset it."""
    fields = {n.upper() for n in EngineSettings.model_fields}
    assert {n for role in OWN.values() for n in role} <= fields


def test_an_empty_value_is_not_a_held_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    """A chart that renders ``OPENBAO_ADDR=`` on an erase pod holds nothing to refuse."""
    monkeypatch.setenv("OPENBAO_ADDR", "")
    pod(monkeypatch, "erase", {})


def test_the_engines_settings_accept_an_erase_pod_outside_local() -> None:
    """The engine reads ``WORKER_ROLE`` and asks an erase pod for no key-service value."""
    kw: dict[str, Any] = dict(
        environment="prod", rg_base_url="http://rg", gateway_base_url="http://gw",
        domain_profile_base_url="http://dp", qdrant_url="http://q", s3_bucket="b",
        ledger_bucket="l", valkey_url="redis://v", database_url="postgresql://x",
        temporal_namespace="ns", iam_base_url="http://iam",
    )  # fmt: skip
    EngineSettings(_env_file=None, worker_role="erase", **kw)
