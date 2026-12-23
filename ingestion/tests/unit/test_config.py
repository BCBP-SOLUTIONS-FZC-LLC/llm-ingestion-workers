"""Settings (LLD 15, IWS-12): a start test per missing or wrong value."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from llm_ingestion_workers.config import Settings

PROD: dict[str, Any] = {
    "environment": "prod",
    "worker_role": "ingest",
    "temporal_address": "temporal:7233",
    "temporal_namespace": "llm-ingestion-prod",
    "temporal_tls_cert_path": "/tls/tls.crt",
    "temporal_tls_key_path": "/tls/tls.key",
    "payload_codec_key_id": "k1",
    "payload_codec_key_path": "/codec/key",
}
LOCAL = {"environment": "local", "worker_role": "ingest", "temporal_address": "localhost:7233"}


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Settings read the process environment; a developer's shell must not leak in."""
    import os

    for key in list(os.environ):
        if key.upper() in {f.upper() for f in Settings.model_fields} | {"APP_ENV", "ENVIRONMENT"}:
            monkeypatch.delenv(key)


def make(**kw: Any) -> Settings:
    return Settings(_env_file=None, **kw)  # type: ignore[call-arg]


def test_local_needs_only_role_and_address() -> None:
    s = make(**LOCAL)
    assert s.work_slots == 1
    assert s.queues.work == "llm-ingestion"
    assert s.queues.control == "llm-ingestion-control"
    assert s.queues.deployment == "llm-ingestion-workers-ingest"
    assert s.pg_bouncer_mode == "true"


def test_erase_role_derives_its_queues_and_slots() -> None:
    s = make(**{**LOCAL, "worker_role": "erase"})
    assert (s.queues.work, s.queues.control) == (
        "llm-ingestion-erase",
        "llm-ingestion-erase-control",
    )
    assert s.work_slots == 20


def test_prod_with_everything_starts() -> None:
    assert make(**PROD).temporal_namespace == "llm-ingestion-prod"


@pytest.mark.parametrize("missing", ["worker_role", "temporal_address"])
def test_always_required(missing: str) -> None:
    kw = {k: v for k, v in LOCAL.items() if k != missing}
    with pytest.raises(ValidationError, match=missing):
        make(**kw)


@pytest.mark.parametrize(
    "missing",
    [
        "temporal_namespace",
        "temporal_tls_cert_path",
        "temporal_tls_key_path",
        "payload_codec_key_id",
        "payload_codec_key_path",
    ],
)
def test_required_outside_local(missing: str) -> None:
    kw = {k: v for k, v in PROD.items() if k != missing}
    with pytest.raises(ValidationError, match=missing.upper()):
        make(**kw)


def test_unset_environment_counts_as_outside_local() -> None:
    kw = {k: v for k, v in PROD.items() if k != "environment" and k != "temporal_namespace"}
    with pytest.raises(ValidationError, match="TEMPORAL_NAMESPACE"):
        make(**kw)


@pytest.mark.parametrize("env", ["local", "dev", "test"])
def test_local_environments_may_leave_them_unset(env: str) -> None:
    make(**{**LOCAL, "environment": env})


def test_all_missing_values_are_named_at_once() -> None:
    with pytest.raises(ValidationError) as e:
        make(environment="prod", worker_role="ingest", temporal_address="t:1")
    for name in ("TEMPORAL_NAMESPACE", "PAYLOAD_CODEC_KEY_PATH", "TEMPORAL_TLS_CERT_PATH"):
        assert name in str(e.value)


def test_unknown_role_is_refused() -> None:
    with pytest.raises(ValidationError, match="worker_role"):
        make(**{**LOCAL, "worker_role": "both"})


def test_ingest_must_have_one_slot() -> None:
    with pytest.raises(ValidationError, match="must be 1"):
        make(**LOCAL, max_concurrent_activities=2)
    assert make(**LOCAL, max_concurrent_activities=1).work_slots == 1
    assert make(**{**LOCAL, "worker_role": "erase"}, max_concurrent_activities=5).work_slots == 5


@pytest.mark.parametrize(
    "name",
    [
        "max_concurrent_activities",
        "max_concurrent_control_activities",
        "max_concurrent_workflow_tasks",
        "worker_shutdown_grace_seconds",
    ],
)
def test_numbers_must_be_positive(name: str) -> None:
    with pytest.raises(ValidationError, match=name):
        make(**LOCAL, **{name: 0})


@pytest.mark.parametrize("value", ["false", "True", "1", ""])
def test_pg_bouncer_mode_is_exactly_true(value: str) -> None:
    with pytest.raises(ValidationError, match="pg_bouncer_mode"):
        make(**LOCAL, pg_bouncer_mode=value)


@pytest.mark.parametrize(
    ("role", "setting", "value"),
    [
        ("erase", "openbao_addr", "https://keys"),
        ("erase", "openbao_ca_file", "/etc/ca.pem"),
        ("erase", "openbao_auth_role", "ingestion-decrypt"),
        ("erase", "openbao_token_file", "/run/token"),
        ("ingest", "iam_base_url", "https://iam"),
        ("ingest", "ledger_bucket", "ledger"),
    ],
)
def test_refuses_the_other_roles_credential(role: str, setting: str, value: str) -> None:
    with pytest.raises(ValidationError, match=setting.upper()) as e:
        make(**{**LOCAL, "worker_role": role, setting: value})
    assert value not in str(e.value), "the value of a credential never appears in the error"


def test_own_roles_credentials_are_accepted() -> None:
    make(**LOCAL, openbao_addr="https://k", openbao_auth_role="r", openbao_ca_file="/ca")
    make(**{**LOCAL, "worker_role": "erase"}, iam_base_url="https://i", ledger_bucket="l")


def test_secrets_do_not_print() -> None:
    s = make(**LOCAL, database_url="postgresql://u:pw@h/db")
    assert "pw@" not in repr(s)


def test_the_environment_variables_are_the_names_of_the_lld(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WORKER_ROLE", "erase")
    monkeypatch.setenv("TEMPORAL_ADDRESS", "t:7233")
    monkeypatch.setenv("APP_ENV", "dev")
    monkeypatch.setenv("MAX_CONCURRENT_CONTROL_ACTIVITIES", "3")
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert (s.worker_role, s.max_concurrent_control_activities, s.environment) == (
        "erase",
        3,
        "dev",
    )


def test_the_tracing_endpoint_is_the_otel_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    assert make(**LOCAL).otel_exporter_otlp_endpoint is None
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel:4317")
    assert make(**LOCAL).otel_exporter_otlp_endpoint == "http://otel:4317"
