"""Validated settings (LLD 15): read once at start; a bad value stops the process.

Queue and deployment names are derived from ``WORKER_ROLE``, never configured one by one (IWS-12
for the credential rule). The engine reads its own settings from the same environment.
"""

from __future__ import annotations

from typing import Literal

from fastapicommon.config import PlatformSettings
from pydantic import PositiveInt, SecretStr, model_validator
from pydantic_settings import SettingsConfigDict

from llm_ingestion_workers.queues import Role, RoleQueues, queues_for_role
from llm_ingestion_workers.tuning import LONGEST_NON_PARSE_HEARTBEAT_SECONDS

LOCAL_ENVIRONMENTS = ("local", "dev", "test")
REQUIRED_OUTSIDE_LOCAL = (
    "temporal_namespace",
    "temporal_tls_cert_path",
    "temporal_tls_key_path",
    "payload_codec_key_id",
    "payload_codec_key_path",
)
# What a pod of one role must not hold (IWS-12): the other role's credentials and addresses.
FOREIGN_SETTINGS: dict[Role, tuple[str, ...]] = {
    "erase": ("openbao_addr", "openbao_ca_file", "openbao_auth_role", "openbao_token_file"),
    "ingest": ("iam_base_url", "ledger_bucket"),
}
# Slots on the work queue: one parse per pod on ingest (ING WK-5), many short deletes on erase.
DEFAULT_WORK_SLOTS: dict[Role, int] = {"ingest": 1, "erase": 20}


class Settings(PlatformSettings):
    """All configuration of a worker pod. Workflow numbers are code in ``tuning.py``, not here."""

    # A validation error quotes its input; with this a secret never reaches the log.
    model_config = SettingsConfigDict(hide_input_in_errors=True)

    app_name: str = "llm-ingestion-workers"
    observability_domain: str = "llm"
    otel_exporter_otlp_endpoint: str | None = None  # tracing is off where this is unset (LLD 14.3)

    worker_role: Role
    temporal_address: str
    temporal_namespace: str | None = None
    temporal_tls_cert_path: str | None = None
    temporal_tls_key_path: str | None = None
    build_id: str = "dev"  # the image tag; carries the engine tag (IWV-5)

    max_concurrent_activities: PositiveInt | None = None  # default by role, see below
    max_concurrent_control_activities: PositiveInt = 8
    max_concurrent_workflow_tasks: PositiveInt = 16
    worker_shutdown_grace_seconds: PositiveInt = 300

    payload_codec_key_id: str | None = None
    payload_codec_key_path: str | None = None

    database_url: SecretStr | None = None
    # A string on purpose: pgcommon reads booleans leniently, we require exactly "true" (ING RLS-3).
    pg_bouncer_mode: Literal["true"] = "true"
    qdrant_url: str | None = None
    s3_bucket: str | None = None
    ledger_bucket: str | None = None  # erase role only
    valkey_url: str | None = None
    rg_base_url: str | None = None
    gateway_base_url: str | None = None
    domain_profile_base_url: str | None = None
    # The key service is OpenBao's transit, read through Platform's library (engine 0.4.0); the
    # names are the library's and the engine's own. The ingest role only (IWS-12). The transit
    # mount and key template have defaults in the engine and are not credentials, so they are not
    # mirrored here.
    openbao_addr: str | None = None
    openbao_ca_file: str | None = None
    openbao_auth_role: str | None = None
    openbao_token_file: str | None = None  # local only: the library refuses it elsewhere
    iam_base_url: str | None = None  # erase role only

    @property
    def queues(self) -> RoleQueues:
        """The queues, workflows and activities of this pod's role."""
        return queues_for_role(self.worker_role)

    @property
    def work_slots(self) -> int:
        """Work queue slots: the setting, else the role's default."""
        return self.max_concurrent_activities or DEFAULT_WORK_SLOTS[self.worker_role]

    @model_validator(mode="after")
    def _required_outside_local(self) -> Settings:
        if self.environment in LOCAL_ENVIRONMENTS:
            return self
        missing = [k.upper() for k in REQUIRED_OUTSIDE_LOCAL if not getattr(self, k)]
        if missing:
            raise ValueError(
                f"required settings missing (APP_ENV={self.environment!r}): {', '.join(missing)}"
            )
        return self

    @model_validator(mode="after")
    def _ingest_has_one_slot(self) -> Settings:
        if self.worker_role == "ingest" and self.work_slots != 1:
            raise ValueError(
                "MAX_CONCURRENT_ACTIVITIES must be 1 for WORKER_ROLE=ingest (ING WK-5)"
            )
        return self

    @model_validator(mode="after")
    def _grace_outlasts_a_heartbeat(self) -> Settings:
        """A stopping activity is heard at its next heartbeat; the grace must reach it (LLD 15)."""
        if self.worker_shutdown_grace_seconds <= LONGEST_NON_PARSE_HEARTBEAT_SECONDS:
            raise ValueError(
                "WORKER_SHUTDOWN_GRACE_SECONDS must exceed the longest non-parse heartbeat "
                f"timeout ({LONGEST_NON_PARSE_HEARTBEAT_SECONDS} s)"
            )
        return self

    @model_validator(mode="after")
    def _no_foreign_credential(self) -> Settings:
        """IWS-12: names the setting, never its value."""
        held = [k.upper() for k in FOREIGN_SETTINGS[self.worker_role] if getattr(self, k)]
        if held:
            raise ValueError(
                f"WORKER_ROLE={self.worker_role} must not hold the other role's setting: "
                f"{', '.join(held)} (IWS-12)"
            )
        return self
