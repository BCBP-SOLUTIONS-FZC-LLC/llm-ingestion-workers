"""Failure types, fixed messages and the closed code lists (LLD 4.4, IWB-9, IWS-6).

Workflows import this module too, so it is plain data. The lists are copies of the Ingestion
Service's closed lists (its LLD 22.2 and 22.3), which the workers may not import (IWB-1);
``test_closed_lists`` compares them with the engine's registry.
"""

from __future__ import annotations

import re

UNCLASSIFIED = "unclassified"

# ApplicationError types and their one fixed message each: never the engine's text (IWS-6).
TRANSIENT_TYPE = "Transient"
UNCLASSIFIED_TYPE = "Unclassified"
INTERRUPTED_TYPE = "Interrupted"
MESSAGES = {
    TRANSIENT_TYPE: "a dependency failed for one call",
    UNCLASSIFIED_TYPE: "the engine raised an error outside its contract",
    INTERRUPTED_TYPE: "the engine stopped at a boundary and asks for a new attempt",
}

QUARANTINE_REASONS = frozenset(
    {
        "unsupported_format", "size_exceeded", "virus_scan_failure", "out_of_taxonomy",
        "empty_extraction", "parse_timeout", "embed_failure", "store_failure",
        "collection_contract_violation", "collection_purging", "input_contract_violation",
        "limit_exceeded", "stage_failure",
    }
)  # fmt: skip
HOLD_REASONS = frozenset(
    {
        "collection_frozen", "tenant_collection_unresolved", "admission", "rg_unavailable",
        "scope_store_unavailable", "key_service_unavailable", "key_access_denied",
        "source_throttled", "ocr_unavailable", "gateway_quota", "residency_capacity",
        "profile_unavailable", "qdrant_unavailable", "database_unavailable",
        "dependency_paused", "retries_exhausted", UNCLASSIFIED,
    }
)  # fmt: skip
STAGES = frozenset({"intake", "parse", "chunk", "embed", "store"})
CAUSES = frozenset(
    {
        "legacy_format", "no_lane", "over_limit", "infected", "scan_inconclusive",
        "near_empty_yield", "zero_chunks", "stage_timeout", "workflow_timeout",
        "retry_exhausted", "model_version_mismatch", "invalid_vector", "token_limit_exceeded",
        "gateway_contract_violation", "db_rejection", "verify_shortfall", "unknown_409_code",
        "http_4xx", "unknown_status", "collection_slot_unavailable", "collection_not_provisioned",
        "malformed_placement", "unexpected_status", "role_absent", "version_key_conflict",
        "tenant_mismatch", "size_mismatch", "plaintext_hash_mismatch", "key_row_id_invalid",
        "page_cap", "decompressed_bytes", "expansion_ratio", "child_time", "child_memory",
        "corrupt_file", "password_protected", "source_unavailable", "source_decrypt_failed",
        "hold_timeout", "dlq_drained", UNCLASSIFIED,
    }
)  # fmt: skip
# What the engine's ``Gone`` carries: the row that ended, or why a request was refused. Not in
# the Ingestion Service LLD 22; taken from the engine's raise sites.
GONE_CODES = frozenset({"tenant", "version", "request", "deleted", "superseded"})


# The ``refuse`` codes of ``erase_should_proceed``: the engine's own, not in the Ingestion Service
# LLD 22 (``test_closed_lists`` reads them from the engine's ``iam_decision``).
REFUSE_CODES = frozenset({"iam_unreachable", "iam_denied", "iam_error", "iam_not_configured"})
# The one code a ``wait`` of ``erase_should_proceed`` carries (engine 0.4.0): the tenant soak, which
# the engine counts itself. IAM's ``wait`` has no code; only that one is counted toward the refusal.
SOAK_WAIT = "tenant_soak"


_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
# The shapes of the ids ``list_open_work`` returns (LLD 5.2, IWB-9): a cancel or a wait uses an id
# only if it fits one of these. Re-index runs share the ingest family; promotion is out of launch.
CANCEL_ID = re.compile(rf"ingest:{_UUID}:\d+|promotion:{_UUID}")
WAIT_ID = re.compile(rf"erase:(document_version|tender):{_UUID}")


def check_ref(ref: str, kind: str, tenant_id: str, version_id: str) -> str:
    """``ref`` if it is exactly ``{tenant}/ingestion/{version}/{kind}/{sha256}.json``, else raise.

    ``kind`` is ``ir`` or ``chunks`` (the working-bucket layout, Ingestion Service LLD 4.6).
    A key the engine returns, or one a workflow hands back, is used only if it names this tenant's
    and this version's own object (IWB-9); the engine checks the same prefix again.
    """
    shape = rf"{re.escape(tenant_id)}/ingestion/{re.escape(version_id)}/{kind}/[0-9a-f]{{64}}\.json"
    if not re.fullmatch(shape, ref):
        raise ValueError("an object key is outside the known shape")
    return ref


def closed(code: str | None, allowed: frozenset[str]) -> str:
    """The code if it is on the closed list, else ``unclassified`` (IWB-9)."""
    return code if code is not None and code in allowed else UNCLASSIFIED
