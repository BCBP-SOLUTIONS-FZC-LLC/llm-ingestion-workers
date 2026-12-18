"""Which quarantine triple a bound or a timeout writes (LLD 8.1 IWH-3, IWH-5, IWH-6).

Every triple is one the engine's registry accepts at that stage (Ingestion Service LLD 22.2);
an unaccepted triple would be stored as ``stage_failure`` / ``unclassified`` and alert.
"""

from __future__ import annotations

# The engine's stage name for each step.
STAGE_OF = {
    "resolve_collection": "intake",
    "intake_checks": "intake",
    "parse": "parse",
    "chunk": "chunk",
    "enrich": "chunk",
    "embed_store": "embed",
}
# Holds that never reach the liveness bound; they alert instead (IWH-4). ``admission`` is on the
# list because LLD 8.2 says so; the admit loop never records it as a step hold.
EXEMPT_HOLDS = frozenset(
    {"collection_frozen", "key_access_denied", "tenant_collection_unresolved", "admission"}
)
STORE_HOLDS = frozenset({"qdrant_unavailable", "database_unavailable", "scope_store_unavailable"})

Triple = tuple[str, str, str]  # reason, stage, cause


def timeout_triple(step: str) -> Triple:
    """Every attempt timed out (IWH-5)."""
    if step == "parse":
        return ("parse_timeout", "parse", "stage_timeout")
    return ("stage_failure", STAGE_OF[step], "stage_timeout")


def bound_triple(step: str) -> Triple:
    """The workflow's active bound passed (IWH-6)."""
    if step == "parse":
        return ("parse_timeout", "parse", "workflow_timeout")
    return ("stage_failure", STAGE_OF[step], "stage_timeout")


def liveness_triple(step: str, hold_code: str) -> Triple:
    """A non-exempt hold outlived the liveness bound (IWH-3)."""
    if step == "embed_store":
        if hold_code in STORE_HOLDS:
            return ("store_failure", "store", "retry_exhausted")
        return ("embed_failure", "embed", "retry_exhausted")
    return ("stage_failure", STAGE_OF[step], "hold_timeout")
