"""Names that are never changed (LLD 5.2, 5.5 IWV-2): workflow types and search attributes.

A new behaviour is a new name. ``test_names_and_order`` pins every one of them.
"""

from __future__ import annotations

INGEST_WORKFLOW = "IngestVersionWorkflow"
REINDEX_WORKFLOW = "ReindexVersionWorkflow"
ERASE_WORKFLOW = "EraseScopeWorkflow"
PROMOTION_WORKFLOW = "PromotionCopyWorkflow"

SEARCH_ATTRIBUTE_TENANT = "TenantId"
SEARCH_ATTRIBUTE_INGEST_KIND = "IngestKind"
SEARCH_ATTRIBUTE_HOLD_REASON = "HoldReason"
SEARCH_ATTRIBUTES = (
    SEARCH_ATTRIBUTE_TENANT,
    SEARCH_ATTRIBUTE_INGEST_KIND,
    SEARCH_ATTRIBUTE_HOLD_REASON,
)

# What a run ends with; the first line of history a person reads (LLD 6.1).
END_GONE = "gone"
END_NOT_MINE = "not_mine"
END_QUARANTINED = "quarantined"
END_RESOLVED = "resolved"  # the placement is stored; ``intake_checks`` (S-02) is not built
END_CHUNKED = (
    "chunked"  # parse and chunk are done; ``enrich``, which embed_store needs, is not built
)
END_INDEXED = "indexed"  # every step ran (reachable once ``intake_checks`` and ``enrich`` exist)
END_PLANNED = "planned"  # a re-index recorded before its steps were built (see patches.py)
# What an erase ends with (LLD 6.3): nothing is deleted unless it ends ``erased``.
END_ERASED = "erased"
END_ABANDONED = "abandoned"  # the gate says the erase is no longer wanted
END_REFUSED = "refused"  # the gate said no, the id is not the input's, or the scope is not built
END_HELD = "held"  # the gate says hold
