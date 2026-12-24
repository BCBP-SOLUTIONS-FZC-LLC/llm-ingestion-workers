"""Turns what the engine does into what a workflow can branch on, once (LLD 4.4, IWB-9, IWS-6).

An outcome the workflow must branch on is a normal result, so Temporal's retry never confuses a
hold with a crash. Every failure raised here has a fixed message, no ``details`` and no chain.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from fastapicommon.logging import get_logger
from temporalio.exceptions import ApplicationError, CancelledError

from llm_ingestion_workers.activities.engine_api import (
    Cancelled,
    Gone,
    Hold,
    Interrupted,
    Quarantine,
)
from llm_ingestion_workers.errors import (
    GONE_CODES,
    HOLD_REASONS,
    INTERRUPTED_TYPE,
    MESSAGES,
    QUARANTINE_REASONS,
    STAGES,
    UNCLASSIFIED_TYPE,
    closed,
)
from llm_ingestion_workers.types import Outcome

log = get_logger(__name__)


async def run_activity(call: Callable[[], Awaitable[Outcome]]) -> Outcome:
    """Run one engine call; return its ``Outcome``, or raise the one failure a retry should see."""
    try:
        return await call()
    except Hold as e:
        return Outcome(kind="hold", code=closed(e.reason, HOLD_REASONS))
    except Quarantine as e:
        return Outcome(
            kind="quarantine",
            code=closed(e.reason, QUARANTINE_REASONS),
            stage=closed(e.stage, STAGES),
        )
    except Gone as e:
        return Outcome(kind="gone", code=closed(str(e), GONE_CODES))
    except Cancelled:
        raise CancelledError("cancelled") from None
    except Interrupted:
        raise ApplicationError(
            MESSAGES[INTERRUPTED_TYPE], type=INTERRUPTED_TYPE, non_retryable=False
        ) from None
    except Exception as e:
        log.error("engine call failed", error_type=type(e).__name__)  # the type only (IWB-9)
        raise ApplicationError(
            MESSAGES[UNCLASSIFIED_TYPE], type=UNCLASSIFIED_TYPE, non_retryable=False
        ) from None
