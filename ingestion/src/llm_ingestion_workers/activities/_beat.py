"""The heartbeat and the stop token of an activity (LLD 7.1, IWA-3, IWA-4, IWB-8, EA-9).

Temporal learns of a cancellation only in the answer to a heartbeat, so an activity that does not
heartbeat is neither seen as alive nor told to stop. Two helpers, both beating every third of the
heartbeat timeout for the life of the call, whatever the engine is doing:

* ``pumping`` for an engine function that has no heartbeat port (a short cleanup);
* ``stoppable`` for a long one: it also hands the engine the port and the stop token. A
  cancellation or a worker shutdown (``SIGTERM`` ends in one, see ``worker.run``) sets the token
  and the engine ends at its next boundary; the activity waits for that instead of dropping the
  call in the middle of a write.

A heartbeat carries counts only (IWA-2): anything that is not a small integer under a plain name
is dropped here, so no engine mistake can put text into a history.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable, Mapping

from temporalio import activity

from llm_ingestion_workers.activities.engine_api import (
    Cancelled,
    HeartbeatPort,
    Interrupted,
    StopToken,
)
from llm_ingestion_workers.tuning import ACTIVITY_POLICIES

BEATS_PER_TIMEOUT = 3


def interval_of(name: str) -> float:
    """A third of the activity's heartbeat timeout in ``tuning`` (LLD 5.6)."""
    timeout = ACTIVITY_POLICIES[name].heartbeat_s
    if not timeout:
        raise ValueError(f"{name} has no heartbeat timeout")
    return timeout / BEATS_PER_TIMEOUT


def counts_only(details: Mapping[str, object]) -> dict[str, int]:
    """Keep the integer values under identifier names (``bool`` is not a count)."""
    return {k: v for k, v in details.items() if k.isidentifier() and type(v) is int}


class Beat:
    """The state of one run: the latest counts, and whether the engine must stop."""

    def __init__(self) -> None:
        self.counts: dict[str, int] = {}
        self.stopping = False
        self.shutdown = False  # the stop came from the worker shutting down, not from a cancel

    def port(self, details: Mapping[str, int]) -> None:
        """The engine's heartbeat port: remember the counts and send them now."""
        self.counts = counts_only(details)
        activity.heartbeat(self.counts)

    def stop(self) -> bool:
        """The engine's stop token."""
        return self.stopping

    async def pump(self, every_s: float) -> None:
        """Beat now and then every ``every_s`` with the latest counts, until cancelled."""
        while True:
            activity.heartbeat(self.counts)
            await asyncio.sleep(every_s)

    async def watch_shutdown(self) -> None:
        """Set the token when the worker starts to shut down (``SIGTERM``)."""
        await activity.wait_for_worker_shutdown()
        self.shutdown = self.stopping = True


async def _end(*tasks: asyncio.Task[None]) -> None:
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def pumping[T](call: Callable[[], Awaitable[T]], every_s: float) -> T:
    """Run ``call`` with the background heartbeat; a cancellation reaches it as it is."""
    beat = Beat()
    pump = asyncio.create_task(beat.pump(every_s))
    try:
        return await call()
    finally:
        await _end(pump)


async def stoppable[T](
    call: Callable[[HeartbeatPort, StopToken], Awaitable[T]], every_s: float
) -> T:
    """Run a long engine call with the heartbeat port, the stop token and the background beat.

    On cancellation the token is set and the call is awaited to its boundary, then
    ``CancelledError`` is raised whatever the engine answered (an ``Interrupted`` after a cancel
    is the cancel, not a retry). On worker shutdown the token is set and the engine's
    ``Interrupted`` goes to the guard, which makes it a retryable failure; the engine's
    ``Cancelled`` (``embed_store`` raises it for every stop) becomes ``Interrupted`` here too.
    """
    beat = Beat()
    helpers = [
        asyncio.create_task(beat.pump(every_s)),
        asyncio.create_task(beat.watch_shutdown()),
    ]
    work = asyncio.ensure_future(call(beat.port, beat.stop))
    cancelled = False
    try:
        while True:
            try:
                out = await asyncio.shield(work)
            except asyncio.CancelledError:
                if work.done():
                    raise
                beat.stopping = cancelled = True  # wait for the boundary, do not drop the call
            except BaseException as e:
                if cancelled:
                    raise asyncio.CancelledError from None
                if isinstance(e, Cancelled) and beat.shutdown:
                    # ``embed_store`` answers any stop with ``Cancelled``; a shutdown is not a
                    # cancel, so the attempt must be retried on another pod, not end the workflow.
                    raise Interrupted from None
                raise
            else:
                break
        if cancelled:
            raise asyncio.CancelledError
        return out
    finally:
        await _end(*helpers)
        if not work.done():  # only on an exit that skipped the wait above
            work.cancel()
            with contextlib.suppress(BaseException):
                await work
