"""A workflow for the codec proof. Its own module: the sandbox re-imports it, and the test file
imports ``cryptography`` (through the codec), which the sandbox cannot load."""

from __future__ import annotations

from dataclasses import dataclass

from temporalio import workflow
from temporalio.exceptions import ApplicationError

CANARY_FAIL = "CANARY-FAILURE-4c2e60"


@dataclass
class Box:
    text: str


@workflow.defn(name="CodecProbeWorkflow")
class Probe:
    @workflow.run
    async def run(self, box: Box, fail: bool) -> Box:
        if fail:
            raise ApplicationError(CANARY_FAIL, type="Probe", non_retryable=True)
        return Box(box.text[::-1])
