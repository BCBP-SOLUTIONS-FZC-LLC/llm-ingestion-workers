"""W0.7 on a real Temporal dev server: workflow input, result and failure are encrypted in history.

The stored history is read back raw (``fetch_history``): the canary is in none of its events, in
clear or base64, and the key id is. A control run with Temporal's default converter shows the same
canary in the clear, so the scan is not vacuous. Reading it back through the codec recovers it.
"""

from __future__ import annotations

import base64
import os
import re
from collections.abc import AsyncIterator

import pytest
from temporalio.client import Client, WorkflowFailureError
from temporalio.converter import DataConverter
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from llm_ingestion_workers.codec.failure import build_data_converter
from llm_ingestion_workers.codec.payload_codec import StaticKeyProvider
from tests.integration.codec_probe import CANARY_FAIL, Box, Probe

pytestmark = pytest.mark.integration

CANARY_IN = "CANARY-INPUT-7f3a91"
QUEUE = "codec-proof"


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    dest = os.environ.get("TEMPORAL_DOWNLOAD_DIR") or None
    async with await WorkflowEnvironment.start_local(download_dest_dir=dest) as e:
        yield e


def _with(env: WorkflowEnvironment, converter: DataConverter) -> Client:
    return Client(
        env.client.service_client, namespace=env.client.namespace, data_converter=converter
    )


def _seen(history_json: str, text: str) -> bool:
    """The text in clear, or inside any base64 string of the raw history (payload data is base64)."""
    if text in history_json:
        return True
    return any(
        text.encode() in _b64(v) for v in re.findall(r'"([A-Za-z0-9+/=]{8,})"', history_json)
    )


def _b64(value: str) -> bytes:
    try:
        return base64.b64decode(value, validate=True)
    except ValueError:
        return b""


async def _run(client: Client, wid: str, fail: bool) -> tuple[str, str]:
    async with Worker(client, task_queue=QUEUE, workflows=[Probe]):
        handle = await client.start_workflow(
            Probe.run, args=[Box(CANARY_IN), fail], id=wid, task_queue=QUEUE
        )
        if fail:
            with pytest.raises(WorkflowFailureError) as e:
                await handle.result()
            outcome = e.value.cause.message  # type: ignore[union-attr]
        else:
            outcome = (await handle.result()).text
        return (await handle.fetch_history()).to_json(), outcome


async def test_history_is_encrypted_and_the_run_still_works(env: WorkflowEnvironment) -> None:
    client = _with(env, build_data_converter(StaticKeyProvider({"k1": b"k" * 32}, "k1")))
    text, result = await _run(client, "codec-ok", fail=False)
    assert result == CANARY_IN[::-1]  # decoded by the same converter
    assert not _seen(text, CANARY_IN) and not _seen(text, CANARY_IN[::-1])
    # metadata values are base64 in the JSON form
    assert "encryption-key-id" in text
    assert base64.b64encode(b"binary/encrypted").decode() in text
    assert base64.b64encode(b"k1").decode() in text  # the key id, readable on purpose


async def test_failure_message_and_stack_are_encrypted_too(env: WorkflowEnvironment) -> None:
    client = _with(env, build_data_converter(StaticKeyProvider({"k1": b"k" * 32}, "k1")))
    text, message = await _run(client, "codec-fail", fail=True)
    assert message == CANARY_FAIL  # the client decodes the encoded attributes
    assert not _seen(text, CANARY_FAIL) and not _seen(text, CANARY_IN)
    assert "Encoded failure" in text  # IWS-7: the clear message field holds a constant


async def test_the_control_run_without_the_codec_shows_the_canary(env: WorkflowEnvironment) -> None:
    text, _ = await _run(_with(env, DataConverter.default), "codec-control", fail=True)
    assert _seen(text, CANARY_IN) and _seen(text, CANARY_FAIL)
