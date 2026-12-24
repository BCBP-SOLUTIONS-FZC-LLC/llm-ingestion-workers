"""W2.3, W3.1, W4.1, W2.1, W5.2: the ``parse``, ``chunk`` and ``embed_store`` wrappers on the real
engine, on real documents, in the SDK's own activity context.

Real: Postgres 19 with row security (the worker role behind PgBouncer), the engine built by
``bootstrap.build``, the stack's OpenBao (a tenant key; objects sealed by Platform's own library;
the engine decrypts with a decrypt-only token), the real parser sandbox, the Ingestion Service's
public test documents. floci (Built only, never Proven) is the source and working bucket. R&G is a
closed port, so nothing here can reach the owner's service; the Gateway is not set, so the scanned
lane has no OCR route (the engine holds ``ocr_unavailable``, which is its real answer).

Not here: a real tender document, Tender's own object format (T35), a real S3 or key service, real
OCR (W7), and the store itself: ``embed_store`` refuses a chunk set no ``enrich`` has enriched
(the Domain Profile Service is not built), so only its refusals can be run.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from llm_ingestion_workers.activities.engine_api import EngineApi
from llm_ingestion_workers.activities.ingest import IngestActivities
from llm_ingestion_workers.types import Outcome
from tests.integration.stack import WORKING_BUCKET, act, stack_is_up
from tests.integration.support_source import (
    CORE,
    DOCX,
    PDF,
    Rig,
    ingest_rig,
    make_tenant_key,
)

pytestmark = pytest.mark.integration
CORRUPT = "07-corrupt/mid-tier-buyer-guidance.truncated.pdf"
PROTECTED = "06-password-protected/mid-tier-buyer-guidance-pages-1-3.protected.pdf"
SCAN = "04-scanned-pdf/hallett-frame-houses-1881.scan-pages-13-20.image-only.pdf"
BIG_PDF = "01-born-digital-pdf-with-tables/mid-tier-contract-buyer-guidance-v1.3B.pdf"


GATEWAY_DOWN = "http://127.0.0.1:1"  # the engine builds its embed client; no call reaches a Gateway


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def embed_rig(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[Rig]:
    """The same engine with an ``embed`` route configured, to a closed port: ``embed_store`` needs
    the route to start and every refusal below happens before it would call anything."""
    if not await stack_is_up():
        pytest.skip(
            "the stack ingestion-dev is not running (make stack-up in the Ingestion Service)"
        )
    async with ingest_rig(tmp_path_factory.mktemp("embed-rig"), gateway_base_url=GATEWAY_DOWN) as r:
        yield r


@pytest_asyncio.fixture(scope="module", loop_scope="session")
async def rig(tmp_path_factory: pytest.TempPathFactory) -> AsyncIterator[Rig]:
    if not await stack_is_up():
        pytest.skip(
            "the stack ingestion-dev is not running (make stack-up in the Ingestion Service)"
        )
    async with ingest_rig(tmp_path_factory.mktemp("ingest-rig")) as r:
        yield r


def acts(rig: Rig) -> IngestActivities:
    return IngestActivities(EngineApi(rig.stack.engine.context), heartbeat_every_s=0.2)


async def objects(rig: Rig, tenant: uuid.UUID, version: uuid.UUID) -> list[str]:
    assert rig.stack.s3 is not None
    found = await rig.stack.s3.list_versions(WORKING_BUCKET, f"{tenant}/ingestion/{version}/")
    return sorted({v.key for v in found})  # the bucket is versioned: a rewrite is one more version


async def test_parse_then_chunk_hand_back_counts_and_keys_and_write_two_objects(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx")
    t, ids = str(d.tenant), (str(d.tenant), str(v))
    a, env, beats = acts(rig), ActivityEnvironment(), []
    env.on_heartbeat = lambda *details: beats.append(details)

    p = await env.run(a.parse, *ids, "trace-1")
    assert p.kind == "ok" and p.ref.startswith(f"{t}/ingestion/{v}/ir/")
    assert p.counts == {
        "pages": 1, "pages_needs_review": 0, "ocr_pages": 0, "ocr_calls": 0, "cache_hits": 0,
    }  # fmt: skip
    again = await act(a.parse, *ids, "trace-1")
    assert again.ref == p.ref, "the IR is content-addressed: a repeat names the same object"

    c = await act(a.chunk, *ids, p.ref, "trace-1")
    assert (
        c.kind == "ok"
        and c.ref.startswith(f"{t}/ingestion/{v}/chunks/")
        and c.counts["chunks"] > 50
    )
    assert (await act(a.chunk, *ids, p.ref, "trace-1")) == c, "CH-8: the same IR, the same set"
    assert await objects(rig, d.tenant, v) == sorted([p.ref, c.ref])
    assert await rig.stack.state(d, v) == "parsing", "parse and chunk move no state"
    # the heartbeat details of every beat are small integers under plain names, never text
    assert beats and all(
        isinstance(x, dict) and all(type(n) is int for n in x.values()) for b in beats for x in b
    )


@pytest.mark.parametrize(
    ("rel", "media", "ext", "reason", "cause"),
    [
        (CORRUPT, PDF, "pdf", "stage_failure", "corrupt_file"),
        (PROTECTED, PDF, "pdf", "stage_failure", "password_protected"),
    ],
)
async def test_a_bad_file_is_a_quarantine_the_engine_has_already_written(
    rig: Rig, rel: str, media: str, ext: str, reason: str, cause: str
) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(rel), media, ext)
    out = await act(acts(rig).parse, str(d.tenant), str(v), "trace-2")
    assert (out.kind, out.code, out.stage) == ("quarantine", reason, "parse")
    assert await rig.stack.quarantine_row(d, v) == (reason, "parse", cause)
    assert await rig.stack.state(d, v) == "quarantined"
    assert await objects(rig, d.tenant, v) == [], "no IR was written"
    assert await rig.stack.events(v, "DocumentQuarantined") == 1


async def test_a_hash_that_is_not_the_events_is_an_integrity_quarantine_with_no_ir(
    rig: Rig,
) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx", sha256="ab" * 32)
    out = await act(acts(rig).parse, str(d.tenant), str(v), "trace-3")
    assert (out.kind, out.code, out.stage) == ("quarantine", "input_contract_violation", "parse")
    assert (await rig.stack.quarantine_row(d, v))[2] == "plaintext_hash_mismatch"
    assert await objects(rig, d.tenant, v) == []


async def test_a_scan_with_no_ocr_route_is_a_hold_not_a_failed_page(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(SCAN), PDF, "pdf")
    out = await act(acts(rig).parse, str(d.tenant), str(v), "trace-4")
    assert (out.kind, out.code) == ("hold", "ocr_unavailable")
    assert await rig.stack.state(d, v) == "parsing" and await objects(rig, d.tenant, v) == []


async def test_a_version_not_in_play_is_gone_and_one_that_is_not_parsing_is_a_defect(
    rig: Rig,
) -> None:
    d = await rig.stack.doc()
    a = acts(rig)
    assert (await act(a.parse, str(d.tenant), str(uuid.uuid4()), "")).kind == "gone"
    done = await rig.stack.version(d, 90, "indexed")
    assert (await act(a.parse, str(d.tenant), str(done), "")).kind == "gone"
    fresh = await rig.stack.version(d, 91, "received", placed=False)
    with pytest.raises(ApplicationError) as e:  # the engine's ValueError: the workflow's bug
        await act(a.parse, str(d.tenant), str(fresh), "")
    assert e.value.type == "Unclassified" and "received" not in str(e.value)


async def test_a_chunk_asked_for_another_versions_or_tenants_key_never_reaches_the_engine(
    rig: Rig,
) -> None:
    """W4.2, part: the wrapper checks the key names this tenant and this version before the call;
    the engine checks the same prefix again (its own test). Nothing is read, nothing is written."""
    mine, other = await rig.stack.doc(), await rig.stack.doc()
    v = await rig.add(mine, rig.document(CORE), DOCX, "docx")
    w = await rig.add(other, rig.document(CORE), DOCX, "docx")
    a = acts(rig)
    theirs = await act(a.parse, str(other.tenant), str(w), "")
    for ref in (theirs.ref, theirs.ref.replace(str(w), str(v)), "../" + theirs.ref):
        with pytest.raises(ApplicationError) as e:
            await act(a.chunk, str(mine.tenant), str(v), ref, "")
        assert e.value.type == "Unclassified"
    # and the other tenant's version through my tenant's id: row security says it is not there
    assert (await act(a.parse, str(mine.tenant), str(w), "")).kind == "gone"
    assert await objects(rig, mine.tenant, v) == [], "nothing of mine was written"
    assert len(await objects(rig, other.tenant, w)) == 1, "theirs holds only its own IR"


async def test_a_credential_the_key_service_refuses_is_the_exempt_hold(
    tmp_path: Path, rig: Rig
) -> None:
    """W5.2: a real token that OpenBao accepts and a policy that grants nothing on transit: the
    key service answers ``403`` and the engine holds ``key_access_denied`` (never a quarantine)."""
    async with ingest_rig(tmp_path, token="refused") as refused:
        d = await refused.stack.doc()
        v = await refused.add(d, refused.document(CORE), DOCX, "docx")
        out = await act(acts(refused).parse, str(d.tenant), str(v), "trace-5")
        assert (out.kind, out.code) == ("hold", "key_access_denied")
        assert await refused.stack.state(d, v) == "parsing"
        assert await objects(refused, d.tenant, v) == []


async def test_a_tenant_key_that_is_gone_is_a_decrypt_quarantine_not_a_hold(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx")
    from tests.integration.support_source import bao

    name = f"transit/keys/tender-document-{d.tenant}"
    assert bao("POST", f"{name}/config", {"deletion_allowed": True}).status_code == 200
    assert bao("DELETE", name).status_code == 204
    out = await act(acts(rig).parse, str(d.tenant), str(v), "trace-6")
    assert (out.kind, out.code, out.stage) == ("quarantine", "stage_failure", "parse")
    assert (await rig.stack.quarantine_row(d, v))[2] == "source_decrypt_failed"
    assert make_tenant_key is not None


async def test_a_cancel_stops_parse_at_a_boundary_and_leaves_no_ir(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(BIG_PDF), PDF, "pdf")
    env = ActivityEnvironment()
    task = asyncio.ensure_future(env.run(acts(rig).parse, str(d.tenant), str(v), "trace-7"))
    await asyncio.sleep(0.5)
    env.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await objects(rig, d.tenant, v) == [], (
        "an upload half done is no upload: nothing is there"
    )
    assert await rig.stack.state(d, v) == "parsing"


async def test_a_worker_shutdown_stops_parse_and_the_attempt_is_retryable(rig: Rig) -> None:
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(BIG_PDF), PDF, "pdf")
    env = ActivityEnvironment()
    task = asyncio.ensure_future(env.run(acts(rig).parse, str(d.tenant), str(v), "trace-8"))
    await asyncio.sleep(0.5)
    env.worker_shutdown()
    with pytest.raises(ApplicationError) as e:
        await task
    assert e.value.type == "Interrupted" and not e.value.non_retryable
    assert await objects(rig, d.tenant, v) == []
    # the next attempt, on another pod, runs to the end
    again = await act(acts(rig).parse, str(d.tenant), str(v), "trace-8")
    assert again.kind == "ok" and again.counts["pages"] > 10


async def test_embed_store_refuses_a_chunk_set_nothing_enriched_and_writes_nothing(
    embed_rig: Rig,
) -> None:
    """The engine's ``ValueError``: an unenriched set is a defect, never a hold or a quarantine, so
    a workflow that ran it would hold it for a day and then quarantine a good document. The
    wrapper's failure carries a fixed message, no text of the engine's."""
    from ingestion.engine import embed_store

    rig = embed_rig
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx")
    ids, a = (str(d.tenant), str(v)), acts(rig)
    c = await act(a.chunk, *ids, (await act(a.parse, *ids, "")).ref, "")
    with pytest.raises(ValueError, match="has not been enriched"):  # the engine's own reason
        await embed_store(rig.stack.engine.context, d.tenant, v, c.ref)
    with pytest.raises(ApplicationError) as e:  # and what the workflow's activity says of it
        await act(a.embed_store, *ids, c.ref, "")
    assert e.value.type == "Unclassified" and e.value.non_retryable is False
    assert "enrich" not in str(e.value) and not e.value.details
    assert (await rig.stack.rows(d, v), await rig.stack.points(d, v)) == (0, 0)
    assert await rig.stack.state(d, v) == "parsing"
    set_body = json.loads(await rig.stack.engine.context.objects.get(c.ref))  # type: ignore[union-attr,arg-type]
    assert "profile" not in set_body, "the set is what chunk wrote: enrich has not run"


async def test_an_outcome_is_a_plain_type_with_no_content(rig: Rig) -> None:
    """IWB-5: nothing a wrapper returns can hold document text; the IR and the set stay in S3."""
    d = await rig.stack.doc()
    v = await rig.add(d, rig.document(CORE), DOCX, "docx")
    a = acts(rig)
    p = await act(a.parse, str(d.tenant), str(v), "")
    c: Outcome = await act(a.chunk, str(d.tenant), str(v), p.ref, "")
    for out in (p, c):
        text = json.dumps(out.__dict__, default=str)
        assert "Definitions" not in text and len(text) < 600


async def test_a_key_service_that_does_not_answer_is_a_hold_not_a_bad_document(
    tmp_path: Path,
) -> None:
    """W2.1, W5.2: nothing listens on the address, so the library cannot reach the key service:
    ``key_service_unavailable`` (a hold, bounded by the liveness bound), never a quarantine."""
    async with ingest_rig(tmp_path, openbao_addr="http://127.0.0.1:1") as down:
        d = await down.stack.doc()
        v = await down.add(d, down.document(CORE), DOCX, "docx")
        out = await act(acts(down).parse, str(d.tenant), str(v), "trace-9")
        assert (out.kind, out.code) == ("hold", "key_service_unavailable")
        assert await down.stack.state(d, v) == "parsing" and await objects(down, d.tenant, v) == []


async def test_chunk_and_embed_store_hold_when_the_profile_catalogue_is_missing(
    tmp_path: Path,
) -> None:
    """The engine needs R&G's embedding profile and a token counter: without the catalogue the
    answer is ``profile_unavailable`` (AL-2), and ``embed_store`` says the same."""
    async with ingest_rig(
        tmp_path, embedding_profiles_file=None, gateway_base_url=GATEWAY_DOWN
    ) as bare:
        d = await bare.stack.doc()
        v = await bare.add(d, bare.document(CORE), DOCX, "docx")
        ids, a = (str(d.tenant), str(v)), acts(bare)
        p = await act(a.parse, *ids, "")
        c = await act(a.chunk, *ids, p.ref, "")
        assert (c.kind, c.code) == ("hold", "profile_unavailable")
        e = await act(a.embed_store, *ids, p.ref.replace("/ir/", "/chunks/"), "")
        assert (e.kind, e.code) == ("hold", "profile_unavailable")


async def test_embed_store_with_no_batch_size_is_a_defect_the_engine_refuses_to_guess(
    tmp_path: Path,
) -> None:
    """``EMBED_BATCH_SIZE`` is required: no limit is stated (Ingestion Service OQ-129)."""
    from ingestion.engine import embed_store

    async with ingest_rig(
        tmp_path, embed_batch_size=None, gateway_base_url=GATEWAY_DOWN
    ) as nobatch:
        d = await nobatch.stack.doc()
        v = await nobatch.add(d, nobatch.document(CORE), DOCX, "docx")
        key = f"{d.tenant}/ingestion/{v}/chunks/{'0' * 64}.json"
        with pytest.raises(ValueError, match="EMBED_BATCH_SIZE"):
            await embed_store(nobatch.stack.engine.context, d.tenant, v, key)
        with pytest.raises(ApplicationError) as e:
            await act(acts(nobatch).embed_store, str(d.tenant), str(v), key, "")
        assert e.value.type == "Unclassified"
