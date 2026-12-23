"""Helpers for the integration tests: a migrated throwaway database, the real engine, rows.

Built as the Ingestion Service's own tests build theirs (its ``tests/support_*``), which cannot be
imported here because this package is also called ``tests``. The engine comes from the real
``bootstrap.build`` as the worker role (``ing_activity_login`` behind PgBouncer). R&G's address is
a closed port unless a test asks for the real one, so nothing here can reach the owner's service.
"""

from __future__ import annotations

import contextlib
import importlib.util
import json
import os
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from ingestion.domain.chunks import Chunk
from ingestion.domain.collections import CollectionRef
from ingestion.domain.ledger import ledger_id
from ingestion.domain.lifecycle import State
from ingestion.engine.bootstrap import Engine, build
from ingestion.infrastructure.config import Settings
from ingestion.infrastructure.migrate import migrate
from ingestion.infrastructure.postgres.chunks import PgChunks
from ingestion.infrastructure.postgres.engine_repo import PgEngineQueries
from ingestion.infrastructure.postgres.versions import PgVersions
from ingestion.infrastructure.qdrant import QdrantIndex
from ingestion.infrastructure.storage.s3 import S3Store, open_s3
from qdrant_client import AsyncQdrantClient
from temporalio.testing import ActivityEnvironment
from valkey.asyncio import Valkey

# A checkout of the Ingestion Service. The engine is installed from its tag; this checkout only
# supplies scripts/rg_migrate.py, its own migrations/corpus (the wheel does not ship them) and R&G's
# migrations (.cache/rg-<sha>, made by `make rg-checkout` there) to build the throwaway databases.
SERVICE_DIR = Path(
    os.environ.get(
        "INGESTION_SERVICE_DIR", Path(__file__).resolve().parents[4] / "llm-ingestion-service"
    )
).resolve()
RG_DIR = Path(os.environ.get("RG_DIR", SERVICE_DIR / ".cache" / "rg-c0ca3be"))
ADMIN_DSN = os.environ.get(
    "MIGRATION_DATABASE_URL", "postgresql://ing_admin:devpassword@localhost:25435/llm_corpus"
)
BOUNCER = os.environ.get("ING_PGBOUNCER_PORT", "25536")
QDRANT = f"http://localhost:{os.environ.get('ING_QDRANT_REST_PORT', '26335')}"
CLOSED_PORT_RG = "http://127.0.0.1:1"
RG_URL = os.environ.get("RG_BASE_URL", "http://127.0.0.1:28080")
IAM_URL = os.environ.get("IAM_PEER_URL", "http://127.0.0.1:28181")  # IAM's real image, our compose
DIM = 8
# floci, the AWS emulator of the service's ``make floci-up``, stands in for Platform's S3 for Built
# only, never Proven (build tracker section 4b). The names are the service's own local ones.
FLOCI_PORT = int(os.environ.get("ING_FLOCI_PORT", "24566"))
FLOCI_URL = f"http://localhost:{FLOCI_PORT}"
REGION = "eu-west-1"
WORKING_BUCKET, SOURCE_BUCKET, LEDGER_BUCKET = (
    "ingestion-dev-objects",
    "ingestion-dev-source",
    "ingestion-dev-ledger",
)
VALKEY_URL = f"redis://localhost:{os.environ.get('ING_VALKEY_PORT', '26381')}"


def floci_is_up() -> bool:
    import socket

    try:
        with socket.create_connection(("localhost", FLOCI_PORT), timeout=1):
            return True
    except OSError:
        return False


def need_floci() -> None:
    """Skip, or fail when ``REQUIRE_FLOCI=1``, so a missing emulator cannot hide a gap."""
    if floci_is_up():
        return
    msg = f"floci is not running on {FLOCI_URL} (make floci-up in the Ingestion Service)"
    if os.environ.get("REQUIRE_FLOCI") == "1":
        pytest.fail(msg)
    pytest.skip(msg)


async def stack_is_up() -> bool:
    try:
        conn = await asyncpg.connect(ADMIN_DSN, timeout=3)
    except OSError, asyncpg.PostgresError, TimeoutError:
        return False
    await conn.close()
    return True


async def act(fn: Callable[..., Awaitable[Any]], *args: Any) -> Any:
    """Run one activity in the SDK's own activity context (heartbeats need one), no server."""
    return await ActivityEnvironment().run(fn, *args)


def _dsn(db: str, role: str | None) -> str:
    head, _, _ = ADMIN_DSN.rpartition("/")
    if role:
        scheme, _, rest = head.partition("://")
        head = f"{scheme}://{role}:devpassword@{rest.rpartition('@')[2]}"
    return f"{head}/{db}"


@dataclass
class Doc:
    """A placement of our own: a real Qdrant collection and shard key, no R&G."""

    tenant: uuid.UUID
    tender: uuid.UUID
    document: uuid.UUID
    collection: uuid.UUID
    physical: str
    shard: str
    generation: int = 1

    @property
    def ref(self) -> CollectionRef:
        return CollectionRef(
            self.tenant, self.tender, self.collection, self.physical, self.shard, self.generation
        )


@dataclass
class Stack:
    db_name: str
    engine: Engine
    qdrant: AsyncQdrantClient
    index: QdrantIndex
    collections: list[str] = field(default_factory=list)
    s3: S3Store | None = (
        None  # the test's own client on the working bucket (floci), to seed and read
    )
    valkey: Valkey | None = None

    async def connect(self, role: str | None = None) -> asyncpg.Connection:
        return await asyncpg.connect(_dsn(self.db_name, role))

    @contextlib.asynccontextmanager
    async def tenant_conn(
        self, tenant: uuid.UUID, role: str = "ing_app_login"
    ) -> AsyncIterator[asyncpg.Connection]:
        """One transaction with the tenant bound locally (RLS-1), as ``role``."""
        c = await self.connect(role)
        try:
            async with c.transaction():
                await c.execute("SELECT set_config('app.tenant_id', $1, true)", str(tenant))
                yield c
        finally:
            await c.close()

    async def doc(self) -> Doc:
        tenant = uuid.uuid4()
        d = Doc(
            tenant, uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), f"ing_wrk_{uuid.uuid4().hex[:12]}",
            f"s_{tenant.hex[:12]}",
        )  # fmt: skip
        await self.index.ensure_collection(d.physical, d.shard, DIM)
        self.collections.append(d.physical)
        return d

    async def version(
        self, d: Doc, n: int = 1, state: str = "parsing", placed: bool = True, **over: Any
    ) -> uuid.UUID:
        """Insert one version row as the service role, with or without its placement."""
        row: dict[str, Any] = {
            "document_version_id": uuid.uuid4(), "tenant_id": d.tenant, "tender_id": d.tender,
            "document_id": d.document, "version_number": n,
            "object_key": f"tenants/{d.tenant}/obj", "object_version_id": "v1",
            "wrapped_data_key": "k", "data_key_version": 1, "media_type": "application/pdf",
            "size_bytes": 10, "sha256": "0" * 64, "document_role": "specification",
            "role_confidence": 0.9, "role_set_by_person": False, "role_version": 1,
            "tender_restricted": False, "is_replacement": False, "state": state,
        }  # fmt: skip
        if placed:
            row |= {
                "collection_id": d.collection, "physical_collection": d.physical,
                "shard_key": d.shard, "knowledge_level": "TENDER", "index_generation": d.generation,
            }  # fmt: skip
        row |= over
        cols = ", ".join(row)
        marks = ", ".join(
            f"${i + 1}" + ("::ingestion.version_state" if c == "state" else "")
            for i, c in enumerate(row)
        )
        async with self.tenant_conn(d.tenant) as c:
            await c.execute(
                f"INSERT INTO ingestion.document_version ({cols}) VALUES ({marks})", *row.values()
            )
        return row["document_version_id"]  # type: ignore[no-any-return]

    def chunks(
        self, d: Doc, v: uuid.UUID, n: int, number: int = 1, text: str | None = None
    ) -> list[Chunk]:
        """``text`` replaces the chunk text and the title: the canary scan plants its string here."""
        return [
            Chunk(
                document_version_id=v, chunk_ordinal=i, index_generation=d.generation,
                collection_id=d.collection, tenant_id=d.tenant, tender_id=d.tender,
                document_id=d.document, document_version=number, knowledge_level="TENDER",
                language="en", script_direction="ltr", document_role="specification",
                document_title=text or "t.pdf", text=text or f"v{number} clause {i}", lane="text", parser_id="p",
                parser_version="1", chunker_version="1", embedding_model_version="m1",
                profile_version="1", profile_ingestion_version="1", language_config_version="1",
                vector=tuple(1.0 if j == i % DIM else 0.1 for j in range(DIM)),
            )
            for i in range(n)
        ]  # fmt: skip

    async def write_partial(
        self, d: Doc, v: uuid.UUID, n: int, number: int = 1, text: str | None = None
    ) -> None:
        """Hidden rows and hidden points, nothing committed: what a failed store leaves."""
        chunks = self.chunks(d, v, n, number, text)
        await self.engine.context.runner.run(
            d.tenant, lambda tx: PgChunks().replace_hidden(tx, chunks)
        )
        await self.index.upsert(d.physical, d.shard, chunks, is_current=False)

    async def make_indexed(
        self, d: Doc, v: uuid.UUID, n: int, number: int, text: str | None = None
    ) -> None:
        await self.write_partial(d, v, n, number, text)
        await self.engine.context.runner.run(
            d.tenant, lambda tx: PgVersions().move(tx, v, State.PARSING, State.INDEXED)
        )

    async def points(self, d: Doc, v: uuid.UUID) -> int:
        return await self.index.count_version(d.ref, v)

    async def rows(self, d: Doc, v: uuid.UUID) -> int:
        async with self.tenant_conn(d.tenant) as c:
            return int(
                await c.fetchval(
                    "SELECT count(*) FROM ingestion.chunk WHERE document_version_id=$1", v
                )
            )

    async def state(self, d: Doc, v: uuid.UUID) -> str:
        async with self.tenant_conn(d.tenant) as c:
            return str(
                await c.fetchval(
                    "SELECT state::text FROM ingestion.document_version "
                    "WHERE document_version_id=$1", v,
                )
            )  # fmt: skip

    async def quarantine_row(self, d: Doc, v: uuid.UUID) -> tuple[str, str, str | None]:
        """The stored triple: reason, stage and cause."""
        async with self.tenant_conn(d.tenant) as c:
            r = await c.fetchrow(
                "SELECT reason::text, stage_failed, cause FROM ingestion.quarantine "
                "WHERE document_version_id=$1", v,
            )  # fmt: skip
        return (r["reason"], r["stage_failed"], r["cause"])

    async def events(self, v: uuid.UUID, event_type: str) -> int:
        c = await self.connect()
        try:
            return int(
                await c.fetchval(
                    "SELECT count(*) FROM ingestion.outbox_events "
                    "WHERE event_type=$1 AND payload::text LIKE $2", event_type, f"%{v}%",
                )
            )  # fmt: skip
        finally:
            await c.close()

    async def save_placement(
        self, d: Doc, scope: str, target: uuid.UUID, generations: list[int] | None = None
    ) -> None:
        """The ledger row ``read_placement`` leaves, written with the engine's own repository call.

        R&G's C-I2 is the one input ``read_placement`` adds; the steps after it start from this
        row (the Ingestion Service's tests do the same).
        """
        body = json.dumps(
            {
                "tender_id": str(d.tender),
                "collections": [
                    {"collection_id": str(d.collection), "physical_collection": d.physical,
                     "shard_key": d.shard, "generations": generations or [d.generation]}
                ],
            }
        )  # fmt: skip
        await self.engine.context.runner.run(
            d.tenant,
            lambda tx: PgEngineQueries().save_placement(
                tx, d.tenant, scope, target, [d.collection], body
            ),
        )

    async def ledger(self, tenant: uuid.UUID, scope: str, target: uuid.UUID) -> dict[str, Any]:
        """Status and counts of the erase ledger row."""
        c = await self.connect()
        try:
            r = await c.fetchrow(
                "SELECT status::text AS status, counts::text AS counts "
                "FROM ingestion.erasure_ledger WHERE tenant_id=$1 "
                "AND scope=$2::ingestion.erasure_scope AND target_id=$3", tenant, scope, target,
            )  # fmt: skip
            return {"status": r["status"], "counts": json.loads(r["counts"])}
        finally:
            await c.close()

    async def put_object(self, key: str, body: bytes = b"intermediate") -> None:
        """One object in the working bucket (floci), as an intermediate of the ingest would be."""
        assert self.s3 is not None, "call need_floci() first"
        await self.s3.put(WORKING_BUCKET, key, body)

    async def objects(self, prefix: str) -> int:
        """Object versions and delete markers under ``prefix`` in the working bucket."""
        assert self.s3 is not None, "call need_floci() first"
        return len(await self.s3.list_versions(WORKING_BUCKET, prefix))

    async def put_cache(self, tenant: uuid.UUID, cache: str, discriminator: str) -> None:
        """One Valkey key shaped ``{tenant}:{cache}:{discriminator}`` (the service's convention)."""
        assert self.valkey is not None, "call need_floci() first"
        await self.valkey.set(f"{tenant}:{cache}:{discriminator}", "1", ex=600)

    async def caches(self, tenant: uuid.UUID) -> int:
        """Keys of the tenant still in Valkey."""
        assert self.valkey is not None, "call need_floci() first"
        return len([k async for k in self.valkey.scan_iter(match=f"{tenant}:*", count=500)])

    async def registry(self, tenant: uuid.UUID, status: str | None = None) -> str | None:
        """Set (when ``status`` is given) and read the tenant's ``tenant_registry`` status."""
        c = await self.connect()
        try:
            if status:
                await c.execute(
                    "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, $2) "
                    "ON CONFLICT (tenant_id) DO UPDATE SET status = EXCLUDED.status",
                    tenant, status,
                )  # fmt: skip
            r = await c.fetchval(
                "SELECT status::text FROM ingestion.tenant_registry WHERE tenant_id = $1", tenant
            )
            return None if r is None else str(r)
        finally:
            await c.close()

    async def purge_intent(self, tenant: uuid.UUID, left_s: int = 0) -> int:
        """What the consumer commits on ``TenantMembershipsPurged``: the registry flipped to
        `purging` and the tenant's ledger intent, started so that ``left_s`` seconds of the soak
        are left (the engine's gate counts the soak from this row, never from the caller).
        Returns the instant the soak ends, the ``not_before`` the consumer passes the workflow."""
        soak = self.engine.context.limits.tenant_purge_soak_s
        c = await self.connect()
        try:
            await c.execute(
                "INSERT INTO ingestion.tenant_registry (tenant_id, status) VALUES ($1, 'purging') "
                "ON CONFLICT (tenant_id) DO UPDATE SET status = 'purging'",
                tenant,
            )
            started = await c.fetchval(
                "INSERT INTO ingestion.erasure_ledger (ledger_id, tenant_id, scope, target_id, "
                "started_at) VALUES ($1, $2, 'tenant', $2, now() - make_interval(secs => $3)) "
                "ON CONFLICT (scope, target_id) DO UPDATE SET started_at = EXCLUDED.started_at "
                "RETURNING extract(epoch from started_at)",
                ledger_id("tenant", tenant), tenant, float(soak - left_s),
            )  # fmt: skip
        finally:
            await c.close()
        return int(started) + soak

    async def close(self) -> None:
        for name in self.collections:
            await self.qdrant.delete_collection(name)
        await self.qdrant.close()
        if self.s3 is not None:
            await self.s3.aclose()
        if self.valkey is not None:
            await self.valkey.aclose()
        await self.engine.aclose()
        admin = await asyncpg.connect(ADMIN_DSN)
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{self.db_name}" WITH (FORCE)')
        finally:
            await admin.close()


def _rg_apply() -> Any:
    spec = importlib.util.spec_from_file_location(
        "rg_migrate", SERVICE_DIR / "scripts/rg_migrate.py"
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.apply


async def open_stack(
    rg_url: str = CLOSED_PORT_RG,
    iam_url: str | None = None,
    *,
    extra: dict[str, Any] | None = None,
    environment: str = "test",
) -> Stack:
    """Create and migrate a database (R&G's migrations first, then ours), build the real engine.

    The engine gets the working bucket and the ledger bucket on floci and the stack's Valkey when
    floci is up, so ``delete_objects``, ``delete_caches`` and the four-way ``verify`` have what
    they need (a context without them raises ``ValueError``). Without floci the engine has no S3,
    and a test that needs it calls ``need_floci``. ``extra`` adds engine settings (the ingest
    stages' OpenBao address and token file, the profile catalogue, the embed batch size) and
    ``environment`` is ``local`` for the one that reads a token file (the library's rule).
    """
    name = "wrk_t_" + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(ADMIN_DSN)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    await _rg_apply()(_dsn(name, None), RG_DIR)
    await migrate(_dsn(name, None), SERVICE_DIR / "migrations" / "corpus")
    emulator: dict[str, Any] = {}
    if floci_is_up():
        for k, v in (("AWS_ACCESS_KEY_ID", "test"), ("AWS_SECRET_ACCESS_KEY", "test")):
            os.environ.setdefault(k, v)  # floci accepts any pair; never a real credential
        emulator = {
            "s3_endpoint_url": FLOCI_URL, "aws_region": REGION, "s3_bucket": WORKING_BUCKET,
            "source_bucket": SOURCE_BUCKET, "ledger_bucket": LEDGER_BUCKET,
            "valkey_url": VALKEY_URL,
        }  # fmt: skip
    settings = Settings(  # type: ignore[call-arg]
        _env_file=None,
        environment=environment,
        database_url=_dsn(name, "ing_activity_login").replace(":25435/", f":{BOUNCER}/"),
        qdrant_url=QDRANT,
        rg_base_url=rg_url,
        iam_base_url=iam_url,
        **emulator,
        **(extra or {}),
    )
    qd = AsyncQdrantClient(url=QDRANT, timeout=30)
    stack = Stack(name, await build(settings), qd, QdrantIndex(qd))
    if emulator:
        stack.s3 = await open_s3(settings)
        stack.valkey = Valkey.from_url(VALKEY_URL)
    return stack


__all__ = ["IAM_URL", "Doc", "Stack", "act", "need_floci", "open_stack", "stack_is_up"]
