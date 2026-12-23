"""A real source object for the ingest stages: a tenant key in the stack's OpenBao, a document
sealed by Platform's own library into floci, a ``parsing`` version row that names it.

Built as the Ingestion Service's own ``tests/support_ingest.py`` builds it (that package cannot be
imported here: it is also called ``tests``). The cryptography is all ``platform-encryption``'s: the
write side (``envelope.anew_data_key``, ``AsyncWriter``) is used here, to make objects the way
Platform's format says they are made; the engine under test only decrypts. The key service is the
stack's OpenBao in dev mode. Its dev root token is the service's own compose setting: it is read at
run time from ``OPENBAO_DEV_ROOT_TOKEN`` or from the compose file, never written into this
repository. floci (Built only, never Proven) holds the source and working buckets.

The documents are the Ingestion Service's own public test documents (read only).
"""

from __future__ import annotations

import functools
import hashlib
import json
import os
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from ingestion.domain.embedding_profile import parse_profile
from ingestion.domain.key_context import TABLE
from platform_encryption import envelope, transit
from platform_encryption.keys import Binding, Purpose

from tests.integration.stack import SERVICE_DIR, SOURCE_BUCKET, Doc, Stack, need_floci, open_stack

OPENBAO_URL = f"http://127.0.0.1:{os.environ.get('ING_OPENBAO_PORT', '28200')}"
TEMPLATE = "tender-document-{tenant_id}"
DOCS = SERVICE_DIR / "docs" / "test-documents"
PROFILES = SERVICE_DIR / "tests" / "data" / "rg-embedding-profiles-c0ca3be.json"


@functools.cache
def profile_id() -> str:
    """The id of the first profile of R&G's catalogue file (read when first asked, not at import:
    a unit-only run has no checkout of the Ingestion Service to read it from)."""
    return parse_profile(json.loads(PROFILES.read_text())["profiles"][0]).profile_id


DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
CORE = "03-word-specification/mid-tier-core-terms-v1.3A.docx"
PDF = "application/pdf"


def root_token() -> str:
    """The stack's dev-mode root token, from the environment or the service's compose file."""
    if token := os.environ.get("OPENBAO_DEV_ROOT_TOKEN"):
        return token
    compose = (SERVICE_DIR / "docker-compose.yml").read_text()
    found = re.search(r"BAO_DEV_ROOT_TOKEN_ID:\s*(\S+)", compose)
    assert found, "the compose file names no dev root token: set OPENBAO_DEV_ROOT_TOKEN"
    return found.group(1)


def bao(method: str, path: str, body: dict[str, object] | None = None) -> httpx.Response:
    """One call to the dev OpenBao as its root: test set-up only, to a local address only."""
    return httpx.request(
        method, f"{OPENBAO_URL}/v1/{path}", json=body, headers={"X-Vault-Token": root_token()},
        timeout=10,
    )  # fmt: skip


def make_tenant_key(tenant: uuid.UUID) -> None:
    """Mount transit (400 once mounted) and create the tenant's derived ``aes256-gcm96`` key."""
    bao("POST", "sys/mounts/transit", {"type": "transit"})
    r = bao(
        "POST",
        f"transit/keys/{TEMPLATE.replace('{tenant_id}', str(tenant))}",
        {"type": "aes256-gcm96", "derived": True},
    )
    assert r.status_code in (200, 204), r.status_code


def token_file(directory: Path, policy: str, name: str) -> Path:
    """A file holding a token that carries only ``policy`` (never in a log or a repository)."""
    r = bao(
        "POST", "auth/token/create", {"policies": [policy], "ttl": "1h", "no_default_policy": True}
    )
    assert r.status_code == 200
    path = directory / name
    path.write_text(str(r.json()["auth"]["client_token"]))
    path.chmod(0o600)
    return path


def policy(name: str, rules: str) -> str:
    assert bao("PUT", f"sys/policies/acl/{name}", {"policy": rules}).status_code == 204
    return name


def policies() -> tuple[str, str]:
    """The two policies the tests' tokens carry, written to OpenBao when first asked (never at
    import): one that grants decrypt on the tenants' document keys, one that grants nothing on
    transit, so a real token OpenBao accepts is still refused a decrypt (``403``)."""
    return (
        policy(
            "wrk-test-decrypt-documents",
            'path "transit/decrypt/tender-document-*" { capabilities = ["update"] }',
        ),
        policy("wrk-test-no-transit", 'path "sys/health" { capabilities = ["read"] }'),
    )


def library_config(token: Path, **over: object) -> transit.Config:
    """A client configuration for the local stack (``environment='local'`` lets the library take
    ``http://`` and a token file; it refuses both anywhere else)."""
    values: dict[str, object] = {
        "addr": OPENBAO_URL, "mount": "transit", "key_templates": {Purpose.DOCUMENTS: TEMPLATE},
        "token_file": str(token), "environment": "local", "timeout": 5.0, "retries": 0,
    }  # fmt: skip
    return transit.Config(**(values | over))  # type: ignore[arg-type]


@dataclass(frozen=True)
class Sealed:
    """One object as Tender's side of the contract would announce it."""

    key: str
    body: bytes
    wrapped: str
    size: int
    sha256: str


async def seal(writer: transit.AsyncClient, plaintext: bytes, tenant: uuid.UUID) -> Sealed:
    """Seal ``plaintext`` under a fresh data key wrapped for the binding, parts in order."""
    row = uuid.uuid4()
    parts: list[bytes] = []

    async def sink(_number: int, sealed: bytes) -> None:
        parts.append(sealed)

    with await envelope.anew_data_key(writer, Binding(tenant, Purpose.DOCUMENTS, TABLE, row)) as k:
        async with envelope.AsyncWriter(k, sink, with_sha256=True) as w:
            await w.write(plaintext)
        digest, size = w.sum()
        wrapped = str(k.wrapped)
    assert size == len(plaintext) and digest == hashlib.sha256(plaintext).digest()
    return Sealed(f"tenants/{tenant}/documents/{row}", b"".join(parts), wrapped, size, digest.hex())


@dataclass
class Rig:
    """One engine that can read sources, and a way to add a source document for a tenant."""

    stack: Stack
    writer: transit.AsyncClient
    number: int = 0

    async def add(
        self, d: Doc, plaintext: bytes, media: str, ext: str, *, sha256: str | None = None,
        state: str = "parsing", **over: Any,
    ) -> uuid.UUID:  # fmt: skip
        """Seal ``plaintext``, upload it to the source bucket, insert a version row that names it.

        The row is what ``intake_checks`` would leave (placed, `parsing`): the engine has no
        ``intake_checks`` yet, so the seed is the row, written like every seed of this suite.
        """
        assert self.stack.s3 is not None, "call need_floci() first"
        make_tenant_key(d.tenant)
        sealed = await seal(self.writer, plaintext, d.tenant)
        vid = await self.stack.s3.put(SOURCE_BUCKET, sealed.key, sealed.body)
        self.number += 1
        return await self.stack.version(
            d, self.number, state, object_key=sealed.key, object_version_id=vid,
            wrapped_data_key=sealed.wrapped, size_bytes=sealed.size,
            sha256=sha256 or sealed.sha256, media_type=media, extension=ext,
            embedding_profile=profile_id(), **over,
        )  # fmt: skip

    def document(self, rel: str = CORE) -> bytes:
        return (DOCS / rel).read_bytes()


@asynccontextmanager
async def ingest_rig(tmp: Path, *, token: str = "decrypt", **settings: Any) -> AsyncIterator[Rig]:
    """The real engine (``bootstrap.build``) set up to read, parse and chunk sources.

    ``token`` picks the credential the engine presents to OpenBao: ``decrypt`` (the policy of
    Platform's integration guide) or ``refused`` (a real token with no transit grant). The writer
    that seals the test objects holds the root token and is never the engine's.
    """
    need_floci()
    (tmp / "w").mkdir(exist_ok=True)
    root = tmp / "w" / "root"
    root.write_text(root_token())
    root.chmod(0o600)
    decrypt_only, no_access = policies()
    engine_token = token_file(tmp, decrypt_only if token == "decrypt" else no_access, token)
    stack = await open_stack(
        extra={
            "openbao_addr": OPENBAO_URL,
            "openbao_token_file": str(engine_token),
            "embedding_profiles_file": str(PROFILES),
            "embed_batch_size": 4,
            **settings,
        },
        environment="local",
    )
    writer = transit.new_async_client(library_config(root))
    try:
        yield Rig(stack, writer)
    finally:
        await writer.aclose()
        await stack.close()
