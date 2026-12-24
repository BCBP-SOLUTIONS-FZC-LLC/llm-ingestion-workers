"""AES-256-GCM payload codec (LLD 13.2, IWS-8): nothing readable is written to Temporal history.

Every payload is encrypted with a key looked up by id. The key id sits in the payload metadata and
is also the associated data, so a payload cannot be re-labelled with another key id, and a rotated
key still decrypts old history. The key comes from a ``KeyProvider`` port; the platform mounts the
unwrapped key as a file, so this repository imports no cloud SDK. The codec encrypts payloads only:
workflow ids and search attributes stay visible (IWS-11).

The codec runs on the data converter, outside the workflow sandbox. Each payload gets a random
96-bit nonce.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from typing import Protocol

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from temporalio.api.common.v1 import Payload
from temporalio.converter import PayloadCodec

ENCODING = b"binary/encrypted"
KEY_ID_METADATA = "encryption-key-id"
NONCE_BYTES = 12
KEY_BYTES = 32


class CodecKeyError(RuntimeError):
    """The codec key cannot be loaded (LLD 19.2 ``CodecKeyMissing``); the text is fixed."""

    def __init__(self) -> None:
        super().__init__("the payload codec key cannot be loaded")


class KeyProvider(Protocol):
    """Where keys come from."""

    def current_key_id(self) -> str:
        """The id new payloads are encrypted with."""
        ...

    def key_for(self, key_id: str) -> bytes:
        """The 32-byte key of ``key_id``. Raises ``KeyError`` for an unknown id."""
        ...


class StaticKeyProvider:
    """Keys by id held in memory; ``from_file`` reads the one mounted by the platform."""

    def __init__(self, keys: dict[str, bytes], current: str) -> None:
        """``current`` must be one of ``keys``; every key must be 32 bytes."""
        if current not in keys:
            raise CodecKeyError
        if any(len(k) != KEY_BYTES for k in keys.values()):
            raise CodecKeyError
        self._keys, self._current = dict(keys), current

    @classmethod
    def from_file(cls, key_id: str, path: str | Path) -> StaticKeyProvider:
        """One key id and the mounted file that holds its 32 raw bytes."""
        try:
            key = Path(path).read_bytes()
        except OSError:
            raise CodecKeyError from None
        return cls({key_id: key}, key_id)

    def current_key_id(self) -> str:
        """The key new payloads use."""
        return self._current

    def key_for(self, key_id: str) -> bytes:
        """The key of ``key_id``."""
        return self._keys[key_id]


class AesGcmPayloadCodec(PayloadCodec):
    """Encrypt on the way into history, decrypt on the way out."""

    def __init__(self, keys: KeyProvider) -> None:
        """Keep the provider; keys are looked up on each call so rotation needs no restart."""
        self._keys = keys

    async def encode(self, payloads: Iterable[Payload]) -> list[Payload]:
        """Encrypt each payload's whole serialised form."""
        key_id = self._keys.current_key_id()
        aead = AESGCM(self._keys.key_for(key_id))
        out: list[Payload] = []
        for p in payloads:
            nonce = os.urandom(NONCE_BYTES)
            sealed = aead.encrypt(nonce, p.SerializeToString(), key_id.encode())
            out.append(
                Payload(
                    metadata={"encoding": ENCODING, KEY_ID_METADATA: key_id.encode()},
                    data=nonce + sealed,
                )
            )
        return out

    async def decode(self, payloads: Iterable[Payload]) -> list[Payload]:
        """Decrypt payloads this codec wrote; pass any other through unchanged."""
        out: list[Payload] = []
        for p in payloads:
            if p.metadata.get("encoding") != ENCODING:
                out.append(p)
                continue
            key_id = p.metadata[KEY_ID_METADATA]
            aead = AESGCM(self._keys.key_for(key_id.decode()))
            plain = aead.decrypt(p.data[:NONCE_BYTES], p.data[NONCE_BYTES:], key_id)
            decoded = Payload()
            decoded.ParseFromString(plain)
            out.append(decoded)
        return out
