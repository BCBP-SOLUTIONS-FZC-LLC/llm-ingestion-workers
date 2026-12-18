"""W0.7 unit: the AES-256-GCM codec and the failure converter (LLD 13.2, IWS-7, IWS-8)."""

from __future__ import annotations

from pathlib import Path

import pytest
from cryptography.exceptions import InvalidTag
from temporalio.api.common.v1 import Payload
from temporalio.api.failure.v1 import Failure
from temporalio.converter import DefaultFailureConverterWithEncodedAttributes
from temporalio.exceptions import ApplicationError

from llm_ingestion_workers.codec.failure import build_data_converter
from llm_ingestion_workers.codec.payload_codec import (
    ENCODING,
    KEY_ID_METADATA,
    AesGcmPayloadCodec,
    CodecKeyError,
    StaticKeyProvider,
)

K1, K2 = b"1" * 32, b"2" * 32


def _payload(text: bytes = b"canary-plain-text") -> Payload:
    return Payload(metadata={"encoding": b"json/plain"}, data=text)


async def test_round_trip_and_nothing_readable() -> None:
    codec = AesGcmPayloadCodec(StaticKeyProvider({"k1": K1}, "k1"))
    [sealed] = await codec.encode([_payload()])
    assert sealed.metadata["encoding"] == ENCODING
    assert sealed.metadata[KEY_ID_METADATA] == b"k1"
    assert b"canary-plain-text" not in sealed.SerializeToString()
    [plain] = await codec.decode([sealed])
    assert plain.data == b"canary-plain-text" and plain.metadata["encoding"] == b"json/plain"


async def test_each_payload_gets_its_own_nonce() -> None:
    codec = AesGcmPayloadCodec(StaticKeyProvider({"k1": K1}, "k1"))
    a, b = await codec.encode([_payload(), _payload()])
    assert a.data != b.data


async def test_a_rotated_key_still_reads_old_history() -> None:
    old = AesGcmPayloadCodec(StaticKeyProvider({"k1": K1}, "k1"))
    [sealed] = await old.encode([_payload()])
    rotated = AesGcmPayloadCodec(StaticKeyProvider({"k1": K1, "k2": K2}, "k2"))
    [new] = await rotated.encode([_payload()])
    assert new.metadata[KEY_ID_METADATA] == b"k2"
    assert (await rotated.decode([sealed]))[0].data == b"canary-plain-text"


async def test_the_key_id_is_authenticated_not_just_stored() -> None:
    """Relabelling a payload with another key id must fail, even where both keys are the same."""
    provider = StaticKeyProvider({"k1": K1, "k1b": K1}, "k1")
    codec = AesGcmPayloadCodec(provider)
    [sealed] = await codec.encode([_payload()])
    sealed.metadata[KEY_ID_METADATA] = b"k1b"
    with pytest.raises(InvalidTag):
        await codec.decode([sealed])


async def test_tampering_and_a_wrong_key_fail() -> None:
    codec = AesGcmPayloadCodec(StaticKeyProvider({"k1": K1}, "k1"))
    [sealed] = await codec.encode([_payload()])
    flipped = Payload()
    flipped.CopyFrom(sealed)
    flipped.data = flipped.data[:-1] + bytes([flipped.data[-1] ^ 1])
    with pytest.raises(InvalidTag):
        await codec.decode([flipped])
    other = AesGcmPayloadCodec(StaticKeyProvider({"k1": K2}, "k1"))
    with pytest.raises(InvalidTag):
        await other.decode([sealed])


async def test_an_unknown_key_id_is_a_key_error_and_foreign_payloads_pass_through() -> None:
    codec = AesGcmPayloadCodec(StaticKeyProvider({"k1": K1}, "k1"))
    [sealed] = await AesGcmPayloadCodec(StaticKeyProvider({"zz": K2}, "zz")).encode([_payload()])
    with pytest.raises(KeyError):
        await codec.decode([sealed])
    foreign = _payload(b"not ours")
    assert (await codec.decode([foreign]))[0] is foreign


def test_key_provider_rules(tmp_path: Path) -> None:
    with pytest.raises(CodecKeyError):
        StaticKeyProvider({"k1": b"short"}, "k1")  # not AES-256
    with pytest.raises(CodecKeyError):
        StaticKeyProvider({"k1": K1}, "other")  # the current id has no key
    good = tmp_path / "key"
    good.write_bytes(K1)
    assert StaticKeyProvider.from_file("k1", good).key_for("k1") == K1
    with pytest.raises(CodecKeyError):
        StaticKeyProvider.from_file("k1", tmp_path / "missing")
    short = tmp_path / "short"
    short.write_bytes(b"abc")
    with pytest.raises(CodecKeyError) as e:
        StaticKeyProvider.from_file("k1", short)
    assert "abc" not in str(e.value)  # the fixed text never quotes the file


def test_the_converter_encodes_common_failure_attributes() -> None:
    conv = build_data_converter(StaticKeyProvider({"k1": K1}, "k1"))
    assert isinstance(conv.payload_codec, AesGcmPayloadCodec)
    assert isinstance(conv.failure_converter, DefaultFailureConverterWithEncodedAttributes)
    failure = Failure()
    conv.failure_converter.to_failure(
        ApplicationError("canary-message"), conv.payload_converter, failure
    )
    # IWS-7: the message left the clear field; the codec will encrypt the attribute it moved to
    assert failure.message == "Encoded failure"
    assert failure.HasField("encoded_attributes")
    assert b"canary-message" in failure.encoded_attributes.data  # before the codec runs
