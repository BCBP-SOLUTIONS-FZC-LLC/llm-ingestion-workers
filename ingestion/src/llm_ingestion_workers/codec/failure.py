"""The data converter a worker and the Ingestion Service's starter share (LLD 13.2, IWS-7).

``DefaultFailureConverterWithEncodedAttributes`` (``encode_common_attributes=True``) moves the
message and stack trace of every failure into encoded attributes, so the payload codec encrypts
them. The wrappers already raise fixed messages (IWS-6); this is the second layer, for any message
or stack trace the SDK writes itself.
"""

from __future__ import annotations

from temporalio.converter import DataConverter, DefaultFailureConverterWithEncodedAttributes

from llm_ingestion_workers.codec.payload_codec import AesGcmPayloadCodec, KeyProvider


def build_data_converter(keys: KeyProvider) -> DataConverter:
    """A converter with the encrypting codec and the encoded-attributes failure converter."""
    return DataConverter(
        payload_codec=AesGcmPayloadCodec(keys),
        failure_converter_class=DefaultFailureConverterWithEncodedAttributes,
    )
