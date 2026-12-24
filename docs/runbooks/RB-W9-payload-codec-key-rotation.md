# RB-W9 Payload codec key rotation

No alert. On call: the Ingestion team, with Platform (custody of the key is Platform's, IOQ-5).
Source: Ingestion Workers LLD 13.2, IWS-8, 12.1; `codec/payload_codec.py`, `worker.py`.

## What exists
Each payload is encrypted with AES-256-GCM; the key id is in the payload and is the associated
data, so a payload cannot be relabelled. A pod reads one key from `PAYLOAD_CODEC_KEY_PATH` under
the id `PAYLOAD_CODEC_KEY_ID`. Outside local, dev and test a missing id or path stops the start.

## Rotation is not built, and it is not safe to do
`StaticKeyProvider.from_file` holds exactly one key. The codec is designed to keep old keys by id
("a rotated key still decrypts old history"), but the process loads only the current one. If the
key id and file are changed, every workflow whose history was written under the old id fails to
decode with a key error, and its workflow tasks fail. **Do not rotate until the provider loads
more than one key.** That change, and a plan for how old keys are mounted, are not written.

## If a key is lost or exposed anyway
Stop and call the owner: there is no step in the code that can recover histories encrypted under
a key the pods no longer hold.
