# ADR-0002: The payload codec and the failure converter

Status: accepted. Source: Ingestion Workers LLD 13.2 (IWS-5 to IWS-9, IWS-11, IWS-12); the Worker Pool's ADR-0002.

## Context

Temporal stores every workflow input, result, heartbeat and failure in its history, readable by
anyone who can read the namespace. Ingestion histories sit near sensitive documents.

## Decision

- Workflow inputs, results, heartbeat details and failure messages carry ids, counts and closed
  codes only. Every `ApplicationError` has a fixed message, no `details` and no chaining.
- A payload codec encrypts what remains: AES-256-GCM, the key id as associated data, the key read
  from a mounted file through a `KeyProvider` port.
- The failure converter runs with `encode_common_attributes=True`, so a message or stack trace the
  SDK writes is encoded too.
- Each role has its own codec key and key id (the chart mounts one codec secret per role), so a pod
  of one role cannot decode the other's payloads by accident and the key id is checked.
- The codec server is not built here. A codec server behind single sign-on is a request to Platform
  (IOQ-5), and custody of the key is Platform's.
- Workflow ids and the search attributes `TenantId`, `HoldReason` and `IngestKind` are not encrypted.
  They hold ids and closed codes, never content (IWS-11).
- A canary test plants a string in document bytes, parsed text, a data key and a raised error, and
  scans every recorded history, heartbeat, log line and span for it (IWS-9).

## Consequences

- A history can be read only with the key; replay of sampled live histories needs a read-only key.
- A missing codec key stops the worker at start.
- A new field in a payload type is checked by `test_types_and_payloads`: no field name may carry text.
