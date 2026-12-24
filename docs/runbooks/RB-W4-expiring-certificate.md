# RB-W4 Expiring Temporal client certificate

Alert: IWAL-3 is **not built**: no metric carries a certificate's expiry (see
`docs/observability/metric-registry.md`, "Alerts not written"). What exists is readiness. On call:
the Ingestion team. Source: Ingestion Workers LLD 13.4, 12.1, 16.2.

## What happens at expiry
`certificate_seconds_left` reads the mounted certificate; once it is 0 or unreadable, `/ready`
answers 503 and the pod leaves rotation (`worker.py`). A pod that cannot connect does not start.

## Check
`TEMPORAL_TLS_CERT_PATH` and `TEMPORAL_TLS_KEY_PATH` point at the mounted files; read the
certificate's `notAfter` with `openssl x509 -enddate -noout -in <file>`.

## Act
1. The cluster operator issues the new certificate and key (IOQ-2); replace the mounted files.
2. Restart the pods of both deployments one at a time (RB-W2): the files are read at start.
3. `/ready` returns to 200 and `temporal_num_pollers` returns on all four queues (RB-W3).

## Not built
IWAL-3 itself, and any automatic reload: the certificate is read once when the process connects.
