"""Metrics, tracing, logs and the ops server (LLD 14, 16.2).

Left empty of imports on purpose: workflow code imports ``observability.metrics`` inside Temporal's
sandbox, which must not load ``fastapicommon``, ``prometheus_client`` or the ops server (IWD-12).
"""
