"""The workflow classes by their type name: what a worker registers and the nightly replay reads."""

from __future__ import annotations

from llm_ingestion_workers.workflows.erase import EraseScopeWorkflow
from llm_ingestion_workers.workflows.ingest import IngestVersionWorkflow
from llm_ingestion_workers.workflows.reindex import ReindexVersionWorkflow

WORKFLOWS: dict[str, type] = {
    "IngestVersionWorkflow": IngestVersionWorkflow,
    "ReindexVersionWorkflow": ReindexVersionWorkflow,
    "EraseScopeWorkflow": EraseScopeWorkflow,
}
