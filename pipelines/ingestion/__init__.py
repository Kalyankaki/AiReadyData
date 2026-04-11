"""Ingestion runtime: full, incremental, and CDC streaming modes.

For local development the Spark/JDBC calls are mocked by a pure-Python
Delta-like writer (Parquet-less JSONL) so the pipeline is runnable without a
Spark cluster.  On a real Fabric / Databricks runtime the ``SparkWriter`` class
will be swapped in automatically via the ``use_spark`` flag.
"""
from .full_load import run_full_load
from .incremental import run_incremental
from .cdc_streaming import CDCEventProcessor
from .delta_writer import LocalDeltaWriter, SparkDeltaWriter, get_writer
from .state import PipelineState
from .resilience import retry_with_backoff, DeadLetterQueue

__all__ = [
    "run_full_load",
    "run_incremental",
    "CDCEventProcessor",
    "LocalDeltaWriter",
    "SparkDeltaWriter",
    "get_writer",
    "PipelineState",
    "retry_with_backoff",
    "DeadLetterQueue",
]
