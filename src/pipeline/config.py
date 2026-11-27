"""Environment configuration, validated with pydantic.

Each Lambda only needs its own settings, so there is one model per entrypoint.
"""

import os
from functools import cache

from pydantic import BaseModel, ConfigDict, Field


def _cpu_count() -> int:
    return os.process_cpu_count() or 1


class IngestConfig(BaseModel):
    """Settings for Lambda 1 (file moves)."""

    model_config = ConfigDict(frozen=True, populate_by_name=True)

    source_bucket: str = Field(alias="SOURCE_BUCKET", min_length=1)
    source_prefix: str = Field(default="", alias="SOURCE_PREFIX")
    bucket: str = Field(alias="PIPELINE_BUCKET", min_length=1)
    processes: int = Field(default_factory=_cpu_count, alias="INGEST_PROCESSES", ge=1)
    threads: int = Field(default=32, alias="INGEST_THREADS", ge=1)
    margin_ms: int = Field(default=30_000, alias="INGEST_MARGIN_MS", ge=0)
    self_invoke: bool = Field(default=True, alias="INGEST_SELF_INVOKE")


class PipelineConfig(BaseModel):
    """Settings for Lambda 2 (split, events, DLQs)."""

    model_config = ConfigDict(frozen=True, populate_by_name=True)

    raw_queue_arn: str = Field(alias="RAW_QUEUE_ARN", min_length=1)
    events_queue_arn: str = Field(alias="EVENTS_QUEUE_ARN", min_length=1)
    raw_dlq_arn: str = Field(alias="RAW_DLQ_ARN", min_length=1)
    events_dlq_arn: str = Field(alias="EVENTS_DLQ_ARN", min_length=1)
    margin_ms: int = Field(default=10_000, alias="PIPELINE_MARGIN_MS", ge=0)


@cache
def ingest_config() -> IngestConfig:
    return IngestConfig.model_validate(dict(os.environ))


@cache
def pipeline_config() -> PipelineConfig:
    return PipelineConfig.model_validate(dict(os.environ))
