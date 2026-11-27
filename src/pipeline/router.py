"""Routes each SQS record to its stage by the queue it came from."""

import logging
from collections.abc import Callable, Mapping
from typing import Any

from pipeline import dlq, events, split
from pipeline.config import PipelineConfig, pipeline_config
from pipeline.deadline import Deadline, LambdaContext
from pipeline.errors import DeadlineExceeded
from pipeline.models import BatchResponse, SqsEvent, SqsRecord

log = logging.getLogger(__name__)

type Step = Callable[[SqsRecord, Deadline], None]


def routes(config: PipelineConfig) -> dict[str, Step]:
    return {
        config.raw_queue_arn: split.handle,
        config.events_queue_arn: events.handle,
        config.raw_dlq_arn: dlq.handle,
        config.events_dlq_arn: dlq.handle,
    }


def handle(raw_event: Mapping[str, Any], context: LambdaContext) -> dict[str, Any]:
    """Process a batch of SQS records and report the ones that must be retried.

    Each record is isolated: one failure never fails the rest of the batch. Records not
    started before the deadline are handed back untouched.
    """
    config = pipeline_config()
    event = SqsEvent.model_validate(raw_event)
    deadline = Deadline(context, config.margin_ms)
    steps = routes(config)

    failed: list[str] = []
    for record in event.records:
        if deadline.near():
            log.warning("deadline near, returning message %s unprocessed", record.message_id)
            failed.append(record.message_id)
            continue

        step = steps.get(record.event_source_arn)
        if step is None:
            log.error(
                "message %s came from unknown queue %s",
                record.message_id,
                record.event_source_arn,
            )
            failed.append(record.message_id)
            continue

        try:
            step(record, deadline)
        except DeadlineExceeded as exc:
            log.warning("message %s will be retried: %s", record.message_id, exc)
            failed.append(record.message_id)
        except Exception:
            log.exception("message %s failed", record.message_id)
            failed.append(record.message_id)

    return BatchResponse.of(failed).model_dump(by_alias=True)
