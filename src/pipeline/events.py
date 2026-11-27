"""Events queue: run the existing MISP logic on one event object."""

import logging

from pipeline import keys, legacy, s3util
from pipeline.deadline import Deadline
from pipeline.errors import ObjectGone, PermanentError
from pipeline.models import SqsRecord, pointers

log = logging.getLogger(__name__)


def handle(record: SqsRecord, deadline: Deadline) -> None:
    """Process one events-queue message."""
    for pointer in pointers(record.body):
        process_object(pointer.bucket, pointer.key)


def process_object(bucket: str, key: str) -> None:
    """Read the event, hand it to ``process_event``, then move it to events/processed.

    Any exception from ``process_event`` propagates, so the message is retried by SQS
    and reaches the DLQ once its receives are exhausted.
    """
    try:
        event = s3util.read_event(bucket, key)
    except ObjectGone:
        log.info("s3://%s/%s already handled, skipping", bucket, key)
        return
    except PermanentError as exc:
        s3util.quarantine(bucket, key, str(exc))
        return

    legacy.process_event(event)

    try:
        s3util.move(bucket, key, keys.with_stage(key, "processed"))
    except ObjectGone:
        log.info("s3://%s/%s moved by a duplicate delivery", bucket, key)
