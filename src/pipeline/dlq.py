"""Raw DLQ and events DLQ: move the object a dead message points at to its error prefix."""

import logging

from pipeline import keys, s3util
from pipeline.deadline import Deadline
from pipeline.errors import ObjectGone
from pipeline.models import SqsRecord, pointers

log = logging.getLogger(__name__)


def handle(record: SqsRecord, deadline: Deadline) -> None:
    """Process one DLQ message.

    Any failure propagates so the message stays in the DLQ. Nothing sits behind the DLQ,
    so alarm on the age of its oldest message.
    """
    for pointer in pointers(record.body):
        destination = keys.with_stage(pointer.key, "error")
        try:
            s3util.move(pointer.bucket, pointer.key, destination)
        except ObjectGone:
            log.info("s3://%s/%s already gone, nothing to move", pointer.bucket, pointer.key)
            continue
        log.error(
            "retries exhausted: moved s3://%s/%s to %s", pointer.bucket, pointer.key, destination
        )
