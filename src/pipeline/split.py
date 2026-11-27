"""Raw queue: split a supplier file (a JSON list) into one object per event."""

import logging
from collections.abc import Iterator
from typing import TYPE_CHECKING, Protocol

import ijson

from pipeline import keys, s3util
from pipeline.deadline import Deadline
from pipeline.errors import DeadlineExceeded, ObjectGone, PermanentError
from pipeline.models import SqsRecord, pointers

if TYPE_CHECKING:
    from botocore.response import StreamingBody

log = logging.getLogger(__name__)

_PEEK_BYTES = 1024


class _Readable(Protocol):
    def read(self, size: int = ...) -> bytes: ...


class _Peeked:
    """Replays bytes already read from a stream, then continues with the stream."""

    def __init__(self, head: bytes, rest: _Readable) -> None:
        self._head = head
        self._rest = rest

    def read(self, size: int = -1) -> bytes:
        if size == 0:  # ijson probes with read(0) to learn the stream type
            return b""
        if self._head:
            if size < 0:
                head, self._head = self._head, b""
                return head + self._rest.read()
            head, self._head = self._head[:size], self._head[size:]
            return head
        return self._rest.read(size)


def iter_events(body: _Readable) -> Iterator[object]:
    """Yield each element of a top-level JSON array without loading the whole file.

    Raises PermanentError if the content is not a JSON array or is malformed.
    """
    head = body.read(_PEEK_BYTES)
    stripped = head.lstrip()
    if not stripped:
        raise PermanentError("file is empty")
    if not stripped.startswith(b"["):
        raise PermanentError("file is not a JSON list")
    count = 0
    try:
        for event in ijson.items(_Peeked(head, body), "item", use_float=True):
            yield event
            count += 1
    except ijson.JSONError as exc:
        raise PermanentError(f"invalid JSON after {count} events: {exc}") from exc


def handle(record: SqsRecord, deadline: Deadline) -> None:
    """Process one raw-queue message."""
    for pointer in pointers(record.body):
        split_file(pointer.bucket, pointer.key, deadline)


def split_file(bucket: str, key: str, deadline: Deadline) -> None:
    """Write every event in the file to events/staging, then move the file to raw/processed.

    The raw file is moved last, so a failure part-way leaves it in staging for a retry,
    and the retry overwrites the same event keys.
    """
    try:
        body: StreamingBody = s3util.open_object(bucket, key)
    except ObjectGone:
        log.info("s3://%s/%s already handled, skipping", bucket, key)
        return

    written = 0
    try:
        with body:
            for index, event in enumerate(iter_events(body)):
                if deadline.near():
                    raise DeadlineExceeded(f"stopped splitting {key} after {written} events")
                s3util.put_event(bucket, keys.event_key(key, index), event)
                written += 1
    except PermanentError as exc:
        # Events written before the break are valid and continue through the pipeline.
        s3util.quarantine(bucket, key, f"{exc} ({written} events written)")
        return

    try:
        s3util.move(bucket, key, keys.with_stage(key, "processed"))
    except ObjectGone:
        log.info("s3://%s/%s moved by a duplicate delivery", bucket, key)
    log.info("split s3://%s/%s into %d events", bucket, key, written)
