"""Pydantic models for the messages the Lambdas receive and return."""

from urllib.parse import unquote_plus

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from pipeline.errors import PermanentError


class _Model(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore", frozen=True)


class SqsRecord(_Model):
    message_id: str = Field(alias="messageId")
    body: str
    event_source_arn: str = Field(alias="eventSourceARN")


class SqsEvent(_Model):
    records: list[SqsRecord] = Field(alias="Records")


class S3ObjectRef(_Model):
    key: str

    @field_validator("key")
    @classmethod
    def _decode(cls, value: str) -> str:
        # S3 URL-encodes keys in notifications (spaces arrive as "+").
        return unquote_plus(value)


class S3BucketRef(_Model):
    name: str


class S3Entity(_Model):
    bucket: S3BucketRef
    object: S3ObjectRef


class S3Record(_Model):
    s3: S3Entity


class S3Notification(_Model):
    """Body of an SQS message produced by an S3 event notification.

    ``s3:TestEvent`` messages have no ``Records`` and parse to an empty list.
    """

    records: list[S3Record] = Field(default_factory=list, alias="Records")


class Pointer(_Model):
    """One S3 object referenced by a queue message."""

    bucket: str
    key: str


def pointers(body: str) -> list[Pointer]:
    """Parse an SQS message body into the S3 objects it points at."""
    try:
        notification = S3Notification.model_validate_json(body)
    except ValidationError as exc:
        raise PermanentError(f"message body is not an S3 notification: {exc}") from exc
    return [
        Pointer(bucket=record.s3.bucket.name, key=record.s3.object.key)
        for record in notification.records
    ]


class BatchItemFailure(_Model):
    item_identifier: str = Field(alias="itemIdentifier")


class BatchResponse(_Model):
    """Partial batch response: only the listed messages return to the queue."""

    batch_item_failures: list[BatchItemFailure] = Field(
        default_factory=list, alias="batchItemFailures"
    )

    @classmethod
    def of(cls, message_ids: list[str]) -> BatchResponse:
        return cls(batch_item_failures=[BatchItemFailure(item_identifier=m) for m in message_ids])


class PageResult(_Model):
    """Outcome of copying one page of supplier objects."""

    copied: int = 0
    failed: int = 0
    skipped: int = 0
    delete_failed: int = 0


class IngestResult(BaseModel):
    """Totals for one ingest run."""

    listed: int = 0
    copied: int = 0
    failed: int = 0
    skipped: int = 0
    delete_failed: int = 0
    stopped_early: bool = False

    def add(self, page: PageResult) -> None:
        self.copied += page.copied
        self.failed += page.failed
        self.skipped += page.skipped
        self.delete_failed += page.delete_failed
