"""Shared S3 client and the object operations every stage uses."""

import gzip
import json
import logging
from functools import cache
from typing import TYPE_CHECKING, Any

import boto3
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from pipeline import keys
from pipeline.errors import ObjectGone, PermanentError

if TYPE_CHECKING:
    from botocore.response import StreamingBody
    from types_boto3_s3 import S3Client
    from types_boto3_s3.type_defs import CopySourceTypeDef

log = logging.getLogger(__name__)

MISSING_CODES: frozenset[str] = frozenset({"NoSuchKey", "404", "NotFound"})
_REASON_LIMIT = 1024


@cache
def client() -> S3Client:
    return boto3.client(
        "s3",
        config=BotoConfig(
            max_pool_connections=64,
            retries={"mode": "adaptive", "max_attempts": 8},
        ),
    )


def reset_client() -> None:
    """Drop the cached client. Worker processes call this after a fork."""
    client.cache_clear()


def error_code(exc: ClientError) -> str:
    return str(exc.response.get("Error", {}).get("Code", ""))


def is_missing(exc: ClientError) -> bool:
    return error_code(exc) in MISSING_CODES


def move(bucket: str, src: str, dst: str, *, metadata: dict[str, str] | None = None) -> None:
    """Copy then delete within a bucket. The source is only deleted after the copy succeeds.

    Raises ObjectGone if the source no longer exists.
    """
    s3 = client()
    source: CopySourceTypeDef = {"Bucket": bucket, "Key": src}
    try:
        if metadata is None:
            s3.copy_object(Bucket=bucket, Key=dst, CopySource=source)
        else:
            s3.copy_object(
                Bucket=bucket,
                Key=dst,
                CopySource=source,
                Metadata=metadata,
                MetadataDirective="REPLACE",
            )
    except ClientError as exc:
        if is_missing(exc):
            raise ObjectGone(src) from exc
        raise
    s3.delete_object(Bucket=bucket, Key=src)


def quarantine(bucket: str, key: str, reason: str) -> None:
    """Move a staging object straight to its error prefix, recording why."""
    # Metadata travels as an HTTP header: single line, ASCII only.
    safe_reason = " ".join(reason.split()).encode("ascii", "replace").decode()[:_REASON_LIMIT]
    log.error("quarantining s3://%s/%s: %s", bucket, key, reason)
    try:
        move(bucket, key, keys.with_stage(key, "error"), metadata={"error-reason": safe_reason})
    except ObjectGone:
        log.info("s3://%s/%s already gone, nothing to quarantine", bucket, key)


def open_object(bucket: str, key: str) -> StreamingBody:
    """Open an object for streaming. Raises ObjectGone if it does not exist."""
    try:
        return client().get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as exc:
        if is_missing(exc):
            raise ObjectGone(key) from exc
        raise


def put_event(bucket: str, key: str, event: object) -> None:
    """Write one event as a single gzipped line of JSON."""
    line = json.dumps(event, separators=(",", ":")).encode() + b"\n"
    client().put_object(
        Bucket=bucket,
        Key=key,
        Body=gzip.compress(line),
        ContentType="application/x-ndjson",
    )


def read_event(bucket: str, key: str) -> dict[str, Any]:
    """Read one gzipped single-line JSON event.

    Raises ObjectGone if it does not exist and PermanentError if it cannot be decoded.
    """
    with open_object(bucket, key) as body:
        raw = body.read()
    try:
        event = json.loads(gzip.decompress(raw))
    except (OSError, EOFError, ValueError) as exc:
        raise PermanentError(f"cannot decode event object: {exc}") from exc
    if not isinstance(event, dict):
        raise PermanentError(f"event is {type(event).__name__}, expected a JSON object")
    return event
