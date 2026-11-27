"""End-to-end checks of the happy path and each error path.

Tests that take the ``wired`` fixture run against moto S3 and SQS with real bucket
notifications and redrive policies. Nothing is hand-fed to the handler: objects are
written to S3 and the messages arrive through the queues.
"""

import gzip
import json
from typing import TYPE_CHECKING, Any

import pytest

import lambda_function
from conftest import (
    BUCKET,
    MAX_RECEIVES,
    QUEUES,
    SOURCE,
    FakeContext,
    Wired,
    list_keys,
    sqs_event,
)
from pipeline import keys, s3util

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

RAW_KEY = "raw/staging/2026/11/27/feed/batch.json"
EVENTS = [{"id": 1, "value": 1.5}, {"id": 2}, {"id": 3, "nested": {"a": [1, 2]}}]


def staged(stage: str, index: int) -> str:
    return f"events/{stage}/2026/11/27/feed/batch.json/{index:04d}.jsonl.gz"


def assert_queues_empty(wired: Wired) -> None:
    assert {name: wired.depth(name) for name in QUEUES} == dict.fromkeys(QUEUES, 0)


# --- wired: S3 notifications -> SQS -> handler, with redrive to the DLQs ---------------


def test_full_flow_from_supplier_bucket(
    wired: Wired, context: FakeContext, processed: list[dict[str, Any]]
) -> None:
    s3 = wired.s3
    s3.put_object(Bucket=SOURCE, Key="feed/one file.json", Body=json.dumps(EVENTS).encode())
    s3.put_object(Bucket=SOURCE, Key="feed/two.json", Body=json.dumps([{"id": 4}]).encode())
    modified = s3.head_object(Bucket=SOURCE, Key="feed/two.json")["LastModified"]
    day = f"{modified:%Y/%m/%d}"

    result = lambda_function.ingest_handler({}, context)
    wired.pump(context)

    assert result["copied"] == 2 and result["failed"] == 0
    assert list_keys(s3, SOURCE) == []
    assert list_keys(s3, BUCKET, "raw/") == [
        f"raw/processed/{day}/feed/one file.json",
        f"raw/processed/{day}/feed/two.json",
    ]
    assert list_keys(s3, BUCKET, "events/") == [
        f"events/processed/{day}/feed/one file.json/0000.jsonl.gz",
        f"events/processed/{day}/feed/one file.json/0001.jsonl.gz",
        f"events/processed/{day}/feed/one file.json/0002.jsonl.gz",
        f"events/processed/{day}/feed/two.json/0000.jsonl.gz",
    ]
    assert sorted(processed, key=lambda event: event["id"]) == [*EVENTS, {"id": 4}]
    body = s3.get_object(Bucket=BUCKET, Key=list_keys(s3, BUCKET, "events/")[0])["Body"].read()
    assert gzip.decompress(body) == b'{"id":1,"value":1.5}\n'
    assert_queues_empty(wired)


def test_rejected_event_reaches_events_error_through_the_dlq(
    wired: Wired, context: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempts: list[int] = []

    def reject_second(event: dict[str, Any]) -> None:
        attempts.append(event["id"])
        if event["id"] == 2:
            raise RuntimeError("MISP rejected the event")

    monkeypatch.setattr("pipeline.legacy.process_event", reject_second)
    wired.s3.put_object(Bucket=BUCKET, Key=RAW_KEY, Body=json.dumps(EVENTS).encode())

    wired.pump(context)

    assert attempts.count(2) == MAX_RECEIVES
    assert list_keys(wired.s3, BUCKET, "events/") == [
        staged("error", 1),
        staged("processed", 0),
        staged("processed", 2),
    ]
    assert_queues_empty(wired)


def test_transient_event_failure_is_retried_and_succeeds(
    wired: Wired, context: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempts: list[int] = []

    def fail_once(event: dict[str, Any]) -> None:
        attempts.append(event["id"])
        if event["id"] == 2 and attempts.count(2) == 1:
            raise TimeoutError("MISP timed out")

    monkeypatch.setattr("pipeline.legacy.process_event", fail_once)
    wired.s3.put_object(Bucket=BUCKET, Key=RAW_KEY, Body=json.dumps(EVENTS).encode())

    wired.pump(context)

    assert attempts.count(2) == 2
    assert list_keys(wired.s3, BUCKET, "events/") == [staged("processed", n) for n in range(3)]
    assert_queues_empty(wired)


@pytest.mark.parametrize("body", [b'{"not": "a list"}', b'[{"id": 1}, {"id": ', b""])
def test_unreadable_raw_file_goes_straight_to_raw_error(
    wired: Wired, context: FakeContext, processed: list[dict[str, Any]], body: bytes
) -> None:
    wired.s3.put_object(Bucket=BUCKET, Key=RAW_KEY, Body=body)

    wired.pump(context)

    error_key = "raw/error/2026/11/27/feed/batch.json"
    assert list_keys(wired.s3, BUCKET, "raw/") == [error_key]
    assert "error-reason" in wired.s3.head_object(Bucket=BUCKET, Key=error_key)["Metadata"]
    assert_queues_empty(wired)


def test_raw_file_that_keeps_failing_reaches_raw_error_through_the_dlq(
    wired: Wired, context: FakeContext, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_put(bucket: str, key: str, event: object) -> None:
        raise ConnectionError("S3 unavailable")

    monkeypatch.setattr(s3util, "put_event", broken_put)
    wired.s3.put_object(Bucket=BUCKET, Key=RAW_KEY, Body=json.dumps(EVENTS).encode())

    wired.pump(context)

    assert list_keys(wired.s3, BUCKET) == ["raw/error/2026/11/27/feed/batch.json"]
    assert_queues_empty(wired)


def test_deadline_part_way_through_a_split_is_retried(
    wired: Wired, processed: list[dict[str, Any]]
) -> None:
    wired.s3.put_object(Bucket=BUCKET, Key=RAW_KEY, Body=json.dumps(EVENTS).encode())

    class Expiring(FakeContext):
        """Reports plenty of time for the first few checks, then none."""

        checks = 0

        def get_remaining_time_in_millis(self) -> int:
            Expiring.checks += 1
            return 300_000 if Expiring.checks <= 2 else 0

    response_context = Expiring()
    messages = wired.sqs.receive_message(QueueUrl=wired.urls["raw"], MaxNumberOfMessages=10)[
        "Messages"
    ]
    notification = next(m for m in messages if "Records" in json.loads(m["Body"]))
    event = {
        "Records": [
            {
                "messageId": notification["MessageId"],
                "body": notification["Body"],
                "eventSource": "aws:sqs",
                "eventSourceARN": wired.arns["raw"],
            }
        ]
    }

    response = lambda_function.lambda_handler(event, response_context)

    assert response == {"batchItemFailures": [{"itemIdentifier": notification["MessageId"]}]}
    assert RAW_KEY in list_keys(wired.s3, BUCKET, "raw/")

    wired.pump(FakeContext())  # the retry completes the file

    assert list_keys(wired.s3, BUCKET, "raw/") == ["raw/processed/2026/11/27/feed/batch.json"]
    assert list_keys(wired.s3, BUCKET, "events/") == [staged("processed", n) for n in range(3)]
    assert_queues_empty(wired)


# --- direct: cases that need no queue --------------------------------------------------


def test_ingest_keys_use_the_source_last_modified(s3: S3Client, context: FakeContext) -> None:
    s3.put_object(Bucket=SOURCE, Key="nested/b.json", Body=b"[]")
    modified = s3.head_object(Bucket=SOURCE, Key="nested/b.json")["LastModified"]

    lambda_function.ingest_handler({}, context)

    assert list_keys(s3, BUCKET) == [keys.raw_staging_key("nested/b.json", modified)]


def test_ingest_stops_and_reinvokes_itself_when_deadline_is_near(
    s3: S3Client, reinvoked: list[str]
) -> None:
    s3.put_object(Bucket=SOURCE, Key="a.json", Body=b"[]")
    context = FakeContext(remaining_ms=0)

    result = lambda_function.ingest_handler({}, context)

    assert result["stopped_early"] is True and result["copied"] == 0
    assert list_keys(s3, SOURCE) == ["a.json"]
    assert reinvoked == [context.invoked_function_arn]


def test_ingest_logs_its_cpu_and_worker_settings(
    s3: S3Client, context: FakeContext, caplog: pytest.LogCaptureFixture
) -> None:
    s3.put_object(Bucket=SOURCE, Key="a.json", Body=b"[]")

    with caplog.at_level("INFO", logger="pipeline.ingest"):
        lambda_function.ingest_handler({}, context)

    assert "ingest starting: vcpus=" in caplog.text
    assert "processes=1 threads_per_process=4" in caplog.text
    assert "copies_per_s=" in caplog.text


def test_ingest_does_not_reinvoke_after_a_complete_run(
    s3: S3Client, context: FakeContext, reinvoked: list[str]
) -> None:
    s3.put_object(Bucket=SOURCE, Key="a.json", Body=b"[]")

    result = lambda_function.ingest_handler({}, context)

    assert result["stopped_early"] is False and result["copied"] == 1
    assert reinvoked == []


def test_ingest_self_invoke_can_be_switched_off(
    s3: S3Client, reinvoked: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("INGEST_SELF_INVOKE", "false")
    s3.put_object(Bucket=SOURCE, Key="a.json", Body=b"[]")

    result = lambda_function.ingest_handler({}, FakeContext(remaining_ms=0))

    assert result["stopped_early"] is True
    assert reinvoked == []


def test_duplicate_delivery_is_a_no_op(s3: S3Client, context: FakeContext) -> None:
    response = lambda_function.lambda_handler(sqs_event("raw", [RAW_KEY]), context)

    assert response == {"batchItemFailures": []}
    assert list_keys(s3, BUCKET) == []


def test_records_are_handed_back_when_deadline_is_near(s3: S3Client) -> None:
    s3.put_object(Bucket=BUCKET, Key=RAW_KEY, Body=json.dumps(EVENTS).encode())

    response = lambda_function.lambda_handler(
        sqs_event("raw", [RAW_KEY]), FakeContext(remaining_ms=0)
    )

    assert response == {"batchItemFailures": [{"itemIdentifier": "msg-0"}]}
    assert list_keys(s3, BUCKET) == [RAW_KEY]


def test_direct_invoke_uses_existing_handler(
    context: FakeContext, processed: list[dict[str, Any]]
) -> None:
    event = {"id": 42, "Records": "a field in the event, not SQS records"}

    assert lambda_function.lambda_handler(event, context) == {"status": "ok"}
    assert processed == [event]
