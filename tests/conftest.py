"""Shared fixtures: environment, moto-backed S3 and SQS, and a stand-in for the Lambda triggers."""

import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import boto3
import pytest
from moto import mock_aws

import lambda_function
from pipeline import config, s3util

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client
    from types_boto3_sqs import SQSClient
    from types_boto3_sqs.literals import QueueAttributeNameType

REGION: Final = "ap-southeast-2"
SOURCE = "supplier-bucket"
BUCKET = "pipeline-bucket"
MAX_RECEIVES = 2
QUEUES = ("raw", "events", "raw_dlq", "events_dlq")
ARN_VARIABLES = {
    "raw": "RAW_QUEUE_ARN",
    "events": "EVENTS_QUEUE_ARN",
    "raw_dlq": "RAW_DLQ_ARN",
    "events_dlq": "EVENTS_DLQ_ARN",
}
ARNS = {name: f"arn:aws:sqs:{REGION}:123456789012:{name}" for name in QUEUES}


@dataclass
class FakeContext:
    remaining_ms: int = 300_000
    function_name: str = "test-function"
    invoked_function_arn: str = "arn:aws:lambda:ap-southeast-2:123456789012:function:ingest"
    aws_request_id: str = "test-request"

    def get_remaining_time_in_millis(self) -> int:
        return self.remaining_ms


@pytest.fixture(autouse=True)
def environment(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    values = {
        "AWS_DEFAULT_REGION": REGION,
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "SOURCE_BUCKET": SOURCE,
        "PIPELINE_BUCKET": BUCKET,
        "INGEST_PROCESSES": "1",
        "INGEST_THREADS": "4",
        "INGEST_MARGIN_MS": "1000",
        "PIPELINE_MARGIN_MS": "1000",
        **{ARN_VARIABLES[name]: ARNS[name] for name in QUEUES},
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    reset_caches()
    yield
    reset_caches()


def reset_caches() -> None:
    config.ingest_config.cache_clear()
    config.pipeline_config.cache_clear()
    s3util.reset_client()


def make_buckets(s3: S3Client) -> None:
    for name in (SOURCE, BUCKET):
        s3.create_bucket(Bucket=name, CreateBucketConfiguration={"LocationConstraint": REGION})


@pytest.fixture
def s3() -> Iterator[S3Client]:
    with mock_aws():
        client = boto3.client("s3", region_name=REGION)
        make_buckets(client)
        yield client


@pytest.fixture
def context() -> FakeContext:
    return FakeContext()


def list_keys(s3: S3Client, bucket: str, prefix: str = "") -> list[str]:
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return sorted(obj["Key"] for page in pages for obj in page.get("Contents", []))


def sqs_event(queue: str, keys: list[str]) -> dict[str, Any]:
    """A hand-built SQS batch, for the few cases that do not need real queues."""
    return {
        "Records": [
            {
                "messageId": f"msg-{index}",
                "eventSource": "aws:sqs",
                "eventSourceARN": ARNS[queue],
                "body": json.dumps(
                    {"Records": [{"s3": {"bucket": {"name": BUCKET}, "object": {"key": key}}}]}
                ),
            }
            for index, key in enumerate(keys)
        ]
    }


@dataclass
class Wired:
    """The deployed wiring, simulated: queues, redrive policies and S3 notifications.

    moto does not run Lambda triggers, so ``pump`` plays that part: it receives from each
    queue, invokes the handler, and deletes only the messages the handler did not report
    as failed. Failed messages reappear at once (visibility timeout 0) and moto moves them
    to the DLQ after MAX_RECEIVES receives.
    """

    s3: S3Client
    sqs: SQSClient
    urls: dict[str, str]
    arns: dict[str, str]

    def pump(self, context: FakeContext, max_rounds: int = 50) -> None:
        for _ in range(max_rounds):
            delivered = 0
            for name in QUEUES:
                messages = self.sqs.receive_message(
                    QueueUrl=self.urls[name], MaxNumberOfMessages=10
                ).get("Messages", [])
                if not messages:
                    continue
                delivered += len(messages)
                event = {
                    "Records": [
                        {
                            "messageId": message["MessageId"],
                            "receiptHandle": message["ReceiptHandle"],
                            "body": message["Body"],
                            "eventSource": "aws:sqs",
                            "eventSourceARN": self.arns[name],
                        }
                        for message in messages
                    ]
                }
                response = lambda_function.lambda_handler(event, context)
                failed = {item["itemIdentifier"] for item in response["batchItemFailures"]}
                for message in messages:
                    if message["MessageId"] not in failed:
                        self.sqs.delete_message(
                            QueueUrl=self.urls[name], ReceiptHandle=message["ReceiptHandle"]
                        )
            if delivered == 0:
                return
        raise AssertionError(f"queues did not drain in {max_rounds} rounds")

    def depth(self, name: str) -> int:
        attributes = self.sqs.get_queue_attributes(
            QueueUrl=self.urls[name], AttributeNames=["ApproximateNumberOfMessages"]
        )["Attributes"]
        return int(attributes["ApproximateNumberOfMessages"])


def _create_queue(sqs: SQSClient, name: str, dlq_arn: str | None = None) -> tuple[str, str]:
    attributes: dict[QueueAttributeNameType, str] = {"VisibilityTimeout": "0"}
    if dlq_arn is not None:
        attributes["RedrivePolicy"] = json.dumps(
            {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": MAX_RECEIVES}
        )
    url = sqs.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    return url, arn


@pytest.fixture
def wired(s3: S3Client, monkeypatch: pytest.MonkeyPatch) -> Wired:
    sqs = boto3.client("sqs", region_name=REGION)
    urls: dict[str, str] = {}
    arns: dict[str, str] = {}
    for family in ("raw", "events"):
        urls[f"{family}_dlq"], arns[f"{family}_dlq"] = _create_queue(sqs, f"{family}-dlq")
        urls[family], arns[family] = _create_queue(sqs, family, arns[f"{family}_dlq"])

    s3.put_bucket_notification_configuration(
        Bucket=BUCKET,
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "QueueArn": arns[family],
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {
                        "Key": {"FilterRules": [{"Name": "prefix", "Value": f"{family}/staging/"}]}
                    },
                }
                for family in ("raw", "events")
            ]
        },
    )

    for name in QUEUES:
        monkeypatch.setenv(ARN_VARIABLES[name], arns[name])
    reset_caches()
    return Wired(s3=s3, sqs=sqs, urls=urls, arns=arns)


@pytest.fixture(autouse=True)
def reinvoked(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record ingest self-invokes instead of calling Lambda. Returns the ARNs invoked."""
    arns: list[str] = []

    def record(context: FakeContext) -> None:
        arns.append(context.invoked_function_arn)

    monkeypatch.setattr("pipeline.ingest.reinvoke", record)
    return arns


@pytest.fixture
def processed(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Replace the MISP logic with a recorder and return what it received."""
    seen: list[dict[str, Any]] = []
    record: Callable[[dict[str, Any]], None] = seen.append
    monkeypatch.setattr("pipeline.legacy.process_event", record)
    return seen
