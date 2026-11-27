"""Exercises the multi-process copy path.

moto's in-process mock is not shared with forked workers, so this test runs a local
moto server and points every process at it.
"""

from collections.abc import Iterator
from typing import TYPE_CHECKING

import boto3
import pytest
from moto.server import ThreadedMotoServer

import lambda_function
from conftest import BUCKET, REGION, SOURCE, FakeContext, list_keys, make_buckets

if TYPE_CHECKING:
    from types_boto3_s3 import S3Client

OBJECTS = 2_500  # three listing pages


@pytest.fixture
def server_s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[S3Client]:
    server = ThreadedMotoServer(port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    monkeypatch.setenv("AWS_ENDPOINT_URL", f"http://{host}:{port}")
    try:
        client = boto3.client("s3", region_name=REGION)
        make_buckets(client)
        yield client
    finally:
        server.stop()


def test_ingest_across_worker_processes(
    server_s3: S3Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("INGEST_PROCESSES", "3")
    monkeypatch.setenv("INGEST_THREADS", "16")
    for index in range(OBJECTS):
        server_s3.put_object(Bucket=SOURCE, Key=f"feed/{index:05d}.json", Body=b"[]")

    result = lambda_function.ingest_handler({}, FakeContext())

    assert result["listed"] == OBJECTS and result["copied"] == OBJECTS
    assert result["failed"] == 0 and result["delete_failed"] == 0
    assert list_keys(server_s3, SOURCE) == []
    assert len(list_keys(server_s3, BUCKET, "raw/staging/")) == OBJECTS
