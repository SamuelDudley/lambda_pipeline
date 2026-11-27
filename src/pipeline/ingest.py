"""Lambda 1: list the supplier bucket, copy to raw/staging, delete the source.

Copies are server-side, so no object data passes through the function. Pages of keys
are spread across worker processes, each running a thread pool, because a single Python
process cannot issue S3 requests fast enough on its own.

Lambda has no shared memory device, so ``multiprocessing.Pool`` and
``ProcessPoolExecutor`` do not work there. This module uses ``Process`` and ``Pipe``.
"""

import contextlib
import logging
import multiprocessing
import os
import time
from collections import deque
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from itertools import batched
from multiprocessing.connection import Connection, wait
from multiprocessing.process import BaseProcess
from typing import Any, Literal

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from pipeline import keys, s3util
from pipeline.config import IngestConfig, ingest_config
from pipeline.deadline import Deadline, LambdaContext
from pipeline.models import IngestResult, PageResult

log = logging.getLogger(__name__)

type Item = tuple[str, datetime]
type Outcome = Literal["copied", "failed", "skipped", "gone"]

_DELETE_BATCH = 1000
_JOIN_TIMEOUT_S = 5.0


def run(context: LambdaContext) -> dict[str, Any]:
    """Run one ingest pass and return its totals.

    Stops listing once the deadline is near and re-invokes itself to carry on. Anything
    not yet copied is still in the supplier bucket.
    """
    config = ingest_config()
    deadline = Deadline(context, config.margin_ms)
    result = IngestResult()
    log.info(
        "ingest starting: vcpus=%s processes=%d threads_per_process=%d time_budget_s=%.0f",
        os.process_cpu_count(),
        config.processes,
        config.threads,
        deadline.remaining_ms() / 1000,
    )
    started = time.monotonic()

    if config.processes == 1:
        _run_inline(config, deadline, result)
    else:
        _run_pool(config, deadline, result)

    elapsed = time.monotonic() - started
    log.info(
        "ingest finished: %s elapsed_s=%.1f copies_per_s=%.0f",
        result.model_dump_json(),
        elapsed,
        result.copied / elapsed if elapsed > 0 else 0.0,
    )
    if result.stopped_early and config.self_invoke:
        reinvoke(context)
    return result.model_dump()


def reinvoke(context: LambdaContext) -> None:
    """Queue another run of this function, because this one ran out of time.

    The invoke is asynchronous. With reserved concurrency of 1 it is throttled until this
    invocation ends and then starts about a second later. A failure here is only logged:
    the next scheduled run picks the work up regardless.
    """
    try:
        boto3.client("lambda").invoke(
            FunctionName=context.invoked_function_arn,
            InvocationType="Event",
            Payload=b'{"source": "ingest.self-invoke"}',
        )
    except (ClientError, BotoCoreError) as exc:
        log.error("could not re-invoke %s: %s", context.invoked_function_arn, exc)
        return
    log.info("stopped early, re-invoked %s", context.invoked_function_arn)


def list_pages(config: IngestConfig) -> Iterator[list[Item]]:
    """Yield the supplier bucket listing one page (up to 1,000 objects) at a time."""
    paginator = s3util.client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.source_bucket, Prefix=config.source_prefix):
        items: list[Item] = [
            (obj["Key"], obj["LastModified"])
            for obj in page.get("Contents", [])
            if not obj["Key"].endswith("/")  # folder placeholders
        ]
        if items:
            yield items


def copy_page(config: IngestConfig, items: Sequence[Item], stop_at: float) -> PageResult:
    """Copy one page to raw/staging, then delete the source objects that copied."""
    s3 = s3util.client()

    def copy_one(item: Item) -> Outcome:
        key, last_modified = item
        if time.time() >= stop_at:
            return "skipped"
        try:
            s3.copy_object(
                Bucket=config.bucket,
                Key=keys.raw_staging_key(key, last_modified),
                CopySource={"Bucket": config.source_bucket, "Key": key},
            )
        except ClientError as exc:
            if s3util.is_missing(exc):
                return "gone"
            log.error("copy failed for %s: %s", key, s3util.error_code(exc))
            return "failed"
        except BotoCoreError as exc:
            log.error("copy failed for %s: %s", key, exc)
            return "failed"
        return "copied"

    with ThreadPoolExecutor(max_workers=config.threads) as pool:
        outcomes = list(pool.map(copy_one, items))

    copied = [key for (key, _), outcome in zip(items, outcomes, strict=True) if outcome == "copied"]
    return PageResult(
        copied=len(copied),
        failed=outcomes.count("failed"),
        skipped=outcomes.count("skipped") + outcomes.count("gone"),
        delete_failed=_delete_sources(config, copied),
    )


def _delete_sources(config: IngestConfig, copied: Sequence[str]) -> int:
    """Batch-delete copied objects from the supplier bucket. Returns how many failed.

    A failed delete is not fatal: the object is copied again on the next run and
    overwrites the same key.
    """
    s3 = s3util.client()
    failures = 0
    for batch in batched(copied, _DELETE_BATCH, strict=False):
        try:
            response = s3.delete_objects(
                Bucket=config.source_bucket,
                Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
            )
        except (ClientError, BotoCoreError) as exc:
            log.error("delete of %d source objects failed: %s", len(batch), exc)
            failures += len(batch)
            continue
        for error in response.get("Errors", []):
            log.error("delete failed for %s: %s", error.get("Key"), error.get("Code"))
            failures += 1
    return failures


def _run_inline(config: IngestConfig, deadline: Deadline, result: IngestResult) -> None:
    """Single-process mode: list and copy in this process."""
    for items in list_pages(config):
        if deadline.near():
            result.stopped_early = True
            return
        result.listed += len(items)
        result.add(copy_page(config, items, deadline.stop_at()))


def _run_pool(config: IngestConfig, deadline: Deadline, result: IngestResult) -> None:
    """Multi-process mode: list here, copy in worker processes."""
    pool = _Pool(config, deadline.stop_at())
    try:
        for items in list_pages(config):
            if deadline.near():
                result.stopped_early = True
                break
            result.listed += len(items)
            for page in pool.submit(items):
                result.add(page)
        for page in pool.drain():
            result.add(page)
    finally:
        pool.close()


def _worker(conn: Connection, config: IngestConfig, stop_at: float) -> None:
    """Worker process loop: receive a page, copy it, send back the result."""
    s3util.reset_client()  # never reuse the parent's connections after a fork
    try:
        while True:
            items = conn.recv()
            if items is None:
                return
            conn.send(copy_page(config, items, stop_at))
    except EOFError:
        return
    finally:
        conn.close()


class _Pool:
    """A fixed set of worker processes, each fed one page at a time over a pipe."""

    def __init__(self, config: IngestConfig, stop_at: float) -> None:
        # Fork is the start method known to work on Lambda. This process has no other
        # threads at this point, which is what makes forking safe.
        ctx = multiprocessing.get_context("fork")
        self._processes: dict[Connection, BaseProcess] = {}
        self._idle: deque[Connection] = deque()
        self._busy: dict[Connection, int] = {}  # connection -> size of the page in flight
        for _ in range(config.processes):
            parent_end, child_end = ctx.Pipe()
            process = ctx.Process(target=_worker, args=(child_end, config, stop_at), daemon=True)
            process.start()
            child_end.close()  # so a dead worker shows up as EOF on our end
            self._processes[parent_end] = process
            self._idle.append(parent_end)

    def submit(self, items: Sequence[Item]) -> list[PageResult]:
        """Hand a page to an idle worker, waiting for one if all are busy.

        Returns any results collected while waiting.
        """
        results: list[PageResult] = []
        while True:
            while not self._idle:
                results.extend(self._collect())
            conn = self._idle.popleft()
            try:
                conn.send(list(items))
            except OSError:
                log.error("ingest worker died before accepting a page")
                self._retire(conn)
                continue
            self._busy[conn] = len(items)
            return results

    def drain(self) -> list[PageResult]:
        """Wait for every page still in flight."""
        results: list[PageResult] = []
        while self._busy:
            results.extend(self._collect())
        return results

    def close(self) -> None:
        """Stop all workers. Safe to call after a failure."""
        for conn, process in self._processes.items():
            with contextlib.suppress(OSError):
                conn.send(None)
            process.join(timeout=_JOIN_TIMEOUT_S)
            if process.is_alive():
                process.terminate()
                process.join(timeout=_JOIN_TIMEOUT_S)
            conn.close()
        self._processes.clear()
        self._idle.clear()
        self._busy.clear()

    def _collect(self) -> list[PageResult]:
        """Block until at least one busy worker reports back."""
        if not self._busy:
            raise RuntimeError("no ingest workers left alive")
        results: list[PageResult] = []
        for ready in wait(list(self._busy)):
            if not isinstance(ready, Connection):
                continue
            size = self._busy.pop(ready)
            try:
                results.append(PageResult.model_validate(ready.recv()))
            except EOFError, OSError:
                # The worker died mid-page. Its objects are still in the supplier bucket.
                log.error("ingest worker died with a page of %d objects in flight", size)
                results.append(PageResult(failed=size))
                self._retire(ready)
                continue
            self._idle.append(ready)
        return results

    def _retire(self, conn: Connection) -> None:
        process = self._processes.pop(conn, None)
        if process is not None:
            process.join(timeout=_JOIN_TIMEOUT_S)
        conn.close()
