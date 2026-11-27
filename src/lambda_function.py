"""Lambda entrypoints. All logic lives in the pipeline package.

Handler strings:
    Lambda 1 (file moves):      lambda_function.ingest_handler
    Lambda 2 (everything else): lambda_function.lambda_handler
"""

import logging
from typing import Any

from pipeline import ingest, legacy, router
from pipeline.deadline import LambdaContext

logging.getLogger().setLevel(logging.INFO)

type Event = dict[str, Any]


def _from_sqs(event: Event) -> bool:
    """True only when every record is an SQS record."""
    records = event.get("Records")
    return (
        isinstance(records, list)
        and bool(records)
        and all(isinstance(r, dict) and r.get("eventSource") == "aws:sqs" for r in records)
    )


def lambda_handler(event: Event, context: LambdaContext) -> Any:
    """Lambda 2: raw queue, events queue, both DLQs, plus the direct NiFi invoke."""
    if _from_sqs(event):
        return router.handle(event, context)
    return legacy.handle(event, context)


def ingest_handler(event: Event, context: LambdaContext) -> dict[str, Any]:
    """Lambda 1: list the supplier bucket, copy to raw/staging, delete the source."""
    return ingest.run(context)
