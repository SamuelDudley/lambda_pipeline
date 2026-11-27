"""PLACEHOLDER for the existing single-event MISP code.

Replace the two function bodies with the existing logic:

* ``process_event`` takes one supplied event, builds the MISP object and writes it.
  It must raise on failure; the pipeline relies on that for retries.
* ``handle`` is the current handler body, kept so the direct NiFi invoke keeps working
  until cutover. Delete it (and the non-SQS branch in lambda_function.py) afterwards.
"""

from typing import Any

from pipeline.deadline import LambdaContext


def process_event(event: dict[str, Any]) -> None:
    """Transform one event into a MISP object and write it to MISP."""
    raise NotImplementedError("replace with the existing MISP logic")


def handle(event: dict[str, Any], context: LambdaContext) -> Any:
    """Existing behaviour for a direct invoke from NiFi."""
    process_event(event)
    return {"status": "ok"}
