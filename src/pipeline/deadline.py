"""Lambda context protocol and a deadline helper for shutdown-aware loops."""

import time
from typing import Protocol


class LambdaContext(Protocol):
    """The parts of the Lambda context object this code relies on."""

    function_name: str
    invoked_function_arn: str
    aws_request_id: str

    def get_remaining_time_in_millis(self) -> int: ...


class Deadline:
    """Tracks how long the invocation has left, less a safety margin.

    Lambda gives no signal before a timeout, so every loop asks ``near()`` before
    starting another unit of work.
    """

    def __init__(self, context: LambdaContext, margin_ms: int) -> None:
        self._context = context
        self._margin_ms = margin_ms

    def remaining_ms(self) -> int:
        """Milliseconds left before the safety margin is reached."""
        return self._context.get_remaining_time_in_millis() - self._margin_ms

    def near(self) -> bool:
        """True once no new work should be started."""
        return self.remaining_ms() <= 0

    def stop_at(self) -> float:
        """Wall-clock time (epoch seconds) at which ``near()`` turns true.

        Used to hand the deadline to worker processes, which have no context.
        """
        return time.time() + self.remaining_ms() / 1000
