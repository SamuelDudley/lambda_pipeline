"""Exception types that drive the retry and error paths."""


class PipelineError(Exception):
    """Base class for pipeline failures."""


class PermanentError(PipelineError):
    """The input can never succeed (corrupt file, unexpected key). Do not retry."""


class DeadlineExceeded(PipelineError):
    """Work stopped early because the invocation is about to time out."""


class ObjectGone(PipelineError):
    """The object no longer exists, normally because a duplicate delivery already handled it."""
