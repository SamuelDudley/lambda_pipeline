"""S3 key layout.

    raw/<stage>/<yyyy>/<mm>/<dd>/<source key>
    events/<stage>/<yyyy>/<mm>/<dd>/<source key>/<index>.jsonl.gz

Stages are ``staging``, ``processed`` and ``error``. The date comes from the
supplier object's LastModified and the index from the event's position in the
file, so a retry always lands on the same key.
"""

from datetime import UTC, datetime
from typing import Literal

from pipeline.errors import PermanentError

type Family = Literal["raw", "events"]
type Stage = Literal["staging", "processed", "error"]

_FAMILIES: frozenset[str] = frozenset({"raw", "events"})


def raw_staging_key(source_key: str, last_modified: datetime) -> str:
    """Key under raw/staging for a supplier object."""
    day = last_modified.astimezone(UTC)
    return f"raw/staging/{day:%Y/%m/%d}/{source_key.lstrip('/')}"


def _split_staging(key: str) -> tuple[str, str]:
    """Return (family, rest) for a staging key, or raise if it is not one."""
    parts = key.split("/", 2)
    if len(parts) != 3 or parts[0] not in _FAMILIES or parts[1] != "staging" or not parts[2]:
        raise PermanentError(f"not a staging key: {key!r}")
    return parts[0], parts[2]


def with_stage(key: str, stage: Stage) -> str:
    """Swap the stage segment of a staging key, keeping everything else."""
    family, rest = _split_staging(key)
    return f"{family}/{stage}/{rest}"


def event_key(raw_key: str, index: int) -> str:
    """Key under events/staging for the event at ``index`` of a raw staging file."""
    family, rest = _split_staging(raw_key)
    if family != "raw":
        raise PermanentError(f"not a raw staging key: {raw_key!r}")
    return f"events/staging/{rest}/{index:04d}.jsonl.gz"
