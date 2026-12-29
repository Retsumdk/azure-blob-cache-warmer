"""Retry classification and backoff.

The rule this module exists to enforce: **a retry decision may only be made from the
service's answer, never from the text of an exception.** A ``BlobNotFound`` should fail
the first time; a ``ServerBusy`` should back off; a 500 from a load balancer with an
HTML body should back off but must not be mistaken for an Azure error code.

Two Azure-specific details are easy to get wrong and are handled here:

* ``x-ms-retry-after-ms`` (milliseconds) wins over ``Retry-After`` (seconds or an HTTP
  date), because Azure's own SDKs treat it as the authoritative hint.
* 503 is not always throttling — but for a read-only warmer every 503 is worth one
  retry, so it is classified retryable and bounded by the attempt budget.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TypeVar

from .models import parse_http_date

__all__ = [
    "Attempt",
    "RetryPolicy",
    "is_retryable",
    "retry_after_seconds",
    "run_with_retries",
]

T = TypeVar("T")

RETRYABLE_STATUS = frozenset({408, 429, 500, 502, 503, 504})

RETRYABLE_CODES = frozenset(
    {
        "InternalError",
        "InternalServerError",
        "OperationTimedOut",
        "ServerBusy",
        "ServerTimeout",
        "ServiceUnavailable",
        "ThrottlingError",
        "TimeoutError",
    }
)

FATAL_CODES = frozenset(
    {
        "AuthenticationFailed",
        "AuthorizationFailure",
        "AuthorizationPermissionMismatch",
        "BlobNotFound",
        "ContainerNotFound",
        "ConditionNotMet",
        "ConditionNotMetRead",
        "InvalidAuthenticationInfo",
        "InvalidBlobOrBlock",
        "InvalidRange",
        "InvalidResourceName",
        "Md5Mismatch",
        "NoAuthenticationInformation",
        "ResourceNotFound",
        "SignatureDoesNotMatch",
        "UnsupportedHeader",
    }
)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Bounded exponential backoff with full jitter."""

    attempts: int = 5
    base_delay: float = 0.2
    factor: float = 2.0
    max_delay: float = 20.0
    jitter: bool = True

    def __post_init__(self) -> None:
        if self.attempts < 1:
            raise ValueError("attempts must be >= 1")
        if self.base_delay < 0:
            raise ValueError("base_delay must be >= 0")
        if self.factor < 1:
            raise ValueError("factor must be >= 1")

    def delay_for(self, attempt: int, *, rng: random.Random | None = None) -> float:
        """Delay before retry number ``attempt`` (1-based)."""
        raw = min(self.max_delay, self.base_delay * (self.factor ** max(0, attempt - 1)))
        if not self.jitter:
            return raw
        generator = rng or random.Random()
        return generator.uniform(0.0, raw)


@dataclass(frozen=True, slots=True)
class Attempt:
    """One observation of a retryable failure."""

    number: int
    status: int | None
    code: str | None
    delay: float
    detail: str = ""


def is_retryable(status: int | None, code: str | None, *, transport_error: bool = False) -> bool:
    """Decide whether another attempt is justified.

    A known fatal code always loses: Azure sometimes wraps an auth failure in a 500,
    and retrying that only burns the attempt budget.
    """
    if code and code in FATAL_CODES:
        return False
    if transport_error:
        return True
    if code and code in RETRYABLE_CODES:
        return True
    if code:
        return False
    return status in RETRYABLE_STATUS if status is not None else False


def retry_after_seconds(headers: Mapping[str, str]) -> float | None:
    """Read Azure's retry hints, preferring the millisecond header."""
    lowered = {key.lower(): value for key, value in headers.items()}
    millis = lowered.get("x-ms-retry-after-ms", "")
    if millis:
        try:
            return max(0.0, float(millis) / 1000.0)
        except ValueError:
            pass
    seconds = lowered.get("retry-after", "")
    if seconds:
        try:
            return max(0.0, float(seconds))
        except ValueError:
            when = parse_http_date(seconds)
            if when is not None:
                return max(0.0, (when - datetime.now(UTC)).total_seconds())
    return None


def run_with_retries(
    operation: Callable[[int], T],
    *,
    policy: RetryPolicy,
    classify: Callable[[BaseException], tuple[bool, float | None, str]],
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
    on_attempt: Callable[[Attempt], None] | None = None,
) -> T:
    """Run ``operation`` until it answers or the attempt budget runs out.

    ``classify`` receives the exception raised by the attempt and returns
    ``(retryable, retry_after, detail)``. Keeping the classification with the caller —
    where the status code and the Azure error code are both in hand — means the backoff
    arithmetic lives in exactly one place while retry *policy* stays next to the
    protocol knowledge.
    """
    last: BaseException | None = None
    for attempt in range(1, policy.attempts + 1):
        try:
            return operation(attempt)
        except Exception as exc:
            retryable, wait, detail = classify(exc)
            last = exc
            if not retryable or attempt >= policy.attempts:
                raise
            delay = wait if wait is not None else policy.delay_for(attempt, rng=rng)
            if on_attempt is not None:
                on_attempt(Attempt(attempt, None, None, delay, detail))
            sleep(delay)
    # The loop either returns, raises from inside, or exhausts attempts on a
    # classification that asked for one more try; the guard keeps mypy honest.
    assert last is not None  # pragma: no cover
    raise last  # pragma: no cover - loop returns or raises from inside


@dataclass(slots=True)
class RetryLog:
    """Collects the retries that happened during one run, for the report."""

    attempts: list[Attempt] = field(default_factory=list)

    def add(self, attempt: Attempt) -> None:
        self.attempts.append(attempt)

    @property
    def count(self) -> int:
        return len(self.attempts)
