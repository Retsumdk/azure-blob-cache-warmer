"""Retry classification and backoff arithmetic."""

from __future__ import annotations

import random

import pytest

from azure_blob_cache_warmer.retry import (
    Attempt,
    RetryLog,
    RetryPolicy,
    is_retryable,
    retry_after_seconds,
    run_with_retries,
)


def test_throttling_statuses_are_retryable() -> None:
    assert is_retryable(429, None)
    assert is_retryable(503, None)
    assert is_retryable(500, "InternalError")
    assert not is_retryable(400, None)
    assert not is_retryable(404, "BlobNotFound")


def test_fatal_code_beats_a_retryable_status() -> None:
    """Azure wraps auth failures in 500s; retrying them only burns the budget."""
    assert not is_retryable(500, "AuthenticationFailed")
    assert not is_retryable(503, "SignatureDoesNotMatch")


def test_unknown_code_is_not_retried() -> None:
    assert not is_retryable(400, "SomeNewErrorCode")
    assert is_retryable(400, "ServerBusy")


def test_transport_errors_are_retryable() -> None:
    assert is_retryable(None, None, transport_error=True)
    assert not is_retryable(None, None)


def test_retry_after_prefers_milliseconds() -> None:
    headers = {"Retry-After": "30", "x-ms-retry-after-ms": "1500"}
    assert retry_after_seconds(headers) == 1.5


def test_retry_after_accepts_seconds_and_dates() -> None:
    assert retry_after_seconds({"retry-after": "7"}) == 7.0
    assert retry_after_seconds({"retry-after": "Mon, 01 Jan 1990 00:00:00 GMT"}) == 0.0
    assert retry_after_seconds({}) is None
    assert retry_after_seconds({"retry-after": "soon"}) is None


def test_policy_validates_its_arguments() -> None:
    with pytest.raises(ValueError, match="attempts"):
        RetryPolicy(attempts=0)
    with pytest.raises(ValueError, match="base_delay"):
        RetryPolicy(base_delay=-1)
    with pytest.raises(ValueError, match="factor"):
        RetryPolicy(factor=0.5)


def test_delay_grows_and_is_capped() -> None:
    policy = RetryPolicy(base_delay=1.0, factor=2.0, max_delay=5.0, jitter=False)
    assert [policy.delay_for(n) for n in (1, 2, 3, 4)] == [1.0, 2.0, 4.0, 5.0]


def test_jitter_is_bounded_by_the_raw_delay() -> None:
    policy = RetryPolicy(base_delay=2.0, factor=2.0, max_delay=8.0, jitter=True)
    generator = random.Random(7)
    assert 0.0 <= policy.delay_for(1, rng=generator) <= 2.0
    assert 0.0 <= policy.delay_for(5, rng=generator) <= 8.0


def test_run_with_retries_returns_the_first_success() -> None:
    calls: list[int] = []

    def operation(attempt: int) -> str:
        calls.append(attempt)
        if attempt < 3:
            raise RuntimeError("boom")
        return "done"

    sleeps: list[float] = []
    result = run_with_retries(
        operation,
        policy=RetryPolicy(attempts=5, base_delay=1.0, jitter=False),
        classify=lambda exc: (True, None, str(exc)),
        sleep=sleeps.append,
    )
    assert result == "done"
    assert calls == [1, 2, 3]
    assert sleeps == [1.0, 2.0]


def test_run_with_retries_honours_a_server_hint() -> None:
    sleeps: list[float] = []

    def operation(attempt: int) -> str:
        if attempt == 1:
            raise RuntimeError("slow down")
        return "ok"

    run_with_retries(
        operation,
        policy=RetryPolicy(attempts=3),
        classify=lambda exc: (True, 4.0, str(exc)),
        sleep=sleeps.append,
    )
    assert sleeps == [4.0]


def test_run_with_retries_reraises_after_exhaustion() -> None:
    def operation(attempt: int) -> None:
        raise RuntimeError(f"fail {attempt}")

    with pytest.raises(RuntimeError, match="fail 3"):
        run_with_retries(
            operation,
            policy=RetryPolicy(attempts=3, base_delay=0.0, jitter=False),
            classify=lambda exc: (True, None, str(exc)),
            sleep=lambda seconds: None,
        )


def test_run_with_retries_stops_on_a_non_retryable_error() -> None:
    calls: list[int] = []

    def operation(attempt: int) -> None:
        calls.append(attempt)
        raise ValueError("fatal")

    with pytest.raises(ValueError, match="fatal"):
        run_with_retries(
            operation,
            policy=RetryPolicy(attempts=5),
            classify=lambda exc: (False, None, str(exc)),
            sleep=lambda seconds: None,
        )
    assert calls == [1]


def test_attempts_are_reported_to_the_caller() -> None:
    seen: list[Attempt] = []

    def operation(attempt: int) -> str:
        if attempt < 2:
            raise RuntimeError("again")
        return "ok"

    run_with_retries(
        operation,
        policy=RetryPolicy(attempts=3, base_delay=0.0, jitter=False),
        classify=lambda exc: (True, None, str(exc)),
        sleep=lambda seconds: None,
        on_attempt=seen.append,
    )
    assert len(seen) == 1
    assert seen[0].number == 1


def test_retry_log_counts_attempts() -> None:
    log = RetryLog()
    log.add(Attempt(1, 503, "ServerBusy", 0.1, "throttled"))
    assert log.count == 1
