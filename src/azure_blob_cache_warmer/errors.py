"""Typed exceptions raised by :mod:`azure_blob_cache_warmer`.

Every failure the package can produce is a :class:`WarmerError` subclass, and every
subclass carries a ``hint``: the single sentence a caller needs to act on. That matters
for a prefetch tool, because the interesting failures are not crashes — they are the
ones you swallow inside a worker pool. If a blob 412s because someone overwrote it
mid-download, or the cache hits a 403 because the SAS expired at 02:00, the operator
needs the reason and the fix in the same log line, not a stack trace from a thread.

The hierarchy separates three questions:

* Did the service reject us? (:class:`AuthError`, :class:`NotFoundError`,
  :class:`ConflictError`, :class:`ThrottledError`, :class:`ServerError`)
* Did the bytes fail? (:class:`IntegrityError`, :class:`RangeError`)
* Did the local cache refuse? (:class:`BudgetError`, :class:`LockTimeout`,
  :class:`CacheCorruptError`)
"""

from __future__ import annotations

__all__ = [
    "AuthError",
    "BudgetError",
    "CacheCorruptError",
    "ConfigError",
    "ConflictError",
    "HttpError",
    "IntegrityError",
    "LockTimeout",
    "ManifestError",
    "NotFoundError",
    "ParseError",
    "RangeError",
    "ServerError",
    "ThrottledError",
    "TransportError",
    "WarmerError",
]


class WarmerError(Exception):
    """Base class for every error raised by this package."""

    hint = ""

    def __init__(self, message: str, *, hint: str | None = None) -> None:
        super().__init__(message)
        if hint is not None:
            self.hint = hint

    def describe(self) -> str:
        """Return ``message (hint: …)`` when a hint is available."""
        base = str(self)
        return f"{base} (hint: {self.hint})" if self.hint else base


class ConfigError(WarmerError):
    """The caller's configuration cannot be used as given."""

    hint = "set ABW_ACCOUNT and either ABW_KEY or ABW_SAS, or pass --account/--sas"


class TransportError(WarmerError):
    """The request never produced a usable HTTP response."""

    hint = "check DNS, TLS trust and egress rules; the cache is unchanged"


class HttpError(WarmerError):
    """The service answered with a status this package maps to an exception."""

    def __init__(
        self,
        status: int,
        *,
        code: str | None = None,
        message: str = "",
        request_id: str | None = None,
        retry_after: float | None = None,
        hint: str | None = None,
    ) -> None:
        self.status = status
        self.code = code
        self.message = message
        self.request_id = request_id
        self.retry_after = retry_after
        detail = f"HTTP {status}"
        if code:
            detail += f" {code}"
        if message:
            detail += f": {message}"
        if request_id:
            detail += f" (request-id {request_id})"
        self._detail = detail
        if hint is None:
            hint = (
                "retry with a higher --retries value or lower --concurrency"
                if status >= 500 or status == 429
                else "inspect the blob name, container ACL and clock skew"
            )
        WarmerError.__init__(self, detail, hint=hint)

    def __str__(self) -> str:
        return self._detail


class AuthError(HttpError):
    """401/403 — the credential, SAS or clock is wrong."""

    hint = "regenerate the SAS or shared key; check clock skew (x-ms-date must be within 15 min)"


class NotFoundError(HttpError):
    """404 — the container or blob does not exist."""

    hint = "verify the container name and prefix; listings are case-sensitive"


class ConflictError(HttpError):
    """409/412 — the blob changed underneath the request."""

    hint = "drop the cached entry and re-fetch; the ETag moved"


class ThrottledError(HttpError):
    """429/503 — the account is being rate-limited."""

    hint = "honour the retry-after header, lower --concurrency, or request a higher egress quota"


class ServerError(HttpError):
    """5xx that is not throttling."""

    hint = "retry; if it persists, check the Azure status page for the region"


class RangeError(WarmerError):
    """A ranged request did not line up with the bytes already cached."""

    hint = "delete the .part file for that blob or run `abw verify --repair`"


class IntegrityError(WarmerError):
    """Downloaded bytes do not match the size or digest the service advertised."""

    hint = "re-fetch with --no-resume to discard the partial file"


class BudgetError(WarmerError):
    """A single object cannot fit the configured cache budget."""

    hint = "raise --budget-mb, or exclude the object with --max-blob-mb"


class LockTimeout(WarmerError):
    """Another process holds the per-blob download lock."""

    hint = (
        "another warmer is already fetching this blob; raise --lock-timeout or lower --concurrency"
    )


class CacheCorruptError(WarmerError):
    """The cache index and the files on disk disagree."""

    hint = "run `abw verify --repair` to drop the entries whose payload is missing"


class ParseError(WarmerError):
    """A service response could not be understood."""

    hint = "the endpoint may not be Azure Blob Storage; check ABW_ENDPOINT"


class ManifestError(WarmerError):
    """A manifest file is malformed."""

    hint = "each line must be a blob name; blank lines and # comments are ignored"
