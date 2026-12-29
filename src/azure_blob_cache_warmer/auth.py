"""Credential signing for the Azure Blob Storage REST API.

Three credential shapes cover every deployment this tool needs:

* **Shared Key** — the account key, HMAC-SHA256 over a canonicalised request
  (:class:`SharedKeyCredential`). This is the shape that gets copied wrong, because the
  canonical string has five easily-missed rules: header names lowercased, ``x-ms-*``
  headers sorted and joined with ``\\n``, repeated query values comma-joined, the
  resource path prefixed with the account name, and ``Content-Length`` left empty when
  the body is empty (required since API version 2015-02-21).
* **SAS** — a pre-signed query string; nothing to compute, only to append.
* **Anonymous** — public containers; no headers at all.

Only Shared Key needs code, so only Shared Key has a class here. The other two are
represented by :class:`NoCredential`, which keeps the client's call site uniform.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
from collections.abc import Iterable
from datetime import UTC, datetime
from typing import Protocol

from .errors import ConfigError
from .models import Request, format_http_date

__all__ = [
    "Credential",
    "NoCredential",
    "SharedKeyCredential",
    "canonicalized_headers",
    "canonicalized_resource",
    "string_to_sign",
]

#: Headers folded into CanonicalizedHeaders, in the order the spec lists them.
SIGNED_HEADERS: tuple[str, ...] = (
    "content-encoding",
    "content-language",
    "content-length",
    "content-md5",
    "content-type",
    "date",
    "if-modified-since",
    "if-match",
    "if-none-match",
    "if-unmodified-since",
    "range",
)


class Credential(Protocol):
    """Anything that can prepare a request for the wire."""

    def sign(self, request: Request) -> Request:
        """Return the request with authentication applied."""


class NoCredential:
    """Anonymous access, or a SAS that already lives in the query string."""

    def sign(self, request: Request) -> Request:
        return request


def canonicalized_headers(headers: dict[str, str]) -> str:
    """Return the ``x-ms-*`` header block of the canonical string.

    Names are lowercased and sorted; values are trimmed and internal whitespace runs
    collapse to a single space, which is what Azure does server-side.
    """
    lowered = {key.lower(): value for key, value in headers.items()}
    lines = [
        f"{key}:{' '.join(lowered[key].split())}"
        for key in sorted(lowered)
        if key.startswith("x-ms-")
    ]
    return "\n".join(lines)


def canonicalized_resource(account: str, path: str, query: Iterable[tuple[str, str]] = ()) -> str:
    """Return the resource block: ``/account/path`` plus sorted query parameters.

    Repeated parameters are comma-joined in value order, matching the shared-key spec.
    """
    resource = f"/{account}{path or '/'}"
    grouped: dict[str, list[str]] = {}
    for key, value in query:
        grouped.setdefault(key.lower(), []).append(value)
    for key in sorted(grouped):
        resource += f"\n{key}:{','.join(sorted(grouped[key]))}"
    return resource


def string_to_sign(request: Request, account: str) -> str:
    """Build the canonical string for a Shared Key request."""
    headers = {key.lower(): value for key, value in request.headers.items()}
    parts: list[str] = [request.method.upper()]
    for name in SIGNED_HEADERS:
        value = headers.get(name, "")
        if name == "content-length" and value in {"", "0"}:
            # Azure requires an empty field for zero-length bodies since 2015-02-21;
            # sending "0" produces a 403 SignatureDoesNotMatch that looks like a bad key.
            value = ""
        parts.append(value)
    parts.append(canonicalized_headers(request.headers))
    parts.append(canonicalized_resource(account, request.path, request.query))
    return "\n".join(parts)


class SharedKeyCredential:
    """Sign requests with an account key."""

    def __init__(
        self,
        account: str,
        key: str,
        *,
        api_version: str = "2024-08-04",
        clock: datetime | None = None,
    ) -> None:
        if not account:
            raise ConfigError("account name is required for Shared Key signing")
        try:
            decoded = base64.b64decode(key, validate=True)
        except Exception as exc:
            raise ConfigError(
                "the shared key is not valid base64",
                hint="copy the key from the portal's 'Access keys' blade without whitespace",
            ) from exc
        if not decoded:
            raise ConfigError("the shared key is empty")
        self.account = account
        self._key = decoded
        self.api_version = api_version
        self._clock = clock

    def _now(self) -> datetime:
        return self._clock if self._clock is not None else datetime.now(UTC)

    def sign(self, request: Request) -> Request:
        signed = request.copy()
        if not signed.header("x-ms-date"):
            signed.set_header("x-ms-date", format_http_date(self._now()))
        if not signed.header("x-ms-version"):
            signed.set_header("x-ms-version", self.api_version)
        # Content-Length must be present for the canonical string to match, but http.client
        # computes it, so it is set here and re-used verbatim on the wire.
        signed.set_header("Content-Length", str(len(signed.body)))
        canonical = string_to_sign(signed, self.account)
        digest = hmac.new(self._key, canonical.encode("utf-8"), hashlib.sha256).digest()
        signed.set_header(
            "Authorization",
            f"SharedKey {self.account}:{base64.b64encode(digest).decode('ascii')}",
        )
        return signed


def sign_with_key(key: str, canonical: str) -> str:
    """Sign an arbitrary canonical string — the primitive, exposed for tests and tooling."""
    digest = hmac.new(base64.b64decode(key), canonical.encode("utf-8"), hashlib.sha256).digest()
    return base64.b64encode(digest).decode("ascii")
