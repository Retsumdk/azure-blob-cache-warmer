"""Azure Blob Storage client: URL construction, signing, retries, error mapping.

This layer knows Azure and nothing about caching. It exists so that every call has the
same three properties:

* the request is built in one place (path prefix, SAS query, ``x-ms-version``), so an
  Azurite endpoint with a path prefix works without special cases downstream;
* a non-2xx answer becomes a typed exception *before* retry logic sees it, which is what
  makes "retry only what Azure says is retryable" possible;
* downloads stream, and the retry count is only honoured while zero bytes have been
  written — after that the caller resumes with a ``Range`` header, because replaying a
  sink that already received half a blob is how corrupt caches are born.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from .auth import Credential, NoCredential, SharedKeyCredential
from .errors import (
    AuthError,
    ConfigError,
    ConflictError,
    HttpError,
    NotFoundError,
    ParseError,
    RangeError,
    ServerError,
    ThrottledError,
    TransportError,
    WarmerError,
)
from .models import (
    BlobPage,
    BlobRef,
    Request,
    normalize_etag,
    parse_blob_list,
    parse_blob_properties,
    parse_error_body,
    quote_blob_name,
    quote_etag,
)
from .retry import RetryLog, RetryPolicy, is_retryable, retry_after_seconds, run_with_retries
from .transport import DownloadResult, Response, Transport, UrllibTransport

__all__ = ["USER_AGENT", "BlobClient", "ClientConfig"]

USER_AGENT = "azure-blob-cache-warmer/1.0.0 (+https://github.com/Retsumdk/azure-blob-cache-warmer)"

DEFAULT_API_VERSION = "2024-08-04"


@dataclass(frozen=True, slots=True)
class ClientConfig:
    """Everything needed to talk to one account."""

    account: str
    endpoint: str | None = None
    key: str | None = field(default=None, repr=False)
    sas: str | None = field(default=None, repr=False)
    api_version: str = DEFAULT_API_VERSION
    timeout: float = 30.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    user_agent: str = USER_AGENT
    anonymous: bool = False

    def __post_init__(self) -> None:
        if not self.account:
            raise ConfigError("an account name is required")
        if not re.fullmatch(r"[a-z0-9]{3,24}", self.account):
            raise ConfigError(
                f"{self.account!r} is not a valid storage account name",
                hint="Azure account names are 3-24 lowercase letters and digits",
            )
        if self.key and self.sas:
            raise ConfigError(
                "a shared key and a SAS cannot both be used",
                hint="pass --key (account key) or --sas (pre-signed query), not both",
            )
        if not self.key and not self.sas and not self.anonymous:
            raise ConfigError(
                "no credential configured",
                hint=(
                    "pass --key, --sas, or set ABW_KEY / ABW_SAS; "
                    "use --anonymous for public containers"
                ),
            )

    @property
    def base_url(self) -> str:
        endpoint = self.endpoint or f"https://{self.account}.blob.core.windows.net"
        return endpoint.rstrip("/")

    @property
    def base_path(self) -> str:
        """Path prefix of the endpoint (non-empty for Azurite-style URLs)."""
        return urlsplit(self.base_url).path.rstrip("/")

    @property
    def authority(self) -> tuple[str, str, int | None]:
        parts = urlsplit(self.base_url)
        host = parts.hostname or ""
        if not host:
            raise ConfigError(f"endpoint {self.endpoint!r} has no host")
        return parts.scheme or "https", host, parts.port

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> ClientConfig:
        """Build a config from ``ABW_*`` variables."""
        env = os.environ if environ is None else environ
        account = env.get("ABW_ACCOUNT", "").strip()
        if not account:
            raise ConfigError(
                "ABW_ACCOUNT is not set",
                hint="export ABW_ACCOUNT=<storage account> and ABW_KEY=<key> or ABW_SAS=<sas>",
            )
        attempts = env.get("ABW_RETRIES", "").strip()
        timeout = env.get("ABW_TIMEOUT", "").strip()
        return cls(
            account=account,
            endpoint=env.get("ABW_ENDPOINT") or None,
            key=env.get("ABW_KEY") or None,
            sas=env.get("ABW_SAS") or None,
            api_version=env.get("ABW_API_VERSION") or DEFAULT_API_VERSION,
            timeout=float(timeout) if timeout else 30.0,
            retry=RetryPolicy(attempts=int(attempts)) if attempts else RetryPolicy(),
        )

    def with_overrides(self, **changes: Any) -> ClientConfig:
        """Return a copy with selected fields replaced (``None`` values ignored)."""
        clean = {key: value for key, value in changes.items() if value is not None}
        return replace(self, **clean)

    def describe(self) -> dict[str, Any]:
        """Redacted view for ``abw config``."""
        return {
            "account": self.account,
            "endpoint": self.base_url,
            "api_version": self.api_version,
            "timeout": self.timeout,
            "retries": self.retry.attempts,
            "auth": "shared-key" if self.key else ("sas" if self.sas else "anonymous"),
        }


class BlobClient:
    """A thin, typed wrapper over the Blob service REST API."""

    def __init__(
        self,
        config: ClientConfig,
        *,
        transport: Transport | None = None,
        credential: Credential | None = None,
        sleep: Callable[[float], None] | None = None,
    ) -> None:
        self.config = config
        self.transport: Transport = transport or UrllibTransport(
            timeout=config.timeout, max_buffered_bytes=8 * 1024 * 1024
        )
        if credential is not None:
            self.credential: Credential = credential
        elif config.key:
            self.credential = SharedKeyCredential(config.account, config.key)
        else:
            self.credential = NoCredential()
        self._sas_query: tuple[tuple[str, str], ...] = tuple(
            parse_qsl(config.sas.lstrip("?"), keep_blank_values=True) if config.sas else []
        )
        self._sleep = sleep
        self.retry_log = RetryLog()
        self._scheme, self._host, self._port = config.authority

    # -- request plumbing ----------------------------------------------------

    def _path(self, *parts: str) -> str:
        suffix = "".join(f"/{part}" for part in parts if part)
        return f"{self.config.base_path}{suffix}" or "/"

    def _prepare(self, request: Request) -> Request:
        request.set_header("User-Agent", self.config.user_agent)
        request.set_header("x-ms-version", self.config.api_version)
        if self._sas_query:
            request.query = tuple(request.query) + self._sas_query
        return self.credential.sign(request)

    def _request(
        self,
        method: str,
        container: str | None,
        name: str | None = None,
        *,
        query: tuple[tuple[str, str], ...] = (),
        headers: dict[str, str] | None = None,
    ) -> Request:
        # A blob name may contain '/', so it is quoted as a path segment sequence rather
        # than as one component; the container name never needs quoting.
        if container and name:
            path = f"{self._path(container)}/{quote_blob_name(name)}"
        elif container:
            path = self._path(container)
        else:
            path = self.config.base_path or "/"
        request = Request(
            method=method,
            host=self._host,
            path=path or "/",
            query=query,
            headers=dict(headers or {}),
            scheme=self._scheme,
            port=self._port,
        )
        return self._prepare(request)

    def _map_error(
        self, status: int, headers: dict[str, str], body: bytes, request_id: str | None
    ) -> WarmerError:
        code, message = parse_error_body(body)
        code = headers.get("x-ms-error-code") or code
        wait = retry_after_seconds(headers)
        if status in (401, 403):
            return AuthError(
                status, code=code, message=message, request_id=request_id, retry_after=wait
            )
        if status == 404:
            return NotFoundError(
                status, code=code, message=message, request_id=request_id, retry_after=wait
            )
        if status in (409, 412):
            return ConflictError(
                status, code=code, message=message, request_id=request_id, retry_after=wait
            )
        if status == 416:
            return RangeError(
                f"range not satisfiable for the requested blob ({code or 'HTTP 416'})"
            )
        if status in (429, 503):
            return ThrottledError(
                status,
                code=code,
                message=message,
                request_id=request_id,
                retry_after=wait,
                hint=(
                    "the account is throttled; lower --concurrency "
                    "or wait out the retry-after window"
                ),
            )
        if status >= 500:
            return ServerError(
                status, code=code, message=message, request_id=request_id, retry_after=wait
            )
        return HttpError(
            status, code=code, message=message, request_id=request_id, retry_after=wait
        )

    def _classify(self, exc: BaseException) -> tuple[bool, float | None, str]:
        if isinstance(exc, HttpError):
            return is_retryable(exc.status, exc.code), exc.retry_after, str(exc)
        if isinstance(exc, TransportError):
            return True, None, str(exc)
        return False, None, str(exc)

    def _send(self, request: Request, *, accept: tuple[int, ...] = (200,)) -> Response:
        def attempt(_: int) -> Response:
            response = self.transport.send(request)
            if response.status in accept:
                return response
            raise self._map_error(
                response.status, response.headers, response.body, response.request_id
            )

        return run_with_retries(
            attempt,
            policy=self.config.retry,
            classify=self._classify,
            sleep=self._sleep or _default_sleep,
            on_attempt=self.retry_log.add,
        )

    # -- listing -------------------------------------------------------------

    def list_page(
        self,
        container: str,
        *,
        prefix: str | None = None,
        marker: str | None = None,
        page_size: int = 500,
        include_metadata: bool = True,
    ) -> BlobPage:
        """Fetch one page of ``List Blobs``."""
        if not 1 <= page_size <= 5000:
            raise ValueError("page_size must be between 1 and 5000")
        query: list[tuple[str, str]] = [
            ("restype", "container"),
            ("comp", "list"),
            ("maxresults", str(page_size)),
        ]
        if prefix:
            query.append(("prefix", prefix))
        if marker:
            query.append(("marker", marker))
        if include_metadata:
            query.append(("include", "metadata"))
        response = self._send(self._request("GET", container, query=tuple(query)))
        return parse_blob_list(response.body, container)

    def list_blobs(
        self,
        container: str,
        *,
        prefix: str | None = None,
        page_size: int = 500,
        max_pages: int = 1000,
    ) -> Iterator[BlobRef]:
        """Yield every blob under ``prefix``, following ``NextMarker``."""
        marker: str | None = None
        seen: set[str] = set()
        for _ in range(max_pages):
            page = self.list_page(container, prefix=prefix, marker=marker, page_size=page_size)
            yield from page.blobs
            if not page.next_marker:
                return
            if page.next_marker in seen:
                raise ParseError(
                    "the service repeated a listing marker; the listing would never end",
                    hint="this endpoint is not faithful to the Blob API; page size may be ignored",
                )
            seen.add(page.next_marker)
            marker = page.next_marker
        raise ParseError(
            f"listing stopped after {max_pages} pages",
            hint="raise --max-pages or narrow the prefix",
        )

    # -- metadata ------------------------------------------------------------

    def head(self, container: str, name: str) -> BlobRef:
        """Fetch properties for one blob."""
        response = self._send(
            self._request("HEAD", container, name, headers={"Content-Length": "0"})
        )
        ref = parse_blob_properties(response.headers, container, name)
        if ref.etag == "":
            return BlobRef(container=container, name=name, size=ref.size)
        return ref

    def exists(self, container: str, name: str) -> bool:
        try:
            self.head(container, name)
        except NotFoundError:
            return False
        return True

    # -- transfer ------------------------------------------------------------

    def download(
        self,
        ref: BlobRef,
        sink: Callable[[bytes], None],
        *,
        if_none_match: str | None = None,
        if_match: str | None = None,
        range_start: int | None = None,
        accept: tuple[int, ...] = (200, 206, 304),
    ) -> DownloadResult:
        """Stream a blob to ``sink``.

        Retries are only attempted while the sink has received nothing: once bytes have
        landed, the caller owns the partial file and resumes with ``range_start``.
        """
        headers: dict[str, str] = {}
        if if_none_match:
            headers["If-None-Match"] = quote_etag(if_none_match)
        if range_start is not None and range_start > 0:
            headers["x-ms-range"] = f"bytes={range_start}-"
            if if_match:
                headers["x-ms-if-range"] = quote_etag(if_match)
        elif if_match:
            headers["If-Match"] = quote_etag(if_match)
        request = self._request("GET", ref.container, ref.name, headers=headers)

        written = 0

        def counted(chunk: bytes) -> None:
            nonlocal written
            written += len(chunk)
            sink(chunk)

        def attempt(_: int) -> DownloadResult:
            nonlocal written
            written = 0
            result = self.transport.download(request, counted)
            if result.status in accept:
                return result
            raise self._map_error(result.status, result.headers, b"", result.request_id)

        def classify(exc: BaseException) -> tuple[bool, float | None, str]:
            retryable, wait, detail = self._classify(exc)
            if written > 0 and not isinstance(exc, HttpError):
                # Mid-stream failure: replaying the sink would duplicate bytes.
                return False, None, detail
            return retryable, wait, detail

        return run_with_retries(
            attempt,
            policy=self.config.retry,
            classify=classify,
            sleep=self._sleep or _default_sleep,
            on_attempt=self.retry_log.add,
        )

    def close(self) -> None:
        closer = getattr(self.transport, "close", None)
        if callable(closer):
            closer()


def _default_sleep(seconds: float) -> None:
    import time

    time.sleep(seconds)


def etag_matches(left: str | None, right: str | None) -> bool:
    """Compare two ETags ignoring quoting and weak markers."""
    return normalize_etag(left) == normalize_etag(right) and bool(normalize_etag(left))
