"""HTTP transport: the only place sockets are touched.

The package talks to Azure through a :class:`Transport` protocol rather than through a
session object. That buys two things a cache warmer needs. First, the whole client can be
driven against an in-memory service in tests — including fault injection — with no
monkeypatching. Second, large objects are streamed to a caller-provided sink, so a 4 GB
blob never becomes a 4 GB bytes object.

Connections are kept alive per thread. A warp of eight workers warming ten thousand small
blobs would otherwise pay for ten thousand TLS handshakes; a stale keep-alive socket is a
normal event and is retried once on a fresh connection rather than surfaced as a failure.
"""

from __future__ import annotations

import hashlib
import http.client
import ssl
import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from .errors import TransportError
from .models import Request, flatten, parse_error_body

__all__ = [
    "DownloadResult",
    "Response",
    "StubTransport",
    "Transport",
    "UrllibTransport",
]

CHUNK_SIZE = 64 * 1024


@dataclass(frozen=True, slots=True)
class Response:
    """A buffered HTTP response (metadata requests only)."""

    status: int
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    request_id: str | None = None

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    @property
    def error_code(self) -> str | None:
        """Azure error code from the header, falling back to the XML body."""
        header = self.headers.get("x-ms-error-code")
        if header:
            return header
        if self.status < 400:
            return None
        code, _ = parse_error_body(self.body)
        return code

    @property
    def error_message(self) -> str:
        if self.status < 400:
            return ""
        _, message = parse_error_body(self.body)
        return message or self.body[:200].decode("utf-8", "replace")

    def header(self, name: str, default: str = "") -> str:
        return self.headers.get(name.lower(), default)


@dataclass(frozen=True, slots=True)
class DownloadResult:
    """Outcome of a streamed body transfer."""

    status: int
    headers: dict[str, str] = field(default_factory=dict)
    bytes_written: int = 0
    sha256: str = ""
    request_id: str | None = None

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    @property
    def error_code(self) -> str | None:
        header = self.headers.get("x-ms-error-code")
        if header:
            return header
        return None

    def header(self, name: str, default: str = "") -> str:
        return self.headers.get(name.lower(), default)

    @property
    def content_range(self) -> tuple[int, int, int] | None:
        """Parse ``Content-Range: bytes start-end/total``."""
        raw = self.headers.get("content-range", "")
        if not raw.startswith("bytes "):
            return None
        try:
            span, total = raw[6:].split("/", 1)
            start, end = span.split("-", 1)
            return int(start), int(end), int(total)
        except ValueError:
            return None


class Transport(Protocol):
    """Minimal contract the client depends on."""

    def send(self, request: Request) -> Response:
        """Send a request and buffer the body."""

    def download(self, request: Request, sink: Callable[[bytes], None]) -> DownloadResult:
        """Send a request and stream the body to ``sink`` in chunks."""


class UrllibTransport:
    """``http.client`` transport with per-thread keep-alive."""

    def __init__(
        self,
        *,
        timeout: float = 30.0,
        max_buffered_bytes: int = 8 * 1024 * 1024,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        if max_buffered_bytes < 1024:
            raise ValueError("max_buffered_bytes must be at least 1024")
        self.timeout = timeout
        self.max_buffered_bytes = max_buffered_bytes
        self._ssl_context = ssl_context
        self._local = threading.local()
        self._lock = threading.Lock()

    # -- connection handling -------------------------------------------------

    def _context(self) -> ssl.SSLContext:
        if self._ssl_context is None:
            with self._lock:
                if self._ssl_context is None:
                    context = ssl.create_default_context()
                    context.minimum_version = ssl.TLSVersion.TLSv1_2
                    self._ssl_context = context
        return self._ssl_context

    def _new_connection(self, request: Request) -> http.client.HTTPConnection:
        if request.scheme == "https":
            return http.client.HTTPSConnection(
                request.host, request.port, timeout=self.timeout, context=self._context()
            )
        return http.client.HTTPConnection(request.host, request.port, timeout=self.timeout)

    def _connection(self, request: Request) -> http.client.HTTPConnection:
        authority = (request.scheme, request.host, request.port)
        cached: tuple[tuple[str, str, int | None], http.client.HTTPConnection] | None = getattr(
            self._local, "connection", None
        )
        if cached is not None and cached[0] == authority:
            return cached[1]
        if cached is not None:
            cached[1].close()
        connection = self._new_connection(request)
        self._local.connection = (authority, connection)
        return connection

    def close(self) -> None:
        """Close this thread's cached connection."""
        cached = getattr(self._local, "connection", None)
        if cached is not None:
            cached[1].close()
            self._local.connection = None

    def _exchange(
        self, request: Request
    ) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
        """Send once, retrying on a stale keep-alive socket."""
        headers = dict(request.headers)
        headers.setdefault("Connection", "keep-alive")
        body = request.body or None
        last: Exception | None = None
        for _ in range(2):
            connection = self._connection(request)
            try:
                connection.request(request.method, request.target, body=body, headers=headers)
                return connection, connection.getresponse()
            except (
                http.client.CannotSendRequest,
                http.client.RemoteDisconnected,
                BrokenPipeError,
            ) as exc:
                last = exc
                connection.close()
                self._local.connection = None
            except (OSError, http.client.HTTPException) as exc:
                raise TransportError(f"{request.method} {request.url}: {exc}") from exc
        raise TransportError(f"{request.method} {request.url}: {last}") from last

    # -- Transport protocol --------------------------------------------------

    def send(self, request: Request) -> Response:
        connection, response = self._exchange(request)
        try:
            body = response.read(self.max_buffered_bytes + 1)
            if len(body) > self.max_buffered_bytes:
                connection.close()
                self._local.connection = None
                raise TransportError(
                    f"response body for {request.url} exceeds {self.max_buffered_bytes} bytes; "
                    "metadata calls must stay small",
                    hint="this endpoint is not serving Azure Blob Storage XML",
                )
            return Response(
                status=response.status,
                headers=flatten(response.getheaders()),
                body=body,
                request_id=response.getheader("x-ms-request-id"),
            )
        except (OSError, http.client.HTTPException) as exc:
            connection.close()
            self._local.connection = None
            raise TransportError(f"{request.method} {request.url}: {exc}") from exc

    def download(self, request: Request, sink: Callable[[bytes], None]) -> DownloadResult:
        connection, response = self._exchange(request)
        headers = flatten(response.getheaders())
        digest = hashlib.sha256()
        written = 0
        try:
            if response.status in (200, 206):
                expected = _content_length(headers)
                while True:
                    chunk = response.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    sink(chunk)
                    digest.update(chunk)
                    written += len(chunk)
                if expected is not None and written != expected:
                    connection.close()
                    self._local.connection = None
                    raise TransportError(
                        f"{request.url}: connection closed after {written} of {expected} bytes",
                        hint="the partial file is kept; re-run to resume with a Range request",
                    )
            else:
                # Error and 304 bodies are tiny; read them so the socket is reusable.
                response.read(self.max_buffered_bytes)
                if response.will_close:
                    connection.close()
                    self._local.connection = None
        except (OSError, http.client.HTTPException) as exc:
            connection.close()
            self._local.connection = None
            raise TransportError(f"{request.method} {request.url}: {exc}") from exc
        return DownloadResult(
            status=response.status,
            headers=headers,
            bytes_written=written,
            sha256=digest.hexdigest(),
            request_id=response.getheader("x-ms-request-id"),
        )


def _content_length(headers: dict[str, str]) -> int | None:
    raw = headers.get("content-length", "")
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


class StubTransport:
    """Transport backed by a callable, for tests and the offline demo.

    ``handler`` receives the prepared :class:`Request` and returns either a
    :class:`Response` or a :class:`DownloadResult` plus an iterable of body chunks, which
    lets a test exercise the streaming path without a socket.
    """

    def __init__(
        self,
        handler: Callable[[Request], Response | tuple[DownloadResult, list[bytes]]],
    ) -> None:
        self.handler = handler
        self.requests: list[Request] = []
        self._lock = threading.Lock()

    def send(self, request: Request) -> Response:
        with self._lock:
            self.requests.append(request)
        result = self.handler(request)
        if isinstance(result, tuple):
            download, _ = result
            return Response(
                status=download.status,
                headers=download.headers,
                body=b"",
                request_id=download.request_id,
            )
        return result

    def download(self, request: Request, sink: Callable[[bytes], None]) -> DownloadResult:
        with self._lock:
            self.requests.append(request)
        result = self.handler(request)
        if isinstance(result, Response):
            sink(result.body)
            return DownloadResult(
                status=result.status,
                headers=result.headers,
                bytes_written=len(result.body),
                sha256=hashlib.sha256(result.body).hexdigest(),
                request_id=result.request_id,
            )
        download, chunks = result
        for chunk in chunks:
            sink(chunk)
        return download
