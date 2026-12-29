"""The transport's own failure modes, against a hand-rolled socket server."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from azure_blob_cache_warmer.errors import TransportError
from azure_blob_cache_warmer.models import Request
from azure_blob_cache_warmer.transport import UrllibTransport


class _Scripted(BaseHTTPRequestHandler):
    """Answer every request with whatever the test put on the server object."""

    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:
        pass

    def do_GET(self) -> None:
        server: Any = self.server
        self.send_response(server.status)
        for name, value in server.headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(server.declared_length))
        self.end_headers()
        if server.body:
            self.wfile.write(server.body)
        if server.close_after:
            self.close_connection = True
            with suppress(OSError):
                self.wfile.flush()


@contextmanager
def _scripted(
    *,
    status: int = 200,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
    declared_length: int | None = None,
    close_after: bool = False,
) -> Iterator[str]:
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Scripted)
    httpd.daemon_threads = True
    httpd.status = status  # type: ignore[attr-defined]
    httpd.headers = headers or {}  # type: ignore[attr-defined]
    httpd.body = body  # type: ignore[attr-defined]
    httpd.declared_length = len(body) if declared_length is None else declared_length  # type: ignore[attr-defined]
    httpd.close_after = close_after  # type: ignore[attr-defined]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        host = str(httpd.server_address[0])
        port = int(httpd.server_address[1])
        yield f"http://{host}:{port}"
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


def _request(endpoint: str) -> Request:
    host = endpoint.split("//", 1)[1]
    return Request(method="GET", host=host, path="/c", headers={"x-ms-version": "v"}, scheme="http")


def test_transport_rejects_a_useless_buffer_size() -> None:
    with pytest.raises(ValueError, match="max_buffered_bytes"):
        UrllibTransport(max_buffered_bytes=512)


def test_send_refuses_a_body_larger_than_the_buffer() -> None:
    with _scripted(body=b"x" * 4000) as endpoint:
        transport = UrllibTransport(timeout=5.0, max_buffered_bytes=1024)
        with pytest.raises(TransportError, match="exceeds 1024 bytes"):
            transport.send(_request(endpoint))
        transport.close()


def test_download_reports_a_short_body() -> None:
    with _scripted(body=b"abc", declared_length=10, close_after=True) as endpoint:
        transport = UrllibTransport(timeout=5.0)
        chunks: list[bytes] = []
        with pytest.raises(TransportError, match="connection closed after 3 of 10 bytes"):
            transport.download(_request(endpoint), chunks.append)
        assert chunks == [b"abc"]
        transport.close()


def test_a_stale_keep_alive_socket_is_retried() -> None:
    """The server hangs up after each answer; the second call must reconnect."""
    with _scripted(body=b"<ok/>", close_after=True) as endpoint:
        transport = UrllibTransport(timeout=5.0)
        first = transport.send(_request(endpoint))
        second = transport.send(_request(endpoint))
        assert first.body == b"<ok/>"
        assert second.body == b"<ok/>"
        transport.close()


def test_a_non_2xx_answer_is_returned_not_raised() -> None:
    with _scripted(status=500, body=b"<Error/>") as endpoint:
        transport = UrllibTransport(timeout=5.0)
        response = transport.send(_request(endpoint))
        assert response.status == 500
        assert response.body == b"<Error/>"
        transport.close()


def test_a_closed_port_raises_a_transport_error() -> None:
    transport = UrllibTransport(timeout=0.5)
    with pytest.raises(TransportError):
        transport.send(_request("http://127.0.0.1:9"))
    transport.close()
