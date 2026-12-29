"""Real sockets: :class:`UrllibTransport` against a threaded local HTTP server.

The fake transport proves the caching logic; this file proves the wire format — headers,
status handling, conditional requests, ranges and keep-alive — survives an actual TCP
connection and an actual ``http.server`` on the other end.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl

import pytest

from azure_blob_cache_warmer import BlobClient, BlobStore, ClientConfig
from azure_blob_cache_warmer.models import Request
from azure_blob_cache_warmer.retry import RetryPolicy
from azure_blob_cache_warmer.testing import DEFAULT_ACCOUNT, DEFAULT_KEY, FakeBlobService
from azure_blob_cache_warmer.transport import DownloadResult, Response, UrllibTransport
from azure_blob_cache_warmer.warmer import Warmer, WarmOptions


class _Handler(BaseHTTPRequestHandler):
    """Translate one HTTP request into a :class:`FakeBlobService` call."""

    protocol_version = "HTTP/1.1"
    server_version = "FakeBlob/1.0"

    def log_message(self, format: str, *args: object) -> None:
        pass  # keep pytest output clean

    def do_GET(self) -> None:
        self._serve(write_body=True)

    def do_HEAD(self) -> None:
        self._serve(write_body=False)

    def _serve(self, *, write_body: bool) -> None:
        service: FakeBlobService = self.server.service  # type: ignore[attr-defined]
        path, _, query = self.path.partition("?")
        headers = {key.lower(): value for key, value in self.headers.items()}
        request = Request(
            method=self.command,
            host=headers.get("host", ""),
            path=path,
            query=tuple(parse_qsl(query, keep_blank_values=True)),
            headers=headers,
        )
        result = service.handle(request)
        status, out_headers, body = _unpack(result)
        payload = body if write_body else b""
        self.send_response(status)
        sent_length = False
        for name, value in out_headers.items():
            if name.lower() in {"connection", "transfer-encoding"}:
                continue
            if name.lower() == "content-length":
                # A HEAD answer must keep the size the service reported, not the
                # zero bytes we are about to write.
                sent_length = True
            self.send_header(name, value)
        if not sent_length:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if payload:
            self.wfile.write(payload)


def _unpack(
    result: Response | tuple[DownloadResult, list[bytes]],
) -> tuple[int, dict[str, str], bytes]:
    if isinstance(result, tuple):
        download, chunks = result
        return download.status, dict(download.headers), b"".join(chunks)
    status = result.status
    headers = dict(result.headers)
    return status, headers, result.body


@contextmanager
def _server(service: FakeBlobService) -> Iterator[str]:
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    httpd.daemon_threads = True
    httpd.service = service  # type: ignore[attr-defined]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        host = str(httpd.server_address[0])
        port = int(httpd.server_address[1])
        yield f"http://{host}:{port}/{DEFAULT_ACCOUNT}"
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


@pytest.fixture
def service() -> FakeBlobService:
    fake = FakeBlobService(base_path=f"/{DEFAULT_ACCOUNT}")
    fake.create_container("media")
    fake.put_blob("media", "alpha.txt", b"alpha")
    fake.put_blob("media", "beta.bin", b"beta" * 100)
    fake.put_blob("media", "nested/gamma.txt", b"gamma")
    return fake


@pytest.fixture
def live(service: FakeBlobService) -> Iterator[tuple[BlobClient, FakeBlobService]]:
    with _server(service) as endpoint:
        transport = UrllibTransport(timeout=5.0)
        client = BlobClient(
            ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY, endpoint=endpoint, timeout=5.0),
            transport=transport,
            sleep=lambda _seconds: None,
        )
        try:
            yield client, service
        finally:
            client.close()


def test_warm_over_a_real_socket(live: tuple[BlobClient, FakeBlobService], tmp_path: Path) -> None:
    client, service = live
    store = BlobStore(tmp_path / "cache")
    report = Warmer(client, store, WarmOptions(concurrency=2)).warm("media")
    assert report.fetched == 3
    assert report.bytes_written == 410
    assert service.signature_failures == 0
    entry = store.entry("media", "beta.bin")
    assert entry is not None
    assert Path(entry.path).read_bytes() == b"beta" * 100


def test_listing_paginates_over_http(
    live: tuple[BlobClient, FakeBlobService], tmp_path: Path
) -> None:
    client, _service = live
    names = [ref.name for ref in client.list_blobs("media", page_size=2)]
    assert names == ["alpha.txt", "beta.bin", "nested/gamma.txt"]


def test_second_warm_issues_only_a_listing(
    live: tuple[BlobClient, FakeBlobService], tmp_path: Path
) -> None:
    client, service = live
    store = BlobStore(tmp_path / "cache")
    Warmer(client, store, WarmOptions()).warm("media")
    before = len(service.requests)
    report = Warmer(client, store, WarmOptions()).warm("media")
    assert report.fetched == 0
    assert report.unchanged == 3
    fresh = service.requests[before:]
    assert [request.method for request in fresh] == ["GET"]  # the listing only


def test_revalidate_gets_304s_over_http(
    live: tuple[BlobClient, FakeBlobService], tmp_path: Path
) -> None:
    client, service = live
    store = BlobStore(tmp_path / "cache")
    Warmer(client, store, WarmOptions()).warm("media")
    before = len(service.requests)
    report = Warmer(client, store, WarmOptions(revalidate=True)).warm("media")
    assert report.revalidated == 3
    conditional = [
        request for request in service.requests[before:] if request.header("if-none-match")
    ]
    assert len(conditional) == 3


def test_resume_sends_a_range_header(
    live: tuple[BlobClient, FakeBlobService], tmp_path: Path
) -> None:
    client, service = live
    store = BlobStore(tmp_path / "cache")
    ref = client.head("media", "beta.bin")
    handle = store.open_part(ref)
    handle.write(b"beta" * 25)  # 100 of 400 bytes already on disk
    store.suspend(handle)
    before = len(service.requests)
    report = Warmer(client, store, WarmOptions(concurrency=1)).warm("media", manifest=["beta.bin"])
    assert report.fetched == 1
    entry = store.entry("media", "beta.bin")
    assert entry is not None
    assert Path(entry.path).read_bytes() == (b"beta" * 25) + (b"beta" * 75)
    ranged = [
        request
        for request in service.requests[before:]
        if request.header("x-ms-range") or request.header("range")
    ]
    assert len(ranged) == 1, "expected exactly the resumed download to ask for a byte range"
    assert ranged[0].header("x-ms-if-range"), "the range must be pinned to the ETag"


def test_throttling_is_retried_over_http(
    live: tuple[BlobClient, FakeBlobService], tmp_path: Path
) -> None:
    client, service = live
    client.config = ClientConfig(
        account=DEFAULT_ACCOUNT,
        key=DEFAULT_KEY,
        endpoint=client.config.endpoint,
        timeout=5.0,
        retry=RetryPolicy(attempts=3, base_delay=0.0, jitter=False),
    )
    service.fault(503, code="ServerBusy")
    store = BlobStore(tmp_path / "cache")
    report = Warmer(client, store, WarmOptions(concurrency=1)).warm("media")
    assert report.fetched == 3
    assert report.retries >= 1


def test_a_missing_blob_raises_not_found(live: tuple[BlobClient, FakeBlobService]) -> None:
    client, _service = live
    from azure_blob_cache_warmer.errors import NotFoundError

    with pytest.raises(NotFoundError):
        client.head("media", "ghost.txt")


def test_a_dead_server_raises_a_transport_error() -> None:
    from azure_blob_cache_warmer.errors import TransportError

    transport = UrllibTransport(timeout=0.5)
    client = BlobClient(
        ClientConfig(
            account=DEFAULT_ACCOUNT, key=DEFAULT_KEY, endpoint="http://127.0.0.1:9/devstoreaccount1"
        ),
        transport=transport,
        sleep=lambda _seconds: None,
    )
    try:
        with pytest.raises(TransportError):
            client.head("media", "alpha.txt")
    finally:
        client.close()
