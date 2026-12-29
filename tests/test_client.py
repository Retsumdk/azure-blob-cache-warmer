"""The Azure client: pagination, signing, retries, error mapping, transfers."""

from __future__ import annotations

import base64
from collections.abc import Callable

import pytest

from azure_blob_cache_warmer.client import BlobClient, ClientConfig
from azure_blob_cache_warmer.errors import (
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
)
from azure_blob_cache_warmer.models import BlobRef, Request
from azure_blob_cache_warmer.retry import RetryPolicy
from azure_blob_cache_warmer.testing import (
    DEFAULT_ACCOUNT,
    DEFAULT_KEY,
    FakeBlobService,
    FakeTransport,
)
from azure_blob_cache_warmer.transport import DownloadResult, Response, StubTransport


def _listing(names: list[str], marker: str | None = None) -> bytes:
    body = "".join(
        f"<Blob><Name>{name}</Name><Properties><Content-Length>4</Content-Length>"
        f"<Etag>&quot;0x{index}&quot;</Etag></Properties></Blob>"
        for index, name in enumerate(names)
    )
    next_marker = f"<NextMarker>{marker}</NextMarker>" if marker else "<NextMarker/>"
    return f"<EnumerationResults><Blobs>{body}</Blobs>{next_marker}</EnumerationResults>".encode()


def _client(transport: StubTransport | FakeTransport, **overrides: object) -> BlobClient:
    values: dict[str, object] = {"account": DEFAULT_ACCOUNT, "key": DEFAULT_KEY}
    values.update(overrides)
    config = ClientConfig(**values)  # type: ignore[arg-type]
    return BlobClient(config, transport=transport, sleep=lambda seconds: None)


def test_list_blobs_follows_every_marker(client: BlobClient, service: FakeBlobService) -> None:
    for index in range(5):
        service.put_blob("media", f"p{index}.txt", b"data")
    names = [ref.name for ref in client.list_blobs("media", page_size=3)]
    assert names == [
        "alpha.txt",
        "beta.bin",
        "nested/gamma.txt",
        "p0.txt",
        "p1.txt",
        "p2.txt",
        "p3.txt",
        "p4.txt",
    ]
    listing_calls = [r for r in service.requests if dict(r.query).get("comp") == "list"]
    assert len(listing_calls) == 3


def test_list_blobs_passes_prefix_and_metadata_flag(
    client: BlobClient, service: FakeBlobService
) -> None:
    service.put_blob("media", "nested/deep/x.txt", b"data", metadata={"owner": "ada"})
    refs = list(client.list_blobs("media", prefix="nested/"))
    assert [ref.name for ref in refs] == ["nested/deep/x.txt", "nested/gamma.txt"]
    query = dict(service.requests[-1].query)
    assert query["prefix"] == "nested/"
    assert query["include"] == "metadata"


def test_list_page_rejects_an_absurd_page_size(client: BlobClient) -> None:
    with pytest.raises(ValueError, match="page_size"):
        client.list_page("media", page_size=0)


def test_listing_cycle_is_detected() -> None:
    def handler(request: Request) -> Response:
        return Response(status=200, headers={}, body=_listing(["a"], marker="same"))

    with pytest.raises(ParseError, match="repeated a listing marker"):
        list(_client(StubTransport(handler)).list_blobs("media"))


def test_listing_page_cap_is_enforced() -> None:
    counter = {"n": 0}

    def handler(request: Request) -> Response:
        counter["n"] += 1
        return Response(status=200, headers={}, body=_listing(["a"], marker=f"m{counter['n']}"))

    with pytest.raises(ParseError, match="stopped after 2 pages"):
        list(_client(StubTransport(handler)).list_blobs("media", max_pages=2))


def test_head_returns_properties(client: BlobClient) -> None:
    ref = client.head("media", "alpha.txt")
    assert ref.name == "alpha.txt"
    assert ref.size == 5
    assert ref.etag
    assert ref.content_type == "application/octet-stream"


def test_head_missing_blob_raises_not_found(client: BlobClient) -> None:
    with pytest.raises(NotFoundError) as excinfo:
        client.head("media", "nope.txt")
    assert "BlobNotFound" in str(excinfo.value)
    assert excinfo.value.hint


def test_exists_is_a_boolean(client: BlobClient) -> None:
    assert client.exists("media", "alpha.txt")
    assert not client.exists("media", "nope.txt")


def test_bad_key_is_an_auth_error(service: FakeBlobService) -> None:
    wrong = base64.b64encode(b"wrong-key").decode()
    client = _client(FakeTransport(service), key=wrong)
    with pytest.raises(AuthError) as excinfo:
        client.head("media", "alpha.txt")
    assert excinfo.value.status == 403
    assert "SignatureDoesNotMatch" in str(excinfo.value)
    assert service.signature_failures == 1


def test_missing_container_is_not_found(client: BlobClient) -> None:
    with pytest.raises(NotFoundError):
        list(client.list_blobs("absent"))


def test_download_streams_the_body(client: BlobClient) -> None:
    received: list[bytes] = []
    result = client.download(BlobRef(container="media", name="alpha.txt"), received.append)
    assert result.status == 200
    assert b"".join(received) == b"alpha"
    assert result.bytes_written == 5


def test_download_revalidates_with_if_none_match(client: BlobClient) -> None:
    ref = client.head("media", "alpha.txt")
    result = client.download(ref, lambda chunk: None, if_none_match=ref.etag)
    assert result.status == 304
    assert result.bytes_written == 0


def test_download_resumes_with_a_range(client: BlobClient) -> None:
    ref = client.head("media", "beta.bin")
    received: list[bytes] = []
    result = client.download(ref, received.append, range_start=10, if_match=ref.etag)
    assert result.status == 206
    assert result.bytes_written == ref.size - 10
    assert result.content_range == (10, ref.size - 1, ref.size)
    assert b"".join(received) == (b"beta" * 100)[10:]


def test_download_range_past_the_end_is_a_range_error(client: BlobClient) -> None:
    ref = client.head("media", "alpha.txt")
    with pytest.raises(RangeError):
        client.download(ref, lambda chunk: None, range_start=99)


def test_download_if_match_failure_is_a_conflict(client: BlobClient) -> None:
    ref = client.head("media", "alpha.txt")
    with pytest.raises(ConflictError) as excinfo:
        client.download(ref, lambda chunk: None, if_match="0xDEAD")
    assert excinfo.value.status == 412


def test_throttling_is_retried_and_succeeds(service: FakeBlobService) -> None:
    sleeps: list[float] = []
    client = BlobClient(
        ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY),
        transport=FakeTransport(service),
        sleep=sleeps.append,
    )
    service.fault(429, code="ServerBusy", method="GET", **{"retry-after": "0"})
    result = client.download(BlobRef(container="media", name="alpha.txt"), lambda chunk: None)
    assert result.status == 200
    assert client.retry_log.count == 1
    assert sleeps == [0.0]


def test_server_errors_are_retried_then_raised(service: FakeBlobService) -> None:
    client = _client(
        FakeTransport(service), retry=RetryPolicy(attempts=2, base_delay=0.0, jitter=False)
    )
    service.fault(500, code="InternalError")
    service.fault(500, code="InternalError")
    with pytest.raises(ServerError):
        client.head("media", "alpha.txt")
    assert client.retry_log.count == 1


def test_a_fatal_code_is_not_retried_even_behind_a_500(service: FakeBlobService) -> None:
    client = _client(
        FakeTransport(service), retry=RetryPolicy(attempts=4, base_delay=0.0, jitter=False)
    )
    service.fault(500, code="BlobNotFound")
    with pytest.raises(ServerError):
        client.head("media", "alpha.txt")
    assert client.retry_log.count == 0


def test_transport_errors_are_retried_then_surfaced() -> None:
    calls = {"n": 0}

    def handler(request: Request) -> Response:
        calls["n"] += 1
        raise TransportError("connection reset")

    client = _client(StubTransport(handler), retry=RetryPolicy(attempts=3, base_delay=0.0))
    with pytest.raises(TransportError):
        client.head("media", "alpha.txt")
    assert calls["n"] == 3


def test_generic_client_error_becomes_http_error() -> None:
    def handler(request: Request) -> Response:
        return Response(
            status=400,
            headers={"x-ms-error-code": "InvalidQueryParameterValue"},
            body=(
                b"<Error><Code>InvalidQueryParameterValue</Code>"
                b"<Message>bad param</Message></Error>"
            ),
        )

    with pytest.raises(HttpError) as excinfo:
        _client(StubTransport(handler)).list_page("media")
    assert excinfo.value.status == 400
    assert excinfo.value.code == "InvalidQueryParameterValue"
    assert "bad param" in str(excinfo.value)


def test_client_does_not_retry_a_4xx() -> None:
    calls = {"n": 0}

    def handler(request: Request) -> Response:
        calls["n"] += 1
        return Response(status=404, headers={"x-ms-error-code": "BlobNotFound"}, body=b"")

    with pytest.raises(NotFoundError):
        _client(StubTransport(handler)).head("media", "ghost")
    assert calls["n"] == 1


def test_download_does_not_retry_after_bytes_have_landed() -> None:
    """Replaying a sink would duplicate bytes; the caller resumes instead."""
    state = {"n": 0}
    sink_bytes: list[bytes] = []

    class HalfThenBroken:
        def send(self, request: Request) -> Response:  # pragma: no cover - unused
            raise AssertionError("send is not used by download")

        def download(self, request: Request, sink: Callable[[bytes], None]) -> DownloadResult:
            state["n"] += 1
            sink(b"half")
            sink_bytes.append(b"half")
            raise TransportError("connection dropped")

    client = BlobClient(
        ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY, retry=RetryPolicy(attempts=3)),
        transport=HalfThenBroken(),
        sleep=lambda seconds: None,
    )
    with pytest.raises(TransportError):
        client.download(BlobRef(container="media", name="big"), sink_bytes.append)
    assert state["n"] == 1


def test_sas_is_appended_and_nothing_is_signed(service: FakeBlobService) -> None:
    sas_service = FakeBlobService(require_signature=False, require_sas=True)
    sas_service.put_blob("media", "alpha.txt", b"alpha")
    client = BlobClient(
        ClientConfig(account=DEFAULT_ACCOUNT, sas="?sv=2022-11-02&sig=abc"),
        transport=FakeTransport(sas_service),
        sleep=lambda seconds: None,
    )
    ref = client.head("media", "alpha.txt")
    assert ref.size == 5
    request = sas_service.requests[-1]
    assert dict(request.query)["sig"] == "abc"
    assert not request.header("authorization")


def test_anonymous_access_sends_no_credential() -> None:
    service = FakeBlobService(require_signature=False)
    service.put_blob("media", "alpha.txt", b"alpha")
    client = BlobClient(
        ClientConfig(account=DEFAULT_ACCOUNT, anonymous=True),
        transport=FakeTransport(service),
        sleep=lambda seconds: None,
    )
    assert client.head("media", "alpha.txt").size == 5
    assert not service.requests[-1].header("authorization")


def test_endpoint_with_a_path_prefix_builds_azurite_urls() -> None:
    service = FakeBlobService(base_path="/devstoreaccount1")
    service.put_blob("media", "alpha.txt", b"alpha")
    client = BlobClient(
        ClientConfig(
            account=DEFAULT_ACCOUNT,
            key=DEFAULT_KEY,
            endpoint="https://127.0.0.1:10000/devstoreaccount1",
        ),
        transport=FakeTransport(service),
        sleep=lambda seconds: None,
    )
    assert client.head("media", "alpha.txt").size == 5
    assert "/devstoreaccount1/media/alpha.txt" in service.requests[-1].path


@pytest.mark.parametrize(
    "kwargs",
    [
        {"account": "Bad_Name", "key": DEFAULT_KEY},
        {"account": DEFAULT_ACCOUNT},
        {"account": DEFAULT_ACCOUNT, "key": DEFAULT_KEY, "sas": "sv=1"},
        {"account": "", "key": DEFAULT_KEY},
    ],
)
def test_config_validation(kwargs: dict[str, object]) -> None:
    with pytest.raises(ConfigError):
        ClientConfig(**kwargs)  # type: ignore[arg-type]


def test_config_from_env_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    config = ClientConfig.from_env(
        {"ABW_ACCOUNT": "acct1", "ABW_KEY": DEFAULT_KEY, "ABW_RETRIES": "2", "ABW_TIMEOUT": "5"}
    )
    assert config.account == "acct1"
    assert config.retry.attempts == 2
    assert config.timeout == 5.0
    patched = config.with_overrides(account="acct2", key=None)
    assert patched.account == "acct2"
    assert patched.key == DEFAULT_KEY


def test_config_from_env_requires_an_account() -> None:
    with pytest.raises(ConfigError, match="ABW_ACCOUNT"):
        ClientConfig.from_env({})


def test_config_describe_redacts_the_secret() -> None:
    described = ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY).describe()
    assert described["auth"] == "shared-key"
    assert DEFAULT_KEY not in str(described)


def test_config_repr_hides_the_key() -> None:
    assert DEFAULT_KEY not in repr(ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY))


def test_client_close_is_safe(service: FakeBlobService) -> None:
    client = BlobClient(
        ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY), transport=FakeTransport(service)
    )
    client.close()
    client.close()


def test_throttled_error_carries_the_retry_hint() -> None:
    error = ThrottledError(503, code="ServerBusy", retry_after=2.0)
    assert error.retry_after == 2.0
    assert "throttled" in error.hint or "concurrency" in error.hint
