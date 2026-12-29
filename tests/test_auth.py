"""Shared-key signing: the canonical string is the part that breaks silently."""

from __future__ import annotations

import base64
from datetime import UTC, datetime

import pytest

from azure_blob_cache_warmer.auth import (
    SharedKeyCredential,
    canonicalized_headers,
    canonicalized_resource,
    sign_with_key,
    string_to_sign,
)
from azure_blob_cache_warmer.errors import ConfigError
from azure_blob_cache_warmer.models import Request
from azure_blob_cache_warmer.testing import DEFAULT_ACCOUNT, DEFAULT_KEY, FakeBlobService

FIXED = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


def _request(**overrides: object) -> Request:
    values: dict[str, object] = {
        "method": "GET",
        "host": "account.blob.core.windows.net",
        "path": "/media/alpha.txt",
        "headers": {},
        "body": b"",
    }
    values.update(overrides)
    return Request(**values)  # type: ignore[arg-type]


def test_canonicalized_headers_lowercases_sorts_and_collapses() -> None:
    headers = {
        "x-ms-date": "Mon, 29 Dec 2026 12:00:00 GMT",
        "X-Ms-Meta-Owner": "  ada   lovelace ",
        "Content-Type": "text/plain",
    }
    assert canonicalized_headers(headers) == (
        "x-ms-date:Mon, 29 Dec 2026 12:00:00 GMT\nx-ms-meta-owner:ada lovelace"
    )


def test_canonicalized_headers_ignores_non_ms_headers() -> None:
    assert canonicalized_headers({"etag": "abc", "user-agent": "x"}) == ""


def test_canonicalized_resource_groups_repeated_query_values() -> None:
    query = (("comp", "list"), ("prefix", "b/"), ("prefix", "a/"), ("restype", "container"))
    resource = canonicalized_resource("acct", "/c", query)
    assert resource == "/acct/c\ncomp:list\nprefix:a/,b/\nrestype:container"


def test_canonicalized_resource_sorts_group_names() -> None:
    resource = canonicalized_resource("acct", "/c", (("z", "1"), ("a", "2")))
    assert resource.splitlines()[1:] == ["a:2", "z:1"]


def test_string_to_sign_leaves_content_length_empty_when_body_is_empty() -> None:
    """Azure rejects "0" here with SignatureDoesNotMatch since API 2015-02-21."""
    request = _request(headers={"Content-Length": "0", "x-ms-date": "d", "x-ms-version": "v"})
    canonical = string_to_sign(request, "acct")
    lines = canonical.split("\n")
    assert lines[0] == "GET"
    assert lines[3] == ""  # content-length slot
    assert lines[-1] == "/acct/media/alpha.txt"


def test_string_to_sign_keeps_non_zero_content_length() -> None:
    request = _request(method="PUT", headers={"Content-Length": "12"}, body=b"x" * 12)
    assert string_to_sign(request, "acct").split("\n")[3] == "12"


def test_string_to_sign_includes_signed_conditional_headers() -> None:
    request = _request(headers={"If-None-Match": '"abc"', "Range": "bytes=0-9"})
    lines = string_to_sign(request, "acct").split("\n")
    # slots: 0 method, 1-5 content-*, 6 date, 7 if-modified-since, 8 if-match,
    # 9 if-none-match, 10 if-unmodified-since, 11 range
    assert lines[9] == '"abc"'
    assert lines[11] == "bytes=0-9"


def test_shared_key_signature_is_stable_for_a_fixed_clock() -> None:
    credential = SharedKeyCredential("acct", DEFAULT_KEY, clock=FIXED)
    signed = credential.sign(_request())
    assert signed.header("x-ms-date") == "Tue, 29 Dec 2026 12:00:00 GMT"
    assert signed.header("x-ms-version") == "2024-08-04"
    assert signed.header("authorization").startswith("SharedKey acct:")
    again = credential.sign(_request())
    assert again.header("authorization") == signed.header("authorization")


def test_shared_key_rejects_non_base64_key() -> None:
    with pytest.raises(ConfigError, match="not valid base64"):
        SharedKeyCredential("acct", "not a key!")


def test_shared_key_rejects_empty_key() -> None:
    with pytest.raises(ConfigError, match="empty"):
        SharedKeyCredential("acct", base64.b64encode(b"").decode())


def test_shared_key_requires_account_name() -> None:
    with pytest.raises(ConfigError, match="account name"):
        SharedKeyCredential("", DEFAULT_KEY)


def test_sign_with_key_matches_credential_signature() -> None:
    credential = SharedKeyCredential("acct", DEFAULT_KEY, clock=FIXED)
    signed = credential.sign(_request())
    canonical = string_to_sign(
        _request(headers={k: v for k, v in signed.headers.items() if k.lower() != "authorization"}),
        "acct",
    )
    assert sign_with_key(DEFAULT_KEY, canonical).encode() in signed.header("authorization").encode()


def test_fake_service_accepts_the_signature() -> None:
    service = FakeBlobService()
    service.put_blob("media", "alpha.txt", b"alpha")
    credential = SharedKeyCredential(service.account, service.key, clock=FIXED)
    request = credential.sign(
        Request(
            method="HEAD",
            host="account.blob.core.windows.net",
            path="/media/alpha.txt",
            headers={"x-ms-date": "Tue, 29 Dec 2026 12:00:00 GMT"},
        )
    )
    response = service.handle(request)
    assert not isinstance(response, tuple)
    assert response.status == 200
    assert service.signature_failures == 0


def test_fake_service_rejects_a_tampered_request() -> None:
    service = FakeBlobService()
    service.put_blob("media", "alpha.txt", b"alpha")
    credential = SharedKeyCredential(service.account, service.key, clock=FIXED)
    request = credential.sign(Request(method="HEAD", host="h", path="/media/alpha.txt"))
    request.path = "/media/beta.txt"  # change the resource after signing
    response = service.handle(request)
    assert not isinstance(response, tuple)
    assert response.status == 403
    assert service.signature_failures == 1


def test_fake_service_reports_missing_authorization() -> None:
    service = FakeBlobService()
    request = Request(
        method="GET", host="h", path="/media/alpha.txt", headers={"x-ms-version": "v"}
    )
    response = service.handle(request)
    assert not isinstance(response, tuple)
    assert response.status == 403
    assert response.error_code == "AuthenticationFailed"


def test_fake_service_can_require_a_sas() -> None:
    service = FakeBlobService(require_signature=False, require_sas=True)
    service.put_blob("media", "alpha.txt", b"a")
    request = Request(
        method="GET",
        host="h",
        path="/media/alpha.txt",
        headers={"x-ms-version": "v"},
        query=(("sv", "2022-11-02"),),
    )
    response = service.handle(request)
    assert not isinstance(response, tuple)
    assert response.status == 403


def test_account_key_round_trips_through_the_fake() -> None:
    assert base64.b64decode(DEFAULT_KEY)
    assert DEFAULT_ACCOUNT.startswith("devstore")
