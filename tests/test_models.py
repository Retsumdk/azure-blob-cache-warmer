"""Value objects and Azure XML parsing."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from azure_blob_cache_warmer.errors import ParseError
from azure_blob_cache_warmer.models import (
    BlobRef,
    Request,
    format_http_date,
    normalize_etag,
    parse_blob_list,
    parse_blob_properties,
    parse_error_body,
    parse_http_date,
    quote_blob_name,
    quote_etag,
)

LISTING = b"""<?xml version="1.0" encoding="utf-8"?>
<EnumerationResults ServiceEndpoint="https://acct.blob.core.windows.net/" ContainerName="media">
  <Prefix>nested/</Prefix>
  <Blobs>
    <Blob>
      <Name>nested/alpha.txt</Name>
      <Properties>
        <Last-Modified>Mon, 29 Dec 2026 12:00:00 GMT</Last-Modified>
        <Etag>&quot;0x8D1&quot;</Etag>
        <Content-Length>5</Content-Length>
        <Content-Type>text/plain</Content-Type>
        <BlobType>BlockBlob</BlobType>
      </Properties>
      <Metadata><Owner>ada</Owner></Metadata>
    </Blob>
    <BlobPrefix>
      <Name>nested/deeper/</Name>
    </BlobPrefix>
  </Blobs>
  <NextMarker>page-2</NextMarker>
</EnumerationResults>
"""


def test_normalize_etag_strips_quotes_and_weak_marker() -> None:
    assert normalize_etag('"0x8D1"') == "0x8D1"
    assert normalize_etag('W/"0x8D1"') == "0x8D1"
    assert normalize_etag(None) == ""
    assert normalize_etag("  0x8D1 ") == "0x8D1"


def test_quote_etag_always_quotes() -> None:
    assert quote_etag("0x8D1") == '"0x8D1"'
    assert quote_etag('"0x8D1"') == '"0x8D1"'
    assert quote_etag("") == "*"


def test_http_dates_round_trip() -> None:
    moment = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)
    assert format_http_date(moment) == "Tue, 29 Dec 2026 12:00:00 GMT"
    assert parse_http_date(format_http_date(moment)) == moment


def test_parse_http_date_handles_garbage_and_naive_values() -> None:
    assert parse_http_date(None) is None
    assert parse_http_date("not a date") is None
    naive = parse_http_date("Mon, 29 Dec 2026 12:00:00 -0000")
    assert naive is not None
    assert naive.tzinfo is UTC


def test_quote_blob_name_preserves_separators_but_escapes_spaces() -> None:
    assert quote_blob_name("a/b c.txt") == "a/b%20c.txt"
    assert quote_blob_name("naïve.txt") == "na%C3%AFve.txt"


def test_parse_blob_list_extracts_properties_and_metadata() -> None:
    page = parse_blob_list(LISTING, "media")
    assert len(page.blobs) == 1  # BlobPrefix is not a blob
    ref = page.blobs[0]
    assert ref.name == "nested/alpha.txt"
    assert ref.size == 5
    assert ref.etag == "0x8D1"
    assert ref.content_type == "text/plain"
    assert ref.metadata == {"Owner": "ada"}
    assert ref.last_modified == datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)
    assert page.next_marker == "page-2"


def test_parse_blob_list_tolerates_namespaces() -> None:
    namespaced = LISTING.replace(
        b"<EnumerationResults ",
        b'<EnumerationResults xmlns="http://schemas.microsoft.com/windowsazure" ',
    )
    page = parse_blob_list(namespaced, "media")
    assert [blob.name for blob in page.blobs] == ["nested/alpha.txt"]


def test_parse_blob_list_missing_next_marker_is_none() -> None:
    page = parse_blob_list(
        LISTING.replace(b"<NextMarker>page-2</NextMarker>", b"<NextMarker/>"), "m"
    )
    assert page.next_marker is None


def test_parse_blob_list_rejects_other_roots() -> None:
    with pytest.raises(ParseError, match="EnumerationResults"):
        parse_blob_list(b"<Error><Code>x</Code></Error>", "m")


def test_parse_blob_list_rejects_malformed_xml() -> None:
    with pytest.raises(ParseError, match="not valid XML"):
        parse_blob_list(b"<EnumerationResults><Blobs>", "m")


def test_parse_blob_list_skips_unnamed_entries_and_bad_sizes() -> None:
    payload = b"""<EnumerationResults><Blobs>
      <Blob><Properties><Content-Length>4</Content-Length></Properties></Blob>
      <Blob><Name>b</Name><Properties><Content-Length>x</Content-Length></Properties></Blob>
    </Blobs></EnumerationResults>"""
    page = parse_blob_list(payload, "m")
    assert [blob.name for blob in page.blobs] == ["b"]
    assert page.blobs[0].size == 0


def test_parse_blob_properties_reads_size_etag_and_metadata() -> None:
    headers = {
        "Content-Length": "12",
        "ETag": '"0xABC"',
        "Last-Modified": "Tue, 29 Dec 2026 12:00:00 GMT",
        "Content-Type": "application/json",
        "x-ms-meta-team": "platform",
    }
    ref = parse_blob_properties(headers, "media", "x.json")
    assert (ref.size, ref.etag, ref.content_type) == (12, "0xABC", "application/json")
    assert ref.metadata == {"team": "platform"}


def test_parse_blob_properties_defaults_when_headers_are_missing() -> None:
    ref = parse_blob_properties({}, "media", "x")
    assert ref.size == 0
    assert ref.content_type == "application/octet-stream"


def test_parse_error_body_reads_xml() -> None:
    body = b"<Error><Code>BlobNotFound</Code><Message>The blob does not exist.</Message></Error>"
    assert parse_error_body(body) == ("BlobNotFound", "The blob does not exist.")


def test_parse_error_body_falls_back_to_text() -> None:
    code, message = parse_error_body(b"<html>gateway timeout</html>")
    assert code is None
    assert "gateway timeout" in message


def test_parse_error_body_handles_empty() -> None:
    assert parse_error_body(b"") == (None, "")


def test_blob_ref_key_is_stable_and_name_sensitive() -> None:
    left = BlobRef(container="c", name="a/b")
    right = BlobRef(container="c", name="a/b", size=99, etag="0x1")
    assert left.key == right.key
    assert BlobRef(container="c", name="a/c").key != left.key
    assert left.display == "c/a/b"
    assert len(left.key) == 64


def test_blob_ref_with_size_returns_a_copy() -> None:
    ref = BlobRef(container="c", name="n", size=1, etag="0x1")
    larger = ref.with_size(10, etag='"0x2"')
    assert larger.size == 10
    assert larger.etag == "0x2"
    assert ref.size == 1


def test_request_target_and_url() -> None:
    request = Request(
        method="GET", host="acct.blob.core.windows.net", path="/c", query=(("a", "1"),)
    )
    assert request.target == "/c?a=1"
    assert request.url == "https://acct.blob.core.windows.net/c?a=1"


def test_request_url_includes_non_default_port() -> None:
    request = Request(method="GET", host="127.0.0.1", port=10000, path="/c", scheme="http")
    assert request.url == "http://127.0.0.1:10000/c"


def test_request_header_lookup_is_case_insensitive() -> None:
    request = Request(method="GET", host="h", headers={"X-Ms-Date": "d"})
    assert request.header("x-ms-date") == "d"
    assert request.header("missing", "fallback") == "fallback"


def test_request_set_header_replaces_case_variants() -> None:
    request = Request(method="GET", host="h", headers={"X-Ms-Date": "old"})
    request.set_header("x-ms-date", "new")
    assert request.headers == {"x-ms-date": "new"}


def test_request_copy_does_not_share_headers() -> None:
    request = Request(method="GET", host="h", headers={"a": "1"}, query=(("q", "1"),))
    clone = request.copy()
    clone.set_header("b", "2")
    assert "b" not in request.headers
    assert clone.query == request.query
