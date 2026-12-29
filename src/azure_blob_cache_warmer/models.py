"""Value objects and parsers shared across the package.

Two jobs live here. First, the HTTP request shape the rest of the code passes around
(:class:`Request`) — deliberately dumb, because signing, retrying and streaming all
need to see the same object rather than a chain of wrapper sessions. Second, the
translation of Azure's XML payloads into typed records (:class:`BlobRef`,
:class:`BlobPage`), including the ETag normalisation that keeps the cache index stable.

Azure returns ETags quoted (``"0x8DC1..."``). Storing the quoted form makes string
comparison against a listing and against a HEAD response disagree the moment one of the
two omits the quotes, so every ETag that enters this package is normalised to the bare
value and re-quoted only when it goes back out on the wire.
"""

from __future__ import annotations

import hashlib
import xml.etree.ElementTree as ElementTree
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import format_datetime, parsedate_to_datetime
from urllib.parse import quote, urlencode

from .errors import ParseError

__all__ = [
    "BlobPage",
    "BlobRef",
    "Request",
    "format_http_date",
    "normalize_etag",
    "parse_blob_list",
    "parse_blob_properties",
    "parse_error_body",
    "parse_http_date",
    "quote_blob_name",
]


def normalize_etag(value: str | None) -> str:
    """Strip weak markers and surrounding quotes from an ETag.

    A regex cannot do this in one pass: ``^W/`` and ``^"`` are both anchored at position
    zero, so removing the weak marker leaves the quote unanchored. Two strips are correct
    and obvious.
    """
    if not value:
        return ""
    text = value.strip()
    if text.startswith(("W/", "w/")):
        text = text[2:]
    return text.strip().strip('"')


def quote_etag(value: str) -> str:
    """Return the wire form of an ETag (quoted), or ``*`` when empty."""
    bare = normalize_etag(value)
    return "*" if not bare else f'"{bare}"'


def parse_http_date(value: str | None) -> datetime | None:
    """Parse an RFC 1123 timestamp, returning ``None`` for missing/garbage input."""
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def format_http_date(moment: datetime) -> str:
    """Format a datetime the way ``x-ms-date`` expects."""
    return format_datetime(moment.astimezone(UTC), usegmt=True)


def quote_blob_name(name: str) -> str:
    """Percent-encode a blob name for use as a URL path, preserving separators."""
    return quote(name, safe="/~-._")


@dataclass(slots=True)
class Request:
    """A single HTTP request, in the small subset Azure Blob Storage needs."""

    method: str
    host: str
    path: str = "/"
    query: Sequence[tuple[str, str]] = ()
    headers: dict[str, str] = field(default_factory=dict)
    body: bytes = b""
    scheme: str = "https"
    port: int | None = None

    @property
    def target(self) -> str:
        """Path plus encoded query string."""
        if not self.query:
            return self.path or "/"
        return f"{self.path or '/'}?{urlencode(list(self.query))}"

    @property
    def url(self) -> str:
        """Absolute URL."""
        authority = self.host if self.port is None else f"{self.host}:{self.port}"
        return f"{self.scheme}://{authority}{self.target}"

    def header(self, name: str, default: str = "") -> str:
        """Case-insensitive header lookup."""
        lowered = name.lower()
        for key, value in self.headers.items():
            if key.lower() == lowered:
                return value
        return default

    def set_header(self, name: str, value: str) -> None:
        """Set a header, replacing any case variant already present."""
        lowered = name.lower()
        for key in [k for k in self.headers if k.lower() == lowered]:
            del self.headers[key]
        self.headers[name] = value

    def copy(self) -> Request:
        """Shallow copy with an independent header map."""
        return Request(
            method=self.method,
            host=self.host,
            path=self.path,
            query=tuple(self.query),
            headers=dict(self.headers),
            body=self.body,
            scheme=self.scheme,
            port=self.port,
        )


@dataclass(frozen=True, slots=True)
class BlobRef:
    """Identity and freshness metadata for one blob."""

    container: str
    name: str
    size: int = 0
    etag: str = ""
    last_modified: datetime | None = None
    content_type: str = "application/octet-stream"
    metadata: Mapping[str, str] = field(default_factory=dict)

    @property
    def key(self) -> str:
        """Stable cache key: SHA-256 of ``container/name``."""
        digest = hashlib.sha256(f"{self.container}/{self.name}".encode()).hexdigest()
        return digest

    @property
    def display(self) -> str:
        """``container/name`` for logs."""
        return f"{self.container}/{self.name}"

    def with_size(self, size: int, etag: str | None = None) -> BlobRef:
        """Return a copy carrying a corrected size/etag (used after ranged resumes)."""
        return BlobRef(
            container=self.container,
            name=self.name,
            size=size,
            etag=self.etag if etag is None else normalize_etag(etag),
            last_modified=self.last_modified,
            content_type=self.content_type,
            metadata=dict(self.metadata),
        )


@dataclass(frozen=True, slots=True)
class BlobPage:
    """One page of a ``List Blobs`` response."""

    blobs: tuple[BlobRef, ...]
    next_marker: str | None = None


def _localname(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _child(element: ElementTree.Element | None, name: str) -> ElementTree.Element | None:
    if element is None:
        return None
    for child in element:
        if _localname(child.tag) == name:
            return child
    return None


def _text(element: ElementTree.Element | None) -> str:
    return (element.text or "").strip() if element is not None else ""


def parse_error_body(body: bytes) -> tuple[str | None, str]:
    """Extract ``(code, message)`` from an Azure error document.

    Azure returns either the detailed XML error or, at the edge, a plain-text body.
    Both shapes have to survive, because a proxy between the client and the account
    will happily replace the XML with an HTML error page.
    """
    if not body:
        return None, ""
    try:
        root = ElementTree.fromstring(body)
    except ElementTree.ParseError:
        text = body[:200].decode("utf-8", "replace").strip()
        return None, text
    code = _text(_child(root, "Code")) or None
    message = _text(_child(root, "Message"))
    if code is None and not message:
        # Valid XML that is not an Azure error (an HTML gateway page parses fine).
        return None, body[:200].decode("utf-8", "replace").strip()
    return code, message


def parse_blob_list(payload: bytes, container: str) -> BlobPage:
    """Parse a ``List Blobs`` XML body into a :class:`BlobPage`."""
    try:
        root = ElementTree.fromstring(payload)
    except ElementTree.ParseError as exc:  # pragma: no cover - exercised via fake
        raise ParseError(f"listing for {container!r} is not valid XML: {exc}") from exc
    if _localname(root.tag) != "EnumerationResults":
        raise ParseError(
            f"listing for {container!r} returned <{_localname(root.tag)}>, not <EnumerationResults>"
        )
    blobs: list[BlobRef] = []
    blobs_element = _child(root, "Blobs")
    if blobs_element is not None:
        for blob in blobs_element:
            if _localname(blob.tag) != "Blob":
                continue  # BlobPrefix (virtual directories) carries no payload
            name = _text(_child(blob, "Name"))
            if not name:
                continue
            props = _child(blob, "Properties")
            size_text = _text(_child(props, "Content-Length"))
            try:
                size = int(size_text) if size_text else 0
            except ValueError:
                size = 0
            metadata: dict[str, str] = {}
            metadata_element = _child(blob, "Metadata")
            if metadata_element is not None:
                for item in metadata_element:
                    metadata[_localname(item.tag)] = _text(item)
            blobs.append(
                BlobRef(
                    container=container,
                    name=name,
                    size=size,
                    etag=normalize_etag(_text(_child(props, "Etag"))),
                    last_modified=parse_http_date(_text(_child(props, "Last-Modified"))),
                    content_type=_text(_child(props, "Content-Type")) or "application/octet-stream",
                    metadata=metadata,
                )
            )
    marker = _text(_child(root, "NextMarker"))
    return BlobPage(blobs=tuple(blobs), next_marker=marker or None)


def parse_blob_properties(headers: Mapping[str, str], container: str, name: str) -> BlobRef:
    """Build a :class:`BlobRef` from a GET/HEAD response header map."""
    lowered = {key.lower(): value for key, value in headers.items()}
    size_text = lowered.get("content-length", "")
    try:
        size = int(size_text)
    except ValueError:
        size = 0
    metadata = {
        key[len("x-ms-meta-") :]: value
        for key, value in lowered.items()
        if key.startswith("x-ms-meta-")
    }
    return BlobRef(
        container=container,
        name=name,
        size=size,
        etag=normalize_etag(lowered.get("etag")),
        last_modified=parse_http_date(lowered.get("last-modified")),
        content_type=lowered.get("content-type", "application/octet-stream"),
        metadata=metadata,
    )


def flatten(mapping: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Collapse repeated header pairs, keeping the first occurrence."""
    out: dict[str, str] = {}
    for key, value in mapping:
        out.setdefault(key.lower(), value)
    return out
