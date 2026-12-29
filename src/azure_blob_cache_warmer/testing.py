"""An in-memory Blob service that is strict where Azure is strict.

Ships with the package because a cache warmer is only testable if the service can be
made to misbehave on demand. The fake implements the parts of the REST surface this
client uses — list with markers and prefixes, GET/HEAD, conditional requests, ranges —
and refuses the same things Azure refuses:

* a Shared Key signature that does not match the canonical string (verified with a
  second, independent implementation of the canonicalisation rules);
* ``If-Match`` against a stale ETag (412) and ``If-None-Match`` against the current one
  (304), because that pair is the whole basis of revalidation;
* a range that starts past the end of the blob (416);
* a listing page without a ``NextMarker`` when more results remain.

Faults are scripted, so a test can assert that a 503 with ``x-ms-retry-after-ms: 0`` is
retried and the second attempt succeeds, without sleeping.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import xml.etree.ElementTree as ElementTree
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from urllib.parse import unquote

from .models import Request, format_http_date, normalize_etag, quote_blob_name, quote_etag
from .transport import DownloadResult, Response

__all__ = ["FakeBlob", "FakeBlobService", "FakeTransport", "Fault"]

DEFAULT_ACCOUNT = "devstoreaccount1"
DEFAULT_KEY = base64.b64encode(b"fake-account-key-for-tests!!").decode()


@dataclass(slots=True)
class FakeBlob:
    """One object in the fake service."""

    data: bytes
    content_type: str = "application/octet-stream"
    etag: str = ""
    last_modified: datetime = field(default_factory=lambda: datetime.now(UTC))
    metadata: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.etag:
            digest = hashlib.sha256(self.data).hexdigest()[:16].upper()
            self.etag = f"0x8D{digest}"


@dataclass(frozen=True, slots=True)
class Fault:
    """A scripted response that replaces the real answer once."""

    status: int
    code: str | None = None
    message: str = ""
    headers: dict[str, str] = field(default_factory=dict)
    method: str | None = None
    blob: str | None = None


def _error_xml(code: str, message: str) -> bytes:
    return (
        '<?xml version="1.0" encoding="utf-8"?>\n'
        "<Error><Code>"
        f"{code}"
        "</Code><Message>"
        f"{message}"
        "</Message></Error>"
    ).encode()


def _escape(text: str) -> str:
    return (
        text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")
    )


class FakeBlobService:
    """In-memory container store with Azure-shaped responses."""

    def __init__(
        self,
        account: str = DEFAULT_ACCOUNT,
        key: str = DEFAULT_KEY,
        *,
        base_path: str = "",
        require_signature: bool = True,
        require_sas: bool = False,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.account = account
        self.key = key
        self.base_path = base_path.rstrip("/")
        self.require_signature = require_signature
        self.require_sas = require_sas
        self._clock = clock or (lambda: datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC))
        self.containers: dict[str, dict[str, FakeBlob]] = {}
        self.faults: deque[Fault] = deque()
        self.requests: list[Request] = []
        self.signature_failures = 0
        self._request_counter = 0

    # -- setup helpers -------------------------------------------------------

    def create_container(self, name: str) -> None:
        self.containers.setdefault(name, {})

    def put_blob(
        self,
        container: str,
        name: str,
        data: bytes | str,
        *,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
    ) -> FakeBlob:
        payload = data.encode() if isinstance(data, str) else data
        self.create_container(container)
        blob = FakeBlob(
            data=payload,
            content_type=content_type,
            last_modified=self._clock(),
            metadata=dict(metadata or {}),
        )
        self.containers[container][name] = blob
        return blob

    def delete_blob(self, container: str, name: str) -> None:
        del self.containers[container][name]

    def fault(
        self,
        status: int,
        *,
        code: str | None = None,
        method: str | None = None,
        blob: str | None = None,
        **headers: str,
    ) -> None:
        """Queue one scripted failure, optionally scoped to a method or a blob."""
        self.faults.append(
            Fault(status=status, code=code, method=method, blob=blob, headers=dict(headers))
        )

    def url(self, container: str = "", name: str = "") -> str:
        suffix = f"/{container}" if container else ""
        if name:
            suffix += f"/{name}"
        return f"https://{self.account}.blob.core.windows.net{self.base_path}{suffix}"

    # -- signature verification ---------------------------------------------

    def _expected_signature(self, request: Request) -> str:
        headers = {key.lower(): value for key, value in request.headers.items()}
        lines = [request.method.upper()]
        for name in (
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
        ):
            value = headers.get(name, "")
            if name == "content-length" and value in {"", "0"}:
                value = ""
            lines.append(value)
        ms_names = sorted(key for key in headers if key.startswith("x-ms-"))
        lines.append("\n".join(f"{n}:{' '.join(headers[n].split())}" for n in ms_names))
        resource = f"/{self.account}{request.path}"
        grouped: dict[str, list[str]] = {}
        for key, value in request.query:
            grouped.setdefault(key.lower(), []).append(value)
        for key in sorted(grouped):
            resource += f"\n{key}:{','.join(sorted(grouped[key]))}"
        lines.append(resource)
        canonical = "\n".join(lines)
        digest = hmac.new(base64.b64decode(self.key), canonical.encode(), hashlib.sha256).digest()
        return f"SharedKey {self.account}:{base64.b64encode(digest).decode()}"

    def _check_auth(self, request: Request) -> Response | None:
        if self.require_sas:
            pairs = dict(request.query)
            if "sig" not in pairs:
                return self._error(
                    403, "AuthenticationFailed", "Server failed to authenticate the request."
                )
        if not self.require_signature:
            return None
        header = request.header("authorization")
        if not header:
            self.signature_failures += 1
            return self._error(
                403,
                "AuthenticationFailed",
                "Authentication information is not given in the correct format.",
            )
        if header != self._expected_signature(request):
            self.signature_failures += 1
            return self._error(
                403,
                "SignatureDoesNotMatch",
                "The server encountered an error while verifying the request signature.",
            )
        return None

    # -- response helpers ----------------------------------------------------

    def _request_id(self) -> str:
        self._request_counter += 1
        return f"fake-{self._request_counter:06d}"

    def _error(
        self,
        status: int,
        code: str,
        message: str,
        headers: dict[str, str] | None = None,
    ) -> Response:
        merged = {
            "x-ms-error-code": code,
            "content-type": "application/xml",
            "x-ms-request-id": self._request_id(),
        }
        merged.update(headers or {})
        return Response(
            status=status,
            headers=merged,
            body=_error_xml(code, message),
            request_id=merged["x-ms-request-id"],
        )

    def _not_found(self, kind: str, name: str) -> Response:
        return self._error(
            404, kind, f"The specified {kind} does not exist. RequestId: fake {name}"
        )

    # -- request routing -----------------------------------------------------

    def handle(self, request: Request) -> Response | tuple[DownloadResult, list[bytes]]:
        """Answer one request, Azure-style."""
        self.requests.append(request)
        if self.faults:
            fault = self.faults[0]
            if fault.blob is not None and not request.path.endswith(
                f"/{quote_blob_name(fault.blob)}"
            ):
                fault = Fault(status=0)  # not for this request; fall through to the real answer
            if fault.status and (fault.method is None or fault.method == request.method):
                self.faults.popleft()
                headers = {"x-ms-request-id": self._request_id(), "content-type": "application/xml"}
                headers.update(fault.headers)
                return Response(
                    status=fault.status,
                    headers=headers,
                    body=_error_xml(fault.code or "ServerBusy", fault.message or "scripted fault"),
                    request_id=headers["x-ms-request-id"],
                )
        auth_error = self._check_auth(request)
        if auth_error is not None:
            return auth_error
        if not request.header("x-ms-version"):
            return self._error(
                400, "MissingRequiredHeader", "An HTTP header that's mandatory is not specified."
            )
        path = unquote(request.path)
        if self.base_path and path.startswith(self.base_path):
            path = path[len(self.base_path) :]
        segments = [segment for segment in path.split("/") if segment]
        if not segments:
            return self._error(
                400, "InvalidUri", "The requested URI does not represent any resource."
            )
        container = segments[0]
        blob_name = "/".join(segments[1:])
        query = dict(request.query)
        if not blob_name and query.get("comp") == "list":
            return self._list(container, request)
        if not blob_name:
            return self._error(400, "InvalidUri", "A blob name is required.")
        if container not in self.containers:
            return self._not_found("ContainerNotFound", container)
        blobs = self.containers[container]
        if blob_name not in blobs:
            return self._not_found("BlobNotFound", blob_name)
        blob = blobs[blob_name]
        if request.method.upper() == "HEAD":
            return Response(
                status=200,
                headers=self._blob_headers(blob),
                body=b"",
                request_id=self._request_id(),
            )
        if request.method.upper() != "GET":
            return self._error(
                405, "UnsupportedHttpVerb", f"{request.method} is not supported by this fake."
            )
        return self._get(container, blob_name, blob, request)

    def _blob_headers(self, blob: FakeBlob) -> dict[str, str]:
        headers = {
            "content-length": str(len(blob.data)),
            "content-type": blob.content_type,
            "etag": quote_etag(blob.etag),
            "last-modified": format_http_date(blob.last_modified),
            "x-ms-blob-type": "BlockBlob",
            "x-ms-request-id": self._request_id(),
            "accept-ranges": "bytes",
        }
        for key, value in blob.metadata.items():
            headers[f"x-ms-meta-{key}"] = value
        return headers

    def _get(
        self,
        container: str,
        name: str,
        blob: FakeBlob,
        request: Request,
    ) -> Response | tuple[DownloadResult, list[bytes]]:
        if_none_match = normalize_etag(request.header("if-none-match"))
        if if_none_match and if_none_match == blob.etag:
            headers = self._blob_headers(blob)
            headers.pop("content-length", None)
            headers["content-length"] = "0"
            return (
                DownloadResult(status=304, headers=headers, bytes_written=0),
                [],
            )
        if_match = normalize_etag(request.header("if-match"))
        if if_match and if_match != blob.etag:
            return (
                DownloadResult(
                    status=412,
                    headers={
                        "x-ms-error-code": "ConditionNotMet",
                        "content-type": "application/xml",
                        "x-ms-request-id": self._request_id(),
                    },
                    bytes_written=0,
                ),
                [],
            )
        raw_range = request.header("x-ms-range") or request.header("range")
        if raw_range:
            if_range = normalize_etag(request.header("x-ms-if-range"))
            if if_range and if_range != blob.etag:
                raw_range = ""  # validator moved: serve the whole object instead
        if raw_range:
            start = self._parse_range(raw_range)
            if start is None or (start >= len(blob.data) and blob.data):
                return (
                    DownloadResult(
                        status=416,
                        headers={
                            "x-ms-error-code": "InvalidRange",
                            "content-range": f"bytes */{len(blob.data)}",
                            "x-ms-request-id": self._request_id(),
                        },
                        bytes_written=0,
                    ),
                    [],
                )
            body = blob.data[start:]
            headers = self._blob_headers(blob)
            headers["content-length"] = str(len(body))
            headers["content-range"] = f"bytes {start}-{len(blob.data) - 1}/{len(blob.data)}"
            return (
                DownloadResult(
                    status=206,
                    headers=headers,
                    bytes_written=len(body),
                    sha256=hashlib.sha256(body).hexdigest(),
                    request_id=headers["x-ms-request-id"],
                ),
                [body[i : i + 4096] for i in range(0, len(body), 4096)],
            )
        headers = self._blob_headers(blob)
        return (
            DownloadResult(
                status=200,
                headers=headers,
                bytes_written=len(blob.data),
                sha256=hashlib.sha256(blob.data).hexdigest(),
                request_id=headers["x-ms-request-id"],
            ),
            [blob.data[i : i + 4096] for i in range(0, len(blob.data), 4096)],
        )

    @staticmethod
    def _parse_range(value: str) -> int | None:
        if not value.startswith("bytes="):
            return None
        span = value[len("bytes=") :].split("-", 1)[0]
        try:
            return int(span)
        except ValueError:
            return None

    def _list(self, container: str, request: Request) -> Response:
        if container not in self.containers:
            return self._not_found("ContainerNotFound", container)
        query = dict(request.query)
        prefix = query.get("prefix", "")
        try:
            page_size = int(query.get("maxresults", "5000"))
        except ValueError:
            page_size = 5000
        marker = query.get("marker", "")
        include_metadata = "metadata" in query.get("include", "")
        names = sorted(name for name in self.containers[container] if name.startswith(prefix))
        start = 0
        if marker:
            try:
                start = int(base64.b64decode(marker.encode()).decode())
            except (ValueError, UnicodeDecodeError):
                return self._error(400, "InvalidQueryParameterValue", "The marker is not valid.")
        window = names[start : start + page_size]
        root = ElementTree.Element(
            "EnumerationResults",
            {
                "ServiceEndpoint": f"https://{self.account}.blob.core.windows.net/",
                "ContainerName": container,
            },
        )
        blobs_element = ElementTree.SubElement(root, "Blobs")
        for name in window:
            blob = self.containers[container][name]
            blob_element = ElementTree.SubElement(blobs_element, "Blob")
            ElementTree.SubElement(blob_element, "Name").text = name
            props = ElementTree.SubElement(blob_element, "Properties")
            ElementTree.SubElement(props, "Last-Modified").text = format_http_date(
                blob.last_modified
            )
            ElementTree.SubElement(props, "Etag").text = quote_etag(blob.etag)
            ElementTree.SubElement(props, "Content-Length").text = str(len(blob.data))
            ElementTree.SubElement(props, "Content-Type").text = blob.content_type
            ElementTree.SubElement(props, "BlobType").text = "BlockBlob"
            if include_metadata and blob.metadata:
                meta = ElementTree.SubElement(blob_element, "Metadata")
                for key, value in blob.metadata.items():
                    ElementTree.SubElement(meta, key).text = value
        next_index = start + page_size
        marker_element = ElementTree.SubElement(root, "NextMarker")
        if next_index < len(names):
            marker_element.text = base64.b64encode(str(next_index).encode()).decode()
        body = b'<?xml version="1.0" encoding="utf-8"?>' + ElementTree.tostring(
            root, encoding="utf-8"
        )
        return Response(
            status=200,
            headers={"content-type": "application/xml", "x-ms-request-id": self._request_id()},
            body=body,
        )


class FakeTransport:
    """A :class:`Transport` backed by :class:`FakeBlobService`."""

    def __init__(self, service: FakeBlobService) -> None:
        self.service = service

    @property
    def requests(self) -> list[Request]:
        return self.service.requests

    def send(self, request: Request) -> Response:
        result = self.service.handle(request)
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
        result = self.service.handle(request)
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

    def close(self) -> None:
        """Nothing to close; present so callers can be transport-agnostic."""


def xml_names(payload: bytes) -> Iterable[Any]:
    """Helper for tests that want to inspect a listing body."""
    root = ElementTree.fromstring(payload)
    return [element.text for element in root.iter() if element.tag.endswith("Name")]
