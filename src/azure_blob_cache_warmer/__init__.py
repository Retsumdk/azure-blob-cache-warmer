"""Warm a local read cache from Azure Blob Storage.

``azure-blob-cache-warmer`` exists for the case where a service reads the same few
thousand blobs over and over: model weights for a worker pool, reference documents for
an indexer, firmware images for a fleet. Blob Storage is cheap and durable, but it is not
local, and a cold cache means every request pays egress, latency and a rate limit.

The package prefetches what is missing, revalidates what is stale with a conditional GET,
resumes interrupted transfers with a range request, enforces a byte budget with LRU
eviction, and proves the bytes on disk before recording them. Zero runtime dependencies.

Quick start::

    from azure_blob_cache_warmer import BlobClient, BlobStore, ClientConfig, Warmer

    client = BlobClient(ClientConfig(account="mystorage", sas="sv=2022-11-02&ss=b&..."))
    with_store = BlobStore("~/.cache/weights", budget_bytes=8 * 1024**3)
    report = Warmer(client, with_store).warm("weights", prefix="v3/")
    print(report.summary())

The command line wraps the same objects: ``abw warm --container weights --prefix v3/``.
"""

from __future__ import annotations

from .client import BlobClient, ClientConfig, etag_matches
from .errors import (
    AuthError,
    BudgetError,
    CacheCorruptError,
    ConfigError,
    ConflictError,
    HttpError,
    IntegrityError,
    LockTimeout,
    ManifestError,
    NotFoundError,
    ParseError,
    RangeError,
    ServerError,
    ThrottledError,
    TransportError,
    WarmerError,
)
from .models import BlobPage, BlobRef, Request
from .retry import RetryPolicy
from .store import BlobStore, CacheEntry, CacheStats, EvictionResult, VerifyReport
from .warmer import (
    Failure,
    Plan,
    Warmer,
    WarmOptions,
    WarmReport,
    WarmTask,
    format_bytes,
    load_manifest,
)

__version__ = "1.0.0"

__all__ = [
    "AuthError",
    "BlobClient",
    "BlobPage",
    "BlobRef",
    "BlobStore",
    "BudgetError",
    "CacheCorruptError",
    "CacheEntry",
    "CacheStats",
    "ClientConfig",
    "ConfigError",
    "ConflictError",
    "EvictionResult",
    "Failure",
    "HttpError",
    "IntegrityError",
    "LockTimeout",
    "ManifestError",
    "NotFoundError",
    "ParseError",
    "Plan",
    "RangeError",
    "Request",
    "RetryPolicy",
    "ServerError",
    "ThrottledError",
    "TransportError",
    "VerifyReport",
    "WarmOptions",
    "WarmReport",
    "WarmTask",
    "Warmer",
    "WarmerError",
    "__version__",
    "etag_matches",
    "format_bytes",
    "load_manifest",
]
