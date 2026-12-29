"""Shared fixtures: a fake service, a signed client, a temporary cache."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest

from azure_blob_cache_warmer import BlobClient, BlobStore, ClientConfig
from azure_blob_cache_warmer.testing import (
    DEFAULT_ACCOUNT,
    DEFAULT_KEY,
    FakeBlobService,
    FakeTransport,
)


class FakeClock:
    """Deterministic clock: every call advances by a fixed step."""

    def __init__(self, start: float = 1_700_000_000.0, step: float = 1.0) -> None:
        self.value = start
        self.step = step

    def __call__(self) -> float:
        self.value += self.step
        return self.value


@pytest.fixture
def service() -> FakeBlobService:
    fake = FakeBlobService(clock=lambda: datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC))
    fake.create_container("media")
    fake.put_blob("media", "alpha.txt", b"alpha")
    fake.put_blob("media", "beta.bin", b"beta" * 100)
    fake.put_blob("media", "nested/gamma.txt", b"gamma")
    return fake


@pytest.fixture
def transport(service: FakeBlobService) -> FakeTransport:
    return FakeTransport(service)


@pytest.fixture
def config() -> ClientConfig:
    return ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY)


@pytest.fixture
def client(config: ClientConfig, transport: FakeTransport) -> Iterator[BlobClient]:
    instance = BlobClient(config, transport=transport, sleep=lambda _seconds: None)
    yield instance
    instance.close()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store(tmp_path: Path, clock: FakeClock) -> Iterator[BlobStore]:
    instance = BlobStore(tmp_path / "cache", clock=clock)
    yield instance
    instance.close()
