"""The warmer: planning, revalidation, budgets, manifests, failure accounting."""

from __future__ import annotations

from pathlib import Path

import pytest

from azure_blob_cache_warmer import BlobClient, BlobStore, ClientConfig
from azure_blob_cache_warmer.errors import ManifestError, NotFoundError
from azure_blob_cache_warmer.models import BlobRef
from azure_blob_cache_warmer.retry import RetryPolicy
from azure_blob_cache_warmer.testing import (
    DEFAULT_ACCOUNT,
    DEFAULT_KEY,
    FakeBlobService,
    FakeTransport,
)
from azure_blob_cache_warmer.warmer import (
    Warmer,
    WarmOptions,
    format_bytes,
    load_manifest,
)


def _warmer(client: BlobClient, store: BlobStore, **options: object) -> Warmer:
    return Warmer(client, store, WarmOptions(**options), clock=lambda: 0.0)  # type: ignore[arg-type]


def test_warm_fetches_everything_missing(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store).warm("media")
    assert report.fetched == 3
    assert report.failed == 0
    assert report.ok
    assert report.bytes_written == 5 + 400 + 5
    assert store.stats().entries == 3


def test_second_warm_transfers_nothing(
    client: BlobClient, store: BlobStore, service: FakeBlobService
) -> None:
    _warmer(client, store).warm("media")
    before = len(service.requests)
    report = _warmer(client, store).warm("media")
    assert report.fetched == 0
    assert report.unchanged == 3
    blob_gets = [
        request
        for request in service.requests[before:]
        if request.method == "GET" and dict(request.query).get("comp") != "list"
    ]
    assert blob_gets == []


def test_plan_reports_why_each_blob_is_needed(client: BlobClient, store: BlobStore) -> None:
    plan = _warmer(client, store).plan("media")
    assert {task.reason for task in plan.tasks} == {"missing"}
    assert plan.planned_bytes == 410
    assert plan.total == 3


def test_plan_marks_a_changed_blob_stale(
    client: BlobClient, store: BlobStore, service: FakeBlobService
) -> None:
    _warmer(client, store).warm("media")
    service.put_blob("media", "alpha.txt", b"alpha changed")
    plan = _warmer(client, store).plan("media")
    assert [(task.ref.name, task.reason) for task in plan.tasks] == [("alpha.txt", "stale")]
    assert len(plan.unchanged) == 2


def test_revalidate_turns_unchanged_entries_into_304s(
    client: BlobClient, store: BlobStore, service: FakeBlobService
) -> None:
    _warmer(client, store).warm("media")
    service.put_blob("media", "alpha.txt", b"alpha v2")
    report = _warmer(client, store, revalidate=True).warm("media")
    assert report.revalidated == 2
    assert report.fetched == 1
    assert report.unchanged == 0


def test_revalidate_refreshes_a_changed_payload(
    client: BlobClient, store: BlobStore, service: FakeBlobService
) -> None:
    _warmer(client, store).warm("media")
    service.put_blob("media", "alpha.txt", b"alpha v2")
    _warmer(client, store, revalidate=True).warm("media")
    entry = store.entry("media", "alpha.txt")
    assert entry is not None
    assert Path(entry.path).read_bytes() == b"alpha v2"


def test_oversized_blobs_are_skipped_not_downloaded(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store, max_blob_bytes=100).warm("media")
    assert report.oversized == 1
    assert report.fetched == 2
    assert store.entry("media", "beta.bin") is None


def test_prefix_filters_the_listing(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store).warm("media", prefix="nested/")
    assert report.fetched == 1
    assert store.entry("media", "nested/gamma.txt") is not None


def test_budget_evicts_before_fetching(client: BlobClient, store: BlobStore) -> None:
    _warmer(client, store).warm("media", prefix="nested/")  # 5 bytes cached
    report = _warmer(client, store, budget_bytes=350).warm("media")
    assert report.evicted >= 1
    assert store.stats().total_bytes <= 350
    assert report.fetched == 2


def test_budget_trimmed_after_a_plan_larger_than_the_cache(
    client: BlobClient, store: BlobStore
) -> None:
    # concurrency=1 pins the LRU order so the trim is deterministic: alpha is
    # fetched first, nested/gamma.txt last, and only the newest entry survives.
    report = _warmer(client, store, budget_bytes=200, concurrency=1).warm("media")
    assert report.evicted == 2
    assert report.bytes_evicted == 405
    assert store.stats().total_bytes <= 200
    # LRU wins: the blob fetched last in the run is the one that survives.
    assert store.entry("media", "nested/gamma.txt") is not None
    assert store.entry("media", "alpha.txt") is None


def test_budget_does_not_evict_when_everything_fits(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store, budget_bytes=10_000).warm("media")
    assert report.evicted == 0
    assert store.stats().entries == 3


def test_dry_run_plans_without_downloading(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store, dry_run=True).warm("media")
    assert report.planned == 3
    assert report.fetched == 0
    assert report.dry_run
    assert store.stats().entries == 0


def test_manifest_mode_heads_each_name(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store).warm("media", manifest=["alpha.txt", "nested/gamma.txt"])
    assert report.fetched == 2
    assert store.stats().entries == 2


def test_manifest_mode_fails_loudly_on_a_missing_name(client: BlobClient, store: BlobStore) -> None:
    with pytest.raises(NotFoundError, match="not found"):
        _warmer(client, store).warm("media", manifest=["alpha.txt", "ghost.txt"])


def test_max_failures_stops_the_run(service: FakeBlobService, store: BlobStore) -> None:
    config = ClientConfig(
        account=DEFAULT_ACCOUNT, key=DEFAULT_KEY, retry=RetryPolicy(attempts=1, base_delay=0.0)
    )
    client = BlobClient(config, transport=FakeTransport(service), sleep=lambda seconds: None)
    for name in ("alpha.txt", "beta.bin", "nested/gamma.txt"):
        service.fault(500, code="InternalError", blob=name)
    report = _warmer(client, store, concurrency=1, max_failures=1).warm("media")
    assert not report.ok
    assert report.failures[0].hint
    assert any(failure.name == "*" for failure in report.failures)


def test_a_failing_blob_is_reported_with_its_hint(
    service: FakeBlobService, store: BlobStore
) -> None:
    client = BlobClient(
        ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY, retry=RetryPolicy(attempts=1)),
        transport=FakeTransport(service),
        sleep=lambda seconds: None,
    )
    service.fault(403, code="AuthorizationFailure", blob="alpha.txt")
    report = _warmer(client, store, concurrency=1).warm("media")
    assert report.failed >= 1
    assert "AuthorizationFailure" in report.failures[0].reason or "403" in report.failures[0].reason


def test_partial_download_is_resumed(client: BlobClient, store: BlobStore) -> None:
    ref = BlobRef(container="media", name="beta.bin", size=400, etag="0x1")
    head = client.head("media", "beta.bin")
    handle = store.open_part(head)
    handle.write(b"beta" * 10)
    store.suspend(handle)
    report = _warmer(client, store).warm("media", manifest=["beta.bin"])
    assert report.fetched == 1
    entry = store.entry("media", "beta.bin")
    assert entry is not None
    assert entry.size == 400
    assert Path(entry.path).read_bytes() == b"beta" * 100
    assert ref.key


def test_a_changed_blob_restarts_instead_of_stitching(
    client: BlobClient, store: BlobStore, service: FakeBlobService
) -> None:
    old = client.head("media", "beta.bin")
    handle = store.open_part(old)
    handle.write(b"beta" * 10)
    store.suspend(handle)
    service.put_blob("media", "beta.bin", b"B" * 50)  # new version, smaller
    report = _warmer(client, store).warm("media", manifest=["beta.bin"])
    assert report.fetched == 1
    entry = store.entry("media", "beta.bin")
    assert entry is not None
    assert Path(entry.path).read_bytes() == b"B" * 50


def test_report_serialises_every_field(client: BlobClient, store: BlobStore) -> None:
    report = _warmer(client, store).warm("media")
    payload = report.to_dict()
    assert payload["fetched"] == 3
    assert payload["summary"].startswith("3 planned")
    assert payload["ok"] is True
    assert payload["failures"] == []


def test_summary_mentions_revalidation(client: BlobClient, store: BlobStore) -> None:
    _warmer(client, store).warm("media")
    report = _warmer(client, store, revalidate=True).warm("media")
    assert "revalidated" in report.summary()


def test_summary_mentions_eviction(client: BlobClient, store: BlobStore) -> None:
    _warmer(client, store).warm("media")
    report = _warmer(client, store, budget_bytes=200).warm("media")
    assert "evicted" in report.summary()


def test_options_validate_their_inputs() -> None:
    with pytest.raises(ValueError, match="concurrency"):
        WarmOptions(concurrency=0)
    with pytest.raises(ValueError, match="budget_bytes"):
        WarmOptions(budget_bytes=-1)


def test_load_manifest_parses_a_file(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.txt"
    manifest.write_text("# comment\nalpha.txt\n\nbeta.bin\nalpha.txt\n")
    assert load_manifest(manifest) == ["alpha.txt", "beta.bin"]


def test_load_manifest_accepts_an_iterable() -> None:
    assert load_manifest([" a ", "b", ""]) == ["a", "b"]


def test_load_manifest_rejects_empty_and_absolute_input(tmp_path: Path) -> None:
    empty = tmp_path / "empty.txt"
    empty.write_text("\n# nothing\n")
    with pytest.raises(ManifestError, match="no blob names"):
        load_manifest(empty)
    with pytest.raises(ManifestError, match="not a blob name"):
        load_manifest(["/absolute/name"])


def test_load_manifest_reports_a_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ManifestError, match="cannot read"):
        load_manifest(tmp_path / "absent.txt")


@pytest.mark.parametrize(
    ("count", "expected"),
    [(0, "0 B"), (512, "512 B"), (1024, "1.0 KiB"), (1536, "1.5 KiB"), (5 * 1024**3, "5.0 GiB")],
)
def test_format_bytes(count: int, expected: str) -> None:
    assert format_bytes(count) == expected


def test_two_warmers_do_not_double_download(service: FakeBlobService, store: BlobStore) -> None:
    """The per-blob lock makes the second worker find the entry already committed."""
    transport = FakeTransport(service)
    config = ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY)
    first = BlobClient(config, transport=transport, sleep=lambda seconds: None)
    second = BlobClient(config, transport=transport, sleep=lambda seconds: None)
    warmer_a = _warmer(first, store, concurrency=1)
    warmer_b = _warmer(second, store, concurrency=1)
    warmer_a.warm("media", manifest=["beta.bin"])
    report = warmer_b.warm("media", manifest=["beta.bin"])
    assert report.fetched == 0
    assert report.unchanged == 1
