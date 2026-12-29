"""The cache: commit, resume, evict, verify, lock."""

from __future__ import annotations

import os
import sqlite3
import threading
from pathlib import Path

import pytest

from azure_blob_cache_warmer.errors import (
    CacheCorruptError,
    ConfigError,
    IntegrityError,
    LockTimeout,
    WarmerError,
)
from azure_blob_cache_warmer.models import BlobRef
from azure_blob_cache_warmer.store import BlobStore, hash_file


def _ref(name: str, size: int, etag: str = "0x1") -> BlobRef:
    return BlobRef(container="media", name=name, size=size, etag=etag)


def _put(store: BlobStore, name: str, data: bytes, etag: str = "0x1") -> BlobRef:
    ref = _ref(name, len(data), etag)
    handle = store.open_part(ref)
    handle.write(data)
    store.commit(handle, ref)
    return ref


def test_commit_records_the_payload_and_its_digest(store: BlobStore, tmp_path: Path) -> None:
    ref = _put(store, "a.txt", b"hello")
    entry = store.lookup(ref.key)
    assert entry is not None
    assert entry.size == 5
    assert entry.etag == "0x1"
    assert Path(entry.path).read_bytes() == b"hello"
    assert len(entry.sha256) == 64
    assert entry.verified_at is not None


def test_commit_is_idempotent_and_updates_the_etag(store: BlobStore) -> None:
    ref = _put(store, "a.txt", b"hello", etag="0x1")
    handle = store.open_part(ref)
    handle.write(b"hello world")
    store.commit(handle, _ref("a.txt", 11, etag="0x2"))
    entry = store.lookup(ref.key)
    assert entry is not None
    assert entry.size == 11
    assert entry.etag == "0x2"
    assert store.stats().entries == 1


def test_commit_rejects_a_size_mismatch_and_keeps_the_partial(store: BlobStore) -> None:
    ref = _ref("a.txt", 100)
    handle = store.open_part(ref)
    handle.write(b"short")
    with pytest.raises(IntegrityError, match="expected 100"):
        store.commit(handle, ref)
    assert store.lookup(ref.key) is None
    assert store.part_path(ref.key).exists()


def test_is_fresh_tracks_etag_size_and_presence(store: BlobStore) -> None:
    ref = _put(store, "a.txt", b"hello")
    assert store.is_fresh(ref)
    assert not store.is_fresh(_ref("a.txt", 5, etag="0x2"))
    assert not store.is_fresh(_ref("a.txt", 6))
    Path(store.lookup(ref.key).path).unlink()  # type: ignore[union-attr]
    assert not store.is_fresh(ref)


def test_entry_lookup_by_name(store: BlobStore) -> None:
    _put(store, "nested/a.txt", b"x")
    assert store.entry("media", "nested/a.txt") is not None
    assert store.entry("media", "nested/b.txt") is None


def test_remove_deletes_row_and_payload(store: BlobStore) -> None:
    ref = _put(store, "a.txt", b"hello")
    path = Path(store.lookup(ref.key).path)  # type: ignore[union-attr]
    assert store.remove(ref.key)
    assert not path.exists()
    assert store.lookup(ref.key) is None
    assert not store.remove(ref.key)


def test_touch_updates_lru_order(store: BlobStore) -> None:
    ref = _put(store, "a.txt", b"a")
    before = store.lookup(ref.key).last_access  # type: ignore[union-attr]
    store.touch(ref.key, hits=2)
    after = store.lookup(ref.key)
    assert after is not None
    assert after.last_access > before
    assert after.hits == 2


def test_open_part_resumes_only_for_the_same_version(store: BlobStore) -> None:
    ref = _ref("a.bin", 10, etag="0x1")
    handle = store.open_part(ref)
    handle.write(b"12345")
    store.suspend(handle)

    resumed = store.open_part(ref)
    assert resumed.offset == 5
    resumed.close()

    changed = store.open_part(_ref("a.bin", 10, etag="0x2"))
    assert changed.offset == 0  # a different version must not be stitched
    changed.close()


def test_open_part_ignores_a_partial_that_is_already_complete(store: BlobStore) -> None:
    ref = _ref("a.bin", 5, etag="0x1")
    handle = store.open_part(ref)
    handle.write(b"12345")
    store.suspend(handle)
    reopened = store.open_part(ref)
    assert reopened.offset == 0
    reopened.close()


def test_open_part_restarts_when_the_sidecar_is_corrupt(store: BlobStore) -> None:
    ref = _ref("a.bin", 10, etag="0x1")
    handle = store.open_part(ref)
    handle.write(b"1234")
    store.suspend(handle)
    (store.root / "partial" / f"{ref.key}.part.json").write_text("{not json")
    restarted = store.open_part(ref)
    assert restarted.offset == 0
    restarted.close()


def test_suspend_keeps_the_partial_and_discard_removes_it(store: BlobStore) -> None:
    ref = _ref("a.bin", 10, etag="0x1")
    handle = store.open_part(ref)
    handle.write(b"123")
    store.suspend(handle)
    assert store.part_path(ref.key).exists()
    store.discard_part(ref.key)
    assert not store.part_path(ref.key).exists()
    assert not (store.root / "partial" / f"{ref.key}.part.json").exists()


def test_prune_partials_removes_only_old_files(store: BlobStore) -> None:
    old = _ref("old.bin", 10, etag="0x1")
    new = _ref("new.bin", 10, etag="0x1")
    for ref in (old, new):
        handle = store.open_part(ref)
        handle.write(b"1")
        store.suspend(handle)
    stale = store.part_path(old.key)
    os.utime(stale, (0, 0))
    assert store.prune_partials(max_age=3600) == 1
    assert not stale.exists()
    assert store.part_path(new.key).exists()


def test_stats_and_utilisation(store: BlobStore) -> None:
    _put(store, "a.txt", b"12345")
    _put(store, "b.txt", b"12345")
    stats = store.stats()
    assert stats.entries == 2
    assert stats.total_bytes == 10
    assert stats.utilisation == 0.0  # no budget configured
    bounded = BlobStore(store.root, budget_bytes=100)
    assert bounded.stats().utilisation == pytest.approx(0.1)
    bounded.close()


def test_evict_removes_least_recently_used_first(store: BlobStore) -> None:
    first = _put(store, "first", b"a" * 100)
    _put(store, "second", b"b" * 100)
    _put(store, "third", b"c" * 100)
    store.touch(first.key)  # first is now the newest
    result = store.evict(target_bytes=150)
    assert result.count == 2
    assert {entry.name for entry in result.removed} == {"second", "third"}
    assert result.remaining_bytes == 100
    assert store.lookup(first.key) is not None


def test_evict_is_a_no_op_under_budget(store: BlobStore) -> None:
    _put(store, "a", b"x")
    result = store.evict(target_bytes=10_000)
    assert result.count == 0
    assert store.stats().entries == 1


def test_evict_dry_run_touches_nothing(store: BlobStore) -> None:
    _put(store, "a", b"x" * 10)
    result = store.evict(target_bytes=0, dry_run=True)
    assert result.count == 1
    assert result.dry_run
    assert store.stats().entries == 1


def test_evict_protects_selected_keys(store: BlobStore) -> None:
    keep = _put(store, "keep", b"k" * 10)
    drop = _put(store, "drop", b"d" * 10)
    result = store.evict(target_bytes=0, protect={keep.key})
    assert [entry.name for entry in result.removed] == ["drop"]
    assert store.lookup(keep.key) is not None
    assert store.lookup(drop.key) is None


def test_evict_respects_the_configured_budget(tmp_path: Path, clock: object) -> None:
    store = BlobStore(tmp_path / "c", budget_bytes=10, clock=clock)  # type: ignore[arg-type]
    _put(store, "a", b"x" * 20)
    result = store.evict()
    assert result.count == 1
    assert store.stats().total_bytes == 0
    store.close()


def test_verify_detects_missing_truncated_and_corrupt_payloads(store: BlobStore) -> None:
    gone = _put(store, "gone", b"1234")
    short = _put(store, "short", b"1234")
    rotated = _put(store, "rotated", b"1234")
    Path(store.lookup(gone.key).path).unlink()  # type: ignore[union-attr]
    Path(store.lookup(short.key).path).write_bytes(b"12")  # type: ignore[union-attr]
    Path(store.lookup(rotated.key).path).write_bytes(b"9999")  # type: ignore[union-attr]

    report = store.verify()
    assert report.checked == 3
    assert report.missing == ("media/gone",)
    assert report.size_mismatch == ("media/short",)
    assert report.digest_mismatch == ("media/rotated",)
    assert report.problems == 3


def test_verify_can_skip_digests(store: BlobStore) -> None:
    ref = _put(store, "rotated", b"1234")
    Path(store.lookup(ref.key).path).write_bytes(b"9999")  # type: ignore[union-attr]
    assert store.verify(digests=False).problems == 0


def test_verify_repair_drops_bad_entries(store: BlobStore) -> None:
    ref = _put(store, "rotated", b"1234")
    Path(store.lookup(ref.key).path).write_bytes(b"9999")  # type: ignore[union-attr]
    report = store.verify(repair=True)
    assert report.repaired == 1
    assert store.lookup(ref.key) is None


def test_verify_limit_stops_early(store: BlobStore) -> None:
    for index in range(3):
        _put(store, f"b{index}", b"x")
    assert store.verify(limit=1).checked == 1


def test_lock_is_exclusive_within_a_process(store: BlobStore) -> None:
    with (
        store.lock("key", timeout=1.0),
        pytest.raises(LockTimeout),
        store.lock("key", timeout=0.05),
    ):
        pass


def test_lock_is_released_after_an_error(store: BlobStore) -> None:
    with pytest.raises(RuntimeError), store.lock("key", timeout=1.0):
        raise RuntimeError("boom")
    with store.lock("key", timeout=1.0):
        pass


def test_threads_can_commit_concurrently(store: BlobStore) -> None:
    errors: list[BaseException] = []

    def worker(index: int) -> None:
        try:
            _put(store, f"file-{index}", b"x" * 32)
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(index,)) for index in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert errors == []
    assert store.stats().entries == 8


def test_open_rejects_a_newer_schema(tmp_path: Path) -> None:
    store = BlobStore(tmp_path / "cache")
    store.close()
    connection = sqlite3.connect(tmp_path / "cache" / "index.sqlite3")
    connection.execute("UPDATE meta SET value = '99' WHERE name = 'schema_version'")
    connection.commit()
    connection.close()
    with pytest.raises(CacheCorruptError, match="newer"):
        BlobStore(tmp_path / "cache")


def test_open_rejects_an_unusable_directory(tmp_path: Path) -> None:
    blocker = tmp_path / "file"
    blocker.write_text("not a directory")
    with pytest.raises(ConfigError, match="cannot create"):
        BlobStore(blocker / "cache")


def test_hash_file_reports_io_errors(tmp_path: Path) -> None:
    with pytest.raises(WarmerError, match="cannot read"):
        hash_file(tmp_path / "missing")


def test_entries_serialise(store: BlobStore) -> None:
    ref = _put(store, "a", b"x")
    payload = store.lookup(ref.key).to_dict()  # type: ignore[union-attr]
    assert payload["name"] == "a"
    assert payload["container"] == "media"
    assert set(payload) >= {"key", "path", "size", "etag", "sha256", "hits"}
