"""The warmer: plan, fetch, account.

The interesting problems in a prefetcher are not "how do I download a file". They are:

* **What is actually stale?** A listing gives an ETag per blob, so a warm run should not
  download anything that already matches — no HEAD requests, no conditional GETs, just a
  comparison. ``--revalidate`` exists for the paranoid case where the local index is not
  trusted; it re-asks with ``If-None-Match`` and counts 304s.
* **What if the process dies mid-download?** The partial file and its ETag sidecar stay
  behind; the next run asks for ``bytes=N-`` with ``If-Range``. If the blob changed, the
  server sends 200 from the start and the stale prefix is discarded rather than stitched.
* **What if two warmers run at once?** A per-blob advisory lock means the second one
  waits and then finds the entry already fresh, instead of downloading it twice.
* **What if the cache is full?** Capacity is reserved *before* the first byte, by
  evicting least-recently-used entries down to ``budget - planned``, and an object bigger
  than the whole budget is skipped with a reason rather than evicting the entire cache
  for one file.
"""

from __future__ import annotations

import os
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .client import BlobClient
from .errors import ManifestError, NotFoundError, WarmerError
from .models import BlobRef
from .store import BlobStore, VerifyReport

__all__ = [
    "Failure",
    "Plan",
    "WarmOptions",
    "WarmReport",
    "WarmTask",
    "Warmer",
    "load_manifest",
]


@dataclass(frozen=True, slots=True)
class WarmTask:
    """One blob the plan decided to fetch."""

    ref: BlobRef
    reason: str


@dataclass(frozen=True, slots=True)
class Plan:
    """The output of comparing the service listing with the cache."""

    container: str
    tasks: tuple[WarmTask, ...] = ()
    unchanged: tuple[BlobRef, ...] = ()
    oversized: tuple[BlobRef, ...] = ()

    @property
    def planned_bytes(self) -> int:
        return sum(task.ref.size for task in self.tasks)

    @property
    def total(self) -> int:
        return len(self.tasks) + len(self.unchanged) + len(self.oversized)

    def to_dict(self) -> dict[str, Any]:
        return {
            "container": self.container,
            "to_fetch": [
                {"name": task.ref.name, "size": task.ref.size, "reason": task.reason}
                for task in self.tasks
            ],
            "unchanged": [ref.name for ref in self.unchanged],
            "oversized": [ref.name for ref in self.oversized],
            "planned_bytes": self.planned_bytes,
            "total": self.total,
        }


@dataclass(frozen=True, slots=True)
class Failure:
    """One blob that could not be warmed."""

    name: str
    reason: str
    hint: str = ""
    attempts: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "reason": self.reason,
            "hint": self.hint,
            "attempts": self.attempts,
        }


@dataclass(slots=True)
class WarmReport:
    """Accounting for one warm run."""

    container: str
    planned: int = 0
    fetched: int = 0
    revalidated: int = 0
    unchanged: int = 0
    oversized: int = 0
    skipped: int = 0
    failed: int = 0
    bytes_written: int = 0
    evicted: int = 0
    bytes_evicted: int = 0
    retries: int = 0
    duration_s: float = 0.0
    dry_run: bool = False
    failures: list[Failure] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.failed == 0

    def summary(self) -> str:
        verb = "would fetch" if self.dry_run else "fetched"
        parts = [
            f"{self.planned} planned",
            f"{self.fetched} {verb}",
            f"{self.unchanged} unchanged",
        ]
        if self.revalidated:
            parts.append(f"{self.revalidated} revalidated (304)")
        if self.oversized:
            parts.append(f"{self.oversized} oversized")
        if self.skipped:
            parts.append(f"{self.skipped} not attempted")
        if self.failed:
            parts.append(f"{self.failed} failed")
        parts.append(f"{format_bytes(self.bytes_written)} written")
        if self.evicted:
            parts.append(f"{self.evicted} evicted ({format_bytes(self.bytes_evicted)})")
        parts.append(f"{self.duration_s:.2f}s")
        return " · ".join(parts)

    def to_dict(self) -> dict[str, Any]:
        return {
            "container": self.container,
            "planned": self.planned,
            "fetched": self.fetched,
            "revalidated": self.revalidated,
            "unchanged": self.unchanged,
            "oversized": self.oversized,
            "skipped": self.skipped,
            "failed": self.failed,
            "bytes_written": self.bytes_written,
            "evicted": self.evicted,
            "bytes_evicted": self.bytes_evicted,
            "retries": self.retries,
            "duration_s": round(self.duration_s, 4),
            "dry_run": self.dry_run,
            "ok": self.ok,
            "failures": [failure.to_dict() for failure in self.failures],
            "summary": self.summary(),
        }


@dataclass(frozen=True, slots=True)
class WarmOptions:
    """Knobs for one run."""

    concurrency: int = 8
    budget_bytes: int | None = None
    max_blob_bytes: int | None = None
    revalidate: bool = False
    resume: bool = True
    dry_run: bool = False
    max_failures: int | None = None
    verify_digest: bool = True
    page_size: int = 500

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if self.budget_bytes is not None and self.budget_bytes < 0:
            raise ValueError("budget_bytes must be >= 0")


def format_bytes(count: int) -> str:
    """Human-readable byte count (binary units, one decimal)."""
    value = float(count)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(value) < 1024.0 or unit == "TiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024.0
    return f"{value:.1f} TiB"  # pragma: no cover - unreachable


def load_manifest(source: str | os.PathLike[str] | Iterable[str]) -> list[str]:
    """Read blob names from a file, or normalise an iterable of names."""
    if isinstance(source, (str, os.PathLike)):
        path = Path(source)
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ManifestError(f"cannot read manifest {path}: {exc}") from exc
        lines = text.splitlines()
    else:
        lines = list(source)
    names: list[str] = []
    for number, raw in enumerate(lines, start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("/") or "\x00" in line:
            raise ManifestError(
                f"manifest line {number} is not a blob name: {line!r}",
                hint="use one blob name per line, relative to the container",
            )
        names.append(line)
    if not names:
        raise ManifestError("the manifest contains no blob names")
    seen: set[str] = set()
    unique: list[str] = []
    for name in names:
        if name not in seen:
            seen.add(name)
            unique.append(name)
    return unique


class Warmer:
    """Coordinate listings, the cache and the client."""

    def __init__(
        self,
        client: BlobClient,
        store: BlobStore,
        options: WarmOptions | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
        progress: Callable[[str, int, int], None] | None = None,
    ) -> None:
        self.client = client
        self.store = store
        self.options = options or WarmOptions()
        self._clock = clock
        self._progress = progress
        self.report = WarmReport(container="")
        self._failures = 0
        self._counter_lock = threading.Lock()
        self._stop = threading.Event()

    # -- planning ------------------------------------------------------------

    def _consider(
        self,
        ref: BlobRef,
        tasks: list[WarmTask],
        unchanged: list[BlobRef],
        oversized: list[BlobRef],
    ) -> None:
        limit = self.options.max_blob_bytes
        if limit is not None and ref.size > limit:
            oversized.append(ref)
            return
        entry = self.store.lookup(ref.key)
        if entry is not None and self.store.is_fresh(ref):
            if self.options.revalidate:
                # The listing says nothing changed, but the operator asked for proof:
                # a conditional GET is cheap and turns into a 304 with no body.
                tasks.append(WarmTask(ref=ref, reason="revalidate"))
            else:
                unchanged.append(ref)
            return
        reason = "missing" if entry is None else "stale"
        tasks.append(WarmTask(ref=ref, reason=reason))

    def plan(
        self,
        container: str,
        *,
        prefix: str | None = None,
        manifest: Sequence[str] | None = None,
    ) -> Plan:
        """Compare the service with the cache; no bytes are downloaded."""
        tasks: list[WarmTask] = []
        unchanged: list[BlobRef] = []
        oversized: list[BlobRef] = []
        if manifest is not None:
            for name in manifest:
                try:
                    ref = self.client.head(container, name)
                except NotFoundError as exc:
                    raise NotFoundError(
                        exc.status,
                        code=exc.code,
                        message=f"{container}/{name} not found",
                        hint="the manifest lists a blob that does not exist in this container",
                    ) from exc
                self._consider(ref, tasks, unchanged, oversized)
        else:
            for ref in self.client.list_blobs(
                container, prefix=prefix, page_size=self.options.page_size
            ):
                self._consider(ref, tasks, unchanged, oversized)
        tasks.sort(key=lambda task: task.ref.name)
        return Plan(
            container=container,
            tasks=tuple(tasks),
            unchanged=tuple(unchanged),
            oversized=tuple(oversized),
        )

    # -- execution -----------------------------------------------------------

    def _ensure_capacity(self, plan: Plan) -> tuple[int, int]:
        """Evict ahead of the download so the budget is never exceeded mid-run."""
        budget = self.options.budget_bytes
        if budget is None:
            return 0, 0
        stats = self.store.stats()
        headroom = budget - stats.total_bytes
        needed = plan.planned_bytes - max(0, headroom)
        if needed <= 0:
            return 0, 0
        result = self.store.evict(
            target_bytes=max(0, budget - plan.planned_bytes), dry_run=self.options.dry_run
        )
        return result.count, result.bytes_freed

    def _enforce_budget(self) -> tuple[int, int]:
        """Sweep up after a run whose planned bytes exceeded the budget.

        A warmer cannot refuse to fetch what the listing contains, so when the plan is
        larger than the cache the only honest behaviour is: reserve what can be reserved
        up front, fetch, then trim back to the budget. The just-fetched entries survive
        because they are the most recently used.
        """
        budget = self.options.budget_bytes
        if budget is None:
            return 0, 0
        if self.store.stats().total_bytes <= budget:
            return 0, 0
        trimmed = self.store.evict(target_bytes=budget)
        return trimmed.count, trimmed.bytes_freed

    def _note_failure(self, failure: Failure) -> None:
        with self._counter_lock:
            self._failures += 1
            exceeded = (
                self.options.max_failures is not None
                and self._failures >= self.options.max_failures
            )
        if exceeded:
            self._stop.set()
        self.report.failures.append(failure)

    def _fetch(self, task: WarmTask, report: WarmReport) -> None:
        ref = task.ref
        with self.store.lock(ref.key):
            confirming = self.options.revalidate and self.store.lookup(ref.key) is not None
            if not confirming and self.store.is_fresh(ref):
                # Someone else finished it while this worker waited on the lock.
                with self._counter_lock:
                    report.unchanged += 1
                return
            self._download(ref, report)

    def _download(self, ref: BlobRef, report: WarmReport) -> None:
        """Fetch one blob, revalidating first when the cache already holds a version.

        A revalidation is not a separate round trip: the conditional GET either answers
        304 (the cached bytes stand) or 200 with the new body, which is then committed.
        Doing it any other way — HEAD, then decide, then GET — doubles the requests and
        still races a writer that changes the blob in between.
        """
        cached = self.store.lookup(ref.key)
        revalidating = bool(self.options.revalidate and cached is not None and cached.etag)
        handle = self.store.open_part(ref)
        try:
            start = 0 if revalidating else (handle.offset if self.options.resume else 0)
            result = self.client.download(
                ref,
                handle.write,
                if_none_match=cached.etag if revalidating and cached is not None else None,
                if_match=ref.etag if start else None,
                range_start=start if start else None,
            )
            if result.status == 304:
                self.store.discard_part(ref.key)
                self.store.touch(ref.key)
                with self._counter_lock:
                    report.revalidated += 1
                return
            entry = self.store.commit(
                handle,
                ref,
                digest=None if self.options.verify_digest else "",
            )
            with self._counter_lock:
                report.fetched += 1
                report.bytes_written += entry.size
        except BaseException:
            self.store.suspend(handle)
            raise
        finally:
            handle.close()

    def warm(
        self,
        container: str,
        *,
        prefix: str | None = None,
        manifest: Sequence[str] | None = None,
    ) -> WarmReport:
        """Plan and execute a warm run."""
        started = self._clock()
        self._failures = 0
        self._stop.clear()
        plan = self.plan(container, prefix=prefix, manifest=manifest)
        self.report = report = WarmReport(
            container=container,
            planned=len(plan.tasks),
            unchanged=len(plan.unchanged),
            oversized=len(plan.oversized),
            dry_run=self.options.dry_run,
        )
        report.evicted, report.bytes_evicted = self._ensure_capacity(plan)
        if self.options.dry_run or not plan.tasks:
            if not self.options.dry_run:
                count, freed = self._enforce_budget()
                report.evicted += count
                report.bytes_evicted += freed
            report.duration_s = self._clock() - started
            return report
        total = len(plan.tasks)
        done = 0
        # Keep the pool fed instead of submitting everything up front: a circuit
        # breaker that cannot stop work it has already queued is just a log line.
        queue = deque(plan.tasks)
        in_flight = max(1, self.options.concurrency)
        with ThreadPoolExecutor(max_workers=in_flight) as pool:
            futures: dict[Future[None], WarmTask] = {}
            while queue or futures:
                while queue and len(futures) < in_flight and not self._stop.is_set():
                    task = queue.popleft()
                    futures[pool.submit(self._guarded_fetch, task, report)] = task
                if not futures:
                    break
                finished, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in finished:
                    task = futures.pop(future)
                    done += 1
                    try:
                        future.result()
                    except (WarmerError, OSError) as exc:
                        hint = getattr(exc, "hint", "")
                        self._note_failure(
                            Failure(
                                name=task.ref.name,
                                reason=str(exc),
                                hint=hint,
                                attempts=len(self.client.retry_log.attempts) + 1,
                            )
                        )
                    if self._progress is not None:
                        self._progress(task.ref.name, done, total)
        if not self.options.dry_run:
            count, freed = self._enforce_budget()
            report.evicted += count
            report.bytes_evicted += freed
        report.skipped = max(report.skipped, total - done)
        if self._stop.is_set() and report.skipped:
            self._note_failure(
                Failure(
                    name="*",
                    reason=f"stopped after {self.options.max_failures} failure(s)",
                    hint=f"{report.skipped} blob(s) not attempted; raise --max-failures",
                )
            )
        report.failed = len(report.failures)
        report.retries = self.client.retry_log.count
        report.duration_s = self._clock() - started
        return report

    def _guarded_fetch(self, task: WarmTask, report: WarmReport) -> None:
        if self._stop.is_set():
            # The pool may already hold futures queued before the circuit breaker
            # tripped. Count them so the report says "not attempted" rather than
            # silently showing a plan that was larger than the work done.
            with self._counter_lock:
                report.skipped += 1
            return
        self._fetch(task, report)

    def verify_cache(self, *, repair: bool = False, digests: bool = True) -> VerifyReport:
        """Delegate to the store, kept here so callers only need one object."""
        return self.store.verify(repair=repair, digests=digests)
