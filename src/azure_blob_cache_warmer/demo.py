"""A deterministic, offline walkthrough — the demo that also serves as documentation.

Every number printed here is asserted. The scenario covers the five behaviours that make
the tool worth using, in the order an operator meets them:

1. a plan that separates missing from unchanged;
2. a warm run that survives a throttled request by retrying it;
3. a second run that transfers nothing;
4. a revalidation that turns four conditional GETs into 304s and fetches only the one
   blob that changed;
5. a truncated payload caught by ``verify``, dropped, and re-fetched;
6. an interrupted download resumed with a range request;
7. LRU eviction holding a byte budget.

The transcript is diffed byte-for-byte in CI, so a behaviour change has to be an
intentional one.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from .client import BlobClient, ClientConfig
from .store import BlobStore
from .testing import DEFAULT_ACCOUNT, DEFAULT_KEY, FakeBlobService, FakeTransport
from .warmer import Warmer, WarmOptions, format_bytes

__all__ = ["DEMO_CONTAINER", "run_demo"]

DEMO_CONTAINER = "media"

_FIXED_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


class _Counter:
    """Monotonic fake clock: one tick per call, so LRU order is the insertion order."""

    def __init__(self, start: float = 1_000.0) -> None:
        self.value = start

    def __call__(self) -> float:
        self.value += 1.0
        return self.value


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()[:12]


def run_demo() -> tuple[str, bool]:
    """Run the walkthrough, returning ``(transcript, passed)``."""
    lines: list[str] = []
    checks: list[tuple[str, bool]] = []

    def say(text: str = "") -> None:
        lines.append(text)

    def check(label: str, condition: bool) -> None:
        checks.append((label, bool(condition)))
        lines.append(f"   {'ok  ' if condition else 'FAIL'} {label}")

    def section(number: int, title: str) -> None:
        lines.append("")
        lines.append(f"{number}. {title}")

    service = FakeBlobService(clock=lambda: _FIXED_NOW)
    payloads = {
        "alpha.txt": b"alpha\n" * 4,
        "beta.bin": bytes(range(64)) * 8,
        "delta.json": b'{"delta": true, "revision": 3}',
        "epsilon.log": b"epsilon line\n" * 16,
        "gamma.csv": b"id,name\n" + b"1,gamma\n" * 100,
    }
    for name, data in payloads.items():
        service.put_blob(DEMO_CONTAINER, name, data, content_type="application/octet-stream")
    total_bytes = sum(len(data) for data in payloads.values())

    say("azure-blob-cache-warmer — offline demo")
    say(
        f"5 blobs in container {DEMO_CONTAINER!r}, {format_bytes(total_bytes)} total; "
        "no network, no account"
    )
    say(f"transport: {type(FakeTransport(service)).__name__} over {type(service).__name__}")

    clock = _Counter()
    with TemporaryDirectory(prefix="abw-demo-") as tmp:
        store = BlobStore(Path(tmp) / "cache", clock=clock)
        client = BlobClient(
            ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY),
            transport=FakeTransport(service),
        )
        options = WarmOptions(concurrency=1, verify_digest=True)
        # A frozen duration clock keeps the transcript byte-identical between runs.
        warmer = Warmer(client, store, options, clock=lambda: 0.0)

        section(1, "plan — what would be fetched, and why")
        plan = warmer.plan(DEMO_CONTAINER)
        say(
            f"   {len(plan.tasks)} to fetch, {len(plan.unchanged)} unchanged, "
            f"{format_bytes(plan.planned_bytes)} to transfer"
        )
        for task in plan.tasks:
            say(f"   {task.reason:<8} {task.ref.name} ({format_bytes(task.ref.size)})")
        check("plan marks all five blobs missing", len(plan.tasks) == 5 and not plan.unchanged)

        section(2, "warm — one request is throttled and retried")
        service.fault(503, code="ServerBusy", method="GET", **{"x-ms-retry-after-ms": "0"})
        report = warmer.warm(DEMO_CONTAINER)
        say(f"   {report.summary()}")
        check("five blobs fetched", report.fetched == 5)
        check("a 503 was retried, not surfaced", report.retries == 1 and report.failed == 0)
        check(
            f"{format_bytes(total_bytes)} landed in the cache", report.bytes_written == total_bytes
        )
        check("every payload digest matches", store.verify().problems == 0)

        section(3, "warm again — nothing to do")
        before = len(service.requests)
        report = warmer.warm(DEMO_CONTAINER)
        downloaded = [
            request
            for request in service.requests[before:]
            if request.method == "GET" and dict(request.query).get("comp") != "list"
        ]
        say(f"   {report.summary()}")
        check("second run fetched nothing", report.fetched == 0 and report.unchanged == 5)
        check("second run issued no blob GET", downloaded == [])

        section(4, "revalidate — four 304s, one changed blob")
        service.put_blob(DEMO_CONTAINER, "gamma.csv", b"id,name\n" + b"1,gamma\n" * 101)
        before = len(service.requests)
        revalidating = Warmer(
            client,
            store,
            WarmOptions(concurrency=1, revalidate=True),
            clock=lambda: 0.0,
        )
        report = revalidating.warm(DEMO_CONTAINER)
        say(f"   {report.summary()}")
        check("four entries revalidated with 304", report.revalidated == 4)
        check("only the changed blob was transferred", report.fetched == 1)
        check(
            "conditional GET used If-None-Match",
            any(request.header("if-none-match") for request in service.requests[before:]),
        )

        section(5, "verify — a truncated payload is caught and repaired")
        victim = store.entry(DEMO_CONTAINER, "beta.bin")
        assert victim is not None
        Path(victim.path).write_bytes(b"truncated")
        verify_report = store.verify()
        say(
            f"   checked {verify_report.checked} · problems {verify_report.problems} · "
            f"size mismatches {len(verify_report.size_mismatch)}"
        )
        check(
            "truncation detected as a size mismatch",
            verify_report.size_mismatch == ("media/beta.bin",),
        )
        repaired = store.verify(repair=True)
        check(
            "repair dropped the damaged entry",
            repaired.repaired == 1 and store.lookup(victim.key) is None,
        )

        section(6, "resume — an interrupted download continues from its last byte")
        head = client.head(DEMO_CONTAINER, "delta.json")
        store.remove(head.key)  # as if the entry was evicted mid-flight
        handle = store.open_part(head)
        handle.write(payloads["delta.json"][:12])
        store.suspend(handle)
        before = len(service.requests)
        report = warmer.warm(DEMO_CONTAINER)
        ranged = [
            request.header("x-ms-range")
            for request in service.requests[before:]
            if request.header("x-ms-range")
        ]
        say(f"   partial kept 12 bytes · {report.summary()}")
        check("resume sent a ranged GET", ranged == ["bytes=12-"])
        check("the two damaged blobs were re-fetched", report.fetched == 2)

        section(7, "evict — the budget is enforced least-recently-used first")
        result = store.evict(target_bytes=1024)
        say(
            f"   removed {result.count} entries, freed {format_bytes(result.bytes_freed)}, "
            f"{format_bytes(result.remaining_bytes)} remain (target 1.0 KiB)"
        )
        check("cache now fits the budget", result.remaining_bytes <= 1024)
        check("eviction removed entries rather than nothing", result.count > 0)
        report = warmer.warm(DEMO_CONTAINER)
        say(f"   {report.summary()}")
        check("the evicted blobs came back", report.fetched == result.count)

        say("")
        say(f"cache: {store.stats().entries} entries, {format_bytes(store.stats().total_bytes)}")
        say(
            f"requests issued: {len(service.requests)} · "
            f"signature failures: {service.signature_failures}"
        )
        check("every request was signed correctly", service.signature_failures == 0)
        store.close()

    passed = sum(1 for _, ok in checks if ok)
    total = len(checks)
    lines.append("")
    lines.append(f"RESULT: {'PASS' if passed == total else 'FAIL'} ({passed}/{total} checks)")
    return "\n".join(lines), passed == total
