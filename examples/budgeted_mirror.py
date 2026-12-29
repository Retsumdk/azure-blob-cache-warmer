"""Mirror a prefix into a cache that must not grow past a fixed byte budget.

Run it with no Azure account:

    python examples/budgeted_mirror.py

Three runs, three lessons: a warm cache transfers nothing twice; a budget smaller than the
working set is still enforced; and a budget smaller than the working set thrashes, which
is the number you actually want to measure before you pick one.
"""

from __future__ import annotations

import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from azure_blob_cache_warmer import (
    BlobClient,
    BlobStore,
    ClientConfig,
    Warmer,
    WarmOptions,
    format_bytes,
)
from azure_blob_cache_warmer.testing import (
    DEFAULT_ACCOUNT,
    DEFAULT_KEY,
    FakeBlobService,
    FakeTransport,
)

GENEROUS = 8 * 1024  # fits the whole prefix
TIGHT = 2 * 1024  # smaller than the working set on purpose


def main() -> int:
    with TemporaryDirectory() as workdir:
        work = Path(workdir)
        service = FakeBlobService()
        service.create_container("firmware")
        for index in range(1, 6):
            service.put_blob("firmware", f"v{index}/image.bin", bytes([index]) * 700)
        service.put_blob("firmware", "notes.txt", b"not part of the mirror\n")

        client = BlobClient(
            ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY),
            transport=FakeTransport(service),
            sleep=lambda _seconds: None,
        )

        store = BlobStore(work / "cache", budget_bytes=GENEROUS)
        try:
            warmer = Warmer(client, store, WarmOptions(budget_bytes=GENEROUS, concurrency=2))
            first = warmer.warm("firmware", prefix="v")
            print(f"run 1: {first.summary()}")
            print(
                f"       {store.stats().entries} entries, {format_bytes(store.stats().total_bytes)}"
            )

            second = warmer.warm("firmware", prefix="v")
            print(f"run 2: {second.summary()}")
            if second.fetched != 0:
                print("ERROR: an unchanged prefix was re-downloaded")
                return 1
        finally:
            store.close()

        # A budget smaller than the prefix cannot hold everything. The warmer trims to
        # the budget instead of failing, and says so.
        tight = BlobStore(work / "tight", budget_bytes=TIGHT)
        try:
            warmer = Warmer(client, tight, WarmOptions(budget_bytes=TIGHT, concurrency=1))
            report = warmer.warm("firmware", prefix="v")
            stats = tight.stats()
            print(f"run 3: {report.summary()}")
            print(
                f"       {stats.entries} entries, "
                f"{format_bytes(stats.total_bytes)} of {format_bytes(TIGHT)}"
            )
            if stats.total_bytes > TIGHT:
                print("ERROR: the cache exceeded its budget")
                return 1
            if report.evicted == 0:
                print("ERROR: nothing was evicted, so the budget was never enforced")
                return 1

            verify = tight.verify()
            print(f"verify: checked {verify.checked} · ok {verify.ok} · problems {verify.problems}")
            if verify.problems:
                print("ERROR: the surviving payloads are damaged")
                return 1

            # Same budget, no changes upstream: whatever the trim dropped comes back.
            again = warmer.warm("firmware", prefix="v")
            print(f"run 4: {again.summary()}")
            print(
                f"       thrash: {again.fetched} blob(s) re-fetched because the budget "
                f"({format_bytes(TIGHT)}) is smaller than the working set"
            )
            if again.fetched != report.evicted:
                print("ERROR: the evicted set and the re-fetched set disagree")
                return 1
        finally:
            tight.close()

        print("RESULT: PASS")
        return 0


if __name__ == "__main__":
    sys.exit(main())
