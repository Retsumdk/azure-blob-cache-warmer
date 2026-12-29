"""Warm exactly the blobs a manifest lists — the indexer case.

Run it with no Azure account:

    python examples/warm_manifest.py

Every byte here comes from :class:`~azure_blob_cache_warmer.testing.FakeBlobService`, an
in-memory Azure. To point the same code at a real account, drop the ``transport=``
argument and build the client from ``ClientConfig.from_env()`` instead.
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
    load_manifest,
)
from azure_blob_cache_warmer.errors import NotFoundError
from azure_blob_cache_warmer.testing import (
    DEFAULT_ACCOUNT,
    DEFAULT_KEY,
    FakeBlobService,
    FakeTransport,
)

DOCUMENTS = {
    "2026/q4/handbook.md": b"# Handbook\n" + b"policy line\n" * 40,
    "2026/q4/pricing.csv": b"sku,price\nbasic,9\npro,29\n",
    "2026/q4/onboarding.md": b"# Onboarding\n" + b"step\n" * 120,
}


def main() -> int:
    with TemporaryDirectory() as workdir:
        work = Path(workdir)
        service = FakeBlobService()
        service.create_container("documents")
        for name, payload in DOCUMENTS.items():
            service.put_blob("documents", name, payload)

        client = BlobClient(
            ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY),
            transport=FakeTransport(service),
            sleep=lambda _seconds: None,
        )

        # A manifest is just a text file, one blob name per line; # starts a comment.
        manifest_path = work / "needed.txt"
        manifest_path.write_text(
            "# only what this indexer actually reads\n2026/q4/handbook.md\n2026/q4/pricing.csv\n",
            encoding="utf-8",
        )
        manifest = load_manifest(manifest_path)
        print(f"manifest lists {len(manifest)} blob(s)")

        store = BlobStore(work / "cache")
        try:
            warmer = Warmer(client, store, WarmOptions(concurrency=2))
            report = warmer.warm("documents", manifest=manifest)
            print(f"warm: {report.summary()}")

            # The blob nobody asked for was not fetched.
            fetched = {entry.name for entry in store.iter_entries()}
            print(f"cached: {sorted(fetched)}")
            if "2026/q4/onboarding.md" in fetched:
                print("ERROR: a blob outside the manifest was fetched")
                return 1

            # A name in the manifest that does not exist is an error, not a silent skip.
            manifest_path.write_text("2026/q4/handbook.md\n2026/q4/missing.md\n", encoding="utf-8")
            try:
                warmer.warm("documents", manifest=load_manifest(manifest_path))
            except NotFoundError as exc:
                print(f"missing blob reported: {exc}")
            else:
                print("ERROR: a missing manifest entry was not reported")
                return 1
        finally:
            store.close()

        print("RESULT: PASS")
        return 0


if __name__ == "__main__":
    sys.exit(main())
