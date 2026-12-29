# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] — 2026-12-29

First release. The package, the CLI and the offline demo are complete and tested; the
progression below is the order the pieces were built and hardened in.

### Added

- **`BlobClient`** — request construction, SharedKey signing, SAS and anonymous access,
  Azure error-code mapping, paginated listing, blob properties, streaming download with
  `Range` / `If-Range` / `If-Match` / `If-None-Match`.
- **`BlobStore`** — SQLite-backed index (WAL, thread-local connections), content-addressed
  payloads, atomic publish by `os.replace`, per-blob advisory locks, LRU eviction with a
  byte budget, and `verify(repair=True)`.
- **`Warmer`** — `plan()` and `warm()`, with capacity reserved before the first byte and
  trimmed after the run; `--revalidate` as a single conditional GET per entry; resume from
  a partial; a bounded pool that keeps feeding itself instead of submitting everything up
  front; and a `--max-failures` circuit breaker that reports what it never attempted.
- **`abw` CLI** — `warm`, `plan`, `list`, `status`, `verify`, `evict`, `prune`, `config`,
  `demo`; `--json` on every command including failures; stable exit codes (0 / 1 / 2 /
  130); flags accepted before or after the subcommand.
- **`azure_blob_cache_warmer.testing`** — `FakeBlobService` / `FakeTransport`, an in-memory
  Azure with scripted faults, so the tests and the demo need no account and no network.
- **Offline demo** — 18 asserted checks, transcript committed at `bin/demo-output.txt` and
  diffed by CI.
- **`bin/verify.sh`** — 10 steps: version, install, lint, format, types, coverage, demo
  diff, examples, wheel build + install, metadata.
- **CI** — Python 3.11 / 3.12 / 3.13 matrix running the same gates.

### Fixed during development

- `normalize_etag` did not strip a weak validator (`W/"0x1"`), so a revalidation always
  looked stale.
- `parse_error_body` returned an empty message for valid non-Azure XML error bodies; it now
  falls back to the raw text instead of swallowing the server's words.
- A run whose plan was larger than the cache budget returned early on the "nothing to do"
  path and skipped the post-run trim, leaving the cache above budget.
- `WarmReport.bytes_evicted` reported 0 for a post-run trim that did free bytes.
- The `--max-failures` breaker stopped *waiting* but not *submitting*, so the report could
  claim a full run after a stop; the pool now stops being fed and the report says how many
  blobs were never attempted.
- `_map_error` was annotated as returning an `HttpError` while it could return a
  `RangeError` for HTTP 416.

### Notes

- No runtime dependencies: `http.client`, `sqlite3`, `hashlib`, `xml.etree`, `argparse`.
- Python 3.11+ because the code uses `datetime.UTC`, `StrEnum`-adjacent typing idioms and
  PEP 604 unions throughout.

[1.0.0]: https://github.com/Retsumdk/azure-blob-cache-warmer/releases/tag/v1.0.0
