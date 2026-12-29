# azure-blob-cache-warmer

Prefetch the blobs your service reads, prove them before you trust them, and stop paying
for the same bytes twice.

```console
$ abw warm --container weights --prefix v3/ --budget-mb 8192
weights: 37 planned · 37 fetched · 375 unchanged · 6.1 GiB written · 12.40s
```

A Python 3.11+ library and CLI that keeps a local cache of an Azure Blob Storage
container in sync: conditional revalidation, resumable ranged downloads, LRU byte budgets,
and SHA-256 verification before an entry is ever recorded as warm. **Zero runtime
dependencies** — the HTTP layer is `http.client`, the index is `sqlite3`, both from the
standard library.

---

## The problem

A worker fleet that loads model weights, an indexer that reads reference documents, an
edge box that pulls firmware — all of them read the same few thousand blobs over and over
from Blob Storage. Blob Storage is cheap and durable, but it is not local:

- every cold read pays egress and 20-200 ms of latency;
- a fleet of 40 workers starting at once pays for the same object 40 times;
- `azcopy sync` copies everything and verifies nothing, so a truncated download becomes a
  corrupt cache that only fails later, inside your model or your index;
- a naive retry loop re-downloads a 4 GB blob from byte zero because the connection died
  at 3.8 GB;
- nothing enforces a disk budget, so a cache grows until the volume fills and the node
  dies.

The Azure SDK can do the HTTP; what it does not give you is the cache discipline around
it. That is what this repository is.

## The solution

`azure-blob-cache-warmer` treats the local cache as the source of truth for "is this blob
warm", and it defends that claim at every step:

| Problem | What this does |
| --- | --- |
| Cold reads on every start | A warm run downloads only what is missing, then records it |
| Re-downloading unchanged objects | A listing supplies the ETag per blob, so an unchanged object is a comparison, not a GET |
| Not trusting an old index | `--revalidate` turns every cached entry into a conditional GET; unchanged ones answer `304` with no body |
| A transfer that dies at 98% | The partial file and its ETag sidecar survive; the next run asks for `bytes=N-` with `If-Range` |
| A writer changing a blob mid-download | `If-Range`/`If-Match` pin the version, so a changed blob restarts from zero instead of stitching two versions together |
| Two warmers on one cache | A per-blob advisory lock makes the second worker wait, then find the entry already fresh |
| A corrupt payload | Size and SHA-256 are checked before the row exists, and `abw verify` re-checks what is on disk |
| An unbounded cache | Capacity is reserved *before* the first byte by evicting LRU entries down to `budget - planned` |
| A single blob bigger than the budget | Skipped with a reason, instead of evicting the entire cache for one file |
| A failing blob stopping a 10k-blob run | `--max-failures` trips a circuit breaker that stops feeding the pool |

## How it works

```
    abw CLI ──► Warmer ──► BlobClient ──► Transport ──► Azure Blob REST
                 │            │              │
                 │            └── auth (SharedKey / SAS / anonymous)
                 │            └── retry (bounded backoff, Azure error codes)
                 ▼
              BlobStore ──► SQLite index  +  objects/<aa>/<key>.blob  +  partial/<key>.part
```

Layers, in dependency order — each one only knows about the one above it:

| Module | Responsibility |
| --- | --- |
| `errors.py` | One exception per failure an operator can act on, each with a `hint` |
| `models.py` | `BlobRef`, `Request`, blob-listing XML parsing, ETag and date handling |
| `auth.py` | Shared-key signing (`SharedKeyCredential`), `NoCredential`, SAS passthrough |
| `retry.py` | `RetryPolicy`, `is_retryable`, `retry_after_seconds`, `run_with_retries` |
| `transport.py` | The only module that touches a socket: per-thread keep-alive, streaming downloads |
| `client.py` | `ClientConfig` + `BlobClient`: URL construction, request signing, error mapping |
| `store.py` | `BlobStore`: SQLite index, atomic payload publish, LRU eviction, verification |
| `warmer.py` | `Warmer`: plan → reserve capacity → fetch with a bounded pool → account |
| `cli.py` | `abw`: one command per question an operator asks |
| `testing.py` | `FakeBlobService` / `FakeTransport`: an in-memory Azure, used by the tests and the demo |

Two design decisions carry most of the weight:

**The index is derived state, the bytes are not.** A payload appears at its final path only
by `os.replace` of a fully written file, and the row is inserted only after its size (and,
by default, its digest) matches the listing. Crash anywhere and the worst case is a stale
partial plus no row — which the next run resumes. Payload paths are content-addressed
(`objects/<sha256(container/name)[:2]>/<sha256>.blob`), so a container-wide rename cannot
collide two blobs onto one file.

**A revalidation is not an extra round trip.** `--revalidate` does not do HEAD → decide →
GET. It sends a conditional GET, and either the `304` confirms the cached bytes or the
`200` body is the new content, which is committed. One request, no race window.

## Install

```bash
git clone https://github.com/Retsumdk/azure-blob-cache-warmer.git
cd azure-blob-cache-warmer
python3 -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
abw demo          # 18 assertions, no Azure account, no network
```

Requires Python 3.11+. There is nothing else to install: the package has no runtime
dependencies.

## Getting started with a real account

Credentials come from flags or from the environment — flags win:

```bash
export ABW_ACCOUNT=mystorageaccount
export ABW_KEY=<base64 account key>       # or ABW_SAS='sv=...&sig=...'
```

```console
$ abw config
account      mystorageaccount
endpoint     https://mystorageaccount.blob.core.windows.net
api_version  2024-08-04
timeout      30.0
retries      5
auth         shared-key
cache_dir    /home/you/.cache/azure-blob-cache-warmer
```

Plan before you transfer anything:

```console
$ abw plan --container weights --prefix v3/
weights: 37 to fetch, 375 unchanged, 2 oversized (6.1 GiB to transfer)
  missing  v3/encoder.onnx (1.2 GiB)
  stale    v3/tokenizer.json (2.1 MiB)
```

`plan` is `list` plus the cache's opinion, and it never downloads. `warm` is `plan` plus
the work:

```console
$ abw warm --container weights --prefix v3/ --concurrency 16 --budget-mb 8192
weights: 37 planned · 37 fetched · 375 unchanged · 6.1 GiB written · 12.40s
```

Run it again and it is a listing and nothing else:

```console
$ abw warm --container weights --prefix v3/
weights: 0 planned · 0 fetched · 412 unchanged · 0 B written · 0.34s
```

Inspect, verify, and reclaim:

```console
$ abw status --limit 2
cache      /home/you/.cache/azure-blob-cache-warmer
entries    412
size       6.1 GiB of 8.0 GiB
partials   0
  weights/v3/encoder.onnx  1.2 GiB
  weights/v3/decoder.onnx  1.1 GiB

$ abw verify --repair
checked 412 · ok 411 · problems 1 · repaired 1
  size     weights/v3/tokenizer.json

$ abw evict --target-mb 4096
removed 240 entries, 2.1 GiB freed, 3.9 GiB remaining
```

Every command accepts `--json`. Exit codes are stable and safe to branch on: `0` success,
`1` the run happened but something failed, `2` the run could not be attempted (bad flag,
missing credential, unreadable cache), `130` interrupted.

## Use it as a library

```python
from azure_blob_cache_warmer import BlobClient, BlobStore, ClientConfig, Warmer, WarmOptions

client = BlobClient(ClientConfig(account="mystorageaccount", sas="sv=...&sig=..."))
store = BlobStore("~/.cache/weights", budget_bytes=8 * 1024**3)

warmer = Warmer(client, store, WarmOptions(concurrency=16, max_failures=5))
report = warmer.warm("weights", prefix="v3/")
print(report.summary())  # weights: 37 planned · 37 fetched · ...
if not report.ok:
    for failure in report.failures:
        print(failure.name, failure.reason, failure.hint)
```

Warm an explicit list instead of a prefix — for the case where the indexer knows exactly
which documents it needs:

```python
from azure_blob_cache_warmer import load_manifest

manifest = load_manifest("needed.txt")  # one blob name per line, # comments allowed
report = warmer.warm("documents", manifest=manifest)
```

A missing name in the manifest raises `NotFoundError` naming the blob, rather than silently
warming fewer objects than you asked for.

### Expected output

The offline demo is the executable specification. It runs the whole feature set against an
in-memory Azure and asserts every number it prints, so the transcript below cannot drift
from the behaviour:

```console
$ abw demo
azure-blob-cache-warmer — offline demo
5 blobs in container 'media', 1.5 KiB total; no network, no account
transport: FakeTransport over FakeBlobService

1. plan — what would be fetched, and why
   5 to fetch, 0 unchanged, 1.5 KiB to transfer
   missing  alpha.txt (24 B)
   ok   plan marks all five blobs missing

2. warm — one request is throttled and retried
   5 planned · 5 fetched · 0 unchanged · 1.5 KiB written · 0.00s
   ok   a 503 was retried, not surfaced
...
RESULT: PASS (18/18 checks)
```

Full transcript: [`bin/demo-output.txt`](bin/demo-output.txt). CI diffs it byte for byte,
so a behaviour change has to be an intentional commit.

Runnable examples live in [`examples/`](examples/):

```bash
python examples/warm_manifest.py     # manifest-driven warm, offline
python examples/budgeted_mirror.py   # mirror a prefix under a fixed budget, then verify
```

## Operations notes

- **Where state lives.** Everything is under one directory (`--cache-dir`, default
  `~/.cache/azure-blob-cache-warmer`): `index.sqlite3`, `objects/`, `partial/`, `locks/`.
  Copy the directory and you have moved the cache.
- **Concurrency.** Default 8 in-flight downloads; use `--concurrency 16` on a fast link,
  lower it if Blob Storage throttles you (`503`/`429` are retried with `Retry-After`
  honoured).
- **Budget.** `--budget-mb` is enforced, not advisory: capacity is reserved before the run
  and trimmed after it, so the cache never rests above the budget.
- **Partial hygiene.** `abw prune --older-than-hours 24` removes abandoned partials.
- **Azurite and private endpoints.** `--endpoint http://127.0.0.1:10000/devstoreaccount1`
  works; the endpoint's path prefix is preserved on every request.
- **Public containers.** `--anonymous` with no key or SAS.

## Development

```bash
bash bin/verify.sh      # lint, format, types, coverage, demo diff, examples, wheel build
```

That script is the same one CI runs on Python 3.11, 3.12 and 3.13. Individually:

```bash
ruff check . && ruff format --check .
mypy --strict src tests
pytest --cov=azure_blob_cache_warmer --cov-report=term-missing   # floor 88%
```

Current state: **202 tests, 93% branch coverage**, `mypy --strict` clean, no runtime
dependencies. The suite covers the fake-service unit level, a real threaded HTTP server
over real sockets (`tests/test_live.py`), and the transport's own failure modes —
short bodies, oversized metadata, stale keep-alive sockets (`tests/test_transport.py`).

## License

MIT — see [LICENSE](LICENSE).

Built by [Retsumdk](https://github.com/Retsumdk).
