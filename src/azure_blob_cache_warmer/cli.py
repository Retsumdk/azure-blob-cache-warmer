"""Command line interface.

One command per question an operator actually asks: what would you fetch (``plan``),
fetch it (``warm``), what is in the cache (``status``), is it intact (``verify``), make
room (``evict``), what credentials did you resolve (``config``), and show me it works
without an Azure account (``demo``).

``--json`` is honoured by every command, including failures, so the tool composes in a
cron job or a pipeline without scraping text. Exit codes are stable: 0 success, 1 the
operation ran but found failures (a blob that would not download, a corrupt payload),
2 the request could not be attempted (bad flags, missing credential, unreadable cache),
130 interrupted.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any, NoReturn

from . import demo as demo_module
from .client import BlobClient, ClientConfig
from .errors import ConfigError, WarmerError
from .retry import RetryPolicy
from .store import BlobStore
from .warmer import Warmer, WarmOptions, format_bytes, load_manifest

__all__ = ["build_parser", "main", "run"]

DEFAULT_CACHE = Path("~/.cache/azure-blob-cache-warmer")
EXIT_OK = 0
EXIT_FAILURES = 1
EXIT_USAGE = 2
EXIT_INTERRUPTED = 130

_GLOBAL_DEFAULTS: dict[str, Any] = {
    "verbose": False,
    "json": False,
    "cache_dir": None,
    "account": None,
    "key": None,
    "sas": None,
    "endpoint": None,
    "timeout": None,
    "retries": None,
    "anonymous": False,
}


def _add_globals(parser: argparse.ArgumentParser, *, suppress: bool) -> None:
    """Add the flags every command accepts.

    On subparsers the defaults are suppressed so that a flag given *before* the command
    is not overwritten by the subparser's default.
    """
    off: Any = argparse.SUPPRESS if suppress else False
    blank: Any = argparse.SUPPRESS if suppress else None
    parser.add_argument(
        "-v", "--verbose", action="store_true", default=off, help="log each blob to stderr"
    )
    parser.add_argument("--json", action="store_true", default=off, help="machine-readable output")
    parser.add_argument(
        "--cache-dir", default=blank, help="cache root (default: ~/.cache/azure-blob-cache-warmer)"
    )
    parser.add_argument("--account", default=blank, help="storage account name (ABW_ACCOUNT)")
    parser.add_argument("--key", default=blank, help="account key, base64 (ABW_KEY)")
    parser.add_argument("--sas", default=blank, help="SAS query string (ABW_SAS)")
    parser.add_argument(
        "--endpoint", default=blank, help="service endpoint, for Azurite or a private link"
    )
    parser.add_argument(
        "--anonymous", action="store_true", default=off, help="no credential (public container)"
    )
    parser.add_argument(
        "--timeout", type=float, default=blank, help="per-request timeout in seconds"
    )
    parser.add_argument(
        "--retries", type=int, default=blank, help="attempts per request (default 5)"
    )


def _add_selection(parser: argparse.ArgumentParser, *, required: bool) -> None:
    parser.add_argument("--container", required=required, help="container to warm")
    parser.add_argument("--prefix", default=None, help="only blobs under this prefix")
    parser.add_argument("--manifest", default=None, help="file of blob names, one per line")
    parser.add_argument("--page-size", type=int, default=500, help="listing page size (1-5000)")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="abw",
        description=(
            "Warm a local cache from Azure Blob Storage without re-downloading what it already has."
        ),
    )
    parser.add_argument("--version", action="version", version="azure-blob-cache-warmer 1.0.0")
    _add_globals(parser, suppress=False)
    commands = parser.add_subparsers(dest="command", metavar="command")

    def sub(name: str, help_text: str) -> argparse.ArgumentParser:
        child = commands.add_parser(name, help=help_text, description=help_text)
        _add_globals(child, suppress=True)
        return child

    warm = sub("warm", "fetch every blob that is missing or stale, then report")
    _add_selection(warm, required=True)
    warm.add_argument("--concurrency", type=int, default=8, help="parallel downloads (default 8)")
    warm.add_argument(
        "--budget-mb",
        type=float,
        default=None,
        help="cache budget in MiB; LRU eviction keeps under it",
    )
    warm.add_argument("--max-blob-mb", type=float, default=None, help="skip blobs larger than this")
    warm.add_argument("--max-failures", type=int, default=None, help="stop after N failed blobs")
    warm.add_argument(
        "--revalidate", action="store_true", help="re-check cached entries with If-None-Match"
    )
    warm.add_argument(
        "--no-resume", action="store_true", help="discard partial downloads instead of resuming"
    )
    warm.add_argument(
        "--no-verify-digest", action="store_true", help="skip the post-download SHA-256 pass"
    )
    warm.add_argument("--dry-run", action="store_true", help="plan only, download nothing")
    warm.add_argument(
        "--lock-timeout", type=float, default=120.0, help="seconds to wait for a blob lock"
    )

    plan = sub("plan", "show what warm would fetch, and why")
    _add_selection(plan, required=True)
    plan.add_argument(
        "--budget-mb", type=float, default=None, help="budget used to mark entries for eviction"
    )
    plan.add_argument(
        "--max-blob-mb", type=float, default=None, help="treat blobs larger than this as skipped"
    )

    listing = sub("list", "list blobs in a container")
    listing.add_argument("--container", required=True, help="container to list")
    listing.add_argument("--prefix", default=None, help="only blobs under this prefix")
    listing.add_argument("--limit", type=int, default=50, help="maximum rows to print (0 = all)")
    listing.add_argument("--page-size", type=int, default=500, help="listing page size (1-5000)")

    status = sub("status", "show cache size, entry count and budget use")
    status.add_argument(
        "--limit", type=int, default=0, help="also list the N least-recently-used entries"
    )
    status.add_argument("--budget-mb", type=float, default=None, help="budget to measure against")

    verify = sub("verify", "check every cached payload against its recorded size and digest")
    verify.add_argument(
        "--repair", action="store_true", help="drop entries whose payload is missing or corrupt"
    )
    verify.add_argument("--no-digest", action="store_true", help="compare sizes only")
    verify.add_argument("--limit", type=int, default=None, help="check at most N entries")

    evict = sub("evict", "remove least-recently-used entries")
    evict.add_argument(
        "--target-mb", type=float, default=None, help="shrink the cache to this many MiB"
    )
    evict.add_argument("--all", action="store_true", help="empty the cache")
    evict.add_argument("--dry-run", action="store_true", help="report what would be removed")

    prune = sub("prune", "delete stale partial downloads")
    prune.add_argument(
        "--older-than-hours", type=float, default=24.0, help="age threshold (default 24)"
    )

    sub("config", "print the resolved configuration with secrets redacted")
    sub("demo", "run the offline walkthrough (no Azure account needed)")
    return parser


# -- helpers -----------------------------------------------------------------


def _normalise(args: argparse.Namespace) -> argparse.Namespace:
    for name, value in _GLOBAL_DEFAULTS.items():
        if not hasattr(args, name):
            setattr(args, name, value)
    return args


def _mb(value: float | None) -> int | None:
    return None if value is None else int(value * 1024 * 1024)


def _cache_dir(args: argparse.Namespace) -> Path:
    chosen = args.cache_dir or os.environ.get("ABW_CACHE_DIR") or str(DEFAULT_CACHE)
    return Path(chosen).expanduser()


def _store(args: argparse.Namespace, *, budget_bytes: int | None = None) -> BlobStore:
    return BlobStore(_cache_dir(args), budget_bytes=budget_bytes)


def _client_config(args: argparse.Namespace) -> ClientConfig:
    env = os.environ
    account = args.account or env.get("ABW_ACCOUNT", "")
    retries = args.retries
    retry = RetryPolicy(attempts=max(1, retries)) if retries is not None else RetryPolicy()
    timeout = args.timeout if args.timeout is not None else 30.0
    if args.anonymous:
        return ClientConfig(account=account, timeout=timeout, retry=retry, anonymous=True)
    return ClientConfig(
        account=account,
        endpoint=args.endpoint or env.get("ABW_ENDPOINT") or None,
        key=args.key or env.get("ABW_KEY") or None,
        sas=args.sas or env.get("ABW_SAS") or None,
        api_version=env.get("ABW_API_VERSION") or "2024-08-04",
        timeout=timeout,
        retry=retry,
    )


def _emit(args: argparse.Namespace, payload: dict[str, Any], human: list[str]) -> None:
    if args.json:
        print(json.dumps(payload, indent=2, default=str))
    else:
        for line in human:
            print(line)


def _fail(
    args: argparse.Namespace, message: str, hint: str = "", *, code: int = EXIT_FAILURES
) -> int:
    if args.json:
        print(json.dumps({"error": message, "hint": hint}, indent=2))
    else:
        print(f"error: {message}", file=sys.stderr)
        if hint:
            print(f"hint:  {hint}", file=sys.stderr)
    return code


# -- commands ----------------------------------------------------------------


def _cmd_warm(args: argparse.Namespace) -> int:
    options = WarmOptions(
        concurrency=args.concurrency,
        budget_bytes=_mb(args.budget_mb),
        max_blob_bytes=_mb(args.max_blob_mb),
        revalidate=args.revalidate,
        resume=not args.no_resume,
        dry_run=args.dry_run,
        max_failures=args.max_failures,
        verify_digest=not args.no_verify_digest,
        page_size=args.page_size,
    )
    client = BlobClient(_client_config(args))
    store = _store(args, budget_bytes=options.budget_bytes)
    store.lock_timeout = args.lock_timeout
    progress: Callable[[str, int, int], None] | None = None
    if args.verbose and not args.json:

        def progress(name: str, done: int, total: int) -> None:
            print(f"[{done}/{total}] {name}", file=sys.stderr)

    warmer = Warmer(client, store, options, progress=progress)
    manifest = load_manifest(args.manifest) if args.manifest else None
    report = warmer.warm(args.container, prefix=args.prefix, manifest=manifest)
    human = [f"{args.container}: {report.summary()}"]
    human.extend(f"  failed {failure.name}: {failure.reason}" for failure in report.failures)
    _emit(args, report.to_dict(), human)
    return EXIT_OK if report.ok else EXIT_FAILURES


def _cmd_plan(args: argparse.Namespace) -> int:
    client = BlobClient(_client_config(args))
    store = _store(args, budget_bytes=_mb(args.budget_mb))
    options = WarmOptions(
        budget_bytes=_mb(args.budget_mb),
        max_blob_bytes=_mb(args.max_blob_mb),
        page_size=args.page_size,
    )
    warmer = Warmer(client, store, options)
    manifest = load_manifest(args.manifest) if args.manifest else None
    plan = warmer.plan(args.container, prefix=args.prefix, manifest=manifest)
    human = [
        f"{args.container}: {len(plan.tasks)} to fetch, {len(plan.unchanged)} unchanged, "
        f"{len(plan.oversized)} oversized ({format_bytes(plan.planned_bytes)} to transfer)"
    ]
    human.extend(
        f"  {task.reason:<8} {task.ref.name} ({format_bytes(task.ref.size)})" for task in plan.tasks
    )
    _emit(args, plan.to_dict(), human)
    return EXIT_OK


def _cmd_list(args: argparse.Namespace) -> int:
    client = BlobClient(_client_config(args))
    rows: list[dict[str, Any]] = []
    for index, ref in enumerate(
        client.list_blobs(args.container, prefix=args.prefix, page_size=args.page_size)
    ):
        if args.limit and index >= args.limit:
            break
        rows.append(
            {
                "name": ref.name,
                "size": ref.size,
                "etag": ref.etag,
                "last_modified": ref.last_modified.isoformat() if ref.last_modified else None,
            }
        )
    human = [f"{row['name']}  {format_bytes(int(row['size']))}" for row in rows]
    _emit(args, {"container": args.container, "count": len(rows), "blobs": rows}, human)
    return EXIT_OK


def _cmd_status(args: argparse.Namespace) -> int:
    store = _store(args, budget_bytes=_mb(args.budget_mb))
    stats = store.stats()
    payload: dict[str, Any] = {"cache_dir": str(store.root), **stats.to_dict()}
    human = [
        f"cache      {store.root}",
        f"entries    {stats.entries}",
        f"size       {format_bytes(stats.total_bytes)}"
        + (f" of {format_bytes(stats.budget_bytes)}" if stats.budget_bytes else ""),
        f"partials   {stats.partials}",
    ]
    if args.limit:
        entries = list(store.iter_entries())[-args.limit :]
        payload["entries"] = [entry.to_dict() for entry in entries]
        human.extend(f"  {entry.display}  {format_bytes(entry.size)}" for entry in entries)
    _emit(args, payload, human)
    return EXIT_OK


def _cmd_verify(args: argparse.Namespace) -> int:
    store = _store(args)
    report = store.verify(repair=args.repair, digests=not args.no_digest, limit=args.limit)
    human = [
        f"checked {report.checked} · ok {report.ok} · problems {report.problems}"
        + (f" · repaired {report.repaired}" if args.repair else "")
    ]
    human.extend(f"  missing  {name}" for name in report.missing)
    human.extend(f"  size     {name}" for name in report.size_mismatch)
    human.extend(f"  digest   {name}" for name in report.digest_mismatch)
    _emit(args, report.to_dict(), human)
    return EXIT_OK if report.problems == 0 or args.repair else EXIT_FAILURES


def _cmd_evict(args: argparse.Namespace) -> int:
    if args.target_mb is None and not args.all:
        raise ConfigError("evict needs --target-mb or --all", hint="use --target-mb 512, or --all")
    store = _store(args)
    target = 0 if args.all else _mb(args.target_mb)
    result = store.evict(target_bytes=target, dry_run=args.dry_run)
    human = [
        f"{'would remove' if args.dry_run else 'removed'} {result.count} entries, "
        f"{format_bytes(result.bytes_freed)} freed, "
        f"{format_bytes(result.remaining_bytes)} remaining"
    ]
    human.extend(f"  {entry.display}  {format_bytes(entry.size)}" for entry in result.removed)
    _emit(args, result.to_dict(), human)
    return EXIT_OK


def _cmd_prune(args: argparse.Namespace) -> int:
    store = _store(args)
    removed = store.prune_partials(max_age=args.older_than_hours * 3600.0)
    _emit(args, {"removed": removed}, [f"removed {removed} stale partial(s)"])
    return EXIT_OK


def _cmd_config(args: argparse.Namespace) -> int:
    config = _client_config(args)
    store = _store(args)
    described = config.describe()
    payload: dict[str, Any] = {"client": described, "cache_dir": str(store.root)}
    human = [f"{key:<12} {value}" for key, value in described.items()]
    human.append(f"{'cache_dir':<12} {store.root}")
    _emit(args, payload, human)
    return EXIT_OK


def _cmd_demo(args: argparse.Namespace) -> int:
    transcript, ok = demo_module.run_demo()
    if args.json:
        print(json.dumps({"ok": ok, "transcript": transcript}, indent=2))
    else:
        print(transcript)
    return EXIT_OK if ok else EXIT_FAILURES


HANDLERS: dict[str, Callable[[argparse.Namespace], int]] = {
    "warm": _cmd_warm,
    "plan": _cmd_plan,
    "list": _cmd_list,
    "status": _cmd_status,
    "verify": _cmd_verify,
    "evict": _cmd_evict,
    "prune": _cmd_prune,
    "config": _cmd_config,
    "demo": _cmd_demo,
}


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = _normalise(parser.parse_args(argv))
    if not args.command:
        parser.print_help()
        return EXIT_USAGE
    try:
        return HANDLERS[args.command](args)
    except KeyboardInterrupt:  # pragma: no cover - signal timing
        print("\ninterrupted", file=sys.stderr)
        return EXIT_INTERRUPTED
    except ConfigError as exc:
        return _fail(args, str(exc), exc.hint, code=EXIT_USAGE)
    except WarmerError as exc:
        return _fail(args, str(exc), exc.hint)
    except ValueError as exc:
        return _fail(args, str(exc), "check the command's --help", code=EXIT_USAGE)


def run() -> NoReturn:  # pragma: no cover - console entry point
    sys.exit(main())
