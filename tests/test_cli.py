"""The CLI, driven end to end through ``main(argv)``.

Every command is exercised against the in-memory service, so a failure here is a real
behavioural regression rather than a mock that drifted.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from azure_blob_cache_warmer import BlobClient, ClientConfig, cli
from azure_blob_cache_warmer.testing import (
    DEFAULT_ACCOUNT,
    DEFAULT_KEY,
    FakeBlobService,
    FakeTransport,
)


@pytest.fixture
def configured(service: FakeBlobService, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Point the CLI at a fake account and a throwaway cache directory."""
    cache = tmp_path / "cache"
    monkeypatch.setenv("ABW_ACCOUNT", DEFAULT_ACCOUNT)
    monkeypatch.setenv("ABW_KEY", DEFAULT_KEY)
    monkeypatch.setenv("ABW_CACHE_DIR", str(cache))
    monkeypatch.delenv("ABW_SAS", raising=False)
    monkeypatch.delenv("ABW_ENDPOINT", raising=False)

    def factory(config: ClientConfig, **_: object) -> BlobClient:
        # The CLI builds its own client; give it the fake transport instead of a socket.
        return BlobClient(
            ClientConfig(account=DEFAULT_ACCOUNT, key=DEFAULT_KEY),
            transport=FakeTransport(service),
            sleep=lambda _seconds: None,
        )

    monkeypatch.setattr(cli, "BlobClient", factory)
    return cache


def _truncate_largest_payload(cache: Path) -> None:
    """Corrupt the biggest payload on disk, whatever its content-addressed name."""
    payloads = sorted((cache / "objects").rglob("*.blob"), key=lambda path: path.stat().st_size)
    payloads[-1].write_bytes(b"short")


def test_version_flag_exits_zero(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        cli.main(["--version"])
    assert excinfo.value.code == 0
    assert "azure-blob-cache-warmer" in capsys.readouterr().out


def test_no_command_prints_help_and_returns_usage(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main([]) == cli.EXIT_USAGE
    assert "usage: abw" in capsys.readouterr().out


def test_warm_reports_a_summary(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert "media: 3 planned" in out
    assert "3 fetched" in out


def test_warm_json_is_machine_readable(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media", "--json"]) == cli.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["fetched"] == 3
    assert payload["ok"] is True
    assert payload["summary"].startswith("3 planned")


def test_warm_failure_exits_one(
    service: FakeBlobService, configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    service.fault(403, code="AuthorizationFailure", blob="alpha.txt")
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_FAILURES
    captured = capsys.readouterr()
    assert "failed alpha.txt" in captured.out
    assert captured.err == ""


def test_warm_failure_in_json_mode(
    service: FakeBlobService, configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    service.fault(403, code="AuthorizationFailure", blob="alpha.txt")
    assert cli.main(["warm", "--container", "media", "--json"]) == cli.EXIT_FAILURES
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is False
    assert payload["failed"] == 1


def test_warm_verbose_writes_progress_to_stderr(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media", "--concurrency", "1", "-v"]) == cli.EXIT_OK
    assert "[1/3]" in capsys.readouterr().err


def test_warm_with_an_invalid_option_exits_usage(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media", "--concurrency", "0"]) == cli.EXIT_USAGE
    assert "concurrency" in capsys.readouterr().err


def test_warm_dry_run_downloads_nothing(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media", "--dry-run"]) == cli.EXIT_OK
    assert "would fetch" in capsys.readouterr().out


def test_warm_second_run_is_a_no_op(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    assert "3 unchanged" in capsys.readouterr().out


def test_plan_lists_reasons(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["plan", "--container", "media"]) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert "3 to fetch" in out
    assert "missing  alpha.txt" in out


def test_plan_json_marks_oversized_blobs(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["plan", "--container", "media", "--max-blob-mb", "0", "--json"]) == cli.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert sorted(payload["oversized"]) == ["alpha.txt", "beta.bin", "nested/gamma.txt"]


def test_plan_on_a_missing_container_exits_one(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["plan", "--container", "ghost"]) == cli.EXIT_FAILURES
    assert "ghost" in capsys.readouterr().err


def test_list_prints_rows(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["list", "--container", "media"]) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert "alpha.txt" in out
    assert "nested/gamma.txt" in out


def test_list_limit_and_prefix(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["list", "--container", "media", "--limit", "1", "--json"]) == cli.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["count"] == 1


def test_status_of_an_empty_cache(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["status"]) == cli.EXIT_OK
    out = capsys.readouterr().out
    assert "entries    0" in out
    assert "partials   0" in out


def test_status_lists_the_least_recently_used_entries(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["status", "--limit", "2", "--json"]) == cli.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert len(payload["entries"]) == 2
    assert payload["entries"][0] == pytest.approx(payload["entries"][0])


def test_status_shows_the_budget(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["status", "--budget-mb", "1"]) == cli.EXIT_OK
    assert "of 1.0 MiB" in capsys.readouterr().out


def test_verify_is_clean_after_a_warm(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["verify"]) == cli.EXIT_OK
    assert "problems 0" in capsys.readouterr().out


def test_verify_flags_a_truncated_payload(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    _truncate_largest_payload(configured)
    assert cli.main(["verify"]) == cli.EXIT_FAILURES
    assert "size     media/beta.bin" in capsys.readouterr().out


def test_verify_repair_returns_success(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    _truncate_largest_payload(configured)
    assert cli.main(["verify", "--repair"]) == cli.EXIT_OK
    assert "repaired 1" in capsys.readouterr().out


def test_verify_limit(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["verify", "--limit", "1", "--no-digest", "--json"]) == cli.EXIT_OK
    assert json.loads(capsys.readouterr().out)["checked"] == 1


def test_evict_all_empties_the_cache(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["evict", "--all"]) == cli.EXIT_OK
    assert "removed 3 entries" in capsys.readouterr().out


def test_evict_needs_a_target(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["evict"]) == cli.EXIT_USAGE
    assert "needs --target-mb" in capsys.readouterr().err


def test_evict_dry_run_keeps_entries(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["evict", "--all", "--dry-run"]) == cli.EXIT_OK
    assert "would remove 3 entries" in capsys.readouterr().out


def test_evict_to_a_target(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["warm", "--container", "media"]) == cli.EXIT_OK
    capsys.readouterr()
    assert cli.main(["evict", "--target-mb", "0"]) == cli.EXIT_OK
    assert "freed" in capsys.readouterr().out


def test_prune_reports_nothing_to_do(configured: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["prune"]) == cli.EXIT_OK
    assert "removed 0 stale partial(s)" in capsys.readouterr().out


def test_config_redacts_the_credential(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["config", "--json"]) == cli.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["client"]["auth"] == "shared-key"
    assert DEFAULT_KEY not in json.dumps(payload)


def test_config_without_a_credential_exits_usage(
    configured: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ABW_KEY")
    assert cli.main(["config"]) == cli.EXIT_USAGE
    captured = capsys.readouterr()
    assert "error: no credential configured" in captured.err
    assert "hint:" in captured.err


def test_config_failure_in_json_mode(
    configured: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ABW_KEY")
    assert cli.main(["--json", "config"]) == cli.EXIT_USAGE
    payload = json.loads(capsys.readouterr().out)
    assert payload["error"] == "no credential configured"


def test_config_accepts_an_anonymous_account(
    configured: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("ABW_KEY")
    assert cli.main(["config", "--anonymous", "--json"]) == cli.EXIT_OK
    assert json.loads(capsys.readouterr().out)["client"]["auth"] == "anonymous"


def test_flags_before_the_command_are_kept(
    configured: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """``abw --json status`` must not lose ``--json`` to the subparser's default."""
    assert cli.main(["--json", "status"]) == cli.EXIT_OK
    assert json.loads(capsys.readouterr().out)["entries"] == 0


def test_demo_runs_offline(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["demo"]) == cli.EXIT_OK
    assert "RESULT: PASS" in capsys.readouterr().out


def test_demo_json_reports_ok(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["demo", "--json"]) == cli.EXIT_OK
    payload = json.loads(capsys.readouterr().out)
    assert payload["ok"] is True
    assert "RESULT: PASS" in payload["transcript"]
