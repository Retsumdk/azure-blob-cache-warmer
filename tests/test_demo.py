"""The offline demo is documentation, so its transcript is a golden file."""

from __future__ import annotations

from pathlib import Path

from azure_blob_cache_warmer.demo import run_demo

GOLDEN = Path(__file__).resolve().parents[1] / "bin" / "demo-output.txt"


def test_the_demo_passes_every_check() -> None:
    transcript, passed = run_demo()
    assert passed, transcript
    assert transcript.rstrip().endswith("RESULT: PASS (18/18 checks)")


def test_the_transcript_matches_the_checked_in_copy() -> None:
    transcript, _passed = run_demo()
    expected = GOLDEN.read_text(encoding="utf-8")
    assert transcript.strip() == expected.strip(), (
        "the demo transcript changed; re-run `abw demo > bin/demo-output.txt` and commit it"
    )


def test_the_demo_is_deterministic() -> None:
    first, _ = run_demo()
    second, _ = run_demo()
    assert first == second
