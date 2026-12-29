#!/usr/bin/env bash
# Everything CI runs, in the order a failure is cheapest to fix.
#
#   bash bin/verify.sh                 # uses .venv, creates it if needed
#   VENV=/tmp/v bash bin/verify.sh     # use a specific virtualenv
#
# Exits non-zero on the first failed step.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

VENV="${VENV:-$ROOT/.venv}"
PY="$VENV/bin/python"
step=0
note() { step=$((step + 1)); printf '\n==> [%d] %s\n' "$step" "$1"; }

note "python version"
if [ ! -x "$PY" ]; then
    echo "no virtualenv at $VENV; creating one"
    python3 -m venv "$VENV"
    "$VENV/bin/pip" install --quiet --upgrade pip
    "$VENV/bin/pip" install --quiet -e '.[dev]'
fi
"$PY" - <<'PYTHON'
import sys
if sys.version_info < (3, 11):
    raise SystemExit(f"python 3.11+ is required, found {sys.version.split()[0]}")
print(f"python {sys.version.split()[0]}")
PYTHON

note "editable install is current"
"$VENV/bin/pip" install --quiet -e '.[dev]'
"$PY" -c "import azure_blob_cache_warmer as p; print('import ok, version', p.__version__)"

note "ruff lint"
"$VENV/bin/ruff" check .

note "ruff format"
"$VENV/bin/ruff" format --check .

note "mypy --strict"
"$VENV/bin/mypy" --strict src tests

note "pytest with branch coverage"
"$PY" -m pytest tests -q --cov=azure_blob_cache_warmer --cov-report=term-missing

note "offline demo matches bin/demo-output.txt"
"$PY" -m azure_blob_cache_warmer demo > /tmp/abw-demo-verify.txt
if ! diff -u bin/demo-output.txt /tmp/abw-demo-verify.txt; then
    echo "the demo transcript changed; re-run 'abw demo > bin/demo-output.txt' and commit it" >&2
    exit 1
fi
echo "demo transcript matches ($(wc -l < bin/demo-output.txt) lines)"

note "examples run without a network or an account"
"$PY" examples/warm_manifest.py
"$PY" examples/budgeted_mirror.py

note "wheel builds and the installed console script works"
rm -rf dist build
"$PY" -m build --wheel --outdir dist > /tmp/abw-build.log 2>&1 || {
    cat /tmp/abw-build.log >&2
    exit 1
}
WHEEL="$(ls dist/*.whl | head -n 1)"
echo "built $WHEEL"

WHEEL_VENV="$(mktemp -d)/wheel-venv"
python3 -m venv "$WHEEL_VENV"
"$WHEEL_VENV/bin/pip" install --quiet "$WHEEL"
"$WHEEL_VENV/bin/abw" --version
"$WHEEL_VENV/bin/abw" demo > /tmp/abw-demo-wheel.txt
diff -u bin/demo-output.txt /tmp/abw-demo-wheel.txt
"$WHEEL_VENV/bin/python" - <<'PYTHON'
from azure_blob_cache_warmer import BlobClient, BlobStore, ClientConfig, Warmer  # noqa: F401

print("installed wheel imports its public API")
PYTHON
rm -rf "$(dirname "$WHEEL_VENV")"

note "package metadata"
"$PY" - <<'PYTHON'
from pathlib import Path
import tomllib

data = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))["project"]
missing = [key for key in ("name", "version", "description", "readme", "license", "keywords") if not data.get(key)]
if data.get("dependencies"):
    missing.append("runtime dependencies must stay empty")
if missing:
    raise SystemExit(f"pyproject is incomplete: {missing}")
if not Path("LICENSE").read_text(encoding="utf-8").startswith("MIT License"):
    raise SystemExit("LICENSE is not the MIT text")
print(f"{data['name']} {data['version']}: metadata complete, {len(data['keywords'])} keywords")
PYTHON

printf '\nRESULT: PASS (%d steps)\n' "$step"
