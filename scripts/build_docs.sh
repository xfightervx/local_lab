#!/usr/bin/env bash
# Build the Sphinx docs. Used as the Cloudflare Pages build command:
#   bash scripts/build_docs.sh
# The Pages build image has python + pip but not uv, so install uv through pip.
set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v uv > /dev/null; then
  pip install --quiet uv
fi

uv sync --dev
.venv/bin/sphinx-build -b html docs/site/source/source docs/site/source/build/html
