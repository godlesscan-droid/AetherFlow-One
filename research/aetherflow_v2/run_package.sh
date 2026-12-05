#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
PYTHON=".venv/bin/python"
if [[ ! -x "$PYTHON" ]]; then PYTHON=python3; fi
"$PYTHON" -m unittest discover -s research/aetherflow_v2 -p 'test_*.py' -v
if [[ "${1:-}" == "--check-only" ]]; then exit 0; fi
if [[ ! -f audit-24h.json ]]; then
  echo "24h audit report missing; strategy replay blocked." >&2
  exit 2
fi
STAMP="$(date -u +%Y%m%dT%H%M%S)"
mkdir -p results
"$PYTHON" research/aetherflow_v2/paper_replay.py --audit audit-24h.json audit-24h.sqlite --out "results/live-$STAMP"
if [[ "${1:-}" == "--historical" ]]; then
  "$PYTHON" research/aetherflow_v2/historical_replay.py --audit-report audit-24h.json --audit-db audit-24h.sqlite --out "results/history-$STAMP"
fi
