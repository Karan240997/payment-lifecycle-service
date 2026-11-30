#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
"${MVN:-mvn}" -B -q package
python3 scripts/drill.py
