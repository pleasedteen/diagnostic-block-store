#!/usr/bin/env bash
# One-command entry point for the exact 6 MiB acceptance replay
# (normal + hard-kill rounds). Equivalent to: npm run acceptance
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

if [ ! -d node_modules ]; then
  echo "node_modules missing — installing dependencies first..." >&2
  npm install --no-audit --no-fund
fi

exec npm run acceptance -- "$@"
