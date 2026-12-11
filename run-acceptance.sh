#!/usr/bin/env bash
# Workspace-root convenience wrapper: replays the devkv 6 MiB acceptance
# workload in both normal and hard-kill rounds with a single command.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$ROOT/devkv/acceptance.sh" "$@"
