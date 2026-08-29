#!/usr/bin/env bash
set -euo pipefail

# Backwards-compatible name for the old activity loader. The compact fixture is
# now generated in one place so this command cannot drift from run_simulation.sh.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$SCRIPT_DIR/seed_demo_data.sh"
