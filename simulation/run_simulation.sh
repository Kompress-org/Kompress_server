#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

printf 'Bootstrapping runtime ERP tables and Steel scripts...\n'
bash "$SCRIPT_DIR/bootstrap_erp.sh"

printf 'Loading Slovak master and starter data...\n'
bash "$SCRIPT_DIR/seed_demo_data.sh"

printf 'Creating five months of operational activity...\n'
bash "$SCRIPT_DIR/simulate_activity.sh"

printf 'ERP simulation completed for profile slovakia_demo.\n'
