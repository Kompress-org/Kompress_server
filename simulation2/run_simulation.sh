#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export ERP_PROFILE="${ERP_PROFILE:-slovakia_production_demo}"
export ERP_TOKEN_DIR="${ERP_TOKEN_DIR:-${TMPDIR:-/tmp}/kompress-simulation2-tokens}"

printf 'Bootstrapping simulation2 ERP profile %s...\n' "$ERP_PROFILE"
bash "$SCRIPT_DIR/bootstrap_erp.sh"

printf 'Registering the Typst contract and invoice tables...\n'
bash "$SCRIPT_DIR/register_templates.sh"
bash "$SCRIPT_DIR/register_purchase_template.sh"

printf 'Loading randomized ERP data...\n'
bash "$SCRIPT_DIR/seed_demo_data.sh"

printf 'Creating versioned invoice document snapshots...\n'
bash "$SCRIPT_DIR/create_documents.sh"
bash "$SCRIPT_DIR/create_purchase_documents.sh"

printf 'simulation2 completed for profile %s. The original simulation profile is unchanged.\n' \
  "$ERP_PROFILE"
