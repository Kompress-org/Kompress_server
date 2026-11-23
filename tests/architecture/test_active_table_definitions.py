"""Artifact-free checks enforcing active_table_definitions view usage."""

from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src"
MIGRATION = ROOT / "migrations/20250301152039_create_table_definitions.sql"

RAW_TABLE_READ = re.compile(
    r"(?<!DELETE\s)\b(?:FROM|JOIN|USING)\s+(?:public\.)?table_definitions\b",
    re.IGNORECASE,
)

# Files that intentionally read raw `table_definitions` (including retired rows)
# for lifecycle/reactivation, profile copy/export/deletion, historical archive
# lookups, permission family-root joins, module re-registration guards, or the
# centralized `catalog/repo/tables.rs` active-only gateway (which enforces
# `deleted = FALSE` directly so compile-time SQLx retains `NOT NULL` metadata).
RAW_READ_ALLOWLIST = {
    "auth/rbac/guard.rs",
    "capabilities/configuration_tests.rs",
    "capabilities/runtime/configuration.rs",
    "capabilities/runtime/selection.rs",
    "capabilities/storage_contract_tests.rs",
    "catalog/module_tables/processing.rs",
    "catalog/module_tables/registration.rs",
    "catalog/repo/tables.rs",
    "catalog/shared/link_paths/mod.rs",
    "db/migrations.rs",
    "documents/blueprint.rs",
    "documents/templates.rs",
    "modules/accounting/accounts/catalog.rs",
    "modules/accounting/column_restrictions.rs",
    "modules/accounting/definition.rs",
    "modules/accounting/periods/profit_loss.rs",
    "modules/accounting/periods/revaluation.rs",
    "modules/accounting/posting/journal.rs",
    "modules/accounting/posting/operations.rs",
    "modules/accounting/profile.rs",
    "modules/accounting/value_binding.rs",
    "modules/bank_reconciliation/mod.rs",
    "modules/eshop/mapping.rs",
    "modules/exchange_rates/application/capability.rs",
    "modules/exchange_rates/application/create_table.rs",
    "modules/inventory_valuation/api.rs",
    "modules/inventory_valuation/binding_api.rs",
    "modules/inventory_valuation/documents.rs",
    "modules/legal_archive/storage.rs",
    "modules/pricing/configuration.rs",
    "modules/sales/blueprint.rs",
    "modules/sales/storage.rs",
    "modules/xml/data.rs",
    "modules/xml/imports.rs",
    "modules/xml/storage.rs",
    "search/fulltext/indexer.rs",
    "table_definition/carry_rules.rs",
    "table_definition/child_references.rs",
    "table_definition/operations/copy_profile.rs",
    "table_definition/operations/copy_profile/portable.rs",
    "table_definition/operations/delete_profile.rs",
    "table_definition/operations/delete_table.rs",
    "table_definition/operations/link_column_projection.rs",
    "table_definition/operations/put_table_definition.rs",
    "table_definition/operations/table_deletion_plan.rs",
    "table_definition/recipe.rs",
    "table_script/derived.rs",
    "table_validation/repo.rs",
    "ui_assistance/permission.rs",
}


class ActiveTableDefinitionsBoundary(unittest.TestCase):
    def test_migration_defines_active_table_definitions_view(self):
        sql = MIGRATION.read_text()
        self.assertRegex(
            sql,
            r"CREATE\s+VIEW\s+active_table_definitions\s+AS\s+"
            r"SELECT\s+\*\s+FROM\s+table_definitions\s+WHERE\s+deleted\s*=\s*FALSE\s*;",
        )

    def test_only_allowlisted_files_read_raw_table_definitions(self):
        raw_readers = set()
        for path in SOURCE.rglob("*.rs"):
            relative = path.relative_to(SOURCE).as_posix()
            text = re.sub(r"(?m)^\s*//.*$", "", path.read_text())
            if RAW_TABLE_READ.search(text):
                raw_readers.add(relative)

        unexpected = sorted(raw_readers - RAW_READ_ALLOWLIST)
        self.assertEqual(
            unexpected,
            [],
            "Query active_table_definitions instead of raw table_definitions "
            f"(or justify adding to RAW_READ_ALLOWLIST): {unexpected}",
        )

        stale = sorted(RAW_READ_ALLOWLIST - raw_readers)
        self.assertEqual(
            stale,
            [],
            f"Remove stale entries from RAW_READ_ALLOWLIST: {stale}",
        )


if __name__ == "__main__":
    unittest.main()
