"""Keep public feature reporting and catalog mutation guards on one policy."""

from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "src"
PROTO = ROOT.parent / "common" / "proto" / "table_definition.proto"


class CatalogFeaturePolicy(unittest.TestCase):
    def test_every_reported_feature_has_a_shared_guard_at_its_boundary(self):
        boundaries = {
            "WRITE_ROWS": ("catalog/shared/system_table.rs", "WriteRows"),
            "DELETE_ROWS": ("catalog/shared/system_table.rs", "DeleteRows"),
            "ARCHIVE_ROWS": ("tables_data/operations/row_versioning.rs", "ArchiveRows"),
            "COLUMN_PRESENTATION": ("table_definition/operations/set_column_presentation.rs", "ColumnPresentation"),
            "COLUMN_REQUIRED": ("table_definition/operations/set_column_required.rs", "ColumnRequired"),
            "COLUMN_FORM_VISIBILITY": ("table_definition/operations/set_column_form_visibility.rs", "ColumnFormVisibility"),
            "COLUMN_OPTION_ALIASES": ("table_definition/operations/set_column_option_aliases.rs", "ColumnOptionAliases"),
            "ROW_DISPLAY_COLUMNS": ("table_definition/operations/set_row_display_columns.rs", "RowDisplayColumns"),
            "VALIDATION": ("table_validation/repo.rs", "Validation"),
            "SCRIPTS": ("table_script/operations/post.rs", "Scripts"),
            "ADD_COLUMNS": ("table_definition/operations/add_table_columns.rs", "AddColumns"),
            "REPLACE_DEFINITION": ("table_definition/operations/put_table_definition.rs", "ReplaceDefinition"),
            "INDEXES": ("table_definition/operations/set_table_indexes.rs", "Indexes"),
            "DELETE_TABLE": ("table_definition/operations/delete_table.rs", "DeleteTable"),
        }
        declared = set(re.findall(r"CATALOG_FEATURE_(\w+)\s*=", PROTO.read_text())) - {"UNSPECIFIED"}
        self.assertEqual(declared, set(boundaries))
        for feature, (relative, variant) in boundaries.items():
            with self.subTest(feature=feature):
                source = re.sub(r"(?m)^\s*//.*$", "", (SOURCE / relative).read_text())
                self.assertIn("features::", source)
                self.assertIn("CatalogFeature::" + variant, source)
                self.assertRegex(source, r"(?:\.require\(|features::require\()")
                self.assertNotRegex(source, r"if\s+\w+\.table_kind\s*[!=]=")

    def test_rpc_paths_keep_using_the_shared_guards(self):
        for relative in ["post_table_data.rs", "put_table_data.rs"]:
            source = (SOURCE / "tables_data" / "operations" / relative).read_text()
            self.assertIn("reject_system_table_rows_by_name(db_pool, schema_id, &table_name).await?", source)
        delete = (SOURCE / "tables_data/operations/delete_table_data.rs").read_text()
        self.assertIn("reject_system_table_rows_by_id(&mut *tx, resolved.table_definition_id).await?", delete)
        validation = (SOURCE / "table_validation/grpc.rs").read_text()
        for method in ["update_field_validation", "replace_table_validation", "apply_validation_set", "lock_field_validation"]:
            body = validation.split("async fn " + method + "(", 1)[1].split("\n    async fn ", 1)[0]
            self.assertIn("repo::lock_table(&mut tx, table_def_id).await?", body)
        details = (SOURCE / "table_definition/operations/get_profile_details.rs").read_text()
        self.assertIn("catalog_features: features.public_features()", details)
        self.assertIn("catalog_managed: features.catalog_managed()", details)


if __name__ == "__main__":
    unittest.main()
