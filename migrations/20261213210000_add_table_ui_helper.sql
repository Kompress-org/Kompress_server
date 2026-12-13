-- Per-table client-side UI helper configuration (such as Data Menu items).
-- `{}` is empty (no extra data-menu items). Column references are stored by
-- physical column name so column renames keep mappings valid.

ALTER TABLE table_definitions
    ADD COLUMN IF NOT EXISTS ui_helper JSONB NOT NULL DEFAULT '{}'::JSONB;

CREATE OR REPLACE FUNCTION public.bump_table_definition_revisions()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.import_revision IS DISTINCT FROM OLD.import_revision
       AND ROW(
           NEW.deleted,
           NEW.table_name,
           NEW.columns,
           NEW.indexes,
           NEW.table_kind,
           NEW.is_global,
           NEW.default_currency,
           NEW.row_display_columns,
           NEW.lifecycle_policy,
           NEW.qr_input_config,
           NEW.ui_helper,
           NEW.created_at,
           NEW.schema_id,
           NEW.root_table_definition_id
       ) IS NOT DISTINCT FROM ROW(
           OLD.deleted,
           OLD.table_name,
           OLD.columns,
           OLD.indexes,
           OLD.table_kind,
           OLD.is_global,
           OLD.default_currency,
           OLD.row_display_columns,
           OLD.lifecycle_policy,
           OLD.qr_input_config,
           OLD.ui_helper,
           OLD.created_at,
           OLD.schema_id,
           OLD.root_table_definition_id
       ) THEN
        NEW.row_revision := OLD.row_revision;
        NEW.import_revision := OLD.import_revision + 1;
    ELSE
        NEW.row_revision := OLD.row_revision + 1;
        NEW.import_revision := OLD.import_revision + 1;
    END IF;
    RETURN NEW;
END;
$$;
