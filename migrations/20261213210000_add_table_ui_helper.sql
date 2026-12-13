-- Per-table client-side UI helper configuration (such as Data Menu items).
-- `{}` is empty (no extra data-menu items). Column references are stored by
-- physical column name so column renames keep mappings valid.

ALTER TABLE table_definitions
    ADD COLUMN IF NOT EXISTS ui_helper JSONB NOT NULL DEFAULT '{}'::JSONB;
