-- Per-table client-side UI helper configuration (such as Data Menu items).
-- `{}` is empty (no extra data-menu items). Column references are stored by
-- physical column name so column renames keep mappings valid.

ALTER TABLE table_definitions
    ADD COLUMN IF NOT EXISTS ui_helper JSONB NOT NULL DEFAULT '{}'::JSONB;

-- Per-user layout only. A NULL layout restores defaults without losing the revision.
CREATE TABLE user_data_menus (
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    profile_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL CHECK (revision > 0),
    layout BYTEA,
    PRIMARY KEY (user_id, profile_id, table_definition_id)
);
