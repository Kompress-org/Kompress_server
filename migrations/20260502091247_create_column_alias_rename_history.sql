CREATE TABLE column_alias_rename_history (
    id BIGSERIAL PRIMARY KEY,
    profile_name TEXT NOT NULL,
    table_definition_id BIGINT NOT NULL,
    table_name TEXT NOT NULL,
    old_column_name TEXT NOT NULL,
    new_column_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_column_alias_rename_history_profile_created_at
    ON column_alias_rename_history (profile_name, created_at DESC);

CREATE INDEX idx_column_alias_rename_history_table_definition_created_at
    ON column_alias_rename_history (table_definition_id, created_at DESC);
