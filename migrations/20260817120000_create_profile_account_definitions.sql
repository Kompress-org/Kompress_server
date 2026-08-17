CREATE TABLE profile_account_definitions (
    schema_id BIGINT PRIMARY KEY REFERENCES schemas(id) ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL UNIQUE
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    account_column_id BIGINT NOT NULL UNIQUE
        REFERENCES table_definition_columns(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
