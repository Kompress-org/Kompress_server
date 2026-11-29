-- Add migration script here
CREATE TABLE table_scripts (
    id BIGSERIAL PRIMARY KEY,
    table_definitions_id BIGINT NOT NULL
        CONSTRAINT fk_table_definition
        REFERENCES table_definitions(id),
    target_table TEXT NOT NULL,
    target_column TEXT NOT NULL,
    target_column_type TEXT NOT NULL,
    script TEXT NOT NULL,
    description TEXT,
    display_equation TEXT,
    enforcement TEXT NOT NULL DEFAULT 'strict' CHECK (enforcement IN ('strict', 'overridable')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    UNIQUE(table_definitions_id, target_column)
);

-- A row value that differs from what its overridable script computes.
CREATE TABLE table_row_script_overrides (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    target_column TEXT NOT NULL,
    expected_value TEXT NOT NULL,
    actual_value TEXT NOT NULL,
    overridden_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (table_definition_id, row_id, target_column)
);
