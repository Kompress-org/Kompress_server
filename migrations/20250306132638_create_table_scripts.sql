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
    recompute_on_dependency_change BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    UNIQUE(table_definitions_id, target_column)
);

CREATE INDEX idx_table_scripts_derived
ON table_scripts (table_definitions_id)
WHERE recompute_on_dependency_change = TRUE;
