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
    applies_after_id BIGINT NOT NULL DEFAULT 0,
    description TEXT,
    display_equation TEXT,
    enforcement TEXT NOT NULL DEFAULT 'strict' CHECK (enforcement IN ('strict', 'overridable')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    UNIQUE(table_definitions_id, target_column)
);

-- Presence marks manual intent, even for NULL or a value identical to its source.
-- The typed value lives on the row. Copies retain their independent source pins.
CREATE TABLE table_row_value_overrides (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    target_column TEXT NOT NULL,
    script_baseline JSONB,
    overridden_by UUID,
    overridden_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (table_definition_id, row_id, target_column)
);
