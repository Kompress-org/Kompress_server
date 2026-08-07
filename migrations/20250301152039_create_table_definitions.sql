-- Main table definitions

CREATE OR REPLACE FUNCTION public.bump_row_revision()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.row_revision := OLD.row_revision + 1;
    RETURN NEW;
END;
$$;

CREATE TABLE table_definitions (
    id BIGSERIAL PRIMARY KEY,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    table_name TEXT NOT NULL,
    columns JSONB NOT NULL,
    indexes JSONB NOT NULL,
    table_kind TEXT NOT NULL DEFAULT 'dynamic' CHECK (table_kind IN ('dynamic', 'system')),
    row_display_columns TEXT[] NOT NULL DEFAULT '{}'
        CHECK (NOT ('id' = ANY (row_display_columns))),
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id)
);

-- Create composite unique index for schema+table combination
CREATE UNIQUE INDEX idx_table_definitions_schema_table
    ON table_definitions (schema_id, table_name);
