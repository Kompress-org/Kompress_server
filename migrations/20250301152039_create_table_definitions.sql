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
    row_revision BIGINT NOT NULL DEFAULT 1 CHECK (row_revision > 0),
    table_name TEXT NOT NULL,
    canonical_table_name TEXT GENERATED ALWAYS AS (lower(table_name)) STORED,
    columns JSONB NOT NULL,
    indexes JSONB NOT NULL,
    table_kind TEXT NOT NULL DEFAULT 'dynamic' CHECK (table_kind IN ('dynamic', 'system')),
    is_global BOOLEAN NOT NULL DEFAULT FALSE,
    row_display_columns TEXT[] NOT NULL DEFAULT '{}'
        CHECK (NOT ('id' = ANY (row_display_columns))),
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    -- Set only on tables generated as part of a template family (an invoice
    -- header and its line-item children). The whole family is one permission
    -- object: a grant on the root covers every child, including children added
    -- by a later regeneration. NULL means the table is its own root.
    root_table_definition_id BIGINT REFERENCES table_definitions(id) ON DELETE CASCADE
);

CREATE TRIGGER bump_table_definition_row_revision
BEFORE UPDATE ON table_definitions
FOR EACH ROW
EXECUTE FUNCTION public.bump_row_revision();

CREATE INDEX idx_table_definitions_root
    ON table_definitions (root_table_definition_id)
    WHERE root_table_definition_id IS NOT NULL;

-- Create composite unique index for schema+table combination
CREATE UNIQUE INDEX idx_table_definitions_schema_table
    ON table_definitions (schema_id, canonical_table_name);
