-- Main table definitions

CREATE FUNCTION public.bump_row_revision()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    -- Only records carry this trigger name, and with it the state of their locks.
    -- Locking and unlocking change no value. Retiring and restoring do.
    IF TG_NAME = 'bump_row_revision' THEN
        IF NEW.freeze_state <> OLD.freeze_state AND NEW.retired_at IS NOT DISTINCT FROM OLD.retired_at THEN
            RETURN NEW;
        END IF;
    END IF;
    NEW.row_revision := OLD.row_revision + 1;
    RETURN NEW;
END;
$$;

CREATE FUNCTION public.bump_table_definition_revisions()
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
           NEW.unique_groups,
           NEW.table_kind,
           NEW.is_global,
           NEW.default_currency,
           NEW.row_display_columns,
           NEW.lifecycle_policy,
           NEW.qr_input_config,
           NEW.created_at,
           NEW.schema_id,
           NEW.root_table_definition_id
       ) IS NOT DISTINCT FROM ROW(
           OLD.deleted,
           OLD.table_name,
           OLD.columns,
           OLD.indexes,
           OLD.unique_groups,
           OLD.table_kind,
           OLD.is_global,
           OLD.default_currency,
           OLD.row_display_columns,
           OLD.lifecycle_policy,
           OLD.qr_input_config,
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

CREATE TABLE table_definitions (
    id BIGSERIAL PRIMARY KEY,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1 CHECK (row_revision > 0),
    import_revision BIGINT NOT NULL DEFAULT 1 CHECK (import_revision > 0),
    table_name TEXT NOT NULL,
    canonical_table_name TEXT GENERATED ALWAYS AS (lower(table_name)) STORED,
    columns JSONB NOT NULL,
    -- Accepted references retain physical keys, including virtual link projections.
    last_removed_column BIGINT NOT NULL DEFAULT 0,
    -- What the superadmin declared, kept as they change the table; NULL for
    -- tables no superadmin declared (module and system tables).
    recipe JSONB,
    indexes JSONB NOT NULL,
    unique_groups JSONB NOT NULL DEFAULT '[]',
    table_kind TEXT NOT NULL DEFAULT 'dynamic' CHECK (table_kind IN ('dynamic', 'system_editable', 'system_locked')),
    is_global BOOLEAN NOT NULL DEFAULT FALSE,
    default_currency TEXT,
    row_display_columns TEXT[] NOT NULL DEFAULT '{}'
        CHECK (NOT ('id' = ANY (row_display_columns))),
    module_row_display_columns_override TEXT[],
    -- Rules for freezing, sealing and retiring rows. `{}` is the default policy.
    -- A parent freeze link is stored by its physical column name.
    lifecycle_policy JSONB NOT NULL DEFAULT '{}'::JSONB,
    -- Client-side QR scanning config; `{}` is disabled with no field mappings.
    -- Mapped target columns are stored by physical column name.
    qr_input_config JSONB NOT NULL DEFAULT '{}'::JSONB,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    -- Set only on tables generated as part of a template family (an invoice
    -- header and its line-item children). The whole family is one permission
    -- object: a grant on the root covers every child, including children added
    -- by a later regeneration. NULL means the table is its own root.
    root_table_definition_id BIGINT REFERENCES table_definitions(id) ON DELETE CASCADE,
    CONSTRAINT table_definitions_id_schema_unique UNIQUE (id, schema_id)
);

CREATE TRIGGER bump_table_definition_row_revision
BEFORE UPDATE ON table_definitions
FOR EACH ROW
EXECUTE FUNCTION public.bump_table_definition_revisions();

CREATE INDEX idx_table_definitions_root
    ON table_definitions (root_table_definition_id)
    WHERE root_table_definition_id IS NOT NULL;

-- Create composite unique index for schema+table combination
CREATE UNIQUE INDEX idx_table_definitions_schema_table
    ON table_definitions (schema_id, canonical_table_name);

CREATE VIEW active_table_definitions AS SELECT * FROM table_definitions WHERE deleted = FALSE;
