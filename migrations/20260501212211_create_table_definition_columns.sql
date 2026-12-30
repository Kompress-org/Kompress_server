CREATE TABLE table_definition_columns (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    physical_name TEXT NOT NULL,
    display_name TEXT NOT NULL,
    canonical_display_name TEXT NOT NULL,
    field_type TEXT NOT NULL,
    rounding TEXT NOT NULL DEFAULT 'none',
    currency TEXT,
    currency_column TEXT,
    currency_fill TEXT,
    currency_source_link TEXT,
    currency_source_column TEXT,
    hidden_from_forms BOOLEAN NOT NULL DEFAULT FALSE,
    invoice_template_managed BOOLEAN NOT NULL DEFAULT FALSE,
    module_required_override BOOLEAN,
    generated_from_physical_column TEXT,
    generated_role TEXT,
    -- Set only on a `child_reference` column a profile-local child keeps on a
    -- global parent: the child's profile, which alone sees the column. NULL
    -- for every other column, which every profile seeing the table sees.
    scope_schema_id BIGINT REFERENCES schemas(id) ON DELETE CASCADE,
    -- The LINK column of the child table behind a `child_reference` column.
    -- Its foreign key is added below, after table_definition_links exists.
    child_link_column_id BIGINT UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT table_definition_columns_generated_provenance_complete CHECK (
        (generated_from_physical_column IS NULL AND generated_role IS NULL)
        OR (generated_from_physical_column IS NOT NULL AND generated_role IS NOT NULL)
    ),
    CONSTRAINT table_definition_columns_generated_from_is_another_column CHECK (
        generated_from_physical_column IS DISTINCT FROM physical_name
    ),
    CONSTRAINT table_definition_columns_child_reference_has_link CHECK (
        (field_type = 'child_reference' AND child_link_column_id IS NOT NULL)
        OR (field_type <> 'child_reference' AND child_link_column_id IS NULL)
    ),
    CONSTRAINT table_definition_columns_scope_only_on_child_reference CHECK (
        scope_schema_id IS NULL OR child_link_column_id IS NOT NULL
    ),
    CONSTRAINT table_definition_columns_child_reference_not_generated CHECK (
        child_link_column_id IS NULL OR generated_from_physical_column IS NULL
    ),
    CONSTRAINT table_definition_columns_id_definition_unique
        UNIQUE (id, table_definition_id),
    UNIQUE NULLS NOT DISTINCT (table_definition_id, scope_schema_id, ordinal),
    UNIQUE NULLS NOT DISTINCT (table_definition_id, scope_schema_id, physical_name),
    UNIQUE NULLS NOT DISTINCT (table_definition_id, scope_schema_id, canonical_display_name)
);

CREATE INDEX idx_table_definition_columns_table_definition_id
    ON table_definition_columns (table_definition_id);

CREATE UNIQUE INDEX table_definition_columns_one_column_per_generated_role
    ON table_definition_columns (
        table_definition_id, generated_from_physical_column, generated_role
    )
    WHERE generated_from_physical_column IS NOT NULL;

-- Relationship table for multiple links.
--
-- A link is a column like any other: it owns a row in table_definition_columns,
-- so it is named by an ordinal physically and by an alias to users, and it is
-- renamed through the same path as every other column. This table holds only
-- what is specific to a link: the table it points at. Whether a value is
-- required is a validation rule, as it is for every other column.
--
-- Keying on the column means a table may link to the same target more than
-- once: an invoice names both a supplier and a buyer in `adresar`, as two
-- columns aliased `dodavatel` and `odberatel`.
CREATE TABLE table_definition_links (
    column_id BIGINT PRIMARY KEY
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    linked_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    version_column_name TEXT NOT NULL,
    mode SMALLINT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_links_source ON table_definition_links (source_table_id);
CREATE INDEX idx_links_target ON table_definition_links (linked_table_id);

-- A `child_reference` column lives exactly as long as the link behind it.
ALTER TABLE table_definition_columns
    ADD CONSTRAINT table_definition_columns_child_link_column_fkey
    FOREIGN KEY (child_link_column_id)
    REFERENCES table_definition_links(column_id) ON DELETE CASCADE;

CREATE INDEX idx_table_definition_columns_scope_schema
    ON table_definition_columns (scope_schema_id)
    WHERE scope_schema_id IS NOT NULL;

CREATE TABLE table_row_versions (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    source_row_id BIGINT NOT NULL,
    version_number BIGINT NOT NULL CHECK (version_number >= 1),
    source_row_revision BIGINT NOT NULL CHECK (source_row_revision >= 1),
    explicit_save BOOLEAN NOT NULL DEFAULT FALSE,
    snapshot JSONB NOT NULL,
    snapshot_sha256 TEXT NOT NULL DEFAULT '',
    saved_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    saved_by UUID NOT NULL,
    UNIQUE (table_definition_id, source_row_id, version_number)
);

CREATE INDEX table_row_versions_source
    ON table_row_versions (table_definition_id, source_row_id, saved_at DESC);

-- A saved row reads each of its links at a fixed version, even when the
-- live row is later edited or deleted. All snapshots sharing a target use one entry.
CREATE TABLE table_row_version_links (
    target_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    target_row_id BIGINT NOT NULL,
    target_version BIGINT NOT NULL,
    PRIMARY KEY (target_table_id, target_row_id, target_version)
);

-- Saved versions are append-only history; the trigger enforces that for
-- every writer. Profile and table deletion refuse while versions exist.

CREATE FUNCTION prevent_table_row_version_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Saved row versions cannot be changed or deleted'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER table_row_versions_immutable BEFORE UPDATE OR DELETE ON table_row_versions
FOR EACH STATEMENT EXECUTE FUNCTION prevent_table_row_version_mutation();

CREATE TRIGGER table_row_versions_no_truncate BEFORE TRUNCATE ON table_row_versions
FOR EACH STATEMENT EXECUTE FUNCTION prevent_table_row_version_mutation();

-- Named captures use their own sequence, independent of source revisions.
CREATE TABLE record_versions (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE RESTRICT,
    row_id BIGINT NOT NULL,
    number BIGINT NOT NULL,
    name TEXT NOT NULL,
    actor UUID NOT NULL,
    actor_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    operation_id UUID,
    source_revision BIGINT NOT NULL,
    member_tables BIGINT[] NOT NULL,
    graph BYTEA NOT NULL,
    PRIMARY KEY (schema_id, table_id, row_id, number),
    UNIQUE (actor, operation_id)
);

CREATE INDEX record_version_tables ON record_versions USING GIN (member_tables);

CREATE TRIGGER record_versions_immutable BEFORE UPDATE OR DELETE OR TRUNCATE ON record_versions
FOR EACH STATEMENT EXECUTE FUNCTION prevent_table_row_version_mutation();

CREATE TABLE record_version_hooks (
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    revision BIGINT NOT NULL,
    script TEXT NOT NULL,
    bindings JSONB NOT NULL,
    PRIMARY KEY (table_id, schema_id)
);
