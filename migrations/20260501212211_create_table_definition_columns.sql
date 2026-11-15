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
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT table_definition_columns_generated_provenance_complete CHECK (
        (generated_from_physical_column IS NULL AND generated_role IS NULL)
        OR (generated_from_physical_column IS NOT NULL AND generated_role IS NOT NULL)
    ),
    CONSTRAINT table_definition_columns_generated_from_is_another_column CHECK (
        generated_from_physical_column IS DISTINCT FROM physical_name
    ),
    CONSTRAINT table_definition_columns_id_definition_unique
        UNIQUE (id, table_definition_id),
    UNIQUE (table_definition_id, ordinal),
    UNIQUE (table_definition_id, physical_name),
    UNIQUE (table_definition_id, canonical_display_name)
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

CREATE TABLE table_row_archives (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    source_row_id BIGINT NOT NULL,
    version_number BIGINT NOT NULL,
    source_row_revision BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archived_by UUID NOT NULL,
    UNIQUE (table_definition_id, source_row_id, version_number)
);

CREATE INDEX table_row_archives_source
    ON table_row_archives (table_definition_id, source_row_id, archived_at DESC);
