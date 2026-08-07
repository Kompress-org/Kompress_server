CREATE TABLE table_definition_columns (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    physical_name TEXT NOT NULL,
    display_name TEXT NOT NULL,
    field_type TEXT NOT NULL,
    rounding TEXT NOT NULL DEFAULT 'none',
    currency TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (table_definition_id, ordinal),
    UNIQUE (table_definition_id, physical_name),
    UNIQUE (table_definition_id, display_name)
);

CREATE INDEX idx_table_definition_columns_table_definition_id
    ON table_definition_columns (table_definition_id);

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
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_links_source ON table_definition_links (source_table_id);
CREATE INDEX idx_links_target ON table_definition_links (linked_table_id);
