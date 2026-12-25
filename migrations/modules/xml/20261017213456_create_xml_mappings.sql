-- A mapping ties table columns to places in an XML document. Columns and
-- tables are referenced by identity so renames keep mappings intact.
CREATE TABLE xml_mappings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    -- The module refuses to delete a mapped table; the cascade only serves
    -- profile deletion.
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    root_element TEXT NOT NULL,
    namespaces JSONB NOT NULL DEFAULT '[]',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX xml_mappings_name ON xml_mappings (schema_id, lower(name));

CREATE TABLE xml_mapping_nodes (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    mapping_id BIGINT NOT NULL REFERENCES xml_mappings(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    path TEXT NOT NULL,
    column_id BIGINT REFERENCES table_definition_columns(id),
    via_column_id BIGINT REFERENCES table_definition_columns(id),
    repeat_table_id BIGINT REFERENCES table_definitions(id),
    value TEXT,
    direction TEXT NOT NULL,
    UNIQUE (mapping_id, ordinal)
);

CREATE INDEX xml_mapping_nodes_column ON xml_mapping_nodes (column_id);
CREATE INDEX xml_mapping_nodes_via_column ON xml_mapping_nodes (via_column_id);

CREATE TABLE xml_link_pairs (
    mapping_id BIGINT NOT NULL REFERENCES xml_mappings(id) ON DELETE CASCADE,
    rule_ordinal INTEGER NOT NULL,
    pair_ordinal INTEGER NOT NULL,
    link_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    target_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    source_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    enclosing BOOLEAN NOT NULL,
    PRIMARY KEY (mapping_id, rule_ordinal, pair_ordinal)
);
