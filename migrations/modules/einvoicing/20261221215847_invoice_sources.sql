-- How the records of a table become outgoing invoices. Tables and columns are
-- referenced by identity so renames keep a source intact. The module refuses
-- to delete a mapped table or column; the cascades only serve profile deletion.
CREATE TABLE einvoicing_sources (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_id BIGINT NOT NULL UNIQUE REFERENCES table_definitions(id) ON DELETE CASCADE,
    line_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    line_link_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX einvoicing_sources_schema ON einvoicing_sources (schema_id);
CREATE INDEX einvoicing_sources_line_table ON einvoicing_sources (line_table_id);
CREATE INDEX einvoicing_sources_line_link ON einvoicing_sources (line_link_column_id);

-- Either a constant or a column, read directly or through one link.
CREATE TABLE einvoicing_source_fields (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id BIGINT NOT NULL REFERENCES einvoicing_sources(id) ON DELETE CASCADE,
    section TEXT NOT NULL,
    field TEXT NOT NULL,
    constant TEXT,
    column_id BIGINT REFERENCES table_definition_columns(id),
    link_column_id BIGINT REFERENCES table_definition_columns(id),
    UNIQUE (source_id, section, field)
);

CREATE INDEX einvoicing_source_fields_column ON einvoicing_source_fields (column_id);
CREATE INDEX einvoicing_source_fields_link_column ON einvoicing_source_fields (link_column_id);

CREATE TABLE einvoicing_source_translations (
    field_id BIGINT NOT NULL REFERENCES einvoicing_source_fields(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL,
    source_value TEXT NOT NULL,
    invoice_value TEXT NOT NULL,
    PRIMARY KEY (field_id, ordinal)
);

-- The invoices created from each record. The row is also what two requests for
-- one record collide on, which only the database can detect. Rows of user
-- tables have no foreign keys here, so an entry counts while its invoice exists.
CREATE TABLE einvoicing_source_records (
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    record_id BIGINT NOT NULL,
    invoice_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    invoice_ids BIGINT[] NOT NULL DEFAULT '{}',
    PRIMARY KEY (table_id, record_id, invoice_table_id)
);
