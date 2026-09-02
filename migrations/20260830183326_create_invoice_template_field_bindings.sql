CREATE TABLE invoice_template_field_bindings (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    template_version_id BIGINT NOT NULL
        REFERENCES typst_template_versions(id) ON DELETE RESTRICT,
    field_path TEXT NOT NULL CHECK (btrim(field_path) <> ''),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    column_definition_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    source_table_definition_id BIGINT,
    source_column_definition_id BIGINT,
    accounting_role TEXT CHECK (
        accounting_role IS NULL OR accounting_role IN (
            'name', 'tax_point_date', 'account', 'debit', 'credit'
        )
    ),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT invoice_template_field_bindings_source_pair CHECK (
        (source_table_definition_id IS NULL) = (source_column_definition_id IS NULL)
    ),
    FOREIGN KEY (table_definition_id, schema_id)
        REFERENCES table_definitions (id, schema_id) ON DELETE CASCADE,
    FOREIGN KEY (column_definition_id, table_definition_id)
        REFERENCES table_definition_columns (id, table_definition_id) ON DELETE CASCADE,
    CONSTRAINT invoice_template_field_bindings_source_table
        FOREIGN KEY (source_table_definition_id, schema_id)
        REFERENCES table_definitions (id, schema_id) ON DELETE RESTRICT,
    CONSTRAINT invoice_template_field_bindings_source_column
        FOREIGN KEY (source_column_definition_id, source_table_definition_id)
        REFERENCES table_definition_columns (id, table_definition_id) ON DELETE RESTRICT,
    UNIQUE (schema_id, template_version_id, field_path),
    UNIQUE (schema_id, template_version_id, ordinal)
);

CREATE INDEX invoice_template_field_bindings_template
    ON invoice_template_field_bindings (schema_id, template_version_id);
