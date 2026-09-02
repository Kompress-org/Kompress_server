ALTER TABLE invoice_template_field_bindings
    ADD COLUMN source_table_definition_id BIGINT,
    ADD COLUMN source_column_definition_id BIGINT,
    ADD CONSTRAINT invoice_template_field_bindings_source_pair CHECK (
        (source_table_definition_id IS NULL) = (source_column_definition_id IS NULL)
    ),
    ADD CONSTRAINT invoice_template_field_bindings_source_table
        FOREIGN KEY (source_table_definition_id, schema_id)
        REFERENCES table_definitions (id, schema_id) ON DELETE RESTRICT,
    ADD CONSTRAINT invoice_template_field_bindings_source_column
        FOREIGN KEY (source_column_definition_id, source_table_definition_id)
        REFERENCES table_definition_columns (id, table_definition_id) ON DELETE RESTRICT;
