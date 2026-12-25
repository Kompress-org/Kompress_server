CREATE TABLE workflow_settings (
    schema_id BIGINT PRIMARY KEY REFERENCES schemas(id) ON DELETE CASCADE,
    settings JSONB NOT NULL
);

-- A concurrent edit of the catalogue must not leave a mapping pointing at a removed column.
CREATE TABLE workflow_columns (
    schema_id BIGINT NOT NULL REFERENCES workflow_settings(schema_id) ON DELETE CASCADE,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    PRIMARY KEY (schema_id, column_id)
);
