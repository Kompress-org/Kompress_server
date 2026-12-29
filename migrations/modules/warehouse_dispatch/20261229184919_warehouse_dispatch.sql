CREATE TABLE warehouse_dispatch (
    schema_id BIGINT PRIMARY KEY REFERENCES schemas(id) ON DELETE CASCADE,
    order_table BIGINT NOT NULL UNIQUE REFERENCES table_definitions(id),
    posting_table BIGINT NOT NULL UNIQUE REFERENCES table_definitions(id),
    definition JSONB NOT NULL
);

CREATE TABLE warehouse_dispatch_columns (
    schema_id BIGINT NOT NULL REFERENCES warehouse_dispatch(schema_id) ON DELETE CASCADE,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    PRIMARY KEY (schema_id, column_id)
);
CREATE INDEX warehouse_dispatch_column ON warehouse_dispatch_columns (column_id);
