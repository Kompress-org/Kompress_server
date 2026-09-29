CREATE TABLE sales_bindings (
    table_id BIGINT PRIMARY KEY,
    state_column_id BIGINT NOT NULL,
    customer_column_id BIGINT,
    total_column_id BIGINT,
    kind INTEGER NOT NULL,
    revision BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE
);
CREATE TABLE sales_line_bindings (
    link_column_id BIGINT PRIMARY KEY,
    document_table_id BIGINT NOT NULL REFERENCES sales_bindings(table_id) ON DELETE CASCADE
);

DO $$
DECLARE
    control_schema TEXT := current_setting('komp_ac.migration_control_schema');
BEGIN
    EXECUTE format('ALTER TABLE sales_bindings ADD FOREIGN KEY (table_id) REFERENCES %I.table_definitions(id) ON DELETE CASCADE', control_schema);
    EXECUTE format('ALTER TABLE sales_bindings ADD FOREIGN KEY (state_column_id) REFERENCES %I.table_definition_columns(id) ON DELETE CASCADE', control_schema);
    EXECUTE format('ALTER TABLE sales_bindings ADD FOREIGN KEY (customer_column_id) REFERENCES %I.table_definition_columns(id)', control_schema);
    EXECUTE format('ALTER TABLE sales_bindings ADD FOREIGN KEY (total_column_id) REFERENCES %I.table_definition_columns(id)', control_schema);
    EXECUTE format('ALTER TABLE sales_line_bindings ADD FOREIGN KEY (link_column_id) REFERENCES %I.table_definition_columns(id) ON DELETE CASCADE', control_schema);
END
$$;
