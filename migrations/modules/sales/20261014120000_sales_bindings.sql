CREATE TABLE sales_bindings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    kind TEXT NOT NULL,
    state_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    customer_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    total_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX sales_bindings_table ON sales_bindings (table_id) WHERE NOT deleted;
CREATE INDEX sales_bindings_profile ON sales_bindings (schema_id);

CREATE TABLE sales_line_bindings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    binding_id BIGINT NOT NULL REFERENCES sales_bindings(id) ON DELETE CASCADE,
    binding_version BIGINT NOT NULL DEFAULT 1,
    link_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX sales_line_bindings_link ON sales_line_bindings (link_column_id) WHERE NOT deleted;
CREATE INDEX sales_line_bindings_binding ON sales_line_bindings (schema_id, binding_id);
