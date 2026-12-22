CREATE TABLE vat_documents (
    schema_id BIGINT NOT NULL REFERENCES schemas ON DELETE CASCADE,
    header BIGINT PRIMARY KEY REFERENCES table_definitions,
    lines BIGINT NOT NULL REFERENCES table_definitions,
    summary BIGINT NOT NULL UNIQUE REFERENCES table_definitions,
    rates BIGINT NOT NULL REFERENCES table_definitions,
    fixed_currency TEXT
);

CREATE INDEX vat_documents_schema ON vat_documents(schema_id);

CREATE TABLE vat_columns (
    header BIGINT NOT NULL REFERENCES vat_documents ON DELETE CASCADE,
    role INTEGER NOT NULL,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns,
    PRIMARY KEY (header, role),
    UNIQUE (header, column_id)
);
