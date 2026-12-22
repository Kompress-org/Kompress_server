CREATE TABLE vat_documents (
    schema_id BIGINT NOT NULL REFERENCES schemas ON DELETE CASCADE,
    header BIGINT PRIMARY KEY REFERENCES table_definitions,
    lines BIGINT NOT NULL REFERENCES table_definitions,
    summary BIGINT NOT NULL UNIQUE REFERENCES table_definitions,
    rates BIGINT NOT NULL REFERENCES table_definitions,
    fixed_currency TEXT
);

CREATE INDEX vat_documents_schema ON vat_documents(schema_id);
CREATE INDEX vat_documents_lines ON vat_documents(lines);

CREATE TABLE vat_columns (
    header BIGINT NOT NULL REFERENCES vat_documents ON DELETE CASCADE,
    role INTEGER NOT NULL,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns,
    PRIMARY KEY (header, role),
    UNIQUE (header, column_id)
);

CREATE INDEX vat_columns_column ON vat_columns(column_id);

-- Prefilled rates, as they were stored. An unchanged list is not user data.
CREATE TABLE vat_seeds (
    rates BIGINT PRIMARY KEY REFERENCES table_definitions ON DELETE CASCADE,
    digest TEXT NOT NULL
);
