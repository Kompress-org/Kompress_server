CREATE TABLE shared_table_contracts (
    table_definition_id BIGINT PRIMARY KEY REFERENCES table_definitions(id) ON DELETE CASCADE,
    contract TEXT NOT NULL UNIQUE,
    base_sha256 TEXT NOT NULL
);

-- Original portable names remain stable across changes to live display aliases.
CREATE TABLE shared_table_fields (
    column_id BIGINT PRIMARY KEY,
    table_definition_id BIGINT NOT NULL REFERENCES shared_table_contracts(table_definition_id) ON DELETE CASCADE,
    portable_name TEXT NOT NULL,
    canonical_name TEXT NOT NULL,
    is_base BOOLEAN NOT NULL,
    FOREIGN KEY (column_id, table_definition_id)
        REFERENCES table_definition_columns(id, table_definition_id) ON DELETE CASCADE,
    UNIQUE (table_definition_id, canonical_name),
    UNIQUE (table_definition_id, column_id)
);

-- A profile can depend on the base alone, with no optional fields.
CREATE TABLE shared_table_profiles (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL REFERENCES shared_table_contracts(table_definition_id) ON DELETE CASCADE,
    PRIMARY KEY (schema_id, table_definition_id)
);

CREATE INDEX shared_table_profiles_by_table ON shared_table_profiles (table_definition_id);

CREATE TABLE shared_table_profile_fields (
    schema_id BIGINT NOT NULL,
    table_definition_id BIGINT NOT NULL,
    column_id BIGINT NOT NULL,
    ordinal BIGINT NOT NULL,
    PRIMARY KEY (schema_id, table_definition_id, column_id),
    UNIQUE (schema_id, table_definition_id, ordinal),
    FOREIGN KEY (schema_id, table_definition_id)
        REFERENCES shared_table_profiles(schema_id, table_definition_id) ON DELETE CASCADE,
    FOREIGN KEY (table_definition_id, column_id)
        REFERENCES shared_table_fields(table_definition_id, column_id) ON DELETE CASCADE
);

CREATE INDEX shared_table_profile_fields_by_field ON shared_table_profile_fields (table_definition_id, column_id);
