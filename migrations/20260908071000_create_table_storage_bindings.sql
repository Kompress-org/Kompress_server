CREATE TABLE table_storage_bindings (
    table_definition_id BIGINT PRIMARY KEY REFERENCES table_definitions(id) ON DELETE CASCADE,
    owner_module TEXT NOT NULL,
    storage JSONB NOT NULL,
    defaults JSONB NOT NULL
);
