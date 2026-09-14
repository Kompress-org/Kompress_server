CREATE TABLE module_data_grants (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    requesting_module TEXT NOT NULL,
    permission INTEGER NOT NULL,
    PRIMARY KEY (schema_id, requesting_module, permission)
);
