CREATE TABLE module_data_grants (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    requesting_module TEXT NOT NULL,
    providing_module TEXT NOT NULL,
    export_name TEXT NOT NULL,
    export_version BIGINT NOT NULL,
    PRIMARY KEY (schema_id, requesting_module, providing_module, export_name, export_version)
);
