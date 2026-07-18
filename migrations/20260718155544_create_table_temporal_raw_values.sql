-- Add migration script here
CREATE TABLE table_temporal_raw_values (
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    physical_column TEXT NOT NULL,
    raw_value TEXT NOT NULL,
    source_timezone TEXT,
    PRIMARY KEY (table_definition_id, row_id, physical_column)
);
