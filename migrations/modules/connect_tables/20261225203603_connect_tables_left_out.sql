CREATE TABLE connect_tables_left_out (
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_row_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    PRIMARY KEY (source_table_id, source_row_id)
);
CREATE INDEX table_connection_reviews_rows ON table_connection_reviews USING gin ((taken->'rows') jsonb_path_ops);
