-- Add migration script here
CREATE TABLE table_definition_link_projections (
    output_column_id BIGINT PRIMARY KEY
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    link_column_id BIGINT NOT NULL
        REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    source_column_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE RESTRICT,
    kind INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_link_projections_link
    ON table_definition_link_projections (link_column_id);

CREATE INDEX idx_link_projections_source
    ON table_definition_link_projections (source_column_id);
