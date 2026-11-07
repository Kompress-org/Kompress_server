-- Add migration script here
CREATE TABLE table_definition_link_projections (
    output_column_id BIGINT PRIMARY KEY
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    link_column_id BIGINT NOT NULL
        REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    source_column_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE RESTRICT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_link_projections_link
    ON table_definition_link_projections (link_column_id);

CREATE INDEX idx_link_projections_source
    ON table_definition_link_projections (source_column_id);

CREATE TABLE table_definition_value_sources (
    output_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    selector_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    option_value TEXT NOT NULL,
    kind INTEGER NOT NULL,
    target_table_id BIGINT REFERENCES table_definitions(id) ON DELETE RESTRICT,
    source_column_id BIGINT REFERENCES table_definition_columns(id) ON DELETE RESTRICT,
    link_column_id BIGINT REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    PRIMARY KEY (output_column_id, option_value),
    UNIQUE (output_column_id, position),
    UNIQUE (output_column_id, target_table_id),
    UNIQUE (link_column_id)
);
CREATE INDEX idx_value_sources_source ON table_definition_value_sources (source_column_id);
