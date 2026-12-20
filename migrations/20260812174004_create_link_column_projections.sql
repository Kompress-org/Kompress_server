-- Add migration script here
CREATE TABLE table_definition_link_projections (
    output_column_id BIGINT PRIMARY KEY
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    link_column_id BIGINT NOT NULL
        REFERENCES table_definition_links(column_id) ON DELETE CASCADE,
    source_column_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE RESTRICT,
    -- LinkMode: 0 (LOOKUP) reads the row as it is now; 1 (COPIED) reads the version the link saved.
    -- A COPIED link carries only COPIED values; link_paths::validate_definition checks it.
    mode SMALLINT NOT NULL,
    -- The nullable output column holds the manual value, including an explicit
    -- clear. Presence in table_row_value_overrides selects it over the copy.
    overridable BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (NOT overridable OR mode = 1)
);

CREATE INDEX idx_link_projections_link
    ON table_definition_link_projections (link_column_id);

CREATE INDEX idx_link_projections_source
    ON table_definition_link_projections (source_column_id);
