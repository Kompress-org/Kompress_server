ALTER TABLE table_definitions
    ADD COLUMN is_global BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE global_table_row_archives (
    id BIGSERIAL PRIMARY KEY,
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    source_row_id BIGINT NOT NULL,
    version_number BIGINT NOT NULL,
    source_row_revision BIGINT NOT NULL,
    snapshot JSONB NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    archived_by UUID NOT NULL,
    UNIQUE (table_definition_id, source_row_id, version_number)
);

CREATE INDEX global_table_row_archives_source
    ON global_table_row_archives (table_definition_id, source_row_id, archived_at DESC);

CREATE TABLE global_table_current_versions (
    table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    current_version BIGINT NOT NULL DEFAULT 1 CHECK (current_version > 0),
    PRIMARY KEY (table_definition_id, row_id)
);

CREATE TABLE global_table_link_versions (
    source_table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_row_id BIGINT NOT NULL,
    source_version BIGINT NOT NULL CHECK (source_version >= 0),
    link_column_id BIGINT NOT NULL
        REFERENCES table_definition_columns(id) ON DELETE CASCADE,
    target_table_definition_id BIGINT NOT NULL
        REFERENCES table_definitions(id) ON DELETE RESTRICT,
    target_row_id BIGINT NOT NULL,
    target_version BIGINT NOT NULL CHECK (target_version > 0),
    PRIMARY KEY (source_table_definition_id, source_row_id, source_version, link_column_id)
);

CREATE INDEX global_table_link_versions_target
    ON global_table_link_versions
       (target_table_definition_id, target_row_id, target_version);
