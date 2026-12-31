-- Recreating a deleted connection must not accept an outstanding revision.
CREATE SEQUENCE table_connection_revision;

CREATE TABLE table_connections (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT nextval('table_connection_revision'),
    source_id BIGINT NOT NULL REFERENCES table_definitions(id),
    definition JSONB NOT NULL
);
CREATE UNIQUE INDEX table_connections_name ON table_connections (schema_id, lower(name));
CREATE INDEX table_connections_source ON table_connections (source_id);

-- The expression tree is stored as a unit. These references also protect
-- global objects and serialize deletion against a concurrent setup change.
CREATE TABLE table_connection_tables (
    connection_id BIGINT NOT NULL REFERENCES table_connections(id) ON DELETE CASCADE,
    table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    PRIMARY KEY (connection_id, table_id)
);
CREATE INDEX table_connection_table ON table_connection_tables (table_id);

CREATE TABLE table_connection_columns (
    connection_id BIGINT NOT NULL REFERENCES table_connections(id) ON DELETE CASCADE,
    column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    PRIMARY KEY (connection_id, column_id)
);
CREATE INDEX table_connection_column ON table_connection_columns (column_id);

-- Keep the generated row ids and match keys of each following connection.
CREATE TABLE table_connection_reviews (
    connection_id BIGINT NOT NULL REFERENCES table_connections(id) ON DELETE CASCADE,
    source_id BIGINT NOT NULL,
    target_table BIGINT NOT NULL,
    target_id BIGINT NOT NULL,
    taken JSONB NOT NULL,
    saved_at TIMESTAMPTZ NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (connection_id, source_id),
    UNIQUE (target_table, target_id)
);
CREATE INDEX table_connection_reviews_latest ON table_connection_reviews (connection_id, saved_at DESC);

-- Applied connections only. One-shot reviews and buttons do not keep a draft.
-- Keep the actual source and output even when the setup is replaced or removed.
CREATE TABLE table_connection_version_links (
    connection_id BIGINT NOT NULL,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    connection_name TEXT NOT NULL,
    root_table BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    root_id BIGINT NOT NULL,
    source_table BIGINT NOT NULL,
    source_id BIGINT NOT NULL,
    target_table BIGINT NOT NULL,
    target_id BIGINT NOT NULL,
    main BOOLEAN NOT NULL,
    back_column BIGINT REFERENCES table_definition_columns(id) ON DELETE SET NULL,
    PRIMARY KEY (connection_id, root_table, root_id, source_table, source_id, target_table, target_id)
);
CREATE INDEX table_connection_version_source ON table_connection_version_links (source_table, source_id);
CREATE INDEX table_connection_version_root ON table_connection_version_links (root_table, root_id, target_table) WHERE main;
CREATE INDEX table_connection_version_target ON table_connection_version_links (target_table, target_id);
