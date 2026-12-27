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

CREATE TABLE table_connection_openings (
    period_id BIGINT NOT NULL,
    card_table BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    source_table BIGINT NOT NULL,
    source_row BIGINT NOT NULL,
    card_row BIGINT NOT NULL,
    receipt_table BIGINT NOT NULL,
    receipt_row BIGINT NOT NULL,
    opened_quantity NUMERIC NOT NULL,
    opened_cost NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    PRIMARY KEY (period_id, card_table, source_row)
);
