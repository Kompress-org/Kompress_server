CREATE TABLE search_index_outbox (
    id BIGSERIAL PRIMARY KEY,
    profile_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    row_id BIGINT NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('upsert', 'delete')),
    priority SMALLINT NOT NULL DEFAULT 0 CHECK (priority IN (0, 10, 20)),
    fanout_depth SMALLINT NOT NULL DEFAULT 0,
    generation BIGINT NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX search_index_outbox_available
    ON search_index_outbox (priority, available_at, id);

-- Saves and lookup propagation must never update each other's pending job.
CREATE UNIQUE INDEX search_index_outbox_pending_row
    ON search_index_outbox (profile_name, table_name, row_id, (fanout_depth > 0));

CREATE TABLE search_index_row_values (
    profile_name TEXT NOT NULL REFERENCES schemas(name) ON UPDATE CASCADE ON DELETE CASCADE,
    table_definition_id BIGINT NOT NULL REFERENCES table_definitions(id) ON DELETE CASCADE,
    row_id BIGINT NOT NULL,
    row_values JSONB NOT NULL,
    PRIMARY KEY (profile_name, table_definition_id, row_id)
);
