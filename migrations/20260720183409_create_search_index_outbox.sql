CREATE TABLE search_index_outbox (
    id BIGSERIAL PRIMARY KEY,
    profile_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    row_id BIGINT NOT NULL,
    operation TEXT NOT NULL CHECK (operation IN ('upsert', 'delete')),
    attempts INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX search_index_outbox_available
    ON search_index_outbox (available_at, id);

CREATE INDEX search_index_outbox_record_order
    ON search_index_outbox (profile_name, table_name, row_id, id);
