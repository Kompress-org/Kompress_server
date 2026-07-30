CREATE TABLE table_data_post_idempotency (
    idempotency_key UUID PRIMARY KEY,
    profile_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    request_hash BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    inserted_id BIGINT,
    row_revision BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK ((inserted_id IS NULL) = (row_revision IS NULL))
);

CREATE INDEX table_data_post_idempotency_created_at
ON table_data_post_idempotency (created_at);
