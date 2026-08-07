CREATE TABLE table_data_post_idempotency (
    actor_id UUID NOT NULL,
    idempotency_key UUID NOT NULL,
    profile_name TEXT NOT NULL,
    table_name TEXT NOT NULL,
    request_hash BYTEA NOT NULL CHECK (octet_length(request_hash) = 32),
    inserted_id BIGINT,
    row_revision BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK ((inserted_id IS NULL) = (row_revision IS NULL)),
    PRIMARY KEY (actor_id, idempotency_key)
);

CREATE INDEX table_data_post_idempotency_created_at
ON table_data_post_idempotency (created_at);
