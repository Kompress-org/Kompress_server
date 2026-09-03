CREATE TABLE table_data_imports (
    id UUID PRIMARY KEY,
    actor_id UUID NOT NULL,
    profile_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'staging'
        CHECK (status IN ('staging', 'committed')),
    inserted_rows BIGINT
        CHECK (inserted_rows IS NULL OR inserted_rows >= 0),
    warnings JSONB NOT NULL DEFAULT '[]'::JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX table_data_imports_one_active_per_actor_profile
    ON table_data_imports (actor_id, profile_name);

CREATE TABLE table_data_import_staged_rows (
    ordinal BIGSERIAL PRIMARY KEY,
    import_id UUID NOT NULL REFERENCES table_data_imports(id) ON DELETE CASCADE,
    table_name TEXT NOT NULL,
    row_payload BYTEA NOT NULL
);

CREATE INDEX table_data_import_staged_rows_import_order
    ON table_data_import_staged_rows (import_id, ordinal);
