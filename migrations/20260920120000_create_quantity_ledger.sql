CREATE TABLE quantity_ledger (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    quantity_type INTEGER NOT NULL,
    unit TEXT NOT NULL,
    subtracted_amount NUMERIC,
    added_amount NUMERIC,
    balance NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX quantity_ledger_name_latest ON quantity_ledger (schema_id, name, id DESC);
