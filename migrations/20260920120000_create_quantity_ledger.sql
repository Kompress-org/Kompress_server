CREATE TABLE quantity_ledger (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    "type" INTEGER NOT NULL,
    unit TEXT NOT NULL,
    "sub" NUMERIC,
    "add" NUMERIC,
    balance NUMERIC NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX quantity_ledger_name_latest ON quantity_ledger (schema_id, name, id DESC);
