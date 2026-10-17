CREATE TABLE custom_exchange_rates (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    rate_date DATE NOT NULL,
    accounting_currency TEXT NOT NULL,
    accounting_units NUMERIC NOT NULL,
    foreign_currency TEXT NOT NULL,
    foreign_units NUMERIC NOT NULL,
    note TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX custom_exchange_rates_active_quote
    ON custom_exchange_rates (schema_id, rate_date, accounting_currency, foreign_currency)
    WHERE deleted = FALSE;
