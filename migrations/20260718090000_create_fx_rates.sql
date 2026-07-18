CREATE TABLE fx_rate_sets (
    id BIGSERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    base_currency TEXT NOT NULL,
    effective_date DATE NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    published_at TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    payload_hash TEXT,
    supersedes_rate_set_id BIGINT REFERENCES fx_rate_sets(id) ON DELETE RESTRICT,
    UNIQUE (source, effective_date, revision)
);

CREATE TABLE fx_quotes (
    rate_set_id BIGINT NOT NULL REFERENCES fx_rate_sets(id) ON DELETE RESTRICT,
    currency TEXT NOT NULL,
    units_per_base NUMERIC NOT NULL CHECK (units_per_base > 0),
    PRIMARY KEY (rate_set_id, currency)
);

CREATE INDEX idx_fx_rate_sets_lookup
    ON fx_rate_sets (source, effective_date DESC, revision DESC);

CREATE INDEX idx_fx_quotes_currency
    ON fx_quotes (currency, rate_set_id);

CREATE TABLE script_fx_dependencies (
    id BIGSERIAL PRIMARY KEY,
    script_id BIGINT NOT NULL REFERENCES table_scripts(id) ON DELETE CASCADE,
    from_currency TEXT NOT NULL,
    to_currency TEXT NOT NULL,
    source TEXT NOT NULL,
    as_of_date DATE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_script_fx_dependencies_script
    ON script_fx_dependencies (script_id);
